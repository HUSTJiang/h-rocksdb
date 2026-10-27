# Delta 写入、merge 扫描与 CUDesc 的 RocksDB 内部优化

日期：2026-10-27。约束：只修改 h-rocksdb，access 接口和调用方式保持不变；本地盘和 OBS 介质视为可靠。本报告是源码驱动的候选设计，没有将候选点认定为已测量热点，没有声称已实现或取得性能收益。文件放置作为配套方案，本文重点是 CPU、内存布局和读写放大。

当前统一方案见 [Delta 内存生命周期与通用事务路径](delta_memory_turnover_transaction_design_20261027.md)。最新顺序为减少 OBS、减少本地落盘、加快内存回收复用、降低 CPU；本文第 7 节是此前的候选实施次序，已由统一方案替代。本轮只做设计，不执行本文列出的测试或实现。

## 1. 三条主要工作线

1. **Delta 数据写入结构**：减少通用逐 key 有序结构中的比较、指针访问、分配和重复 key 前缀存储。
2. **供上层 merge 使用的读取与清理**：减少 iterator 构造、无关文件/块访问、重复版本状态查询和删除后的整理成本。
3. **CUDesc 元数据访问**：降低点查/范围扫描重复进入多层存储的成本，并保留完整 MVCC 和事务内可见性。

RocksDB 不能自行把 Delta 变成 GaussDB 列存 CU，但可以加速 access 已调用的 Get、Iterator、AllVersionsIterator、Put/Delete、FlushWriteBufferToDB，以及其后台维护工作。

## 2. 源码事实与已有能力

| 已有路径 | 当前可确认的行为 | 设计含义 |
| --- | --- | --- |
| `GaussdbTxn::PutUnlock` | 经 HandleWrite 进入事务 WriteBatch 的 Put | 写入成本包含事务缓冲和后续 DB 写入，不能只测 memtable Insert |
| `GaussdbTxn::GetIterator` | Delta 使用普通 DB iterator 并叠加事务内 WriteBatch 视图 | 加速需要同时保留 read-your-own-write |
| `GetAllVersionsForDelta` | Index 使用独立 specialization，其他 CF 使用 Delta specialization | CUDesc 与 Delta 都可能经过这一入口，名称不能用作唯一类型判断 |
| `AllVersionsIteratorImplBase` | 已有基于 lower prefix 的 upper bound 下推 | 后续重点验证边界能否减少实际子迭代器与文件数量，避免重复实现现有下推 |
| `FindValidImpl` | 遍历 internal entry，并查询其 sequence 对应的 CSN 状态 | 有重复查询和小操作摊销的候选空间，需要测量重复率与锁开销 |
| `DeltaCUIDCollector` | 已收集 namespaced CU 的序列摘要 | 它服务于 GC，不等于现成的 CU→文件→块精确目录 |
| GDCT | 已有专用删除结构、批标记和安全回收判断 | 下一阶段应覆盖 Put payload 和扫描，不继续只围绕删除容器微调 |

见 [PutUnlock](/home/cky/h-rocksdb/utilities/transactions/gaussdb/gaussdb_txn.cc:282)、[Delta 事务 iterator](/home/cky/h-rocksdb/utilities/transactions/gaussdb/gaussdb_txn.cc:1188)、[all-version 选择](/home/cky/h-rocksdb/utilities/transactions/gaussdb/gaussdb_txn_db.cc:955)、[all-version 构造](/home/cky/h-rocksdb/utilities/transactions/gaussdb/utils/all_versions_iterator_impl.cc:12)、[FindValidImpl](/home/cky/h-rocksdb/utilities/transactions/gaussdb/utils/all_versions_iterator_impl.cc:133)、[CU collector](/home/cky/h-rocksdb/delta/delta_cuid_collector.cc:12)。

## 3. Delta 写入：数据结构贴近按 CU 消费

### 3.1 两级目录与连续 payload

本仓库 [Delta key 格式](/home/cky/h-rocksdb/delta/delta_key.h:18) 为固定长度的 dbid、relid、CUID、offset、udseq。可利用共享前缀和 CU 内局部性，研究专用 DeltaDataMemTable：

```text
关系 / CU 范围目录
        ↓
CU 内 offset / eventseq 定位结构
        ↓
连续分配的 payload 与 internal-version 元数据
```

候选收益：同 CU 的 key 前缀共享，payload 连续分配，写入与 merge 扫描具有更好的 cache locality，较少通用比较与指针追踪。

设计不能假定 offset/eventseq 永远单调，或每个 key 只有一个版本。可对可证明的有序追加提供 fast path，对乱序写、重复 key 和并发发布保留可查找的有序目录或旁路 run。活跃 memtable 必须随时支持正确的有序迭代，不能把全部排序成本推迟到 freeze 而使当前查询退化。

兼容范围限定到已识别的 Delta key/comparator；不满足条件时进入普通结构。保留 sequence、record type、相同 user key 的多版本以及普通/反向/范围/all-version 迭代语义。不要把只维护最新值的 hash map 当作等价替代。

### 3.2 事务写入流水线

同时测量 Put 调用、WriteBatch 编码、重复键/子批处理、WAL、memtable 插入和可见性登记，识别可避免的临时分配与复制。在既有调用边界内摊薄固定开销，不改变 access 显式 FlushWriteBufferToDB 需要建立的可见性。

`HandleWrite(std::function<Status()>)` 的类型擦除和小对象调用属于可检查的低成本优化点，但不能据此承诺显著吞吐提升。其优先级取决于完整写入 profile，而不是函数表面复杂度。见 [HandleWrite](/home/cky/h-rocksdb/utilities/transactions/gaussdb/gaussdb_txn.cc:127)。

### 3.3 SST 内部布局

在不改变外部 key/value 接口的条件下，可研究 Delta 专用 block 编码：CU 前缀共享、offset/eventseq 增量编码、较少重复元数据，以及符合扫描模式的 restart 间隔。对本地短驻留数据，比较无压缩/轻压缩的 CPU 与带宽成本；对长驻留输出使用独立策略。

新编码需要专门 table factory/reader 或明确的格式版本，保留历史 SST 读取。第一阶段不同时替换 memtable、SST 格式和事务编码，避免收益与问题无法归因。

## 4. merge 扫描：少建立、少访问、少解释

### 4.1 CU 范围的内存与 SST 定位

为已明确携带关系/CU 范围的请求构造候选集：

- mutable/immutable memtable 中仅访问可能包含目标范围的 shard/run。
- L0 中跳过可证明不相交的 SST，而不只是在创建后让 iterator Seek 得到空结果。
- 在相交 SST 内利用 CU 范围目录定位块，再顺序扫描。

已有表分区和 prefix 边界能力作为基础，补齐实际子迭代器构造前的剪枝。目录只能排除确定不相交的数据；缺失目录、历史文件或无法解析的边界走现有路径。

目录按文件版本发布和回收，使用真实 comparator 与 key 布局。不能因为上层调用名称含 merge，就为无边界普通 iterator 擅自加 CU 限制。

### 4.2 CSN/事务状态查询摊销

`FindValidImpl` 对 internal entry 调用 `GetCommitSeqeunceNumber`，后者进入 CSNLOG。多个 entry 若共用同一批 sequence 或所在状态页，可能可以降低重复获取成本。

先统计相邻 entry 的 sequence/状态页重复率，再决定是否使用：

- iterator 局部的稳定终态缓存。
- 有界批量查询，在一次获取状态页期间解析多个条目。
- 经过证明的 sequence 区间结果复用。

不能把 in-progress/committing 状态作为永久结论缓存；不能把某个 snapshot 的“可见”结果直接复用于另一个 snapshot。共享的是稳定事务事实，可见性仍按请求判断。批量处理也不能长时间持锁阻塞提交。

见 [GetCommitSeqeunceNumber](/home/cky/h-rocksdb/utilities/transactions/gaussdb/gaussdb_txn_db.h:160)、[读可见性 callback](/home/cky/h-rocksdb/utilities/transactions/gaussdb/callback.cc:22)。

### 4.3 每条 entry 的工作量

减少已证明冗余的 key 复制、重复解码、虚调用与动态分配。相同 CU 的 prefix 与已解析固定字段可以局部复用，保持 Entry 返回值和边界检查不变。

access 仍逐条调用 Next；内部可以预取底层块、批量做稳定元数据准备，再逐条暴露结果，但不能预先冻结会在后续 Next 时改变的事务状态，也不能把上层会修改的 bounds 当作永久不变。

### 4.4 iterator 构造成本

测量每次 CU 扫描的构造/销毁、arena 分配、SuperVersion 引用和首次 Seek 成本。若固定成本明显，可复用非语义性的内存容器或采用延迟子 iterator 构造。

不直接跨扫描复用一个旧 iterator 的 snapshot/callback/bounds/version。资源复用与读取视图复用需要区分。

## 5. merge 后清理：从压缩 Delete 走向少重写 payload

当前 GDCT 优化有价值，但应把收益指标扩展到实际避免重写/扫描的 payload 字节，而不仅是删除元数据压缩率。

- 记录文件/范围的删除密度与可回收候选，优先整理回收收益大的输入。
- 改善同一关系/CU 范围的数据共置，降低少量存活记录钉住大量无效 payload 的概率。
- 用现有 snapshot checker 和精确 Delete 语义判断可回收性。
- 对可证明全部无效、且没有剩余读取依赖的文件，走整文件回收；不能仅按 Delete 计数等于 Put 计数作判断。

这些都由 RocksDB 已收到的写入、Delete 和版本信息驱动，不要求 access 提供 merge 完成通知。

## 6. CUDesc：先做版本感知的查找加速

### 6.1 不缓存单一“最新值”

CLSM CUDesc 需要支持旧 snapshot、事务内写入、删除和回滚。缓存一个 user key 的最新 value 并直接返回，会丢失这些语义。

更适合的初期设计是缓存不可变数据或查找位置：

- 按文件号、文件版本、完整 key 组织 SST 的定位结果/原始版本记录。
- 加快 index/data block 的定位和读取，同时继续执行事务 callback。
- 若缓存最终可见值，必须带完整读取视图与失效协议；初期不采用这种复杂形式。

mutable memtable 与事务缓冲继续正常参与搜索。SST 内未找到该 key 的结论，只能说明该 SST 不包含，不能直接推导整个 DB 不存在。

### 6.2 CUDesc 专用 point 与范围能力

参考代码支持 colid/CUID 点查和范围查。RocksDB 可以为该 CF 独立设置小型 point directory、元数据缓存预算与扫描预取；实际 key 编码需从真实生产样本和上层编码契约确认，不复用 Delta 的固定布局常量。

范围扫描复用底层已打开的文件/块缓存，避免为连续 CUID 重复定位。文件位置目录与不可变数据缓存可以跨事务复用，事务可见性结果保持请求独立。

CUDesc 可能使用 all-version 唯一性检查，因此加速必须覆盖普通 Get 与 all-version/范围入口，不能只优化 Get 后宣称全部路径都加速。

### 6.3 合并重复的元数据维护工作

在不改变每次 access 写入生效时点的前提下，减少 CUDesc 下层重复比较、WBWI 查找、文件查找和 CSN 检查。后台可以整理多版本，但不能在确认旧版本不再需要之前把同 key 多次 Put 任意合并为一个值。

RocksDB 无法省掉 access 已执行的 PostgreSQL 元组序列化或将多次 SQL 调用自动变成上层批 API；这些成本应单列，避免把可优化范围说得过大。

## 7. 早期候选次序与未来验证（当前次序见统一方案）

建议先用全本地文件系统建立端到端引擎基线，区分写入、merge 扫描与清理成本；再逐项启用候选优化。

| 次序 | 项目 | 主要判断指标 |
| --- | --- | --- |
| 1 | merge 边界剪枝与 CSN 查询摊销 | 每 CU 构造的 iterator/访问文件数、CSN 查询和锁次数、扫描 CPU/行 |
| 2 | CUDesc 版本感知的定位/数据缓存 | 点查与范围查 CPU、命中率、callback 保留情况、并发 Put/Delete 后结果 |
| 3 | DeltaDataMemTable | 写入 CPU/行、每行内存、比较/分配次数，同时检查扫描和 flush 成本 |
| 4 | 消费范围共置与回收 | merge 后有效/无效字节、整理字节、文件数与积压 |
| 5 | 专用 Delta SST 编码 | 编码/解码 CPU、大小、本地带宽、实际入库与 merge 吞吐 |

该顺序是工程改动与观测成本的起始安排，实际热点数据可以改变顺序。只测 Insert 微基准无法判断一个结构是否会把成本转移给扫描、flush 或 compaction。

必要组合包括：顺序 COPY、乱序/多表并发、相同 key 多版本、merge 的普通与 dirty/all-version 扫描、CUDesc 点查/范围查、写入与 merge/checkpoint 并发。正确性覆盖 snapshot、事务内读写、rollback/savepoint/prepared，以及 iterator/bounds/version 生命周期。

本地工具可以用 perf/计数器、现有测试与自包含引擎基准取证；不依赖真实 OBS，不修改 access。本报告尚未运行这些候选设计的性能验证。

# 入库优化的架构迭代：三张 CF 的物理分工与共同事务

日期：2026-10-28。依据：当前 stage4 源码、已有未提交配套实现、只读的 gaussdb-read-reference。本文只做架构分析和方案选择，不修改引擎代码，不修改 access，不访问网络或真实 OBS，不讨论介质损坏。没有执行新方案的性能测试；前一轮配套的 160 项验收不能证明本方案的吞吐收益。

后续调用频率审查见 [入库调用与成本排序](ingest_call_frequency_cost_priority_20261028.md)：带主键的正常入库应先优化 Index 唯一性访问与其逐条驱动的事务数据发布；Delta 分段仍是候选目标，不能仅凭其字节量先定为吞吐优化第一项。该后续轮次已有代码增量，但不跑测试，不把静态调用次数当成耗时百分比。

## 1. 推荐方向与本次修订

**保持现有 bucket DB、三个业务 CF 和事务接口；共同维护事务事实及发布顺序，但按数据寿命分别组织物理存储，并在进程范围内分配资源。**

具体选择是：

- Delta 的目标形态是按关系/CU 分组、可以独立退休的增量段；正常路径争取在 RAM 中完成写入、被上层消费与安全回收，必须保留的数据顺序输出本地。避免把短命行 payload 反复送入深层 leveled compaction。
- CUDesc 保持版本化、有序的元数据存储，优先保住本地热工作集及其更新能力。先复用现有 KV/LSM 语义，不另造只存最新值的缓存，也不急于改成一套 B-tree。
- Index 继续使用适合长期有序数据的 LSM，改善关系/键范围局部性及有界读放大。唯一性检查所需的在线有序查询始终存在；不能把索引推迟到 COPY 结束再批建。
- 通用事务仍以当前 GaussDB CSN、sequence、命令边界和 XLOG/WAL 协议为准。重点是让三个物理存储复用这些事实，消除重复处理，而不是拆开三张 CF 的提交。
- 共享预算和后台调度必须保证消费、提交、checkpoint 与回收能推进。不能只为前台 Put 配更多 RAM，然后让 Index 或 CUDesc 的欠账停住整个 DB。

相较 2026-10-27 的设计，这次有五项调整：

1. 不再把 Delta 内存结构视为孤立主线，把 Index 唯一性、CUDesc 更新和共同事务放进同一入库关键路径。
2. stage4 已有 SST 显式放置、双向迁移和句柄退休基础；接下来要减少的是**整个生命周期的工作量**，不是继续围绕文件放哪设计接口。
3. 把进程级预算与推进保障前置。当前按 bucket 配置缓存的方式会影响 Delta 实际能获得多少内存。
4. 区分“适合的目标结构”和“最先值得交付的阶段”：CU 分段回收是目标，不代表应一次替换 memtable、SST、事务日志和恢复格式。
5. 对大批直写 CU、小批 Delta、长事务分别排序；不存在一个不看路径比例的固定 CF 优先级。

本文接续但不改写六份既有文档。旧文档中的 `delta/`、GDCT 等路径不能直接当作 stage4 已实现的能力：当前工作树没有 `delta/` 目录，也不能把 mix-lvl 的后续 Delta 代码计入基线。

## 2. 真正要优化的入库链路

```mermaid
flowchart TD
  SQL["SQL / COPY / UPSERT"] --> Split{"access 已有分流"}
  Split -->|"满批等直接路径"| CU["CStore 构造最终列存 CU"]
  Split -->|"小批、尾批、行操作"| D["Delta 操作历史"]
  SQL --> I["Index 写入与唯一性检查"]
  D --> Scan["access 按 CU 扫描并决定能否 merge"]
  Scan --> CU
  CU --> C["CUDesc 描述与删除信息"]
  CU --> Del["既有事务 Delete 清理已消费 Delta key"]
  D --> Txn["同一 bucket 内的共同事务、sequence 与 CSN"]
  I --> Txn
  C --> Txn
  Del --> Txn
  Txn --> Pub["遵守既有可见性发布顺序"]
  Pub --> Retire["经过 MVCC 与读取引用边界后回收"]
```

这里有两条不同的目标路径：

**大批直写 CU：** 最终 CU 构造 + Index + CUDesc + 共同事务。Delta 可能只占尾部；再快的 Delta 引擎也不能加速没有进入它的行。

**小批增量：** 写 Delta/Index → 等待上层 CU 可消费 → 扫描和列存构造 → 写 CUDesc/Delta Delete → 消费事务发布 → 安全回收。优化要同时提高接纳能力和排空能力。

源码依据：

- [批插入的分流](/home/cky/gaussdb-read-reference/access/cstore/cudescstreaming/cstore_insert_cudesc_streaming.inl:64)。
- [一个 CU 的 merge、构造和清理](/home/cky/gaussdb-read-reference/access/cstore/cstore_htap_buffer_automerge.cpp:394)。
- [精确 Delta key 的事务 Delete](/home/cky/gaussdb-read-reference/access/cstore/cstore_htap_buffer_automerge.cpp:624)。
- [同 DB 复用顶层事务对象](/home/cky/gaussdb-read-reference/access/kvstore/kv_handle.cpp:141)。

三个 CF 的结构选择应由这些职责决定：

| 路径 | 保存什么、保留多久 | 主要访问形态 | 首要结构目标 |
| --- | --- | --- | --- |
| Delta | 行操作及其版本；等待消费和安全回收 | 追加、按 CU 扫描、精确删除，兼有点读和反向/全版本读取 | 少驻留无效 payload、少落盘、少重写，快速定位消费范围 |
| Index | 长期索引键、TID、版本及可选恢复数据 | 在线唯一性、点查、范围查、插删 | 有序查找稳定，写入与 compaction 可持续，不积累无界 L0 |
| CUDesc | 列/CU 描述和删除信息及其版本 | 点查、列/CUID 范围、更新、部分唯一性检查 | 热元数据可达，版本访问便宜，更新不被大扫描挤出 |
| 事务 | sequence 对应的状态、CSN、prepare/rollback 与发布进度 | 批次写入、终态发布、频繁可见性判断 | 一个权威协议，多路径复用事实；减少每批及每条记录的重复工作 |

最终 CU 本体、外部 TOAST、SQL 元组序列化和上层锁不属于这三个 CF；不能把它们的成本记成 RocksDB 可全部消除的成本。

## 3. 宏观成本模型：收益来自省掉哪些工作

用一个稳定观测窗口中的已提交 SQL 行/操作作为分母，分别统计：

```text
每行 CPU = 上层处理 + 事务发布 + Delta 操作与消费
         + Index 维护/检查 + CUDesc 维护 + 后台整理

每行本地写入 = 必须物化的存活数据
             + compaction 重写 + checkpoint/目录元数据
             + 另行统计的本地日志写入

每行 OBS 字节/请求 = 各 CF 实际上传与读取
                  + 必要元数据及外部事件
```

若 CPU、带宽和请求预算分别为 C、B_local、B_obs、Q_obs，每行成本为 c、l、o、q，接纳吞吐的资源上界可写成：

```text
λ ≤ min(C/c, B_local/l, B_obs/o, Q_obs/q)
```

只对成本非零的项取约束；这只是资源上界，还要考虑事务串行段、冲突等待和消费者能力。小批 Delta 的长期稳定还要求其到达字节率不超过可持续的安全退休能力。spill 只换了保存位置，不等于消费或退休，不能拿 spill 速率当 merge 吞吐。

因此必须同时衡量：写入确认、SQL 提交、Delta 消费、物理回收与后台欠账。只比较 Put/s 或只看前台结束时间，会奖励把工作推迟到测试结束后的方案。

两个直接推论：

- 如果一种负载的 Delta 总成本只有 20%，即使把它全部消除，其他成本不变时总加速上界也只有 1.25 倍。这是条件算例，不是实际 profile。
- 若 Index 仍要同步依赖 OBS，Delta/CUDesc 全本地也不能消掉这项下限。验证架构的本地上限时，应显式使用三 CF 全本地；部署中的混合放置再单独评估。

## 4. Delta：从全表 flush 节奏转向按消费单位组织

### 4.1 为什么只本地化、换 skiplist 或继续压缩 Delete 不够

普通 memtable 的写入、版本和内存统计围绕整张表组织，Delete 不会直接释放原 Put 的 payload。若消费后的数据仍随大 arena 留存，结果是：旧 payload 继续占 RAM → 推动 flush → 写成本地 SST → 后续整理再删除它。OBS 被移走了，本地写放大和 CPU 仍在。

目标应是让已经不再需要的 payload 尽早退出这条链路，而不是让它更快经历整条链路。

[MemTable::Add](/home/cky/h-rocksdb/db/memtable.cc:711) 确实通过 MemTableRep::Allocate 分配 entry；这意味着可改分配布局，**不意味着现有插件已经提供跨版本的逐段退休协议**。独立回收还涉及目录、iterator/Slice 所有权、内存计账、flush 覆盖和恢复。不能把这次改造估成单纯替换一个容器。

### 4.2 推荐的目标结构

```text
Delta 逻辑 CF
  关系 / CU 的版本化目录
    → 当前小段：持续接纳写入，在线可查且可有序迭代
    → 已封闭小段：停止分配，继续服务既有视图
    → 必须保留的本地有序 run：用于内存压力 / checkpoint
    → 已授权放到 OBS 的存活历史或兜底输出
```

一个 CU 可有多个 generation；内存段封闭不代表上层 CU 已封闭，晚到写入必须能进入新段。目录分组用于局部性和管理，不授权整 CU 删除。

**分配单位、消费单位、回收单位尽量接近，但不要求一 CU 一文件。** 多个小 CU 可按局部性和相近寿命合成有界 run，同时保留组目录；限制活跃段、文件数和元数据大小，避免把写放大换成数十万个微小 SST。不能只按相邻 CUID 断言它们同时退休。

已被消费的记录在满足以下事实后才退出：对应精确 Delete/版本覆盖、事务终态及完整发布、PG 与 native snapshot 边界、实际读取引用。旧 SST 中仍可能存在被遮蔽的同 key 时，遮蔽信息继续保留。SQL 的删除操作记录也不能和消费清理的 RocksDB Delete 混为一谈。

正常理想路径是：

```text
Put → CU 小段 → 上层消费 → 精确 Delete → 共同事务发布
    → MVCC 与引用均允许 → 回收页供下一批使用
```

其中某些 payload 不必生成 SST。未能赶在 checkpoint 前退休、被长事务/旧视图保留或超过 RAM 预算的记录正常写本地，不强等未来 merge。

### 4.3 本地 spill 与整理应怎样做

首期沿用普通本地 SST 和已有读取/恢复协议，改善 CU 范围共置及子 iterator 构造前的候选剪枝。优先整理能实际释放空间的输入，避免只因达到固定层级就反复搬动即将失效的宽 payload。

目标结构中的本地 run 要有自己的有界候选目录及维护规则，不能把它理解成“关闭 compaction、让全部文件永久堆在 L0”。若仍落入现有 LSM，就必须维持其读放大、文件数和写停顿约束。

更进一步，若宽 value 的本地重写被证明仍是主成本，可研究：小型有序 key/version 目录 + 按 CU 组织的本地 payload 段。这样整理 key 不必搬动行本体。但这会增加间接定位、payload GC 和格式适配成本，**不是第一阶段默认选择**，只在宽行、spill 较多的负载上进入候选。

现成 Blob 功能不能直接等同于这个方案：当前 all-version 路径直接使用 internal iterator 的 value，没有在该处看到 BlobIndex 解引用；当前 stage4 的本地路由主要覆盖 SST，也不能据此保证 blob 文件本地化。启用前要补齐全版本读取、介质、checkpoint 和 GC 契约，不能简单打开一个开关。

依据：[全版本 entry 的构造](/home/cky/h-rocksdb/utilities/transactions/gaussdb/utils/all_versions_iterator_impl.cc:185)、[SST 配套边界](stage4_sst_placement_20261028.md)。

### 4.4 不能把零复制作为独立目标

一个 WriteBatch 可能含多个 CU、Index 和 CUDesc。让短命 Delta 长期借用整批内存，可能使一个存活小片段钉住整批大对象；让长期 Index 记录借用 Delta 页，也会阻止 Delta 回收。

**共享事务事实，不让不同寿命的数据被同一个 payload 所有者绑住。** 可以按所有权边界借用已有 chunk；边界不匹配时，复制一次到可独立退休的段，可能比名义零复制更快、更省峰值内存。

这是架构取舍，评价指标应是生命周期复制字节、被钉住字节和峰值 RAM，而非单次 Put 少了一次 memcpy。

## 5. CUDesc：作为影响消费推进的热元数据集

CUDesc 体积通常小于 Index，但生成 CU、更新删除信息和后续读取依赖它。若它被 Delta 扫描挤出或其写入被预算卡住，小元数据延迟也会延长大批 Delta 的保留时间。因此要按依赖关系分配资源，不能单按 CF 字节占比排优先级。

推荐保留现有有序 MVCC 存储，在其上形成有界的热目录/原始版本块缓存：

- 当前更新的描述、常用列范围及删除信息优先本地可读，控制历史版本和冷块占用。
- 缓存文件/版本定位与不可变原始数据，继续经过事务缓冲和可见性判定；不缓存一个跨 snapshot 通用的“最新可见值”。
- 对热键版本链做安全整理，冷的不可变范围顺序输出；不为每次元数据更新把整片长期数据重新写一遍。
- 对虚拟列等热点，只在 key 编码与角色已确认时分配独立资源；value 仍按 opaque bytes 处理，不在 RocksDB 猜 PG 元组字段后重写位图。

必须保留现有排序：参考调用构造的是 `(dbid, relid, colid, cuid)`。按列扫描一段 CUID 是已有访问形态；把所有列物理改成 CU-first 会让这一范围失去连续性。更适合的是保留主排序、按列/范围组织热块，必要时增加廉价的派生目录，而不是直接交换主键顺序。

此外 CUDesc 也可能调用 TxnPutIfUnique，优化必须包含全版本/唯一性路径；CLSM 的事务 CUDesc CF 与另一套 CUDescKVCache 不能混作一个系统。

依据：[CUDesc 写入、唯一性与 key 顺序](/home/cky/gaussdb-read-reference/access/clsm/clsmcudesc.cpp:10)、[列/CUID 范围读取](/home/cky/gaussdb-read-reference/access/clsm/clsmcudesc.cpp:102)、[两套扫描入口分支](/home/cky/gaussdb-read-reference/access/cstore/cudesckv/cstore_cudesc_scan.cpp:17)。

## 6. Index：保留有序 LSM，结构上控制分散与读放大

Index 数据不会因为 Delta merge 完成就成批消失，长期总量跟有效索引项增长；它不适合照搬 Delta 的短命回收模型。

推荐：

1. 保留 comparator 正确的有序 memtable/LSM 和在线唯一性；按索引关系前缀、再按合法键范围改善 flush/compaction 局部性，减少无关关系互相重写。必要时在同一逻辑 CF 内分区，不要求 access 创建更多 CF 或拆事务。
2. 对唯一检查、点查所需的 memtable、filter/index 元数据和热点块提供有界资源，避免依赖对大量 L0 run 逐个试找。
3. 对可证明的顺序写提供较低排序成本的 run，但通用乱序、重复键和自定义排序路径仍在线正确可查。不把比较器不等价的字节序结构当作替代。
4. 保留 stage4 已有 index iterator/point 加速，先衡量范围组织和共享预算还剩多少收益，再决定是否替换内存索引。不能把已经存在的加速重复算成新收益。

**不选“先收完整 COPY 再构建索引”。** 上层 TxnPutIfUnique 在锁保护和冲突检查后显式要求发布事务缓冲，其他事务要能看到进行中的冲突项。RocksDB 无法自行延后这个边界，也不能代替上层 PK 锁/XID 等待。

依据：[强制发布与冲突重查](/home/cky/gaussdb-read-reference/access/kvstore/kv_handle.cpp:300)、[索引比较器的接入](/home/cky/gaussdb-read-reference/access/kvstore/kv_dbmgr.cpp:98)。

介质方面，追求本地架构吞吐上限的配置应明确允许 Index 的写入热路径本地化。仅 Delta 不进 OBS、而 Index 的每批输出都依赖 OBS，整体仍有远端下限。冷 Index 是否上推由明确配置/接口授权及长期容量条件决定，不隐式按某层号上传。

## 7. 通用事务：一个发布协议，三种物理组织

### 7.1 应共同维护什么

同 bucket 的三个 CF 共享同一个下层事务；应保留这个边界。可共享的是：事务身份、实际分配的 sequence 范围、prepare/commit/abort 状态、CSN、命令序号和 checkpoint 覆盖证据。

一次现有的合法发布批次，可在内部减少重复解析与编码，分发到不同物理组织；但所有相关部分达到既有读取契约后，才按原协议完成状态/序号发布。不能让某个 CF 自己宣布提交，也不能用“还未提交不可见”忽视 dirty/all-version 唯一检查对进行中记录的要求。

同 key 的重复写、savepoint、读己之写和多次强制发布仍保留原来的 sequence/子批语义。一个事务可以对应多个 sequence 区间，区间之间可能有其他事务，不能合并成一个无空洞范围。也不能把整个事务改成单一 sequence 来省状态。

### 7.2 推荐的结构性优化

- 尽量以区间/页批处理现有状态，不先展开所有 sequence 再重新分组。当前 CSNLOG 已按页处理；新增目标是跨接口保留紧凑表示和消除重复工作，不是再次发明分页。
- 对稳定终态建立有界、可失效的派生事实缓存，让 Delta、Index、CUDesc 的读取复用；CSNLOG/既有协议继续权威。进行中和 committing 不当成永久结论；CSN 事实与某个 snapshot 的可见结论分开。
- 保留原有组提交，不额外引入为凑批而等待的层；尤其不能越过唯一性要求的显式发布时点。
- 不新增一套与 PG XLOG/WAL 平行的权威 Delta 事务日志。已有回放、two-phase、CSNLOG 和 MANIFEST 关系已经复杂，新物理段先使用原协议恢复和物化。

“以事务事实为单位”也不意味着每行增加一次全局 interval-tree 查询。CSNLOG 当前直接页定位有自己的成本优势；新的压缩/缓存表示必须同时评估随机查找、范围扫描和更新发布成本。

依据：[状态区间被展开的位置](/home/cky/h-rocksdb/utilities/transactions/gaussdb/callback.cc:59)、[CSNLOG 已有页批处理](/home/cky/h-rocksdb/utilities/transactions/csnlog/csnlog.cc:56)、[数据已写入后的提交路径](/home/cky/h-rocksdb/utilities/transactions/gaussdb/gaussdb_txn.cc:654)。access 已调用 DisableIndexing，不能把关闭 WBWI indexing 再算一次优化：[事务创建](/home/cky/gaussdb-read-reference/access/kvstore/kv_store.cpp:637)。

### 7.3 事务状态的长期保留也要全局看

CSNLOG 截断取决于所有 CF 的非零最小 sequence。即使 Delta 已经退休，长期 Index/CUDesc 中仍存在的老 sequence 也可能影响保留边界，需要分 CF 观测，不能只看 Delta 内存释放。

当前 compaction 已有在满足提交、snapshot、bottommost 等条件时把 sequence 置零的机制，应先确认其适用与推进情况，而不是再创造冻结协议或盲目强制全库 compaction。

依据：[跨 CF 的最小 sequence](/home/cky/h-rocksdb/utilities/transactions/gaussdb/db_impl_gaussdb.cc:55)、[已有置零条件](/home/cky/h-rocksdb/db/compaction/compaction_iterator.cc:1279)。这是需要观测的耦合，不是已证明的性能故障。

## 8. 进程级预算与推进保障应先于大规模新缓存

### 8.1 为什么不能继续只按每 bucket、每 CF 调参

当前 stage4 为 index CF 创建独立 cache，配置默认容量为 4 GiB。64 个这样的 bucket DB 对应 256 GiB 的名义 cache 容量，尚未计入其他 CF、事务缓冲和 reader 常驻元数据。容量不是已实际占用的 RSS，但这种配置方式不能代表进程已经有可控的总预算。

源码：[cache 创建](/home/cky/h-rocksdb/db/column_family.cc:450)、[默认容量](/home/cky/h-rocksdb/include/rocksdb/options.h:1506)。

推荐统一核算：

```text
总预算 = 事务/发布所需空间 + Delta 有效/历史/pin/空闲池
       + CUDesc 热集 + Index 查找与缓存
       + TableReader 常驻元数据 + flush/GC/compaction scratch
```

进程共享物理池/缓存预算，按 DB/CF 保留最小份额与公平性，剩余资源按收益分配。隔离预算不等于把不同 CF 的 payload 混在一个不可分拆的 owner 中；逻辑隔离和资源共享要同时存在。

### 8.2 按依赖安排后台工作

需要独立识别：提交/回滚等有界状态发布、CUDesc 更新与 Delta 删除、必要的本地物化/checkpoint、空间回收、Index 稳态整理、已授权的远端传输。使用共享且有界的执行资源，不能为每个 bucket 的每个 CF 新建一套线程池。

关键拓扑是：

```text
缺内存 → 阻塞新数据接纳
       → 仍需允许有界的提交/删除/描述更新或本地 spill
       → 消费和回收得以前进
       → 可用空间恢复
```

如果把所有操作按一个队列一起堵住，就可能阻断释放空间所需的操作。当前普通写和部分 WAL-only 路径都调用 DelayWrite，而 WriteBufferManager 还有跨 DB 的停写入口。因此两个 write queue 也不能自动等价于“提交永远不被数据压力阻塞”。

依据：[WAL-only 路径](/home/cky/h-rocksdb/db/db_impl/db_impl_write.cc:878)、[普通写压力和 WBM](/home/cky/h-rocksdb/db/db_impl/db_impl_write.cc:1195)、[停止等待](/home/cky/h-rocksdb/db/db_impl/db_impl_write.cc:1864)。这是源码显示的依赖边，闭环是否实际成立还需并发验证；不能当作之前现场永久 flush 停顿的新根因结论。

推进预留必须有界，并按整个合法 batch 计费。含大批 Delta Put 的混合事务不能因带一个 commit marker/CUDesc 就无限豁免；大事务需靠本地物化等路径腾位，不能等自己提交后才有空间继续写。

也不采用 CUDesc 永远最高优先级：它应有足够服务保障，Index 整理及消费者扫描也要保有进度，否则会制造新的饥饿。

## 9. checkpoint 与本地/OBS 放置如何配合

stage4 的显式放置是基础机制，**全局默认 Remote 保持不变**。性能配置中明确选择 Delta/CUDesc 或三个 CF 的 Local；按什么条件迁移是另一层授权配置，不能在底层偷偷加入按层自动上传。

保留当前 checkpoint 契约：在有界回收后，把边界内仍需保存的记录和状态物化到正常本地输出，正确发布恢复元数据。并发新写继续走既有边界，不等待未来某个 CU 被上层 merge。

这里的覆盖不是“刷过某个最大 sequence”就完成，而要覆盖其他段和其他 CF 中仍未物化的相关记录。RAM payload 释放也不授权直接推进 redo、LastPublishedSequence 或 CSNLOG 截断。

当前 checkpoint 明确 flush 三个 CF；access 传入的是 worker redo 的局部副本。只在 RocksDB 返回一个更老 redo，不能证明 PG 会为未物化数据保留所需日志。因此 WAL-only、假完成 flush、无限跳过 checkpoint 都不是推荐方案。

依据：[GaussdbTxnDB::Checkpoint](/home/cky/h-rocksdb/utilities/transactions/gaussdb/gaussdb_txn_db.cc:805)、[上层传参](/home/cky/gaussdb-read-reference/access/kvstore/kv_checkpointer.cpp:136)。

还要分别核算 compaction listener 的远端活动：参考 OnCompactionCompleted 会为退休输入写延迟删除记录。本地 payload 不上传，不代表这类请求已经消失。不得通过吞掉所有 listener 事件来“优化”；需在 RocksDB 层明确适配真实介质和外部退休事件，同时保留其他事件语义。

依据：[外部退休事件](/home/cky/gaussdb-read-reference/access/kvstore/kv_event_listener.cpp:35)。当前 stage4 的跨独立进程迁移协调边界也仍然适用，本文不把节点本地文件自动视为所有读者可达。

## 10. 备选结构比较与明确取舍

| 方案 | 能省掉的主要工作 | 仍然保留或增加的成本 | 选择 |
| --- | --- | --- | --- |
| 所有层 Delta SST 本地化 | Delta payload 的 OBS 传输 | arena 滞留、本地 flush 和 compaction | 已有基础，用作正确性与性能基线 |
| 只扩大 memtable / 延迟 flush | 某些提前物化 | 更大 RAM、旧视图 pin、checkpoint 突发，可能只是推迟欠账 | 不作为主架构 |
| CU 分段、消费后独立退休、本地兜底 | 短命 payload 的落盘和后续重写，消费范围的无关访问 | 新目录、所有权、覆盖与恢复集成 | **Delta 主目标** |
| 有序 key/version + 独立本地 payload 段 | spill 后的宽 value 重写 | 额外间接读取、格式适配、GC | 宽行且重写实测占主导后再选 |
| PG XLOG 直接作为 Delta 查询存储 | 可能省部分数据副本 | 日志寿命与随机读接口耦合，需完整恢复/查询协议，access 约束下未成立 | 不选主路径 |
| Index 全量延后批建 / 只保留 hash | 部分排序/维护 | 无法满足在线唯一性和有序扫描 | 排除 |
| 三 CF 各自更换为独立引擎并独立提交 | 局部自由度 | 原子可见性、恢复与上层协议被拆散 | 排除 |
| 共同事务 + 三种适配物理组织 + 全局预算 | 生命周期、状态和资源的重复工作 | 需要按阶段完成引擎内部协同 | **总体方案** |

## 11. 实施顺序由负载决定，但先建立共同基线

| 负载形态 | 首要工作 | 不应优先押注的工作 |
| --- | --- | --- |
| 大批 COPY，主体直接形成 CU | 事务发布与 Index 在线维护，CUDesc 热集/更新 | 宣称 Delta 优化覆盖全部 COPY |
| 小批持续写入，可及时 merge | 共同预算/推进保障、Delta 局部扫描与独立退休 | 继续给无效 payload 所在 arena 加内存 |
| 长事务或进行中记录使 CU 不能被消费 | 低写放大的本地物化、事务路径、保留历史隔离 | 等事务结束前本来就不可能发生的回收 |
| UPSERT、热点唯一键 | Index 查找/冲突路径、共同事务状态、Delta 操作历史 | 承诺消除上层 XID/PK 锁等待 |
| 长旧快照/长期 reader | 历史与当前工作集隔离，pin 计账，本地保留 | TTL 删除或把无人解引用当成 MVCC 已允许删除 |

建议按以下可独立评价的阶段落地：

**A：建立三 CF 的明确角色与进程预算。** 用已有 Local 配套建立三 CF 全本地引擎基线，再与混合放置比较。记录每种调用、强制发布、生命周期字节和资源等待；消除每 bucket 预算叠加的盲点，保证描述更新、状态发布和必要物化有进度。

**B：减少已经发生的重复工作。** 先做已有事务区间/终态事实的复用、CU 范围在子 iterator 创建前的剪枝、CUDesc 热集与 Index 范围局部性。保持当前 entry、日志和 SST 格式；测量稳定吞吐，判定后续主攻 Delta 还是 Index。这里的重点是减少跨结构反复工作，不是函数内几条指令。

**C：交付 Delta 分段所有权与独立退休。** 包含当前/历史视图、正常 Get/全版本读取、页复用计账、覆盖证明及本地兜底。初期保留标准 entry 编码和本地 SST；不能只实现快写而让删除、checkpoint 或旧视图退化。

**D：只有证据需要时才做物理格式第二次变化。** 比较宽 value 分离、专用 run 格式或更深的 Index 分区。避免同时换 Delta memtable、SST、CSN 状态和 WAL 格式，造成故障和收益都无法归因。

A/B 是最近一轮应优先形成的工程包，C 是预期结构性收益最大的 Delta 工程包。并非“先做很多微优化再考虑架构”，而是把目标结构需要的资源、可见性和评价基线先建立起来。

## 12. 如何判断它是否真的接近或超过本地原生架构

对照层次要分清：

1. 原生非分离 GaussDB 路径：目标对照，需要真实上层环境才能测量。
2. stage4 + 相同调用序列 + 三 CF 全本地：去除 OBS 差异，测下层引擎的额外成本。
3. 新结构 + 相同调用、事务、内存与 CPU/IO 预算：证明结构收益。
4. 明确启用混合放置后的新结构：量化还存在的远端成本及长期排空能力。

本地模拟可以证明 2/3 的引擎差异，不能替代 1；不把 SST reader 的约 0.2% CPU 对照推广成整条 SQL 入库性能结论。

模拟至少区分直写 CU 所对应的 Index/CUDesc 调用、小批 Delta 消费、长事务、大量唯一键、热点 UPSERT、长视图与 checkpoint。保留真实的 batch 发布频率和提交/prepare/rollback 边界；模拟最终 CU 构造时单列其代价，不把省略列存编码当成 RocksDB 加速。

每个稳定窗口与最终排空阶段至少同时输出：

- 已确认/已提交操作数、提交延迟和正确的可见结果；Put/s 单列。
- Delta 到达、消费、可安全回收、已回收字节；当前/历史/pin/待物化字节分开。
- payload 实际本地/OBS 读写、重写字节、请求/流计数及生命周期复制字节；日志与元数据另列。
- Index 的候选 run、查找与 compaction 欠账；CUDesc 的热集命中、版本链和更新等待。
- 各 DB/CF 的内存与常驻元数据总额、事务状态保留边界、推进类操作的等待。
- 停止生产者后的剩余工作与排空时间；只有有限队列、有限预算且欠账不持续增长的结果才叫可持续吞吐。

若 Delta 确实是主要成本，并且相当比例能在强制物化前被安全消费，C 阶段有机会通过省掉工作而显著缩小与本地原生路径的差距。若主体是直写 CU、唯一性等待或上层编码，优先级必须转向对应路径。当前没有新 profile 或全栈实测，不能给出保证超越原生的倍数。

## 13. 设计落地前必须固定的契约

- Delta/CUDesc key 的逻辑含义由参考调用可确认，但附件缺少有关 binpacker 头文件。CU 目录需稳定、验证过的 key/comparator 契约；不拿已移除的 `delta/delta_key.h` 硬编码为当前生产事实。未知格式继续通用路径。
- 引擎内部显式绑定 CF 角色；兼容已验证的现有命名/配置，不按 CF 数字编号或 `GetAllVersionsForDelta` 的函数名推断角色。该入口实际也用于 Index/CUDesc。
- 所有新 payload 所有权要覆盖普通/反向/全版本 iterator、PinnableSlice、flush、checkpoint 与恢复。只 pin 当前正在读的段不够，旧 iterator 以后可能到达的范围也需有对应目录/视图保障。
- 不改变上层什么时候选 CU、什么时候能 merge、什么时候提交，以及 XID/CSN/命令语义。本地介质可靠不意味着这些软件生命周期条件可以省略。
- 保留 stage4 现有修改，不提交本轮设计之外的代码。后续实现按上述 A/B/C/D 分阶段比较，不能用一个大补丁混合证明所有收益。

本轮产物仅为本文。架构上的推荐已经收敛，收益大小与阶段排序仍应接受相同负载、相同资源预算下的反证。

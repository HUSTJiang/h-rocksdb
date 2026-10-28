# 按 GaussDB 入库实际调用路径确定 RocksDB 优化次序

日期：2026-10-28。本轮基线：stage4，`0710bba`，开始时工作树干净。只读本地 gaussdb-read-reference，只修改 h-rocksdb；不运行测试、SQL、生成器或 benchmark，不访问网络或真实 OBS，不提交。

本文修订 [架构迭代](ingest_engine_architecture_iteration_20261028.md) 的优先级：**对附件中的带主键正常插入，先处理 Index 唯一性访问及其驱动的逐条事务数据发布，再处理 Delta 全生命周期；常规 CUDesc 新增维护排后。** 这不是根据 CF 体积排序，也不把调用次数写成 CPU 时间百分比。

## 1. 可证明的数量和不能静态确定的数量

源码可以确定正常分支的一次操作发出哪些调用、循环次数如何随行数/CU 数增长、哪些操作强制发布，以及代码无条件构造了哪些对象。

仅凭这些文件不能确定真实的 Delta 分流比例、平均 CU 填充、缓存命中、冲突重试、压缩/compaction 放大、后台重叠及 CPU/等待耗时占比。下文给出明确条件下的计数和成本表达式，不声称已有运行时 profile。

必须区分三个动作：

| 动作 | 频率来源 | 不等同于 |
| --- | --- | --- |
| Transaction::Put/Delete | 每个 KV 记录进入事务缓冲 | 写完一份 SST |
| FlushWriteBufferToDB | 显式 needFlush、阈值、prepare 等边界 | SST flush，也不等于 SQL COMMIT |
| memtable flush / compaction | 容量、checkpoint、后台维护 | 每次唯一性检查或每行一次 |

同一 `dbID` 内三个 CF 复用事务，因此一次缓冲发布也可能带有其他 CF 的记录；不能把整个发布的耗时重复计入三个 CF。

## 2. 唯一索引：逐行检查和逐行数据发布

正常成功、无冲突、无 savepoint 的一次唯一索引插入，调用链是：

```text
上层 index_insert → clsminsert → LSMInsertCommon
  → KVHandle::TxnPutIfUnique
      GetAllVersionsForDelta(Index CF)
      RegisterAllversionIterator
      SeekToFirst / Valid / 可选 Entry
      销毁检查 iterator
      KVStore::TxnPut(..., needFlush=true)
        Transaction::PutUnlock
        Transaction::FlushWriteBufferToDB
          WriteImpl → 本批 sequence 的 AddWritten / CSNLOG → memtable
```

每个成功唯一索引项至少有一个独立的检查请求、一个 Put 和一个非空缓冲发布请求。若上层等待其他 XID 后重查，检查请求更多。写线程可能把多个并发请求组合写日志，但不能把调用次数、WAL 物理写次数、Sync 次数和 OBS 请求次数视为相等。

批量入库也没有天然绕开这一逐行路径：[InsertNotPsortIdx](/home/cky/gaussdb-read-reference/access/cstore/cstore_insert_delta.cpp:675) 遍历每行调用 index_insert；[LSMInsertCommon](/home/cky/gaussdb-read-reference/access/clsm/clsm.cpp:38) 对唯一检查进入 [TxnPutIfUnique](/home/cky/gaussdb-read-reference/access/kvstore/kv_handle.cpp:300)。[KVStore::TxnPut](/home/cky/gaussdb-read-reference/access/kvstore/kv_store.cpp:660) 明确在 needFlush 时调用缓冲发布。

设成功新插入 N 行，每行有 U 个需要维护的唯一索引、K 个总索引，忽略冲突/重试：

```text
Index Put 请求              = N × K
Index 唯一性检查请求          = N × U
由成功唯一插入驱动的发布请求   = N × U
```

普通非唯一 Put 是否立即发布，还依赖缺失头文件中的默认参数及调用分支，不能从“省略 needFlush 实参”直接认定 true 或 false。上式只对明确的唯一分支计账。

### 两项容易错算的成本

**空查也有迭代器成本，但不必有 CSN 查询。** 当前全版本 iterator 构造 NewInternalIterator；原 L0 路径为全部文件建立 table iterator，再 Seek/检查范围。可是 FindValidImpl 在范围不匹配时先退出，随后才查询 CSN。真正不存在的键不能被粗算成“一次唯一检查必有一次 CSNLOG 读取”。因此新键批量入库优先减少候选文件/迭代器工作，而非先为它加一个最终可见值缓存。

**最终 COMMIT 和每条数据发布是不同频率。** AddWritten 在数据发布回调执行，prepare/commit/abort 对历史 sequence 范围的处理发生在各自阶段。回调保存的是 map 常量引用，不是每个 Put 都复制整张事务 map；普通 Write 回调也不会每次把全部历史范围展开。

依据：[全版本构造与范围/CSN 顺序](/home/cky/h-rocksdb/utilities/transactions/gaussdb/utils/all_versions_iterator_impl.cc:12)、[原 L0 iterator 构造位置](/home/cky/h-rocksdb/db/version_set.cc:1934)、[发布及回调](/home/cky/h-rocksdb/utilities/transactions/gaussdb/gaussdb_txn.cc:331)、[回调引用及状态操作](/home/cky/h-rocksdb/utilities/transactions/gaussdb/callback.h:104)。

## 3. Delta：逐条 Put，批尾发布，消费后还有逐条扫描与删除

[InsertMultiOprToHstoreOpt4LSM](/home/cky/gaussdb-read-reference/access/clsm/clsmdelta.cpp:121) 对 B 条记录执行 B 次 TxnPut，只让最后一条 needFlush=true。参考配置的 default_write_batch_flush_threshold=0，未覆盖该配置时不会再因这个阈值提前下刷。

对 N_D 条经该批路径进入 Delta 的新记录：

```text
Delta Put 请求               = N_D
批尾显式缓冲发布请求          = 非空批数
之后消费扫描访问量            ≥ 被消费的物理记录数（重试/版本可增加）
精确清理 Delete 请求          = HtapMergeCleanCU 实际 tidNum 之和
```

清理 Delete 走 Transaction::Delete，KVStore::TxnDelete 本身没有每 key 调用 FlushWriteBufferToDB，因此不能把 N 次清理 Delete 再直接算成 N 次独立发布。prepare、显式其他发布或实际配置的阈值仍会切分缓冲。

单行 Delta 写入没有显式传递 needFlush；其默认参数在附件缺失的声明中，不将单行分支强行套成批尾模型。

Delta 的单位记录更宽，且有写入、消费、删除和可能的后台重写。即使 Index 前台独立请求更多，也不能据此判定 Delta 字节成本或后台 CPU 更小。SQL UPDATE/DELETE 还可能生成操作历史，不能把一个 SQL 目标行机械等同于一个物理 Delta key。

依据：[批写调用](/home/cky/gaussdb-read-reference/access/clsm/clsmdelta.cpp:121)、[消费清理](/home/cky/gaussdb-read-reference/access/cstore/cstore_htap_buffer_automerge.cpp:624)、[Delete 接入](/home/cky/gaussdb-read-reference/access/kvstore/kv_store.cpp:1051)、[参考阈值](/home/cky/gaussdb-read-reference/access/rocksdb/dbmgr/kv_conf_types.cpp:37)。

## 4. CUDesc：常规新增描述按 CU/列计数

普通列模式下，SaveAll 为未删除且实际写出的列调用 SaveCUDesc，再保存虚拟列描述；这些新增描述在 CLSM 路径进入 ClsmCudescInsert(checkUnique=true)。每个描述也会独立做唯一性检查、Put 和发布，不能误认为“整个 CU 的描述只发布一次”。

但数量级与逐行 Index 不同。设实际形成 G 个 CU、每 CU 写出 C 个普通列描述，另有 A 个描述，常规新增：

```text
CUDesc 新增 Put / 唯一检查 / 成功发布次数 ≈ G × (C + A)
```

普通列模式只计普通列和一个虚拟列时 A=1；其他存储模式、特殊描述及后续更新另计，不固定成所有配置均为 C+1。

**条件算例：** N=1 亿、一个唯一索引、C=10、单写入流每 CU 按 R=60000 行装满：G=ceil(N/R)=1667，CUDesc 新增描述 18337 条；Index 则约 1 亿次唯一检查和 1 亿次独立发布。两者检查次数比约为 5453:1，CUDesc 检查数约为 Index 的 0.0183%。这不是 CPU 百分比。

R=60000 是容量算例，不是实际填充率。多表/bucket 应分别求 ceil 后相加；小 CU、频繁删除位图更新、读取热集未命中或远端长尾都可能提高 CUDesc 的重要性。其读取还受扫描范围和上层缓存影响，不能静态写成“每 SQL 行读 C 次 CUDesc”。

依据：[逐列保存](/home/cky/gaussdb-read-reference/access/cstore/cstore_insert.cpp:778)、[SaveAll](/home/cky/gaussdb-read-reference/access/cstore/cstore_insert.cpp:888)、[描述落入 CLSM](/home/cky/gaussdb-read-reference/access/cstore/cstore_am.cpp:4733)、[描述的唯一性分支](/home/cky/gaussdb-read-reference/access/clsm/clsmcudesc.cpp:10)。

## 5. 附件写入工作负载的具体放大

`tpcc_lsm_upper_workload.txt` 的生成器每个 SQL 事务实际包含：

| SQL 操作 | 目标数 | 与三个 CF 的关系 |
| --- | ---: | --- |
| order_line INSERT | 500 | 一份主键索引；Delta 是否参与依上层分流 |
| stock UPDATE | 300 | 先找旧行，产生相应更新；不能按 300 个普通 INSERT 计数 |
| orders UPSERT | 200 | 主键检查，分为新插入或冲突更新 |
| new_order INSERT | 200 | 一份主键索引；生成器说明文字漏列了这一项 |
| 合计 | 1200 个操作目标 | 不是 1200 个已测得的物理 KV |

默认 16 客户端 × 每客户端 100 事务 = 1600 个 SQL 事务。成功、无冲突且 UPSERT 走新插入分支时：900 个新索引项/事务，对应整轮约 **144 万次 Index 唯一检查、144 万次 Index Put、144 万次由此驱动的缓冲发布**。即使不对 UPSERT 新插入作假设，700 个普通 INSERT/事务也已有 112 万个新键候选。

300 个 stock UPDATE/事务合计 48 万个目标；其查找由执行计划决定，不能算成精确 48 万次 Get。更新未修改主键列，也不能单凭 SQL 文本声称下层没有任何 Index 维护。失败语句、冲突分支、重试和重复执行会改变上述正常分支计数。

最终 CommitWithCsn 是按实际触及的 DB 事务对象发生，不是按每 CF、每行发生；一个 SQL 事务触及的 DB 数不能直接用 warehouse 数代替。

附件脚本的 `TOTAL_BATCHES * 1000 / WRITE_MS` 是事务/秒的毫秒换算，不能把其中 1000 解释成“每事务恰好 1000 行”；生成器另有一个遗漏 new_order 的 total_rows 口径，不能用它做完整行数分母。本轮未修改或执行附件。

依据：[参考 SQL、DDL、默认并发与生成器](/home/cky/gaussdb-read-reference/tpcc_lsm_upper_workload.txt:1084)、[按 DB 提交](/home/cky/gaussdb-read-reference/access/kvstore/kv_xact.cpp:185)。

## 6. 开销归账与优先级

避免重复统计，可以把 CPU 分成：Index 候选定位/版本判断、各 CF 的缓冲追加、共同数据发布、最终事务状态、Delta 消费/清理、后台编码/整理。共享发布的成本按实际承载字节和批次统计，不能既算进 Index 包含耗时，又完整加一次“事务耗时”。CPU、等待时间和并发后台的墙钟时间也不能直接相加成占比。

对一次成功带主键的新插入，前台关键成本可表达为：

```text
N × U × 唯一检查成本
+ N × K × Index 追加成本
+ N_D × Delta 追加成本
+ F_data × 共同发布固定成本 + 发布字节处理成本
+ G × (C+A) × 描述维护成本
+ T_DB × prepare/commit 状态成本
+ 另计的消费、清理、flush、compaction
```

因此这一轮排序收敛为：

| 次序 | 优先路径 | 源码理由 |
| --- | --- | --- |
| P0 | Index 唯一性候选访问 + 逐条数据发布 | 带唯一键的成功插入是 N×U 次请求；即使 Delta 被直写 CU 绕开也仍存在 |
| P1 | Delta 的宽 payload 写入、消费扫描及安全回收 | 大量字节和生命周期重复工作，可能在实际分流/行宽下成为第一瓶颈 |
| P2 | CUDesc 的常规新增维护 | 常见装满 CU 下按 G×C 摊销；保留正确性和推进资源保障，不先整体重写引擎 |
| 按场景提升 | CUDesc 热点更新、冲突 Index、长历史/后台整理 | 输入特征和单次成本改变后再提升；不凭 CF 大小直接定时耗 |

无唯一索引、history 表、宽行 Delta 或严重后台积压不套用固定 P0 结论。在“不跑测试、仅源码”的约束下，不能给出 Index 占 CPU 70% 等数字，更不能保证上述候选必然对应现场最大墙钟占比。

## 7. 本轮代码：先省高频路径中能静态证明多做的工作

### 7.1 Index 不重叠 L0 改为单条有序流

原路径为 L0 的每个 SST 建 table iterator，再放入合并堆；对 N_U 次唯一检查，构造工作随 N_U×F0 放大。

新路径在 Version 发布时复用已有的 L0 排序，并用真实 comparator 检查**包含 range tombstone 的完整 user-key 边界严格不重叠**。仅 Index、无 user timestamp、原加速开关启用且至少两个合格文件时，保存一份有序视图。原 L0 文件次序、真实层级和 compaction 规则不变。

读取使用现有 LevelIterator：一条 L0 子流，Seek 时二分定位并按需打开文件；旧视图/反向/范围/可变 bounds 与 range tombstone 处理复用原有实现。分配合并堆容量也按一条流计算。原 L0 metadata pin 参数原值传递，避免改为懒打开时丢失缓存配置。

严格 user-key 不重叠比原先内部 key 不重叠更强：同 user key 多版本分布在不同文件、逻辑 comparator 相等或 tombstone 边界接触，都走原多路合并。重叠 L0 不承诺收益；本轮没有重造一个未经验证的唯一性/MVCC 算法。

静态可证明的是合格布局下每次构造从 F0 个 L0 table iterator 变为一条 LevelIterator，打开/访问随实际扫描需要发生；不可声称已测得吞吐增幅。额外有序描述数组按 Version 持有并由其 arena 计账，不为每个 SQL key 排序。

### 7.2 连续 sequence 状态直接按范围登记

原 AddWritten 每次构造 vector(batch_cnt)、iota，再让 CSNLOG 按页遍历；单子批发布也有数组分配。新接口直接传 `(start,count)`，在 CSNLOG 内按页分段，并复用同一页更新实现。

更新的 sequence 精确等于原 `start+i, 0≤i<count`；不合并不同事务之间的空洞，不减少状态槽更新，不改变 CSN 编码、已有 Extend 边界、每页锁次数、dirty 标记和可见性发布时间。稀疏数组接口保留，prepare/commit/rollback 的其他路径未改为逐范围反复加锁。

收益证据是源代码上少了一次数组构造及其填充/销毁，发生在高频数据发布而非只发生于最终 COMMIT；这不等于已经测出显著端到端加速。

## 8. 验证、边界与记录

遵照要求，不新增或执行测试，不运行已有 160 项验收，也不启动 benchmark、SQL 或 workload generator。只编译 `rocksdb` 库并做源码差异/静态审查。编译通过只能证明构建和类型链路，不是并发或性能验证。

编译/静态记录目录：[build-stage4/logs/ingest-call-cost-20261028](../build-stage4/logs/ingest-call-cost-20261028)。

两次库编译及 `git diff --check` 均通过。原始构建输出、关键命令、参考文件哈希与最终静态审查分别保存在该目录的 `build-*.log`、`commands.log`、`static-review.json` 和 `review.md`。

本轮不修改 access、不访问真实 OBS、不提交。保留 `0710bba` 中既有 SST 配套及旧设计文件；架构文档仅增加本次优先级修订入口。未把本轮读路径优化当作旧现场永久 flush 停顿的根因证明。

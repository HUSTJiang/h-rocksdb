# 8 并发纯 RocksDB 存储行为基准

负载强度、总量建议、统一测量边界及尚未激活的迭代目标见 [负载模拟说明书](rocksdb_workload_simulation_manual.md)。

通用目标为 `gaussdb_storage_bench`，原入口 `gaussdb_read_chain_bench` 同样保留；两个入口使用同一实现，不依赖 SQL 解析器、RapidJSON 或 GaussDB 进程。两类负载可以分开测，各自统计完整调用链的吞吐和延迟：

| 参数 | 每次查询的 RocksDB 调用链 |
| --- | --- |
| `--benchmarks=index_point` | Index `Get` → 解码 TID → Delta offset 前缀 `NewIterator/Seek/Next` → CUDesc `Get` |
| `--benchmarks=index_scan` | Index `NewIterator/Seek/Next` → 对每个命中 TID 执行同一套 Delta、CUDesc 操作 |

Delta 和 CUDesc 共用同一实现。扫描类命中多个行时，Delta 操作按行执行，CUDesc 按表、CU、所需列在**单次查询内**复用。不存在基准侧的跨查询元数据缓存。每条完整查询持有一个原生 RocksDB Snapshot，所有 CF 使用同一快照，查询结束释放。

默认依次运行两类，每类 8 个查询线程、30 秒，分别输出结果；也可以只选其中一类。始终每个线程同步执行一条完整链，再开始下一条，没有跨查询批处理或并行拼接 Get。

## 使用方式

以下是运行示例，编写工具时没有执行这些命令对应的负载。

先生成一次数据，不计入读性能。准备模式要求目录不存在，不会删除已有数据库：

```sh
build-stage4-lifecycle-release/gaussdb_read_chain_bench \
  --db=/tmp/read-chain-fixture --mode=prepare
```

单独测两类，复用同一份 SST 数据：

```sh
build-stage4-lifecycle-release/gaussdb_read_chain_bench \
  --db=/tmp/read-chain-fixture --mode=read \
  --benchmarks=index_point --seconds=30

build-stage4-lifecycle-release/gaussdb_read_chain_bench \
  --db=/tmp/read-chain-fixture --mode=read \
  --benchmarks=index_scan --seconds=30
```

`--threads=8` 可显式传入，其他并发数会被拒绝。`--reads=N` 指定每类负载总查询数，替代按秒运行；8 线程均分次数。`--warmup=100` 是每线程预热查询数，预热不计入统计。`--sample=64` 表示每 64 条完整查询采样一次延迟；P50/P95/P99 为整条链的采样墙钟延迟，包含快照获取和释放。输出另列 Index Get/Seek/Next、Delta Seek/Next/返回条目、CUDesc Get、读取 value 字节数与校验和。Next 计实际调用次数，包括使游标离开当前范围的最后一次 Next。

默认随机选择合法主键，不是不断读取同一个固定 ID。每线程独立随机数状态、操作计数和延迟样本，计时阶段没有 SQL 模型锁、提交锁或基准侧每查询共享计数器。

## 两类查询的组成

来源是 `gaussdb-read-reference/test/workload/query/04_query_point_lookup.sql`。完整索引键使用 Get；省略时间戳后缀的键必须走前缀游标。

| 类别 | 覆盖参考查询 | 行为 |
| --- | --- | --- |
| `index_point` | Q1–Q5、Q10–Q14 | warehouse、district、customer、item、stock 的完整主键；类内均匀随机选择 10 个查询模板 |
| `index_scan` | Q6–Q9、Q15 | orders/new_order/order_line 的部分主键；类内均匀随机选择 5 个模板。Q9 返回一个订单的全部行，其余返回一行 |

投影列数来自 SQL，决定 CUDesc 访问数量。另外读取一个合成的虚拟描述符，用于表示行删除信息。索引键采用 reference 语义比较器的数值键模型，包含数据库/关系元数据、复合主键和时间后缀；不是 GaussDB KVPack 的逐字节复刻。Delta key 为 `dbid/relid/cuid/offset/event`（28 字节），行前缀 20 字节，Delta prefix extractor 为 CU 前缀 16 字节。CUDesc key 为 `dbid/relid/column/cuid`。

可用 `--benchmarks=q9` 等单独定位某个模板，也可用 `--benchmarks=point` 诊断 15 个模板的均匀混合；两者不改变默认的分类测量方式。

## 数据与配置

默认规模：8 个 warehouse、每 warehouse 10 个 district、每 district 3000 个 customer 和 1000 个 order、每 order 10 行、10000 个 item。stock 按 warehouse × item 生成；另生成无主键索引的 history。CU 固定按 60000 行划分，没有通过扩大 memtable 提升读表现。

默认 25% 的行有 Delta 记录，每行 3 个不同 event key。逐代写入并 flush，默认其中 50% 的有历史行在最后一代删除 event=1，保留后续 event，覆盖跨 SST 的 data/delete（consume）读取。事件值包含 TID、合成列值、event 和填充载荷。读取时检查历史条目数量、顺序、最终 event 和 TID，防止漏读/误读直接变成吞吐收益。**这不替代事务、CSN 或恢复正确性测试。**

所有 CF 共用同一个 HyperClock 对象，默认 6 GiB，可用 `--cache_bytes` 调整。没有 Delta/Index/CUDesc 独立缓存。Delta write buffer 为 256 MiB，其余为 64 MiB；Delta 使用当前 DeltaCu memtable、Index 使用 KVPack 语义比较器；Index 和 Delta 采用各自 prefix extractor，Bloom 和当前 CF 加速路径保持启用。自动 compaction 关闭，避免测试中数据布局持续变化；准备阶段禁止 L0 write stall，以保留多代布局。这是可控读基准配置，不声称完全复刻 GaussDB 的所有 OPTIONS。

`--mode=read` 使用 OpenForReadOnly，不进行写入。`--mode=prepare_read --memtable_tail=1` 可在新目录生成数据后直接读取，将最后一代留给普通写缓冲策略管理。大数据集可能自行触发 flush，因此不能保证最后一代全部驻留内存。每次运行输出各 CF 的 memtable 字节数、SST 字节数、L0 文件数供核对。`prepare_read` 有准备阶段留下的缓存热度，不能称为冷启动测试。

规模和历史参数可通过 `--warehouses/--districts/--customers/--items/--orders/--lines/--cu_rows`、`--delta_percent/--events/--consume_percent` 调整；value 大小通过 `--delta_value_bytes/--cudesc_value_bytes` 调整。参数保存在数据库 manifest 中，重开时必须匹配；缓存大小、时长等测量参数可以改变。8 线程查询在同一个 DB 上竞争，同一份数据并发读取，不模拟多 bucket 路由。

## 可选 Stock-Level 组合链

`--benchmarks=stock_level` 按 `05_query_stock_level.sql` 的索引嵌套循环形态构建：

1. 两次 district 完整读取链，取得 `d_next_o_id - 20` 和 `d_next_o_id`。
2. 一次有上下界的 order_line Index 范围扫描，覆盖最后 20 个订单。
3. 每个命中行读取 Delta/CUDesc，生成该行 item ID，再执行 stock 的 Index Get、Delta、CUDesc 完整链。
4. 按 quantity < 15 过滤并计算 DISTINCT item 数，加入校验和。

默认每条组合查询扫描 200 个 order_line，执行 200 次 stock 行读取。没有跨行合并 stock Get。它是明确指定的存储访问计划；实际 SQL 是否选中该计划仍需 EXPLAIN 确认。

## 测量边界

基准保留 RocksDB 的查找、快照、游标生命周期、key/value 编解码、CUDesc 查询内复用和最少结果校验。没有 SQL 解析/优化/执行器调度、GaussDB TransactionDB/CSN 可见性回调、分布式通信、CU 数据文件读取/解压或提交落盘。无 Delta 的 base row 列值由 TID 确定性生成，用来构造下一次 stock 查找，而不是模拟真实 CU payload IO；CUDesc value 是合成描述符，不能把其耗时当成完整列存取数耗时。

因此结果回答的是：**8 并发下，两类完整 RocksDB 调用链各自能达到多少查询吞吐、延迟和操作放大。** 它不能直接预测 SQL 总用时，也不验证事务隔离协议。当前仅完成实现和编译，尚未运行负载。fixture 格式已升级到 v2，旧版 v1 数据目录需另建新目录重新准备。


## 三类纯 RocksDB 写负载

三类分别执行，每次使用一个**不存在的新目录**，默认都是 8 并发，所有 CF 共用 6 GiB HyperClock。它们从 reference 的 `run_setup.sh`、`gen_workload.py`、`gen_workload_delete.py` 以及 access 的 Delta/Index/CUDesc 路径抽象而来。

```sh
# Delta 批量入库，以及读取 Delta 后的主键索引构建
build-stage4-lifecycle-release/gaussdb_storage_bench \
  --db=/tmp/storage-ingest --mode=write --benchmarks=ingest

# 并发混合插入/更新/UPSERT；准备数据不计入计时
build-stage4-lifecycle-release/gaussdb_storage_bench \
  --db=/tmp/storage-mixed --mode=write --benchmarks=concurrent_write --seconds=30

# 删除阶段及伴随更新；准备数据不计入计时
build-stage4-lifecycle-release/gaussdb_storage_bench \
  --db=/tmp/storage-delete --mode=write --benchmarks=delete --seconds=30
```

这三条命令只是使用示例，本轮没有执行负载。

### 入库 `ingest`

真实 HTAP/CLSM 入库需要写 Delta，不能默认简化成写 CUDesc。reference 的 `access/cstore/cstore_htap_am.cpp` 中，`HtapInsert::InsertBatch4Opt` 将批次序列化，逐行设置 `InsertType`、eventseq=1，然后通过 `InsertMultiOprToHstoreOpt4LSM` 调用 Delta 的 TxnPut。`run_setup.sh` 在 COPY 完成后才创建八张表的主键。

基准现在固定按这条路径抽象为两个阶段，不再需要额外开关开启 Delta：

1. `ingest_delta`：8 个线程按 `--batch_rows=256` 批量写 Delta insert-event。每行一个 28 字节的 `dbid/relid/cuid/offset/event=1` key，value 包含合成行数据。每行实际调用 `Transaction::PutUnlock`，每批最后一次调用 `FlushWriteBufferToDB`；此时索引尚未建立，不提前写 Index。
2. `ingest_index_build`：8 个线程分片读取入库数据，默认读取 merge 后的 CUDesc；关闭 merge 或保留未合并尾 CU 时，扫描对应 Delta，以实际返回的行数据/TID 生成主键；每个主键都通过 `TransactionDB::GetAllVersionsForDelta` 创建有上下界的全版本迭代器，`RegisterAllversionIterator → SeekToFirst` 检查唯一性，随后 `PutUnlock(Index) → FlushWriteBufferToDB`。不是只从预先知道的行号生成 Index Put 而省略读取源数据。history 没有主键，不生成虚构的 Index。

默认第一阶段每满 60000 行就包含一次同步 merge，并额外合并尾 CU。两阶段有明确的先后屏障。入库使用组件自身 `TransactionDB` 的 GAUSSDB write policy，不把实际事务写缓冲路径替换成普通 DB::Write。默认每个 CU 的入库和 merge 分别使用事务；关闭 merge 时按 worker/table 使用入库事务。事务包含 `BeginTransaction/SetName`，阶段内按 needFlush 边界刷写，并执行 `Prepare/CommitWithCsn`。8 个线程模拟并发数据流，事务数量由表与分片决定，不声称与某个实际 bucket 分布逐项相同。结果分别输出耗时、Delta Seek/Next/Put、Index Put、全版本唯一性 Seek、Begin/Commit 次数，并给出 `combined_foreground_seconds`。索引构建检查每个扫描分片的事件序号、TID 顺序和行数，以发现遗漏。入库使用配置中的**有限数据规模**，不按 `--seconds` 反复覆盖同一批键；通过 warehouse/items/orders 等维度扩大规模，不接受 `--operations` 限制半截导入。

默认开启上层 merge（`--merge_every_rows=60000 --merge_tail=1`），覆盖 Delta 写入、CUDesc 发布、Delta 消费和后续索引构建的纯 RocksDB 调用链。CU ID/offset 由基准分配，省略上层空间分配器及关系首次初始化扫描。已核对 `HtapInsertSpcMgr::MarkMaxCuidIfNeed`：`RelationIsClsmEnabled(rel)` 会直接返回，因此不人为加入该分支的 CUDesc 最大编号持久化操作。默认将 CUDesc 写入与 Delta 历史消费计入成绩；只有显式 `--merge_every_rows=0` 才排除这两类操作。真实环境若在建索引前已发生 merge，源扫描会混合 CU 与 Delta；基准开启 merge 后也按 CUDesc 判定来源，不再强制所有行来自 Delta。小批 INSERT 时索引已存在的 Delta+Index 同批写入，则由 `concurrent_write` 覆盖。

### 并发写入 `concurrent_write`

保留 reference 各类语句比例，以 `--order_batch=N` 为一轮，默认 N=4，可设为 reference 的 200；N 必须是 4 的倍数。

| 一轮中的行为 | 数量 | 原生 RocksDB 行为 |
| --- | ---: | --- |
| order_line 批量 INSERT | 10N 行 | Index 唯一性 Get → Index Put + Delta insert-event Put，整条 INSERT 一次 WriteBatch |
| stock 单行 UPDATE | 10N 次 | Index Get → Delta 前缀游标 → CUDesc Get → Delta update-event Put，每条 UPDATE 一次 Write |
| orders UPSERT | N 次 | 完整主键 Get 未命中 → Index Put + Delta insert-event Put，每条语句一次 Write |
| new_order 批量 INSERT | N 行 | 唯一性 Get → Index Put + Delta insert-event Put，整条语句一次 Write |
| warehouse/district/customer UPDATE | N/4、N/4、N/2 次 | 完整定位/读链 → Delta update-event Put，各自一次 Write |
| history INSERT | N 次 | Delta insert-event Put，每条语句一次 Write，无 Index 操作 |

orders 使用生成器首次插入的新键分支，不伪称已经覆盖 UPSERT 冲突更新分支。所有 UPDATE 都是非主键列更新，不凭空增加 Index 重写。索引和事件 value 是合成编码，保留键形态、事件序列和可配置 value 大小；没有真实 SQL 类型序列化。

每线程独立生成新键和 event；被 UPDATE 的已有行按 rowid 对 8 取模归属，线程间互不更新同一行。它测 8 个客户端提交到同一个 RocksDB 的并发能力，忽略 SQL 行锁冲突和外部事务调度。循环持续添加 Delta 历史，读放大随运行长度增长，这个增长会真实影响后续吞吐。

### 删除 `delete`

每轮按相同比例执行：删除 order_line 10N 行、更新 stock 10N 行、删除 new_order N 行、更新 orders N 行，再更新 warehouse/district/customer 并删除 history N 行。

- order_line/new_order：Index 范围游标定位 → 每行 Delta/CUDesc 读链 → Index Delete + **Delta 删除事件 Put**，整条范围 DELETE 一次 WriteBatch。SQL 删除与 Delta 物理回收的 native Delete 分开建模，不能混为一种行为。
- orders 范围 UPDATE：主键中 `o_c_id` 排在 `o_id` 前面，保留 district 的 Index 前缀扫描与 o_id 过滤，不把它虚构成紧凑的 o_id 范围查找；命中行继续执行完整读链和 Delta 更新事件写入。
- history：没有主键索引，不使用 Index Get。每条 DELETE 枚举 history 的一列 CUDesc，再对合成谓词选定的 TID 读取 Delta/CUDesc 并追加删除事件。真实列文件的谓词求值、CU 解压不在本基准中；这里是明确的存储行为模板，不是对未知执行计划和 CUDesc 上层缓存的逐调用复刻。history 删除按命中行建模，没有复刻生成器可能出现的时间戳未对齐空删除。

删除模式未显式指定 `--lines` 时，自动使用每订单 `10*order_batch` 行，匹配生成器“一条 DELETE 删除同一订单多行”的形态。显式指定时要求匹配这个数量。每个线程在自己的 warehouse 中依次消费互不重复的目标范围；history 需要 customers>=orders。目标耗尽便停止并报告 `exhausted_workers`，不会靠反复删除已不存在的键制造高吞吐。可扩大 orders/districts 配置来增加有效删除规模；`--operations=N` 可指定总共执行的混合轮数，8 线程均分。

### 计时与边界

混合写入和删除先在新目录创建数据，完成准备阶段的 compaction，再计时。准备阶段不属于负载成绩。写阶段启用 RocksDB 自身自动 compaction 和正常的 L0 slowdown/stop 阈值，不沿用只读布局的无限 L0 宽容策略。写负载不做改变数据库状态的预热，因此 `--warmup` 仅适用于读负载。

默认 `--wal=1 --sync=0`：保留 RocksDB WAL 写入，不做每条语句同步 fsync。`--wal=0 --sync=0` 可单独测去掉 WAL 后的 native 写入上限；`--wal=1 --sync=1` 包含 RocksDB 自己的同步落盘。不存在 GaussDB XLOG、额外 journal fsync、客户端提交串行锁或外部列文件 IO。三个配置不能直接混在一起比较。

读、混合写入、删除模板继续使用原生 DB/Snapshot/WriteBatch 路径。**入库模板已单独改用实际 GAUSSDB TransactionDB API**，保留该组件内部的写批次、显式刷写、唯一性全版本迭代器、Prepare 和 CommitWithCsn 开销。外部 XLOG/manifest-to-XLOG 关闭，CSN 由原子计数器提供，无外部 journal 和提交串行锁。最老 XID 由当前 8 个工作线程的活动事务维护并发布为一个原子标量，避免固定 xmin 永久钉住已消费历史；只在事务开始/结束更新活动集合，不在每次行读取中扫描线程。它用于测组件性能，不用于证明上层事务协议。

结果包含：

- 完整轮次或入库批次的吞吐、逻辑行吞吐、原生 Write 次数/秒、逻辑 key/value MiB/秒；入库的 writes 特指显式 `FlushWriteBufferToDB` 调用次数，Prepare/Commit 的内部额外写入不冒充显式调用计数，但耗时计入前台总时间。
- Index/Delta/CUDesc Put、Delete，以及读链中的 Get、Seek、Next 计数。
- 完整混合轮/删除轮的采样 P50/P95/P99；入库采样单位为 Delta 写批次或 Delta 扫描加 Index 写批次。**不将整轮延迟冒充单行延迟。**
- 计时外的各线程末次写入值/索引删除抽样校验。范围删除和 orders 更新还检查每轮命中数量，不把漏读当作性能收益。
- `post_measurement_flush_seconds` 单列末尾 memtable flush 用时，前台吞吐不隐含“全部已落 SST”。该 flush 不等于等待全部后台 compaction 完成。

混合/删除目录标为 write-fixture，入库目录不生成 read-chain manifest；它们不能作为静态 read-chain fixture 继续读取，以免沿用已失效的原始历史数量断言。当前只做编译检查，没有运行任何新增负载，也没有新增实测性能结论。


## 入库调用核对表

| reference 位置 | 实际调用 | 本工具入库模板 |
| --- | --- | --- |
| `cstore_htap_am.cpp:1633` InsertBatch4Opt | 生成 InsertType/event=1，批量进入 Delta | event=1 的 28 字节 Delta key，合成 row value |
| `clsmdelta.cpp:118` InsertMultiOprToHstoreOpt4LSM | 每行 TxnPut，仅最后一行 needFlush | 每行 PutUnlock(Delta)，每批一次 FlushWriteBufferToDB |
| `kv_store.cpp:660` TxnPut | dbTxn->PutUnlock | 直接调用该 RocksDB Transaction API |
| `kv_store.cpp:825` TxnFlushBufferToDB | dbTxn->FlushWriteBufferToDB | 直接调用该 RocksDB Transaction API |
| `clsm.cpp:125` InsertToLSM | LSMInsertCommon(... UNIQUE_CHECK_YES ...) | 读取 Delta 后逐键执行唯一性检查 |
| `kv_handle.cpp:300` TxnPutIfUnique | GetAllVersionsForDelta/Register/SeekToFirst → PutUnlock → Flush | 同形 API 和逐键 flush 边界；新键负载没有外部锁等待分支 |
| `cstore_htap_buffer_insert.cpp:1466` MarkMaxCuidIfNeed | CLSM 直接返回 | 不添加 CUDesc 最大编号 Put |

上表是正常、新键、未开启 merge 时的稳态调用形态。键与 value 合成、COPY 批量大小可配，不是字节级 SQL trace replay。没有运行负载，当前验证限于编译和静态调用核对。


## 按入库行数触发 merge

可以通过一个参数指定逻辑 CU 的 merge 行数：

```sh
build-stage4-lifecycle-release/gaussdb_storage_bench \
  --db=/tmp/storage-ingest-merge60k --mode=write --benchmarks=ingest \
  --merge_every_rows=60000 --merge_tail=1
```

`merge_every_rows=60000` 表示每张表的每个逻辑 CU 收满 60000 行后触发一次 merge。这个值同时成为逻辑 CU 行数，覆盖 `cu_rows`；**不改变 RocksDB memtable/write-buffer 容量**。默认值为 60000；显式设置 0 表示关闭。该默认值只应用于 `ingest`，其他负载不自动执行 merge。它不是 8 个客户端合计的全局计数阈值；不同线程可以同时完成并 merge 各自的 CU，没有全局 merge 锁。

开启后按完整 CU 分配线程所有权，写批次在 CU 边界截断，避免同一 CU 被多个线程同时 merge。每个 CU 入库事务先完成 Prepare/CommitWithCsn，再执行一个独立的 merge 事务：

1. 通过 Delta 迭代器读取该 CU 已提交的 insert-event，检查行数、顺序和事件号。
2. 省略 RocksDB 外的列数据生成与列文件 IO，写入各列及虚拟列的合成 CUDesc；这些描述符记录完整 CU 的覆盖范围。
3. 使用原生 `Transaction::Delete` 消费刚扫描到的精确 Delta event key，不使用 DeleteRange 代替。
4. 原生事务提交，使 CUDesc 发布和 Delta 消费对后续快照一并生效。该模板保持 CU ID/TID 不变，不模拟需要重新定位索引 TID 的重排 merge。

这个实现是**同步、可控的 RocksDB 操作模板**。merge 用时包含在入库前台时间内；它模拟“每 N 行一次”的成本和频率，不复刻 autovacuum 的异步队列、定时阈值、外部快照/回收水位和列文件生命周期。为了只消费已提交数据，开启 merge 会将本基准的 COPY 事务边界切为每 CU；未开启时仍按 worker/table 提交。因此频率对比包含事务边界变化的成本，不能将它误归因于纯扫描/删除成本。

每张表不足 N 行的尾 CU，默认 `merge_tail=1` 在该表写完时额外 merge，并计入 merge 次数；显式 `merge_tail=0` 才保留在 Delta。不能把这些额外尾合并称为“每个 merge 都恰好 N 行”。

后续建索引时，对合并 CU 读取虚拟 CUDesc 和主键所需列的 CUDesc，以覆盖范围校验后生成合成 base 行键；未合并尾部仍实际扫描 Delta。列文件读取/解压继续排除在基准之外，已 merge 行不会凭空再次出现在 Delta 中。每个线程保留末次消费 key，在计时外检查最新快照下该 key 已不存在，并检查末次写入 CUDesc 的值。

结果新增：`merges`、`merged_rows`、`merge_worker_seconds`、`index_rows_from_CU`，以及已有的 CUDesc Put/Delta Delete/读写计数。`merge_worker_seconds` 为各线程 merge 用时相加，包含等待，不能直接当作墙钟总时间；`combined_foreground_seconds` 才是两阶段前台墙钟时间之和。最后一个写批次的延迟包含该 CU 的提交与同步 merge，采样延迟因此可能呈现尖峰。

默认 `ingest` 无须额外参数即可覆盖 merge；`--merge_every_rows=0` 仅用于拆分测量 Delta 入库路径。本功能完成编译和静态核对，仍未执行负载或运行正确性测试。

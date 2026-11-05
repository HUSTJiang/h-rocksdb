# GaussDB 接入调用模拟与正确性验收

日期：2026-11-02；2026-11-03 增加全过程入库测量模式（见末节）。实现：`tools/gaussdb_bulk_load_simulator.cc`。

该工具将 GaussDB 上层的一组明确的事务和数据操作穿透到真实 RocksDB API，运行整个引擎、三个业务 CF、flush/compaction、CSN/2PC 状态文件和 XLOG 恢复。入库行数可调，本次只做全开的小规模正确性测试，不做性能比较。

**当前不能据此宣称接入层所有调用全部验收通过**：发现 Delta 前缀反向游标的调用约定问题，下文单列。工具的 `RESULT PASS` 表示已实现测试场景通过，不包含这个已知接入缺口被修复的含义。日志同时打印 `INTEGRATION_GAP`。

## 构建与运行

```bash
cmake -S . -B build-stage4 -DWITH_BENCHMARK_TOOLS=ON
cmake --build build-stage4 --target gaussdb_bulk_load_simulator -j4
build-stage4/gaussdb_bulk_load_simulator \
  --rows=257 --batch_rows=64 --threads=1 --buckets=1 --cu_rows=64
```

这里复用了已有 Debug 构建目录，断言启用；本次耗时不能当作 Release 吞吐成绩。

| 参数 | 默认值 | 含义 |
| --- | ---: | --- |
| `--rows` | 1024 | 业务行数；工具不会自动升级为大规模运行 |
| `--batch_rows` | `--cu_rows` | CStore 内部 Delta bulk batch 行数，不代表 SQL 事务边界；不得超过 `--cu_rows` |
| `--threads` | 1 | 并行写入 worker；每个 worker 持有一个上层事务 |
| `--buckets` | 1 | bucket 对应独立 TransactionDB；用于多 bucket 场景时按需建立参与者 |
| `--cu_rows` | 60000 | CU/bulk batch 的模型行数，受 `MAX_BATCH_ROWS` 上限约束 |
| `--columns` | 4 | 每个 CU 的 descriptor 数 |
| `--delta_bytes` | 128 | Delta 模型 value 长度 |
| `--cudesc_bytes` | 4096 | cudesc 模型 value 长度 |
| `--root` | 新建临时目录 | 必须是新目录；保留数据库、XLOG 和事务轨迹 |

三个 CF 的定制加速、HyperClock block cache 和 filter/index metadata 常驻 TableReader 均使用 RocksDB 默认值：index 4 GiB、Delta 1 GiB、cudesc 1 GiB。模拟器不覆盖这些选项。CF Bloom filter 和 GaussDB 对应的 comparator、memtable、table 参数按接入配置设置；实际 CF 配置在每次打开时核对并输出。每个 bucket 是独立 RocksDB 实例，因此缓存容量按实例分别配置，不能等同于 GaussDB 的共享动态缓存池。

入库按 `CStoreInsert::InsertBatch4Opt` 的次序建模：每个内部 batch 先写 Delta，batch 末尾把事务 WriteBatch 应用到 memtable，然后逐行检查和写入 index 唯一键。纯 Delta 入库不写列 cudesc；列 descriptor 在后续 merge 场景中建立。worker 的事务跨越整个负载，不会每个 batch 提交一次。`FlushWriteBufferToDB` 只应用事务写批次到 memtable，不产生 SST；`--ingest-only` 不调用 `DB::Flush`，SST 仅统计 memtable 满后自然 flush 产生的文件。默认 batch/CU 上限用 60000 行近似 GaussDB `MAX_BATCH_ROWS`；外部 reference 未包含定义该宏的头文件，具体值需以目标 GaussDB 构建为准。

## 入库拟合复核（2026-11-02）

对照 `/home/cky/gaussdb-read-reference/access` 的实现后，入库阶段遵循以下真实顺序：`HtapInsert::InsertBatch4Opt` 调用 `InsertMultiOprToHstoreOpt4LSM` 写 Delta；Delta multi-put 仅在 batch 最后一行请求 `needFlush`；`CStoreInsert::InsertDeltaTable` 随后调用 `InsertIdxTableIfNeed`，逐行插入 index。唯一 index 的 `TxnPutIfUnique` 成功后请求事务写批次应用到 memtable。该 `FlushWriteBufferToDB` 不是 `DB::Flush`，不会单独产出 SST。

模拟器现将每个 worker 的事务延续至整次入库结束，batch 仅控制 Delta 的内部批处理；默认单 worker、单 bucket，batch/CU 行数为 60000。`--ingest-only` 不显式调用 `DB::Flush`，也在关闭时避免 flush；只有 RocksDB 在 memtable 满或写缓冲压力下自然 flush 才会产生 SST。完整正确性冒烟在入库 oracle 后仍执行显式 flush/compaction，用来覆盖相应引擎接口，不代表生产入库路径会强制 flush。

拟合修正后 Debug 冒烟命令：

```bash
build-stage4/gaussdb_bulk_load_simulator \
  --rows=257 --batch_rows=64 --threads=1 --buckets=1 --cu_rows=64
build-stage4/gaussdb_bulk_load_simulator \
  --rows=257 --batch_rows=64 --threads=1 --buckets=1 --cu_rows=64 --ingest-only
```

完整 oracle 冒烟通过，测试路径仍明确报告 Delta prefix reverse 调用缺口。独立 ingest-only 冒烟通过，`sst_bytes=0`、`auto_flush_jobs=0`。此前旧模型的 2000 万行运行已被中止，不构成性能结果；本次优先修正调用拟合，尚未重跑大负载。

## 接入来源与实际调用

参考树：`/home/cky/gaussdb-read-reference/access`。仅修改 RocksDB 仓库。

| 接入行为 | 参考位置 | 模拟器实际调用/断言 |
| --- | --- | --- |
| CF 建立与 comparator | `kvstore/kv_dbmgr.cpp:GetColumnFamilies` | default/index/delta/cudesc，index 自定义 comparator，delta/cudesc bytewise |
| 建立和复用 bucket 事务 | `kvstore/kv_handle.cpp:InitAndGetTransaction`；`kv_store.cpp:BeginTransaction` | `BeginTransaction`、protection=8、`SetSnapshot`、`DisableIndexing`、`SetName(topXID)` |
| 标量 Delta 入库 | `clsm/clsmdelta.cpp:InsertOprToHstoreOpt4LSM` | `PutUnlock` 后立即 `FlushWriteBufferToDB` |
| index 唯一性检查 | `kvstore/kv_handle.cpp:TxnPutIfUnique/CheckUniqueKey`；`clsm/clsm.cpp:LSMInsertCommon` | PK 分片锁、`GetAllVersionsForDelta`、注册迭代器、检查 xmin/xmax、等待 XID、重查、PutUnlock+flush |
| cudesc 新建/覆盖 | `clsm/clsmcudesc.cpp:ClsmCudescInsert` | 新建走同一个唯一性入口；更新直接 PutUnlock+flush |
| 点读和辅助冲突读 | `kvstore/kv_store.cpp:TxnGet/TxnGetForUpdate` | 两者参考实现实际都是事务 `Get`，没有改写成 `GetForUpdate` |
| 正向/反向有界游标 | `kvstore/kv_cursor_impl.cpp:InitializeRange` | 设置上下界、auto-prefix、CSN/xmin、CF 优先级；Seek/SeekToLast/Next/Prev |
| 前缀和重新定位 | `kv_cursor_impl.cpp:InitializePrefix`；`rocksdb/cursor_impl.cpp` | prefix Seek、精确 SeekForPrev、Next/Prev 切换；逐键值和顺序校验 |
| 全版本查询 | `kvstore/kv_delta.cpp`、`kv_cudesc.cpp` | 引擎全版本迭代器，注册与释放、边界与 xmin 类型检查 |
| 命令结束和子事务 | `kvstore/kv_handle.cpp`、`kv_store_mgr.cpp:DoBeginSubTransaction`、`kv_xact.cpp` | flush 后更新 snapshot，SetSavePoint、RollbackToSavePoint、PopSavePoint、SetCsnForValidation |
| 派生只读事务 | `kv_store.cpp:GetReadTxn` | BeginReadOnlyDerivedTransaction，确认可见父事务已 flush 的三个 CF 写入，先销毁派生读者 |
| 全局事务结束 | `kvstore/kv_xact.cpp:AtPrepare_KVStore/AtEOXact_KVStore` | 所有参与者 Prepare 后，同一 CSN CommitWithCsn；发布 CSN 前完成所有参与者，abort 调用 Rollback |
| merge 消费 | `cstore/cstore_htap_buffer_*` | 同一事务更新 cudesc 并 Delete 精确 Delta key；保留 index 的 CU/offset TID |
| 更新/删除/重插入 | `kv_store.cpp:TxnPut/TxnDelete` | 三个 CF 分别提交并点读确认；之后范围清理，检查邻居不受影响 |
| 范围删除 | `kv_store.cpp:TxnDeleteRange/DoWriteBatchWithRetry` | WriteBatch::DeleteRange，disableWAL=true，skip_concurrency_control=true，skip_duplicate_key_check=true；真实范围墓碑，不替换为逐键删除 |
| flush/compaction | `kvstore/kv_checkpointer.cpp`、`kv_store.cpp:TxnCompactionRange` | 对三个 CF flush 和 CompactRange；旧快照仍看到 merge 前内容 |
| prepared 重启恢复 | `kv_store.cpp:GetAllRecoveredPreparedTransactions/CleanRecoveredPreparedTransactions` | checkpoint 持久化后重开，枚举真实 prepared 事务，分别提交和回滚并复验 |
| XLOG manifest/状态恢复 | `kv_store_mgr.cpp:ApplyXlog` | 使用引擎输出的原始记录，真实 XlogApplyer::ApplyXlog 和 checkpoint |
| XLOG WAL 数据恢复 | `kv_store.cpp:OpenDB*`、`kv_conf_manager.cpp` | recovery_streams -> DBImpl::RecoverFromStream；有意留下未落 SST 的已提交尾行，验证恢复它所需的 WAL 回放 |
| 直接读侧与追赶 | `kv_store.cpp:PointQuery4Secondary/OpenCursor4Secondary/DoCatchUp4Secondary` | 独立已发布的本地非事务镜像，DB::OpenAsSecondary、Get、NewIterator、TryCatchUpWithPrimary；不把活跃写库原始 SST 当作读侧镜像 |
| 序列快照 | `rocksdb/cfmetaset/snapshot_manager.cpp` | GetSnapshot/ReleaseSnapshot，确认新发布数据不会进入旧序列快照 |
| 导出 SST | `rocksdb/checkpoint/checkpoint.cpp` | 标准 Checkpoint::ExportColumnFamily，确认非空；不声称执行了 GaussDB 自己的增量导出 wrapper |
| 管理与诊断 | `kv_store.cpp:SetCFAutoCompaction/SetBkgWork/GetDBSize`、`kv_stats.cpp`、`rocksdb/migrate/migrate_manager.cpp` | SetOptions、EnableAutoCompaction(Batched)、SetDBOptions、Pause/ContinueBackgroundWork、GetApproximateSizes、CF metadata/stats/map stats/locks/LSN、CF 创建/删除/释放、文件删除开关、仅销毁专用临时 fixture |

唯一性等待场景分别安排另一个线程等待未决写事务，确认真正进入等待，再让写事务提交或回滚，确认等待者重查后的结果。不是仅写入不重叠 key。

多 bucket 的业务写入共用顶层 XID、CSN 和发布时点。局部参与者创建是惰性的；测试包括跨 bucket 事务及空 bucket。事务轨迹写入 `transactions.tsv`，记录提交 XID、种类、snapshot CSN、commit CSN、参与者数。

## 独立结果 oracle 与恢复

每轮验证从逻辑行号独立计算 key/value，检查点读内容与缺失、三个 CF 正反向完整扫描的每个 key/value、严格顺序、总数。正向已校验序列再用于精确定位、方向切换和前缀子集检查。全版本查询另外核对边界和 xmin 类型；这里不宣称已经穷举所有历史版本组合。

生命周期：批量入库 → 事务探针及管理/读侧能力 → merge → flush/compaction（持有旧快照）→ prepared checkpoint/reopen → 提交一个不落 SST 的尾行 → 新目录 XLOG 恢复 → 恢复库 flush/reopen。每个主阶段再次跑全量 oracle。

恢复目录仅复制源库保留的 SST，不复制 CURRENT、MANIFEST、CSN 状态文件、2PC 文件或本地 WAL。XLOG 文件包含引擎原始 WAL/manifest 数据、DB/bucket/type/LSN 和 CRC32C。冻结 replay 输入后先用 XlogApplyer 恢复元数据，再以每 bucket 有界队列提供 WAL recovery stream；不从逻辑行重建 WAL。尾行在关闭前没有触发额外 flush，由计数器断言保证。恢复后必须读到该尾行，再次重开也必须保持一致。

## 已修复的反向扫描缺陷

1. `memtable/delta_cu_rep.cc`：长度为 16 的 Seek key 可能是 8 字节 metadata 边界加 8 字节 internal trailer，不是裸 CU 前缀。移除错误的裸前缀分支，统一解析 internal key。回归覆盖前面 CU 使用分页存储、最后 CU 只有 inline 条目以及 metadata 上界反向查找。
2. `db/db_iter.cc`：GaussDB 事务强制 seek-based Prev，最大 key 的所有版本都被可见性回调过滤时，向前 seek 会耗尽内部迭代器。恢复内部尾部位置，使外层仍能移动到前一个用户 key。回归覆盖三个 CF 的“最大 key flush 后 rollback”，反向应返回前面的两个已提交 key。

修复前的失败日志、修复后的回归日志均保留，不把失败尝试删除后只留成功日志。

## 接入缺口：Delta 的前缀反向调用

`kvstore/kv_cursor_impl.cpp:InitializePrefix` 对 Delta 设置 `prefix_same_as_start=true`。`rocksdb/cursor_impl.cpp:IteratorSeekToLastMatchingPrefix` 却对目标前缀的 successor 调用 `SeekForPrev`，之后尝试 Prev 回到目标前缀。

RocksDB 该参数按 **seek 目标的前缀** 限制结果。对于 16 字节 CU 前缀，successor 已是下一个 CU 的前缀，所以该组合不允许返回前一个 CU。测试在加速 Delta CU memtable 和独立普通 skiplist CF 上均重现空结果；不是加速引入的差异。第一次期望返回数据的失败日志为 `smoke-prefix-33-attempt1.log`。

当前测试保留原始组合的行为复现，同时另用 `[prefix, successor)` 上下界 + `SeekToLast/Prev` 检查反向结果。后者对应实际有界反向构造器，已通过。这**不等于原始前缀反向 helper 已修好**。需要接入层改用有界调用，或在反向前缀游标中取消 prefix_same_as_start 并保留显式前缀过滤；本次“仅修改 RocksDB”约束下未改 reference 接入代码，也没有改 RocksDB 通用 prefix_same_as_start 语义掩盖此问题。

## 模型与尚未覆盖的边界

- Delta key 使用 `port/delta` 分支规定的 28 字节 bytewise 协议：dbid4、relid4、cuid8、offset4、udseq8，均 big-endian。
- reference 附件未包含完整 `delta_kvpack.h/cudesc_kvpack.h/kvpack.h` 编码实现。index 使用仓库已有 NativeKVPackComparator 模型（数值键、metadata 先比较、后缀比较）；cudesc 使用 dbid/relid/colid/cuid 的 20 字节模型。不能由此宣称真实 PG codec、collation/ICU 或所有 SQL 类型已验收。
- value 是确定性的 opaque 模型字节；index TID 是 CU/offset 模型，未模拟 PostgreSQL tuple、deleted-TID 的完整业务状态编码。
- 执行真实 RocksDB 接口，没有 SQL 解析器、PG 事务运行时、真实 GaussDB XLOG/故障调度器或 OBS 服务。XLOG 存储和已发布读侧镜像以本地文件代替。
- standard SST 导出已覆盖；GaussDB 自定义 checkpoint history、订阅迁移、OBS、增量导出 wrapper 不在此仓库，不能宣称它们端到端全部通过。reference 的非空 SST 导入路径本身有空实现，不能拿声明了 ImportColumnFamilyOptions 当作已调用引擎导入。
- correctness 冒烟不会提供大数据超过缓存、长时间 compaction 压力、真实崩溃断电或性能结论。本轮验证采用小规模矩阵。

## 本次结果和原始日志

原始日志目录：`bench_logs/gaussdb-bulk-simulator-20261102/`。该目录被仓库 ignore，但在当前工作区保留；`results.md` 记录最终命令、退出状态、日志和 artifact 目录。构建配置及二进制/源码摘要同时保存。每次模拟器的数据库和 journal 目录由日志首行 `artifacts=` 给出，最终通过的小规模样本另存归档。

- DBIter 回归：35 项通过。
- Delta 迭代回归：8 项通过，含 metadata 边界与 inline/page 跨 CU 反向回归。
- 事务/恢复回归：8 项通过，含 Delta 开关组合、保存点、prepared commit/abort 和三个 CF aborted 尾 key 反向扫描。
- 完整扩展冒烟的最终行数、配置与结果见 `results.md`；所有新增能力都使用同一个最终二进制运行。

验收结论应分别表述为“已覆盖路径正确性通过”和“仍有前缀反向接入缺口”，不能概括为“所有上层调用已无条件跑通”。

## 后续正确性复验（2026-11-02）

按“只测正确性”的要求，以当前工作树源码重建模拟器和相关测试二进制后复验。构建日志及逐项原始输出保存在 `bench_logs/gaussdb-bulk-simulator-20261102/followup-*.log`。

- 三 CF 模拟器：257 行、37 行一批、2 线程、2 bucket、每 CU 64 行；唯一性等待、事务/savepoint、更新删除、merge、范围删除、flush/compaction、prepared 重启、XLOG/WAL replay、secondary 追赶和 reopen oracle 均通过。模拟器仍明确报告上面的 Delta prefix reverse 调用缺口。
- DBBasic GaussDB/index/cudesc：3 项通过，包括全版本迭代差分、WBWI 差分和 GaussDB 事务/KVPack callback chain。
- Delta CU iterator：8 项通过；DBIter：35 项通过。
- Delta lifecycle、savepoint、prepared commit/abort、三 CF 反向扫描及 tiered checkpoint/reopen：9 项通过。
- 参数化事务恢复/savepoint/double-crash：30 项通过；write-prepared recovery/rollback：6 项通过。
- 选项序列化/反序列化：`options_settable_test` 的 4 项通过。
- 边界矩阵 4 组通过：1 行/单 CU/单 bucket；63、64、65 行（跨 CU 边界），其中覆盖 4 线程、3 bucket 和 batch=1。每组均完成三 CF 点读、正反向扫描及 XLOG/WAL 重放；原始日志为 `matrix-*.log`。

复验修正了 `GaussdbTransactionsThreeCfsCheckpointAndReopen` 的测试夹具：Delta CF 现在使用合法的 28 字节 Delta key。Delta local lifecycle 在开启 tiering 时会强制把 Delta SST 放到本地，因此两轮三业务 CF flush 的后端计数预期为本地 6、远端 0；修正后的 tiered 回归通过。该改动仅涉及测试数据及对应计数断言。

这组回归通过不覆盖完整 GaussDB/PostgreSQL 运行时、真实 codec/collation、真实 XLOG 调度、OBS 和未收录的外部接入调用。Delta prefix reverse helper 的组合仍按 `prefix_same_as_start` 契约返回空结果；应由接入层改为有界反向扫描或调整该调用，不应据本轮结果宣称所有可能的上层调用均已验收。

除上述前缀反向调用不匹配外，本轮静态审查和边界矩阵没有发现第二个可复现的模拟接入结果错误；这只表示已覆盖场景未再发现问题，不等于未覆盖的 GaussDB 调用路径已验收。


## 入库调用拟合改进（2026-11-02，当前实现）

本节替代此前“入库时每个 CU 写 columns 条 cudesc”的模型；上面的历史日志、计数及验收记录保留用于追溯，不能当作当前入库比例。

### 确定的调用修正

- `CStoreInsert::InsertDeltaTable`（`access/cstore/cstore_insert_delta.cpp:404`）先调用 HTAP InsertBatch，再 `InsertIdxTableIfNeed`。`InsertBatch4Opt`（`cstore_htap_am.cpp:1633`）先分配完整 batch 的 CU 空间，再调用 Delta multi-put。模拟器先写整个 Delta batch、应用一次事务写批次，再逐行执行 index 唯一性检查与 PutUnlock，每个成功 index 写入应用一次写批次。保持 worker 整次导入一个事务、批次不提交和自然 flush 的行为。
- 删除入库循环凭空注入的列 cudesc。`HtapInsertSpcMgr::MarkMaxCuidIfNeed`（`cstore_htap_buffer_insert.cpp:1465`）对 `RelationIsClsmEnabled` 直接返回；此路径不需要为了分配 CU 写入 max-CUID cudesc。列 descriptor 由后续成列/merge 的 `ClsmCudescInsert` 建立。模拟 merge 首次建立 descriptor 改用唯一性入口，并核对 merge 前旧快照仍看不到它。模型未穷举真实 merge 的全部 descriptor 类型与编码。
- CU 按整批预留空间，剩余行数不足容纳整个 batch 时换新 CU，不把一个 batch 按固定行号边界拆到两个 CU。最后一个短 batch 如果能放入剩余空间则保留在原 CU。例如容量 64、batch 37：64 行为一个 CU（37+27），65 行为两个 CU（37、28）；100 行为两个 CU（37、37+26）。对应 `GetNextCU` 的行数容量分支（`cstore_htap_buffer_insert.cpp:448`）。
- `--batch_rows > --cu_rows` 现在直接报错，因为这里的 `cu_rows` 同时代表模型的 `RelationGetMaxBatchRows`。
- 入库结束打印并断言 `ingest_call_contract`：N 次 Delta PutUnlock、ceil(N/batch) 次 Delta 写批次应用、N 次唯一索引全版本检查、N 次 index PutUnlock 与应用、0 次 cudesc 写入。命令结束的统一 FlushCommand 另行执行，不计为 Delta batch 或 index 应用次数。完整生命周期测试后续的探针调用不计入这一阶段。

### 仍为显式假设的部分

CU 分配拟合的是行数约束分支，假设 `BULKLOAD_MAX_MEMSIZE/2` 的序列化字节上限不先触发；没有把 opaque Delta value 长度冒充真实 PG 序列化尺寸。默认 60000 仍是待目标构建校准的模型上限。bucket 仍按模型 CU 轮转，未实现真实 SQL 分桶、V3 global/local CUID 编码、共享 CU 空间锁与从已有数据库恢复分配状态。模型固定单表、单唯一索引，真实 codec、TID 编码、数据压缩率及 XLOG 调度仍需外部数据校准。

### 验证方式

```bash
cmake --build build-stage4 --target gaussdb_bulk_load_simulator -j4
python3 tools/gaussdb_bulk_load_simulator_test.py \
  build-stage4/gaussdb_bulk_load_simulator \
  bench_logs/gaussdb-bulk-simulator-20261102/access-ingest-refinement-v2
```

回归脚本通过独立的“逐 batch 预留容量”oracle 核对 CU 数与最后 CU 行数；覆盖 1/63/64/65/100/257 行、整批/短尾/留空、batch=1、多 worker 和多 bucket。每组分别跑完整生命周期和 ingest-only；完整路径检查入库后 cudesc 为空、merge 新建及旧快照不可见、恢复后的三个 CF 总数；小规模 ingest-only 检查未产生 SST/自动 flush。另外检查非法 batch 参数拒绝，共 15 个场景。日志保留数据库 artifact 路径。此次只修改模拟器、其回归脚本与本文档。


## 原生/当前性能对比模式

`--native` 关闭 `enable_index_cf_acceleration`、`enable_delta_cf_acceleration`、`delta_cf_use_cu_memtable` 和 `enable_cudesc_cf_acceleration`，Delta 使用原生 SkipList，三个 CF 不建定制 point-block index。此处“原生”指当前分支中关闭这些定制加速的路径，仍使用相同的 GaussDB 事务实现及 comparator 模型。

按用户最新指定，原生三个 CF 各 1 GiB LRU，index/filter metadata 进入缓存；当前组保留 HyperClock 4/1/1 GiB、metadata 由 TableReader 持有。两组共用同一份 Release 二进制。由于 native Delta 不会走加速配置覆盖，模拟器显式为它配置 1 GiB LRU 和 metadata 入缓存。每次打开核对实际 memtable、point index、缓存容量及 metadata 放置，并输出生效的写缓冲数量和 Delta local lifecycle。当前组保留加速代码实际的 Delta 3 个写缓冲、至少 2 个合并的行为；原生组为 2/1，这属于当前加速整体行为的对比，不是只隔离 memtable 数据结构。

`--ingest-only` 的 `foreground_seconds` 包含入库写入、事务 Prepare/Commit 和发布时的日志同步；`total_seconds` 还包括建库与关闭，`foreground_rows_per_second` 只按前者计算。纯入库不调用 DB::Flush，关闭时也不强制 flush；SST 大小在写入结束后采样，不等待所有后台工作完成，不表示所有数据已生成 SST。每百万行输出的 `rows_staged` 是已写入但尚未完成整次事务提交的进度。

2026-11-02 对比的固定二进制、配置、源码摘要、执行脚本、预跑和正式逐轮日志位于 `bench_logs/gaussdb-bulk-simulator-20261102/native-lru1g-current-perf/`。旧的 `native-current-perf/` 是缓存匹配口径，已按用户新定义中止，不作为新口径结果。正式负载为 2000 万行，单 worker、单 bucket、单事务、batch/CU 上限 60000，Delta value 128B、一个递增唯一索引；纯入库不写列 cudesc，所以这不是 cudesc 吞吐测试。最终成绩见该目录的报告。

## 全过程入库测量模式（2026-11-03）

性能负载使用 `--full-ingest`，替代只测前台的 `--ingest-only`：

```sh
build-stage4-lifecycle-release/gaussdb_bulk_load_simulator \
  --full-ingest --rows=20000000 --threads=1 --buckets=1 \
  --batch_rows=60000 --cu_rows=60000
```

默认不带模式参数仍运行包含事务探针、prepared recovery、独立 XLOG redo 等能力检查的正确性流程；它只 merge 第一个 CU，不能拿它的总耗时充当大负载全过程测量。`--ingest-only` 保留作前台诊断，不能与 `--full-ingest` 同时指定。

全过程模式按以下顺序执行全部 CU，不注入能力探针或额外业务行：

1. 按 access 批量写 Delta、逐行检查并写唯一索引，完成前台事务提交。
2. 对每个 CU，以 CU 前缀上下界调用 `GetAllVersionsForDelta`，注册到该 CU 的 merge 事务；检查提交可见性、key/offset/sequence 和条数，读取实际 Delta value。
3. 将 opaque 行值拆分成 byte-column，计算各列位置、长度和 CRC。按 `CStoreInsert::SaveAll` / `CStore::SaveCUDesc` 写物理列 descriptor，唯一检查后 PutUnlock 并应用批次。
4. 将模型列数据写入 `column-cu.bin` 并 fsync，再按 `SaveVCCUDesc` 写虚拟列 descriptor（行数和全零删除位图）。每个 CU 为物理列数＋1 条 descriptor，全部使用 `ClsmCudescInsert(checkUnique=true)` 对应的调用。
5. 同一事务通过 `Delete` 缓冲全部消费过的精确 Delta key，命令结束应用删除批次并提交。`KVStore::TxnDelete` 没有逐行 flush，模拟器也不添加；merge 不重写 index TID。
6. 三个 CF flush，显式 CompactRange 清理 Delta，等待当前后台任务结束并冻结，写入 checkpoint，形成可验收的持久化终点。不强制全量重写 index/cudesc 树。显式收尾维护的时间单独报告，并计入本模式总流程时间。
7. 在计时终点之后全量扫描 index/cudesc、检查 Delta 为空、校验 SST，再对模型 CU 文件与独立源行 oracle 逐字节比较；关闭并重开 primary 后重复检查。保留正常 SST 文件删除，不沿用独立 redo 能力测试为了共享历史 SST 而关闭删除的设置。

`pipeline_seconds` 从打开数据库开始，到完整写入、全部 merge 和持久化收尾完成；校验及重开耗时为 `verification_seconds`，不混入入库吞吐，全部执行耗时另报 `total_seconds`。本轮形态是一个前台大事务完成后，由一个 merge worker 逐 CU 消费；不模拟 SQL 调度和异步 merge 与其他事务的重叠。

`cf_timing` 统计粗粒度、互不嵌套的前台操作组，不给每行加时钟：index 唯一检查/写入，Delta 写入/扫描/删除，以及 cudesc descriptor 唯一检查/写入，并包含各 CF 的显式 flush/Delta 清理。包含调用参数构造和调用内等待；不把后台压缩 CPU 或公共 prepare/commit 硬分摊给某个 CF。输出同时给出三个 CF 操作组内部的占比（合计 100%）及相对 `pipeline_seconds` 的比例。多入库 worker 时操作组时间是线程时间之和，不能当作互斥的墙钟分解；本轮性能命令为一个 worker。公共 commit、CU 模型和 drain 的耗时另行报告，drain 与 CF 操作组存在包含关系，不能相加。

列文件、descriptor value 和虚拟列 ID 使用显式模型：实际 PG tuple/collation 编解码、CU 压缩格式及 OBS 网络不在本仓库，不能宣称该模型等于 GaussDB SQL 的完整 CPU/I/O 成本。模型保留真实扫描出的所有字节，按列持久化；虚拟列占用保留 ID `UINT32_MAX`，并不冒充 access 的完整 KVPack 编码。模型列文件未使用 GaussDB CU 压缩，因此其字节数与压缩 SST 分开报告，不能当作 SST 空间膨胀。

小规模回归矩阵扩展至 26 个场景：原有完整生命周期和前台模式、全部 CU 的全过程模式、多 bucket、多 writer、CU 短尾/留空、非整除列宽/空字节列，以及非法模式/descriptor 尺寸参数。Python 根据独立的逐 batch 容量预留 oracle 验证 CU 数、descriptor 数、删除数及实际列文件内容。

本次 2,000 万行 current 全过程成绩、CF 操作组占比、空间和验收证据见 [全过程测量报告](gaussdb_full_ingest_20261103.md)。

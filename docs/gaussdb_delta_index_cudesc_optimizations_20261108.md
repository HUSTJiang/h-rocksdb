# GaussDB Delta / Index / CUDesc 当前优化清单

日期：2026-11-08

源码基线：`7e99801a7b5dff136e35ba0f65220a361f2da8cb`（`Enable SST tiering and local placement by default`，stage4）。本文只描述该提交下已经落地、默认生效或由明确开关控制的实现，不把设计文档中尚未实现的条目算作现有优化。

适用范围：本仓库内的 RocksDB / GaussDB 事务接入层。优化按列族名 `index`、`cudesc`、`delta` 选择，不依赖上层 SQL 形状、键递增、批量大小或固定列数。

阅读标记：

- **【自动】**：满足 CF 名称、比较器、开关条件后引擎自动启用，调用方不需要额外设置。
- **【配置】**：调用方通过 DB / CF / Table Options 设置；引擎可能对特殊 CF 覆盖其表工厂设置。
- **【自动·门控】**：引擎自动启用，但受总开关或数据特征门控，不满足时走原路径。

## 结论速览

- **index**：默认常驻 INDEX/FILTER；加速时自动构建比较器点块目录、L0 不重叠 run 和 memtable 追加 hint；WBWI 点读和 `AllVersionsIteratorForIndex` 按 CF 名无条件走轻量实现；自定义 KVPack 比较器可用点目录。
- **cudesc**：在 Bytewise + 无 timestamp 的前提下，复用点块目录、L0 run、有序批次计数、WBWI 轻量查找和 AllVersionsForIndex；自定义比较器/带 timestamp 回退到原路径。
- **delta**：默认启用生命周期与 Delta CU memtable；实现 CU 分页写、hazard 保护的读索引、精确 consume span、direct-consume flush、CU 联合目录 SST、精确 span 跳过/删除折叠、1 秒周期回收和 AllVersions 版本 span 缓存；要求 Bytewise + 不可变 entry。

---

## 1. 总开关与默认值

### 1.1 开关表

| 选项 | 默认值 | 作用域 | 说明 |
|---|---:|---|---|
| `enable_sst_tiering` | `true` | DB | 是否安装 SST 本地/远端路由文件系统。 |
| `sst_local_storage` | `true` | CF | 该 CF 的新 SST 是否优先写本地；没有路由 FS 时由引擎回落为 `false`。 |
| `sst_local_storage_budget` | `0` | CF | 本地活跃字节上限；`0` 表示无限。非零值要求 `enable_sst_tiering` 开启或已安装路由；未路由时由引擎回落为 0。 |
| `sst_local_file_system` | `nullptr` | DB | 本地后端；为空时按原 Env 选择。 |
| `enable_index_cf_acceleration` | `true` | DB | `index` CF 总加速开关。 |
| `index_cf_cache_index_and_filter_blocks` | `false` | DB | `index` 的 INDEX/FILTER 元数据是否放入 block cache。 |
| `enable_delta_cf_acceleration` | `true` | DB | `delta` CF 总加速开关。 |
| `delta_cf_use_cu_memtable` | `true` | DB | 加速开启时是否使用 Delta CU memtable；`false` 选 SkipList。 |
| `delta_cf_cache_index_and_filter_blocks` | `false` | DB | `delta` 的 INDEX/FILTER 元数据是否放入 block cache。 |
| `enable_cudesc_cf_acceleration` | `true` | DB | `cudesc` CF 总加速开关。 |
| `cudesc_cf_cache_index_and_filter_blocks` | `false` | DB | `cudesc` 的 INDEX/FILTER 元数据是否放入 block cache。 |
| `enable_delta_local_lifecycle` | `false`（CF 选项） | CF | 对名为 `delta` 的 CF，引擎自动改写为 `enable_delta_cf_acceleration` 的值，因此默认实际为 `true`。 |
| `enable_point_block_index` | `false`（表选项） | Table | 对符合条件的三类 CF，引擎自动置为 `true`；调用方通常不需要设置。 |
| `delete_obsolete_files_period_micros` | `6 h` | DB | 保持不变。 |
| `skip_delete_obsolete_files_on_db_open` | `true` | DB | 保持不变；打开 DB 时跳过列出并删除陈旧 SST。 |

开关定义位置：

- `include/rocksdb/options.h:1493-1522`
- `include/rocksdb/advanced_options.h:255-280`
- `include/rocksdb/table.h:149`（`enable_point_block_index` 表选项默认 `false`）
- `include/rocksdb/options.h:710`、`1484-1490`（陈旧文件周期与打开时跳过）

### 1.2 自动行为与调用方配置的边界

三类 CF 的加速开关是 **DB 级不可变开关**；在同一打开的 DB 生命周期内不变。调用方设置的 CF 表工厂会被引擎改写：

1. `db/column_family.cc:461-529` 的 `SanitizeOptionsForColumnFamily` 对 `index`、`cudesc`、`delta` 设置点块索引与元数据缓存表选项。
2. `db/db_impl/db_impl_open.cc:260-291` 的 `ValidateOptionsByTable` 在打开/建 CF 时再次按 DB 开关强制三者的 `cache_index_and_filter_blocks`，避免调用方 CF 表工厂与 DB 开关不一致。
3. `db/db_impl/db_impl_open.cc:294-318` 与 `db/db_impl/db_impl.cc:3273-3295` 校验 Delta CU memtable 的前置条件：必须使用 BytewiseComparator，且 `inplace_update_support == false`，否则返回 `InvalidArgument`。
4. `db/column_family.cc:209-224` 在未安装 `TieredSstFileSystem` 时把 `sst_local_storage` 回落为 `false`、预算清零；`db/column_family.cc:1499-1513` 仍拒绝“关闭路由但显式设置非零预算”的组合。
5. `db/db_impl/db_impl_open.cc:44-91` 只有在 `enable_sst_tiering` 开启、原 FS 不是 `TieredSstFileSystem`，并且（显式提供本地 FS，或本地 FS 与原 FS 不同且不是 Legacy Env）时才安装路由包装；否则保留原 I/O 路径，避免本地单后端数据库多一层零收益包装。

因此：

- **调用方配置**的是 `enable_sst_tiering`、`sst_local_storage`、`sst_local_storage_budget`、四个加速相关开关、三个元数据缓存开关。
- **引擎自动覆盖**的是三类 CF 的 `enable_point_block_index`、`cache_index_and_filter_blocks`，以及 `delta` 的 `enable_delta_local_lifecycle`、memtable 工厂、写缓冲/arena/删除收集器等派生设置。

---

## 2. 三类 CF 共享的优化

以下优化不是按单一 CF 独立实现，而是三条路径共同复用的底座。

### 2.1 SST 本地分层放置【配置 + 自动路由】

这是当前最先于 CF 内算法生效的放置层优化，对三类 CF 默认开启：

- `enable_sst_tiering = true`。
- 每个 CF 的 `sst_local_storage = true`。
- `sst_local_storage_budget = 0`，即不限制本地活跃字节。
- 默认本地后端为 `FileSystem::Default()`；内存/重映射命名空间默认保持原 FS，避免把宿主机文件混入隔离命名空间。
- 仅当真正安装了 `TieredSstFileSystem` 时，CF 的 `sst_local_storage` 才有效；否则 `SanitizeOptions` 直接回落为原后端。
- 预算只限制“新 SST”的准入；在途本地输出可短暂超过预算一次；被读句柄钉住的旧本地副本属于物理空间，不计入活跃容量。预算达到时，新输出使用原后端，并由并发异步 drain 迁移当前本地 SST；仅修改预算本身不会主动迁移已有 SST（`include/rocksdb/advanced_options.h:266-275`）。
- 全本地目录列举快路径：`TieredSstFileSystem::GetChildren` 对已注册为 CF path、本地 journal 已加载、且从未出现过远端 SST 的目录跳过原后端 LIST；一旦目录出现过远端副本就永久按混合目录处理。DB 根、WAL 和元数据目录仍走原后端，避免破坏原有 Env 过滤器/故障注入（`env/tiered_sst_file_system.cc:714-775`、`794-805`）。
- 该优化只改变 SST 的物理放置与迁移，不改变 SST 格式、MANIFEST 语义、快照、事务、flush、compaction 或恢复协议。

维护默认值保持不变：

- `delete_obsolete_files_period_micros = 6 * 60 * 60 * 1000000`。
- `skip_delete_obsolete_files_on_db_open = true`。

代码：

- 安装/跳过逻辑：`db/db_impl/db_impl_open.cc:44-91`
- 未路由时的回落：`db/column_family.cc:209-224`、`1581-1605`
- 预算合法性：`db/column_family.cc:1499-1513`

### 2.2 加速入库构建器【自动·门控】

`table/block_based/block_based_table_builder.cc:122-130` 的 `IsAcceleratedIngestCF` 对满足开关的三个命名 CF 返回 `true`：

```text
index  + enable_index_cf_acceleration
delta  + enable_delta_cf_acceleration
cudesc + enable_cudesc_cf_acceleration
```

构建器据此启用以下路径：

1. **无属性收集器时跳过通知**：加速 CF 且调用方没有注册表属性收集器、且无 timestamp 时，`notify_table_collectors == false`，避免逐条进入收集器回调（`block_based_table_builder.cc:465-471`）。
2. **复用未压缩块缓冲**：非 `kBuffered` 状态使用 `reusable_uncompressed_block`，减少每个 DATA block 的 `std::string` 重新分配（`block_based_table_builder.cc:1221-1245`）。
3. **复用 LZ4HC 压缩上下文**：当压缩类型为 LZ4HC 时，`CompressionContext(type, accelerated_ingest_cf)` 在加速 CF 上创建并复用 `LZ4_streamHC_t`，避免每个 block 重建高压缩级别上下文（`block_based_table_builder.cc:522-525`，`util/compression.h:362-427`）。
4. **单条未准备 Put 快路径**：GaussDB 的“一条 protected Put + BeginUnprepare/EndPrepare 外壳”由 `TryInsertSingleTxnPut` 直接解析并插入，跳过通用 `Iterate()` 的完整 handler 分派；只对加速 CF 且处于 write-before-prepare、非 recovery 的单 Put 外壳启用（`db/write_batch.cc:3504-3565`）。
5. **批上下文**：`MemTableInserter::BeginBatch` 在多条记录批次上调用 `MemTableRep::BeginBatchContext`；基类默认无操作，Delta CU rep 用它复用 CU 写锁、页、inline 计数和 consume 根（`db/write_batch.cc:2344-2362`、`db/write_batch.cc:2432-2443`、`include/rocksdb/memtablerep.h:148`）。

这些路径不改变写入结果、sequence 分配、WAL、事务 prepare/commit/rollback 与恢复边界。

### 2.3 SST 点块索引【自动·门控】

点块索引是三类 CF 共享的核心读优化，但只对满足条件的 CF 自动打开。

**自动打开条件**（`db/column_family.cc:505-528`）：

| CF | 条件 |
|---|---|
| `index` | `enable_index_cf_acceleration == true`；比较器不限。 |
| `cudesc` | `enable_cudesc_cf_acceleration == true` 且 `BytewiseComparator`。 |
| `delta` | `enable_delta_cf_acceleration == true` 且 `BytewiseComparator`。 |

**表/格式条件**：

- 必须是 BlockBasedTable，且索引类型为 `kBinarySearch`；`BinarySearchIndexReader::GetPointBlock` 是唯一实现该入口的 reader。
- INDEX block 至少两个 restart，`restart_offset` 合法，块大小不超过 32 位；否则不构建目录并回退原始二分查找（`table/block_based/block.cc:1527-1536`）。
- 比较器 `timestamp_size() == 0`；否则目录不构建（`block.cc:1531-1535`）。

**目录构建**：

- `Block_kIndex::BuildComparatorPointIndex` 从 INDEX block 的每个 restart 解码分隔键，记录完整键/值/首键/radix 段；`direct` 模式只保留块句柄，不复制候选 key（`block.cc:1527-1580`、`block.h:60-131`）。
- 目录按公共前缀、升序/降序、metadata 段、radix 桶组织；所有候选最终仍用真实用户比较器做上下界校验，不能证明时回到原生 `Seek`。
- `BuildComparatorPointIndexOnce` 用 `std::once_flag` 惰性构建一次；常驻 INDEX 可在首次点读时构建，cached INDEX 在迭代器路径按需构建。

**读取路径**：

1. **常驻元数据 + 无用户快照**：`BlockBasedTable::Get` 直接调用 `GetPointBlock`，拿到 `IndexValue` 与 ordinal，跳过 INDEX iterator 的分配和 `Seek`（`table/block_based/block_based_table_reader.cc:2892-2919`）。如果数据块读取返回 `TryAgain`，用 `SeekToPointOrdinal` 从同一 ordinal 恢复，而不是重新查找（`block_based_table_reader.cc:2913-2915`、`table/block_based/block.h:812-816`）。
2. **cached 元数据**：普通 `NewIndexIterator` 仍走 block cache，但把已构建目录通过 `SetComparatorPointIndex` 挂到 `IndexBlockIter`；只有 `get_context != nullptr && snapshot == nullptr` 时挂目录（`binary_search_index_reader.cc:88-99`）。
3. **有界用户迭代器借用目录**：当调用方同时提供 `iterate_lower_bound` 与 `iterate_upper_bound`、caller 是 `kUserIterator`、CF 是 `index`/`cudesc` 且无 timestamp 时，只借用已存在的目录，不主动构建；`index_block.TransferTo(it)` 把 INDEX 生命周期绑到迭代器上（`binary_search_index_reader.cc:100-123`）。这条路径专门避免“纯索引写入负载在第一次唯一性检查时构建目录”。
4. **Bloom 点哈希复用**：点读时若启用点块索引且当前 entry 是点过滤键，`FullFilterBlock` 调用 `MayMatchWithCachedHash`，把 Bloom 哈希缓存在 `GetContext` 上，后续同一 key 的检查不再重算（`table/block_based/full_filter_block.cc:193-202`）。
5. **DATA 块提前结束**：点读把 `user_key_match` 输出传给 `SeekForGet`；当 DATA block hash index（由调用方表选项配置，不是本优化自动开启）判定该块无此用户键时，可提前结束整个 SST 查找（`block_based_table_reader.cc:2963-2975`）。
6. **cached DATA block 预取迭代器状态**：命中 block cache 且启用点块索引时，调用 `PrefetchIteratorState()`，把常用头部状态带入 CPU cache（`block_based_table_reader.cc:2145-2150`）。

**回退边界**：

- 点块索引不改变 Bloom、SST、压缩、restart、预取、I/O 和范围边界；目录只是候选定位提示。
- 开启 `cache_index_and_filter_blocks` 后，常驻直接 `GetPointBlock` 路径不可用，但 cached INDEX iterator 仍可使用目录。
- 用户快照非空时不走常驻 direct 路径；有界迭代器借用目录也要求 `snapshot == nullptr`。
- INDEX 含 first key 且全局 sequence number 生效时，direct `GetPointBlock` 返回 `false`，由普通索引迭代器处理。
- INDEX restart 不足、格式版本不支持或不是 `kBinarySearch` 时，不构建目录并回退原生查找。
- `index` 的自定义 KVPack 比较器可用目录；`cudesc`/`delta` 只有 BytewiseComparator 才自动打开点块索引。
- `delta` 的 consume-bearing SST 另有联合页目录（见 5.4），点块索引主要服务普通 DATA SST 与迭代器定位。

### 2.4 元数据缓存策略【配置 + 自动强制】

三个 DB 级开关分别控制三类 CF 的表元数据位置：

```text
index_cf_cache_index_and_filter_blocks
delta_cf_cache_index_and_filter_blocks
cudesc_cf_cache_index_and_filter_blocks
```

默认全部为 `false`，即 INDEX/FILTER 常驻 table reader，不进入 block cache。当表工厂提供 BlockBasedTableOptions 时，引擎在两处强制覆盖：

- 打开/建 CF 校验：`db/db_impl/db_impl_open.cc:271-283`
- CF options sanitize：`db/column_family.cc:505-528`

效果：

- 默认常驻元数据使 `BinarySearchIndexReader::GetPointBlock` 在目录构建后走零分配 direct 路径，也避免每次点读为 INDEX 做 cache lookup。
- 若调用方将某个 CF 的开关设为 `true`，该 CF 的 INDEX/FILTER 进入 block cache；点读改走 cached INDEX iterator（仍可挂点目录），内存占用由 block cache 统一管理。
- 三个开关彼此独立；不会把 `index` 的缓存策略带给 `cudesc` 或 `delta`。

### 2.5 迭代器、SuperVersion 与 memtable 查询【自动·门控】

1. **子迭代器预留**：`DBImpl::NewInternalIterator` 在 `index`/`cudesc`/`delta` 加速开启时，先按 mutable memtable、immutable memtable、各层文件数计算 child 数量并 `ReserveChildren`，避免 `MergingIterator` 扩容（`db/db_impl/db_impl.cc:1951-1973`）。
2. **获取 SuperVersion**：
   - `index` 无条件使用 `GetReferencedSuperVersion`（thread-local 快路径），不拿 DB mutex。
   - `cudesc` 在 `enable_cudesc_cf_acceleration` 开启时使用同一路径。
   - `delta` 仍走 `mutex_` + `GetSuperVersion()->Ref()` 的原路径。
   （`db/db_impl/db_impl.cc:1748-1758`）
3. **迭代器清理放入 arena**：`index`/`cudesc` 的 `DBIter` 在加速开启时把 `SuperVersionHandle` 分配在迭代器 arena 中，随迭代器一起销毁；`AllVersions` 路径在 `cf_cleanup` 时同样把清理对象放入 arena，避免短 SQL 游标每次堆分配/释放清理节点（`db/db_impl/db_impl.cc:2012-2035`、`utilities/transactions/gaussdb/utils/all_versions_iterator_impl.cc:34-44`）。
4. **捕获读视图**：`index`/`cudesc` 且无 timestamp、带下界、非 tailing 的 AllVersions 路径在构造时捕获 `SuperVersion`，`SeekToFirst` 先用 `CFReadViewIsPastEnd` 证明下界已越过所有 memtable 与文件边界；若越过则不创建内部迭代器，避免一次空探测（`all_versions_iterator_impl.cc:34-45`、`65-76`；`db/db_impl/db_impl.cc:1895-1936`）。证明使用完整文件边界（含范围墓碑），L0 不重叠时才用串接边界。
5. **memtable 键编码**：
   - `ColumnFamilyData::ConstructNewMemtable` 对三个加速 CF 设置 `cf_accelerated_`（`db/column_family.cc:1198-1213`）。
   - `MemTableIterator::Seek` 对 `cf_accelerated_` 且键长度 ≤ 59 的情况，把 varint 长度前缀和 key 直接编码到栈上 64 字节数组，避免为每次唯一性检查构造 `std::string`（`db/memtable.cc:453-469`）。
   - `db/memtable.cc:886-893`、`924-935` 在 Bloom 前缀正好等于完整用户键时跳过第二次整键 Bloom 添加，减少重复哈希。
6. **追加写 seek hint**：
   - 仅 `index`/`cudesc`、加速开启、无 timestamp、memtable rep 支持 `SupportsAppendSeekHint` 时启用（默认 SkipList 在 `lookahead == 0` 时支持）。
   - `MemTable::Add` 记录最后插入的 memtable 键；`MemTable::IsAfterLastKey` 用该 hint 证明目标键在 tail 之后；`MemTableIterator::Seek` 在有 hint 时调用 `SeekWithInsertHint`，一次比较即可处理顺序追加（`db/memtable.cc:976-978`、`db/memtable.h:209-216`、`include/rocksdb/memtablerep.h:289-292`、`memtable/skiplistrep.cc:89-91`、`218-220`）。
   - `delta` 不启用该 hint；它由 Delta CU rep 的读索引负责。

### 2.6 有序批次计数【自动·门控】

GaussDB 提交前需要统计 WriteBatch 的子批次数量。`GaussdbTxnDB::CountSubBatches` 在加速开启时先尝试 `CfOrderedBatchCounter`（`utilities/transactions/gaussdb/gaussdb_txn_db.cc:23-155`）：

- 只处理单 CF、无 timestamp、键按真实比较器单调（升序或降序）的批次；相等键视为同一批次，方向变化即放弃。
- 满足条件时只做相邻比较并计数，不构造 `std::map`/`std::set` 节点；不满足时回退原始 `SubBatchCounter`，结果语义不变。
- 单条 Put 批次另有直接计数快路径。
- 各 CF 的资格：
  - `index`：`enable_index_cf_acceleration`
  - `delta`：`enable_delta_cf_acceleration`
  - `cudesc`：`enable_cudesc_cf_acceleration` 且 BytewiseComparator

---

## 3. index CF

`index` 是三者中限制最少的 CF：允许自定义 KVPack 比较器，许多路径只按 CF 名选择。

### 3.1 自动路径表

| 优化 | 类型 | 条件 | 说明 |
|---|---|---|---|
| SST 点块索引 | 自动·门控 | `enable_index_cf_acceleration` | 比较器不限；timestamp 为 0 才构建目录。 |
| 常驻 INDEX direct Get | 自动·门控 | 点索引 + 元数据常驻 + 无用户快照 | `GetPointBlock` 跳过 INDEX iterator。 |
| Bloom 点哈希复用 | 自动·门控 | 点索引 + 点过滤键 | 缓存哈希到 `GetContext`。 |
| WBWI 点读快路径 | 自动 | 仅按 CF 名 `index` | 见 3.2，不受加速开关影响。 |
| AllVersionsForIndex | 自动 | 仅按 CF 名 `index` | 见 3.3，不受加速开关影响。 |
| 有界迭代器借用目录 | 自动·门控 | 点索引 + 双边界 + 无快照 + 无 timestamp | 只借用已存在目录。 |
| 捕获读视图 / 下界越界证明 | 自动·门控 | 加速 + 无 timestamp + 下界 + 非 tailing | 见 3.3。 |
| L0 不重叠 run | 自动·门控 | 加速 + 无 timestamp + 用户键完全不相交 | 把 L0 当成有序层使用。 |
| LevelIterator 间隙裁剪 | 自动 | CF 名 `index` + 无 timestamp | 完整文件边界；不依赖加速开关。 |
| 有序批次计数 | 自动·门控 | 加速 + 无 timestamp | 见 2.6。 |
| memtable 加速编码/追加 hint | 自动·门控 | 加速 + 无 timestamp（hint） | 见 2.5。 |
| 构建器加速入库 | 自动·门控 | 加速 | 见 2.2。 |
| 元数据常驻 | 配置（默认） | `index_cf_cache_index_and_filter_blocks=false` | 引擎强制。 |
| SST 本地放置 | 配置（默认） | `sst_local_storage=true` | 见 2.1。 |

### 3.2 WBWI 点读快路径

`GaussdbTxn::Get` / `MultiGet` 对 `index` **只按 CF 名**选择 `WriteBatchWithIndex::GetFromBatchAndDBForIndex` / `MultiGetFromBatchAndDBForIndex`，不看 `enable_index_cf_acceleration`（`utilities/transactions/gaussdb/gaussdb_txn.cc:1019-1031`、`1065-1073`）。

`write_batch_with_index.cc:532-615` 与 `634-735` 的实现：

- 批次为空时直接返回 `kNotFound`，不构造 WBWI 迭代器。
- 使用栈上 `WBWIIteratorImpl`，避免每次点读堆分配迭代器。
- `GetFromBatchForIndex` 走 `FindLatestUpdateForIndexPoint`：一次 `SeekForPrev` 后反向累积 merge/定位最近 Put/Delete，不再执行“先 Seek 到下一个 key、再 Prev 回来”的两步定位，也不恢复公开迭代器游标（`write_batch_with_index_internal.cc:395-449`、`745-800`）。
- MultiGet 对整个调用复用一个本地 WBWI 迭代器；批内命中直接返回，未命中的键再合并为一次有序 DB MultiGet（`write_batch_with_index.cc:645-735`）。
- 语义仍由原 `WBWIIteratorImpl`、merge 上下文和 `ReadCallback` 决定；空批、删除、merge、错误和 `TryAgain` 路径均保留。

### 3.3 AllVersionsForIndex

`GaussdbTxnDB::GetAllVersionsForDelta` 对 `index` **无条件**返回 `AllVersionsIteratorForIndex`（`utilities/transactions/gaussdb/gaussdb_txn_db.cc:1249-1262`）。

加速门控只影响其内部可选路径：

- **构造**：`index_path=true` 时跳过 `GetOldestSequenceNumber()` 调用，直接使用 CF 比较器（`all_versions_iterator_impl.cc:15-45`）。
- **捕获读视图**：`cf_cleanup` 需要 `index` 加速 + `ts_size==0` + 下界 + 非 tailing；满足时用 `CaptureCFReadView` 固定构造时的 SuperVersion，`SeekToFirst` 先做 `CFReadViewIsPastEnd` 证明（见 2.5）。
- **下界精确证明**：SeekToFirst 直接用 `IterKey` 构造 internal key，避免为下界拼接临时 `std::string`；`FindValidImpl<true>` 在 `iterate_lower_bound` 与当前 key 等长时设置 `saved_exact_lower`，同一用户键的多版本处理中复用“已证明精确下界”的结论，避免重复 `ToString()` 复制和比较（`all_versions_iterator_impl.cc:83-90`、`370-455`）。
- **arena 清理**：`NewInternalIterator(..., arena_owned_cleanup=true)` 由 `cf_cleanup` 触发（`all_versions_iterator_impl.cc:42-44`）。

不满足加速条件时，AllVersions 仍走 `AllVersionsIteratorForIndex` 的基线逻辑，只是不做捕获视图/arena 清理；结果与事务可见性不变。

### 3.4 L0 run 与间隙裁剪

- `Version::PrepareAppend` 对 `index` 在加速开启且无 timestamp 时请求准备 L0 run（`db/version_set.cc:3043-3061`）。
- `GenerateLevel0NonOverlapping` 只有在 L0 文件内部键不重叠、且用户键（含范围墓碑边界）也完全不相交时才生成 `index_l0_run_`（`db/version_set.cc:4021-4067`）。
- `Version::AddIterators` 在 L0 run 存在时把 L0 文件当作有序层，使用一个 `LevelIterator` 而不是为每个文件建迭代器；其他层本来就用 `LevelIterator`（`db/version_set.cc:1972-2033`）。
- `LevelIterator::Seek` 在 `index_user_iterator_` 且无 timestamp 时，如果目标已经越过新文件的最小完整边界，直接返回空迭代器，不打开文件（`db/version_set.cc:1250-1265`）。
- `index_user_iterator_` 对 `index` 按 CF 名设置，不依赖加速开关（`db/version_set.cc:2023-2025`）；L0 run 本身依赖加速且无 timestamp。

### 3.5 生效/回退

- 自定义 KVPack 比较器：点块目录可用；WBWI/AllVersions 仍按 CF 名走轻量路径。
- timestamp 非零：点块目录不构建；L0 run、捕获读视图、有序批次计数、memtable hint 关闭；WBWI/AllVersions 仍可走基础轻量路径。
- 非 BlockBasedTable、非 `kBinarySearch`、INDEX restart 不足：点块目录回退原生二分查找。
- 元数据缓存开关为 `true`：direct `GetPointBlock` 关闭，cached INDEX iterator + 目录仍可用。
- 用户快照非空：direct 点路径与有界迭代器借用目录关闭。
- 加速关闭：WBWI/AllVersions 路由仍在，但点块索引、L0 run、memtable hint、构建器加速、有序计数等关闭。

---

## 4. cudesc CF

`cudesc` 的当前接入契约是 **BytewiseComparator、无 timestamp**。参考接入层只给 index 设置 KVPack 比较器，cudesc 由 CudescBinpacker 编码，不能用 index 的字段/排序假设。因此 cudesc 的快路径比 index 更保守；自定义比较器仍保留原路径回退。

### 4.1 键契约与约束

- 点块索引、L0 run、有序批次计数要求 `BytewiseComparator`。
- WBWI 点读快路径与捕获读视图要求 `timestamp_size() == 0`，但不额外要求 Bytewise：`GaussdbTxn` 的 cudesc 分支只检查“加速 + 无 timestamp”，WBWI 内部使用真实比较器定位。
- 自定义比较器的 cudesc 仍可使用 WBWI 轻量查找；但点块索引、L0 run、有序计数等 bytewise 专属路径关闭，不会把 index 的 KVPack 字段假设带入 cudesc。
- 不解析 KVPack 字段偏移，不自行推算 CUID successor；所有候选仍由真实比较器边界校验。

### 4.2 自动路径表

| 优化 | 类型 | 条件 | 说明 |
|---|---|---|---|
| SST 点块索引 | 自动·门控 | 加速 + Bytewise | 无 timestamp 才构建目录。 |
| 常驻 INDEX direct Get | 自动·门控 | 点索引 + 元数据常驻 + 无快照 | 同 2.3。 |
| Bloom 点哈希复用 | 自动·门控 | 点索引 + 点过滤键 | 同 2.3。 |
| WBWI 点读快路径 | 自动·门控 | 加速 + 无 timestamp | `GaussdbTxn` 路由条件；自定义比较器也可用。 |
| AllVersionsForIndex | 自动·门控 | 加速 | `GetAllVersionsForDelta` 按 CF 名 + 加速选择。 |
| 捕获读视图 / 下界越界证明 | 自动·门控 | 加速 + 无 timestamp + 下界 + 非 tailing | 同 2.5。 |
| L0 不重叠 run | 自动·门控 | 加速 + Bytewise + 无 timestamp | 见 4.4。 |
| LevelIterator 间隙裁剪 | 自动·门控 | 加速 + 无 timestamp | 见 4.4。 |
| 有序批次计数 | 自动·门控 | 加速 + Bytewise + 无 timestamp | 见 2.6。 |
| memtable 加速编码/追加 hint | 自动·门控 | 加速 + 无 timestamp（hint） | 见 2.5。 |
| 构建器加速入库 | 自动·门控 | 加速 | 见 2.2。 |
| 元数据常驻 | 配置（默认） | `cudesc_cf_cache_index_and_filter_blocks=false` | 引擎强制。 |
| SST 本地放置 | 配置（默认） | `sst_local_storage=true` | 见 2.1。 |

### 4.3 WBWI 与 AllVersions

- **WBWI**：`GaussdbTxn::Get` / `MultiGet` 只有在 `cudesc` 加速开启、且比较器无 timestamp 时才调用 `GetFromBatchAndDBForIndex` / `MultiGetFromBatchAndDBForIndex`（`gaussdb_txn.cc:1019-1031`、`1065-1073`）。这与 index 的“无条件按名路由”不同：cudesc 的 timestamp 非零会直接走原 `GetFromBatchAndDB`；自定义比较器只要无 timestamp 仍可使用 WBWI 轻量查找（点块索引/L0 run 等 bytewise 专属路径仍关闭）。
- **AllVersions**：`GetAllVersionsForDelta` 对 cudesc 只检查 `enable_cudesc_cf_acceleration`（`gaussdb_txn_db.cc:1256-1261`），不额外检查比较器；但内部 `cf_cleanup`（捕获视图/下界/arena）仍要求 `ts_size==0` 且 CF 名匹配。自定义比较器 cudesc 可进入 `AllVersionsIteratorForIndex`，但仅使用基线历史遍历，不启用依赖 bytewise 的点/范围优化。

### 4.4 L0 run、间隙裁剪与有序计数

- `Version::PrepareAppend` 对 cudesc 的 L0 run 条件为：加速开启 + BytewiseComparator + 无 timestamp（`db/version_set.cc:3053-3060`）。非 bytewise 或带 timestamp 时不生成 `index_l0_run_`，L0 继续按重叠文件合并。
- `Version::AddIterators` 对 cudesc 在加速开启时设置 `index_user_iterator_`；`LevelIterator::Seek` 的间隙裁剪只额外要求无 timestamp（`db/version_set.cc:2023-2026`、`1250-1265`）。该裁剪使用完整文件边界（含范围墓碑），不解析 cudesc key 格式。
- `CfOrderedBatchCounter` 对 cudesc 要求加速 + Bytewise + 无 timestamp；否则回退原始计数器（`gaussdb_txn_db.cc:48-79`、`93-155`）。

### 4.5 回退

- 自定义比较器：点块索引被 sanitize 置为 `false`；L0 run、有序计数关闭；WBWI 轻量查找在无 timestamp 时仍可用；范围迭代仍可用原路径。
- timestamp 非零：点块索引、L0 run、WBWI 快路径、捕获视图、memtable hint 关闭。
- 加速关闭：AllVersions 也回到 `AllVersionsIteratorForDelta`（`GetAllVersionsForDelta` 的 cudesc 分支要求加速）。
- 元数据缓存开关为 `true`：direct 点路径关闭，cached INDEX iterator 可用。
- 非 BlockBasedTable / 非 `kBinarySearch`：无点块索引。

---

## 5. delta CF

Delta 的优化最多，也最依赖键格式、事务终态和快照证明。默认路径由 `enable_delta_cf_acceleration=true` 与 `delta_cf_use_cu_memtable=true` 选择。

### 5.1 自动配置与生命周期

`SanitizeOptionsForColumnFamily` 对名为 `delta` 的 CF 做以下自动设置（`db/column_family.cc:461-498`）：

1. `enable_delta_local_lifecycle = enable_delta_cf_acceleration`。调用方在 CF options 中设置的值会被覆盖；加速关闭时强制 `false`。
2. 加速开启且 `delta_cf_use_cu_memtable=true`：memtable 工厂设为 `DeltaCuMemTableFactory`；否则设为 `SkipListFactory`。
3. 生命周期开启时：
   - `max_write_buffer_number = max(3, src)`，允许 Put 与后续 merge Delete 在 RAM 相遇。
   - `min_write_buffer_number_to_merge = max(2, src)`。
   - 若 `arena_block_size == 0`，设为 64 KiB；避免少量残留 tombstone 钉住默认多 MiB arena block。
   - 若 `experimental_mempurge_threshold == 0.0`，设为 0.5；但生命周期开启时 `FlushJob` 明确跳过 MemPurge，直接走普通 flush 物化幸存者（`db/flush_job.cc:250-286`）。
   - 若未注册 `CompactOnDeletionCollector`，追加 `NewCompactOnDeletionCollectorFactory(1024, 256, 0.25)`；它只调度普通 MVCC-aware compaction，不按比例/年龄/CU 数量直接丢键。

打开/建 CF 时还会校验 CU memtable 前置条件（`db/db_impl/db_impl_open.cc:294-318`、`db/db_impl/db_impl.cc:3273-3295`）：

```text
enable_delta_cf_acceleration && delta_cf_use_cu_memtable
  => comparator == BytewiseComparator && !inplace_update_support
```

否则返回 `InvalidArgument("Delta CU memtable requires bytewise comparator and immutable entries")`。

另外，`GaussdbTxnDB::EnableAutoCompactionBatched` 在 delta 生命周期或 CU memtable 存在时，把 oldest-LSN 映射步长设为 256 并标记 observed end（`utilities/transactions/gaussdb/gaussdb_txn_db.cc:405-423`、`xid_oldest_lsn_mapping.h:24-40`）。目的：CU Delta 的清理在观测到的发布结束处完成，而不是等待默认 10000 sequence 的桶。

### 5.2 Delta CU memtable

实现文件：`memtable/delta_cu_rep.cc`、`memtable/delta_cu_consume_index.{h,cc}`、`include/rocksdb/utilities/delta_cu_memtable.h`。

**键契约**：

```text
dbid[4] / relid[4] / cuid[8] / offset[4] / event[8]   （28 字节，big endian）
```

- 16 字节 CU 前缀用于定位 CU。
- 32 位 offset 按 256 个 slot 的窗口组织；小集合使用 inline entries，较大/复杂集合使用页 + 溢出链。
- 原始 key/value 只存一份；Put value 不复制。
- CU rep 的编码以 28 字节定长用户键为前提（`EncodeEntry` 断言）；带 timestamp 的 Delta 键不满足该契约。

**写路径**：

- `CuBatchContext` 在一个 WriteBatch 内复用当前 CU writer、页、inline 计数、consume root 和 pending span；只在跨 CU 时切换并重新加锁（`delta_cu_rep.cc:611-645`）。
- 同一批次的 DATA sequence 高水位保存在本地 `span.sequence`；`EndBatchContext` 时一次性发布 CU 的 persistent upper bound，避免逐键原子写（`delta_cu_rep.cc:626-640`、`593-608`）。
- CU 查找使用按 rep ID 校验的线程本地单项缓存，正常写入不再逐条执行共享原子加法；只用于零值判断的记录计数改为 sticky presence 标志。
- 有序写入利用线程本地链尾/inline 计数，大于链尾时一次比较即可证明不重复；乱序/重复键仍走原链。
- 原生 Delete 进入 consume index，作为临时编码/保护输入，不会形成第二棵存储树。

**读路径**：

- 每个 CU 维持独立的 `ReadState`：packed base、有序叶子块目录、无序 tail skiplist；写者拥有可变 tail，读者通过 hazard record 钉住一个 generation（`delta_cu_rep.cc:189-286`）。
- `ReadHazard` 按线程私有缓存复用，正常游标创建/销毁为 O(1)；写者回收未被钉住的旧 generation，不保留 entry/generation。
- 前台迭代使用独立有序参考索引；索引内存在 memtable Arena/write-buffer 预算之外，按 CU 压缩；退租节点在后续写者维护且无读者保护时回收。
- 普通 `Get`、`Iterator`、`AllVersions` 仍按真实 sequence 与事务状态合并 DATA 和 consume 历史；CU 范围只用于定位，不代替 event/offset/sequence 身份。
- `DeltaCuConsumeIndex` 按 `(event, sequence)` 组织精确消费单元：
  - 稀疏单元保留 span；
  - 密集有洞单元可提升为 bitmap；
  - 连续同 sequence 的 offset 合并为 span；
  - `SnapshotHistory` 只复制覆盖 exact event/offset 的 run；
  - `LatestHistory` 支持 latest consume sequence；
  - `CoverageProof` 是可重建的有界证明，绑定 source generation 与 publish boundary，本身不授权物理回收。
- 生命周期摘要：`AppendDeltaLifecycleSegments` 输出每个 CU/segment 的 `consume_observations` 与 `allocated_data_bytes`，供周期回收估算收益（`delta_cu_rep.cc:520-539`）。

### 5.3 Delta 点读与 AllVersions

- **点读**：`DeltaCuTableReader::Get` 对 36 字节 internal key（28 字节 user key + 8 字节 sequence）走专用路径；普通 key/无 consume 页时回退 `BlockBasedTable::Get`（`table/block_based/block_based_table_reader.cc:1018-1135`）。
- **consume-bearing SST**：reader 由 footer 的 Delta CU table magic 选择一次（`block_based_table_reader.cc:1435-1501`）；普通 SST 的 iterator/Get 不增加逐键检查（`block_based_table_reader.cc:959-1008`）。
- **AllVersions**：`AllVersionsIteratorForDelta` 在 delta 加速开启时启用 `cache_versions_`（`all_versions_iterator_impl.cc:127-141`）：
  - 先查本地 `VersionSpan` 缓存（最近 terminal span + 环形 span 数组）；
  - 再查 `GaussdbTxnDB::LookupPublishedVersionSpan` 的发布边界 span；
  - 只在 CSN 为 aborted/committed 时缓存；in-progress/committing 不缓存；
  - 减少同一事务大量版本反复查 CSN log 的成本（`all_versions_iterator_impl.cc:244-316`、`gaussdb_txn_db.cc:685-699`）。
- **Point-block index**：delta 在 bytewise + 加速时自动获得表级点目录（见 2.3），但 consume-bearing SST 主要使用 5.4 的联合页目录；两者不重复存储同一份删除信息。

### 5.4 Delta direct-consume flush 与 SST

**flush 入口**（`db/flush_job.cc:951-1131`）：

- `delta_reclaim_covers_older_memtables` 只在以下条件成立时为真：
  - 生命周期开启；
  - 输入 memtable 中存在 Delete；
  - 输入覆盖当前所有未 flush 的 memtable；
  - 无 `allow_ingest_behind`；
  - BytewiseComparator；
  - 无 compaction filter；
  - 所有输入 `SupportsDirectConsume()` 且无 range deletion。
- `direct_consume` 还要求：
  - 非空 mems；
  - `full_history_ts_low` 为空；
  - 无 compaction filter；
  - 无 merge operator；
  - `paranoid_file_checks == false`；
  - 每个 mem 的 `GetConsumeRuns` 成功且 span 非空。
- 满足时：
  - 对每条 mem 使用 `NewDataIterator`（只读 DATA 通道），删除只走 consume 通道；
  - `FoldDeltaConsumeHistory` 合并等价已提交 span；
  - `OrderDeltaConsumeSpans` 验证非重叠/有序；
  - `BuildTable` 接收 `direct_consume_spans`。
- 任一条件不满足，回退普通 `NewIterator` + 普通 flush；事务/快照语义不变。

**构建器**（`table/block_based/block_based_table_builder.cc`）：

- `InitializeCuConsume` 创建 `DeltaCuConsumePagesBuilder`；要求 SST format ≥ 1。
- `AddCu` 对 `kTypeDeletion` 只写 consume 区域，不重复写 DATA block；逻辑条目/删除计数仍保持原值（`block_based_table_builder.cc:965-993`）。
- `AddConsumeSpan` 写入精确 span；builder 同时记录 DATA block group 的 36 字节 internal-key fence（前 28 字节即 Delta user key），形成 `DeltaCuJointDirectory`。
- 只要 delta CF 选择 `DeltaCuMemTableFactory`，`BlockBasedTableFactory::NewTableBuilder` 就对该 CF 的所有输出（flush 与 compaction）选择 `DeltaCuTableBuilder`（`table/block_based/block_based_table_factory.cc:588-595`）。direct-consume 决定的是 DATA/consume 是否由精确 span 直接提供；即使本次 flush 走普通 iterator，删除记录也会由 `AddCu` 路由到 consume 区域，因此输出仍是 CU 表格式。
- 属性：
  - 联合目录 `rocksdb.delta.cu.directory.v1`；
  - 旧版 consume 根目录 `rocksdb.delta.cu.consume.pages.v3`（reader 兼容读取）；
  - consume 页编码 `rocksdb.delta.cu.consume.v2`。
- `DeltaCuConsumePages` 的 DATA/consume 目录都使用有界页和 page root；consume page 保存 CU/event/offset/sequence/coverage hint。
- `DeltaMemtableReclaimFilter` 在 BuildTable 内根据 exact span + 快照前沿丢弃被覆盖的旧 Value；任何非 Value、未知事务状态、范围墓碑或不满足证明的输入都会阻止省略；不会仅凭 CU 成员关系删除数据（`db/builder.cc:161-365`、`540-594`）。
- `DeltaFlushNoOlderData` 可在“输入覆盖所有更老 memtable + 无范围墓碑 + bytewise + 无 filter + 无 ingest behind + 无 direct-consume spans 且 job 内所有状态均为终态”时证明旧 SST 中不存在该 user key，从而让 flush 丢弃删除及其隐藏 payload；条件不满足时不安装 predicate（`db/builder.cc:581-594`）。

**读回**：

- `DeltaCuTableReader::Get`：
  - 用 consume 页目录 `LocateCU` 定位该 CU 的页范围；
  - `DataKeyMayMatch` 先做 Bloom；
  - 若 user key 严格落在某个 DATA 页的 first/last 之间，直接 `NewDataBlockIterator` + `Seek` 该页，避免遍历整个文件；
  - 同时创建 consume point iterator，只取该 exact key 的历史；
  - 合并 DATA + consume 两个流，按原 sequence/可见性返回；
  - 异步 I/O 支持 `TryAgain` 重试；不支持时标记并回退同步。
- `DeltaCuSstIterator` 合并 DATA 子迭代器与 consume 子迭代器；`GetConsumeSeekBound` 用 consume 目录给出 seek 下界，减少无关页读取。
- 旧版/无联合目录的 SST 仍按 `DeltaCuConsumePages` 解码；格式不兼容时返回 corruption，不做静默猜测。

### 5.5 Delta compaction 与回收

1. **精确 consume span 跳过旧版本**（`db/compaction/compaction_iterator.cc:467-528`）：
   - 只对 key 的第一条版本、类型为 Delete；
   - 使用自定义 job snapshot，且 snapshot checker 有稳定终态；
   - 当前 key 状态为 `CommittedAndInJobSnapshot`；
   - range tombstone 聚合为空；
   - 删除 sequence 在 earliest snapshot 之前；
   - BytewiseComparator；
   - 输入当前 consume span 为 exact coverage、sequence 匹配、first ≤ last；
   - user key 28 字节、CU 16 字节、event 8 字节完全匹配，offset 等于 span.first；
   - 找到 28 字节 key 的 successor 作为跳过目标；
   - 当前删除记录仍按原 compaction 规则输出或丢弃，并把完整 span 交给 builder。
2. **等价已提交删除折叠**（`compaction_iterator.cc:530-...`）：
   - 只在生命周期开启、无 merge operator、无 compaction filter、Bytewise、无 timestamp、无范围墓碑、自定义 job snapshot、稳定终态时启用；
   - 只折叠 committed Delete；Put 一律保留，保证 AllVersions 能看到每个 Put；
   - 相同 stable deletion visibility token / CSN 的重复删除共享身份，但最近后续 xmax 语义不变。
3. **consume SST 回收调度**：
   - 非底层、含删除且越过保留边界的 Delta SST 也可进入普通 overlap compaction（`db/version_set.cc:3527-3549`）；
   - 输出文件记录 job 固定可见性 `bottommost_reclaim_snapshot`，用它判断边界是否推进，避免重复整理（`db/compaction/compaction_job.cc:1505-1517`）；
   - 最终删除仍走原有快照/compaction 语义（`delta_lifecycle_iteration_results_20261106.md` 记录）。
4. **回收扫描边界缓存**：
   - Version 安装时计算最早可能成为候选的 `max(largest_seqno, bottommost_reclaim_snapshot)`；
   - 只有前沿越过该值才重扫 SST，避免旧快照前沿每次推进都全量扫描。
5. **周期回收**（`db/db_impl/db_impl_compaction_flush.cc:2078-2234`）：
   - `EnableDeltaReclamation` 注册 1 秒周期任务；`GaussdbTxnDB::Open` 在存在生命周期 delta CF 时调用（`gaussdb_txn_db.cc:515-524`）。
   - `SweepDeltaReclamation` 在 DB mutex 下取 `custom job snapshot` 与最老用户快照的较小值作为 frontier，更新 `delta_last_disk_snapshot` 与 `storage_info()->UpdateOldestSnapshot`，并收集有 Delete 的 delta CF 候选。
   - `MaybeReclaimDeltaMemory`：
     - 提交路径只发布候选边界；`cleanup_count >= 128` 时立即调用一次；
     - 周期路径合并相邻 CU 请求，按 `allocated_data_bytes` 与 `consume_observations` 估算候选收益；
     - 非 quiet tail 要求候选 ≥ 64 KiB 且 ≥ 25% payload；quiet tail 允许小/consume-only generation 推进；
     - 自定义快照下，cleanup 未低于 PG 保留边界时不重复拷贝；
     - 通过 `FlushMemTable(..., FlushReason::kDeltaReclaim)` 走普通 flush 协议。
   - 生命周期开启时 MemPurge 被跳过，幸存者只物化一次（`db/flush_job.cc:250-286`）。
   - 关闭 DB 时 `StopDeltaReclamation` 注销任务（`gaussdb_txn_db.cc:162-164`）。

### 5.6 Delta 原子批次投影

`db/write_batch.cc:2021-2093` 的 `DeltaAtomicBatchProjection`：

- 只在 WriteBatch 带 `ContentFlags::DELTA_ATOMIC_PROJECTION`、批次 > 1、非 recovery、无 Commit/Rollback 标记时尝试；
- 只处理单个满足条件的 CF（通常为 `delta`）、28 字节 key、无 merge operator、`enable_delta_local_lifecycle`、Bytewise、且 memtable `SupportsDirectConsume`；
- 同一批次内：
  - 重复 Delete 可折叠；
  - Put 一律保留；
  - 不改变 savepoint、WAL、recovery 边界；
- 解析不满足时 `Useful()==false`，回到原 `Iterate()`。

### 5.7 Delta 生效/回退边界

| 场景 | 行为 |
|---|---|
| `enable_delta_cf_acceleration=false` | 强制 `enable_delta_local_lifecycle=false`；memtable 选 SkipList；CU consume/回收/投影等关闭；`AllVersionsForDelta` 使用基线快照检查。 |
| 加速开、`delta_cf_use_cu_memtable=false` | 选 SkipList；生命周期仍随加速开关开启；新输出不使用 CU memtable / CU 表构建器，direct-consume 不可用，走普通 flush/compaction；已有 CU SST 仍由 `DeltaCuTableReader` 按 footer magic 读取。 |
| 加速开、CU memtable、非 Bytewise | 打开/建 CF 返回 `InvalidArgument`。 |
| 加速开、CU memtable、`inplace_update_support=true` | 同上。 |
| 输入 memtable 有 range deletion | direct-consume flush 关闭；普通 flush/compaction 处理。 |
| 有 compaction filter / merge operator / paranoid checks / full_history_ts_low | direct-consume flush 关闭。 |
| 快照/事务终态不满足 | 精确 span 跳过、删除折叠、reclaim filter 均不触发。 |
| 自定义比较器 / 带 timestamp | delta 点块索引关闭；CU memtable 要求 bytewise 和 28 字节定长键（timestamp 不属于该键契约）。 |
| 非 `kBinarySearch` / 非 BlockBasedTable | 无表级点块索引；Delta consume 页目录仍由 `DeltaCuTableReader` 使用（其自身格式不依赖表索引类型）。 |
| 元数据缓存开关为 `true` | 常驻 direct 点路径关闭；cached INDEX iterator 可用。 |

---

## 6. 横向对比矩阵

“—”表示该 CF 不适用或没有该路径。

| 能力 | index | cudesc | delta |
|---|---|---|---|
| SST 本地放置默认 | 是 | 是 | 是 |
| 点块索引自动开启 | 加速（比较器不限） | 加速 + Bytewise | 加速 + Bytewise |
| 常驻 INDEX direct Get | 点索引 + 元数据常驻 + 无快照 | 同左 | 同左（普通 DATA SST） |
| Bloom 点哈希复用 | 点索引 + 点过滤键 | 同左 | 同左 |
| WBWI 点读快路径 | 按 CF 名，无条件 | 加速 + 无 timestamp | —（走普通 WBWI） |
| AllVersions 轻量实现 | 按 CF 名，无条件 | 加速 | Delta 专用 + 版本 span 缓存（加速） |
| 捕获读视图 / 下界越界证明 | 加速 + 无 timestamp + 下界 + 非 tailing | 加速 + 无 timestamp + 下界 + 非 tailing | — |
| L0 不重叠 run | 加速 + 无 timestamp | 加速 + Bytewise + 无 timestamp | — |
| LevelIterator 间隙裁剪 | 按 CF 名 + 无 timestamp | 加速 + 无 timestamp | — |
| 有序批次计数 | 加速 + 无 timestamp | 加速 + Bytewise + 无 timestamp | 加速 + 无 timestamp |
| memtable 栈上键编码 | 加速 | 加速 | 加速 |
| memtable 追加 seek hint | 加速 + 无 timestamp | 加速 + 无 timestamp | — |
| 构建器加速入库 | 加速 | 加速 | 加速 |
| CU memtable | — | — | 加速 + `delta_cf_use_cu_memtable` + Bytewise |
| direct-consume flush | — | — | CU memtable + 无 range del/filter/merge/paranoid/full_history_ts_low |
| consume-bearing SST reader | — | — | Delta CU table magic 的 SST |
| 精确 consume span 跳过 | — | — | 生命周期 + 自定义 job snapshot + 稳定终态 + Bytewise |
| 等价删除折叠 | — | — | 生命周期 + 无 merge/filter/范围墓碑 + Bytewise + 无 timestamp |
| 周期内存回收 | — | — | 生命周期 |
| 原子批次投影 | — | — | 显式 flag + CU + Bytewise |
| 元数据默认常驻 | 是（DB 开关默认 false） | 是 | 是 |
| 本地预算默认无限 | 是 | 是 | 是 |

补充：

- `index` 的 WBWI/AllVersions 路由与 L0 间隙裁剪不受加速开关影响；但点目录、L0 run、memtable hint、构建器、有序计数、捕获视图受加速门控。
- `cudesc` 的点块目录、L0 run、有序计数以 Bytewise + 无 timestamp 为前提；WBWI 与捕获视图只要求无 timestamp。自定义比较器仍可使用 WBWI 轻量查找，但 bytewise 专属路径关闭；timestamp 非零会回退更多路径。
- `delta` 的 CU 路径以 Bytewise + 不可变 entry 为前提；生命周期与加速开关绑定，但 SST 本地放置独立。

---

## 7. 代码索引

### 7.1 开关与校验

- `include/rocksdb/options.h:710`：`delete_obsolete_files_period_micros`
- `include/rocksdb/options.h:1484-1522`：陈旧文件跳过、SST tiering、三 CF 加速/缓存开关
- `include/rocksdb/advanced_options.h:255-280`：`sst_local_storage`、预算、`enable_delta_local_lifecycle`
- `include/rocksdb/table.h:149`：`enable_point_block_index`
- `db/column_family.cc:209-224`：无路由时回落本地放置
- `db/column_family.cc:461-529`：CF sanitize、点块索引、缓存策略、Delta 生命周期派生
- `db/column_family.cc:1198-1213`：memtable 加速标志与 append hint
- `db/column_family.cc:1499-1513`：预算合法性
- `db/column_family.cc:1581-1605`：`SetOptions` 的本地放置回落
- `db/db_impl/db_impl_open.cc:44-91`：tiering 安装/跳过
- `env/tiered_sst_file_system.cc:714-805`：全本地目录列举快路径
- `db/db_impl/db_impl_open.cc:260-318`：打开时缓存策略强制与 CU 校验
- `db/db_impl/db_impl.cc:3273-3295`：建 CF 时 CU 校验

### 7.2 共享读/写路径

- `db/db_impl/db_impl.cc:1734-1760`：`NewInternalIterator` 的 SuperVersion 选择
- `db/db_impl/db_impl.cc:1895-1936`：`CaptureCFReadView` / `CFReadViewIsPastEnd`
- `db/db_impl/db_impl.cc:1951-2035`：child 预留、arena 清理
- `db/memtable.h:209-216`：`IsAfterLastKey`
- `db/memtable.cc:453-469`：栈上键编码/seek hint
- `db/memtable.cc:976-978`：最后插入键记录
- `db/memtable.cc:886-935`：Bloom 整键去重
- `db/write_batch.cc:2021-2093`：Delta 原子批次投影
- `db/write_batch.cc:2344-2362`：批上下文
- `db/write_batch.cc:2365-2386`：加速 CF 判定
- `db/write_batch.cc:3504-3565`：单条未准备 Put 快路径
- `table/block_based/block_based_table_builder.cc:122-130`：加速 CF 判定
- `table/block_based/block_based_table_builder.cc:465-471`：属性收集器跳过
- `table/block_based/block_based_table_builder.cc:522-525`：LZ4HC 上下文复用
- `table/block_based/block_based_table_builder.cc:1221-1245`：未压缩块缓冲复用
- `utilities/transactions/gaussdb/gaussdb_txn_db.cc:23-155`：有序批次计数

### 7.3 点块索引

- `db/column_family.cc:505-528`：自动开启
- `table/block_based/binary_search_index_reader.cc:14-30`：`GetPointBlock`
- `table/block_based/binary_search_index_reader.cc:62-126`：iterator 挂目录/借用目录
- `table/block_based/block.h:60-131`：目录结构
- `table/block_based/block.cc:1527-1580`：目录构建前置条件
- `table/block_based/block_based_table_reader.cc:1490-1520`：create context 传递
- `table/block_based/block_based_table_reader.cc:2892-2919`：direct point / ordinal resume
- `table/block_based/block_based_table_reader.cc:2963-2975`：DATA 早停
- `table/block_based/full_filter_block.cc:193-202`：Bloom 点哈希
- `table/block_based/block_cache.cc:19-24`：点目录缓存 key

### 7.4 index / cudesc

- `utilities/transactions/gaussdb/gaussdb_txn.cc:1019-1031`：`MultiGet` 路由
- `utilities/transactions/gaussdb/gaussdb_txn.cc:1065-1073`：`Get` 路由
- `utilities/write_batch_with_index/write_batch_with_index.cc:532-615`：单点 WBWI
- `utilities/write_batch_with_index/write_batch_with_index.cc:634-735`：MultiGet WBWI
- `utilities/write_batch_with_index/write_batch_with_index_internal.cc:395-449`：反向单次定位
- `utilities/write_batch_with_index/write_batch_with_index_internal.cc:745-800`：`GetFromBatchForIndex`
- `utilities/transactions/gaussdb/gaussdb_txn_db.cc:1249-1262`：AllVersions 分派
- `utilities/transactions/gaussdb/utils/all_versions_iterator_impl.cc:15-45`：轻量构造/捕获视图
- `utilities/transactions/gaussdb/utils/all_versions_iterator_impl.cc:370-455`：`FindValidImpl<IndexPath>`
- `db/version_set.cc:1969-2033`：L0 run / `LevelIterator` / `index_user_iterator`
- `db/version_set.cc:3043-3061`：`PrepareAppend`
- `db/version_set.cc:4021-4067`：L0 用户键不相交
- `db/version_set.cc:1248-1265`：间隙裁剪

### 7.5 Delta

- `include/rocksdb/utilities/delta_cu_memtable.h:8-...`：CU 键契约与工厂
- `memtable/delta_cu_rep.cc:189-286`：读状态/ hazard
- `memtable/delta_cu_rep.cc:514-609`：批上下文/生命周期摘要
- `memtable/delta_cu_rep.cc:611-...`：编码写路径
- `memtable/delta_cu_rep.cc:2107-2218`：Data iterator、consume runs、direct consume
- `memtable/delta_cu_consume_index.h:14-130`：consume index/span/proof
- `table/block_based/delta_cu_consume.h:21-260`：consume 页/联合目录
- `table/block_based/delta_cu_consume.cc`：页编解码
- `table/block_based/block_based_table_builder.cc:965-1010`：CU consume 写入
- `table/block_based/block_based_table_reader.cc:959-1135`：`DeltaCuTableReader`
- `db/flush_job.cc:951-1131`：direct consume flush
- `db/builder.cc:161-365`：`DeltaMemtableReclaimFilter`
- `db/builder.cc:540-594`：reclaim predicate / no-older-data
- `db/compaction/compaction_iterator.cc:467-528`：exact span skip
- `db/compaction/compaction_iterator.cc:530-...`：committed deletion folding
- `db/db_impl/db_impl_compaction_flush.cc:2078-2234`：周期回收
- `db/version_set.cc:4116-4126`：快照推进与 Delta 清理边界重扫
- `db/db_impl/db_impl.cc:3954-3975`：释放快照后调度 bottommost/Delta 回收
- `utilities/transactions/gaussdb/gaussdb_txn.cc:1213-1247`：提交后候选发布
- `utilities/transactions/gaussdb/gaussdb_txn_db.cc:405-423`：oldest-LSN 步长
- `utilities/transactions/gaussdb/utils/all_versions_iterator_impl.cc:127-316`：Delta 版本 span 缓存

---

## 8. 验证与性能记录

### 8.1 正确性

当前基线 `7e99801` 的完整测试记录（详见 `bench_logs/workload-20261108-fastpath/VALIDATION.md`）：

- Debug CTest（`build-stage4`，`ctest -j80 --timeout 1800`）：12,003/12,003 通过，1,072.74 s。
- ASAN/LSAN CTest（`build-asan`，`ctest -j80 --timeout 3600`）：12,003/12,003 通过，1,132.12 s。
- Delta 生命周期并发容量回落测试曾出现 flaky；已通过“强制两个显式 delta 输出 + 推进前 cleanup 事务”修正，`DeltaLifecycleTest` 在 3 轮 `-j80` 中每轮 80/80 通过；完整 tiered 测试 180/180 通过（258.46 s）。
- 发布版 `gaussdb_storage_bench` 冻结 8 线程负载：wall 327.24 s，user 1806.60 s，sys 128.26 s，max RSS 2,336,104 KiB，前台合计 247.33 s，run-root 636 MiB；六个 checksum 与基线一致。
- ASAN 构建仍有五个独立 benchmark 工具因缺少 `lz4.h` 无法编译；所有 CTest 二进制均构建并通过。

### 8.2 性能结论的使用边界

已有测量不支持“每个 CF 都稳定大幅提速”的笼统结论，引用时应按原报告限定：

- `index` 热点路径相对末尾控制：前台约 `-5.89%`（改善）。
- `cudesc`：前台约 `+0.30%`，完整进程约 `-3.64%`，总 CPU 约 `-2.57%`；不能把完整进程收益全部归因于 cudesc 快路径。
- Delta 生命周期：多轮稳定测试中吞吐大致持平，收益主要集中在 merge/drain 与内存回收行为，不应宣称稳定大幅吞吐提升。

参考：

- `docs/index_cudesc_hot_path_optimization_design_20261101.md`
- `docs/cudesc_bytewise_acceleration_results_20261101.md`
- `docs/delta_cu_index_performance_implementation_design_20261029.md`
- `docs/delta_memtable_sst_lifecycle_design_20261106.md`
- `docs/delta_lifecycle_iteration_results_20261106.md`
- `bench_logs/workload-20261108-fastpath/VALIDATION.md`

---

## 9. 必须保持的不变量

以下语义不因上述优化改变，代码审查和后续修改应继续作为硬约束：

1. 事务 prepare/commit/rollback、savepoint、读己之写、snapshot/CSN/xmin 校验、未提交/提交中状态、`TryAgain` 传播。
2. WAL、MANIFEST、checkpoint、recovery、flush/compaction 安装顺序与错误传播。
3. 精确 key/sequence/event/offset 身份；CU 范围只用于定位，不能代替可见性判断。
4. 范围墓碑、Merge、压缩过滤器、paranoid checks、full_history timestamp 存在时的原路径。
5. 自定义比较器/带 timestamp 的 cudesc、非 bytewise 的 delta 不强行套用 bytewise 快路径。
6. `delete_obsolete_files_period_micros = 6 h` 与 `skip_delete_obsolete_files_on_db_open = true` 保持不变。
7. SST 本地放置只改变物理位置，不改变 SST 格式与逻辑 LSM。

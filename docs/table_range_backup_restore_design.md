# 单 RocksDB 指定表全量备份与恢复设计

> 当前实现更新：本轮已收口为 default/CUDesc-only，delta/index 不再备份恢复；下文保留此前双列族方案的历史讨论，不能作为现行 API 或已交付范围。现行流程、接口、上层职责和限制请以 [总体方案](table_backup_restore_overview.md) 为准。上层资料第 11.3 节物理版本导出暂不采用，仍为可见 KV 导出。

> 文档状态：Draft v1.6（列族可选 + 运行期双模式保护）
>
> 目标分支：`port/delta`
>
> 日期：2026-09-12；快速阅读：[总体方案与进展](table_backup_restore_overview.md)
> 适用列族：`default`、`delta`

## 1. 先看这页：方案与实现进度

### 1.1 方案一句话说明

业务运行期间收到备份请求后，把每个用户选择的 `(列族, db_id, table_id)` 转换成 Key Range，在**请求到来后新取得的同一个逻辑快照**上只扫描这些目标，重新生成只含目标数据的外部 SST，最后用 `BACKUP_META` 描述并原子发布；恢复时再按同样的目标粒度选择 SST，校验后批量 ingest 到目标 RocksDB。

```text
运行中收到请求
  → 选择 default / delta，以及各自的表 ID 或 ALL
  → 每个 (CF, db_id, table_id) 的 Key Range
  → 每个请求只取得一次 {snapshot_lsn, snapshot_csn, xmin}
  → 只扫描被选择的 CF/range，生成 table × CF 专用 SST
  → 写 BACKUP_META，目录 rename 发布
  → 在全新且离线的目标库中按表恢复
```

这里的“全量”是每个被选中 `(CF, db_id, table_id)` 在一个读视图下的完整可见 KV，不是“强制把同一 ID 在所有 CF 都备份”，也不是复制源 SST、WAL、内部版本链或 GDCT barrier。备份请求**不与 DB open 或业务启动绑定**，也不能复用启动时创建的旧 snapshot。上层保障模式在取得一致的 C/S 后允许普通 DML 继续运行，历史版本和 DDL 保护保持到备份发布完成；本地保守模式则在整个备份期间阻塞本实例事务发布并暂停后台回收，不能据此宣称上层全局事务边界已经完整。

典型请求可以是：

```text
default only:  (default, db=1, table=CUDesc-A)
delta only:    (delta,   db=1, table=Data-B)
混合请求:      (default, db=1, table=CUDesc-A)
               (delta,   db=1, table=Data-B)
同 ID 双 CF:   只有调用方明确同时列出两个目标时才成立
```

### 1.2 当前做到哪里

| 模块 | 当前状态 | 简单说明 |
| --- | --- | --- |
| Delta 表范围 | **已完成** | 从 `(db_id, table_id)` 自动生成 `[prefix, PrefixSuccessor(prefix))` |
| CUDesc 表范围 | **已完成** | key 为 `dbid|tableid|cuid`（16B），前 8 字节与 delta 相同；使用相同表前缀范围，并按 CUDesc 完整键长度校验 |
| 列族/表独立选择 | **已完成** | 最小目标是 `(CF, db_id, table_id)`；支持 default-only、delta-only、混合不同表和显式同 ID 双 CF |
| 统一快照扫描 | **数据面已完成** | 所选 CF/range 共用一个读视图；新增 provider 自行创建请求级事务和 Snapshot，外部 DDL/事务保证通过 lease 接入 |
| 专用备份 SST | **已完成** | 一份 SST 只属于一个 `table × CF × range-shard`，含归属、统计和 CRC32C 校验 |
| `BACKUP_META` 与原子发布 | **已完成** | versioned metadata；只有最终目录 rename 后才算成功备份 |
| 指定目标/全部已记录目标恢复 | **列族可选最小版已完成** | 只支持原 ID；只要求本次实际恢复的 CF 满足 pristine，未选 CF 可不传 handle 且不受检查，调用期间保持离线 |
| 运行期按请求协调层 | **接口已完成** | 每个请求即时 Acquire 一次上下文并由 RAII 持有；不能在启动阶段缓存快照 |
| GaussDB 上下文 provider | **双模式实现已补充** | 本地保守模式阻塞事务发布并暂停后台回收；上层模式持有外部 lease 并允许并发写。两者都保留 CSNLog/GDCT 历史；真实上层 lease/DDL guard 待接入，见 [总体介绍](table_backup_restore_overview.md) |
| catalog/真正 `ALL_TABLES` | **待接入** | `ALL` 必须按 CF 由 provider 权威枚举，包括空表；当前尚未找到逻辑表、CUDesc 表与 Delta 表的目录映射，不能扫 key 猜测 |
| 生产恢复闭环 | **未完成** | RestoreGate、CUID reservation、commit/ready marker、启动 reconciliation 尚未交付 |

当前工作区的专项验证结果是 `table_backup_test` **30/30 通过**，GaussDB 的 `BackupReadViewPinsOneSnapshotForDefaultAndDelta` 也通过。新增用例覆盖 CUDesc 16B key、default-only、delta-only、两个 CF 选择不同表、同 ID 双 CF 独立 codec/统计、只恢复一个物理 target，以及 scoped runtime 请求在请求到达后只 Acquire 一次快照。旧 v1 metadata 的解码兼容代码已实现，但仍应补一份由旧版本真实产物生成的长期兼容 fixture。

所以目前已经具备“业务运行中收到请求 → 当场 Acquire 一次上下文 → 按显式 `(CF, db_id, table_id)` 生成可选择恢复的备份”的数据面。新接口不再自动补齐另一个 CF；旧双 CF 入口只作为兼容 wrapper 保留。普通 RocksDB provider 可以在 `Acquire()` 中现场调用 `DB::GetSnapshot()`；本分支的 GaussDB/delta 生产环境仍需接入 publication fence、GC/xmin pin 和 DDL/catalog guard，不能把只有物理 snapshot 的实现当成完整逻辑一致性方案。恢复端也仍未在线化，尚不能幂等跨崩溃收敛。

### 1.3 本轮新增与紧接着要做的事

本轮已经补上“运行期按请求备份”的通用执行层：

1. 每次备份请求都调用一次 `TableBackupContextProvider::Acquire()`，即时取得本次请求专属的表清单、read view 和稳定性上下文。
2. 上下文由任务 RAII 持有到最终目录发布完成；失败时释放 transaction/snapshot/guard，绝不跨请求复用。
3. 所有被选择的目标和 ranges 共用该次 Acquire 得到的唯一快照；只选择一个 CF 时仍按同一规则取得请求级快照。
4. 在最终目录 rename 前再次 `Revalidate()`，防止快照或外部 guard 在发布前失效。
5. 已加入运行期 fake provider 测试，证明 provider 可以先于业务请求长期存在，但 snapshot 只在请求内建立；snapshot 后对被选 CF 的新写入不会混入备份。

列族可选改造完成后，已补充可直接调用的 GaussDB provider：每次请求通过 source lease 取得 C/xmin 和目标清单，再创建只读 transaction/snapshot。默认本地保守模式持有发布门控、暂停后台 flush/compaction，并保护 CSNLog/GDCT 历史；上层保障模式由外部 lease 提供完整发布和活跃读者保护，允许业务继续写。未决事务在本地模式下报 Busy，不能静默遗漏或等待被自身门控阻塞的提交。真实上层 lease 和权威目录仍待接入；显式 `(CF, db_id, table_id)` 不依赖逻辑 catalog 映射。接口与使用限制见 [总体介绍](table_backup_restore_overview.md)。

本文其余章节保留详细正确性约束。实际公开接口以 [`include/rocksdb/utilities/table_backup.h`](../include/rocksdb/utilities/table_backup.h) 为准，目标态草案不表示对应状态机已经存在。

## 2. 背景与 PingCAP 方案取舍

参考材料包括本仓库中的 [26.8.20_补充官方来源.pptx](../26.8.20_补充官方来源.pptx) 以及 PingCAP 官方文档、博客和源码。

PPT 第 6～13 张（页脚 5～12）给出的关键链路是：

```text
table filter
    ↓
Table / Index / Partition → Key Range
    ↓
固定 BackupTS + MVCC range scan
    ↓
重新生成范围精确的 TiKV default/write CF SST
    ↓
backupmeta（schema 索引 + range / cf / file / checksum）
    ↓
选择表与文件 → 可选 ID rewrite → ingest
```

PingCAP 官方架构文档说明：TiKV backup worker 读取 BackupTS 对应的数据、生成并上传 SST，数据完成后由 BR 写 schema、范围、CF、文件与校验元数据。BR 可通过 schema 和 Key Range 解析目标文件，但 `brpb.File.table_metas` 允许一个 SST 涉及多个物理表，并不保证简单的一表一文件。稳定文档描述且公开实现可验证的路径是扫描 MVCC entries 并生成精确 `default/write` SST；协议中的粗粒度 `FILE` copy 仍列在公开开发事项 [TiKV #15001](https://github.com/tikv/tikv/issues/15001) 和 [TiDB #44942](https://github.com/pingcap/tidb/issues/44942) 中。

### 2.1 本方案保留的部分

- 表选择先转换为 Key Range，而不是寻找所谓“属于某表的源 SST”。
- 所有范围共享同一逻辑快照边界。
- 借鉴 BackupTS MVCC scan → 新 SST；本项目把它适配为扫描 `snapshot_lsn/csn/xmin` 下的最终用户态 KV，而不是复制 TiKV 的 MVCC entries 编码。
- 每个文件记录列族、范围、大小、KV 数和校验值。
- 数据完成后再发布元数据；“最终目录原子 rename 前备份无效”是本单机方案额外定义的提交协议。
- 恢复时先选择表/文件，再执行前缀改写和 bulk ingest。

### 2.2 单机版删除的部分

- PD、TSO、Region、Leader、Epoch 变化与 Region 重试。
- Split/Scatter、Peer 本地下载，以及分布式多副本相关调度。
- Raft proposal、MultiIngest 的多副本一致性。
- TiKV `default/write` MVCC 的特定编码。这里的 `default/delta` 是本项目自己的列族语义，不能机械映射。

### 2.3 不采用 RocksDB BackupEngine 的原因

当前 `BackupEngine` 的标准 Create/Restore API 以整个 DB 的 live file 集为单位，适合整库物理快照和不可变文件去重，不原生支持按表或 Key Range 恢复。一个源 SST 也可能横跨多张表。直接复制“与目标表相交”的 SST 会夹带范围外数据，并把过滤复杂度推迟到恢复阶段。因此它不能作为本功能的核心，只能继续服务现有整库物理备份场景。

## 3. 目标与交付边界

### 3.1 长期目标

- 支持显式指定一张或多张表，也支持通过目录枚举全部表。
- 列族是请求的一部分；最小选择单位是 `(CF, db_id, table_id)`，不自动增加用户没有选择的列族。
- 支持 default-only、delta-only、两个 CF 选择不同表，以及由调用方明确选择的同 ID 双 CF 请求。
- `ALL_TABLES` 按 CF 表达，例如可以只备份 delta 中的全部表；不把 whole-CF blind scan 冒充带空表描述的全表备份。
- 备份期间允许业务继续写；写入是否属于备份只由统一快照边界决定。
- 备份产物可再次按 `(CF, db_id, table_id)` 选择其中部分目标进行恢复。
- 支持原 ID 恢复；设计上支持恢复到新表 ID 的前缀改写。
- 备份文件损坏、范围配置错误、列族配置不兼容时 fail closed。
- 同一恢复请求实际选中的一个或多个列族在崩溃恢复后满足 all-or-nothing；未选列族不参与也不应被要求为空。
- 失败任务可诊断，重试不会无意中混入另一个快照时刻。

### 3.2 已提交 v1 的实际交付范围

- v1 曾只提供接收 `vector<ResolvedTableBackupSpec>` 的低层入口和 `CreateForDeltaKeyLayoutTables`，并把同一表身份同时展开到 default/delta、两者都按 28B Delta key 校验。当前 v2 已修正该限制；这些旧入口仅作为 source compatibility wrapper 保留。
- 提供 `CreateForDeltaKeyLayoutTablesAtRuntime`、`TableBackupContextProvider` 和 `TableBackupRuntimeContext`：静态校验通过的每个请求只 Acquire 一次新上下文，并持有到最终目录发布及 backup-root fsync 完成；显式表模式严格核对请求与解析结果，全表模式由 provider 在 guard 下返回完整 descriptor 清单。
- 低层入口中每张表显式给出 `default_ranges`，并给出与 `(db_id, table_id)` 完全一致的单个 canonical `delta_ranges`；固定布局入口则为两个 CF 都生成同一个 canonical range。
- 在一个调用方提供的 `TableBackupReadView` 上顺序扫描两个 CF，生成按 `table × CF × range-shard` 归属的外部 SST。
- 生成 versioned TLV `BACKUP_META`，记录表身份、两个 CF 的 ranges/统计、文件边界与 CRC32C，并通过相邻 `.inprogress` 目录 rename 发布本地备份。
- 恢复时可按 metadata 中的数值表身份选择子集；空选择表示备份内全部表。
- 仅支持 source/target 表身份不变的恢复；实现检查整个目标 `default` 和 `delta` CF 无 live SST/live blob file/memtable、DB 无 snapshot，且 GDCT MANIFEST/runtime 表为空，并由调用方保证 CUID allocator 等其余条件和 DB 全程离线。
- 非空的两个 CF 文件通过一次 `DB::IngestExternalFiles()` 调用导入；某 CF 无文件时不构造空 arg。

### 3.3 本轮已实现的列族可选范围

- 请求显式携带一个或多个 `TableBackupScope`；每个 scope 固定一个 CF，并选择显式 table IDs 或该 CF 的 `ALL`。
- 解析后的最小记录改为 `ResolvedTableBackupTarget{cf, table, ranges, codec, schema}`，而不是一张表内固定放 `default_ranges + delta_ranges`。
- 对显式 ID，default/CUDesc 和 delta 都直接用 `BE32(db_id)||BE32(table_id)` 生成 canonical range，不需要 catalog 中的逻辑表映射。
- CUDesc 完整 key 按已确认契约为 `dbid[4]|tableid[4]|cuid[8]`，共 16B；表范围和通用归属校验只依赖前 8B，不再要求它长成 28B Delta key。
- create/manifest/restore 只处理实际选中的 CF；未选择 CF 不要求传有效 handle，也不要求 pristine。
- 一个请求选择多个 CF 时仍共用一次 `Acquire()` 和同一 read view，恢复时仍用一次 multi-CF ingest 保留请求内原子性。
- `ALL` 按 CF 由 provider 返回完整 target 列表；在上层 catalog 映射接入前，显式模式先可用，真正 `ALL` 继续 fail closed。

### 3.4 本轮仍明确不交付

- 增量备份、日志备份和 PITR。
- 恢复内部 RocksDB sequence、事务版本链、WAL、CSNLog 或源 MANIFEST。
- 在线覆盖已有数据的 `REPLACE` 恢复。
- 远端对象存储、加密和跨机器传输；本次只实现本地文件系统。
- 在不同 comparator、不同 key codec 或不兼容 schema 间自动转换。
- 含命名列的 wide-column entity 编码/恢复；v1 只接受 iterator 表示为单一匿名 default 列的值，发现命名列时 fail closed，并将接受的值物化为普通 `Put`。
- 备份/恢复期间并行执行 DDL。
- `TableCatalog`、表名/filter 解析、逻辑表自动展开为 CUDesc/Delta 物理目标，或内置的按 CF 全部表枚举；当前运行期 SPI 可接收 provider 枚举结果，但仓库本身没有找到权威目录映射。空 catalog 的全表备份也暂不支持。
- 真实 GaussDB 上层 source lease（完整提交边界、active-reader pin、逻辑 DDL/catalog guard）；已有双模式 provider 和本地保守保护，不等同于生产上层契约已验证。
- source→target ID/prefix rewrite。
- 在线 `RestoreGate`、事务/compaction drain、DB open 时的 serving block。
- `__table_restore_meta`、commit/ready marker、确定性 operation id、幂等 retry 与启动 reconciliation。
- SHA-256 内容/意图摘要；本次只有 CRC32C，不能作为对抗恶意篡改的摘要。
- CUID allocator 的 high-watermark/exact-set reservation；本次恢复后是否可以安全开放 GDCT 业务由集成方额外保证。
- 声明 range 级的原子 pristine check、恢复后逻辑重扫以及 commit outcome unknown 的自动判定。

## 4. 当前代码基线与硬约束

### 4.1 RocksDB 本身不知道“表”

RocksDB 只看到按 comparator 排序的用户 key。它没有表目录，也无法从 `default` 列族通用地推导表名或表 ID。因此必须由上层目录/codec 提供：

- 全部可备份表的枚举；
- 表名到稳定逻辑标识的解析；
- 名称或逻辑对象如何展开为一个或多个 `(CF, db_id, table_id)`；
- 每个 CF 的完整表清单（`ALL` 模式必须包括空表）；
- 可选的 schema blob/fingerprint 与前缀改写规则。

但显式请求并不需要等待 catalog 接入：调用方只要直接给出 `(CF, db_id, table_id)`，引擎就能根据下面已确认的两个 key codec 生成范围。只有表名解析、一个逻辑表自动展开成哪些 CUDesc/Delta 目标，以及按 CF 的 `ALL` 枚举必须来自稳定 catalog/config 视图；这几件事不能由 RocksDB 扫描现有 key 推断。

### 4.2 CUDesc 与 Delta 都可以从前 8B 精确构造表范围

[`delta/delta_key.h`](../delta/delta_key.h) 定义的真实用户键为：

```text
dbid[4] | relid[4] | cuid[8] | offset[4] | udseq[8]
```

各字段均为大端序。因此 `delta` 中一张表的身份是 `(dbid, relid)`，不能只使用 `relid`。其精确范围为：

```text
P = BE32(dbid) || BE32(relid)
range = [P, PrefixSuccessor(P))
```

`PrefixSuccessor` 从末尾找到第一个非 `0xff` 字节，加一并截断其后字节；若整个前缀均为 `0xff`，上界为无穷。范围构造、边界比较和 key 归属检查必须使用目标列族 comparator，而不是直接假设 `memcmp`；内置 delta codec 仅在 comparator 与该大端布局兼容时启用。

业务方现已确认 `default` 中 CUDesc 的完整 key 为：

```text
dbid[4] | tableid[4] | cuid[8]
```

其中 `dbid/tableid` 与 Delta 使用相同的大端编码。因此两种 CF 的一张物理表都使用同一个 8B 前缀和同一个范围公式：

```text
P = BE32(dbid) || BE32(tableid)
range = [P, PrefixSuccessor(P))
```

二者只在前缀之后不同：CUDesc key 是 16B，Delta key 是 28B。范围构造只依赖 key 的 8B 表前缀。通用 `TablePrefixKeyBelongsToTable()` 因此接受任意至少 8B 且前缀匹配的 key；固定布局备份入口使用更严格的 CF 专属 codec：default 必须是 16B CUDesc key，delta 必须是 28B Delta key。这样既不再把 default 错当成 28B，也不会让畸形 CUDesc key 靠前缀蒙混通过。

这个结论解决了“给定物理 CF 和数值表 ID，如何生成 range”，不等于解决 catalog 映射。若一个上层逻辑对象对应多个 CUDesc 表或 Delta 表 ID，仍由上层展开成多个独立 `(CF, db_id, table_id)` 目标；引擎不假设两个 CF 中相同 table ID 具有业务关联。

### 4.3 一致性不只有 RocksDB sequence

[`include/rocksdb/options.h`](../include/rocksdb/options.h) 的 `ReadOptions` 除 RocksDB snapshot 外，还要求 GaussDB 事务读取设置 `snapshot_csn` 和 `xmin`。[`utilities/transactions/gaussdb/gaussdb_txn_db.cc`](../utilities/transactions/gaussdb/gaussdb_txn_db.cc) 还显示：

- `default` 读取会受事务的 RocksDB snapshot sequence 限制；
- `delta` 为了遇到自身已 flush 的写入，会扫描到更新的物理 sequence，再由 CSN callback 判定逻辑可见性。

此外，[`db/db_iter.cc`](../db/db_iter.cc) 会对 `delta` 叠加 GDCT 可见性过滤。当前普通 delta transaction iterator **不能直接作为跨 CF 备份迭代器**：它故意使用 `GetLatestSequenceNumber()` 而不是 transaction snapshot LSN，以支持 merge 事务读到自己的已 flush 写入。若一个事务已取得较早 commit CSN、但在 snapshot LSN 之后才完成物理发布，稍后创建的 delta iterator 可能读到它，而 default iterator 不会，两个 CF 就不再是同一物理切点。

因此正确的备份读取必须：

- 新增 `iterator_mode = kReadOnlyBackup`（或等价的专用 reader），强制 default 和 delta 的 `max_visible_seq` 都等于同一个 transaction snapshot LSN；
- 该模式禁止 transaction pending write，并且 delta 不叠加 WriteBatchWithIndex 的“读己之写”；
- 给所有范围设置同一组 `snapshot_csn/xmin`；
- 由上层在整个扫描期间真正 pin 住这个可见性视图和 GC/oldest-xid 边界；仅把数字写进 `ReadOptions` 不等于完成 pin；
- 底层仍使用 GaussDB CSN read callback，并继续执行 DBIter 的 GDCT 过滤；
- 不使用 root DB iterator，也不使用 `GetAllVersionsForDelta()`；后者面向版本/merge 扫描，不是逻辑快照导出。

备份集合的精确定义为：对每个 CF，选择 `sequence <= snapshot_lsn`、`commit_csn < snapshot_csn`、通过 xmin/事务状态检查，且未被 `snapshot_csn` 时刻 GDCT barrier 隐藏的最新用户值。

若任一迭代器返回 `TryAgain`、`TxnSnapshotTooOld` 或可见性错误，整个备份失败。不能只为失败范围获取新快照后继续，否则两个列族会来自不同时间点。

### 4.4 外部 SST 与 GDCT

[`SstFileWriter`](../include/rocksdb/sst_file_writer.h) 生成的外部 SST 中所有 key 的 sequence 均为 0，并要求 key 按 comparator 严格递增。

`delta` 还有额外要求：启用 GDCT 时，每个 live SST 必须带 `gdct_cuids` 属性，以便恢复 CUID 到物理 SST 的引用。正常 flush/compaction 由 [`db/column_family.cc`](../db/column_family.cc) 注入 `DeltaCUIDCollectorFactory`，但直接构造 `SstFileWriter` 不会自动继承这组内部 collector；现有测试中的 `IngestExternalDeltaSstWithoutGDCTProperty` 正是在验证缺少该属性的退化行为。

因此备份 writer 必须显式给 `delta` 追加 `DeltaCUIDCollectorFactory`。本次 v1 在开启严格 GDCT ingest 时解析该 property，把 file-ref records 放入对应 VersionEdit，并在 `LogAndApply` 成功后更新 HotspotManager runtime refs。生产目标态在解除维护模式前还必须核验这些状态，并提供启动时从 MANIFEST/live-file properties 补建和 reconciliation 的兜底；本次没有该启动闭环。

sequence-0 文件写入 `FileMetaData` 时，`smallest_seqno/largest_seqno` 仍为 0，但 `non_zero_smallest_seqno` 必须使用 `kMaxSequenceNumber` 表示“文件中不存在非零 sequence”，不能错误写成 0。严格 GDCT ingest 还应在复制进 DB 的最终 SST 上逐 key 核对 property 中的 CUID 集合，避免只信任可伪造或与实际数据不一致的 user property。

另一个必须修复的细节是 `HotspotManager::LookupRowCsn(0)`：普通 ReadCallback 把 sequence 0 视为已提交基线，但当前 GDCT 路径仍会查询 `CSNLOG[0]`，后者不保证是 frozen。必须先增加 `put_seq == 0 -> row_csn = 1` 的 fast path，否则恢复后的 delta 基线数据可能无法被后续 merge barrier 正确隐藏。

该 fast path 只有在 sequence 0 不再含混时才成立。RocksDB bottommost compaction 默认会把无需 snapshot 保护的普通 value sequence 清零；对 GDCT delta 这样做会丢失其 CSNLog 身份，并把 post-barrier 新版本误判为恢复基线。因此本次同时让 GDCT delta compaction 的 `preserve_time_min_seqno=0`，禁止 seq-zero 优化；普通事务 delta 数据保留原 sequence，sequence 0 专用于明确导入的 frozen/base SST。

### 4.5 GDCT barrier 的作用域比表更宽

当前 [`delta/global_delete_count_table.h`](../delta/global_delete_count_table.h) 的 `GDCTKey` 只有 `cuid`，不含 `dbid/relid`。现有测试也确认相同 CUID 的 barrier 会跨 table ID、跨 dbid 生效。

扫描时这不是问题：普通 delta iterator 已经把源库的 barrier 效果物化为“可见/不可见”。但是逻辑备份不会复制 barrier 本身，目标库已有的同 CUID barrier 可能再次隐藏刚恢复的 sequence-0 数据。即使恢复当时没有 barrier，其他表未来为相同 CUID 创建 barrier 也会产生跨表影响，所以只检查选中 range 或当前 barrier 集仍不充分。

生产目标态只接受满足以下条件的 delta 目标：

- 整个目标 `delta` CF 自创建起 pristine，没有用户 key、版本、tombstone、live SST、live blob file 或 memtable 数据；
- GDCT MANIFEST/runtime 中 committed/pending barrier、merge/group-commit 与 file-ref 状态全部为空；
- 上层 CUID namespace 尚未分配或复用，并提供按 operation id 幂等、持久化的 `ReserveRestoredCUIDs()`：若 allocator 单调则把 high-watermark 推进到全部恢复 CUID 之上，否则精确保留恢复集合，保证开放服务后不重用。

新建 RocksDB 实例可满足物理/GDCT 初始条件，因此目标态可把备份中的任意表子集恢复到新库；恢复器在 ready 前还必须持久化 CUID allocator 的保留状态。放宽约束需要先把 `GDCTKey` 扩为 `(dbid, relid, cuid)`，或提供全生命周期可证明的全局 CUID 隔离/重写方案，属于后续独立设计项。

本轮只检查实际恢复的 CF 没有 live SST、live blob file、memtable entry 或 live snapshot；若包含 delta，还拒绝非空的 GDCT MANIFEST/runtime 表。未选择的 default 或 delta 不参与检查。但它**没有**检查或保留上层 CUID namespace，也没有覆盖所有可能并发变化的原子 `RestoreGate`/`ReserveRestoredCUIDs()`。因此需要恢复的 delta target 必须在一次调用中选全；第一次实际安装非空 delta SST 后该 CF 已不再 pristine，不能用第二次调用追加。更重要的是，在集成层持久化保证恢复 CUID 永不复用之前，不能据此恢复成功状态直接开放 GDCT 业务。

## 5. 语义定义

### 5.1 选择语义

```text
EXPLICIT_TABLES(cf): 指定该 CF 中若干稳定 TableIdentity
ALL_TABLES(cf):      由同一 catalog snapshot 枚举该 CF 的全部用户表
```

一次请求由一个或多个 CF scope 组成，每个 scope 只能在 `EXPLICIT_TABLES` 与 `ALL_TABLES` 中选择一种模式。`TableIdentity` 至少包含 `dbid + relid`，表名仅用于展示和用户选择。最小且唯一的目标身份是 `(cf, dbid, relid)`；相同 `(dbid, relid)` 出现在不同 CF 时是两个目标，只有请求同时列出它们时才都备份。

以下请求都合法：

```text
scopes = [{cf=default, tables=[CUDesc-1, CUDesc-2]}]
scopes = [{cf=delta,   tables=[Data-7]}]
scopes = [{cf=default, tables=[CUDesc-1]},
          {cf=delta,   tables=[Data-7, Data-8]}]
scopes = [{cf=delta,   mode=ALL}]
scopes = [{cf=default, mode=ALL},
          {cf=delta,   tables=[Data-7]}]
```

目标态中“选择全部表”和“选择若干表”在解析后走完全相同的扫描管线。显式模式可直接从请求 identity 生成 range，不依赖 catalog 中 CUDesc/Delta/逻辑表映射。`ALL` 模式必须由 provider 在 catalog guard 下按该 CF 返回包含空表的完整 descriptor；两种模式都拒绝把 blind whole-CF scan 当作可逐表恢复的 `ALL_TABLES`。

### 5.2 数据语义

对于每个选中的 `(CF, db_id, table_id)`，备份包含快照时刻普通读操作能够看到的全部 `(user_key, value)`：

- 每个 user key 最多输出一次；
- MergeOperand 被解析为最终值，再以 `Put` 写入备份 SST；
- 已删除、已回滚、未提交、CSN 不可见或被 GDCT 隐藏的记录不输出；
- 不输出 point/range tombstone；
- 不保存源 sequence、WAL 或历史版本。

这是一份可恢复“状态”的 logical-physical hybrid backup：读取语义是逻辑快照，输出介质是可 bulk ingest 的物理 SST。

### 5.3 恢复语义

目标态计划提供：

```text
EMPTY_RANGE_ONLY + IDENTITY_OR_PREFIX_REWRITE
```

已提交 v1 实际只提供 `WHOLE_COLUMN_FAMILIES_PRISTINE + IDENTITY` 的受限双 CF 接口。当前 v2 仍是 whole-selected-CF pristine：只检查此次实际恢复的 CF，没有被选中的 CF 不需要 handle、也不要求为空。调用方仍必须保证更强的 pristine/GDCT 条件并全程保持 DB 离线；当前仍不提供 range-level restore 或 prefix rewrite。

目标态才考虑把 whole-CF 限制放宽成 `PHYSICALLY_PRISTINE_RANGE`。该检查要求整个声明范围不存在任何内部版本、point/range tombstone、memtable、live SST overlap 或 compaction output；仅仅普通查询为空不够。delta 仍受 4.5 节更强的 GDCT/CUID 全局约束，不能因为本次只选 delta 中的一张表就把检查缩成普通 range empty。

不提供普通 `OVERWRITE`：外部 SST 即使覆盖同名 key，也不会删除“目标存在但备份不存在”的 key，最终状态不是备份快照。未来的 `REPLACE` 必须通过影子 DB/CF 或一个包含 range clear 与 ingest 的新原子协议实现，不能用“先 DeleteRange，再 ingest”冒充原子替换。

## 6. 总体架构（目标态）

```text
                      ┌─────────────────────────────┐
CF scopes / ids / all ─▶│ TableCatalog + TableKeyCodec│
                      └──────────────┬──────────────┘
                                     │ ResolvedTableTarget[]
                                     ▼
┌─────────────────────────────────────────────────────────────────┐
│ TableBackupEngine                                               │
│  acquire one pinned {snapshot_lsn, snapshot_csn, xmin, ddl_epoch}│
│       └─ each selected (CF, table, range):                       │
│          visible iterator ─▶ CF-specific writer (+ delta CUID)   │
│  files + meta complete ─▶ checksums ─▶ atomic directory publish │
└─────────────────────────────────────────────────────────────────┘
                                     │
                                     ▼
┌─────────────────────────────────────────────────────────────────┐
│ TableRestoreEngine                                              │
│  verify/select ─▶ optional prefix rewrite ─▶ empty-range checks  │
│  ─▶ one multi-CF IngestExternalFiles ─▶ refresh GDCT ─▶ verify  │
└─────────────────────────────────────────────────────────────────┘
```

主要组件：

| 组件 | 职责 |
| --- | --- |
| `TableCatalog` | 解析名称/逻辑对象，或在一个 DDL/catalog snapshot 上按 CF 枚举全部表，提供 schema fingerprint |
| `TableKeyCodec` | 为 `table × CF` 生成范围、验证 key 归属、生成 rewrite rule |
| `BackupReadView` | RAII 持有事务 snapshot LSN、CSN、xmin/GC pin 和 catalog guard |
| `TableBackupEngine` | 范围规范化、可见扫描、SST 切分、校验与元数据提交 |
| `BackupMeta` | 表、列族、范围、文件、校验和兼容性信息的版本化索引 |
| `TableRestoreEngine` | 选择、校验、改写、原子多 CF ingest、恢复确认 |
| `RestoreGate` | 由上层提供的可 drain 维护令牌，阻止恢复期间的读写、DDL、snapshot、CUID 分配和 compaction，并支持启动时保持 serving blocked |

上述图和组件表描述生产目标态。本轮入口仍位于 `TableBackupEngine`：`CreateTargets` 接收已解析物理目标，`CreateForDeltaKeyLayoutTargets` 接收 `(CF, table)` 并自动生成公共前缀范围；两者都复用一个借用的 read view。恢复端没有 `TableRestoreEngine`/`RestoreGate`/catalog 层，调用方直接使用 `TableBackupEngine::Restore()` 并承担离线隔离责任。旧双 CF API 暂时保留为兼容层，实际 API 见 13.1 节。

## 7. 范围解析与校验

### 7.1 接口模型

本轮核心模型如下：

```cpp
struct TableIdentity {
  uint32_t dbid;
  uint32_t relid;
  std::string database_name;  // display/filter only
  std::string table_name;     // display/filter only
};

struct KeyRange {
  std::string begin;           // inclusive
  std::optional<std::string> end;  // exclusive; nullopt = +infinity
};

struct ResolvedTableBackupTarget {
  TableBackupColumnFamily column_family;
  TableIdentity table;
  std::string key_codec_id;
  std::string schema_fingerprint;
  std::vector<KeyRange> ranges;
};

enum class TableBackupSelectionMode { kExplicit, kAll };

struct DeltaKeyLayoutTableBackupScope {
  TableBackupColumnFamily column_family;
  TableBackupSelectionMode mode;
  std::vector<TableIdentity> tables;  // kAll 时必须为空
};
```

一个 `ResolvedTableBackupTarget` 只属于一个 CF 和一个数值表。`default`、`delta` 不要求同时出现；但一个已选择 target 必须保留 codec 定义的完整 range，即使扫描结果为零 KV，不能因为表当前为空就把 range list 留空。目标唯一键是 `(column_family, db_id, table_id)`，重复 target 或同 CF 跨表 range overlap 直接拒绝。

固定布局薄封装 `CreateForDeltaKeyLayoutTargets` 的每项输入是 `DeltaKeyLayoutTableBackupTarget{column_family, table, schema_fingerprint}`，引擎根据该 CF 选择 CUDesc 或 Delta codec，并自动生成同一个 canonical prefix range。通用低层入口 `CreateTargets` 直接接收 resolved targets；调用方对自定义 ranges 的完整性和 schema/catalog 稳定性负责。

旧 `ResolvedTableBackupSpec{default_ranges, delta_ranges}`、`CreateForDeltaKeyLayoutTables` 和 runtime request 的 `tables + options.all_tables` 暂时保留兼容。兼容入口仍把同一 identity 展开成两个 CF；新调用方必须使用 targets/scopes，不能依赖该默认扩展表达业务选择。

### 7.2 规范化规则

- 所有范围统一为 `[begin, end)`。
- 使用该 CF comparator 检查 `begin < end`。
- 同一 `table × CF` 内允许合并相交或相邻范围。
- 固定布局入口中，无论 CF 是 default 还是 delta，规范化结果都必须是该表唯一、完整的 canonical prefix range；通用 resolved target 可由 codec 提供多个不相交 range。
- 不跨表合并范围；不同表范围发生重叠时直接拒绝，避免一个 KV 被备份两次或错误归属。
- 固定 Delta codec 要求完整 28B 布局并反解相同 `(db_id, table_id)`；固定 default/CUDesc codec 要求完整 16B 布局并复核相同公共表前缀。用户 `validate_key` callback 不会被覆盖，内置完整键校验通过后仍会调用，可继续叠加部署自己的业务约束。
- 范围、表 ID、codec id 和 schema fingerprint 全部写入元数据，恢复时重新验证。
- 目标态在扫描结束时再次核对 catalog epoch；本次 v1 不记录 catalog epoch。运行期 context 可以由外部 provider 持有并复验 DDL/schema guard，低层入口则仍把它作为调用方前置条件。

## 8. 一致性读视图

### 8.1 生产目标态获取顺序

1. `TableCatalog::AcquireReadGuard()`，得到稳定目录视图和 `catalog_epoch`。
2. 上层事务管理器建立并 pin 一个合法的 `{snapshot_csn, xmin}` publication fence：所有 `commit_csn/publish_csn < snapshot_csn` 的数据写入、CSNLog、`OnCUCommit` 与 GDCT barrier 必须已经发布到本 RocksDB，且 fence 建立后不允许再迟到发布一个更早 CSN 的 data/barrier。仅取得一个 CSN 数值不满足该条件。
3. 以 `TransactionOptions{set_snapshot=true, csn=snapshot_csn}` 创建无写入的 GaussDB transaction，立即取得唯一的 RocksDB `snapshot_lsn`。
4. 构造统一 `ReadOptions`：
   - `snapshot_csn = pinned snapshot_csn`
   - `xmin = pinned xmin`
   - `fill_cache = false`
   - `verify_checksums = true`
   - `total_order_seek = true`
   - 配置顺序扫描 readahead
5. 所有被选 CF/range 依次通过同一 transaction 的 `kReadOnlyBackup` adapter 创建 iterator；adapter 对每个被选 CF 都固定 `max_visible_seq=snapshot_lsn`，单个 iterator 用完立即销毁。
6. 最终目录 rename 且 backup root fsync 成功后，才释放事务 snapshot、xmin/GC pin 和 catalog guard。

### 8.2 本次 v1 实际边界

本次保留直接借用 `TableBackupReadView` 的低层入口，同时新增运行期入口。运行期入口在业务请求到来后调用一次 `TableBackupContextProvider::Acquire()`；返回的 `TableBackupRuntimeContext` 本身就是 read view，并同时负责持有 catalog/DDL guard、publication token、逻辑 GC/xmin pin 和只读 transaction。引擎把它持有到最终目录 rename 与 backup-root fsync 全部完成，失败路径也由 RAII 释放。provider 对象可以在 DB open 时初始化，但严禁在此时预建 snapshot/context，也严禁跨请求复用；真正的备份时刻是本次 `Acquire()` 内建立 snapshot 的时刻。

普通 RocksDB 可在 provider 的 `Acquire()` 中使用 `NewDBSnapshotTableBackupReadView()`。GaussDB provider 则必须在该次 Acquire 中新建 snapshot-bearing transaction，再使用 `NewGaussdbTableBackupReadView()`，并保证 transaction 没有 pending/曾 flush 的写入。所有被选范围均从同一 context 创建 iterator，即使请求只选一个 CF 也不改变 Acquire 时机。引擎会在开始扫描前、扫描完成后以及最终目录 rename 前调用动态分派的 `Revalidate()`；生产 context 必须同时复验底层 read view 和所有外部 guard/pin，且不能借机更换快照。

`snapshot_sequence/snapshot_csn/xmin` 会写入 metadata，但数值被记录不代表引擎已经完成 CSN publication fence、GC pin 或 DDL guard；真实 provider 仍是集成方责任。本次 API 也没有把 `catalog_epoch` 写入 metadata。仓库现有 Gauss factory 只验证调用方传入的已有 transaction，并不会自行 `SetSnapshot()`，所以不能把它单独当作“请求时新建”的保证。

### 8.3 为什么本次 v1 默认单扫描线程

GaussDB `Transaction` 及其 active iterator 容器没有线程安全承诺。本次 v1 使用一个 read view 顺序扫描，先保证正确性和可复现性。后续并行化应使用共享同一外部可见性令牌的只读 derived transaction，且必须证明它们的 RocksDB snapshot LSN 完全相同，不能简单为每个 worker 新建普通 transaction。

## 9. 备份流程

### 9.1 准备阶段

1. 业务在任意运行时刻提交请求。先校验 scopes、每个 CF 的显式/全表模式、重复 `(CF, table)` 和被选 CF handle；不在 DB open 或服务启动阶段建立备份 snapshot。未选 CF 的 handle 可以为 null。
2. 运行期入口只调用一次 `provider->Acquire()`，得到本请求专属且 RAII 持有的统一 context。每个 `kExplicit` scope 要求 provider 的 `resolved_targets()` 对该 CF 返回与请求完全相同的 identity 集合；每个 `kAll` scope 的请求 tables 必须为空，由 provider 在同一 catalog guard 下枚举该 CF 包含空表在内的完整清单。未请求的 CF 不允许被 provider 静默补入。本次不支持 catalog 中零张表的全表备份。
3. 固定布局入口把每个 `(CF, table)` target 转换为 canonical prefix range，并按 CF 选择 CUDesc/Delta ownership 校验；随后与低层 `CreateTargets` 一样规范化全部 `ResolvedTableBackupTarget`。当前引擎不解析名称/filter，也不自行枚举 catalog。
4. 只确认被选择的 CF handle/options 合法，并在 metadata 中只记录这些 CF 的名称、comparator、timestamp size、merge operator和 table factory；`key_codec_id/schema_fingerprint` 记录在 target descriptor 中。本次不记录完整格式参数或关键 delta options fingerprint。
5. 在 backup root 下排他创建 `<backup_id>.inprogress/`；该目录创建本身提供同一 `backup_id` 粒度的互斥，本次没有独立 `BACKUP_LOCK`。in-progress 与最终目录位于同一父目录，保证最后的 directory rename 原子。目标态还要用 no-follow/openat 或等价存储原语拒绝符号链接逃逸；本次 v1 只接受实现生成的 canonical 相对路径并拒绝 `/`、`\\`、`.`、`..` 组件，不把可被攻击者替换目录项的介质视为信任边界。

### 9.2 扫描并写 SST

对每个 `table × CF × range`：

1. 将 range 的 begin/end 绑定到 `ReadOptions.iterate_lower_bound/iterate_upper_bound`。
2. 从 `begin` 执行 `Seek()`，迭代到 exclusive end。
3. 对每个返回项：
   - 检查 iterator status；
   - 用 codec 验证 key 归属；
   - 验证 key 相对上一个 key 严格递增；
   - 更新有长度分隔的逻辑 checksum、KV 数、key/value bytes；
   - 用 `SstFileWriter::Put(key, value)` 写入当前文件。
4. 文件达到 `target_sst_size` 后，只在完整 KV 边界结束当前文件并打开下一文件。建议默认 128 MiB，可配置。
5. `Valid()` 循环退出后再次检查 `iterator->status()`；I/O 错误可能恰好让 iterator 变为 invalid，不能只在循环体内检查。未来 rewrite reader 采用同一规则。
6. 零 KV 的合法范围不调用 `Finish()`，在 metadata 中记录零 KV 覆盖。
7. `Finish()`（当前实现已 Sync+Close）后记录 `ExternalSstFileInfo`，再对整个文件计算 CRC32C。若 DB 已配置 file checksum generator，同时记录其函数名和值；目录项持久化由 9.4 节统一处理。

每个 SST 只能包含一个表和一个 CF。这是本单机方案比 BR 更强的文件归属 invariant：从全量备份中恢复单表时无需再次过滤 SST 内容，只在改写目标 ID 时重写文件。

### 9.3 writer 配置

- 从 `DB::GetOptions(cf_handle)` 取得已 sanitize 的源 CF 配置，但构造 `SstFileWriter` 时传 `column_family=nullptr`。这样 SST 使用正确 comparator/options，却把 CF id 写成 unknown；否则源、目标 DB 的同名 CF id 不同时，external ingest 会以 `External file column family id don't match` 拒绝。真实 CF name 由 backup metadata 和自定义 properties 记录。
- 本次 v1 拒绝 timestamp-aware comparator，除非另行实现带 timestamp 的 `Put` 与 metadata 兼容检查。
- 不盲目继承全部应用 collector。生产目标态应增加“显式声明支持 external writer”的 allowlist，并按 factory `Name()` 去重；本次 v1 尚无该 allowlist，因此清空应用 collector，仅为 delta 显式追加一次 `DeltaCUIDCollectorFactory`，再追加本功能 collector。依赖其他自定义 SST properties 的部署需要先扩展该接口，不能假定这些属性已被备份 SST 保留。
- 增加 `TableBackupPropertiesCollector`，在 SST user properties 写入：
  - `table_backup.format_version`
  - `table_backup.backup_id`
  - `table_backup.file_id`
  - `table_backup.dbid/relid`
  - `table_backup.cf`

这些属性用于审计、文件归属校验和故障诊断。生产目标态的跨崩溃恢复提交状态应由 11.4 节的原子 marker 判断，不能仅凭 live SST properties 猜测；本次 v1 尚无该 marker，因此也不提供跨重启幂等状态判断。

### 9.4 提交备份

1. 确认每个计划范围都有成功结果（包括显式的空范围）。
2. 再次校验 read view 状态；目标态还需校验 catalog epoch，本次 v1 没有 catalog epoch。
3. 对所有新建 SST 所在目录及其新建父目录执行 bottom-up fsync，保证 `data/<cf>/<table>/...` 的目录项先持久化。
4. 写 `BACKUP_META.tmp`，fsync 文件。
5. 原子 rename 为 `BACKUP_META`，fsync `.inprogress` 目录。
6. **紧邻最终发布前**第三次调用 context/read view 的 `Revalidate()`。失败时只保留 `.inprogress`，不能出现最终目录。该检查之后不再调用可变业务回调；RAII guard 本身必须保证 check→rename 之间不会失效。
7. 将 `<backup_id>.inprogress` 原子 rename 为 `<backup_id>`，fsync backup root，随后才销毁运行期 context。

若 backup root 由本次调用首次创建，还要在创建后先 fsync 它的父目录，避免 API 返回成功后因断电丢失整个新目录项。

第 7 步的 directory rename 是唯一对外提交点。只有最终 `<backup_id>/BACKUP_META` 存在且校验通过时备份才有效；任何 `.inprogress` 目录恢复端都必须拒绝。本次 v1 不提供 `.inprogress` 自动 reconciliation/finalize，残留目录需由运维确认后清理或重新发起备份。目标态可以在全量复核并补齐 bottom-up fsync 后再设计自动 finalize，但补做前仍未发布。

## 10. 备份目录与元数据

建议目录：

```text
<root>/<backup_id>/
  BACKUP_META
  data/
    default/
      db-00000001-table-0000002a/range-00000000-part-00000000.sst
    delta/
      db-00000001-table-0000002a/range-00000000-part-00000000.sst
```

### 10.1 `BACKUP_META` 编码

为避免给 RocksDB utility 新增 protobuf 依赖，本次 v1 使用 versioned binary TLV：

```text
magic "TRBKUP01"
major_version / minor_version
repeated { tag, payload_length, payload }
trailing metadata_crc32c
```

未知 tag 可按长度跳过；未知 major version 拒绝。所有 key/range 使用 length-prefixed bytes，不能按 C string 处理。解析器设置文件数、字段长度和总分配上限。

本次编码/解码双向限制为：表数不超过 100,000、全局 range 数不超过 1,000,000、SST 数不超过 1,000,000、单个字符串不超过 1 MiB、完整 metadata 不超过 64 MiB。Create 在建立 staging 前校验静态字段，扫描过程中限制 key/文件/part 数，最终编码再次精确核算；Decode 在 `resize()` 前用剩余字段字节数约束声明计数，避免截断输入触发大分配。

尾部 CRC32C 用于发现偶发损坏。本次 v1 没有 SHA-256，不能把 CRC32C 当作防碰撞或防恶意篡改摘要；目标态的 operation identity 才要求对原始 metadata 做 SHA-256。

### 10.2 当前编码字段与 v2 选择语义

- 根字段：`backup_id`、`snapshot_sequence`、`snapshot_csn`、`xmin`、`all_tables` 审计标志以及 CF/table/file records；不含创建/完成时间、filter 文本或 `catalog_epoch`。
- CF descriptor：只记录本次至少有一个 target 的 CF，包括 kind/name、comparator、merge operator、table factory、timestamp size；不含完整 options fingerprint。
- target descriptor：每条只记录一个 `(CF, db_id, table_id)`，并带自己的 `key_codec_id`、`schema_fingerprint`、规范化 ranges 及 entry/key/value/logical-CRC32C 统计。同一数值 table ID 若同时选择两个 CF，会编码为两个彼此独立的 target，不再共享 codec/schema 字段。
- file descriptor：安全相对路径、file/table/CF/range/part 身份、请求 range、实际 key bounds、逻辑统计、file size、whole-file CRC32C、sequence number 和 range-deletion count。
- SST user properties：format/backup/file/table/CF 身份；delta SST 始终带严格的 `gdct_cuids` property。目标 delta CF 开启 GDCT 时，ingest 还会把该 property 转为持久化/runtime file refs。

本轮写出 metadata major v2，并继续读取旧的 major v1 双 CF 备份。v1 的“一张表内含两个 CF”记录在 decode 后展开成两个 flat targets；v2 原生允许一个请求只有一个 CF，或者两个 CF 选择完全不同的 table IDs。恢复端会重新读取 SST，验证 metadata、路径、文件大小/CRC32C、SST properties、sequence 0、无 delete/merge/range tombstone、实际 bounds 和逻辑统计后才 ingest。随后把期望大小/CRC32C 传给 ingestion job，并为所有实际选中 CF 开启 `require_plain_sequence_zero_entries`；job 在 CopyFile 后重新解析 DB 内部私有副本，逐条 raw 扫描 point record，强制 `sequence==0 && type==kTypeValue`，再核对大小/CRC32C。因此首尾为 0 但中间 sequence 非 0、blob index/其他 value type，以及预检与复制之间源路径被替换，都不会成为已安装文件。delta 还叠加实际 key CUID 集合与 `gdct_cuids` 的精确核对。

### 10.3 生产目标态扩展

后续生产格式还需要加入 catalog epoch、表展示名称/filter、schema blob、关键 CF/delta options fingerprint、RocksDB file-checksum 信息、CUID 精确 reservation material，以及用于确定性 operation/install plan 的 SHA-256。新增字段须遵循 major/minor/tag 兼容规则，不能在不升级格式的情况下改变现有字段语义。

## 11. 恢复流程：当前最小版与生产目标态

### 11.0 本轮实际恢复路径

本次交付的恢复路径有意收窄为离线、identity-only 的最小闭环：

1. 调用方在进入 `TableBackupEngine::Restore()` 前停止目标 DB 的业务读写、snapshot、DDL 和 compaction，并保持到函数返回；引擎没有可替代该约束的在线 `RestoreGate`。
2. 读取 `BACKUP_META`，按数值 `(db_id, table_id)` 选择表；`tables` 为空表示选择 metadata 中已经记录的全部表，而不是从目标 catalog 枚举全部表。
3. 校验 metadata CRC32C、canonical 相对路径、SST whole-file CRC32C、SST properties、sequence 0、无 delete/merge/range deletion、实际 key bounds 和表/CF 逻辑统计；DB 私有副本再逐条验证所有 internal point record 都是 sequence-0 plain value。
4. 只支持 source/target identity 相同；不生成 staging rewrite SST，也不支持 source→target ID/prefix rewrite。
5. 只要求本次所选 target 涉及的 CF 整体没有 live SST、live blob file 或 memtable entry，且 DB 没有 live snapshot；选中 delta 时才要求 GDCT MANIFEST/runtime 表为空。该检查是 whole-selected-CF 粒度，不是目标 ranges 的在线原子 pristine checker，也不替代 CUID allocator reservation 或调用方离线 gate。
6. 把实际选中 CF 的非空文件组成参数，只调用一次 `DB::IngestExternalFiles()`；只有一个 CF 时传一个 arg，多个 CF 时传多个 arg。`allow_global_seqno=false`、`move_files=false`，并传入每个文件的期望 size/CRC32C。ingestion job 复制到 DB 私有路径后重新解析并核验该副本；选中 delta 时还逐 key 核对实际 CUID 集合与严格 `gdct_cuids` property，再把 file refs 纳入同一个 VersionEdit。
7. 函数成功仅表示本次 ingest 调用成功返回；没有 `__table_restore_meta`、commit/ready marker、operation id、post-verify 或启动 reconciliation。

由于没有持久化 marker，若 ingest 进入 MANIFEST 提交后返回非 OK，本次 API 不能自动区分 definite-not-committed 与 commit-outcome-unknown，也不能安全地把同一请求当作幂等操作直接重放。ingestion job 在 MANIFEST I/O 结果不确定时会保留 DB 私有 SST 和 pending-output guard，直到 close/reopen 判定 MANIFEST 是否引用这些文件，避免错误清理造成“MANIFEST 已引用但 SST 缺失”；但该保留策略不等于提交结果消歧。此时必须继续保持 DB 离线，由集成方 close/reopen、检查数据并人工处置。由于没有 CUID reservation，GDCT 部署还必须由集成方在开放服务前持久化保证恢复出的 CUID 不会被后续分配复用。

以下 11.1～11.5 节描述的是**生产目标态**，不是本轮已实现行为。

### 11.1 生产目标态前置条件

- 调用方持有 `RestoreGate`：先阻止新业务读写、DDL、snapshot、iterator、backup/restore、CUID 分配与 compaction 调度，再等待既有事务、pending write/publish、DB SnapshotList、iterator/backup read view、GDCT pending merge/group-commit/`OnCUCommit` 和相关 compaction 全部退出。该 gate 必须保持到 serving-ready marker 持久化。
- 请求涉及的 `default`/`delta` 已按应用配置创建；本功能不自行执行 DDL，未选 CF 不参与。
- 内部列族 `__table_restore_meta` 已用 bytewise comparator、Level compaction style、无 merge、`disable_auto_compactions=true` 创建并在以后每次 DB open 时列出；它只接收本协议生成的 sequence-0 marker SST，不允许普通 Put、flush、manual compaction 或用户访问。
- 目标 comparator、codec 和 schema fingerprint 与 metadata 兼容。
- 只要恢复选择含 delta，整个目标 `delta` CF/GDCT/CUID namespace 就必须满足 4.5 节的 pristine 条件；只含 default 时不要求 delta handle 或 delta pristine。
- 备份目录只读，恢复临时文件放在独立 staging 目录。

### 11.2 生产目标态计划与校验

1. 读取并校验 `BACKUP_META` magic/version/CRC。
2. 根据请求选择全部或部分 table descriptor；请求的表不存在则失败。
3. 解析 source→target TableIdentity 映射，生成每个 CF 的 rewrite rule。
4. 通过 codec 重新计算目标 ranges，确认 schema/key codec 匹配；不同 source table 映射出的 target ranges 也不得重叠。
5. 只使用 target DB identity 与 immutable logical intent（backup-meta SHA-256、选中的 source table/file identity 与已记录逻辑摘要、rewrite mapping、目标 ranges、codec/schema fingerprint）计算 11.4 节的确定性 operation id；它不得依赖 staging SST bytes、临时路径、db session id 或本次 writer 生成的 properties。
6. 查询该 operation 的 commit/ready marker；已提交任务从持久化 install plan 进入 reconciliation，不再生成 staging 或执行第二次 ingest。
7. 只有新任务才检查所有相对路径、文件大小、whole-file CRC32C、RocksDB block checksum、实际 key bounds 和同 CF 文件 overlap，然后进入 physical-pristine/GDCT preflight 与 rewrite。

普通可见性扫描不能证明物理 pristine：它看不到 tombstone、被覆盖版本，而且空备份根本没有数据 SST。实现必须在内部原子 ingest 接口中对**声明的完整目标 ranges**检查：

- mutable/immutable memtable 中的 internal point version 与 point/range tombstone；
- 所有 live SST 的边界和内部 range tombstone（包括起点在 `begin` 前、但覆盖本 range 的 tombstone）；
- 已注册/正在结束的 compaction 及其可能 output range；
- 对 delta 恢复则检查整个 CF，以及 GDCT MANIFEST/runtime/CUID namespace 状态。

允许因 file bounds 过宽而保守拒绝，不能漏报。检查必须覆盖空 range、首个备份 key 之前、末个 key 之后及 SST 间隙；不能只检查待 ingest 文件的 actual bounds。计划阶段可先做一次只读 preflight 以尽早报错，但权威检查必须与 ingest 合并为内部 `VerifyDeclaredRangesPristineAndIngest()`：把每个 CF 的完整声明 ranges 随 ingest args 传入，在进入 write thread、等待 pending writes、持有 DB mutex 后，检查 SnapshotList/GDCT pending/目标 compaction 与全部物理范围，并在同一临界区立即执行各 ingestion job。检查与安装之间不得释放保护。preflight 使用的 snapshot/iterator 必须在调用该原子接口前销毁。

### 11.3 生产目标态 ID/prefix rewrite

- source 和 target identity 相同时直接使用原备份 SST。
- identity 不同时，通过 `SstFileReader` 顺序读取备份 SST，按该 CF 的规则改写 key prefix，再使用目标 CF options 生成 staging SST。
- delta 的内置规则只替换前 8 字节 `(dbid, relid)`，保留 `cuid/offset/udseq`。
- default 的规则由 `DefaultTableKeyCodec` 提供。
- rewrite 必须是一对一、无冲突并保持 comparator 顺序；每个输出 key 都重新验证目标表归属。
- 所有 rewrite SST 都重新生成 target table-backup properties；delta 另外注入严格去重的 CUID collector。

不允许边读边写入在线 DB；所有 rewrite SST 完成并校验后才进入 ingest。

### 11.4 生产目标态多列族原子 ingest

恢复器先对可在 rewrite 前确定的 logical intent 做 canonical encoding。只有它参与幂等 operation key；随后新任务完成文件验证/rewrite，再生成包含实际安装材料的 immutable install plan：

```text
backup_meta_sha256 = SHA256(raw BACKUP_META)
logical_intent_sha256 = SHA256(canonical LogicalRestoreIntent)
operation_id = SHA256(target_db_identity || logical_intent_sha256)

install_plan_sha256 = SHA256(canonical InstallPlan)
```

`InstallPlan` 包含 logical intent hash、target-key 口径 expected count/bytes/checksum/bounds、将要安装的 source/staging file content digests、完整声明 ranges，以及 CUID reservation material。物理 SST 每次生成的 `db_session_id` 等可变字段不进入 operation id；否则相同逻辑重试会得到新 marker key。`target_db_identity` 取 RocksDB 持久化 DB identity；若接入环境不能提供，调用方必须提供跨重启稳定且唯一的目标实例 ID。用户传入的 `request_id` 只用于日志。

随后为内部 `__table_restore_meta` CF 生成一个 commit-marker SST：

```text
key   = restore/<64-hex-operation-id>/0-commit
value = format_version + backup_id + logical_intent_sha256 + install_plan_sha256

key   = restore/<64-hex-operation-id>/1-plan/<fixed-width-chunk-no>
value = bounded canonical InstallPlan chunks
```

对单调 CUID allocator，plan 持久化 `reservation_mode=HIGH_WATERMARK` 和最大恢复 CUID；对非单调 allocator，持久化 `reservation_mode=EXACT_SET` 与 sorted-unique CUID 全量。两种模式都记录 count/digest；exact set 或 plan 超过上限时必须在 ingest 前失败。持久化 plan 让 commit 后的启动 reconciliation 不依赖 staging/备份介质即可恢复 GDCT/CUID 状态和期望摘要。marker SST 使用 `__table_restore_meta` 自身的 options 构造，同样令 external SST 的 CF id 为 unknown。读取 marker 走 root DB 的内部 raw read 路径并受 `RestoreGate` 保护，不经过用户表事务迭代器。

将同一 CF 的全部文件放入一个 `IngestExternalFileArg`，marker 作为第三个不同 CF 的 arg，然后只调用一次：

```cpp
db->IngestExternalFiles({default_arg, delta_arg, restore_meta_arg});
```

某个数据 CF 没有非空 SST 时不传该 CF 的空 arg；marker arg 始终存在，因此空表恢复也有可原子判断、可幂等重试的 durable 结果。
若 metadata 中的 RocksDB file-checksum generator 与目标一致，则按文件顺序填充数据 arg 的 `files_checksums` 和 `files_checksum_func_names`。若目标 generator 不同，恢复器仍先验证备份记录的 whole-file CRC32C 与 block checksum，但 checksum vectors 留空，让目标 DB 为复制后的文件生成自己的 MANIFEST checksum；rewrite SST 总是使用目标 generator 重新计算。

数据 CF arg 固定为：

```text
move_files                    = false
snapshot_consistency           = true
allow_global_seqno             = false
allow_blocking_flush           = false
ingest_behind                  = false
write_global_seqno             = false
verify_checksums_before_ingest = true
verify_file_checksum           = true
```

commit marker arg 与数据 arg 使用相同的 `allow_global_seqno=false`。固定长度 operation-id 使不同 operation 的 key prefix 严格不相交；同一 operation 的 commit SST 最大 key 是 `1-plan/...`，后续 ready SST 的唯一 key 是 `2-ready`，也不重叠。meta CF 禁止 compaction，避免多个 operation 被合并成跨 prefix 的大文件。这样 default、delta、meta 三个 CF 的恢复文件都保持 sequence 0，完全不引入缺失 CSNLog 的非零 sequence。

关键原因：

- 本分支的 GaussDB 可见性依赖 sequence→CSN 映射，而备份 SST 的 sequence 0 可作为 frozen/base data 使用。
- 若用户数据 ingest 分配了非零 global sequence，却没有对应 CSNLog 状态，恢复数据可能不可见或影响 compaction 判断。
- 数据 arg 的 `allow_global_seqno=false` 是 actual file bounds 上的最终 overlap 兜底；它不能替代覆盖完整声明 ranges 的 `VerifyDeclaredRangesPristineAndIngest()`。
- 保持 `snapshot_consistency=true`，使任何未被 RestoreGate 清空的旧 snapshot 都迫使 ingest 请求 global sequence，并进一步被 `allow_global_seqno=false` fail closed；不能通过关闭 snapshot consistency 掩盖 gate 漏洞。

Universal Compaction 在已有 level 带非零最大 sequence 时，即使 key range 不相交也可能要求 external file 采用非零 sequence；这种 default-only 既有库场景必须保守拒绝。全新空 DB 不受此限制。

仓库当前 `IngestExternalFiles()` 会把多个 CF 的结果标记为同一个 atomic VersionEdit group，因此 MANIFEST recovery 只能重放整组或丢弃整组，不会只恢复一个数据 CF。成功返回表示数据 CF 和 commit marker 全部安装；但一旦进入 MANIFEST append，随后发生 sync/CURRENT/I/O 错误时，调用方不应仅凭非 OK 猜测最终 replay 结果。恢复专用接口必须区分 `DefiniteNotCommitted` 与 `CommitOutcomeUnknown`：后者保持 serving blocked、禁止再次 ingest，并强制 close/reopen 后读取 sequence-0 commit marker判定整组有或无。API 注释还说明执行期间可能短暂观察到混合状态，所以 `RestoreGate` 是正确性条件，不只是性能建议。

### 11.5 生产目标态 ingest 后处理

生产目标态的 logical post-verify 是进入 ready 的强制步骤，不提供跳过开关。

1. atomic ingest 返回成功即设置 `durable_committed=true` 并调用 `RestoreGate::MarkServingBlocked(operation_id)`；callback 失败也按 post-commit recovery 处理，绝不能继续放行。随后确认 VersionEdit 已持久化所有 delta SST 的 GDCT file-ref add records，HotspotManager runtime refs 已同步更新，且所有 delta SST 都有合法 `gdct_cuids`。
2. 调用上层 `ReserveRestoredCUIDs()`，按单调 allocator 的 high-watermark 或精确保留集合持久化所有恢复 CUID，防止服务开放后复用；失败进入同 operation 的 post-commit recovery。
3. 若 delta external SST 被放入 L0，确认 ingest 路径已填充 `DeltaL0FileMeta` 和对应 partition metadata；缺失时读取仍会保守全扫，虽然不直接破坏正确性，但不能把该性能退化作为正常恢复结果。
4. 通过注入的 `BackupVisibilityProvider` 获取一个仅供恢复器使用、受 gate 保护的新 GaussDB read view，重扫目标范围并核对每个 `table × CF` 的 KV 数、字节数和 logical CRC32C；用完在 ready 前销毁。identity restore 的期望值来自 backup metadata；发生 prefix rewrite 时，在生成 staging SST 的同时计算 target-key 口径的期望值并绑定到 restore-plan/rewrite digest，不能拿源 key checksum 直接比较。
5. 上述验收全部成功、post-verify read view 已销毁后，生成单键 sequence-0 SST `restore/<operation_id>/2-ready = install_plan_sha256`，以 `allow_global_seqno=false` 单 CF ingest 并等待 MANIFEST sync。commit marker 是数据 ingest 已提交的证据，ready marker 是可以开放服务的证据；ready ingest 进入 MANIFEST write 后报错同样属于 `CommitOutcomeUnknown`，必须 reopen 后检查 ready key，不能盲目重写。
6. 调用 `RestoreGate::MarkServingReady(operation_id)`；若 callback 失败仍保持 serving blocked。成功后可写运维审计日志、删除 staging 文件，最后释放 gate。

一旦 `IngestExternalFiles()` 的 atomic MANIFEST group 已 durable，后续任何失败都不得表现成可用新 operation id 重做的普通失败。结果必须返回 `durable_committed=true, serving_blocked=true`（错误类别 `PostCommitRecoveryRequired`），启动和重试只允许对同一 operation 执行 GDCT/runtime 修复、逻辑校验和 ready-marker 写入。

## 12. 崩溃一致性与幂等

### 12.1 备份

| 崩溃点 | 恢复行为 |
| --- | --- |
| SST 写入中 | 没有根 metadata；整个目录无效，可清理 |
| 部分 SST 已完成 | 同上，不允许按局部文件恢复 |
| `BACKUP_META.tmp` 写入中 | tmp 无效 |
| `.inprogress/BACKUP_META` rename 后、目录 rename 前 | 仍未发布；恢复端拒绝。本次 v1 不自动 finalize，目标态可增加受校验的 reconciliation |
| 最终目录 rename 后、backup-root fsync 前 | 进程内已原子可见，但断电持久性不确定；API 不能返回成功。本次 v1 重启后按实际目录人工处置 |
| backup-root fsync 完成 | 备份 durable committed，可向调用方返回成功 |

不能在同一个 backup id 下用新快照“补写”部分范围。若需要续传，checkpoint 必须同时绑定 backup id、snapshot token 和 catalog epoch；本次 v1 不提供续传或自动 reconciliation，只能把残留目录作为未提交产物处置后整任务重启。

### 12.2 本次 v1 恢复

本次 v1 依赖 RocksDB 一次 multi-CF `IngestExternalFiles()` 调用完成安装，并依赖调用方离线避免执行期间被业务观察；它没有持久化恢复状态机。成功返回时可认定本次调用完成，明确发生在 ingest 前的校验失败不会安装文件；MANIFEST I/O 结果不确定时实现会保留 DB 私有 SST 和 pending-output guard 到 close/reopen，防止可能已持久化的引用失去数据文件，但仍没有 marker 消歧、幂等 retry 或启动自动修复。此类故障后必须保持离线并由集成方 reopen/核验，不能仅依据 Status 文本重复 ingest。

因此，本次 v1 不能单独给出“任意故障点跨重启自动恢复为可服务的双 CF all-or-nothing”产品承诺。下面的 commit/ready 协议是补齐该承诺的生产目标态设计。

### 12.3 生产目标态恢复状态机

`__table_restore_meta` 中的 commit marker 与 default/delta 文件处于同一个 atomic MANIFEST group；ready marker 在 post-verify 后单独 sync。因此状态机为：

| commit | ready | 解释与动作 |
| --- | --- | --- |
| 不存在 | 不存在 | 未提交；pristine preflight 通过后可以 staging/ingest |
| 不存在 | 存在 | 内部状态损坏，禁止服务 |
| 存在且 plan digest 相同 | 不存在 | 初始 atomic ingest 已提交但未验收；保持/恢复维护模式，只做同 operation reconciliation |
| 存在且 plan digest 相同 | 存在且 digest 相同 | 已完成；重试返回 `AlreadyApplied`，不要求原 SST file id 或当前业务数据仍与备份相同 |
| 任一 marker digest 冲突 | 任意 | corruption/operation collision，禁止自动继续 |

在 atomic group 的 MANIFEST 恢复边界上，commit marker 与本次安装文件不可能只提交一边；原始文件后来可能被 compaction 替换，用户数据也可能在 ready 后继续变化，所以已完成重试不能要求原 file id 或逻辑 checksum 永久不变。SST 自定义 properties 只用于 ingest 前验证和紧邻提交的诊断，不承担状态机职责。

若 commit 或 ready ingest 返回 `CommitOutcomeUnknown`，必须在同一个 operation 下重开 DB 后再落入上表某一行；重开前不得依据当前 SuperVersion、文件是否已复制或 Status 文本自行判断，也不得释放 gate。

应用在 DB open 后、开放业务流量前必须扫描内部 meta CF：发现任一 commit-without-ready 就进入维护模式并触发 reconciliation。这样即使进程在 MANIFEST commit 与 post-verify 之间崩溃，也不会把未验收数据直接对外服务。

## 13. API：本次 v1 与目标态草案

### 13.1 本轮实际公开 API

下面仅摘录决定能力边界的字段；完整定义以 [`include/rocksdb/utilities/table_backup.h`](../include/rocksdb/utilities/table_backup.h) 为准：

```cpp
struct ResolvedTableBackupTarget {
  TableBackupColumnFamily column_family;
  TableBackupTableIdentity table;
  std::string key_codec_id;
  std::string schema_fingerprint;
  std::vector<TableBackupKeyRange> ranges;
};

struct DeltaKeyLayoutTableBackupTarget {
  TableBackupColumnFamily column_family;
  TableBackupTableIdentity table;
  std::string schema_fingerprint;
};

enum class TableBackupSelectionMode { kExplicit, kAll };

struct DeltaKeyLayoutTableBackupScope {
  TableBackupColumnFamily column_family;
  TableBackupSelectionMode mode;
  std::vector<TableBackupTableIdentity> tables;
};

class TableBackupReadView {
 public:
  virtual SequenceNumber snapshot_sequence() const = 0;
  virtual CommitSequenceNumber snapshot_csn() const = 0;
  virtual Xid xmin() const = 0;
  virtual Status NewIterator(ColumnFamilyHandle*, const ReadOptions&,
                             std::unique_ptr<Iterator>*) = 0;
  virtual Status GetPlainValue(const Iterator&, Slice*) const = 0;
  virtual Status Revalidate() const = 0;
};

struct TableBackupOptions {
  std::string backup_root;
  std::string backup_id;
  uint64_t target_sst_size = 128ULL << 20;
  size_t readahead_size = 2ULL << 20;
  bool all_tables = false;  // audit flag only; does not enumerate a catalog
  std::function<Status(const TableBackupTableIdentity&,
                       TableBackupColumnFamily, const Slice&)> validate_key;
};

struct DeltaKeyLayoutTableBackupRuntimeRequest {
  TableBackupOptions options;
  std::vector<DeltaKeyLayoutTableBackupScope> scopes;  // v2
  std::vector<TableBackupTableIdentity> tables;        // v1 compatibility
};

class TableBackupRuntimeContext : public TableBackupReadView {
 public:
  virtual const std::vector<DeltaKeyLayoutTableBackupTarget>&
  resolved_targets() const;
  // v1 provider compatibility hook; empty resolved_targets 时才使用。
  virtual const std::vector<DeltaKeyLayoutTableBackupSpec>&
  resolved_tables() const;
};

class TableBackupContextProvider {
 public:
  virtual Status Acquire(
      const DeltaKeyLayoutTableBackupRuntimeRequest&,
      std::unique_ptr<TableBackupRuntimeContext>*) = 0;
};

struct TableRestoreOptions {
  std::string backup_dir;
  std::vector<TableBackupTableIdentity> tables;  // empty = all recorded
  bool require_pristine_column_families = true;
};

class TableBackupEngine {
 public:
  static Status CreateForDeltaKeyLayoutTablesAtRuntime(
      DB*, ColumnFamilyHandle* default_cf,
      ColumnFamilyHandle* delta_cf, TableBackupContextProvider*,
      const DeltaKeyLayoutTableBackupRuntimeRequest&, TableBackupResult*);
  static Status CreateForDeltaKeyLayoutTargets(
      DB*, ColumnFamilyHandle* default_cf,
      ColumnFamilyHandle* delta_cf, TableBackupReadView*,
      const std::vector<DeltaKeyLayoutTableBackupTarget>&,
      const TableBackupOptions&, TableBackupResult*);
  static Status CreateTargets(
      DB*, ColumnFamilyHandle* default_cf,
      ColumnFamilyHandle* delta_cf, TableBackupReadView*,
      const std::vector<ResolvedTableBackupTarget>&,
      const TableBackupOptions&, TableBackupResult*);

  // 以下两个创建入口是 v1 双 CF 兼容层。
  static Status CreateForDeltaKeyLayoutTables(
      DB*, ColumnFamilyHandle* default_cf,
      ColumnFamilyHandle* delta_cf, TableBackupReadView*,
      const std::vector<DeltaKeyLayoutTableBackupSpec>&,
      const TableBackupOptions&, TableBackupResult*);
  static Status Create(DB*, ColumnFamilyHandle* default_cf,
                       ColumnFamilyHandle* delta_cf,
                       TableBackupReadView*,
                       const std::vector<ResolvedTableBackupSpec>&,
                       const TableBackupOptions&, TableBackupResult*);
  static Status Restore(DB*, ColumnFamilyHandle* default_cf,
                        ColumnFamilyHandle* delta_cf,
                        const TableRestoreOptions&, TableRestoreResult*);
};
```

`CreateForDeltaKeyLayoutTargets` 是新的固定前缀入口：调用方逐项指定 CF；default 使用严格 16B CUDesc 校验，delta 使用严格 28B Delta 校验，两者的范围都由公共 8B 前缀生成。只有 target 实际涉及的 CF handle 才必须非 null。`CreateTargets` 是新的低层 resolved-range 入口。

`CreateForDeltaKeyLayoutTablesAtRuntime` 保持一个入口，但请求主语义改为 `scopes`。静态校验通过后，它只调用一次 provider 的 `Acquire()`；provider 可以是常驻服务对象，但每次必须返回新建且不跨请求复用的 context。显式 scope 核对 `resolved_targets()` 中该 CF 的 identity 集合与请求完全相等；`kAll` scope 由 provider 在 guard 下按 CF 枚举。context 继承 `TableBackupReadView`，所以其动态 `Revalidate()` 可以统一检查 snapshot、catalog epoch/guard、publication token 和 GC pin；生命周期覆盖扫描、metadata、最终 rename 和 backup-root fsync。

为已有调用方保留两条兼容路径：`CreateForDeltaKeyLayoutTables/Create` 继续接收一张表内含两个 CF 的旧结构；runtime request 在 `scopes.empty()` 时继续解释旧 `tables + options.all_tables`，并自动展开为双 CF。新代码不得使用兼容路径表达列族选择。

另提供普通 RocksDB snapshot 和 GaussDB transaction 两种 read-view factory，以及 delta range/归属 helper。`GetPlainValue()` 是 fail-closed 契约：本次 writer 只生成普通 value，遇到含命名列的 wide-column entity 必须返回 `NotSupported`，不能只取匿名列而静默丢数据。Gauss 工厂通过 `Transaction` 的虚 capability 校验动态实现、所属 DB、物理 snapshot 和 transaction validation CSN，不对公共基类指针做 unchecked downcast。

该 API 有运行期 provider SPI，但仓库尚无真实的 `TableCatalog`、publication fence、GC/xmin pin 或逻辑 DDL guard 实现；也没有表名 `TableSelector`、逻辑表到 CUDesc/Delta target 的自动映射、rewrite mapping、`RestoreGate`、restore-meta CF、operation/commit state 或 CUID reservation 回调。显式数值 targets 不依赖这些映射，按 CF 的 `ALL` 和名称选择则仍需上层接入。

### 13.2 生产目标态 API 草案（未交付）

以下接口仅保留为后续设计方向，不能作为本次 v1 的可编译 API 或调用契约：

```cpp
struct TableBackupOptions {
  std::string backup_root;
  std::string backup_id;
  uint64_t target_sst_size = 128ULL << 20;
  size_t readahead_size = 2ULL << 20;
};

struct TableBackupRequest {
  TableBackupOptions options;
  std::vector<TableTargetSelector> targets;
  // 每项包含 CF + explicit ids/names 或该 CF 的 ALL。
};

struct TableRestoreRequest {
  std::string backup_dir;
  std::vector<TableTargetSelector> targets;
  std::vector<TableRewrite> rewrites;  // empty = identity
  std::string request_id;  // optional, audit only; not an idempotency key
};

struct TableRestoreResult {
  std::string operation_id;  // target DB identity + immutable logical intent
  enum class CommitState {
    kDefiniteNotCommitted,
    kCommitOutcomeUnknown,
    kCommittedNeedsRecovery,
    kCommittedReady,
  } commit_state = CommitState::kDefiniteNotCommitted;
  bool durable_committed = false;
  bool serving_blocked = false;
  bool already_applied = false;
};

struct CuidReservation {
  enum class Mode { kHighWatermark, kExactSet } mode;
  uint64_t high_watermark = 0;
  std::vector<uint64_t> sorted_unique_cuids;  // only for kExactSet
  uint64_t distinct_count = 0;
  std::string set_digest;
};

class BackupReadView {
 public:
  virtual ~BackupReadView() = default;
  virtual SequenceNumber snapshot_lsn() const = 0;
  virtual CommitSequenceNumber snapshot_csn() const = 0;
  virtual Xid xmin() const = 0;
  virtual Status NewRangeIterator(ColumnFamilyHandle* cf,
                                  const KeyRange& range,
                                  std::unique_ptr<Iterator>* out) = 0;
  virtual Status Revalidate() const = 0;
};

class BackupVisibilityProvider {
 public:
  virtual ~BackupVisibilityProvider() = default;
  virtual Status Acquire(std::unique_ptr<BackupReadView>* view) = 0;
};

class RestoreGate {
 public:
  virtual ~RestoreGate() = default;
  virtual Status TargetDbIdentity(std::string* id) const = 0;
  virtual Status CheckDeltaCuidNamespacePristine() const = 0;
  virtual Status ReserveRestoredCUIDs(
      const std::string& operation_id,
      const CuidReservation& reservation) = 0;
  virtual Status MarkServingBlocked(const std::string& operation_id) = 0;
  virtual Status MarkServingReady(const std::string& operation_id) = 0;
};

class TableBackupEngine {
 public:
  static Status Create(
      TransactionDB* db,
      ColumnFamilyHandle* default_cf,
      ColumnFamilyHandle* delta_cf,
      TableCatalog* catalog,
      BackupVisibilityProvider* visibility,
      const TableBackupRequest& request,
      TableBackupResult* result);

  // Future catalog-independent entry point with caller-owned schema guard.
  static Status CreateResolved(
      TransactionDB* db,
      ColumnFamilyHandle* default_cf,
      ColumnFamilyHandle* delta_cf,
      BackupVisibilityProvider* visibility,
      const std::vector<ResolvedTableBackupTarget>& targets,
      const TableBackupOptions& options,
      TableBackupResult* result);
};

class TableRestoreEngine {
 public:
  static Status Restore(
      TransactionDB* db,
      ColumnFamilyHandle* default_cf,
      ColumnFamilyHandle* delta_cf,
      ColumnFamilyHandle* restore_meta_cf,
      TableCatalog* catalog,
      BackupVisibilityProvider* post_restore_visibility,
      RestoreGate* gate,
      const TableRestoreRequest& request,
      TableRestoreResult* result);


  static Status RestoreResolved(
      TransactionDB* db,
      ColumnFamilyHandle* default_cf,
      ColumnFamilyHandle* delta_cf,
      ColumnFamilyHandle* restore_meta_cf,
      BackupVisibilityProvider* post_restore_visibility,
      RestoreGate* gate,
      const std::vector<ResolvedRestoreSpec>& specs,
      const TableRestoreRequest& request,
      TableRestoreResult* result);
};
```

目标态的 `BackupReadView::NewRangeIterator()` 必须落到 GaussDB 的只读备份路径，不能退化为通用 root iterator。`BackupVisibilityProvider` 同时用于备份和恢复后逻辑校验；`RestoreGate` 还承接部署层的 DB identity、CUID allocator 与 serving 状态，因为 RocksDB utility 无法自行获得这些信息。目标态 `operation_id` 由引擎确定性生成并返回，不能靠调用方临时生成 UUID。

即使未来增加 `CreateResolved/RestoreResolved`，它们也不能替代 catalog 锁：调用方必须保证传入 target 在整个操作期间受同一个 DDL/schema guard 保护，并把稳定 epoch/fingerprint 放入结果元数据。本轮没有承载 epoch/guard 的接口，仅把这项责任作为外部前置条件。

## 14. 错误处理与可观测性

### 14.1 当前最小版错误边界

- `InvalidArgument/NotFound`：参数、range/overlap、路径、表选择、目标非 pristine 或 CF 配置不匹配。
- `NotSupported`：timestamp-aware comparator、不能证明目标 pristine，或关闭 `require_pristine_column_families`。
- `Corruption`：metadata/SST CRC32C、properties、sequence/range deletion、bounds 或逻辑统计不符。
- read view 的 `Revalidate()` 或 iterator status 原样传播；备份失败后不能把 `.inprogress` 当作有效备份。
- `IngestExternalFiles()` 的 Status 原样传播。本次结果类型没有 `durable_committed`、`serving_blocked` 或 `commit_state`，因此提交阶段的模糊错误必须由调用方保持离线并人工消歧。

### 14.2 生产目标态新增错误语义

目标态需要增加 `Busy`（gate/drain 失败）、`PostCommitRecoveryRequired` 和 `CommitOutcomeUnknown`，并在结果中明确 durable/serving 状态。只有该状态机、marker 和 reopen reconciliation 一起交付后，才能把非 OK 的 ingest 结果安全映射为可自动重试的操作状态。

### 14.3 目标态指标

- 任务状态与耗时：resolve、scan、write、checksum、rewrite、ingest、verify；其中 resolve/rewrite/post-verify 指标属于目标态。
- 按 CF/table 的 scanned KVs、logical bytes、SST count/bytes。
- snapshot sequence/CSN、最老 snapshot 持有时间。
- block-cache bypass bytes、readahead bytes、限速等待。
- checksum failures、range ownership failures、ingest conflict、GDCT refresh completeness。

日志不得直接输出完整二进制 key/value；输出表身份、范围 hash、文件 id 和必要的十六进制短前缀。

## 15. 性能与资源控制

- 大范围顺序读设置 `fill_cache=false`，避免污染业务 block cache。
- 默认 2 MiB readahead、128 MiB 目标 SST，可通过基准测试调整。
- 通过现有 Env/IO priority 与 rate limiter 限制备份 I/O。
- value 直接从 iterator 流入 writer，不累计整表内容；内存规模约为 iterator、writer block buffer 和校验 buffer。
- 长快照会延迟旧版本清理并增加 compaction 空间放大，应暴露 snapshot age 和磁盘余量告警。
- 本次 v1 单线程；后续并行度按范围而不是按源 SST 划分，并受统一 read view 约束。
- 一次原子 ingest 的文件数可能很大；实现需设置显式上限并通过 SST size 控制文件数。若未来改为分批 ingest，就必须同时引入影子 DB/CF 或更高层原子发布，不能牺牲双 CF 原子性。
- 生产目标态的 restore-meta CF 为保持 sequence-0 非重叠 invariant 而禁用 compaction，每个 operation 产生一个 commit-plan SST 和一个 ready SST；必须限制 marker 数量并告警。该 CF 本次 v1 尚不存在。后续若要归档/合并，需设计新的 meta-CF generation 原子切换，不能直接运行普通 compaction。

## 16. 安全与兼容性

- metadata 中只接受规范化相对路径，拒绝 `..`、绝对路径、NUL 和目录逃逸。
- 打开文件后核验实际大小与 checksum，限制 metadata 声明的计数/长度，防止恶意分配。
- 备份目录在恢复期间只读；`move_files=false`，确保一次恢复不会消费备份；导入前对 DB 私有副本复验 size/CRC32C 和结构，关闭预检到复制之间的路径替换窗口。
- 本轮对实际选中 CF 校验 name、comparator name、timestamp size、merge operator 与 table factory，并拒绝 timestamp-aware comparator。固定 codec 会触发 canonical prefix range 和 Bytewise comparator 校验；delta 做 28B 完整布局校验，default/CUDesc 做 16B 完整布局校验，两者都复核公共 8B 表前缀。`schema_fingerprint` 仍只记录、不与目标 catalog 独立比对。
- CF id 不要求相同；按稳定 CF name 映射。
- major format version 不兼容时拒绝；minor/tag 采用可跳过扩展。
- 备份产物写入当前版本号，跨版本恢复必须进入显式兼容矩阵测试，不能默认兼容。
- 本次只有 CRC32C，适用于可信本地介质上的偶发损坏检测，不提供密码学完整性；也没有基于目录句柄的 no-follow 打开与 symlink race 防护。不可信介质/跨机器场景必须先补充 SHA-256 或等价摘要、路径 containment 以及安全打开原语。

## 17. 备选方案比较

| 方案 | 优点 | 问题 | 结论 |
| --- | --- | --- | --- |
| `BackupEngine` 整库复制 | 成熟、源端 CPU 低 | 标准 API 以整个 DB 为单位，不原生支持表/range 恢复 | 保留给整库物理备份，不用于本功能 |
| 复制所有相交 live SST | 备份写放大低 | 夹带其他表；恢复需 merge/filter；源物理布局不稳定 | 不作为 v1 |
| 逐 KV 写普通 WriteBatch | 实现直观 | 恢复慢、WAL/compaction 压力大、难做大规模原子恢复 | 不采用 |
| 可见 range scan → 新 SST → ingest | 范围精确、恢复快、可按表索引 | 备份端扫描与重写成本较高 | **采用** |

## 18. 代码改动边界

### 18.1 当前实际改动

- [`include/rocksdb/utilities/table_backup.h`](../include/rocksdb/utilities/table_backup.h)：增加 flat `ResolvedTableBackupTarget`、固定前缀 target、per-CF scopes、`resolved_targets()`、`CreateTargets/CreateForDeltaKeyLayoutTargets` 和公共表前缀 helper；旧双 CF API 保留兼容。
- `utilities/table_backup/table_backup.cc`：每请求一次 Acquire 的运行期入口、按 `(CF, table)` 核对请求/解析结果、只扫描选中 CF、CUDesc 前缀与 Delta 完整键分别校验、flat-target v2 metadata（兼容读 v1）、CRC32C、最终 rename 前复验、目录发布、文件验证、whole-selected-CF pristine 检查和 identity ingest。
- `utilities/table_backup/table_backup_test.cc`：首版数据路径、失败前置检查，以及请求时新建 snapshot、两次请求不复用 snapshot、全表/显式选择约束、context 生命周期和最终发布前失效测试。
- `CMakeLists.txt`、`Makefile`、`TARGETS`、`src.mk`：加入 library/test 源文件。
- `include/rocksdb/utilities/transaction.h`、`utilities/transactions/gaussdb/gaussdb_txn.{h,cc}`、`gaussdb_txn_db.{h,cc}`：以 fail-closed 虚 capability 接入 GaussDB 专用 read view/iterator，核对 transaction owner、validation CSN，并使两个 CF 复用同一 snapshot sequence/CSN/xmin；公共 factory 不执行 unchecked downcast。
- `delta/delta_cuid_collector.{h,cc}`、`db/external_sst_file_ingestion_job.{h,cc}`、`db/db_impl/db_impl.cc`、`include/rocksdb/{db.h,options.h}`：严格解析并逐 key 核对 delta SST 的 `gdct_cuids`，把 file refs 纳入 external ingest，支持对 DB 私有副本校验调用方给定的 size/CRC32C，并在 MANIFEST I/O 结果不确定时保留私有 SST/pending-output guard 到 reopen。
- `delta/hotspot_manager.cc`：sequence-0 restored baseline 的可见性兼容处理。
- `db/compaction/compaction_job.cc`：GDCT delta 禁用 bottommost seq-zero 优化，避免普通新版本与恢复基线混淆。
- `db/compaction/compaction_iterator.h`、`db/snapshot_checker.h`：保留普通 RocksDB 在没有事务 `SnapshotChecker` 时“已发布 key 即 committed”的语义；仅实现传统 `CheckInSnapshot()` 的 checker 也会映射为 job-snapshot 状态，而 GaussDB 的强 `KeyState` override 保持不变，保证恢复后的 SST 可以正常参与 compaction。
- `delta/gdct_txn_test.cc`：严格 sequence-0 ingest、MANIFEST/runtime file refs、后续 barrier/reopen 可见性，以及跨 CF 固定备份读视图测试。

本次没有拆出 `table_restore_engine`、`table_key_codec` 或 restore-meta 模块，也没有针对 restore operation/marker 的 DB-open reconciliation；现有 GDCT live-SST property sweep 仍会在重开时重建派生的 runtime file refs。

本次还在公开的 `IngestExternalFileArg` 和 `IngestExternalFileOptions` 尾部增加了字段，改变了 C++ 对象尺寸；同时在公开 `Transaction` 基类新增虚 capability，改变了 vtable。交付时必须让 RocksDB、测试程序和所有调用方使用同一组头文件全量重新编译、重新链接；不能把本版共享库直接替换给按旧头文件编译的进程。若后续需要承诺跨版本二进制兼容，应改为私有 ingest/transaction adapter 或按项目发布规则升级 ABI/SOVERSION。

### 18.2 生产目标态后续改动

- 接入 `TableCatalog` 与 `DefaultTableKeyCodec`，实现名称/filter/ALL_TABLES 解析、catalog epoch guard 及目标 schema 校验。
- 增加 source→target ID/prefix rewrite writer 与 target-key 摘要。
- 增加 `RestoreGate`，在应用层完成读写/DDL/snapshot/CUID/compaction drain 和跨重启 serving block。
- 增加固定配置的 `__table_restore_meta` CF、确定性 operation/install plan、commit/ready marker、DB-open reconciliation 和明确的 commit outcome 状态。
- 增加与 ingest 同一临界区的 declared-range pristine checker、恢复后逻辑重扫及故障注入闭环。
- 增加 SHA-256 和不可信存储边界；增加 CUID allocator high-watermark/exact-set reservation。
- 产品化后再增加 CLI、对象存储、进度、限速和取消。

## 19. 测试计划

### 19.1 当前覆盖

`utilities/table_backup/table_backup_test.cc` 当前共 30 项，直接覆盖：

- delta `(db_id, table_id)` range/归属 helper，包括精确大端 golden bytes、`table_id=0xffffffff` 向 db 前缀进位、全 `0xff` 无穷上界以及 27/29B malformed key 拒绝。
- 旧双 CF wrapper 从乱序表身份自动生成两个 CF 的 ranges，按 default/CUDesc 16B 与 delta 28B 分别校验，备份并恢复两个非空表，同时把无现存 key 的空表保留在 metadata 中；用户 ownership callback 仍会执行。
- 显式表选择不会夹带相邻 table id 在任一 CF 中的 key；固定 codec 的 comparator 限制也不会扩散到低层自定义 codec 路径。
- 固定 codec 遇到 default 范围内非 16B CUDesc key 时 fail closed，default 非 Bytewise comparator 时在创建 staging 前返回 `NotSupported`。
- 运行期 provider 可以先于业务请求存在，但直到调用运行期入口才 Acquire snapshot；snapshot 建立后的 default/delta 写入继续成功且不进入备份。
- 同一个 provider 收到两次请求会 Acquire 两个请求期 snapshot；显式表集合必须与解析结果完全一致，全表请求必须留空显式 identity 并由 provider 返回 descriptor，重复表和空 context 均 fail closed。
- context 在最终目录 rename 与 backup-root fsync 完成后才析构；开始、扫描后、最终 rename 前共三次动态 `Revalidate()`，第三次注入失败只留下 `.inprogress`，不会发布最终目录。
- 两张表、两个 CF 的备份，并从备份中只恢复一个表；同时验证统一 snapshot 之后的写入不会混入。
- 空 selector 恢复 metadata 中全部表，并核对两个 CF 的结果计数和快照后写入仍不存在。
- source/target CF 数值 ID 不同仍按 CF name/options 恢复。
- 任一目标 CF 非 pristine 时，在两个 CF ingest 前拒绝。
- 跨表 range overlap 和非完整 delta range 被拒绝。
- metadata 或任一数据 SST 损坏在 restore ingest 前被发现，两个 CF 均不发生部分安装；另用 SyncPoint 覆盖“预检后、CopyFile 前替换 SST”，由私有副本完整性绑定拒绝。
- 超过表数/字符串/key 上限时 fail closed，不生成可发布但自身无法解码的备份。
- 含命名列的 wide-column entity 在扫描阶段被明确拒绝；普通 TransactionDB 不能冒充 GaussDB read view。

此外，`delta/delta_cuid_collector_test.cc` 覆盖严格 property 解码；`delta/gdct_txn_test.cc` 覆盖 property/实际 key CUID 集合不一致时拒绝、sequence-0 strict ingest 不推进 latest sequence、导入时 MANIFEST/runtime file refs 同步、重开后由 live SST property 重建 runtime refs、后续 GDCT barrier 在 reopen 前后隐藏对应 CUID，以及 GaussDB 备份 read view 对两个 CF 固定同一 snapshot，并在 transaction validation CSN 改变后使既有 view 的 `Revalidate()` 失败。

`db/external_sst_file_test.cc` 还覆盖严格模式逐条拒绝非零 sequence/非 value 记录、保留属性长度畸形时 fail closed，以及 external ingest 的部分准备与 MANIFEST 故障注入路径。

现有两项 post-barrier compaction 回归也用于确认：普通 delta 版本不会再被清零后误当 frozen baseline，旧版本可删除而新版本仍保持可见。

这些测试证明首版数据路径和运行期协调 SPI，不覆盖真实名称/ALL_TABLES catalog、生产 publication fence/GC/DDL provider、rewrite、在线 gate、marker/reconciliation、SHA-256 或 CUID reservation，因为相应功能尚未交付。

本轮新增且已经通过：

- default-only、delta-only 和两个 CF 选择不同 table ID 的 create；未选 CF handle 为 null。
- CUDesc 16B key 成功备份，default 不再要求 28B；长度错误或公共前缀不符仍 fail closed；Delta malformed 28B 规则保持不变。
- runtime `kExplicit` scope 原样传给 provider、精确核对 `(CF, table)`，并证明每个请求只 Acquire 一次请求时快照。
- flat-target metadata v2 通过实际 create/restore round-trip；同一数值 table ID 可在两个 CF 记录独立 codec/schema/ranges/stats。
- default-only 恢复不要求 delta handle/pristine，delta-only 恢复不要求 default handle/pristine；选中多个 CF 时任一失败仍不得单边安装。
- 相同数值 table ID 在不同 CF 使用独立 codec/schema/ranges/stats，两个 CF 选择不同 IDs 时不会发生错误配对。

仍需补充一份长期兼容 fixture：由旧二进制生成真实 v1 `BACKUP_META` 与 SST，持续验证“v1 双 CF table record 解码为两个 flat targets”。当前兼容解码路径已实现并经过代码审查，但本轮 30 项测试没有伪造旧产物来替代真实 fixture。scoped `kAll` 的零表/空表目录边界也应与生产 catalog provider 一起补齐。

### 19.2 生产目标态单元测试清单

- delta `(dbid, relid)` 编码、prefix successor、全 `0xff` 无穷上界。
- range normalize、相邻合并、跨表 overlap 拒绝。
- metadata round-trip、未知 tag、截断、CRC 错误、超大长度、路径逃逸。
- file splitting、空 range、严格递增检查。
- identity rewrite 与 default/delta prefix rewrite 的顺序保持和冲突拒绝。
- delta writer 确实生成可解析的 `gdct_cuids`。
- 固定长度 operation-id 下 commit-plan/ready 及不同 operation 的 marker SST ranges 严格不重叠；meta CF options 不符或尝试普通写/compaction时拒绝。

### 19.3 生产目标态集成测试清单

1. 单表、多表、全部表；每种都覆盖 default-only 数据、delta-only 数据和两个 CF 都有数据。
2. 不同 dbid 下相同 relid，确认范围不串表。
3. snapshot 前/后并发提交、未提交、回滚、覆盖、point delete、range delete、MergeOperand。
4. delta GDCT 隐藏、同 CUID 多 key、flush/compaction 与备份并发。
5. 备份期间 memtable flush/compaction，结果仍与固定读视图一致。
6. 从全量备份只恢复一个子集；未选表在目标库中不存在。
7. 原 ID 恢复与 source→target ID rewrite。
8. 空表、单个超大 value、多个 SST 分片。
9. `VerifyDeclaredRangesPristineAndIngest()` 能拒绝 actual SST bounds 之外、空备份 range 中、被覆盖版本中和跨边界 range tombstone 中的残留；任一冲突下两个 CF 都未安装。
10. 目标 delta CF 只要已有其他表 key、SST、GDCT barrier/file-ref 或已使用 CUID namespace 即拒绝，而不仅检查选中表范围。
11. 文件/metadata 任一字节损坏时 ingest 前失败。
12. comparator/codec/schema/delta options 不兼容时失败。
13. `IngestExternalFiles` 各 sync point 注入崩溃，重开后验证双 CF 全有或全无；特别覆盖 MANIFEST append 已成功但 sync/CURRENT 返回错误，确认 commit/ready 都报告 `CommitOutcomeUnknown` 并以 marker 消歧。
14. MANIFEST 已提交、ready marker 前崩溃，重开后识别 commit-without-ready、保持 serving blocked，并以同 operation 完成 reconciliation；SST properties 只用于交叉诊断。
15. 恢复后关闭重开，GDCT live-file refs 完整，后续 delta delete/compaction 正常。
16. default/delta/restore-meta 三个 CF 的导入 key 都保持 sequence 0/frozen；多次 operation 及 ready marker 不要求 global seq，也不依赖缺失 CSNLog 条目。
17. ready marker 前任一 post-commit 故障均返回 `durable_committed/serving_blocked`，换 request id 也不会重复 ingest；ready 后重试返回 `AlreadyApplied`。
18. 延迟 data publication、CSNLog 或 `OnCUCommit`/GDCT barrier，使其 CSN 小于候选 snapshot CSN；publication fence 未完成时不能开始备份，完成后早扫/晚扫结果一致。
19. 恢复 preflight 自身的 iterator/snapshot 在 ingest 前已销毁；残留 snapshot、pending write/GDCT 或 compaction 时原子检查失败。另覆盖 Universal Compaction 对非零 sequence 的保守拒绝。
20. source/target CF id 不同仍可 ingest；table factory/on-disk format 不兼容则失败；file-checksum factory 不同走“源端独立验证、目标端重新生成”路径。
21. 对嵌套 data 目录、metadata rename、最终目录 rename 的各 fsync 窗口做 subprocess kill-and-reopen 测试；仅用 SyncPoint 返回错误不能替代真实崩溃恢复。
22. 恢复后 CUID allocator high-watermark/保留集合已持久推进，新分配不复用任何恢复 CUID；该步骤故障进入 commit-without-ready recovery。

### 19.4 生产目标态验收标准

- 对选中表，恢复库在同一逻辑读视图下的 `key/value/count/checksum` 与不可变 InstallPlan 完全一致；identity restore 的 plan 摘要来自 backup metadata，rewrite restore 使用 target-key 口径摘要。
- 未选表没有任何 KV 泄漏到备份 SST 或恢复库。
- snapshot boundary 之后提交的数据不会只混入某个表或某个 CF。
- 任意注入失败不会产生一个可被当成成功备份的半成品。
- 任意 ingest 失败/崩溃后，重开 DB 时 default 与 delta 不出现单边恢复。
- 恢复过程不在 default/delta 产生没有 CSNLog 映射的非零 sequence 数据。
- 恢复后的 delta SST 均有有效 CUID properties，HotspotManager 报告 live-file ref recovery complete。

## 20. 分阶段实施

### Phase 0：接入契约确认

当前契约状态如下：

1. **已确认**：`default`/CUDesc key 是 `BE32(dbid)|BE32(tableid)|u64(cuid)`；`delta` 是 28B key；两者的表范围都由相同前 8B 计算，default 不再套用 28B 校验。
2. **不阻塞显式模式、仍阻塞目录模式**：尚未在当前代码中找到 catalog 内“上层逻辑表、CUDesc 表、Delta 表”的权威 ID 映射。因此显式 `(CF, db_id, table_id)` 先直接工作；名称选择、逻辑表自动展开和 per-CF `ALL` 仍需上层补充。
3. **生产备份仍待确认**：如何从应用事务管理器原子获取并 pin `{snapshot_csn, xmin}`，以及如何取得 publication fence 与 DDL/catalog read guard。
4. **生产恢复仍待确认**：目标 DB identity 与 CUID namespace 生命周期；当前恢复由部署层保证目标是尚未承载业务的全新实例，并另行保证恢复 CUID 不被复用。

后两项不能由 RocksDB 代码安全猜测；第 2 项不能通过扫描 key 取代，因为那会漏掉空表。

### Phase 1A：已交付——双 CF 运行期数据面 + 离线恢复最小闭环

- 本地存储。
- 显式 `ResolvedTableBackupSpec`，由调用方给出两个 CF 的完整 ranges。
- 旧 `CreateForDeltaKeyLayoutTables` wrapper：由 `(db_id, table_id)` 自动生成 default/delta canonical ranges，强制 Bytewise comparator，分别执行 16B CUDesc 与 28B Delta ownership 校验，并保留空表 descriptor。
- 一个调用方提供的 read view 上顺序扫描 `default/delta`，生成逻辑快照 SST。
- 运行期 request/context/provider SPI：每个请求一次 Acquire，严格核对表选择，context 覆盖最终发布和 root fsync，最终 rename 前第三次复验。
- versioned metadata、metadata/logical/file CRC32C 和原子目录发布。
- 按 metadata 中数值表身份选择子集；原 ID、全新且两个 CF/GDCT 当前为空的离线目标，一次 multi-CF ingest。
- delta CUID collector、严格 property 校验、ingest file-ref 和 sequence-0 基线语义。
- 当前 19.1 节所列最小数据路径测试。

Phase 1A **不含** 真实 GaussDB publication fence/GC/DDL provider、catalog/通用 default codec/name filter、SHA-256、rewrite、在线 RestoreGate、marker/reconciliation、declared-range 原子检查、post-verify 或 CUID reservation，因此不是生产完整闭环。

### Phase 1A.1：已交付——列族与表独立选择

- 增加 `ResolvedTableBackupTarget` 和 `DeltaKeyLayoutTableBackupTarget`，最小物理单位为 `(CF, db_id, table_id)`。
- 增加 `TableBackupSelectionMode` 与 per-CF scopes，支持 default-only、delta-only、混合不同表和每 CF 的 `ALL`。
- 修正 CUDesc ownership：使用公共前 8B 表前缀划分范围，并对 default 执行完整 16B CUDesc 校验；Delta 仍执行完整 28B 校验。
- 新增 `CreateTargets/CreateForDeltaKeyLayoutTargets`；未选 CF 的 handle 可以为 null。
- metadata 升级为 flat-target v2，并兼容读取 v1 双 CF metadata。
- create/restore 只校验实际选中 CF；多个被选 CF 仍共享一次请求快照并在恢复时一次 multi-CF ingest。
- 旧 tables/spec API 作为兼容层保留，但不再作为新业务请求推荐入口。

### Phase 1B-Backup：下一步——接入生产运行期上下文

- 在上层事务管理器增加“等待早 CSN 完整发布”的 publication fence，并让 active-reader registry 在 context 生命周期内 pin `xmin`，保护 CSNLog/GDCT 历史。
- 在表目录增加 read guard/epoch；显式数值 target 可直接核对 schema fingerprint，名称模式负责解析映射，全表模式在同一 guard 下按 CF 枚举包含空表在内的 target descriptor。
- 实现真实 `GaussdbTableBackupContextProvider`：只在请求的 `Acquire()` 中新建无写 transaction 和 snapshot，不在 DB open 时预建，不跨请求复用。
- 增加 data/CSNLog/`OnCUCommit` 延迟发布、DDL 并发、GC 推进和长时间扫描测试；全部通过后才能把运行期备份标为生产完成。

### Phase 1B-Restore：后续——生产恢复正确性闭环

- 接入可跨重启的 RestoreGate drain。
- 加入 whole-declared-range pristine checker，并与 multi-CF ingest 放在同一 write-thread/DB-mutex 临界区。
- 加入 SHA-256 logical intent/install plan、确定性 operation id、commit/ready marker CF、明确的 `CommitOutcomeUnknown` 与启动 reconciliation。
- 持久化 CUID allocator reservation，完成 GDCT/runtime recovery 和恢复后逻辑校验。
- 完成真实 kill/reopen 故障测试；通过前不开放在线恢复或自动幂等重试。

### Phase 2：产品化表选择

- 在 Phase 1B-Backup 的基础目录 guard 上接入名称/逻辑表到物理 `(CF, db_id, table_id)` 的映射，扩展 filter/分区索引选择，并产品化 per-CF `ALL_TABLES`。
- source→target ID rewrite。
- marker 历史/冲突查询、staging/in-progress 自动清理与批量运维；commit/ready 证据默认不自动删除。
- CLI、进度、限速和取消。

### Phase 3：扩展能力

- 并行 derived read views。
- 对象存储与加密。
- 在解决 GDCT 作用域后，评估恢复到已有实例。
- 单独设计增量/PITR；不修改本全量格式的快照语义。

## 21. 官方参考

- [TiDB Snapshot Backup and Restore Architecture](https://docs.pingcap.com/tidb/stable/br-snapshot-architecture/)
- [TiDB Snapshot Backup and Restore Guide](https://docs.pingcap.com/tidb/stable/br-snapshot-guide/)
- [TiDB Snapshot Backup and Restore Command Manual](https://docs.pingcap.com/tidb/stable/br-snapshot-manual/)
- [TiDB Table Filter](https://docs.pingcap.com/tidb/stable/table-filter/)
- [TiDB Computing：表数据到 KV 的映射](https://docs.pingcap.com/tidb/stable/tidb-computing/)
- [PingCAP 官方博客：TiDB's Backup and Recovery Technology](https://www.pingcap.com/blog/a-comprehensive-guide-to-tidbs-backup-and-recovery-technology/)
- [TiDB BR `BuildTableRanges`](https://github.com/pingcap/tidb/blob/master/br/pkg/backup/client.go)
- [TiKV backup endpoint](https://github.com/tikv/tikv/blob/master/components/backup/src/endpoint.rs)
- [TiKV backup writer](https://github.com/tikv/tikv/blob/master/components/backup/src/writer.rs)
- [kvproto `brpb.proto`](https://github.com/pingcap/kvproto/blob/master/proto/brpb.proto)
- [kvproto `import_sstpb.proto`](https://github.com/pingcap/kvproto/blob/master/proto/import_sstpb.proto)
- [TiKV #15001：file-copy backup](https://github.com/tikv/tikv/issues/15001)
- [TiDB #44942：file-copy backup & restore](https://github.com/pingcap/tidb/issues/44942)
- [RocksDB：Creating and Ingesting SST files](https://github.com/facebook/rocksdb/wiki/Creating-and-Ingesting-SST-files)
- [RocksDB：How to backup RocksDB](https://github.com/facebook/rocksdb/wiki/How-to-backup-RocksDB)

`stable`/`master` 链接会随上游演进；进入实现评审时应记录实际对照的 TiDB/TiKV 版本和 commit permalink，避免后续证据漂移。

# Delta 表持久化与恢复说明

本文基于 `delta` 分支最新提交
`f64e9db66114a77e977200510443ecf8767b069b` 以及其后的本地 GDCT WAL
持久化优化，说明 Delta 表相关状态如何持久化、如何恢复，以及当前为降低
MANIFEST IO/大小所做的分区和 GDCT 优化。

## 1. 目标

Delta 表在 RocksDB 中主要新增两类元数据：

1. Delta L0 partition 元数据：用于按 table id 管理 L0 文件，减少扫描和
   Get 路径需要检查的 L0 文件数量。
2. GDCT 元数据：用于把大量 merge delete 转换为 CUID 级 committed barrier，
   避免写入海量物理 tombstone。

这些元数据必须满足两个目标：

1. commit 返回后，crash recovery 不能丢失已经提交的逻辑删除语义。
2. 在对象存储环境中，不能因为 Delta/GDCT 元数据引入过多 MANIFEST 小 IO。

因此当前设计把持久化来源分成两层：

1. MANIFEST：保存 DB 版本、SST 文件元数据、分区目录快照、GDCT checkpoint
   状态。
2. WAL/XLOG：保存事务数据、commit marker、GDCT barrier 的前台 durable
   记录。

## 2. 作用范围

Delta 表相关逻辑通过 Column Family 和 `DeltaOptions` 双重限制：

1. 只有 CF 名称为 `delta` 时才认为是 Delta CF。
2. L0 partition 受 `DeltaOptions::enable_l0_partition` 控制。
3. GDCT 受 `DeltaOptions::enable_gdct` 控制。
4. GDCT barrier WAL 持久化受
   `DeltaOptions::enable_gdct_barrier_wal_persist` 控制，默认开启。

普通 CF 不会启用 Delta L0 partition，也不会应用 GDCT barrier。

## 3. Delta L0 Partition 持久化

### 3.1 内存状态

Delta L0 partition 的核心内存状态是 `DeltaL0PartitionDirectory`，它维护：

1. table id 到 partition 的映射。
2. partition id / generation。
3. split count。
4. observed table ids，用于判断后续是否需要继续 split。

flush 生成 L0 文件时，文件的 `FileMetaData` 会携带对应的 Delta L0
partition meta。读路径可以根据 key 中的 table id 过滤不相关的 L0 文件。

### 3.2 MANIFEST 状态

MANIFEST 中保存两类分区相关信息：

1. 每个 SST 文件自己的 Delta L0 file meta。
2. Delta L0 partition directory snapshot。

file meta 是文件版本元数据的一部分，随普通 VersionEdit 一起持久化。directory
snapshot 用于 DB reopen 后重建分区目录。

### 3.3 f64 中的 MANIFEST 优化

在 `f64e9db66114a77e977200510443ecf8767b069b` 之前，flush 和 L0->L0
compaction 容易重复把完整 partition directory snapshot 写入 MANIFEST。
在当前 workload 中，snapshot 本身约 1KB，但 flush/compaction 次数很多，
重复写会明显放大 MANIFEST 大小。

f64 的优化原则是：

```text
只有 partition directory 的 split_count 相比已持久化 snapshot 变化时，
普通增量 VersionEdit 才携带新的完整 snapshot。
```

相关代码位置：

1. `db/delta_l0.h`
   - `DeltaL0PartitionDirectory::TryDecodeSnapshotSplitCount()`
   - `DeltaL0PartitionDirectory::NeedsSnapshotPersist()`
2. `db/flush_job.cc`
   - flush 生成 L0 文件时，只有 `NeedsSnapshotPersist()` 为 true 才调用
     `SetDeltaL0PartitionSnapshot()`。
3. `db/compaction/compaction_job.cc`
   - L0->L0 compaction 安装结果时同样只在 split_count 变化时写 snapshot。

MANIFEST rewrite 路径仍然写完整 snapshot，因为 rewrite 需要生成完整版本描述，
不是普通增量 edit。

### 3.4 Partition 恢复

DB open/recover 时，RocksDB 读取 MANIFEST 并重建 VersionSet。Delta CF 的
VersionStorageInfo 中包含最近一次持久化的 partition snapshot。

恢复后：

1. 从 MANIFEST 中恢复 SST file meta。
2. 从 Delta L0 partition snapshot 恢复 partition directory。
3. 如果 observed table ids 相比 crash 前少一些，不破坏 correctness；最坏影响
   后续 split 触发时机。

因此 partition 优化降低了 MANIFEST 大小，但不牺牲已有 SST 文件的可读性和
正确性。

## 4. GDCT 持久化

### 4.1 GDCT fast path 的语义

GDCT 的目标是把大量 merge delete 从物理 tombstone 改为 CUID 级 barrier：

```text
原生路径：
  每行 delete -> WAL / memtable / flush / compaction 中都有物理 tombstone

GDCT fast path：
  每个 CUID/merge 记录一个 marker
  memtable apply 阶段拦截 delete，不落物理 tombstone
  commit 后发布 CUID 级 committed barrier
```

当前测试中，几十亿行 merge delete 被压缩成约 6 万条 committed barrier，
因此 flush/compaction 和 MANIFEST edit 次数都明显下降。

### 4.2 f64 中的 MANIFEST group commit

f64 已经把 GDCT barrier add 的 MANIFEST 写从单事务单写优化为 group commit。

核心路径：

1. `HotspotManager::OnCUCommit()`
2. `HotspotManager::PersistBarrierAddsGroupCommit()`
3. `HotspotManager::RunBarrierAddManifestGroupCommit()`

多个事务的 barrier add 会合并到一个 `VersionEdit` 中，再调用一次
`ApplyGDCTManifestEdit()`。事务仍然等待对应 MANIFEST 写成功后才返回。

相关配置：

1. `gdct_manifest_group_commit_records`
2. `gdct_manifest_group_commit_wait_us`

这个方案降低了 MANIFEST 写 IO，但 barrier 的前台 durable source 仍然是
MANIFEST。

### 4.3 本次 WAL 持久化优化

本次优化新增 `enable_gdct_barrier_wal_persist`，默认开启。开启后：

```text
GDCT barrier 的前台 durable source 从 MANIFEST 切换到 WAL/XLOG。
MANIFEST 只作为周期性 checkpoint。
```

具体变化：

1. commit batch 中追加 GDCT barrier `LogData`。
2. commit 返回前，commit marker 和 barrier LogData 已经在同一个 WAL/XLOG
   写入中 durable。
3. `OnCUCommit()` 不再同步写 MANIFEST barrier add，而是更新内存
   `gdct_manifest_table()` 并把记录放入 checkpoint pending 队列。
4. Checkpoint 或 DB close 时，把 pending barrier 批量写入 MANIFEST。

这会把前台 commit 路径从：

```text
事务 WAL 写 + GDCT MANIFEST 写
```

变为：

```text
事务 WAL 写，附带少量 GDCT LogData
```

在对象存储环境下，这比额外写大量 MANIFEST 小 IO 更合适。

### 4.4 WAL LogData 格式

GDCT barrier LogData 使用内部 magic：

```text
GDCTBARR1
```

当前有三类 record：

1. `RecoveryBegin`
   - xid
   - scan_min_csn
   - CUID 列表
   - 用于 WAL recovery 时打开 GDCT delete 拦截上下文。
2. `RecoveryEnd`
   - 关闭 recovery 拦截上下文。
3. `Commit`
   - xid
   - publish_csn
   - barrier record 列表：
     - cuid
     - scan_min_csn
     - publish_lsn

相关代码：

1. `HotspotManager::AppendBarrierRecoveryBeginLogData()`
2. `HotspotManager::AppendBarrierRecoveryEndLogData()`
3. `HotspotManager::AppendBarrierCommitLogData()`
4. `HotspotManager::ApplyBarrierLogData()`

### 4.5 prepared / unprepared 数据 WAL

prepared 数据 batch 中仍然包含 fast path marker delete。正常写入 memtable 时，
`MemTableInserter::DeleteCF()` 会调用 `HotspotManager::InterceptDelete()`，
拦截成功后不写物理 tombstone。

为了让 WAL recovery 也能再次拦截这些 delete，本次优化在 prepared 数据 WAL
外层包裹：

```text
GDCT RecoveryBegin LogData
原始 data batch
GDCT RecoveryEnd LogData
```

恢复时 `RecoveryBegin` 会设置 thread-local recovery context，使后续 delete
能够被 `InterceptDelete()` 识别为 GDCT fast path marker，而不是普通 tombstone。

### 4.6 commit barrier WAL

commit 阶段追加 `Commit` 类型的 GDCT LogData。该记录与 commit marker 位于同一
WriteBatch/WAL 写入中，因此 commit durable 时，GDCT barrier 也 durable。

恢复时：

1. `db/write_batch.cc` 的 `MemTableInserter::LogData()` 识别 GDCT LogData。
2. `HotspotManager::ApplyBarrierLogData()` 解码 barrier。
3. barrier 被写入 delta CF 的内存 `gdct_manifest_table()`。
4. barrier 被发布到 `delete_table_`。
5. barrier 加入 MANIFEST checkpoint pending 队列。

如果 record 中的 `publish_lsn` 是 `kDisableGlobalSequenceNumber`，恢复时会使用
当前 replay sequence 推导 fallback publish LSN。

### 4.7 MANIFEST checkpoint

开启 WAL 持久化后，MANIFEST 不再是每个 barrier 的前台 durable source，但仍然
需要定期保存 GDCT state，避免长期依赖旧 WAL。

当前 checkpoint 触发点：

1. `GaussdbTxnDB::Checkpoint()`
2. `DBImpl::CloseHelper()`

checkpoint 流程：

1. 从 `gdct_manifest_checkpoint_pending_` 复制待 checkpoint 的 barrier。
2. 构造一个包含多条 `GDCTBarrierAdd` 的 `VersionEdit`。
3. 调用 `ApplyGDCTManifestEdit()` 写入 MANIFEST。
4. 成功后从 pending 队列删除这些记录。

如果 checkpoint 前发生 crash，WAL/XLOG 中的 commit barrier LogData 会重新恢复
这些 barrier；如果 checkpoint 已经成功，MANIFEST 本身也可以恢复这些 barrier。

### 4.8 barrier erase 和 pruning

GDCT barrier 被判定可清理后，erase 仍通过 MANIFEST 持久化。erase 成功后会从
checkpoint pending 队列中移除对应 record，避免之后 checkpoint 又把已经 erase
的 barrier 写回 MANIFEST。

相关代码：

1. `HotspotManager::PersistBarrierErases()`
2. `HotspotManager::RemoveManifestCheckpointPending()`

## 5. GDCT 恢复流程

DB open/recovery 的顺序需要保证 HotspotManager 在 WAL/XLOG replay 前可用。

当前流程：

1. 读取 MANIFEST，恢复 VersionSet 和 ColumnFamilyData。
2. 如果存在启用 GDCT 的 delta CF，初始化 HotspotManager。
3. HotspotManager 从 delta CF 的 `gdct_manifest_table()` 加载 MANIFEST 中已经
   checkpoint 的 barrier。
4. replay WAL/XLOG。
5. replay 过程中：
   - `RecoveryBegin` 设置 recovery intercept context。
   - data batch 中的 fast path marker delete 被再次拦截。
   - `RecoveryEnd` 清理 context。
   - `Commit` LogData 发布 committed barrier。
6. recovery 完成后，读路径使用恢复出的 `delete_table_` 判断可见性。

这样 MANIFEST 和 WAL/XLOG 是互补关系：

1. MANIFEST 提供 checkpoint state。
2. WAL/XLOG 提供 checkpoint 之后的增量 committed barrier。

## 6. 开关行为

`enable_gdct_barrier_wal_persist=true` 时：

1. prepared data WAL 写入 RecoveryBegin/RecoveryEnd。
2. commit WAL 写入 GDCT barrier Commit LogData。
3. `OnCUCommit()` 跳过同步 MANIFEST barrier add，只更新内存表并加入
   checkpoint pending。
4. checkpoint/close 批量写 MANIFEST。

`enable_gdct_barrier_wal_persist=false` 时：

1. 不写 GDCT barrier WAL LogData。
2. `OnCUCommit()` 走 f64 中的同步 MANIFEST group commit。
3. `CheckpointBarrierStateToManifest()` 直接返回，不产生额外 MANIFEST edit。

恢复侧的 `LogData` 识别逻辑常驻，但只处理带 `GDCTBARR1` magic 的记录。这是为了
兼容“之前开启 WAL 持久化写下了未 checkpoint 的 WAL，重启时配置关闭”的场景：
已经 durable 在 WAL 中的 committed barrier 仍应被恢复。

## 7. 正确性要点

1. commit 返回前必须存在 durable barrier 来源。
   - WAL 模式下来源是 commit WAL/XLOG 中的 GDCT Commit LogData。
   - MANIFEST 模式下来源是 f64 的同步 MANIFEST group commit。
2. GDCT delete fast path marker delete 仍保留在 WriteBatch/WAL 中，但正常写入和
   recovery replay 都需要在 memtable apply 阶段拦截，避免产生物理 tombstone。
3. partition snapshot 不是每次都写 MANIFEST，但 SST file meta 仍然完整持久化；
   snapshot 少写不会让已有 SST 不可读。
4. checkpoint 是性能优化和 WAL 截断辅助，不是 commit 前台正确性的唯一来源。

## 8. Bench 观测指标

`tools/gdct_simulation_bench.cc` 已经输出以下相关指标：

1. `manifest_write_io_count`
2. `manifest_total_bytes`
3. `manifest_file_count`
4. `manifest_max_file_bytes`
5. `gdct_journal_append_batches`
6. `gdct_journal_appended_records`
7. `gdct_snapshot_schedule_calls`
8. `gdct_snapshot_rotate_calls`
9. `gdct_manifest_barrier_add_records`

`tools/run_gdct_simulation_release.sh` 支持通过环境变量控制 WAL 模式：

```bash
ENABLE_GDCT_BARRIER_WAL_PERSIST=true
ENABLE_GDCT_BARRIER_WAL_PERSIST=false
```

建议对比时重点看：

1. WAL 模式下 `gdct_manifest_barrier_add_records` 应接近 0。
2. `gdct_journal_appended_records` 应接近 committed barrier 数。
3. `manifest_write_io_count` 应主要由 RocksDB flush/compaction/version edit 驱动，
   不再随 GDCT barrier 数线性增长。


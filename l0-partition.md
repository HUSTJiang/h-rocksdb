# Delta 表 L0 分区实现总结

本文总结当前 `delta` 分支中 Delta 表 L0 分区相关实现。这里的“分区”不是 RocksDB block-based table 的 partitioned index/filter，而是 Delta Column Family 在 L0 层按 `tableid` 拆分、触发 compaction、并在读路径剪枝 SST 文件的机制。

## 范围与前提

当前实现只对名称等于 `"delta"` 的 Column Family 启用，入口判断集中在 `db/delta_l0.h` 的 `IsDeltaColumnFamilyName()`，`ColumnFamilyData::IsDeltaColumnFamily()` 也依赖该名称判断。

Delta key 被假定为固定 28 字节二进制格式：

```text
dbid[4] relid[4] cuid[8] offset[4] udseq[8]
```

L0 分区逻辑使用 `relid` 作为 `tableid`。解析优先走固定宽度二进制 key，若失败则兼容历史测试用的文本 key。解析失败时，读路径会退回不剪枝，flush 的分区路径会报错。

当前 workload 可以暂时认为：

- 写入和扫描不会出现 range deletion。
- Scan 会提供可解析的 `iterate_lower_bound` 与 `iterate_upper_bound`。
- Scan 不跨越 `tableid`，大概率也不跨越 `cuid`。

因此当前实现把“scan 有明确上下界”作为读路径剪枝前提，而不是优先补无界 scan / `SeekToFirst()` 的分区 hint。

## 配置项

`DeltaOptions` 新增了 L0 分区拆分参数：

- `l0_target_tables_per_partition = 32`
- `l0_split_factor = 2`
- `l0_min_tables_to_split = 16`
- `l0_max_partition_count = 256`
- `l0_observed_table_ids_per_partition_snapshot = 128`

`ColumnFamilyData` 构造 Delta L0 directory 时会把这些参数转换成 `DeltaL0PartitionDirectoryOptions`。其中 0 值会按默认值兜底，最大分区数还会被目录内部 hard limit 限制到 4096 以内；`l0_observed_table_ids_per_partition_snapshot = 0` 表示 snapshot 不持久化 observed tableid。

`AdvancedColumnFamilyOptions` 新增 mutable CF option：

- `delta_l0_partition_max_bytes = 0`

该值非 0 时作为“单个当前分区 L0 字节 compaction 触发阈值”；为 0 时继续复用 `max_compaction_bytes`。注意它只影响 Delta L0 分区压力评分，实际 compaction 输入大小上限仍主要由 `max_compaction_bytes` 控制。

Delta L0 并发 compaction 仍由 `DBOptions::delta_l0_max_concurrent_compactions` 控制，默认值为 2；设为 1 或更小等价于关闭 Delta L0 并发。

## 核心数据结构

`DeltaL0FileMeta` 定义在 `db/version_edit.h`，挂在 `FileMetaData` 上，仅对 Delta CF 的 L0 文件有意义。字段包括：

- `valid`：文件是否有可用的 Delta L0 元信息。
- `partition_id` / `partition_generation`：文件所属分区身份。
- `tableid_min` / `tableid_max`：由 SST smallest/largest user key 推导出的 tableid 范围。

`VersionEdit::SanitizeDeltaL0MetaForLevel()` 和 `VersionStorageInfo::AddFile()` 会在文件进入非 L0 层时清空该元信息，避免非 L0 文件误用 L0 分区语义。

`DeltaL0PartitionDirectory` 定义在 `db/delta_l0.h`，维护内存分区目录。初始状态是一个覆盖 `[0, UINT64_MAX]` 的分区，`partition_id=1`，`generation=0`。每个 `DeltaL0Partition` 记录连续 tableid 区间、分区身份以及 observed tableid 集合。

目录现在使用 `port::RWMutex` 保护：

- `Lookup()` 返回分区拷贝，避免 split 后调用方持有失效引用。
- `LookupAndRegister()` / `Observe()` 在写锁下更新 observed 集合并可能触发 split。
- `GetPartitionsSnapshot()` / `EncodeSnapshot()` / `RestoreFromSnapshot()` / `RestoreFromL0Files()` 都有明确锁保护。
- 读剪枝计数器仍使用 relaxed atomic，仅用于观测。

目录拆分规则为：

```text
partition_count < l0_max_partition_count
observed_tableids >= l0_min_tables_to_split
observed_tableids > l0_target_tables_per_partition * l0_split_factor
```

拆分点取 observed tableid 集合的中位位置，生成左右两个新分区，新分区 generation 为父分区 generation + 1。

## Flush 路径

Delta CF flush 的核心改动在 `db/flush_job.cc`。满足以下条件时启用 partition-aware flush：

- 当前 Column Family 是 Delta CF。
- `delta_l0_partition_directory()` 存在。
- 本次 flush 没有 range deletion iterator。

启用后，flush 使用 `DeltaPartitionedFlushIterator` 包装原始 memtable iterator。该 iterator 从当前 key 解析 tableid，通过 `LookupAndRegister()` 得到当前分区，并只在同一个 `partition_id/generation` 内保持 `Valid()`；跨到其他当前分区时，让当前 `BuildTable()` 自然结束，外层循环继续创建下一段 SST。

本轮优化后，iterator 在同一个 tableid 上也会用 `Lookup()` 重新确认当前 generation。这样如果某个 `LookupAndRegister()` 在本次 flush 内触发 split，后续 key 发现当前分区身份变化时会立刻切换输出文件。它不能改变已经写入当前 SST 的前缀，所以 split 触发点之前仍可能形成 old parent 文件，但会避免把 split 之后的尾部继续写进旧 parent。

一次 flush 因此可能生成多个 L0 SST：

- 第一个输出沿用原 flush job 已经分配的 file number。
- 后续输出重新申请 file number，并分配新的 epoch number。
- 每个输出文件完成后调用 `MaybePopulateDeltaL0FileMeta()`，从 smallest/largest key 推导 `tableid_min/tableid_max`。
- 如果元信息有效，再写入当前分区的 `partition_id` 和 `partition_generation`。
- 最后把所有输出文件逐个加入 `VersionEdit::AddFile()`。
- 若使用了 partition-aware flush，还会把当前目录 `EncodeSnapshot()` 写入 `VersionEdit`。

如果未来出现 range deletion，当前仍退回普通单 SST flush 路径；普通路径不会补 Delta L0 meta，因此这类文件会按 legacy 文件保守处理。当前 workload 明确不会出现 range deletion，所以暂不优先优化。

## L0 内部 Compaction 与重新分区

L0 -> L0 compaction 的输出切分逻辑在 `db/compaction/compaction_outputs.cc`。

`CompactionOutputs::IsDeltaIntraL0Compaction()` 判断当前 compaction 是否是 Delta CF 的 L0 内部 compaction。满足条件时：

- 每个输出文件打开前，根据当前 key 的 tableid 调用 `LookupAndRegister()`，记录该输出文件绑定的当前分区。
- `ShouldStopBeforeForDeltaL0Partition()` 会在遇到不同 `partition_id` 或不同 `generation` 的 key 前切换输出文件。
- 输出文件 `Finish()` 时，先根据 smallest/largest key 填充 `tableid_min/tableid_max`，再补充绑定分区的 `partition_id` 和 `partition_generation`。

这样 old parent 文件在 directory split 后，可以通过 L0 -> L0 compaction 被重新切成当前 child partition 文件。`db/compaction/compaction_job.cc` 会在 L0 -> L0 compaction 的 VersionEdit 中写入目录 snapshot，保证重新分区后的目录状态可恢复。

## Compaction 触发阈值

Delta L0 已经把 leveled compaction 下的 L0 触发从“全局 L0 文件数”改成了“当前分区压力”。入口仍是 `VersionStorageInfo::ComputeCompactionScore()`；只有 Delta CF 的 L0 会走分区触发，非 Delta CF 保持原逻辑。

触发分数由 `ComputeDeltaL0CompactionPressure()` 计算。它先从 `VersionStorageInfo` 的目录 snapshot 恢复临时 `DeltaL0PartitionDirectory`，失败时再从 L0 文件元信息兜底恢复。随后对每个当前分区统计未处于 compaction 中的 L0 文件：

```text
file_ratio = active_file_count / level0_file_num_compaction_trigger
byte_ratio = active_bytes / delta_l0_partition_max_bytes
           或 active_bytes / max_compaction_bytes
partition_score = max(file_ratio, byte_ratio)
```

如果某个 L0 文件是 old parent，也就是文件记录的 partition/generation 已经落后于当前目录，则该文件覆盖到的当前分区分数会被至少提升到 `1.0 + file_ratio`。这会强制触发 compaction，让旧 parent 文件尽快通过 L0 -> L0 重新切分成当前 child partition 文件。

最终 L0 compaction score 取所有当前分区的最大 `partition_score`。`LevelCompactionPicker::NeedsCompaction()` 仍使用 `score >= 1` 作为触发条件，所以 Delta CF 的实际含义变成：只要任意当前分区达到文件数阈值、字节阈值，或包含 old parent 文件，就会触发 L0 compaction。

这个实现确实能放大 L0 空间，但放大的是“可容纳的总 L0 文件/字节”，不是单个当前分区阈值。假设 L0 文件均匀落在 N 个当前分区中，且没有 legacy/old parent 文件，那么总 L0 文件数大致可以增长到 `N * level0_file_num_compaction_trigger` 附近才触发；总字节也类似，受每个分区的 `delta_l0_partition_max_bytes` 或 `max_compaction_bytes` 限制。

写入 slowdown / stop 也按分区口径变化。`ComputeCompactionScore()` 会把 `l0_delay_trigger_count` 设置为所有当前分区中最大的 active file count，而不是全局 L0 文件数；`ColumnFamilyData::RecalculateWriteStallConditions()` 仍用这个值和 `level0_slowdown_writes_trigger`、`level0_stop_writes_trigger` 比较。

pending compaction bytes 的估算也改为分区口径。`EstimateCompactionBytesNeeded()` 对 Delta CF 只累加已经达到触发条件的当前分区覆盖到的 L0 文件字节数；没有触发的分区不计入估算。这样可以避免分散在多个冷分区上的 L0 文件过早制造 pending-bytes stall，但也意味着全局 L0 空间可能比原 RocksDB 更宽松。

## Compaction 选择与并发

compaction picker 的 Delta L0 分区优先级在 `db/compaction/compaction_picker_level.cc`。

对 Delta CF 的 L0 文件，picker 会按 `(partition_id, partition_generation)` 聚合文件；没有有效 meta 的 legacy 文件按 file number 单独分组。每组计算：

```text
score = total_bytes / delta_l0_partition_max_bytes
      + file_count / level0_file_num_compaction_trigger
```

其中 `delta_l0_partition_max_bytes = 0` 时回退到 `max_compaction_bytes`。排序时分数高的分区优先，分数相同则文件数更多、总大小更大的分区优先。该排序用于普通 L0 起始层 compaction，也用于 Intra-L0 compaction 候选选择。

触发 compaction 后，Delta L0 会尽量只选择同一个当前分区内的 L0 文件：

- L0 -> base level 时，`CollectDeltaL0CurrentPartitionFiles()` 会以 seed 文件所在的当前分区为单位收集 L0 输入。
- L0 -> L0 compaction 也会按当前分区挑选候选文件，目标是把压力集中或包含 old parent 的分区先重新切开。
- legacy 文件仍会全局禁用 Delta L0 并发 compaction，因为它没有 tableid 覆盖范围可用于安全判断。
- old parent 文件现在只阻塞与其 tableid 覆盖范围重叠的当前分区；完全不相交的当前分区仍可以并发 compaction。

也就是说，一个旧父分区文件不再让整个 Delta L0 回到串行路径，只有它实际覆盖到的当前分区会被保守处理。

## 读路径剪枝

读路径不依赖目录直接定位文件，而是使用每个 L0 文件上的 `delta_l0_meta.tableid_min/tableid_max` 做保守剪枝。

点查路径在 `db/version_set.cc`：

- `Version::Get()` 从 user key 解析 tableid。
- `FilePicker` 在 L0 层跳过 `DeltaL0FileMayContainTableId()==false` 的文件。
- 本轮优化后，`FilePicker` 构造阶段的 table reader `Prepare(ikey)` 也会先应用 Delta tableid 过滤，避免对确定无关的 L0 文件做 prepare。
- 缺少有效 meta 的 legacy 文件会被认为可能包含目标 tableid，不会被剪掉。
- 同时记录 Get 路径剪枝前后的 L0 候选文件数量。

迭代器和扫描路径包括：

- `Version::AddIteratorsForLevel()` 只有在 `ReadOptions` 同时提供 `iterate_lower_bound` 和 `iterate_upper_bound`，且两者都能解析 tableid 时，才按 tableid 区间过滤 L0 文件。
- `ForwardIterator` 的 seek 路径在非 `SeekToFirst()` 时，会根据 seek target 的 tableid 跳过无关 L0 iterator 的 seek。
- `Version::OverlapWithLevel()` 在 L0 层也会用 smallest/largest user key 的 tableid 范围跳过无关文件。

在当前 workload 下，scan 会明确提供可解析上下界且不跨 tableid，因此这条路径足够覆盖主要 scan 场景。无上下界 scan、`SeekToFirst()`、或无法解析上下界的 scan 仍会保守打开更多 L0 文件，但暂不作为优先优化项。

## 持久化与恢复

持久化分两层：

1. 单文件元信息：`VersionEdit` 在 NewFile custom tags 中编码 `partition_id`、`partition_generation`、`tableid_min`、`tableid_max`。解码时如果出现 Delta L0 meta 但缺少 tableid min/max，会认为 MANIFEST 记录不完整。
2. 目录快照：`VersionEdit` 额外支持 `kDeltaL0PartitionSnapshot`，内容来自 `DeltaL0PartitionDirectory::EncodeSnapshot()`。

目录 snapshot 仍使用 format version 1，但每个分区只持久化有限个 observed tableid，默认最多 128 个。超过上限时会在有序 observed 集合上做均匀采样，而不是只保留最小的前 N 个 tableid。这样可以限制 MANIFEST 记录大小，同时保留后续 split 的近似分布信息。

`VersionBuilder` 会从 base `VersionStorageInfo` 继承已有目录 snapshot，并在应用新的 VersionEdit 时用新 snapshot 覆盖，最后保存回新的 `VersionStorageInfo`。DB reopen / manifest replay 完成后，`VersionSet::RecoverDeltaL0PartitionDirectories()` 会遍历 CF，调用 `ColumnFamilyData::RecoverDeltaL0PartitionDirectory()`：

- 优先从 `VersionStorageInfo` 中的目录 snapshot 恢复。
- 如果没有 snapshot 或 snapshot 校验失败，则从当前 L0 文件的 `delta_l0_meta` 兜底重建。

`WriteCurrentStateToManifest()` 也会把 Delta CF 当前目录 snapshot 写进新 MANIFEST，避免 manifest rewrite 后丢失目录状态。

## 观测与测试

对外观测属性是 `rocksdb.delta-l0-stats`，定义在 `include/rocksdb/db.h` 和 `db/internal_stats.cc`，同时支持 `GetProperty()` 文本形式和 `GetMapProperty()` map 形式。当前输出包括：

- `partition_count`、`split_count`、`directory_snapshot_bytes`
- Get/Scan L0 候选文件剪枝前后累计计数
- `legacy_l0_file_count_without_meta`
- `old_parent_l0_file_count`
- 每个分区的 id、generation、tableid 范围、observed table 数、L0 文件数和字节数

已有测试覆盖包括：

- `DBPropertiesTest.DeltaL0StatsProperty`
- `DBPropertiesTest.DeltaL0ReopenRestoresDirectoryState`
- `DBCompactionTestL0FilesMisorderCorruption.DeltaIntraL0CompactionRepartitionsOldParentFiles`
- `DBCompactionTestL0FilesMisorderCorruption.DeltaIntraL0CompactionPersistsDirectoryAcrossReopen`
- `CompactionPickerTest.DeltaL0PriorityPrefersHotPartition`
- `CompactionPickerTest.DeltaL0TriggerUsesPerPartitionPressure`
- `CompactionPickerTest.DeltaL0TriggerCompactsOldParentAfterSplit`
- `CompactionPickerTest.DeltaL0AllowsParallelCompactionAcrossPartitions`
- `CompactionPickerTest.DeltaL0AllowsParallelIntraL0AcrossPartitions`
- `CompactionPickerTest.DeltaL0RespectsConfiguredParallelismLimit`
- `CompactionPickerTest.DeltaL0IntraL0CountsTowardConfiguredParallelismLimit`
- `CompactionPickerTest.DeltaL0OldParentDisablesParallelCompaction`
- `CompactionPickerTest.DeltaL0OldParentOnlyBlocksOverlappingParallelCompaction`

另外有 `tools/delta_partition_bench.cc` 和 `tools/run_delta_partition_bench.sh` 用于对比 baseline 与 Delta L0 partition 的剪枝效果。

## 已实施的优化

本轮针对之前列出的可优化点，已经实施：

1. 为 `DeltaL0PartitionDirectory` 增加 RWMutex，并让 `Lookup()` 返回拷贝，降低 flush、compaction、stats、snapshot 并发访问时的数据竞争和引用失效风险。
2. Flush 内发生 split 后，会在后续 key 发现 partition generation 变化时切换输出文件，减少同一次 flush 继续扩大 old parent 的情况。
3. `FilePicker` 的 table reader `Prepare()` 前先做 Delta tableid 剪枝，避免对确定无关的 L0 文件 prepare。
4. 目录 snapshot 对每个分区的 observed tableid 做有界采样，默认 128 个。
5. split 参数已经放入 `DeltaOptions`，支持按业务调整目标 table 数、split factor、最小 split table 数和最大分区数。
6. 新增 `delta_l0_partition_max_bytes`，把 Delta 当前分区的 L0 字节触发阈值从 `max_compaction_bytes` 中拆出来。
7. old parent 不再全局禁用并发 compaction，而是只阻塞覆盖范围重叠的当前分区；legacy 文件仍全局阻塞。

本轮暂未实施分区压力缓存，也就是原第 10 点。当前仍在 score 计算时从 snapshot 或 L0 文件恢复临时目录并遍历 L0 文件。

## 剩余问题与后续观察

1. 全局 L0 文件数/字节数保护线暂未加入。当前设计有意放大 Delta L0 空间，后续需要通过 benchmark 观察是否会出现很多分区都略低于阈值、但全局 L0 总量过大的情况，再决定是否加 Delta 专用全局 cap 或 pending bytes 折算。

2. range deletion 暂不支持分区 flush。当前 workload 不会出现 range deletion，因此问题不影响现阶段；如果未来出现，需要设计 range tombstone 感知的 Delta L0 meta，或者明确标记为全局覆盖文件并在 stats 中区分原因。

3. Scan 剪枝依赖可解析上下界。这与当前 workload 匹配，因此不是现阶段优先问题；如果后续出现无界 scan、`SeekToFirst()` 或跨 tableid scan，需要额外传递 tableid scan hint，或者结合 prefix extractor / Delta scan API 做更强约束。

4. 分区压力缓存尚未实现。分区数和 L0 文件数上来后，`ComputeDeltaL0CompactionPressure()` 的临时恢复与遍历成本会进入调度路径。后续可以把当前分区压力作为 `VersionStorageInfo` 的派生缓存，随 VersionEdit 或 L0 文件变化增量维护。

5. fallback 的 `RestoreFromL0Files()` 只能从现存 L0 文件推断目录，无法精确还原原始 split 边界和完整 observed 集合。当前优先使用 snapshot 可以规避大多数场景，但异常或旧 MANIFEST 下恢复出的目录可能和历史目录不同。

6. `rocksdb.delta-l0-stats` 还没有暴露 compaction 触发视角的信息，例如最大分区 score、最大 active file count、被触发分区数量、估算 compaction bytes、并发 compaction 被禁用的原因。现阶段可先依赖测试和 bench，后续排查线上行为时再补充。

7. Delta CF 的识别仍完全依赖名称 `"delta"`。这简洁但不够稳健；如果后续存在多个 Delta CF、重命名、或测试 CF，需要改成显式 option 或 ColumnFamily 属性。

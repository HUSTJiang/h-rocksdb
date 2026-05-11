# Delta Partition Bench

`delta_partition_bench` 用于构造接近 Delta 表生命周期的 RocksDB 微基准，重点比较相同 RocksDB 基础参数下：

- `default`：普通 default column family。
- `delta`：名为 `delta` 的 Delta column family，启用 Delta L0 partition directory、GDCT 可见性过滤和相关统计。

该 bench 的核心目标不是模拟完整上层数据库，而是稳定制造 `background.md` 中描述的 Delta 表访问模式：大量 tableid、每个 tableid 拥有多个独立 cuid、同一 cuid 的 insert merge 只发生一次、后续多轮 point update 和 update merge 交错发生，并观察 Delta L0 分区剪枝与 GDCT 参数对读写路径的影响。

当前 cuid 分配规则是确定性的：

```text
cuid = (tableid - tableid_start) * cuids_per_table + local_cuid_index + 1
```

其中 `local_cuid_index` 从 0 开始递增。因此：

- 每个 tableid 内部的 cuid 严格递增。
- 不同 tableid 的 cuid 区间完全不重叠。
- 默认 `cuids_per_table=1000`，即每个 tableid 预留 1000 个 cuid。

## 构建

```bash
cmake --build build --target delta_partition_bench -j4
```

如果还没有生成 `build` 目录，可先按仓库当前 CMake 配置生成：

```bash
cmake -S . -B build -DWITH_BENCHMARK_TOOLS=ON
cmake --build build --target delta_partition_bench -j4
```

## 基本运行

推荐直接使用 `compare` 模式。该模式会在同一个进程内使用相同参数和相同 `seed` 串行运行 `default` 与 `delta`，最后输出 `compare.*` 对比指标。

```bash
./build/delta_partition_bench \
  --mode=compare \
  --db_root=/tmp/delta_partition_bench \
  --target_seconds=30 \
  --min_passes=1 \
  --num_tables=10000 \
  --cuids_per_table=1000 \
  --worker_threads=8 \
  --concurrent_cuid_rounds=4 \
  --insert_rows_per_cuid=32 \
  --insert_chunk_rows=8 \
  --update_merge_rounds=2 \
  --updates_per_merge=32 \
  --update_chunk_ops=8 \
  --range_scan_len=8
```

也可以单独运行某一个模式：

```bash
COMMON_ARGS=(
  --db_root=/tmp/delta_partition_bench
  --target_seconds=30
  --min_passes=1
  --num_tables=10000
  --worker_threads=8
  --concurrent_cuid_rounds=4
)
./build/delta_partition_bench --mode=default "${COMMON_ARGS[@]}"
./build/delta_partition_bench --mode=delta "${COMMON_ARGS[@]}"
```

`--mode=baseline` 会被兼容为 `default`。

## 测试流程

每次单模式运行会先删除对应模式的 DB 目录，然后重新打开 DB：

- `default` 模式打开普通 default CF。
- `delta` 模式打开 default CF 和 `delta` CF，bench 只操作 `delta` CF。
- `compare` 模式会先运行一遍 `default`，再运行一遍 `delta`，最后输出汇总对比。

主循环持续执行 cuid round。一个 round 对应一个 `local_cuid_index`，会让所有 tableid 各自处理一个唯一 cuid。bench 会按 `concurrent_cuid_rounds` 取一批 round，并把其中每个 `tableid+cuid` 生命周期作为独立任务交给 `worker_threads` 个线程并发执行。这样同一个 tableid 的多个 cuid 可以同时推进，不同 tableid 也可以同时推进。

循环直到同时满足：

- 已完成至少 `min_passes` 个 cuid round。
- 总运行时间达到 `target_seconds`。

如果已经处理完 `cuids_per_table` 个 round，即每个 tableid 的 cuid 都已用完，bench 会停止，即使 `target_seconds` 还没有达到。

单个 tableid+cuid 生命周期如下。

### 1. Insert 阶段

对每个 tableid 的当前 cuid，bench 按 `insert_chunk_rows` 分块写入行数据。

key 使用固定宽度 Delta binary key：

```text
dbid[4] tableid[4] cuid[8] row_id[4] event_seq[8]
```

value 是固定长度字符串，长度由 `value_size` 控制。

tableid 范围为：

```text
[tableid_start, tableid_start + num_tables - 1]
```

cuid 范围为：

```text
[1, num_tables * cuids_per_table]
```

每个 tableid 拥有一个不重叠子区间。例如 `tableid_start=1`、`cuids_per_table=1000` 时：

```text
tableid=1 -> cuid 1..1000
tableid=2 -> cuid 1001..2000
tableid=3 -> cuid 2001..3000
```

每个 `tableid+cuid` 任务会独立写入自己的 insert/update batch，并立即 flush。bench 不再人为控制每个 SST 中包含多少 tableid；SST 的 tableid 混合程度由并发写入、memtable 状态和 RocksDB flush 时机自然决定。

每个 insert chunk 后，执行 `user_scans_per_insert_chunk` 次用户 range scan。

### 2. Insert Merge

Insert 阶段结束后，对该 cuid 下每个 tableid 执行一次 Insert Merge：

1. scan 当前 tableid+cuid 范围内所有可见 key。
2. 对 scan 到的 key 写入 delete tombstone。
3. delete 按 `merge_delete_batch_ops` 分 batch，每个 batch 写入后立即 flush。

这对应背景中的 “Insert Merge 只出现一次：scan_all_version 后顺序 delete”。

### 3. Update 阶段

对每个 tableid 的当前 cuid 执行 `update_merge_rounds` 轮 update merge 周期。

每轮中，bench 先执行 `updates_per_merge` 次 update；update 再按 `update_chunk_ops` 分块。每个 update 操作包含：

1. 对目标 key 做 point lookup。
2. 对同一个 key 写入新的 value。

目标 row_id 可由 `random_update_rows` 控制：

- `true`：在 `[0, insert_rows_per_cuid - 1]` 中随机选择。
- `false`：按 `op_index % insert_rows_per_cuid` 顺序选择。

update 写入同样按 tableid 组 flush，因此可以持续制造跨 tableid 的 L0 文件和 tombstone 压力。

每个 update chunk 后，执行 `user_scans_per_update_chunk` 次用户 range scan。

### 4. Update Merge

每轮 update 结束后，对该 cuid 下每个 tableid 执行一次 Update Merge：

1. scan 当前 tableid+cuid 范围内所有可见 key。
2. 对 scan 到的 key 写入 delete tombstone。
3. delete 按 `merge_delete_batch_ops` 分 batch flush。

tableid 的处理顺序由 `random_update_merge_table_order` 控制。默认随机顺序，用来模拟 update merge 触发顺序不确定的场景。

## 参数说明

### 运行控制

| 参数 | 默认值 | 作用 |
| --- | ---: | --- |
| `--db_root` | `db_perf_test/delta_partition_bench` | bench DB 根目录。每次运行会删除当前 mode 对应的子目录。 |
| `--mode` | `default` | 运行模式。可选 `default`、`delta`、`compare`，兼容 `baseline`。 |
| `--target_seconds` | `6` | 目标运行秒数。至少会被归一化为 1 秒。 |
| `--min_passes` | `1` | 至少完成多少个 cuid round。每个 round 会覆盖所有 tableid 的一个唯一 cuid。 |
| `--seed` | `7` | 随机数种子，影响随机 row_id、随机 scan 范围和 update merge table 顺序。 |

### Delta key 和表规模

| 参数 | 默认值 | 作用 |
| --- | ---: | --- |
| `--dbid` | `1` | 写入 Delta key 的 dbid 字段，必须能放入 32 bit。 |
| `--tableid_start` | `1` | tableid 起始值，必须能放入 32 bit。 |
| `--num_tables` | `10000` | 本次 bench 模拟的 tableid 数量。 |
| `--flush_table_group_size` | `1000` | 兼容旧参数；当前自然并发模型不再用它控制 SST 中的 tableid 数量。 |
| `--cuids_per_table` | `1000` | 每个 tableid 拥有多少个 cuid。cuid 在 tableid 内严格递增，不同 tableid 的 cuid 不重复。 |
| `--worker_threads` | `8` | 并发执行 `tableid+cuid` 生命周期任务的线程数。 |
| `--concurrent_cuid_rounds` | `4` | 每批同时推进多少个 `local_cuid_index`。大于 1 时，同一个 tableid 的多个 cuid 会并发写入。 |

### Insert 负载

| 参数 | 默认值 | 作用 |
| --- | ---: | --- |
| `--insert_rows_per_cuid` | `32` | 每个 tableid+cuid 初始 insert 的 row 数。必须能放入 32 bit row_id 字段。 |
| `--insert_chunk_rows` | `8` | insert 分块大小。每个 chunk 会按 tableid 组写入并 flush。 |
| `--value_size` | `128` | value 字节数。 |

### Update 和 Merge 负载

| 参数 | 默认值 | 作用 |
| --- | ---: | --- |
| `--update_merge_rounds` | `2` | 每个 tableid+cuid 后续执行多少轮 update merge。 |
| `--updates_per_merge` | `32` | 每轮 update merge 前累计多少次 update。 |
| `--update_chunk_ops` | `8` | update 分块大小。每个 chunk 会按 tableid 组写入并 flush。 |
| `--random_update_rows` | `true` | 是否随机选择 update 的 row_id。 |
| `--random_update_merge_table_order` | `true` | 兼容旧参数；当前 `tableid+cuid` 任务独立执行，update merge 不再按全局 tableid 顺序调度。 |
| `--merge_delete_batch_ops` | `1024` | Insert Merge / Update Merge 删除 tombstone 的 batch 大小。 |

### 用户查询负载

| 参数 | 默认值 | 作用 |
| --- | ---: | --- |
| `--user_scans_per_insert_chunk` | `1` | 每个 insert chunk 后执行多少次用户 range scan。 |
| `--user_scans_per_update_chunk` | `2` | 每个 update chunk 后执行多少次用户 range scan。 |
| `--range_scan_len` | `8` | 用户 range scan 最多读取多少行。 |

### RocksDB 基础参数

这些参数在 `default` 和 `delta` 模式下都会传入，用于保证两组测试除了 Delta CF 机制以外保持同样 RocksDB 配置。

| 参数 | 默认值 | 作用 |
| --- | ---: | --- |
| `--disable_wal` | `true` | 写入时是否关闭 WAL。 |
| `--write_buffer_size` | `2097152` | memtable flush 阈值。 |
| `--target_file_size_base` | `2097152` | 目标 SST 文件大小。 |
| `--level0_file_num_compaction_trigger` | `8` | L0 文件数 compaction 触发阈值。 |
| `--disable_auto_compactions` | `true` | 是否关闭自动 compaction。默认关闭以保留 L0 压力和剪枝信号。 |
| `--max_background_jobs` | `2` | RocksDB 后台任务线程数。 |
| `--block_size` | `16384` | block-based table 的 block size。 |

### GDCT 参数

这些参数写入 `Options::delta_options`，主要影响 `delta` 模式。`default` 模式下也会构造相同 Options，但不会打开 Delta CF 使用这些能力。

| 参数 | 默认值 | 作用 |
| --- | ---: | --- |
| `--gdct_log_compact_size` | `33554432` | GDCT log 达到该大小后允许 compact。 |
| `--gdct_flush_threshold_records` | `15` | pending GDCT record 达到该数量后允许 flush。 |
| `--gdct_flush_interval_us` | `30000000` | GDCT flush 时间间隔阈值，单位微秒。 |
| `--gdct_compact_interval_us` | `600000000` | GDCT compact 时间间隔阈值，单位微秒。 |
| `--gdct_sharding_count` | `128` | GDCT 内部分片数。若实现收到 0，会退化为 1。 |

## 输出指标

输出采用 `key=value` 格式，便于脚本用 `awk`、`grep` 或 Python 解析。

### 基础输出

| 指标 | 含义 |
| --- | --- |
| `mode` | 当前运行模式。 |
| `db_path` | 本次测试 DB 路径。 |
| `completed_passes` | 完成的 cuid round 数。 |
| `processed_cuids` | 处理过的唯一 cuid 数，等于 `completed_passes * num_tables`。 |
| `total_configured_cuids` | 本次配置可用的唯一 cuid 总数，等于 `num_tables * cuids_per_table`。 |
| `cuid_min` / `cuid_max` | 本次配置的全局 cuid 范围。 |
| `total_seconds` | bench 总耗时。 |
| `num_files_at_level0` | 结束时 L0 文件数。 |

### 写入指标

| 指标 | 含义 |
| --- | --- |
| `write_ops` | insert put、update put、merge delete 的总操作数。 |
| `write_seconds` | 写 batch 并 flush 的累计耗时。 |
| `write_qps` | `write_ops / write_seconds`。 |
| `insert_put_ops` / `insert_put_qps` | insert put 操作数和吞吐。 |
| `update_put_ops` / `update_put_qps` | update put 操作数和吞吐。 |
| `merge_delete_ops` / `merge_delete_qps` | merge delete tombstone 操作数和吞吐。 |

### 读取指标

| 指标 | 含义 |
| --- | --- |
| `point_get_ops` / `point_get_qps` | update 前 point lookup 次数和吞吐。 |
| `point_get_hits` | point lookup 命中次数。由于 merge 删除会隐藏旧版本，该值可能显著低于 lookup 次数。 |
| `point_get_misses` | point lookup 未命中次数。 |
| `user_scan_ops` / `user_scan_qps` | 用户 range scan 次数和吞吐。 |
| `user_scan_rows` | 用户 range scan 实际读到的行数。 |
| `merge_scan_ops` / `merge_scan_qps` | Insert Merge / Update Merge 的 scan 次数和吞吐。 |
| `merge_scan_rows` | merge scan 实际扫描到的可见 key 数。 |
| `insert_merge_count` | Insert Merge 次数，等于 `processed_cuids`。 |
| `update_merge_count` | Update Merge 次数，等于 `processed_cuids * update_merge_rounds`。 |

### Delta L0 stats

仅 `delta` 模式输出。

| 指标 | 含义 |
| --- | --- |
| `delta_l0_stats_available` | 是否成功读取 Delta L0 stats。 |
| `delta_l0_stats.partition_count` | 当前 Delta L0 partition 数。 |
| `delta_l0_stats.split_count` | partition directory 生命周期内 split 次数。 |
| `delta_l0_stats.directory_snapshot_bytes` | partition directory 编码快照大小。 |
| `delta_l0_stats.get_l0_candidate_files_before_prune` | Get 路径剪枝前累计 L0 候选文件数。 |
| `delta_l0_stats.get_l0_candidate_files_after_prune` | Get 路径剪枝后累计 L0 候选文件数。 |
| `delta_l0_stats.scan_l0_candidate_files_before_prune` | Scan 路径剪枝前累计 L0 候选文件数。 |
| `delta_l0_stats.scan_l0_candidate_files_after_prune` | Scan 路径剪枝后累计 L0 候选文件数。 |
| `delta_l0_stats.partition.N.*` | 第 N 个 partition 的边界、generation、observed table 数、L0 文件数和字节数。 |

剪枝效果可用如下方式估算：

```text
get_prune_reduction = 1 - get_after / get_before
scan_prune_reduction = 1 - scan_after / scan_before
```

### Compare 汇总

仅 `--mode=compare` 输出。格式为：

```text
compare.<metric>.default=<default 值>
compare.<metric>.delta=<delta 值>
compare.<metric>.delta_minus_default=<delta - default>
compare.<metric>.delta_vs_default_pct=<相对 default 的百分比变化>
```

关键 metric 包括：

| 指标 | 含义 |
| --- | --- |
| `compare.overall_ops_per_wall_sec.*` | 总体吞吐，使用写入、point get、用户 scan、merge scan 的总 ops 除以 wall time。 |
| `compare.write_ops.*` | 总写操作数，包括 insert put、update put、merge delete。 |
| `compare.write_ops_per_wall_sec.*` | wall time 口径写吞吐。 |
| `compare.write_qps.*` | 写操作自身计时口径吞吐，即 `write_ops / write_seconds`。 |
| `compare.update_ops.*` | update put 操作数。 |
| `compare.update_ops_per_wall_sec.*` | wall time 口径 update 吞吐。 |
| `compare.update_qps.*` | update put 自身计时口径吞吐。 |
| `compare.point_get_ops.*` | update 前 point lookup 操作数。 |
| `compare.point_get_ops_per_wall_sec.*` | wall time 口径 point get 吞吐。 |
| `compare.user_scan_ops.*` | 用户 range scan 操作数。 |
| `compare.user_scan_ops_per_wall_sec.*` | wall time 口径用户 scan 吞吐。 |
| `compare.merge_scan_ops.*` | Insert Merge / Update Merge scan 操作数。 |
| `compare.merge_scan_ops_per_wall_sec.*` | wall time 口径 merge scan 吞吐。 |
| `compare.merge_delete_ops.*` | merge delete tombstone 操作数。 |
| `compare.completed_passes.*` | 完成的 cuid round 数。 |

如果想比较“同样时间内完成多少工作”，优先看 `*_per_wall_sec` 和 raw ops。如果想比较某一类操作自身耗时，优先看对应 `*_qps`。

## 对比建议

1. 优先使用 `--mode=compare`，让 bench 自动串行运行 default 和 delta，并输出 `compare.*` 汇总。
2. 固定所有非 Delta 参数。如果单独运行两次，则只改变 `--mode=default` 和 `--mode=delta`。
3. 使用 `num_tables=10000`、`cuids_per_table=1000` 模拟目标规模。
4. 调整 `worker_threads` 和 `concurrent_cuid_rounds`，控制 tableid 间并发以及同一 tableid 的多 cuid 并发。
5. 调整 `update_merge_rounds`、`updates_per_merge`、`merge_delete_batch_ops`，放大 tombstone 和 GDCT 压力。
6. 调整 `gdct_flush_threshold_records`、`gdct_sharding_count`，观察 point get、merge scan 和 delta stats 的变化。

## 注意事项

- bench 每次会销毁 `db_root/mode_db`，不要把 `db_root` 指向需要保留的数据目录。
- 默认关闭自动 compaction，是为了保留 L0 文件数量和 Delta L0 pruning 信号；如果打开 compaction，输出解释需要同时考虑 compaction 对 L0 文件和 tombstone 的影响。
- 当前 bench 使用同步 flush 来制造可观测 SST/L0 压力，因此 `write_qps` 包含 flush 成本，不是纯 memtable 写入吞吐。
- 参数解析只接受 `--key=value` 形式，布尔值支持 `1`、`true`、`TRUE`、`yes`、`on` 表示 true，其它值视为 false。

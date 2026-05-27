# GDCT Simulation Bench 使用说明

本文介绍 `tools/gdct_simulation_bench.cc` 的用途、执行流程、参数和常见运行方式。该工具用于模拟 Delta 表的多线程写入、merge delete、并发读 scan 场景，对比普通 tombstone、L0 partition、GDCT 以及二者组合后的表现。

## 1. 基本定位

`gdct_simulation_bench` 是一个固定业务模型的宏观 benchmark。它不是单点 API microbench，而是按 CUID 组织 Delta 表生命周期：

1. 批量插入一个 CUID 的所有行。
2. 执行一次 insert merge：先通过 `GetAllVersionsForDelta()` 扫描该 CUID 可见行，再对扫描到的 key 下发 delete。
3. 执行若干轮 update + update merge。
4. 可选启动 scan 线程，在 writer 运行期间对 active CUID 做随机范围读；也可以用 `--scans_per_cuid` 保证每个 CUID 至少执行指定次数的 scan。
5. 可选在写完后手动 compact。
6. 输出每个 mode 的耗时、吞吐量、延迟、写入/删除行数、SST/WAL/compaction 字节数和 GDCT 运行期统计。

该 bench 始终使用相同的 Delta 二进制 key 格式和 CUID 生命周期。为了让原生 RocksDB baseline 尽量走 default 路径，`vanilla` mode 的 workload 写入 default Column Family；`partition`、`gdct_only`、`gdct` mode 的 workload 写入名为 `"delta"` 的 Column Family。是否启用 L0 partition 和 GDCT 由 `DeltaOptions` 的开关控制，而不是通过新增其它 CF 名称区分。

## 2. 构建方式

Release 构建示例：

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
make -C build gdct_simulation_bench -j72
```

Debug 构建示例：

```bash
cmake -S . -B build-debug -DCMAKE_BUILD_TYPE=Debug
make -C build-debug gdct_simulation_bench -j72
```

如果已经完整执行过 `make -C build -j72` 或 `make -C build-debug -j72`，对应目录下也会生成该二进制。

## 3. 运行方式

最小示例：

```bash
./build/gdct_simulation_bench \
  --db_root=/tmp/gdct_simulation \
  --mode=all \
  --cuid_count=20 \
  --rows_per_cuid=1000 \
  --active_table_count=2 \
  --writer_threads_per_table=2 \
  --update_rows_per_merge=200
```

输出 JSON 写到 stdout，运行日志和进度写到 stderr。建议正式跑时分开保存：

```bash
./build/gdct_simulation_bench \
  --db_root=/tmp/gdct_simulation \
  --mode=gdct \
  --table_count=512 \
  --cuid_count=10000 \
  --rows_per_cuid=60000 \
  --active_table_count=4 \
  --writer_threads_per_table=8 \
  --update_rows_per_merge=5000 \
  --update_merge_rounds=5 \
  --scan_threads=1 \
  --scan_interval_ms=500 \
  --scans_per_cuid=0 \
  --scan_range_rows=3000 \
  --get_sample_interval=256 \
  --value_size=64 \
  --max_background_jobs=8 \
  --max_subcompactions=8 \
  --l0_split_factor=1 \
  --compact_after_write=false \
  > gdct.result.json \
  2> gdct.run.log
```

注意：每个 mode 的数据库路径是 `db_root/mode`，打开前会先删除这个目录。不要把 `--db_root` 指向已有重要数据目录。

仓库里也有脚本 `tools/run_gdct_simulation_release.sh`，默认运行四组 mode，并把日志放到 `a_test_tmp/bench_runs/<run_id>`。脚本默认使用 `workload_model=table_active`、`table_assignment=contiguous`、`ACTIVE_TABLE_COUNT=4`、`WRITER_THREADS_PER_TABLE=8`、`UPDATE_ROWS_PER_MERGE=5000`、`SCANS_PER_CUID=150`，并把 `SCAN_THREADS` 推导为 `ACTIVE_TABLE_COUNT * WRITER_THREADS_PER_TABLE`，即默认 32；短测时可以用环境变量覆盖，例如 `SCANS_PER_CUID=10 SCAN_THREADS=4 MODES="vanilla gdct"`。脚本里的 `BIN` 当前使用 `build/gdct_simulation_bench`。

## 4. Mode 与开关

`--mode` 决定运行哪些消融组合：

| mode | 运行内容 | enable_l0_partition | enable_gdct |
| --- | --- | --- | --- |
| `vanilla` | default CF 上的普通 tombstone merge baseline，key 格式和 workload 与其它 mode 一致 | false | false |
| `partition` | 只启用 Delta L0 partition | true | false |
| `gdct` | 同时启用 Delta L0 partition 和 GDCT | true | true |
| `gdct_only` | 只启用 GDCT，不启用 L0 partition | false | true |
| `all` | 依次运行 `vanilla`、`partition`、`gdct_only`、`gdct` | 按子 mode | 按子 mode |
| `both` | 兼容旧参数，等价于依次运行 `partition`、`gdct` | 按子 mode | 按子 mode |
| `tombstone` | 兼容旧参数，等价于 `vanilla` | false | false |

也可以用下面这些参数强制覆盖 mode 默认开关：

- `--enable_partition=true|false`
- `--enable_l0_partition=true|false`，同 `--enable_partition`
- `--enable_gdct=true|false`
- `--enable_gdct_delete_fast_path=true|false`，默认开启；关闭后回退到 WAL/Memtable 层逐条拦截 delete 的旧路径
- `--enable_gdct_delete_fast_path_skip_duplicate_locks=true|false`，默认开启；控制同一事务同一 CUID 后续 fast path delete 是否跳过重复 `TryLock()`

覆盖开关会作用到本次选择的所有子 mode。例如 `--mode=all --enable_gdct=false` 会让 `all` 中每个子 mode 都关闭 GDCT；这类用法适合临时验证，不建议作为标准对比结果的命名方式。标准消融优先使用 `vanilla`、`partition`、`gdct`、`gdct_only`。

## 5. Bench 流程

每个 mode 独立运行一次完整流程。

### 5.1 初始化 DB

1. 删除 `db_root/mode`。
2. `vanilla` mode 直接打开 default Column Family，并把 workload CF 设为 default。
3. 其它 mode 先以 `TransactionDB` 打开 bootstrap DB，创建 `"delta"` Column Family。
4. 根据 mode 设置 delta CF 的：
   - `cf_options.delta_options.enable_l0_partition`
   - `cf_options.delta_options.enable_gdct`
   - `cf_options.delta_options.enable_gdct_delete_fast_path`
5. 关闭后重新以 default CF + delta CF 打开，并把 workload CF 设为 delta。
6. 设置 mock xlog、mock oldest xid、GAUSSDB transaction write policy 和 RocksDB statistics。

当前 bench 会把 `disable_auto_compactions` 设为 false，`level0_file_num_compaction_trigger` 设为 4，`max_background_jobs` 默认为 8，`max_subcompactions` 默认为 1。Delta L0 partition 的默认拆分参数为：`l0_target_tables_per_partition=32`、`l0_split_factor=2`、`l0_min_tables_to_split=16`、`l0_max_partition_count=256`。

### 5.2 Writer 生命周期

writer 支持两种负载模型：

- `--workload_model=table_active`：默认模型。CUID 按 `table_assignment=contiguous` 连续切给 tableid，每批只激活 `active_table_count` 个 tableid，每个活跃 tableid 启动 `writer_threads_per_table` 个写线程。每个 CUID 都执行完整的 `update_merge_rounds` 轮 update merge。
- `--workload_model=legacy`：旧模型。writer 线程通过全局递增计数分配 CUID，最后 `lifecycle_active_cuid_percent` 比例的 CUID 执行完整轮数，其它 CUID 只执行 1 轮。

默认 `table_active` 模型更贴近“少量 tableid 同时活跃、每个 tableid 下 CUID 连续”的 Delta 表负载。每个 CUID 的流程如下：

1. Insert 阶段：
   - 写入 `rows_per_cuid` 行。
   - key 格式为 Delta 二进制 key：`dbid[4] tableid[4] cuid[8] rowid[4] udseq[8]`。
   - insert 使用 `udseq=1`。

2. Insert merge 阶段：
   - 以当前 CSN 作为 merge scan snapshot。
   - 调用 `GetAllVersionsForDelta()` 扫描当前 CUID 可见行。
   - 将扫描得到的 key 逐条 `Delete()`。
   - GDCT 开启时，会设置 validation CSN 和 merge scan barrier，让 delete 被 GDCT suppress 成 barrier。

3. Update + merge 阶段：
   - `table_active` 模型每轮从已插入的 rowid 中随机选择 `update_rows_per_merge` 行写新版本。
   - `legacy` 模型每轮对前 `rows_per_cuid * update_percent / 100` 行写新版本。
   - update 使用偶数 `udseq`：`2 + round * 2`。
   - 每轮 update 后执行一次 merge scan + delete。
   - `table_active` 中所有 CUID 都执行 `update_merge_rounds` 轮；`legacy` 中只有 active CUID 执行完整轮数，非 active CUID 只执行 1 轮。

4. 并发 late writer 模拟：
   - 只对 active CUID 生效；`table_active` 中当前处理的 CUID 都视为 active。
   - 每轮 update merge 期间，在 merge scan 之后、merge commit 之前写入尾部一段 row。
   - late writer 使用奇数 `udseq`：`3 + round * 2`。
   - `table_active` 由 `late_writer_rows_per_merge` 控制每轮 late writer 行数；`legacy` 由 `lifecycle_concurrent_writer_percent` 控制。
   - 用于模拟 merge 并发写入，验证 GDCT barrier 不应隐藏 merge scan 之后才写入的行。默认脚本将该值设为 0，以先聚焦普通 update merge。

5. GDCT 校验：
   - 仅在 GDCT 开启时执行抽样校验。
   - merge 覆盖的 update 行应不可见。
   - active CUID 的 late writer 行应仍然可见。
   - 失败次数累计到输出字段 `data_errors`。

### 5.3 Scan 线程

`--scan_threads` 大于 0 时启动 scan 线程。scan 线程有两种模式：

- `--scans_per_cuid=0`：按 `--scan_interval_ms` 做时间驱动的低频随机 scan，保持旧行为。
- `--scans_per_cuid=N`：按 CUID 做配额驱动 scan，每个 CUID 在生命周期内至少执行 N 次 scan。配额会随着 insert、insert merge 和每轮 update merge 逐步释放；writer 会等待本轮配额完成后再进入下一轮，确保 scan 均匀分布在 CUID 生命周期各阶段。配额模式下同一个 CUID 同一时刻最多有一个 in-flight scan，建议 `scan_threads` 至少设置为 `active_table_count * writer_threads_per_table`，让每个正在生命周期中的 CUID 都能获得一个逻辑 scan slot。

每次 scan 会：

1. 从当前 active CUID 集合中选择一个 CUID；配额模式优先选择仍有未完成配额的 CUID。
2. 在该 CUID 内随机选择一个 row range。
3. 用当前 CSN 构造读 snapshot。
4. 通过普通 iterator 做范围扫描。
5. 记录 scan 次数、扫描行数和 scan 延迟。
6. 时间驱动模式按 `--scan_interval_ms` 间隔重复；配额驱动模式不按 interval 睡眠，而是持续消费已释放的 per-CUID scan 配额。

scan 线程用于制造读路径压力，也会影响 oldest xid / reader watermark 相关行为。

### 5.4 收尾与统计

writer 全部结束后：

1. 通知 scan 线程退出。
2. 如果 `--compact_after_write=true`，对 workload CF 执行一次 `CompactRange()`。
3. 读取 RocksDB property：
   - `rocksdb.estimate-live-data-size`
   - `rocksdb.live-sst-files-size`
4. 从 statistics 中读取 WAL、compaction read/write 字节数。
5. 如果 GDCT/HotspotManager 存在，读取 GDCT runtime stats 和内存占用。
6. 关闭 DB。
7. 如果设置 `--archive_log_dir`，复制 RocksDB `LOG`/`LOG.old*`。
8. 如果 `--destroy_after=true`，删除 `db_root/mode`。

## 6. 参数说明

所有参数都使用 `--key=value` 形式。当前代码对未知参数不会报错，拼写错误会被静默忽略，运行前建议检查 stderr 开头打印的 `Config:`。

### 6.1 路径与 mode

| 参数 | 默认值 | 作用 |
| --- | --- | --- |
| `--db_root` | `/home/wam/h-rocksdb/a_test_tmp/simulation` | benchmark 数据目录。每个 mode 使用 `db_root/mode`，运行前会删除该目录。建议显式设置。 |
| `--mode` | `all` | 选择运行 mode，见上文 mode 表。 |
| `--archive_log_dir` | 空 | 非空时，运行后复制 RocksDB LOG 文件到该目录，文件名前缀带 mode。 |
| `--destroy_after` | `false` | 运行结束后删除 `db_root/mode`。 |

### 6.2 数据规模

| 参数 | 默认值 | 作用 |
| --- | --- | --- |
| `--table_id` | `1` | 起始 table id，等价于 `--table_id_base`。 |
| `--table_id_base` | `1` | 起始 table id。 |
| `--table_assignment` | `contiguous` | CUID 到 tableid 的分配方式。`contiguous` 表示连续切片，例如 10240 个 CUID、512 个 table 时，每 20 个连续 CUID 归同一个 table；`round_robin` 是旧行为，按 `(cuid - 1) % table_count` 轮转。 |
| `--table_count` | `1` | table 数量。 |
| `--cuid_count` | `500` | CUID 总数。 |
| `--num_cuids` | `500` | `--cuid_count` 的别名。 |
| `--rows_per_cuid` | `60000` | 每个 CUID 初始插入的 row 数。 |
| `--value_size` | `200` | value 字节数。 |

### 6.3 写入与 merge 生命周期

| 参数 | 默认值 | 作用 |
| --- | --- | --- |
| `--workload_model` | `table_active` | 负载模型。`table_active` 使用 active tableid 调度；`legacy` 保留旧的全局 CUID 调度和百分比参数。 |
| `--active_table_count` | `4` | `table_active` 下同时活跃的 tableid 数量。每批处理这些 tableid 下连续的 CUID，处理完后进入下一批 tableid。 |
| `--writer_threads_per_table` | `8` | `table_active` 下每个活跃 tableid 的 writer 线程数；有效总 writer 线程数约为 `active_table_count * writer_threads_per_table`。 |
| `--update_rows_per_merge` | `5000` | `table_active` 下每个 CUID 每轮 update merge 前随机更新的行数，必须小于等于 `rows_per_cuid`。 |
| `--late_writer_rows_per_merge` | `0` | `table_active` 下每轮 merge scan 后、merge commit 前追加写入的尾部行数；要求 `* 2 <= rows_per_cuid`。0 表示关闭 late writer。 |
| `--update_percent` | `80` | `legacy` 下每轮 update 覆盖每个 CUID 前多少比例的 row。必须小于等于 100。 |
| `--update_merge_rounds` | `2` | 每个 active CUID 的 update + merge 轮数，必须大于 0。`table_active` 下所有 CUID 都是 active。 |
| `--lifecycle_active_cuid_percent` | `50` | `legacy` 下最后一段 CUID 被视为 active CUID 的比例。必须小于等于 100。 |
| `--lifecycle_concurrent_writer_percent` | `5` | `legacy` 下 active CUID 中 late writer 每轮写入的 row 比例。必须小于等于 100。 |
| `--writer_threads` | `32` | `legacy` 下并发 writer 线程数；`table_active` 下该字段会由 active table 参数推导。 |
| `--get_sample_interval` | `200` | update 阶段每隔多少行采样一次 point Get 和 Put 延迟。当前实现要求大于 0。 |
| `--report_interval_seconds` | `10` | `legacy` CUID 进度日志最小输出间隔；同时每完成 50 个 CUID 也会输出进度。 |

进度日志会随负载模型变化：`legacy` 仍按 CUID 输出；`table_active` 按 tableid 完成事件输出。table slot 完成一个 tableid 后会立刻领取下一个 tableid，不会等待其它 active tableid 完成，例如 `17/512 tableids done tableid=17 cuid=321-340 completed_cuids=329/10240`。

### 6.4 Scan 压力

| 参数 | 默认值 | 作用 |
| --- | --- | --- |
| `--scan_threads` | `0` | 并发 scan 线程数。0 表示不启动 scan。配额模式建议设为当前最大 active CUID 数，即 `active_table_count * writer_threads_per_table`。脚本默认按该公式推导。 |
| `--scan_interval_ms` | `2000` | 时间驱动 scan 模式下，每个 scan 线程两次扫描之间的间隔。`--scans_per_cuid > 0` 时不使用该间隔节流。 |
| `--scans_per_cuid` | `0` | 每个 CUID 至少执行的 scan 次数。0 表示使用旧的时间驱动 scan；大于 0 时要求 `--scan_threads > 0`。 |
| `--scan_range_rows` | `3000` | 每次随机 range scan 的最大行数。 |

### 6.5 RocksDB 配置

| 参数 | 默认值 | 作用 |
| --- | --- | --- |
| `--write_buffer_size` | `67108864` | RocksDB `write_buffer_size`。 |
| `--target_file_size_base` | `67108864` | RocksDB `target_file_size_base`。 |
| `--max_background_jobs` | `8` | RocksDB 后台 flush/compaction 任务线程上限。 |
| `--max_subcompactions` | `1` | 单个 compaction 可拆分出的 subcompaction 数量；调高后需要配合足够的 `max_background_jobs`。 |
| `--compact_after_write` | `false` | writer 完成后手动 compact delta CF，并统计耗时。 |
| `--l0_target_tables_per_partition` | `32` | Delta L0 partition 的目标 tableid 数量。 |
| `--l0_split_factor` | `2` | 触发 split 的倍数阈值；条件大致为 observed table 数量超过 `target * split_factor`。在 `table_count=512` 这类 table 较多的测试中，可设为 `1` 让分区更早拆细。 |
| `--l0_min_tables_to_split` | `16` | 触发 split 前要求观察到的最小 tableid 数量。 |
| `--l0_max_partition_count` | `256` | Delta L0 partition 最大分区数量。 |

### 6.6 消融开关

| 参数 | 默认值 | 作用 |
| --- | --- | --- |
| `--enable_partition` | 未覆盖 | 强制设置 `DeltaOptions::enable_l0_partition`。 |
| `--enable_l0_partition` | 未覆盖 | `--enable_partition` 的别名。 |
| `--enable_gdct` | 未覆盖 | 强制设置 `DeltaOptions::enable_gdct`。 |
| `--enable_gdct_delete_fast_path` / `--gdct_delete_fast_path` | 默认开启 | 控制 GDCT merge delete fast path；关闭后仍使用旧的 WAL/Memtable delete intercept 路径。 |
| `--enable_gdct_delete_fast_path_skip_duplicate_locks` / `--gdct_delete_fast_path_skip_duplicate_locks` | 默认开启 | 控制 fast path 命中同一 CUID 的后续 delete 是否跳过重复 row 级 `TryLock()`。 |

未设置覆盖参数时，开关由 `--mode` 决定。

## 7. 输出说明

每个 mode 输出一个 JSON object。`--mode=all` 和 `--mode=both` 会连续输出多个 JSON object，不会包成 JSON array；可以用 `jq -s` 收集：

```bash
jq -s . result.jsonl
```

主要字段：

| 字段 | 含义 |
| --- | --- |
| `mode` | 本次结果的 mode 名称。 |
| `workload_cf` | 本次 workload 实际写入和读取的 Column Family。`vanilla` 为 `default`，其它标准 mode 为 `delta`。 |
| `workload_model` | 本次 workload 调度模型。默认 `table_active` 表示按 active tableid 分批调度。 |
| `table_assignment` | CUID 到 tableid 的分配方式，标准新负载建议使用默认的 `contiguous`。 |
| `non_empty_table_count` / `completed_tables` | `table_active` 进度统计。`completed_tables` 表示已完成的非空 tableid 数；`legacy` 下通常为 0。 |
| `enable_partition` / `enable_gdct` / `enable_gdct_delete_fast_path` / `enable_gdct_delete_fast_path_skip_duplicate_locks` | 实际启用的开关。做覆盖实验时应以这些字段为准。 |
| `total_seconds` / `writer_seconds` | writer 阶段总耗时。 |
| `mode_wall_seconds` | 包含 open、writer、scan 退出、可选 compact、统计和 close 的整轮耗时。 |
| `manual_compact_seconds` | `compact_after_write=true` 时的手动 compact 耗时。 |
| `completed_cuids` / `merge_txns` / `logical_write_ops` | 完成的 CUID 数、merge 事务数、insert/update/delete 逻辑写操作总数。 |
| `cuid_per_sec` / `merge_txns_per_sec` / `insert_rows_per_sec` / `update_rows_per_sec` / `merge_delete_rows_per_sec` / `logical_write_ops_per_sec` | 基于 `writer_seconds` 计算的端到端吞吐量。 |
| `inserted_rows` | insert 阶段写入行数。 |
| `update_rows` | update 和 late writer 写入行数。 |
| `merge_delete_rows` | merge 阶段下发的 delete key 数。GDCT mode 中这些 delete 可能被 suppress 成 barrier。 |
| `gdct_delete_fast_path_rows` | 被 GDCT delete fast path 折叠的逻辑 delete 数量。 |
| `gdct_delete_fast_path_markers` / `gdct_delete_fast_path_cuids` | fast path 实际写入的 marker 数量和涉及的 CUID 数量。 |
| `gdct_delete_fast_path_skipped_locks` | fast path 命中同一 CUID 后跳过的重复 `TryLock()` 次数。 |
| `gdct_intercepted_delete_records` | 到达 WAL/Memtable delete intercept 路径的 delete record 数量；fast path 开启后应接近 marker 数量。 |
| `gdct_committed_barriers` | 成功发布到 GDCT 的 committed barrier 数量。 |
| `scan_threads` / `scans_per_cuid` / `scan_ops` / `scan_rows` | scan 配置、实际扫描次数和返回行数。`scans_per_cuid > 0` 时，`scan_ops` 预期至少为 `cuid_count * scans_per_cuid`。 |
| `get_samples` | update 阶段采样 Get 次数。 |
| `data_errors` | GDCT 抽样校验失败次数，应为 0。 |
| `*_p50_us` / `*_p95_us` / `*_p99_us` | insert/update put、merge txn、merge prescan、scan、get 的延迟分位。 |
| `estimate_live_data_size` | RocksDB 估计 live data size。 |
| `live_sst_bytes` | live SST 文件大小。 |
| `wal_bytes` | WAL 写入字节数。 |
| `compact_read_bytes` / `compact_write_bytes` | compaction 读写字节数。 |
| `flush_write_bytes` / `flush_time_micros` / `flush_count` | flush 写入字节、累计耗时和次数。 |
| `compaction_time_micros` / `compaction_count` | compaction 累计耗时和次数。 |
| `delta_l0_precompact` / `delta_l0_postcompact` | Delta L0 partition 统计，包括 partition 数、split 数、Get/Scan 的 L0 候选文件剪枝前后数量，以及各分区 L0 文件分布。`vanilla` 不使用 delta CF，通常显示为 unavailable。 |
| `gdct_*` | HotspotManager/GDCT 的运行期计数和内存占用。非 GDCT mode 通常为 0。 |

## 8. 常用场景

### 8.1 标准四组对比

```bash
./build/gdct_simulation_bench \
  --db_root=/tmp/gdct_simulation \
  --mode=all \
  --table_count=512 \
  --cuid_count=10000 \
  --rows_per_cuid=60000 \
  --active_table_count=4 \
  --writer_threads_per_table=8 \
  --update_rows_per_merge=5000 \
  --late_writer_rows_per_merge=0 \
  --update_merge_rounds=5 \
  --scan_threads=32 \
  --scan_interval_ms=500 \
  --scans_per_cuid=150 \
  --scan_range_rows=3000 \
  --get_sample_interval=256 \
  --value_size=64 \
  --max_background_jobs=8 \
  --max_subcompactions=8 \
  --l0_split_factor=1 \
  --compact_after_write=false \
  > result.jsonl \
  2> run.log
```

该命令会依次输出 `vanilla`、`partition`、`gdct_only`、`gdct` 四个结果。

### 8.2 单独测试 GDCT 不带 L0 partition

```bash
./build/gdct_simulation_bench \
  --db_root=/tmp/gdct_simulation \
  --mode=gdct_only \
  --cuid_count=1000 \
  --rows_per_cuid=10000 \
  --active_table_count=4 \
  --writer_threads_per_table=2 \
  --update_rows_per_merge=1000
```

### 8.3 用覆盖开关做临时验证

```bash
./build/gdct_simulation_bench \
  --db_root=/tmp/gdct_simulation \
  --mode=gdct \
  --enable_partition=false \
  --enable_gdct=true
```

这会以 `mode="gdct"` 的结果名运行，但实际开关是 `enable_partition=false`、`enable_gdct=true`。分析结果时以 JSON 中的开关字段为准。

### 8.4 保留 RocksDB LOG

```bash
./build/gdct_simulation_bench \
  --db_root=/tmp/gdct_simulation \
  --archive_log_dir=/tmp/gdct_logs \
  --mode=partition
```

运行结束后会复制类似 `partition.rocksdb.LOG` 的文件到 archive 目录。

## 9. 结果解读建议

1. 先确认 `data_errors == 0`。非 0 表示 GDCT 可见性抽样校验失败，性能数据不应直接使用。
2. 对比 `mode_wall_seconds` 或 `writer_seconds` 时，先确认 `workload_cf` 符合预期，再确保各 mode 的 `inserted_rows`、`update_rows`、`merge_delete_rows` 一致或差异符合预期。
3. 看 GDCT 效果时重点关注：
   - `merge_txn_*`：merge delete 事务耗时。
   - `merge_prescan_*`：merge 前 all-versions scan 耗时。
   - `compact_read_bytes` / `compact_write_bytes`：后台或手动 compaction I/O。
   - `live_sst_bytes` / `estimate_live_data_size`：最终空间占用。
   - `gdct_read_slow_path_checks`、`gdct_compaction_slow_path_checks`：GDCT 判定是否频繁走慢路径。
4. 开启 `scan_threads` 后，读写会互相影响，更接近混合负载；只看写入吞吐时可以先设为 0。
5. `compact_after_write=true` 会让结果包含一次最终全量 compact 的成本，适合观察空间回收和 compaction drop 行为；只比较在线写入和读放大收益时建议关闭。

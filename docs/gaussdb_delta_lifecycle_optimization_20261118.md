# GaussDB Delta 存储优化

## 已完成工作

改动只涉及 RocksDB。GaussDB 的事务调用、快照、保存点、WAL/XLOG 编码与恢复协议保持不变。

| 工作 | 当前实现 | 状态 |
|---|---|---|
| 批量消费与精确退役 | 整 CU 扫描时记录相交的 DATA SST；事务内最多暂存 32 段精确 `TxnDelete`，按原顺序写入一个 WriteBatch。纯 DATA SST 持久化 CU、offset、event 和写入序号目录。consume 提交并越过安全水位后按批验证覆盖：完整覆盖的文件零 DATA 重写摘除，部分覆盖的文件安装 extent mask，后续下沉跳过已死 DATA；目录缺失、复杂版本和缺口回退逐键精确校验。 | 已实现并回归 |
| 降低首次 flush 写入量 | 自然 flush 在编码前使用内存消费证明和已落盘 consume，跳过可安全淘汰的 DATA。必须落盘的密集 CU 使用 16 KiB 分组编码并复用现有 Zstd 字典。保持 64 MiB SST 目标和原文件数；键域与安装顺序允许时只移动相邻 CU 的窗口边界。没有按 CU 或删除范围切碎片 SST，也没有引入统一延迟 flush。 | 已实现并回归 |
| 提升并发写入能力 | 严格递增的单 CU Put 在事务子批计数时收集序列化偏移，供 memtable 成段追加复用。不同 CU 的批次能装进同一个 WAL 写组时继续并行追加，沿用原序号和可见性规则。写组恢复 RocksDB 原有规则，默认上限 1 MiB，显式配置仍生效。 | 已实现并回归 |
| 目录与生命周期元数据 | DATA/consume 角色、CU 目录、extent mask 和退役范围随 VersionEdit、flush、compaction、checkpoint、repair、reopen 与 XLOG redo 传播。未知状态、快照保护、事务非终态和 reader lease 存活时不做物理回收。 | 已实现并回归 |
| Index 与 CUDesc 读路径 | 沿用上一轮的点查和有界全版本扫描收敛，减少重复文件、块和可见性查找；本轮没有新增读路径语义。 | 已有 |

### 批量消费与精确退役

1. **整 CU 扫描预告。** 全版本迭代器识别对齐的整 CU 扫描边界后，记录当时相交的 DATA 文件。每列族最多保存 64 条预告。回收时优先验证这些文件，flush 也可用相邻 CU 的预告调整文件边界。预告本身只影响候选顺序和文件布局，覆盖仍由已提交的消费记录证明。相关实现见 [全版本迭代器](../utilities/transactions/gaussdb/utils/all_versions_iterator_impl.cc) 和 [退役作业](../db/db_impl/db_impl_compaction_flush.cc)。
2. **事务内暂存。** 关闭事务索引且符合条件的 Delta 删除，按列族、CU、连续 offset 和 event 规律归成精确段。最多缓存 32 段，每段最多 65,536 条。写缓冲 flush、保存点和对外暴露 WriteBatch 等边界会先按原调用顺序物化成现有 Delete 记录，提交和恢复继续使用原有事务标记。普通业务删除写入的空值版本仍按业务版本处理。相关实现见 [GaussDB 事务删除](../utilities/transactions/gaussdb/gaussdb_txn.cc) 和 [WriteBatch](../db/write_batch.cc)。
3. **DATA SST 目录。** 表属性 `rocksdb.delta.data.directory.v1` 保存实际写入的连续区间。每段携带首个完整 key、条目数和内部序号，仅合并相同 CU、event、序号且 offset 连续的记录。目录上限为 1,024 段，解码核对条目总数、文件键边界、排序和序号范围。旧文件、外部 SST、目录超限或无法证明完整覆盖的文件走原有逐键验证。相关实现见 [目录编码](../db/delta_data_directory.h) 和 [表构建器](../table/block_based/block_based_table_builder.cc)。
4. **验证和释放。** 退役作业固定已安装的 consume SST，按 CU、event 和 offset 合并覆盖区间，要求消费序号晚于 DATA，并同时通过安全水位、快照和事务终态检查。全死文件通过 VersionEdit 从当前版本摘除，读者持有的旧版本释放后再清理物理文件。部分覆盖时沿用基于回收比例的调度，必要时安装 extent mask，下沉时重新校验并跳过已死 DATA。相关实现见 [持久消费证明](../db/delta_persistent_reclaim.h)、[局部退役范围](../db/delta_retired_extents.h) 和 [退役作业](../db/db_impl/db_impl_compaction_flush.cc)。

### 降低首次 flush 的实际写出

- **编码前淘汰。** 自然 flush 先使用当前 flush 可证明的内存消费范围。纯 DATA 输出还会读取固定基准版本上的持久 consume。只有两侧序号范围可能相交，且快照检查器能稳定判断事务终态时才启用持久证明。覆盖普通 DATA 的有效消费必须精确匹配 key 和序号，期间的 I/O 错误交由原有作业状态处理。 [表构建及过滤](../db/builder.cc)
- **密集 CU 分组编码。** 适用的纯 DATA 输出使用 16 KiB 数据块目标，并复用 Zstd 字典和现有数据块格式。表构建器在 CU 边界切换块，仍使用现有压缩选择和读路径。子轨迹的块数从 274,288 个降到 66,240 个，DATA SST 均为 16 个。 [表构建器](../table/block_based/block_based_table_builder.cc)
- **相邻 CU 共置。** 先按现有 SST 目标和 CU 键序做窗口。两侧 CU 都有扫描预告时，在不超过目标大小三分之一的移动预算内尝试移动既有边界，并满足两侧的大小下限。规划保持窗口数与安装键序，flush 继续按原调度触发。 [flush 窗口规划](../db/flush_job.cc)

### COPY 解析复用与原写组规则

- **一次解析。** 统计事务子批数时认证严格递增的单列族、单 CU Put，并保存序列化 key/value 的偏移。当前适用范围为大于 256 KiB、至多 1 MiB 且至少 512 条记录。去掉 4 MiB 扩张后，256 KiB 的门槛允许两个符合条件的批次共享默认写组。事务尾部标记写入后仍检查描述符和事务包络，复杂输入走普通解析。 [子批计数](../utilities/transactions/gaussdb/gaussdb_txn_db.cc) · [事务写路径](../utilities/transactions/gaussdb/gaussdb_txn.cc)
- **并行追加。** 原有 WAL 写组负责分配序号和唤醒并行 memtable writer。各 writer 使用自己的 CU 上下文按已解析的偏移追加，沿用逐键校验和及事务发布顺序。一次追加结束时检查 memtable 调度，部分失败时同样检查已安装的前缀。默认分组上限为 1 MiB，小写入的原有增长规则和用户配置继续生效。 [写组规则](../db/write_thread.cc) · [memtable 追加](../db/write_batch.cc)

### 配套调度与日志

- **L0 DATA 下沉。** 动态层级计算考虑底层剩余容量和已进入 L0 的 DATA。无重叠文件可以按各自键范围判断元数据下沉，运行中的合并仍按保留范围做冲突检查。 [层级计算](../db/version_set.cc) · [合并选择](../db/compaction/compaction_picker_level.cc)
- **运行日志。** 成功的文件创建和删除明细、周期统计及事务内部成功路径日志按 DEBUG 级别生成。文件生命周期 listener 仍提供回放计量，失败事件继续按原路径报告。 [文件事件](../db/event_helpers.cc) · [日志级别](../logging/event_logger.cc)

## 当前测试情况

当前提交 `c7eaa9a` 采用 **1 MiB 默认写组上限**，已完成全量正确性回归及三轮完整性能回放。旧组合版和单项实验的数据继续作为机制归因记录。

### 当前 1 MiB 版本的三轮 FULL 回放

三轮采用同一 Release 构建、同一驱动源码、相同 64 并发参数和独立的新数据库目录。每轮均完成 896 万后台消费行及最终文件校验。历史基线只读取已有日志，取 `baseline-2`、`baseline-3`、`baseline-a` 和 `baseline-b` 四轮。四轮基线使用同一二进制，未加本轮三项候选，保留前期条件触发的 4 MiB 写组扩张。这是跨时段比较，差值包含写组策略变化和运行环境差异。

吞吐按总完成量除以各轮对应阶段的总耗时。存储字节和耗时取每轮均值，延迟比较取各轮分位值的中位数，字节量为十进制 MB。

| 指标 | 历史基线 4 轮 | 当前第 1 轮 | 当前第 2 轮 | 当前第 3 轮 | 当前汇总 | 变化 |
|---|---:|---:|---:|---:|---:|---:|
| Setup（万行/秒） | 41.17 | 55.06 | 45.61 | 49.48 | 49.75 | **+20.8%** |
| COPY（万行/秒） | 88.31 | 149.67 | 146.80 | 106.08 | 130.89 | **+48.2%** |
| 建主键（万行/秒） | 77.13 | 87.11 | 66.17 | 92.72 | 80.26 | +4.1% |
| Insert（万事务/秒） | 32.28 | 33.68 | 33.16 | 28.42 | 31.57 | −2.2% |
| Delete（万事务/秒） | 10.31 | 9.92 | 10.38 | 10.66 | 10.31 | 持平 |
| 首次 DATA flush（MB） | 2,481.63 | 2,344.02 | 2,383.22 | 2,356.67 | 2,361.30 | **−4.8%** |
| DATA compaction（MB） | 155.17 | 199.71 | 200.16 | 58.81 | 152.89 | −1.5% |
| Delta 总 SST 写出（MB） | 2,636.82 | 2,543.73 | 2,583.40 | 2,415.50 | 2,514.21 | −4.6% |
| Delta SST 峰值实占（MB） | 2,479.82 | 2,383.92 | 2,391.04 | 2,216.27 | 2,330.41 | −6.0% |
| 前台（s） | 141.38 | 127.42 | 134.59 | 135.87 | 132.63 | −6.2% |
| 排空（s） | 31.90 | 32.58 | 34.46 | 12.92 | 26.65 | −16.4% |
| 前台至排空（s） | 173.28 | 160.01 | 169.05 | 148.79 | 159.28 | −8.1% |

| 延迟指标 | 历史基线四轮中位值 P50 / P95 / P99 | 当前三轮中位值 P50 / P95 / P99 |
|---|---:|---:|
| COPY 单批 | 40.35 / 59.57 / 426.00 ms | 41.33 / 59.99 / 285.10 ms |
| 建主键逐行 | 36 / 50 / 69 µs | 34 / 47 / 65 µs |
| Insert 单笔 | 149.5 / 206.5 / 260 µs | 148 / 212 / 241 µs |
| Delete 单笔 | 82.5 / 2,441 / 3,430 µs | 78 / 2,293 / 3,336 µs |

| 回收指标（各轮分位值的中位数） | 历史基线 P50 / P95 | 当前 P50 / P95 |
|---|---:|---:|
| 消费提交至采样安全水位 | 27.82 / 39.37 s | 26.96 / 42.61 s |
| 采样安全水位至物理释放 | 4.38 / 8.17 s | 5.52 / 5.52 s |
| 消费提交至物理释放 | 23.27 / 28.70 s | 21.19 / 21.36 s |

当前每轮仅 2–3 个文件符合完整回收时延统计口径，且三轮目录直接证明字节均为零。平均退役读块量为 1,324.18 MB（−5.1%），证明 CPU 为 22.79 s（−18.7%）。安全水位和物理释放分位值受文件样本和采样时刻影响。

Setup 和首次 flush 减量在三轮均出现，COPY P99 为 79、412、285 ms。前两轮仍各有约 200 MB 的 Delta 大合并，第三轮 DATA compaction 合计约 59 MB。四轮基线中有一轮排空 80.52 s。仅与最初两轮基线对照时，Setup **+20.7%**、Insert 和 Delete 基本持平、首次 DATA flush **−5.5%**、前台至排空 **+0.7%**。完整排空收益对基线选择敏感。

原始回放、阶段统计、设备采样、构建与哈希记录位于 `bench_logs/gaussdb-delta-default-group-full-20261120/`。其中 `summary.jsonl` 保存逐轮统计，`comparison.tsv` 同时列出四轮和前两轮基线口径，`compare.py` 可重新生成对照。

### 正确性与恢复

提交 `c7eaa9a` 的 1 MiB 版本已完成 Debug CTest 全集。共发现 12,142 个用例，**12,084 个启用用例全部通过**，58 个既有禁用用例跳过，耗时 1,302.51 s。执行命令为 `ctest --test-dir "$build" -j 28 --output-on-failure`，其中 `$build` 为启用 `WITH_TESTS` 和 `WITH_ALL_TESTS` 的完整 Debug 构建。构建、用例清单、原始输出和 JUnit 结果位于 `bench_logs/gaussdb-delta-full-validation-20261120/`。

定向回归另外覆盖了 324 个用例和一次独立进程崩溃重开验证，写组边界用例重复运行 15 次。定向日志目录为 `bench_logs/gaussdb-delta-cu-candidates-20261120/`。

| 当前版本用例 | 结果 | 日志 |
|---|---|---|
| 默认写组边界 | 15 次重复通过。两个不同 CU 的批次在上限内同组并行，合计超出上限时各自成组。两种情况均复用解析结果并校验提交后的数据。 | `default-group-focused.log` |
| Delta CU 回归 | 137 个通过，覆盖原生与 GaussDB 快照、同键多版本、保存点、整文件摘除、局部范围和 flush 后重开。 | `default-group-delta.log` |
| DBWrite、WriteBatch | 37 和 24 个通过，WriteBatch 另有 2 个既有禁用用例。 | `default-group-db-write.log`、`default-group-write-batch.log` |
| DBBasic 定向用例 | 5 个通过，覆盖 DATA flush 压缩、子批计数与恢复、共享块缓存和 GaussDB 原生键路径。 | `default-group-gaussdb-basic.log` |
| CacheEntryRoleStats | 1 个通过，覆盖 INFO 与 DEBUG 下周期统计扫描。 | `default-group-cache-stats.log` |
| CompactionPicker、EventLogger | 118 和 2 个通过，覆盖合并选取和事件日志级别。 | `default-group-compaction-picker.log`、`default-group-event-logger.log` |
| 退役后崩溃重开 | 整文件退役后写入并同步较新的 WAL 版本，进程收到 SIGKILL。重开后已退役版本保持不可见，新版本和未消费 CU 正确，SST 校验通过。 | `default-group-crash-reopen.log` |

### 复现与原始日志

从当前源码构建和运行定向回归。以下命令使用 Linux 下的 C++ 编译器、CMake、Ninja 和 LZ4、Zstd、liburing 开发库。构建目录可以改到工作树外。

```bash
cmake -S . -B /tmp/delta-regression -G Ninja \
  -DCMAKE_BUILD_TYPE=Debug -DPORTABLE=ON -DROCKSDB_BUILD_SHARED=OFF \
  -DWITH_TESTS=ON -DWITH_LZ4=ON -DWITH_ZSTD=ON -DWITH_LIBURING=ON
cmake --build /tmp/delta-regression --parallel \
  --target delta_cu_rep_test db_write_test write_batch_test \
  db_basic_test db_block_cache_test compaction_picker_test event_logger_test
/tmp/delta-regression/delta_cu_rep_test \
  --gtest_filter='*GaussdbCopyGroupingUsesDefaultWriteGroupLimit' --gtest_repeat=15
for suite in delta_cu_rep_test db_write_test write_batch_test \
    compaction_picker_test event_logger_test; do
  /tmp/delta-regression/"$suite"
done
/tmp/delta-regression/db_basic_test \
  --gtest_filter='*Gaussdb*:*OrderedBatchDifferential*:*DeltaCuDataFlushCompression'
/tmp/delta-regression/db_block_cache_test --gtest_filter='*CacheEntryRoleStats'
```

构建当前版本的回放程序，以独立目录保存 FULL 轨迹与采样。脚本中的固定参数为 384 个 COPY CU、每个工作线程 200,000 笔 Insert 和 73,728 笔 Delete 阶段事务。

```bash
delta_replay=$(mktemp -d /tmp/delta-replay.XXXXXX)
cmake -S . -B "$delta_replay/build" -G Ninja \
  -DCMAKE_BUILD_TYPE=Release -DPORTABLE=ON -DROCKSDB_BUILD_SHARED=OFF \
  -DWITH_TESTS=OFF -DWITH_TOOLS=OFF -DWITH_BENCHMARK_TOOLS=OFF \
  -DWITH_LZ4=ON -DWITH_ZSTD=ON -DWITH_LIBURING=ON
cmake --build "$delta_replay/build" --target rocksdb --parallel
c++ -std=c++20 -O3 -DNDEBUG -fno-rtti -pthread \
  -DOS_LINUX -DROCKSDB_PLATFORM_POSIX -DROCKSDB_LIB_IO_POSIX -Iinclude -I. \
  tools/gaussdb_delta_retirement_replay.cc "$delta_replay/build/librocksdb.a" \
  -llz4 -lzstd -luring -ldl -o "$delta_replay/replay-current"
bash tools/gaussdb_delta_retirement_pairs.sh \
  "$delta_replay" "$delta_replay/results" FULL current:current-1
python3 tools/gaussdb_delta_retirement_summary.py "$delta_replay/results/current-1.log"
```

原版普通 LSM 和 GDCT 的历史对照见同目录的三表优化报告。早期组合版、单项候选与集中／稀疏消费实验的原始日志和构建补丁位于 `bench_logs/gaussdb-delta-cu-candidates-20261120/`。历次文档可在 Git 历史中查阅。

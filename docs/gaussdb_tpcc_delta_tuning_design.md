# GaussDB TPC-C 风格负载与 RocksDB Delta 调优设计

本轮建议用 **stock 每 4 条提交、history 每 16 个条件合并** 作为现场对照的首选。可接受更长的事务尾延迟时，再测试 stock 每 8 条提交。保留现有 Delta 退役与 Index、CUDesc 加速，并从现场统计确认 order_line 位图命中。结果和复跑入口见[第二轮实测](#第二轮实测)和[第三轮实测](#第三轮实测)。

## 目标和修改范围

在保留原业务负载的条件下，降低 RocksDB 前台耗时、CPU 和写放大，再单独评估 SQL 与 merge 调度能给整条链路带来的收益。当前本地对照从 `stage4` 的 `6559f29` 开始。原负载的形态以 [GaussDB reference 的测试配置](../../gaussdb-read-reference/test/config.json) 和生成器为准。

可以修改 RocksDB 源码、配置、模拟器以及 reference 中的 `test/` 负载文件。GaussDB reference 的实现源码只读。原始测试输入先冻结，调优版另存或通过明确的选项生成，确保原负载随时可复跑。比较生成脚本和实际历史 SQL 时分别标注。已保存的 `client_0` 样本与用当前生成器重建的 history 命中率不同，两者都要保留已有语义。

## 影响调优顺序的事实

- CLSM 业务 UPDATE 和 DELETE 会写带操作类型的 Delta 版本。批量 DELETE 可以写位图版本。GaussDB merge 才会对已消费的旧记录发出精确 `TxnDelete`。业务影响行数、Delta Put 数和 consume 数分别计量。见 [业务删除](../../gaussdb-read-reference/access/cstore/cstore_htap_am_delete.cpp#L660) 和 [merge 清理](../../gaussdb-read-reference/access/cstore/cstore_htap_buffer_automerge.cpp#L124)。
- `copy_records` 按 RocksDB 收到的 WriteBatch 判定。SQL 文本大小、SQL 行数和事务数不足以推断命中率。现有路径对记录数、字节、CF、CU、方向、子批和事务封装均有限制。见 [批次识别](../utilities/transactions/gaussdb/gaussdb_txn_db.cc#L167) 和 [memtable 插入](../db/write_batch.cc#L3659)。
- CU 读预告影响 flush 窗口和退役候选优先级。新 consume 文件和安全水位已经能推动后台工作。这个链路应从实际 merge 的输出评估。见 [消耗文件安装](../db/db_impl/db_impl_compaction_flush.cc#L4613) 和 [回收判定](../db/builder.cc#L404)。
- 原报告中的 SQL 计划和 checkpoint 事故用于定位优先级。现有本地模拟器执行 RocksDB 事务和存储路径，GaussDB 规划、执行器、PGPROC 和线上 CVW 仍需真实环境验证。
- 报告把业务删除与 merge consume 计成同一种操作，也把行数与语句数相加了。用 reference 生成器复算，默认每客户端每批写、删各有 2,403 条语句，500 客户端各 1,201,500 条。主要重复开销来自短事务和读定位，merge 另计。报告建议为 history 建普通索引，但当前 CLSM 建索引路径限制表只支持主索引。见 [索引限制](../../gaussdb-read-reference/access/cbtree/cbtree.cpp#L45)。

## 第一轮建立对照

1. 用 [负载生成器](../tools/gaussdb_tpcc_workload.py) 生成带种子、输入摘要和阶段计数的 SQL 与存储轨迹。冒烟使用 1 个仓库、4 个客户端、每客户端 1 批、`order_batch=200`。主基准保留 reference 的 100 仓配置，使用 64 条客户端轨迹和 64 个同时运行的原生客户端。限流对照使用同一批轨迹、键域和事务边界。
2. 用 [完整存储模拟器](../tools/gaussdb_tpcc_storage_simulator.cc) 覆盖 COPY、建索引、业务写删、查询、排空和重开。它默认在业务写删前运行基础数据 merge。主性能归因使用 [RocksDB 直连回放](../tools/gaussdb_tpcc_delete_bench.cc)，事务直接走 GaussdbTxn，采用本地 WAL，绕开 SQL 执行器和模拟 XLOG 同步。在主回放中单独追加真实的 Delta API consume；用 [Delta 生命周期压力测试](../tools/delta_lifecycle_stress.cc) 补充长快照和重启。
3. 首先冻结基线二进制、有效 OPTIONS、输入与执行命令。每轮使用新目录，同一次比较使用相同构建配置与落盘协议。候选先做短跑，保留项至少做三组交错 A/B，每组输出前台和后台数据，并保留原始日志及复跑命令。

## 候选与顺序

| 顺序 | 实验 | 选择依据 |
| --- | --- | --- |
| 1 | 校验负载 runner，记录成功／失败事务、受影响行和查询结果。以同一轨迹比较并发与写组配置。必要时为模拟器补独立限流。 | 确认有效工作量相同，找出吞吐拐点、写等待和 P99 的关系。 |
| 2 | 采集短事务的写批记录数、字节、CF 分布和热点分布。在 profile 指向的 WAL、CSN 发布、写组等待或 memtable 中选一处做最小改动。 | 优先减少原负载耗时占比最高的工作。热点 stock 的重复更新和原 autocommit 作为对照保留。 |
| 3 | 采样满足其它条件、只差字节门槛的 COPY 批次。只有出现足够候选批才对照 64、128 和 256 KiB。并行 flush 依据真实输入、可并行窗口和 CPU 余量单独比较。 | 同时观察命中数、COPY 吞吐、CPU、写停顿和 P99，避免用提高命中率代替收益。 |
| 4 | 依次比较内存相遇、DATA 先落盘后安装 consume、覆盖不完整及旧快照阻挡。优先调真实 merge 提交至 flush 的相对时序和后台预算。证明成本占主导时，再按已提交 consume 的覆盖缩小候选。 | 量化首次 DATA flush、总 SST 写出、证明读块量和释放延迟，区分前台与排空。 |
| 5 | 单独比较 history 按键集批量删除，以及 stock-level 先去重商品键再做精确主键探测。 | 保存匹配数、最终行集和查询结果。集合删除改变事务边界，单独报告。真实计划收益由 GaussDB 验证。 |

## 保留条件

- 原负载 A/B 固定 SQL、数据、提交边界和工作量。统计各阶段吞吐、P50/P95/P99、进程 CPU、峰值内存、WAL 和 SST 字节、stall、排空及物理释放。SQL 调优轨迹和存储机制实验各自与对应对照比较。
- 每项验证结果、受影响行数、回滚、快照和重开。涉及写批还需覆盖重复 key、混 CF、保存点及 WAL/XLOG 重放。涉及回收还需覆盖乱序、部分覆盖、未提交 consume、长快照和重启。
- Delta 读取沿用直接查询 CSNLOG 的 baseline 路径。回收保留现有的终态、版本和快照证明。最终上线验证覆盖写 VW、计算 VW 和 `clsm_cvw_flushread`。
- 保留在重复对照中呈现稳定收益且符合延迟、内存和正确性要求的改动。其余候选记录测量结果和取舍。最终交付可复跑的输入配置、命令、日志摘要、保留补丁及实际 GaussDB 待验证项。

## 第一轮复跑命令

Release 构建启用 `WITH_BENCHMARK_TOOLS`、LZ4 和 ZSTD，使用 `gaussdb_tpcc_storage_simulator` 与 `gaussdb_tpcc_delete_bench`。先在仓库根目录生成 1 仓 4 客户端的冻结样本。以下命令中的 `run_dir` 应指向新建的结果目录，`build_dir` 应指向包含两个 Release 二进制的目录。

```sh
cmake -S . -B "$build_dir" -G Ninja -DCMAKE_BUILD_TYPE=Release \
  -DROCKSDB_BUILD_SHARED=OFF -DWITH_BENCHMARK_TOOLS=ON \
  -DWITH_LZ4=ON -DWITH_ZSTD=ON -DWITH_TOOLS=OFF -DWITH_CORE_TOOLS=OFF
cmake --build "$build_dir" --target gaussdb_tpcc_storage_simulator \
  gaussdb_tpcc_delete_bench gaussdb_bulk_load_simulator delta_lifecycle_stress
PYTHONDONTWRITEBYTECODE=1 TZ=UTC python3 tools/gaussdb_tpcc_workload.py \
  --output "$run_dir/input" --warehouses 1 --clients 4 \
  --batches 1 --order-batch 200 --seed 20261106 --base-csv
PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=tools TZ=UTC python3 -c \
  'from gaussdb_tpcc_delete_plan import build; import sys; build(sys.argv[1], sys.argv[2])' \
  "$run_dir/input" "$run_dir/delete-plan.json"
"$build_dir/gaussdb_tpcc_storage_simulator" \
  --profile="$run_dir/input" --root="$run_dir/storage-c4" \
  --buckets=4 --max-concurrent=4 --query-repeats=1 --verify_index
"$build_dir/gaussdb_tpcc_delete_bench" \
  --plan="$run_dir/delete-plan.json" --db="$run_dir/retire-after-flush" \
  --persist-seed --cleanup --cleanup-after-drain
"$build_dir/gaussdb_tpcc_delete_bench" \
  --plan="$run_dir/delete-plan.json" --db="$run_dir/retire-before-flush" \
  --persist-seed --cleanup
```

存储模拟器的 `--max-concurrent` 只限制同时执行的轨迹流，保留原客户端数、键域和每个客户端的语句顺序。阶段日志中的 `commit_worker_seconds` 累加各事务在提交路径花费的时间，包含相互等待。`xlog_sync_seconds` 累加模拟 XLOG 日志在锁内 flush 与 fsync 的时间。删除回放使用本地 WAL 且每笔提交不强制同步，适合归因引擎内部成本，两种工具的 TPS 各用自己的对照。

第一轮退役实验用同一删除轨迹交错跑三对。提前 cleanup 的排空端到端耗时分别下降 5.81%、2.85%、8.55%，测量段 Delta flush 字节均下降 1.08%，全程 SST 字节均下降 0.13%。六轮重开的逻辑摘要一致。这个对照包含移除一次显式排空的收益，前台吞吐波动较大，应继续以更大规模和真实 GaussDB merge 时序验证。

## 64 客户端直连负载

下列命令在计时前生成 SQL、解析谓词并构建 RocksDB 初始夹具。回放保持 153,792 个 autocommit 事务、300,358 个业务命中行和每客户端的操作顺序。Index、Delta 和 CUDesc 都调用真实 RocksDB 接口。夹具保留访问到的索引键域和 orders 前缀内的候选，容量、列值编码和路由采用本地投影。直连测试只有一个 DB 的写队列，宿主进程的 CPU 亲和范围有 20 个物理核心、40 个逻辑 CPU。吞吐和并发拐点应在真实的多 bucket 环境复核。

```sh
PYTHONDONTWRITEBYTECODE=1 TZ=UTC python3 tools/gaussdb_tpcc_delete_plan.py \
  --out="$run_dir/native-c64" --clients=64 --warehouses=100 \
  --batches=1 --order-batch=200
"$build_dir/gaussdb_tpcc_delete_bench" \
  --plan="$run_dir/native-c64/plan.json" --db="$run_dir/native-c64-base" \
  --persist-seed --cleanup --reference-transactions --active-clients=64
```

短事务占主基准的大部分。stock 每客户端 2,000 次点更新，占全部事务的 83.2%。history 有 12,800 个删除谓词，其中 5,958 个命中、6,842 个落空；两种情况仍要扫描。64 个 order_line 删除覆盖 128,000 行，只有在 GaussDB 把一批同 CU 删除编码成位图时，才会产生明显的记录量差异。原报告的阈值和宽表判断需要现场确认。

未修改的直连二进制以 64 并发跑到 22,764 事务/秒，Delta 迭代器推进约 2.00 亿次，写停顿为 0。参考事务 API 和指标补齐后，CPU 采样包含前台、排空和校验，`WriteThread::AwaitState` 占 8.38%，`DBIter::FindNextUserEntryInternal` 与 `DBIter::Next` 合计占 12.39%。第一轮完整模拟中的同步 XLOG 在 4 并发写阶段占 96.4%，删阶段占 92.4%。保留完整模拟用于阶段和持久化校验，直连数据用于调 RocksDB。

## 让负载用到已有优化

**Stock 小事务提交。** 原 SQL 的 stock 键域按客户端切分，同一客户端保留原有 2,000 条语句的顺序。实验每 4 或 8 条连续的 stock 主键 UPDATE 外包一个显式事务，命中行、更新式和行级 Delta 写入数保持一致。对照按每秒完成的业务语句比较，事务 P99 单列。可见性与失败回滚粒度都随事务边界改变，因此这个选项用于允许小批提交的压力场景。

```sh
ref=/home/cky/gaussdb-read-reference/test
python3 "$ref/group_stock_transactions.py" \
  --input "$run_dir/native-c64/reference/workload" \
  --output "$run_dir/native-c64/stock8-sql" --statements 8
"$build_dir/gaussdb_tpcc_delete_bench" \
  --plan="$run_dir/native-c64/plan.json" --db="$run_dir/stock8" \
  --persist-seed --cleanup --reference-transactions --stock-statements-per-txn=8
```

现场可用 `TPCC_WORKLOAD_ROOT` 指向生成的独立目录，`TPCC_MAX_CONCURRENT=64` 设置写、删阶段的最大活跃会话。配置中的总客户端数应与输入目录匹配。A/B 前恢复同一份数据库快照并核对 SQL，两个阶段的 runner 都会把 SQL 错误或客户端异常计入失败。保留原测试默认配置及生成 SQL。

**批量 DELETE 与实际 merge。** `--compact-order-line-deletes` 使用 CU 位图的本地投影。单个 SQL 语句的删行数、索引删除和预期结果相同，业务 Delta 记录从每行一条压缩为每 CU 一条。真实 merge 调度可以用 `run_all.sh --merge-after-dml` 单列阶段。在 GaussDB 中用每表返回的 `merged_cus` 核实实际工作，再看对应的 Delta consume、flush 字节和物理释放。回放中的 `--cleanup-after-drain` 切换为先落盘再发 consume。

**COPY 装配。** 先把同一 CU 的纯 Delta Put 保持在同一个有序 WriteBatch。当前入口需要至少 512 条记录、超过 256 KiB 且不超过 1 MiB，并要求单 CF、同 CU、递增、单子批，以及未到 prepare 的纯 Put 封装。测试用已有压力工具在 64 并发固定 128,000 行和 64 次提交，仅切换每 256 行和每 2,000 行向引擎提交写缓冲。大批次满足入口形态，小批次验证拆分后的成本。真实 COPY 的序列化宽度、CU 边界和命中率仍需采样。

```sh
"$build_dir/delta_lifecycle_stress" \
  --clients=64 --cus=64 --tx-per-cu=1 --rows-per-tx=2000 \
  --payload=128 --index-every=0 --flush-rows=2000 \
  --merge-delay-ms=5000 --merge-threads=4 --write-buffer-mb=256
```

## 三组交错复跑

下表是 64 个活跃客户端的中位数。行数和语句数固定。前台 P99 按实际事务计，组内语句要等整组提交。CPU 是删改阶段进程 CPU 秒，WAL 和 SST 为程序统计的写入量，WAL 从准备夹具后开始计。所有列中的方案均使用原版 RocksDB。

| 方案 | 业务语句/秒 | 提交数 | 事务 P99 | 前台 CPU 秒 | 至排空秒数 | 测量段 WAL | 峰值内存 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 原 autocommit、逐行 DELETE | 22,088 | 153,792 | 11.37 ms | 144.68 | 9.91 | 52.26 MB | 955 MiB |
| 每 4 条 stock UPDATE 提交 | 28,191 | 57,792 | 16.66 ms | 127.20 | 8.27 | 49.63 MB | 953 MiB |
| 每 8 条 stock UPDATE 提交 | 29,568 | 41,792 | 18.89 ms | 124.63 | 7.91 | 49.20 MB | 954 MiB |
| 每 8 条 stock UPDATE 提交，order_line 用位图 | 37,226 | 41,792 | 17.75 ms | 105.16 | 6.76 | 39.48 MB | 930 MiB |

原负载事务 P50/P95 为 1.65/7.16 ms，每 4 条、每 8 条、8 条加位图依次为 3.57/8.91、5.77/10.94、3.70/10.94 ms。四组均无写停顿。前三组全程 SST 为 118.07 MB，位图组合为 117.37 MB。

每 8 条 stock 更新提交的三轮吞吐分别提高 35.47%、33.65%、35.51%，前台 CPU 下降约 14%，写停顿始终为零。它减少 112,000 次提交和重复的准备、发布、等待，仍写入 300,358 条逻辑 Delta 记录。每 4 条提交的 stock 事务 P99 约 4.19 ms，适合比 8 条一组更紧的 stock 延迟预算。每 32 条的初筛总事务 P99 达 63.9 ms，撤回该档。

位图组合在三轮分别提高 65.95%、79.84%、68.53% 语句吞吐，排空耗时下降 30.78%、36.06%、30.67%。128,000 条 order_line 行版本缩成 64 个位图，单表删除 P99 从中位数 560 ms 降到 92 ms，组合的测量段 WAL 少约 24.5%。全程 SST 只少约 0.6%，因为其他表和初始夹具仍占大部分写出。这个速度上限依赖实际 GaussDB 选中位图路径。

所有 15 轮均重开通过，索引保留 283,539 条可见记录，consume 后可见 Delta 记录为零，逻辑摘要为 `4678393511126520147`。提前 consume 与先 flush 后 consume 在 64 客户端样本的 Delta flush 均为 16,225,255 字节，排空差异未稳定。保留显式 merge 测量入口，保留现场既有 merge 时机作为默认。

同一 64 条原轨迹只放开 32 条同时运行，三轮语句吞吐提高 87%–90%，CPU 下降约 35%，P99 下降 35%–38%，测量段 WAL 增长约 3%–4%。这个拐点来自本机 20 个物理核心与单 DB 写队列。默认回放仍用 64，并发上限在实际 bucket 拓扑上重新扫描。

COPY 形态的三对回放都完成 128,000 行写入、逐 CU consume、checkpoint 和重开。2,000 行一批使前台写入耗时分别减少 18.3%、22.0%、14.9%，显式写缓冲提交从 448 次降到 64 次，小批对照每个事务还提交一次尾部。大批峰值内存约 73 MiB，小批约 52 MiB；合并、排空和重开合计未稳定改善。保留实际 COPY 批次满足引擎入口的建议，现阶段延用引擎字节门槛、刷盘预算和小事务写法。

## RocksDB 内部取舍

保留已加载 Delta DATA 块内推进时的 `value_prepared`。成功推进仍在同一已解码数据块，迭代器包装层可以直接转发值可用标记，省掉多层重复 `PrepareValue`。正常查找、跨块和数据异常仍沿用原路径。三组 64 并发原轨迹 A/B，吞吐提高 3.32%、2.01%、1.05%，CPU 下降 3.70%、0.98%、2.99%，总事务 P99 下降 13.45%、14.79%、5.59%。SST 字节相同，峰值内存中位数从 955 MiB 到 957 MiB。排空耗时有波动。见 [迭代器契约](../table/internal_iterator.h) 和 [标记传递](../table/iterator_wrapper.h)。

保留原写线程等待和写组上限。将 yield 设为零的三轮吞吐下降 3.54%–5.63%。缩短初始自旋后 CPU 降低约 5%–8%，吞吐仍下降 3.31%–4.62%，排空也慢。32 KiB 写组上限及 Delta SkipList 的初筛收益幅度较小，现阶段延用原配置。Delta 读版本的 CSNLOG 路径沿用当前基线。

保留的引擎补丁与 stock8 位图组合再跑一轮，完成 37,074 条业务语句/秒，P99 为 16.67 ms，至排空 6.72 秒。组合速度与原版引擎三轮中位数接近。两项收益分别使用自己的对照。

## 正确性与恢复

- 原形态的 4 客户端完整存储基准跑通 COPY、建索引、写删、查询、排空和重开。校验 18,518 个发生变化的行和 570,751 个索引项。模拟器索引审计使用全序迭代与原子计数，确保并发建索引及 KVPack 下的统计一致。
- 64 客户端的分组 SQL 在写、删两阶段共检查 128 个文件。去掉实验插入的事务边界后与冻结源文件逐字节相同。原负载、stock4、stock8 及 stock8 位图组合，从 WAL 同步后直接退出的状态均能恢复。首次故障试验少了恰好 245,004 条初始 Delta 记录。普通 flush 持久化了 SST，但夹具没有做 GaussDB CSNLOG checkpoint。补齐夹具 checkpoint 后，四轮的未落盘业务版本和初始行全部恢复，摘要匹配。普通组和位图组分别与各自的记录形态校验。
- 4 bucket 的保留补丁回归通过重复键、保存点、准备后回滚、旧快照跨 merge 和 compaction、secondary catch-up、prepared restart 和模拟 XLOG redo。COPY 形态六轮校验无错误。测试脚本的限流、merge 顺序与 SQL 或子进程错误传播也已用独立夹具验证。

```sh
bench="$build_dir/gaussdb_tpcc_delete_bench"
plan="$run_dir/native-c64/plan.json"
"$bench" --plan="$plan" --db="$run_dir/stock8-wal" --persist-seed \
  --reference-transactions --stock-statements-per-txn=8 --exit-before-drain
"$bench" --plan="$plan" --db="$run_dir/stock8-wal" \
  --reference-transactions --stock-statements-per-txn=8 --recover-wal
"$build_dir/gaussdb_bulk_load_simulator" --root="$run_dir/recovery" \
  --buckets=4 --threads=8 --rows=512 --batch_rows=64
```

## SQL 实验与现场验收

- **Stock-level** 用 order_line 先去重商品键，再用 stock 复合主键探测。冻结 CSV 上原式和改写均为 11；保留重复商品和 NULL 商品键后仍为 11；district 缺失时均返回 0。检查真实 GaussDB 的 `EXPLAIN ANALYZE` 是否从 stock 大扫描转成基于小键集的探测。
- **History** 允许按批提交时，把已有谓词放入同会话临时键表，使用一条集合删除。SQLite 固定快照验证了 12,800 个谓词，两式均删除 5,958 行且剩余行集完全相同。真实引擎需要确认目标表扫描次数、锁、分布式重分布和事务失败粒度。两项均在 [SQL 实验](../../gaussdb-read-reference/test/tpcc_tuning_experiments.sql)。
- **定位真实时间**。直连逐表计数显示 history 占约 99% 的 Delta `Next`，虽只占 8.3% 的语句。现场分别记录 stock 提交和写组等待、history 的扫描行数、订单删除每 CU 位图命中，以及基于同一工作量的前台和后台耗时。报告中的 checkpoint 等待现象在真实 GaussDB 上复核。
- **验证真实持久化和可见性**。在实际部署的多 bucket、写 VW、计算 VW 以及 `clsm_cvw_flushread` 跑同一输入，覆盖快照并发、显式回滚、XLOG 重放和重开。对比逐条提交与候选小批提交时分别记录事务 P99、完成语句、命中行和版本可见性。

## 采用建议

现场先用原 SQL 量出现有位图和 COPY 命中率。允许改变 stock 提交粒度时默认从 4 条试起，P99 预算允许再切到 8 条。现有 order_line 大范围语句保留，核实它是否自然进入位图路径。使用单列 merge 阶段观察真实 consume 和释放时延。RocksDB 侧只保留 DATA 块内前进的值状态改动，保持原生命周期和 CSN 可见性约束。

## 第二轮迭代设计

冻结上一轮引擎补丁、100 仓和 64 条客户端轨迹。优先减少无主索引的 history 点删除产生的重复扫描。对照保留原逐条删除，候选将同一客户端、同一仓和区的连续谓词合并成有界的集合删除，每批在相同快照下扫描一次，保留每个原条件中顾客与时间戳的对应关系。生成独立 SQL 工作目录，保留分布键等值条件和日期字面量，现场用实际计划核实是否仍可裁剪时间分区。

本地回放用同一组预置记录和命中行，分别统计原谓词数、实际 SQL 批次数、扫描推进、提交数和事务延迟。以同一个 stock 提交档位隔离 history 的收益，最后复测是否与 order_line 位图组合相容。用冻结 SQL 校验重复条件、命中和落空、剩余行集，并对采用项做三组交错 A/B、检查点后直接退出和 WAL 恢复。GaussDB 源码保持只读。

约简 history 工作量后重新对原轨迹和组合轨迹采样。根据实际热点选择一个独立的引擎候选。沿用当前 CSNLOG 可见性和已证明的退役约束。保留候选前按同一工作量跑三组交错 A/B 和相关正确性回归。若热点改动在吞吐、尾延迟或恢复上达不到保留标准，记录测量并撤回改动。

## 第二轮实测

### 合并 history 的扫描

原始 `history` 表没有主索引。旧 SQL 为每个 `(仓, 区, 顾客, 日期)` 谓词发一次 DELETE，其中超过半数没有命中。冻结负载的 64 个客户端各发 200 个谓词，同一客户端在一段 history 删除中使用同一仓、区。可选生成器每 16 或 32 个条件发一条 DELETE，保留仓、区等值条件和顾客与日期的精确配对。额外保留日期字面量集合，便于检查分区表的裁剪。冻结测试的配置为 `partition=false`。[生成器](../../gaussdb-read-reference/test/group_history_deletes.py)

用两种 RocksDB 游标复跑。第一组沿用前一轮的按 CU 游标，第二组按 reference 的 `DeltaRelMvccScanBegin` 在本地单 bucket 上为整个 relation 设置上下界。两个模型都保留 CUDesc 读取及 Delta 真实迭代。用同一 RocksDB 补丁和 stock4 参数，共完成 27 次回放并重开校验。下表为更贴近 reference 的有界 relation 游标，每个方案三轮取中位数。[reference 扫描入口](../../gaussdb-read-reference/access/clsm/clsmdelta.cpp#L412)

| History 方案 | History DELETE 数 | 原业务操作/秒 | 实际 SQL/秒 | 前台 CPU 秒 | 事务 P99 | History 事务 P99 | 至排空秒数 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 原逐条删除 | 12,800 | 28,929 | 28,929 | 122.18 | 15.12 ms | 16.24 ms | 8.10 |
| 每 16 个条件 | 832 | 49,031 | 45,215 | 55.47 | 12.32 ms | 17.87 ms | 6.44 |
| 每 32 个条件 | 448 | 49,488 | 45,514 | 53.18 | 13.52 ms | 23.97 ms | 6.49 |
| 每 32 个条件，order_line 位图 | 448 | 64,607 | 59,418 | 39.47 | 10.57 ms | 23.64 ms | 5.38 |

每轮回放相同的 153,792 个原业务操作和 300,358 个命中行。实际 SQL 数按业务语句计，BEGIN/COMMIT 另计。History 的 DELETE 数缩小后，用原操作数衡量固定工作量完成速度，用实际 SQL 速率辅助判断语句处理开销的变化。

16 条一组在三对 relation 对照中将原操作吞吐提高 **68.3%–70.4%**，实际 SQL 吞吐提高 **55.2%–57.1%**。History Delta 推进中位数从 1.939 亿降到 1,284 万，整体 CPU 下降约 54%，排空时间下降约 20%–22%。总提交数从 57,792 降到 45,824，测量段 WAL 从 49.63 MB 降到 49.36 MB。写停顿始终为零，SST 量级和峰值内存接近。这些结果指向重复扫描和事务调用，写入的 300,358 条逐行 Delta 记录保持一致。

32 条一组把 Delta 推进进一步压到 702 万次，整体吞吐中位数只再增加约 1%，每条 history DELETE 的 P99 增至 23.97 ms。建议现场从 16 条试起。32 条加位图时，相比 32 条逐行写入，业务吞吐三轮再提高 28.9%–39.4%，测量段 WAL 再降约 19.6%。这部分仍取决于现场 order_line 的实际位图命中。

SQLite 按冻结 SQL 执行了 8、16、32、64 四个档位。每档都删除 5,958 行，剩余 6,842 行逐行相同。另测了重复谓词、同键的两条物理行、顾客与日期交叉、NULL、空匹配及跨仓分组边界。生成的写入阶段文件逐字节保留，删除阶段的其他 SQL 原样保留。集合化后的事务快照和回滚边界由每组共享，实际 GaussDB 仍需复核触发条件、执行计划、命中行和分区裁剪。

### 测试入口

```sh
ref=/home/cky/gaussdb-read-reference/test
frozen="$run_dir/native-c64"
python3 "$ref/group_stock_transactions.py" \
  --input "$frozen/reference/workload" --output "$run_dir/stock4-sql" --statements 4
python3 "$ref/group_history_deletes.py" \
  --input "$run_dir/stock4-sql" --output "$run_dir/stock4-history16-sql" --predicates 16
"$build_dir/gaussdb_tpcc_delete_bench" \
  --plan="$frozen/plan.json" --db="$run_dir/stock4-history16" \
  --persist-seed --cleanup --reference-transactions --active-clients=64 \
  --stock-statements-per-txn=4 --history-predicates-per-delete=16 --history-relation-scan
```

实际测试时先恢复相同的写入后快照，然后用 `TPCC_WORKLOAD_ROOT="$run_dir/stock4-history16-sql" TPCC_CLIENTS=64 TPCC_MAX_CONCURRENT=64 bash "$ref/run_tpcc_delete.sh"`。写、删 runner 都支持独立输入目录和客户端数量。有并发上限且还有客户端待启动时，每 50 ms 检查空位。所有客户端启动后直接等待退出。用本地替身验证了 1 和 2 的并发上限、gsql 状态码及 SQL 错误回报。线上对照应单独测 wall-clock，读取数据库每表耗时及逻辑行数。

### 写线程后续试验

对原 autocommit 和 stock4＋history32＋位图各采样一次。整轮用户态 CPU 样本中，`DBIter::FindNextUserEntryInternal` 与 `DBIter::Next` 的合计占比从 13.60% 降到 4.57%。`WriteThread::AwaitState` 的占比从 8.65% 升到 11.42%，其中组合轨迹有 5.60 个百分点来自完成并行 memtable 写入的等待。组合消掉了大量扫描后，下一步应直接核对写组等待与 memtable 并行成本。

独立引擎候选让只有 WAL 记录和事务回调的写组省去一次并行 memtable 线程唤醒。序列号分配、写 WAL、执行 CSNLOG 回调和发布序列均在原位置完成。有实际 memtable 写入的组沿用原路径。每种负载各跑三组交错 A/B。原轨迹吞吐变化为 +1.99%、+0.60%、+2.97%，整体 P99 分别上升 3.60%、5.69%、8.27%。组合轨迹吞吐变化为 +1.38%、−2.15%、−1.19%。收益集中在原负载且有尾延迟代价，候选已撤回。

## 第三轮迭代设计

在有界 relation 游标和 order_line 位图组合下重新对照 stock4、stock8 与 history16、history32。用相同的组合分别关闭现有 CF 加速和并行 memtable 写入，区分 SQL 形态的收益、现有加速的贡献及写组协调成本。

全局串行写入有收益时，将其作为上界对照。引擎候选只针对启用 Delta 加速的 GaussDB 主写队列，单组最多 64 条写入、8 KiB，且组内各写请求只有一个 sub-batch。组内请求使用 per-batch memtable hint、允许忽略缺失列族、含多个 sub-batch 或过大时维持原路径。对比原 autocommit 与组合负载各三组，检查包括 COPY 在内的大批次，确认单写、混 CF、快照、回滚和恢复仍通过。

## 第三轮实测

### 负载组合与现有加速

| 位图组合，64 并发 | 原业务操作/秒 | CPU 秒 | 整体事务 P99 | History P99 | 全程 SST |
| --- | ---: | ---: | ---: | ---: | ---: |
| stock4、history16、现有配置 | 63,516 | 41.61 | 11.35 ms | 18.47 ms | 117.37 MB |
| stock4、history32 | 66,261 | 38.57 | 9.82 ms | 21.91 ms | 117.37 MB |
| stock8、history16 | 79,595 | 34.87 | 14.22 ms | 16.23 ms | 117.37 MB |
| stock4、history16，memtable 全局串行 | 78,248 | 33.11 | 10.65 ms | 17.13 ms | 117.37 MB |
| stock4、history16，关闭现有 CF 加速 | 63,334 | 42.13 | 10.69 ms | 17.32 ms | 177.54 MB |

在位图组合上，stock8 相对 stock4 三轮原业务吞吐提高 16.5%–39.0%，提交数从 45,824 降到 29,824，整体事务 P99 上升 4.1%–33.9%。继续把 history16 扩到 history32 只带来 −0.6% 至 +4.7% 的吞吐变化，history 单批 P99 增加 16.7%–22.7%。因此现场优先固定 history16，再按事务 P99 预算选择 stock4 或 stock8。

在相同负载下关闭 Index、Delta 和 CUDesc 加速，前台吞吐变化是 −2.25%、+5.99%、−3.75%。现有加速的主要收益体现在写出量。开启时全程少写约 60 MB SST，其中 Delta compaction 写出从 58.23 MB 降到零，峰值内存低约 87 MiB。用这组结果衡量新负载对现有加速的利用时，应同时看前台延迟和真实 merge 后的数据写出。

同一原生 RocksDB 回放中完全串行插入 memtable，三轮吞吐提高 18.7%–29.8%，CPU 降低 17.4%–23.7%。整体事务 P99 两轮改善、一轮上升 3.1%。该对照覆盖整库。reference 的配置路径固定开启并行 memtable 写入，因此继续试验按写组选择串行的引擎路径。[reference 配置](../../gaussdb-read-reference/access/rocksdb/dbmgr/config_manager.cpp#L685)

### 小写组串行的边界

64 条、8 KiB 的小写组候选在原轨迹中三轮吞吐分别提高 10.55%、9.55%、10.37%，整体 P99 升高 42.67%、31.15%、44.08%，history P99 升高 62.82%–74.51%。stock8＋history16＋位图的吞吐变化为 +5.47%、−13.38%、−23.76%。在原轨迹首对中，stock P99 从 2.03 ms 降至 1.65 ms，同时 order_line 的 P99 从 547 ms 升至 1,086 ms。前台瓶颈随阶段变化，小体积的多列族写组也可能需要并行。六次 COPY 大批回放均完成 128,000 行写入和重开，结果无数据错误。

进一步试验只允许单记录请求进入串行路径，并要求数据请求至少占写组成员的三分之二。这个条件瞄准 stock 的单行 Delta 写入，保留两条记录构成的索引与 Delta 同组写入、控制记录为主的写组和大批次路径。

收窄后原轨迹吞吐变化为 −0.48%、+3.33%、+2.16%，整体 P99 分别变化 +16.09%、−5.39%、−3.90%。组合轨迹吞吐三轮下降 22.28%、3.34%、19.06%，至排空耗时均上升。两版小写组候选均通过恢复、四 bucket 回归和 COPY 大批的重开校验。按负载分组串行没有通过性能保留条件，两个补丁均已撤回。RocksDB 继续使用上一轮的迭代器改动和既有写线程路径。

将全局串行开关用在 stock8＋history16＋位图上，三轮吞吐变化为 −0.49%、−13.28%、+11.83%，整体 P99 降低 7.68%–15.14%，排空多用 0.68%–6.50%。这组结果说明串行的收益随事务组合改变。该开关保留为本地诊断入口，线上沿用现有选项。串行组合的未排空 WAL 恢复也通过。

### 恢复和现场复核

保留的负载改动覆盖原轨迹、stock4＋history16、stock4＋history16＋位图、stock4＋history32＋位图以及 stock8＋history16＋位图。各轮在预置检查点后用原生 WAL，业务阶段结束时同步 WAL 后直接退出，恢复时逐列族比对完整摘要。逐行形态恢复 545,362 条 Delta 记录，位图形态恢复 417,426 条。索引均为 283,539 条。未排空状态保留分别为 300,358 和 172,422 条新业务 Delta 记录。排空重开后均保留相同索引、可见 Delta 归零。

四 bucket 事务回归覆盖重复键、保存点、prepare 后 abort、跨 merge 与 compaction 的旧快照、secondary catch-up、prepared restart 和模拟 XLOG 重放。负载 A/B 性能数据仍来自单 bucket 原生 RocksDB 回放，物理路由和写 VW、算 VW 的行为须现场复核。

实际 SQL 压测现在默认给 `history` 建 CLSM 主键 `(h_c_w_id, h_c_d_id, h_c_id, h_date, h_id)`。原删除条件覆盖前四列，可走索引前缀扫描。`h_id` 由数据库生成，用来区分四列相同的支付记录。本报告的本地回放使用无索引表，测得的分组收益适用于该访问路径。

现场为有索引和无索引各准备一份相同数据和配置的写入后快照，先用 `EXPLAIN ANALYZE` 比较单条 DELETE 与 history16 的访问路径、分布路由、日期分区裁剪及匹配行数，同时记录 COPY、建索引和 INSERT 的成本。再用实际同 CU 删除的命中率、`merged_cus`、Delta 写出量和延迟判断位图及后台退役收益。最后用真实多 bucket、XLOG、旧快照和 `clsm_cvw_flushread` 覆盖可见性。GaussDB 实现源码保持只读。

```sh
bench="$build_dir/gaussdb_tpcc_delete_bench"
plan="$run_dir/native-c64/plan.json"
bash "$log_scripts/run-history-matrix.sh" "$run_dir/matrix-cu" "$bench" "$plan"
bash "$log_scripts/run-relation-matrix.sh" "$run_dir/matrix-relation" "$bench" "$plan"
bash "$log_scripts/run-stock-matrix.sh" "$run_dir/matrix-stock" "$bench" "$plan"
bash "$log_scripts/run-serial-matrix.sh" "$run_dir/matrix-stock8-serial" "$bench" "$plan"
bash "$log_scripts/run-recovery.sh" "$run_dir/new-recovery" "$bench" "$plan"
```

`log_scripts` 指向原始日志包的解压目录。每个矩阵使用新的结果目录。也可向 `run-engine-matrix.sh` 提供同配置构建的对照与候选基准程序，再向 `run-copy-matrix.sh` 提供同配置构建的两个 `delta_lifecycle_stress` 二进制。

## 有索引负载的瓶颈预测

在原提交边界下，先查 stock 点更新的事务与写队列等待，再查 order_line 删除的行版本写出，以及 orders 更新只约束仓和区所导致的索引候选遍历。带主键的 history 删除可用前四列定位，预计每个谓词主要付出一次索引 Seek，只有命中才定位行并写索引删除和 Delta 版本。其重要性预计在 stock 分组提交后上升。

有索引回放复用冻结的 64 客户端 SQL 谓词，按五列主键建立 history 索引，并补齐访问域内的基础历史索引行。分别记录每个表的索引候选、Delta 推进、事务延迟、WAL 与 SST，再交错对照原提交粒度、stock4、stock8 及 order_line 位图。现场 COPY 和 INSERT 还要承担 history 行号分配及索引写入，单独记录这两项。

### 64 客户端实测

每组冻结 153,792 个原业务操作，计时从写入后的快照开始。history 保留 12,800 次索引 Seek，其中 5,958 次命中，另外 6,842 次直接结束索引前缀扫描。命中后合计 5,958 次 Delta 推进。回放索引保留 192,000 条基础 history 键和 12,800 条新写入键，窗口覆盖 64 个仓、区组合。其余仓区的 history 索引不参与这组本地回放。

| 原语句形态 | 客户端事务累计时间中位数 | 主要成本 |
| --- | ---: | --- |
| stock UPDATE | 222.73 秒 | 128,000 次点更新和提交 |
| order_line DELETE | 35.70 秒 | 128,000 条逐行删除版本，含行定位与索引删除 |
| warehouse UPDATE | 17.03 秒 | 同仓客户端依次更新同一键，遍历约 77.16 万条 Delta 版本 |
| new_order DELETE | 7.16 秒 | 索引范围定位后写 12,800 条删除版本 |
| orders UPDATE | 6.73 秒 | 遍历 204,800 条索引候选，命中 12,800 行 |
| history DELETE | 4.87 秒 | 前缀 Seek 及命中后的索引删除与 Delta 写入 |

累计客户端时间包含并发重叠与等待，整体吞吐按整段墙钟耗时计算。原负载中 warehouse 占全部 Delta 推进约 62.8%，这一项在初始预测中被低估。采用位图后，order_line 的累计客户端时间降到约 6.31 秒，warehouse 成为 stock 后的主要候选。

| 三组交错实测中位数 | 原业务操作/秒 | 前台 CPU 秒 | 事务 P99 | 至排空 | 测量段 WAL |
| --- | ---: | ---: | ---: | ---: | ---: |
| 原逐条提交、逐行删除 | 30,996 | 69.97 | 2.26 ms | 9.27 s | 52.52 MB |
| stock4 | 47,698 | 50.53 | 4.28 ms | 7.62 s | 49.88 MB |
| stock8 | 54,121 | 46.26 | 7.63 ms | 7.09 s | 49.48 MB |
| stock8、order_line 位图 | 87,834 | 27.22 | 4.93 ms | 6.24 s | 39.77 MB |

stock4 的三对吞吐提升为 47.2%–55.8%，stock8 为 65.1%–77.7%。位图把 order_line 的 128,000 条逐行版本压成 64 条位图，仍保留对 128,000 条索引的删除。GaussDB 现场以实际命中位图和执行计划为准。以上 12 次全部通过逐列族内容校验和重开。

### 减少同仓重复更新

改进脚本按客户端和仓号对连续的正数 `w_ytd` 增量求和，合并为一条 UPDATE。用 `--phase delete` 保留 INSERT 阶段的 SQL，允许从同一写入后快照比较。候选工作量保留原业务增量和最终余额，期间的可见余额、提交数和失败粒度随 SQL 边界变化。这个选项适用于当前压测的累加语句。

| stock8 + 位图，三组交错对照中位数 | 原业务操作/秒 | 整体事务 P99 | warehouse P99 | warehouse Delta Next | 至排空 |
| --- | ---: | ---: | ---: | ---: | ---: |
| 原 warehouse 单条更新 | 83,614 | 4.67 ms | 152.77 ms | 771,600 | 6.05 s |
| warehouse 每 8 条增量合并 | 93,132 | 5.32 ms | 62.92 ms | 15,316 | 5.94 s |
| warehouse 每 50 条增量合并 | 83,621 | 6.30 ms | 12.27 ms | 340 | 6.07 s |

每 8 条合并在三轮中额外增产 5.5%–16.3%，warehouse 物理 UPDATE 从 3,200 条降到 448 条。以 SQLite 执行生成的 64 个客户端脚本中的 warehouse SQL，最终余额逐仓相同。其他删除阶段语句保持原样，stock 仅增加事务边界。50 条方案继续减少 warehouse 锁获取次数和版本推进，整体吞吐变化为 −5.8% 至 +4.7%，整体 P99 进一步上升。吞吐档保留 warehouse8，延迟敏感时优先对照 stock4。

9 次复跑均通过内容校验和重开。重复 history 记录用不同的 `h_id` 进入同一个索引前缀，原条件删除两条记录。对 warehouse8 组合在 WAL 同步后直接退出，重启校验 482,381 条 Index、414,674 条 Delta 和 883 条 CUDesc 内容完全一致。旧无索引回放也通过原结果摘要校验。

在 stock8、位图和 warehouse8 组合下另做三对 CF 加速开关对照，均通过重开。开启时每对前台吞吐提高 20.7%–54.5%，全程 SST 写出中位数由 198.64 MB 降至 138.42 MB。Delta compaction 写出由 58.23 MB 降为 0，Index 全程写出同为 63.17 MB。这是现有加速选项的组合效果，包含 Delta CU memtable，适用于本地回放的写入和排空负载。

### 复跑有索引对照

```sh
PYTHONDONTWRITEBYTECODE=1 python3 tools/gaussdb_tpcc_delete_plan.py \
  --profile="$frozen/reference" --history-index --out="$run_dir/indexed"
"$bench" --plan="$run_dir/indexed/plan.json" --db="$run_dir/indexed-stock8-warehouse8" \
  --reference-transactions --persist-seed --cleanup --active-clients=64 \
  --stock-statements-per-txn=8 --compact-order-line-deletes \
  --warehouse-statements-per-update=8
python3 "$ref/group_stock_transactions.py" --input "$frozen/reference/workload" \
  --output "$run_dir/indexed-stock8-warehouse8-sql" --phase delete \
  --statements 8 --warehouse-statements 8
```

现场用同一组生成参数和写入后快照，分别核对 `history` 的索引前缀计划和 `order_line` 实际写出的位图，再比较吞吐档和延迟档。当前有索引回放测量 UPDATE/DELETE 和随后的排空。COPY、建索引及写入压测要单独记录，还须计入 `BIGSERIAL` 取号、索引唯一性检查及 WAL/XLOG 持久化。

## CLSM 对 V3 的入库调优

目标是让 CLSM 在同一批真实业务数据和相同持久化条件下缩短入库时间。保留原 TPC-C 型混合负载，另加并行、带主键的持续追加场景。追加型业务允许把每个写入者的一个批次放在同一个分布键下，保持批内键顺序，便于 CLSM 把同 CU Delta 记录合成 RocksDB 批写。V3 使用相同分布键、数据和事务边界。

当写入进入 HStore 的 `InsertBatch4Opt` 时，两边先序列化新行并给整批分配 CU/offset。CLSM 在批尾应用 Delta WriteBatch，V3 用 `heap_multi_insert` 写 Delta heap 与 WAL，之后逐行维护 Delta 索引。CLSM 仍要对带主键的新行逐个探测 Index 的所有版本，再逐个应用 Index 写入。大批量导入也可能进入直接形成 CU 和 CUDesc 的列存路径。基础 COPY、建立主键和带主键的持续写入分别计时，归并单独计时。 [CLSM/V3 分流](../../gaussdb-read-reference/access/cstore/cstore_htap_am.cpp#L1633) · [V3 Delta](../../gaussdb-read-reference/access/cstore/cstore_htap_delta.cpp#L483) · [CLSM Delta](../../gaussdb-read-reference/access/clsm/clsmdelta.cpp#L121) · [CLSM 主键](../../gaussdb-read-reference/access/kvstore/kv_handle.cpp#L300) · [直接形成 CU](../../gaussdb-read-reference/access/cstore/cstore_insert.cpp#L623)

本地入库模拟器使用原生 RocksDB WAL，每事务同步一次参与 bucket 的 WAL，保留真实 Delta 批、Index 唯一检查和逐行写入。事务完成后重开，逐键和正反向扫描核对内容。下表采用 64 客户端、4 bucket、262,144 行、160 字节 Delta value，每批一个事务，三轮取中位数。

模拟器用简化的 CSN 发布锁串行化提交与 WAL 同步，避免计时阶段引入 SQL 执行器、网络或 XLOG 替身。该提交方式会影响绝对吞吐和事务 P99。批次比较使用相同的提交规则，逐行 Index 应用的单独采样不含事务提交。

| 每批行数 | 提交数 | 前台入库行/秒 | 事务 P99 | RocksDB WAL |
| --- | ---: | ---: | ---: | ---: |
| 1,024 | 256 | 93,663 | 947 ms | 64.79 MB |
| 2,048 | 128 | 160,609 | 936 ms | 64.94 MB |
| 4,096 | 64 | 237,251 | 1,085 ms | 64.82 MB |

2,048 行批次适合作为持续入库默认档，4,096 行作为吞吐档。两档都保留等量提交的 RocksDB A/B 和等量输入的 V3 比较方式。降低 Delta COPY 记录门槛到 128 KiB 的三对 1,024 行负载，吞吐变化为 −14.1%、−0.4%、−5.5%，已恢复 256 KiB 门槛。大批量的提升来自整条本地写入路径，包含事务次数变化。

对带主键的 2,048 行入库试做了 Index 单 memtable 迭代器直连。六对吞吐分别变化 +9.9%、+10.1%、−8.6%、−0.4%、+1.8%、−7.9%，P99 变化中位数为 −1.1%。候选已撤回。带累计存量的场景还会加入 SST，优化前应在持久化索引上单独定位每行重复创建游标和应用写批的开销。

### 从入库到排空

沿用 64 客户端、4 bucket、262,144 行和 2,048 行批次，增加 CU 物化、写 5 个物理列及虚拟列的 CUDesc、消费 Delta 和排空。三轮交错对照全部通过排空后及重开后的内容校验。

| 本地 RocksDB 配置，取三轮中位数 | 前台入库 | 归并 | 排空 | 从开库至排空 | 事务 P99 | 排空后存活 SST | WAL |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| CF 加速组合 | 2.632 s | 0.691 s | 3.087 s | 10.134 s | 1,416 ms | 6.49 MB | 73.47 MB |
| `--native` | 2.473 s | 0.956 s | 2.407 s | 9.648 s | 1,366 ms | 8.64 MB | 73.31 MB |

加速组的存活 SST 三轮均少约 24.8%，全链路耗时在对应轮次多 2.4%–14.3%。表里的 SST 是排空后的文件存量。此前带删除负载计量的是整个窗口累计写出的 SST 字节，两组指标分别反映存量与写放大。加速组已归入列族的客户端累计耗时中，Index 占 86.9%，Delta 占 12.4%，CUDesc 占 0.7%。这项归因包含并发等待，不能折算为 CPU 用量或整条链路的耗时比例。

### 有存量主键的持续追加

新增 `--seed-index` 让每组追加键前面都有同等数量的历史键，先将 262,144 条历史键写入 Index SST，再并发追加 262,144 行。这模拟同一个分区持续按键序追加时，查新键需要同时访问 memtable 和已有 SST 的情形。历史数据只建 Index，前台吞吐、P99 和 WAL 排除预置阶段。每轮抽样 4,096 条，分别计主键迭代器创建、定位和销毁，以及 Index 写入和应用写批。每轮重开核对历史 Index、新增 Index 和 Delta，每个历史键与新增键都有独立身份。

| 本地 RocksDB，四轮中位数 | 前台入库行/秒 | 事务 P99 | 每次主键探测 | 每次 Index 写入及应用 | 新增 WAL |
| --- | ---: | ---: | ---: | ---: | ---: |
| 空库 | 104,771 | 1,293 ms | 5.9 µs | 424.4 µs | 65.12 MB |
| 预置 Index | 110,872 | 1,302 ms | 14.8 µs | 389.0 µs | 65.11 MB |
| 预置 Index、关闭自适应让步 | 106,221 | 1,368 ms | 17.6 µs | 432.7 µs | 64.91 MB |

有存量时探测约慢 2.5 倍，但逐行 Index 写入及应用仍耗时约 26 倍。四轮有无存量的吞吐差异为 −19.4%、+20.7%、−2.4%、+21.9%，总吞吐的波动大于目前能分辨的稳定差异。关闭自适应让步后则为 +18.5%、−19.9%、+9.0%、−24.6%，继续使用 reference 配置的 100 µs。

### 逐行 Index 写入的等待

沿用存量夹具，开启分项采样，再做一组三轮交错对照。仅把 memtable 应用改为串行，保留同样的并发、事务、WAL 和输入。表中单行指标是每轮 4,096 次采样的均值，再取三轮中位数。

| memtable 应用 | 前台入库行/秒 | 事务 P99 | Index 写入及应用 | 写线程等待 | WAL 处理 | memtable 应用 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 并行 | 233,453 | 693 ms | 325.1 µs | 300.7 µs | 1.6 µs | 6.2 µs |
| 串行 | 192,652 | 734 ms | 365.6 µs | 340.4 µs | 2.4 µs | 4.2 µs |

并行组采样中，写线程等待约占逐行 Index 写入及应用耗时的 92%。WAL 和 memtable 计时只归入实际执行这些工作的采样线程。组员等待组长的时间归入写线程等待，事务末尾同步 WAL 的耗时单独计入事务，几项计时不宜相加。串行方案虽然降低了 memtable 执行计时，但三轮吞吐分别下降 18.4%、22.5%、14.0%，P99 分别上升 5.9%、14.4%、0.7%。保留并行应用。下一轮优先检查大批 Delta 和逐行 Index 共用写队列时的等待和交接，并继续校验提交、中止和 WAL 重放。

### 写组容量与线程交接

reference 的写组上限是 1 MiB。小写批领组时，可追加容量只有上限的八分之一。2,048 行 Delta 批同时进入队列时，默认小写组装不下完整批次。增大上限可能让小写组顺带应用 Delta 批，也可能让等候的 Index 更久。用同一份 64 客户端有存量负载比较 512 KiB、1 MiB 与 4 MiB，记录前台吞吐、事务 P99、Index 写线程等待和每组实际合并的请求数。之后在原容量下独立验证线程交接候选，避免把两项改动的影响混在一起。

| 最大写组容量，三轮中位数 | 前台入库行/秒 | 事务 P99 | Index 写线程等待 | 领组请求数 | WAL |
| --- | ---: | ---: | ---: | ---: | ---: |
| 512 KiB | 232,285 | 707 ms | 304.5 µs | 48,191 | 64.92 MB |
| 1 MiB | 233,749 | 705 ms | 300.5 µs | 49,452 | 64.94 MB |
| 4 MiB | 238,388 | 693 ms | 276.6 µs | 52,840 | 64.97 MB |

4 MiB 相对默认的三轮吞吐变化为 +3.9%、−0.6%、+1.9%，事务 P99 均略降，Index 等待均值分别降低 5.1%、7.9%、6.0%。领组与跟随统计覆盖全库写请求及事务标记，未区分列族。4 MiB 的领组请求中位数反而增加，暂时看不到写组合并改善。三个上限都通过重开校验。保留 1 MiB 作为基线，4 MiB 留作特定负载下的对照档。 [reference 配置](/home/cky/gaussdb-read-reference/gaussdb_kvstore_rocksdb_options.ini:56) · [写组合并规则](../db/write_thread.cc#L437)

第二项候选把各等待点的自适应让步记录改为线程局部，减少不同 bucket 的相互影响。固定 1 MiB，四轮交错对照均通过重开。相对基线，Index 等待均值降低 3.4%–10.7%，但领组请求中位数由 48,444 升至 55,659，平均每组请求从 5.42 降至 4.72。四轮吞吐变化为 +1.4%、−2.9%、+5.9%、+0.3%，P99 有三轮上升，中位数从 698 ms 升至 715 ms。更快交接伴随更多小组，收益没有稳定传递到业务吞吐和尾延迟，候选已撤回。

单独用 524,288 行复跑，只在预置索引完成后的入库阶段采集 10,742 个 CPU 周期样本。`WriteThread::AwaitState` 自身占 14.4%，其中 7.8 个百分点来自进入写组，6.6 个百分点来自等待并行 memtable 写组完成。函数内部约 96% 的采样落在第一次短自旋循环，发生在自适应让步以前。部分内核样本没有符号，这里的归因限于已识别的用户态循环。采样运行也通过重开校验。

### 进入写组和等待完成的短自旋

在同一份 64 客户端有存量索引负载上，分别比较两个等待点采用 200 次或 64 次轮询。其余等待点和自适应让步规则保持一致。每次入库前后取进程 CPU 时间与上下文切换数，排除预置索引和重开校验阶段。CPU 时间覆盖进程中的前台与后台线程。RocksDB 的 `write_thread_wait_nanos` 从短自旋结束后开始计时，改变轮询次数后需结合端到端吞吐、事务 P99 和全段 CPU 时间判断收益。

| 进组 / 完成轮询次数，三轮中位数 | 前台入库行/秒 | 事务 P99 | 前台进程 CPU | 每组写请求 |
| --- | ---: | ---: | ---: | ---: |
| 200 / 200 | 231,828 | 693 ms | 15.91 s | 5.46 |
| 64 / 200 | 231,601 | 702 ms | 15.41 s | 5.71 |
| 200 / 64 | 235,767 | 695 ms | 15.36 s | 5.44 |
| 64 / 64 | 232,217 | 709 ms | 15.32 s | 5.55 |

进组降到 64 次的三轮吞吐变化为 −12.9%、−0.1%、+1.6%。仅缩短完成等待时，CPU 时间分别减少 1.9%、0.8%、7.4%，吞吐变化为 +0.02%、−0.9%、+3.4%，P99 两轮上升、一轮下降。同时缩短两处时，吞吐变化为 −1.5%、−7.3%、+1.6%，系统态 CPU 中位数从 4.58 秒升至 5.52 秒。三种 64 次配置均未在同一负载下稳定改善吞吐和延迟。12 次运行重开后都核对了完整 Index 和 Delta 行。

反向把进组轮询从 200 增到 400 次，完成轮询仍用 200。独立三轮中，吞吐变化为 −2.5%、+0.5%、+2.3%，进程 CPU 时间增加 4.6%、2.2%、0.7%。P99 中位数由 698 ms 升至 707 ms，每组请求中位数由 5.46 降至 5.06。三轮的耐久协议和 WAL 重开结果一致。两个等待点仍采用 200 次，模拟器保留入库时段的用户态 CPU、系统态 CPU 与上下文切换计数。结果把固定自旋次数和写组实际交接成本区分开来，继续评估写组交接时需要唤醒哪些线程。

### 并行写组的线程唤醒

非流水写队列先写 WAL、通过事务回调分配并记录序列，然后让组员并行应用 memtable，最后发布序列并通知整组。第一个候选只唤醒有 memtable 写入的组员，组长继续参与完成屏障。第二个候选按已知的初始状态尝试切换组员状态，并省掉组长给自己发出的中间状态变化。组员已进入阻塞等待时，仍走原有互斥锁和条件变量唤醒路径。两项候选分别与原实现交错对照，使用同一份 64 客户端带主键追加负载，保持原来的 WAL、回调和提交顺序。

2,048 行一批的 262,144 行负载共有 262,144 次 Index 写入、128 次 Delta 批写和 256 次 prepare/commit 标记。即便每条标记都能跳过一次中间唤醒，覆盖的请求也不足 0.1%。跳过这些唤醒还要在每个并行组上检查是否有 memtable 数据，因此它主要检验高提交频率场景的机会。

| 每事务 2,048 行，三轮中位数 | 前台入库行/秒 | 事务 P99 | 前台进程 CPU | 主动上下文切换 | 每组写请求 |
| --- | ---: | ---: | ---: | ---: | ---: |
| 原实现 | 231,848 | 710 ms | 15.65 s | 254,880 | 5.36 |
| 无 memtable 数据的组员直接等完成 | 233,366 | 703 ms | 15.56 s | 256,943 | 5.37 |
| 简化并行状态切换 | 231,473 | 701 ms | 15.99 s | 263,597 | 5.52 |

跳过组员唤醒的三轮吞吐变化为 +2.45%、−0.48%、−0.28%，P99 在其中两轮升高。简化状态切换的吞吐变化为 +0.24%、+1.22%、−1.13%，CPU 和主动切换中位数均升高。各轮前台 WAL 约 64.9 MB，前台结束存活 SST 均为 2.87 MB。

另用每事务 16 行、共 32,768 行复测跳过唤醒。2,048 次提交把 prepare/commit 标记比例提高到 10.5%，但本地同步频率上升后写组平均只有 1.007 个请求，进入并行应用的机会很少。吞吐三轮变化为 −4.02%、+0.96%、−0.36%，P99 中位数从 370 ms 升至 376 ms。大批次和小批次共 15 次重开均核对了新旧 Index、Delta 和空 CUDesc 的键和值。两项唤醒候选均已撤回。恢复原实现后，27 项模拟器回归通过。

### 多 bucket 的写队列对照

reference 为各 bucket 分别打开 RocksDB 实例，每个实例使用独立的 WAL 路径。固定 64 客户端、262,144 行、每批 2,048 行、128 次同步提交、32 MiB 共享块缓存和 64 个本地 CU，仅改变 bucket 数为 4、8、16。模拟器按 CU 轮转放入 bucket，每批仍在一个 CU 和一个 bucket。预期增加 bucket 可降低单队列竞争，也可能缩小写组、增加 WAL 文件和收尾成本。按前台吞吐、P99、进程 CPU、实际写组大小和重开完整性判断收益。[reference 打开实例](../../gaussdb-read-reference/access/kvstore/kv_store.cpp#L567)

| bucket 数，三轮中位数 | 带存量主键的前台行/秒 | 事务 P99 | 前台 CPU | Index 写等待 | 每组请求 | WAL | 进程峰值 RSS |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 4 | 230,817 | 706 ms | 13.77 s | 129.5 µs | 2.55 | 65.47 MB | 348 MiB |
| 8 | 243,140 | 662 ms | 10.27 s | 59.3 µs | 1.54 | 65.90 MB | 314 MiB |
| 16 | 252,382 | 616 ms | 8.71 s | 27.3 µs | 1.17 | 66.26 MB | 399 MiB |

16 个 bucket 相比 4 个，三轮前台吞吐分别提高 9.55%、7.80%、6.38%，CPU 降低 36.1%–39.4%，P99 降低 7.1%–13.4%。每组请求约减半，同时 Index 写等待减少约 77%–80%，说明减少单队列竞争的收益超过写组合并率下降的代价。WAL 多约 1.2%，前台结束时存活 SST 从 2.867 MB 增至 2.882 MB。32 MiB 固定的是共享块缓存。列族写缓冲仍按实例配置，峰值 RSS 包含开库与重开核对，16 bucket 的中位数高约 52 MiB。9 次运行均重开并验证 524,288 条 Index 和 262,144 条 Delta。

再从空库做三对 4 和 16 bucket 的全链路对照，包含入库、将同样的 64 个 CU 物化为 5 列、写 CUDesc、消费 Delta 和最终排空。此处的合计采用同轮的前台、归并、排空时间相加，排除模拟器逐实例开库时间及正确性审计时间。

| bucket 数，三轮中位数 | 前台入库 | 归并 | 排空 | 三阶段合计 | 前台事务 P99 | WAL | 排空后存活 SST |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 4 | 1.131 s | 1.622 s | 1.267 s | 4.007 s | 696 ms | 75.22 MB | 3.21 MB |
| 16 | 1.029 s | 1.816 s | 3.689 s | 6.551 s | 608 ms | 75.92 MB | 4.13 MB |

16 bucket 每轮前台缩短约 9%，三阶段合计每轮增加 59%–64%。模拟器串行遍历实例，逐个 flush、对 Delta 做确定性 CompactRange，再同步 WAL。16 bucket 的 flush 作业中位数由 16 增至 71，compaction 从 8 增至 32。排空后两档的 Delta 行数都为零，存活 Delta SST 由 0.30 MB 增至 1.19 MB。六次都在排空后和重开后核对了 262,144 条 Index、384 条 CUDesc 及 40 MiB 列数据。

16 bucket 保留为均匀追加、考察前台吞吐的本地对照档，整链路默认继续用 4 bucket。reference 的批写先取得 bucket，再在该 bucket 分配 CU，物理范围压缩还支持有限并发。后续应先按生产者路由、再分配桶内 CU，并对比串行和有限并行排空，避免把本地串行排空的代价直接套到 GaussDB。[批次的 bucket 与 CU 分配](../../gaussdb-read-reference/access/cstore/cstore_htap_am.cpp#L1633) · [范围压缩的 worker 上限](../../gaussdb-read-reference/access/kvstore/kv_store.cpp#L1214)

### 桶内 CU 与有限并行排空

默认 `test/config.json` 为 100 仓、500 个逻辑客户端，每客户端 1 批，每批 200 个订单。`order_line` 每批写 2,000 行，共 **1,000,000 行、500 条批写语句**。同阶段另外新增约 300,000 行 `orders`、`new_order` 和 `history`，并包含对其他表的 UPDATE。删除和更新阶段有 **1,201,500 条语句**。本地所有主对照使用 64 个活跃客户端，多出来的逻辑轨迹排队，保持各客户端内的语句顺序。小规模仅做正确性回归。[默认配置](../../gaussdb-read-reference/test/config.json) · [写入生成器](../../gaussdb-read-reference/test/gen_workload.py)

先在计时前冻结批次编号、行键、值和事务边界。`order_line` 按仓分发，生成器为每仓的 10 个区分配 10 个客户端，因此 500 个逻辑客户端覆盖前 50 仓的追加流。保存每仓 10 批的同桶约束，再将仓轮转到本地实例。每个 bucket 在自己的 CU 中分配连续 offset，CU 上限为 60,000 行。路由在计时前确定，真实 hash 的分布差异没有进入本地模型。保留原按全局 CU 再路由的模式。[分布键](../../gaussdb-read-reference/test/01_create_tables.sql#L141) · [桶内 CU 分配](../../gaussdb-read-reference/access/cstore/cstore_htap_buffer_insert.cpp#L1549)

同一份默认规模 `order_line` 新增流用于比较串行和有限并行排空。每个实例内部按原顺序执行各列族 flush、Delta 压缩、暂停后台和 WAL 同步，全部 worker 完成后才校验和重开。并行上限用 reference 范围压缩的 10 个 worker。此项从空库模拟带主键的 `order_line` 新增及归并，初始化 CSV 的 COPY、建索引、其他表写入和旧行实体均在测试边界外。[reference worker 上限](../../gaussdb-read-reference/access/clsm/clsm.cpp#L36)

| 100 万行与 500 次同步提交，三轮中位数 | 前台 | 归并 | 排空 | 三阶段合计 | 前台事务 P99 | WAL | 排空后存活 SST |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 逐桶串行 | 3.649 s | 1.525 s | 8.461 s | 13.669 s | 579 ms | 280.93 MB | 26.70 MB |
| 10 个 worker 有限并行 | 3.685 s | 1.534 s | 4.399 s | 9.580 s | 572 ms | 280.95 MB | 26.70 MB |

并行排空在三轮中缩短 46.9%–51.8%，三阶段合计缩短 28.8%–31.8%。两档每轮都是 66 次 flush 和 32 次 compaction，前台耗时差异在 2% 内。现有 16 个实例、18 个 CU、列族选项、操作顺序和每笔 WAL 同步规则一致。6 次排空及重开都验证了 100 万条 Index、108 条 CUDesc、160 MB 列值，以及空 Delta。三阶段合计排除了开库和正确性审计时间。

用 RocksDB `SstFileReader` 检查六次重开后的 Delta 文件。每次仍有 16 张 SST，约 15.73 MB，内含 **880,000 个 Put 与 880,000 个点删除**，原值未压缩前占 140.8 MB。其中只有一个 CU 的实例保留整个 CU，有两个 CU 的实例保留最后一个 CU。代码在每个事务第一次写入后登记 `MapXidToLsn`。本地归并在同一事务里先写 CUDesc，后写 Delta 删除。各桶的安全水位都停在最后一个归并事务开头附近，距最后已发布序列 7 个序列号。[序列登记](../utilities/transactions/gaussdb/gaussdb_txn.cc#L563) · [安全水位](../utilities/transactions/gaussdb/xid_oldest_lsn_mapping.cc#L19)

为隔离这个因素，在独立诊断二进制里只在每个桶的默认列族追加一次同步提交。16 个桶的安全水位都跨过了原先的事务尾，随后的压缩将 Delta SST 降到 **0 字节**。Index、CUDesc 和列值的排空及重开校验均通过。这个探针只用于证明回收受水位卡住。引擎方案应从终态事务的真实发布序列推进证明，覆盖旧快照、未提交事务、恢复和 CVW 的可见性边界。

混合更新删除对照使用完整的 500 条逻辑 SQL 轨迹及配置中的 `history` 主键。直连回放将事件编号绑定到逻辑客户端，快照槽位和统计绑定到 64 个执行线程。这样每条 Delta 版本的 ID 随轨迹固定，即使不同轮次由不同线程执行，重开摘要也可逐字节核对。初始 fixture 保留所有访问到的索引域与列存描述符，基础表其他列只使用原报告中的投影规则。

### 最后一批归并的 Delta 回收水位

GaussDB 通过 `recentGlobalXmin` 提供仍可能被旧快照访问的事务下界。当前 RocksDB 在事务首次写入时登记 XID 和序列号。一个归并事务分多批写入时，末批数据的序列号可能超过已登记的端点。最后一批归并提交后，如果该桶暂时没有写入，压缩仍会保留已经消费的 Delta 数据和墓碑。

候选在有序单写队列上于序列号发布前登记每个有效数据批的末端及 XID，同时覆盖携带数据的单次提交。回收判断仍须满足原有最大 XID 与全局 xmin 的约束，并以当前已发布序列为上限。若遇到未发布批次或仍受旧快照保护的 XID，对应区间及后续区间继续保留。准备与提交协议、CSNLOG 数据、WAL 同步策略沿用现有实现。

按默认 100 仓、500 路输入、每路追加 2,000 条 `order_line`，用 64 个执行客户端交错运行三轮。每轮两组共用 16 桶、10 路排空、相同路由、主键检查和每事务 WAL 同步。开库、校验和重开分别计时，三阶段合计只统计入库、归并和排空。

| 三轮中位数 | 原水位 | 按数据批末端推进 |
| --- | ---: | ---: |
| 前台入库 | 3.627 s | 3.613 s |
| CU 归并 | 1.560 s | 1.556 s |
| 后台排空 | 4.357 s | 2.475 s |
| 三阶段合计 | 9.544 s | 7.716 s |
| 前台事务 P99 | 581.5 ms | 579.8 ms |
| WAL 写入 | 280.90 MB | 280.90 MB |
| 排空后全部 SST | 26.70 MB | 10.96 MB |
| 排空后 Delta SST | 15.73 MB | 0 MB |

排空在三轮分别缩短 53.3%、33.8% 和 40.2%，三阶段合计分别缩短 25.4%、13.0% 和 19.2%。前台用时和 P99 在轮次间有涨有降。逐文件读取 SST 属性确认，每轮原水位都留下 16 个 Delta 文件，包含 88 万条 Put 和 88 万条点删除。候选三轮均无 Delta SST。六次运行重开后均核对了 100 万条 Index、108 条 CUDesc、0 条可见 Delta，160 MB 的 CU payload 的 SHA-256 六次一致。

新增回归用例让 3 桶共 539 行经历归并。旧 SQL 快照在归并前登记到全局 xmin，RocksDB 桶快照等到压缩后真正读数据时才取得。压缩后旧查询仍读到所有原值。释放后只进行压缩，Delta SST 清零，重开校验通过。启用条件沿用 Delta 生命周期或 CU memtable，并要求是主库的有序单写队列。GaussDB 集成测试和 V3 端到端耗时仍需现场验证。

35 项模拟器回归通过，覆盖本地 WAL、XLOG 回放、准备事务重启、回滚和次级实例追赶。默认规模的 1,201,500 条混合语句也用候选复跑，命中 2,349,027 行，落盘重开后的摘要与前轮一致。另一次故障测试在活跃 Delta memtable 仍有 1,349,527 条记录时同步 WAL 并直接退出，恢复后核对了 3,301,768 条 Index、2,799,295 条 Delta 和 2,432 条 CUDesc。

### 带主键追加的 Index memtable 插入位置

GaussDB 在主键锁内先查所有版本，再逐行应用 Index WriteBatch。第一次比较保持这一调用链，以及键顺序、批次、WAL 和提交边界。RocksDB 的并行 SkipList 插入目前会为这些单记录写入重新定位。同一事务连续写入位置相近的键时，可以保留该事务上次插入的 SkipList 位置，再由 SkipList 验证位置是否仍适合当前键。候选只对启用 Index 加速的单条事务 Put 生效，memtable ID 变化后清空提示，也在事务重置时清空。跨写组的提示不会延长旧 memtable 的生命周期。

先把模拟器的逐行调用计数改为工作线程私有计数，结束后归并，避免 64 个客户端在同一缓存行记录统计。候选与引擎对照都使用这一版计数。沿用默认百万行轨迹，在有存量 Index 的追加中独立比较，并用不预置 Index 的完整入库到排空覆盖物理结果。正确性检查覆盖并发、键顺序改变、活跃事务期间切换 memtable 和 WAL 重开。

### 默认规模的混合更新删除

冻结的测试保留 **1,201,500 条原语句、2,349,027 个实际命中行**，包括 `history` 的 49,027 个删除命中和 50,973 个落空。计时前装入 4,450,795 条访问域内的 Index 记录和 1,449,768 条 Delta。两边的语句和同 CU DELETE 位图形态一致。对照逐条提交，候选把同一客户端连续的 4 条 `stock` 更新放进一个事务。两边使用原生 WAL，采用相同的落盘与重开审计，回放中的普通 DML 提交使用 `sync=0`。

| 三轮中位数 | 原逐条提交 | 每 4 条 stock 更新提交 |
| --- | ---: | ---: |
| 前台完成时间 | 34.95 s | 23.43 s |
| 原业务语句/秒 | 34,378 | 51,277 |
| 提交数 | 1,201,500 | 451,500 |
| 整体事务 P99 | 6.98 ms | 11.47 ms |
| stock 事务 P99 | 6.38 ms | 10.33 ms |
| 前台 CPU | 498.12 s | 361.67 s |
| 前台 WAL | 236.07 MB | 213.56 MB |
| 前台至排空 | 43.44 s | 29.87 s |

三轮前台吞吐提高 47.9%–56.6%，至排空时间缩短 29.8%–31.2%。写出的 Delta 记录数和命中行完全相同。前台开始后累计 SST 写入的三轮相对变化为 +52.3%、−0.2%、+13.7%，SST 压缩成本仍有波动。两档六次的最终 Index 均为 3,301,768 条，排空后 Delta 为零，重开摘要相同。4 条一组只放在按业务允许批量提交的吞吐档，事务尾延迟及回滚边界随提交粒度变化。

另用 4 条一组在默认规模跑了一次故障恢复。预置阶段先持久化 CSNLOG，然后在活跃 Delta memtable 仍有 1,349,527 条记录时同步 WAL 并直接退出。恢复后 Index、Delta、CUDesc 分别为 3,301,768、2,799,295、2,432 条，均与独立预期一致，摘要为 `4508906915286101508`。

### GaussDB 对照脚本

对照脚本每个逻辑客户端使用一个租户，先 COPY 同一份基础数据、建相同主键，再并行追加相同批次。允许准备 500 路输入，运行时默认启用至多 64 个客户端。追加默认用多行 INSERT，可改用 COPY 测同一数据的两种加载方式。脚本在每组测量前核对 `fsync=on` 和表实际存储选项，COPY、批量 INSERT、建主键和轻量归并分别在执行会话设置 `synchronous_commit=on`。每组记录主键访问方法、每轮轻量归并返回的 CU 数和末轮是否返回零。输入文件保留 SHA-256，执行端逐批检查影响行数，归并前后核对键域、值和 payload 摘要。以本地替身验证过两种追加方式、归并达到轮数上限、错误配置拦截和 500 路输入限流。[SQL 对照脚本](../../gaussdb-read-reference/test/run_clsm_v3_ingest.py)

```sh
ref="../gaussdb-read-reference/test"
python3 "$ref/run_clsm_v3_ingest.py" prepare --root="$run_dir/shared-input" \
  --clients=500 --seed-rows=60000 --batch-rows=2000 --batches=1
```

这份追加夹具按 `order_line` 的默认数量准备 3,000 万基础行和 100 万追加行，基础行数取原生成器区间 5–15 条订单行的期望值。测试字段与租户键使用脚本自己的确定性模型。完整默认 SQL 轨迹保留原 TPC-C 的键和字段。

具备现场环境时，使用同一输入目录启动对照。交换执行先后用 `--first v3`，另换表前缀和输出目录。用 `--append-method copy` 测带主键的并行 COPY。

```sh
python3 "$ref/run_clsm_v3_ingest.py" run --input="$run_dir/shared-input" \
  --output="$run_dir/clsm-v3-insert" --prefix=clsm_ingest_insert \
  --database="$database" --port="$port" --host="$host" --first clsm \
  --active-clients=64
```

实际 V3 的 heap/索引 CPU、XLOG 和磁盘布局只依据源码预测。RocksDB 加速开关仍是 RocksDB 内部对照，V3 的端到端相对吞吐留空。

现场脚本可重复传入 `--metrics-node dn_name`，在各采样数据节点检查 `fsync`，并记录 COPY、建索引、持续追加和归并各阶段的 XLOG 位置差。`--kvstats-group group_name` 会在同一组阶段边界保存各桶、各列族的 SST 和压缩统计原表。XLOG 数字包含同一节点上的其他活动，SST 统计覆盖共享列族，宜在空闲测试集群用同一节点集合完成两组对照。采样查询在阶段计时外执行。主键访问方法须符合本组模式。实际重启或恢复完成后，用同一表前缀和输入目录、一个新的输出目录，加 `--audit-only` 复核两组键域、数值和 payload 摘要。测试脚本的这些入口已用本地替身覆盖。[数据节点 XLOG 函数](../../gaussdb-read-reference/access/transam/xlogfuncs.cpp#L319) · [节点组列族统计](../../gaussdb-read-reference/access/clsm/clsmstats.cpp#L88)

## 原始日志摘录

```text
RESULT PASS mode=tpcc-storage clients=4 flush_batch_rows=0 offline_index_skip_unique=0 phases=all pipeline_seconds=119.800583 total_seconds=121.253272 concurrent=4
RESULT PASS durable_seconds=6.71947 reopen_seconds=0.310371 index=283539 delta=0 digest=4678393511126520147 cleanup=1 audit_seconds=0.635822 WAL=1 sync=0
latency table=8 transactions=832 p99_us=17867.8 delta_next=12841017
WAL_SYNCED_BEFORE_EXIT delta_active_entries=300358
RESULT PASS WAL recovery index=283539 delta=545362 digest=16032753955485617793
WAL_SYNCED_BEFORE_EXIT delta_active_entries=172422
RESULT PASS WAL recovery index=283539 delta=417426 digest=17946460019487745513
phase=old_snapshot_across_merge_and_compaction PASS
phase=prepared_restart recovered=2 committed=1 aborted=1 PASS
phase=xlog_redo records=310 seconds=1.565436 PASS
phase=seed_index rows=262144 sst_bytes=2868891 PASS
verify=after-native-reopen cf=index range_rows=524288 PASS
verify=after-native-reopen cf=delta range_rows=262144 PASS
index_sample seed_rows=262144 samples=4096 probe_mean_us=13.092 put_and_apply_mean_us=325.068
index_write_sample write_thread_wait_mean_us=300.705 write_wal_mean_us=1.592 write_memtable_mean_us=6.539
27 scenarios PASS
```

第一轮压缩包含前台、重开、`time -v`、输入校验及交错脚本。`run-workload-matrix.sh` 和 `run-iterator-candidate.sh` 使用同一模拟器分别配原版引擎与迭代器补丁。原版对照可从 `6559f29` 建立独立工作树，再应用当轮模拟器改动。[第一轮原始日志和脚本](/home/cky/.cache/gaussdb-tpcc-tuning.jg2Cw1/gaussdb-tpcc-tuning-logs.tar.gz)

第二、三轮压缩包含本轮全部交错测试、两次性能采样、CPU 与 I/O 统计、SQL 验证、断点恢复、回归和候选补丁。恢复候选可先在独立工作树依次应用 `serial-small-candidate.patch` 和 `serial-single-record-candidate.patch`。纯 WAL 候选用独立的 `wal-only-candidate.patch`。[第二、三轮原始日志和脚本](/home/cky/.cache/gaussdb-tpcc-iteration2.KcvhC9/gaussdb-tpcc-iterations-2-3.tar.gz)

64 客户端入库原始日志包含批次矩阵、Delta 门槛、Index 迭代器候选、全链路开关对照、有存量 Index 的追加、写线程计时和回归输出。SQL 替身日志只用于验证脚本流程和数据校验。[入库原始日志](/home/cky/.cache/gaussdb-clsm-v3.kgB1Gr/clsm-v3-ingest-logs.tar.gz)

写组容量与线程局部让步的 17 次运行均通过 WAL 重开校验。压缩包还包含前台阶段的原始 CPU 样本、调用栈、短自旋循环指令采样和 27 项回归日志。[写组实验原始日志](/home/cky/.cache/gaussdb-write-groups.SJf4Qz/write-groups-logs.tar.gz)

短自旋对照的 18 次运行均通过 WAL 重开校验。压缩包包含前台进程 CPU 和上下文切换原始数据、交错脚本、实验补丁及最终回归输出。[短自旋实验原始日志](/home/cky/.cache/gaussdb-write-spin.LhZyP3/write-spin-logs.tar.gz)

本轮压缩包含 15 次写组唤醒实验、9 次带存量主键的 bucket 对照、6 次全链路实验、27 项模拟器回归及 SQL 替身结果。包内含候选补丁、交错执行脚本、汇总脚本和替身夹具。[本轮原始日志和复跑脚本](/home/cky/.cache/gaussdb-write-wakeup.66I7Xb/write-wakeup-and-bucket-logs.tar.gz)

默认规模压缩包包含 6 次 100 万行入库和排空实验、6 次完整混合回放、活跃 memtable 的 WAL 恢复、34 项模拟器回归、SQL 替身限流及逐桶 Delta SST 与水位探针输出。[默认规模原始日志和复跑脚本](/home/cky/.cache/gaussdb-bucket-local.XHPhrd/default-scale-tuning-logs.tar.gz)

末批归并水位的原始记录如下。压缩包包含六次默认规模交错对照、逐文件审计、35 项模拟器回归、混合负载重开、同步 WAL 后直接退出及恢复、候选补丁和运行脚本。[末批归并原始日志](/home/cky/.cache/gaussdb-delta-frontier.PyQLny/delta-frontier-logs.tar.gz)

```text
p1-baseline-db files=16 bytes=15733503 entries=1760000 deletions=880000 range_deletions=0 raw_value_bytes=140800000
p1-candidate-initial-db files=0 bytes=0 entries=0 deletions=0
p2-baseline-db files=16 bytes=15734128 entries=1760000 deletions=880000 range_deletions=0 raw_value_bytes=140800000
p2-candidate-initial-db files=0 bytes=0 entries=0 deletions=0
p3-baseline-db files=16 bytes=15733589 entries=1760000 deletions=880000 range_deletions=0 raw_value_bytes=140800000
p3-candidate-initial-db files=0 bytes=0 entries=0 deletions=0
phase=delta_reclaim_old_snapshot rows=539 PASS
verify_full=reopen index_rows=539 delta_rows=0 cudesc_rows=70 cu_payload_bytes=68992 PASS
WAL_SYNCED_BEFORE_EXIT delta_active_entries=1349527
RESULT PASS WAL recovery index=3301768 delta=2799295 digest=4508906915286101508
35 scenarios PASS
```

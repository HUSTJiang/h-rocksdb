# Stage4 默认关闭的加速选项

基线为 `018f854`。本轮核对基线中默认关闭的 14 个 Index、CUDesc 和 Delta 加速选项。基线已默认开启的能力沿用原配置。最终代码将两个候选设为新建 DBOptions 的默认值，分别受 Index 和 CUDesc 总开关控制。加载旧 OPTIONS 时保留其中已保存的值，调用者也可以显式关闭。

## 逐项结果

百分比为三组配对变化的中位数。读专项的收益取自实际触发对应路径的布局。Setup、Insert、Delete 回放使用 GaussDB RocksDB 事务接口，本地 WAL 和本地 SST。回放不覆盖 GaussDB 集群的读路径与远端文件系统时延。

| 开关 | 成对测量中的主要变化 | 取舍 |
| --- | --- | --- |
| `delta_cf_cu_fast_index` | 2,048 个活跃 CU 点查 +12.7%，16 个活跃 CU 点查 −38.8%，短回放 Insert −3.3%，后两项三轮均回退 | 移除分片哈希和专属计数。保留有序 CU 目录、线程本地定位以及生命周期统计。 |
| `enable_index_cudesc_l0_interval_route` | Index 分组重叠布局未命中点查 +54.8%，命中点查 −6.7%，点查与短扫混合 −4.9%。全域重叠布局命中点查也三轮回退 | 移除 Index 和 CUDesc 的开关与启动分支。Delta 默认使用的同一目录继续工作。 |
| `enable_index_cudesc_level_route` | Index L1 有 12 个 SST 时未命中点查 +14.0%，混合读 +1.1%，短扫有波动 | 保留显式开启。 |
| `enable_index_cf_l0_filter_first` | 全域重叠的 L0 混合读 +12.2%，命中点查 +7.6%，未命中点查 +15.3%。分组重叠时混合读 +2.4% | 新建 DBOptions 默认开启，保留显式关闭。 |
| `enable_index_cf_scan_resident_l0_metadata` | INDEX 和 FILTER 由 block cache 管理时，短扫 +46.6%，混合读 +53.1% | 保留显式开启。已打开 filter-first 时也会固定合格的 L0 元数据，短扫开关可独立用于关闭 filter-first 的配置。 |
| `enable_index_cf_latest_value_cache` | 4,096 热键点查 +459.2%。宽域点查 −6.3% | 保留显式开启，适合热点重复读取。 |
| `enable_index_cf_latest_value_cache_multiget` | 修正基准批次分配后，在双方均启用 Index 最新值缓存的条件下，热点 MultiGet +535.3% | 保留显式开启。 |
| `enable_cudesc_cf_latest_value_cache` | 热点命中点查 +1,062.6%，宽域重复点查 +11.9%。现有门控仅服务符合约束的最新值读取 | 保留显式开启。 |
| `enable_cudesc_cf_bloom_filter` | 8 个 L0 SST 下命中点查 +159.2%，未命中点查 +533.8%。512,000 条记录共增加 640,552 字节的过滤器。列扫吞吐 +0.07%，有界短扫吞吐 −7.75%、P99 −57.8%，该短扫单阶段仅约 20 毫秒 | 新建 DBOptions 默认开启，保留显式关闭。 |
| `enable_cudesc_cf_column_partitioner` | 无 Bloom 时未命中点查 +173.0%，列扫基本持平。开启 Bloom 后未命中点查 +20.8%，列扫变化 0.0%。两种配置的六组 compaction 均变慢，典型文件数由 18 增到 32 | 移除按列切分实现。 |
| `enable_cudesc_cf_cu_fence` | Bloom 已开启时，对 CU 范围分离的 SST，命中点查 +19.7%，未命中 +117.6%，有界扫描 +112.9% | 保留显式开启。 |
| `enable_cudesc_cf_cu_file_route` | 全局 CU fence 已开启时，列之间 CU 范围错开的布局上，命中点查 +246.0%，有界扫描 +69.6% | 保留显式开启。 |
| `enable_cudesc_cf_cu_block_route` | reader 持有 INDEX 时未命中点查 +11.9%。INDEX 由 block cache 管理时，命中点查 +13.9%，未命中结果波动较大 | 保留显式开启。两种元数据放置都能构建目录。 |
| `enable_cudesc_cf_data_block_point_hash` | 固定两组 restart interval 均为 2 后，命中点查 −0.6%，未命中 −19.9%，后者三轮均回退 | 移除 GaussDB 开关与强制 restart interval 的逻辑。保留通用数据块格式的编解码能力。 |

四个已移除选项的名称只由旧 OPTIONS 解析器识别，保存新配置时省略这些字段。旧 CUDesc OPTIONS 中曾序列化派生工厂 `CudescColumnPartitioner`，读取该名称时恢复为空工厂，SST 的键域和读格式照常使用。原 Index/CUDesc L0 路由的诊断属性随该路径移除，Delta 的消费与内存统计仍可读取。

## 缩短写入回放

Index filter-first 和 CUDesc Bloom 同时开启后的三组写入回放中，Setup、Insert、Delete 吞吐配对中位变化分别为 −0.56%、+0.43%、−0.21%。SST 写出为 −0.01%，安全水位至物理释放 P95 为 −0.33%，该短轨迹每轮仅观测到一个符合统计条件的物理释放文件。Insert stall 的三组变化为 −19.73%、+21.67%、+30.24%，阶段吞吐和 P99 没有同向退化。实际清理后的代码使用原始完整轨迹单独验收。

## 最终组合完整回放

最终 Release 二进制与 `018f854` 以 A/B、B/A 的顺序各配对一次。每轮新建数据库，64 个工作线程执行 2,304 万行 Setup、1,280 万个 Insert 事务和 471.86 万个 Delete 事务。Setup 吞吐以一次入库的行数除以 COPY 和建主键的总耗时。四轮均完成消费计数和 SST 校验和检查。落盘 OPTIONS 确认基线的两个候选均关闭，最终版均开启。

| 指标 | 基线中位值 | 最终版中位值 | 第 1 对变化 | 第 2 对变化 |
| --- | ---: | ---: | ---: | ---: |
| Setup 行/秒 | 392,160 | 415,168 | +2.34% | +9.66% |
| Insert 事务/秒 | 188,083 | 186,867 | −0.60% | −0.69% |
| Delete 事务/秒 | 73,265 | 71,313 | −0.32% | −4.91% |
| COPY P99，毫秒 | 111.13 | 98.36 | −7.61% | −15.45% |
| 建主键 P99，微秒 | 193.5 | 183.5 | −2.14% | −8.00% |
| Insert P99，微秒 | 477.5 | 481.0 | +1.26% | +0.21% |
| Delete P99，毫秒 | 3.963 | 3.983 | −1.79% | +2.93% |
| COPY stall 累计秒数 | 18.16 | 18.35 | +11.66% | −8.60% |
| 建主键、Insert、Delete stall | 0 | 0 | 0 | 0 |
| Delta 首次 DATA flush，MiB | 2,260.7 | 2,271.3 | +1.44% | −0.48% |
| Delta compaction 写出，MiB | 177.5 | 60.7 | −95.41% | −53.49% |
| Delta 总 SST 写出，MiB | 2,438.2 | 2,332.1 | −2.85% | −5.75% |
| Delta 总 SST 写出 / 首次 DATA flush | 1.078 | 1.027 | −4.22% | −5.30% |
| Delta 采样峰值实占，MiB | 2,187.7 | 2,062.0 | −0.67% | −10.40% |
| 消费提交到采样安全水位 P50，秒 | 38.90 | 36.25 | −2.54% | −10.57% |
| 消费提交到采样安全水位 P95，秒 | 61.36 | 63.10 | +0.41% | +5.34% |
| 采样安全水位到物理释放 P50，秒 | 6.42 | 4.08 | −55.82% | +4.93% |
| 采样安全水位到物理释放 P95，秒 | 7.95 | 4.08 | −55.82% | −40.00% |

两组 Setup 提升都来自建主键阶段，COPY 吞吐一轮降低、一轮提高。Insert 两轮均低约 0.6% 至 0.7%。完整 Delete 回放的第二组慢 4.91%，三组短回放在 −0.61% 至 +0.88% 之间。完整 Delete 开始时及期间的 flush 和 compaction 事件记录中，四个分片的 Index L0 均最多 2 个文件，低于 filter-first 的 8 文件门槛。Delete 前台以 Index 查询和 Delta 处理为主。这些数据不足以将 Delete 波动归因到两个新默认。

首次 DATA flush 波动小，Delta 总写出差异主要来自各轮实际发生的 compaction。两个新默认都作用于 Index 或 CUDesc，完整轨迹包含并行消费与后台 compaction。本轮把 Delta 写出减少记录为组合回放的观察值。每次安全水位比较包含 160 个已消费 CU，四轮的安全水位到物理释放分别有 5、5、4、6 个完整覆盖的 SST 样本（A1、B1、B2、A2 顺序）。物理释放按文件系统分配及已 unlink 的文件描述符采样。样本量较小，释放 P95 只用于说明本次观测。

## 正确性

清理后以包含 LZ4 和 Zstd 的 Debug 构建运行六套相关回归，共 567 项通过。测试覆盖 Index/CUDesc 点查和短扫、事务快照与回滚、Delta 生命周期、并发写入与 flush、本地 WAL 恢复以及 secondary catch-up。短扫元数据测试显式关闭 filter-first 后测量专属开关，以校验两组扫描结果与缓存计数。

XLOG 模拟器生成 12,000 行数据，以独立实例接收并重放 WAL 和 MANIFEST 的 XLOG 记录。两个新默认生效和 `--native` 关闭总加速两种配置都通过。各轮重做端重开后通过 24,060 次点查和各表范围扫描核对。模拟器按照生效的 CUDesc Bloom 配置校验开库状态。日志为 `final-xlog-redo.log` 和 `final-xlog-redo-native.log`。

进程崩溃注入覆盖三种恢复场景。原生 WAL 场景在退役旧 DATA 文件后写入并同步同键新版本，重开后核对旧 DATA 继续缺失、新版本可读、另一 CU 完整。事务场景在 checkpoint 完成后终止进程并提交恢复的 prepared 删除，以及在 checkpoint 的 Delta flush 回调中终止进程并回滚 recovered prepared 删除。两个场景分别验证 Delta 的 300 行删除与 300 行保留，以及完整的 300 行 Index。另一个只 flush 的事务控制探针在基线和最终版均出现相同现象，普通读能找到 300 行 Index，事务读返回 0 行。该对照探针不计作通过的崩溃用例。日志分别为 `final-process-crash.log`、`baseline-process-crash.log` 和 `final-process-crash-first.log`。

用基线二进制生成同时开启 CUDesc 列分区和 exact-entry point hash 的数据库。新版以严格模式加载旧 OPTIONS，打开数据库并验证 SST 校验和，对全部 2,048 个键比对点查和迭代返回值。验证日志为 `final-legacy.log`。

## 测量与原始记录

证据目录为 `bench_logs/gaussdb-default-off-audit-20261129/`。缩短回放为 64 个 COPY CU、每线程 25,000 次 Insert 和 9,216 次 Delete，线程数维持 64。现场依次运行 A/B、B/A、A/B，各轮使用独立数据库目录。主机提供 40 个可用逻辑 CPU，使用本地 NVMe 上的 ext4。原始日志记录阶段吞吐和延迟、stall、SST 文件事件、回收样本和实际持久化选项。

- `README.md`、`baseline-revision`、`build-benchmarks.sh` 记录构建与复现入口。
- `read-screen.tsv`、`read-supplement.tsv` 和 `read-decisions.tsv` 汇总读专项。修正后的 MultiGet 结果位于最后一份。试验数据目录分别为 `read/`、`read-supplement/` 和 `read-decisions/`。
- `delta-fast-index/` 和 `filter-bloom-combined/` 保存短写入回放。
- `full-final/comparison.tsv` 保存完整配对，`summary.jsonl` 保留各轮的原始统计，`index-l0-events.tsv` 记录各分片的阶段 L0 状态。`full-final/` 同时保存原始回放、引擎 compaction 和退役证明、持久化选项、主机与 I/O 采样日志。

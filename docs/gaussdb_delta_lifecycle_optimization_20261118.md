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

当前提交采用 **1 MiB 默认写组上限**，已运行正确性回归。下面的完整轨迹、单项和集中/稀疏性能结果来自已归档的基线、此前的 4 MiB 组合版及其实验构建，用于说明各机制和波动来源。当前提交的 64 并发性能仍待用同一轨迹复测。

### 口径

- 新负载已按固定轨迹完整跑过。原版普通 LSM、GDCT 和旧优化版不再重跑，只引用已有日志，并在文末标明历史口径。
- 每轮使用 4 个 DB、64 个工作线程、256 MiB Delta memtable、64 MiB SST 目标和本地 WAL/MANIFEST；Release、`PORTABLE=ON`，其余保持默认配置。
- 每轮工作量：2,304 万行 COPY、1,280 万笔 Insert 事务、4,718,592 笔 Delete 事务。Setup 为 2,304 万行除以 COPY 与建主键合计耗时。
- 吞吐按各阶段完成量除以阶段耗时；尾延迟为该阶段逐批/逐事务采样的 P99（COPY 为单批，建主键为逐行，Insert/Delete 为单事务）。
- 基线为 `fba91e4` 加同一份测量补丁；组合版为基线加 `combined.patch`。两轮顺序分别为 `baseline-2 → combined-1` 和 `combined-2 → baseline-3`，用于观察机器漂移。
- 下文性能结果对应 `cu-bench-baseline` 和曾经启用 4 MiB COPY 写组扩张的 `cu-bench-combined`。每轮二进制 SHA-256 随原始结果存档。恢复原写组规则后尚未重跑性能轨迹。提前结束退役扫描的候选按 `threshold-from-combined.patch` 独立构建，保留为实验补丁。
- Delta DATA flush 字节取所有 DATA flush 文件的实际写出量；compaction 字节只计 Delta DATA compaction 输出；总 SST 包含 DATA/consume 的 flush 与 compaction。峰值实占取 4 个 DB 的物理 `st_blocks` 峰值。

### 64 并发两轮配对：吞吐与尾延迟

| 阶段 | 基线-2 | 组合-1 | Δ1 | 基线-3 | 组合-2 | Δ2 | 两轮合计 Δ |
|---|---:|---:|---:|---:|---:|---:|---:|
| Setup（万行/秒） | 41.70 | 51.24 | +22.9% | 40.75 | 45.77 | +12.3% | **+17.3%** |
| COPY（万行/秒） | 94.82 | 109.69 | +15.7% | 81.09 | 134.61 | +66.0% | **+38.3%** |
| 建主键（万行/秒） | 74.42 | 96.14 | +29.2% | 81.93 | 69.34 | −15.4% | +3.3% |
| Insert（万事务/秒） | 32.83 | 29.48 | −10.2% | 30.41 | 34.48 | +13.4% | +0.7% |
| Delete（万事务/秒） | 10.45 | 9.97 | −4.6% | 10.25 | 8.67 | −15.4% | **−10.4%** |
| COPY 单批 P99 | 413.11 ms | 166.81 ms | −59.6% | 438.89 ms | 1,955.74 ms | +345.6% | 不稳定 |
| 建主键逐行 P99 | 69 µs | 69 µs | 0.0% | 68 µs | 73 µs | +7.4% | 基本持平 |
| Insert 事务 P99 | 225 µs | 370 µs | +64.4% | 300 µs | 255 µs | −15.0% | 不稳定 |
| Delete 事务 P99 | 3,425 µs | 3,332 µs | −2.7% | 3,564 µs | 3,334 µs | −6.5% | 略降 |

COPY 和 Setup 两轮均为正收益，COPY 合计提升 38.3%。Insert 两轮方向相反，合计仅 +0.7%，不能声称提升；Delete 两轮均为负，合计 −10.4%，是当前最明确的吞吐回退。COPY 的尾延迟也不稳定：第一轮 P99 明显下降，第二轮出现约 1.96 s 的单批长尾。

### 64 并发两轮配对：写入量、实占与回收

| 指标 | 基线-2 | 组合-1 | 基线-3 | 组合-2 | 两轮合计 |
|---|---:|---:|---:|---:|---:|
| Delta DATA flush 写出 | 2.504 GB | 2.366 GB | 2.492 GB | 2.352 GB | **4.996 → 4.718 GB（−5.6%）** |
| Delta DATA compaction 写出 | 10.87 MB | 200.27 MB | 204.77 MB | 201.25 MB | 215.6 → 401.5 MB（+86.2%） |
| Delta 总 SST 写出 | 2.515 GB | 2.567 GB | 2.697 GB | 2.553 GB | 5.212 → 5.120 GB（−1.8%） |
| SST 峰值实占 | 2.375 GB | 2.391 GB | 2.580 GB | 2.461 GB | 4.955 → 4.853 GB（−2.1%） |
| 前台耗时 | 139.40 s | 135.72 s | 144.65 s | 141.86 s | 284.05 → 277.59 s（−2.3%） |
| 排空耗时 | 13.02 s | 29.97 s | 19.26 s | 11.89 s | 32.28 → 41.86 s（+29.7%） |
| 前台至排空 | 152.42 s | 165.69 s | 163.91 s | 153.76 s | 316.33 → 319.45 s（+1.0%） |

flush 减量在两轮中都很稳定，均为约 −5.6%，说明编码前淘汰和分组编码确实减少了首次落盘。总 SST 和峰值实占的方向随 compaction 触发而翻转：第一轮基线只写了 10.87 MB DATA compaction，组合版写了 200.27 MB；第二轮两侧都写了约 200 MB。两轮合计后总 SST 仅 −1.8%，峰值 −2.1%，但端到端总耗时 +1.0%，没有稳定净收益。

### 消费提交到安全水位、再到物理释放

| 指标（P50 / P95） | 基线-2 → 组合-1 | 基线-3 → 组合-2 | 结论 |
|---|---|---|---|
| 消费提交至采样安全水位 | 31.19 / 44.64 s → 22.45 / 44.94 s | 28.96 / 43.86 s → 31.78 / 54.39 s | 不稳定，第二轮变慢 |
| 采样安全水位至物理释放 | 2.02 / 8.58 s → 7.76 / 7.76 s | 12.25 / 12.25 s → 10.82 / 10.82 s | 不稳定，第一轮变慢 |
| 消费提交至物理释放 | 44.90 / 47.69 s → 21.18 / 21.26 s | 25.00 / 35.57 s → 22.04 / 52.28 s | P50 两轮均改善；P95 第二轮变慢 |

提交至物理释放的 P50 两轮分别下降 52.8% 和 11.9%，安全水位至物理释放的 P50 一轮变慢、一轮变快。每轮只有 3–7 个符合该回收时延统计口径的完整文件，个别文件即可改变 P95。FULL 轨迹中组合版目录直接证明的字节为 0 和 2.56 MB，其余主要走逐键精确校验。证明 CPU 下降 22.4% 和 27.1%，读块字节的差值为 +39.3% 和 −5.7%。

### 集中与稀疏消费

| 场景 | 指标 | 基线-2 | 组合-1 | 说明 |
|---|---|---:|---:|---|
| 集中消费 | Setup（万行/秒） | 311.65 | 366.79 | COPY 为主 |
| 集中消费 | consume（万行/秒） | 1,117.68 | 1,078.03 | 基本持平 |
| 集中消费 | 提交至安全水位 P50/P95 | 205 / 403 ms | 264 / 266 ms | P50 变慢 |
| 集中消费 | 安全水位至释放 P50/P95 | 204 / 406 ms | 1 / 203 ms | 明显加快 |
| 集中消费 | 提交至释放 P50/P95 | 409 / 590 ms | 265 / 267 ms | 加快 |
| 集中消费 | 退役证明 CPU | 942 ms | 205 ms | 目录证明生效 |
| 集中消费 | 目录证明文件字节 | 0 | 188.8 MB | 16 个检查文件中 12 个整文件退役 |
| 集中消费 | DATA 重写 | 0 | 0 | 两侧均零重写 |
| 稀疏消费 | Setup（万行/秒） | 351.04 | 375.52 | COPY 为主 |
| 稀疏消费 | consume（万行/秒） | 1,102.56 | 1,066.31 | 基本持平 |
| 稀疏消费 | 提交至安全水位 P50/P95 | 417 / 622 ms | 278 / 670 ms | 不稳定 |
| 稀疏消费 | 部分文件数 | 16 | 16 | 均未整文件退役 |
| 稀疏消费 | 部分文件提交至 unlink P50 | 1,087 ms | 971 ms | 略快 |
| 稀疏消费 | DATA compaction 重写 | 52.9 MB | 52.9 MB | 没有空间收益 |
| 稀疏消费 | Delta DATA flush | 263.2 MB | 251.8 MB | −4.3% |

集中消费的目录在首轮将证明 CPU 从 942 ms 降到 205 ms，提交至释放 P50 从 409 ms 降到 265 ms，两侧 DATA 重写均为零。稀疏消费两侧各重写 52.9 MB，整文件退役为零。52.9 MB 是输出写入量，空间滞留应看排空实占和部分文件物理释放时延。

### 三项优化的单项对照

以下为 `directory2`、`flush`、`copy` 三个单项构建的首轮 FULL 数据。此批次共享前后的基线，INFO 日志显示其中有的运行触发了约 200 MB 的 DATA compaction，吞吐差值包含这项离散成本。

| 构建（单轮） | Setup | COPY | 建主键 | Insert | Delete | DATA flush | DATA compaction | 总 SST | 峰值实占 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| baseline-2 | 41.70 | 94.82 | 74.42 | 32.83 | 10.45 | 2.504 GB | 10.87 MB | 2.515 GB | 2.375 GB |
| directory2 | 47.20 | 86.50 | 103.89 | 27.41 | 10.04 | 2.465 GB | 171.5 MB | 2.637 GB | 2.491 GB |
| flush | 49.08 | 130.51 | 78.67 | 30.38 | 9.60 | 2.351 GB | 199.7 MB | 2.551 GB | 2.389 GB |
| copy | 39.20 | 82.83 | 74.40 | 26.65 | 10.37 | 2.492 GB | 202.3 MB | 2.694 GB | 2.491 GB |
| combined-2 | 45.77 | 134.61 | 69.34 | 34.48 | 8.67 | 2.352 GB | 201.2 MB | 2.553 GB | 2.461 GB |

单项 flush 将首次 DATA 写出从 2.504 GB 降至 2.351 GB，约 200 MB 的 compaction 抵消了这轮总 SST 收益。目录单项在这轮 FULL 轨迹的整文件证明命中为 0 字节。COPY 单项的 P50/P95 为 30.1/44.8 ms，基线为 39.3/56.0 ms，而 P99 从 413 ms 升到 767 ms，累计写停顿从 57.4 s 升到 78 s。这里累计停顿按 4 个 DB 求和。

第二批的顺序为基线-A、COPY 单项、flush 单项、目录单项、基线-B。吞吐单位为万行或万事务/秒，字节量为十进制 MB。

| FULL 复测 | Setup | COPY | Insert | Delete | DATA flush | DATA compaction | 总 SST | 峰值实占 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 基线-A | 43.94 | 96.60 | 31.95 | 10.21 | 2,465.90 | 202.91 | 2,668.82 | 2,464.04 |
| COPY 单项 | 38.60 | 77.90 | 35.18 | 9.24 | 2,407.44 | 199.75 | 2,607.20 | 2,517.14 |
| flush 单项 | 39.29 | 79.68 | 37.23 | 9.22 | 2,315.69 | 199.75 | 2,515.45 | 2,430.28 |
| 目录单项 | 46.33 | 110.43 | 27.47 | 9.39 | 2,500.01 | 3.72 | 2,503.74 | 2,372.62 |
| 基线-B | 38.65 | 82.90 | 34.17 | 10.33 | 2,464.66 | 202.14 | 2,666.81 | 2,500.65 |

复测时，两轮基线的首次 DATA flush 均约 2.465 GB，flush 单项写 2.316 GB（约 −6.1%）。该轮三者的 DATA compaction 均约 200 MB，首次减量保留到了总 SST。COPY 单项的单批 P50/P95 为 32.8/49.0 ms，低于两轮基线，但写停顿累计 82.7 s，COPY 吞吐也低于前后基线。目录单项的整文件证明仍为 0 字节，证明读块量 1.67 GB，证明 CPU 32.74 s。

### 集中消费复测与退役扫描上限

对相同输入按正序和逆序各运行一次。目录单项整文件证明均约 197.4 MB，证明线程 CPU 分别为 299/237 ms，基线为 968/948 ms。目录单项的提交至物理释放 P50 为 714/269 ms，基线为 504/759 ms，证明 CPU 的收益可重复，端到端释放延迟还会随安全水位和作业时机变化。flush 单项首次 DATA 写出约 251.7 MB，基线约 263.1 MB。COPY 单项 Setup 为 367.6/311.2 万行/秒，基线为 315.0/317.8 万行/秒。

集中和稀疏轨迹都在开始消费前 flush，因而首次 DATA 写出约 4.3% 的减量可直接归给分组编码。两种轨迹均保持 16 个 DATA SST，数据块从 274,288 个降到 66,240 个。FULL 包含 flush 与消费交叠，约 5.6% 的减量涵盖编码、消费过滤和文件边界变化。

退役扫描候选在已经遇到足够多存活字节、确认不可能超过现有 75% 局部重写门槛后停止扫描。全表原始键值字节来自表属性，属性缺失时继续精确扫描。整文件证明或局部重写仍沿用原有校验和安全水位。集中场景相对组合版，退役读块字节两轮均从 30.7 MB 降至 15.4 MB，证明 CPU 从 185/203 ms 降至 145/158 ms，两侧均零 DATA 重写。退役读量是 RocksDB 表块读取计数，另以设备采样观察实际 I/O。

在稀疏轨迹上，相对组合版的 52.35 MB，两轮退役读块量均降至 13.14 MB。证明 CPU 分别为 916/1,052 ms，组合版为 1,116/1,087 ms。局部下沉两侧各写 52.94 MB，排空实占均为 53.02 MB，部分文件释放 P50 分别为 1,136/1,206 ms，组合版为 1,553/1,089 ms。

FULL 轨迹按「组合 → 候选 → 候选 → 组合」运行，两个方向都保留完整的时延、回收样本和机器采样。阶段吞吐单位为万行或万事务/秒。

| 指标 | 第 1 对 组合 → 候选 | 第 2 对 组合 → 候选 |
|---|---:|---:|
| Setup | 49.82 → 46.33 | 42.29 → 50.19 |
| Insert | 31.09 → 31.50 | 34.17 → 29.69 |
| Delete | 9.99 → 10.21 | 10.36 → 10.46 |
| 退役读块字节 | 1,438 → 616 MB | 1,554 → 642 MB |
| 退役证明 CPU | 21.28 → 11.21 s | 23.66 → 10.93 s |
| DATA compaction 写出 | 2.18 → 264.21 MB | 201.97 → 199.73 MB |
| 前台至排空 | 145.95 → 165.65 s | 154.86 → 221.29 s |

退役扫描候选将读块量下降 57%–59%，证明 CPU 下降 47%–54%，局部与 FULL 的方向一致。两轮前台至排空都变慢，第一对出现不同规模的合并，第二对合并量相近但有明显的设备等待。当前默认实现保留通过组合版回归的三项优化，扫描上限作为独立补丁留存，FULL 配对明细见 `refinement/FULL/retirement-scan-pairs.jsonl`。

### 正确性与恢复

当前 1 MiB 版本通过 324 个回归用例和一次独立进程崩溃重开验证，另将写组边界用例重复运行 15 次。日志目录为 `bench_logs/gaussdb-delta-cu-candidates-20261120/`。

| 当前版本用例 | 结果 | 日志 |
|---|---|---|
| 默认写组边界 | 15 次重复通过。两个不同 CU 的批次在上限内同组并行，合计超出上限时各自成组。两种情况均复用解析结果并校验提交后的数据。 | `default-group-focused.log` |
| Delta CU 回归 | 137 个通过，覆盖原生与 GaussDB 快照、同键多版本、保存点、整文件摘除、局部范围和 flush 后重开。 | `default-group-delta.log` |
| DBWrite、WriteBatch | 37 和 24 个通过，WriteBatch 另有 2 个既有禁用用例。 | `default-group-db-write.log`、`default-group-write-batch.log` |
| DBBasic 定向用例 | 5 个通过，覆盖 DATA flush 压缩、子批计数与恢复、共享块缓存和 GaussDB 原生键路径。 | `default-group-gaussdb-basic.log` |
| CacheEntryRoleStats | 1 个通过，覆盖 INFO 与 DEBUG 下周期统计扫描。 | `default-group-cache-stats.log` |
| CompactionPicker、EventLogger | 118 和 2 个通过，覆盖合并选取和事件日志级别。 | `default-group-compaction-picker.log`、`default-group-event-logger.log` |
| 退役后崩溃重开 | 整文件退役后写入并同步较新的 WAL 版本，进程收到 SIGKILL。重开后已退役版本保持不可见，新版本和未消费 CU 正确，SST 校验通过。 | `default-group-crash-reopen.log` |

下表记录此前 4 MiB 组合版的回归与恢复测试。

| 测试 | 结果 | 日志 |
|---|---|---|
| Debug CTest | 本轮选定 3,160 个回归用例，3,152 个通过，8 个 Disabled 跳过，182 s | `bench_logs/gaussdb-delta-cu-candidates-20261120/final-ctest.log` |
| Delta 专项 | 137 个用例通过，覆盖同键多版本、快照保留、保存点回滚、整文件退役、partial extent mask、COPY 反压回退、退役后重开和旧快照 | `final-focused.log` |
| 模拟 XLOG redo | 12,000 行，包含 prepared 事务、保存点和未 flush 尾部，重开校验通过 | `final-xlog-redo.log` |
| 完整导入与重开 | 24 万行导入、搬迁、排空、reopen 和 checksum 通过 | `final-xlog-full-ingest.log` |
| 崩溃重开 | 已退役 DATA 保持不可见，较新的 WAL 版本可恢复 | `directory-crash-reopen.log` |
| 旧 WAL 控制用例 | 基线和组合版均通过 checkpoint 及其进行中终止场景。两者在只完成 flush 即终止的旧用例均复现 Index 事务可见性失败，原始 Index 数据还在。 | `portable-crash-control-comparison.log` |
| 退役扫描上限候选 | 6 个退役及持久消费定向用例通过 | `threshold-focused.log` |

### 历史参照（不重跑）

下表取自不同日期的 64 并发纯 RocksDB 历史日志，仅作版本参照。

| 版本 | Setup（万行/秒） | Insert（万事务/秒） | Delete（万事务/秒） | 口径 |
|---|---:|---:|---:|---|
| 旧优化版（日志调整前） | 44.10 | 29.67 | 9.37 | `bench_logs/gaussdb-delta-retirement-20261120/historical-throughput/summary.tsv` 单轮 |
| 旧优化版（日志调整后） | 38.67 | 29.35 | 10.01 | 同上 |
| GDCT | 23.24 | 14.51 | 6.25 | 同上 |
| 原版普通 LSM | 22.21 | 16.93 | 5.23 | 同上 |

历史日志中的 `current` 行对应 `fba91e4` 的两轮测试。本轮组合版的吞吐见当前配对表。

### 波动来源与复测

- **DATA compaction 是总写出波动的主要来源。** 组合版第一轮的一次 7 个 L0 加 21 个 L4 文件合并写出 199.7 MB，耗时 5.50 s，单线程 CPU 为 5.46 s。配对分析保留发生大合并的轮次，单列 L0 输入、L4 输入、DATA 输出与前台或排空阶段。两轮总 SST 的差值分别为 +2.1% 和 −5.3%。
- **FULL 的消费偏斜是固定输入。** COPY 发布条件让 DB 0 和 DB 1 各消费 288 万行，Insert 只向 DB 0 发布另外 320 万行。DB 0 占 896 万后台消费行中的 608 万行，日志中的大 DATA 合并也集中在 DB 0。复测保留该分布，用来检验热点分片的行为。
- **COPY 的 P95 和 P99 反映不同现象。** 两轮组合版 P95 由 56.0/60.8 ms 降至 52.5/52.5 ms，P99 从 413/439 ms 变为 167/1,956 ms。flush 单项的 P99 也达到 2,159 ms。日志中 COPY 期间出现 Delta 的 3 个 immutable memtable 停写，建主键期间还出现 Index 的 2 个 immutable memtable 停写。P99 波动需与后台压力按阶段核对，单凭写组上限无法解释。
- **Delete 回退还未归因。** 第一对在接近零的 Delete 停顿下仍有约 4.6% 回退。第二对组合版 Delete 阶段累计停顿约 6.5 s。前台业务 Delete 写入的是空值事件和 Index 删除，后台搬迁 consume 才使用批量 `TxnDelete`。两轮样本不足以把回退归到同一操作。
- **相同键轨迹会形成不同的阶段重叠。** FULL 中后台搬迁按 CU 发布后的墙钟延时取任务。首两轮 COPY 阶段的实际后台消费分别为基线 300 万/558 万行、组合版 90 万/156 万行。重复比较需同时报告阶段内实际消费量和合并输出。集中与稀疏子轨迹在 flush 完成后启动消费，可单独验证存储机制。
- **固定轨迹，记录调度。** 复测顺序交叉，同轮独占回放，数据库使用新目录。驱动记录时钟锚点、CPU 队列、I/O 等待、NVMe 指标和 RocksDB 停写、合并事件。回放结果按 Setup/COPY、建主键、Insert、Delete 和排空保留明细，P50/P95/P99 与前台至排空耗时一起比较。
- **基线和候选都遇到设备等待。** 退役扫描候选的第二轮排空 87.18 s。随后的基线复测也出现 80.52 s 排空，COPY P99 达 4.05 s。两次排空等待期间，同盘采样持续出现约 90%–96% 设备忙碌率、约 190 次/秒的设备 flush 请求，写带宽通常只有个位数 MB/s。两轮保留在对照中。设备 flush 请求没有进程归属，另存复测回放进程的 `*.proc-io.tsv` 供核对。

组合版首两轮的前台至排空时间为 316.33 → 319.45 s（+1.0%）。首次 flush 减量和集中消费的证明 CPU 有可重复收益，端到端净收益仍待验证。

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

历史数据的原始日志和构建补丁位于测试主机的 `bench_logs/`，当前源码的构建和回放使用上面的命令。历史归档入口如下。

- 构建与回放：`bench_logs/gaussdb-delta-cu-candidates-20261120/build-and-replay.sh`
- 配对驱动：`tools/gaussdb_delta_retirement_pairs.sh`
- 汇总脚本：`tools/gaussdb_delta_retirement_summary.py`
- 本轮两轮配对明细：`FULL/pairs.tsv`、`FULL/pairs-delta.tsv`、`FULL/summary-all.jsonl`
- 原始回放：`FULL/{baseline-2,combined-1,baseline-3,combined-2}.log`
- 退役证明：`FULL/*.retirement.txt`
- 集中/稀疏：`packed/summary.jsonl`、`sparse/summary.jsonl`
- 单项构建日志：`FULL/{directory2-1,flush-1,copy-1}.log`
- 交叉复测与主机采样：`refinement/{packed,sparse,FULL}/` 下的 `run-order.tsv`、`*.host`、`*.vmstat`、`*.iostat`、`*.engine.txt` 和 `summary.jsonl`
- 复测进程 I/O 的采样命令：`refinement/sample-replay-io.py SCRATCH FULL输出目录 baseline-a copy-a flush-a directory-a baseline-b`
- 正确性日志：`final-ctest.log`、`final-focused.log`、`final-xlog-redo.log`、`final-xlog-full-ingest.log`、`directory-crash-reopen.log`

```bash
export DELTA_BENCH_SCRATCH=/tmp/gaussdb-delta-retirement.LmcV8R
bash bench_logs/gaussdb-delta-cu-candidates-20261120/build-and-replay.sh build
# FULL 轨迹包含两轮配对和 directory2/flush/copy 单项
bash bench_logs/gaussdb-delta-cu-candidates-20261120/build-and-replay.sh FULL
# 集中/稀疏消费归因
bash bench_logs/gaussdb-delta-cu-candidates-20261120/build-and-replay.sh packed sparse
# 汇总本轮四份 64 并发回放
python3 tools/gaussdb_delta_retirement_summary.py \
  bench_logs/gaussdb-delta-cu-candidates-20261120/FULL/{baseline-2,combined-1,baseline-3,combined-2}.log \
  > bench_logs/gaussdb-delta-cu-candidates-20261120/FULL/summary-all.jsonl

# 从组合版补丁构建退役扫描候选，并交叉复测
bash bench_logs/gaussdb-delta-cu-candidates-20261120/build-and-replay.sh build threshold
DELTA_BENCH_OUTPUT=/tmp/delta-crosscheck \
  bash bench_logs/gaussdb-delta-cu-candidates-20261120/refinement/replay.sh packed sparse FULL
```

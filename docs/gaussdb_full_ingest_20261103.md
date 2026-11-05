# 全过程入库模拟与 current 测量（2026-11-03）

模拟负载已由“前台 Delta＋index＋提交”扩展为“前台入库、全部 CU 成列、物理/虚拟 cudesc、Delta 清理、持久化收尾”。首次执行一次 current 大负载；随后按用户要求补测一次 native，对比见文末。

## 调用与计时范围

新增 `--full-ingest`，原有前台诊断模式和事务能力检查模式保留。按 access 的确定调用顺序，对每个 CU 使用 `GetAllVersionsForDelta` 读取实际提交的 Delta value；拆分为模型列数据，唯一检查并写入物理列 descriptor，持久化列文件，再写虚拟列 descriptor。同一 CU 事务删除已消费的精确 Delta key 并提交，不重写 index TID。

末尾 flush 三个 CF、显式 CompactRange 清理 Delta、等待后台任务并 checkpoint。全过程计时到这个持久化终点；之后进行全量内容校验、关闭和重开校验，校验不计入入库吞吐。

负载为 20,000,000 行、单入库 worker、单 bucket、一个前台大事务；前台完成后，一个 merge worker 顺序处理全部 CU。batch/CU 上限 60,000 行，Delta value 128B，4 个物理列，descriptor 基础长度 4,096B。共 334 个 CU，最后一个为 20,000 行。

三个 CF 保持 LZ4HC 压缩；current 缓存保持 index 4 GiB、Delta/cudesc 各 1 GiB HyperClock，metadata 由 TableReader 持有。`ColumnFamilyOptions::sst_local_storage` 默认仍为 false，本次没有启用 SST 本地路由。

## 测量结果

| 阶段 | 秒 |
| --- | ---: |
| 前台入库及其提交 | 325.068730 |
| 全部 CU merge | 33.484469 |
| 持久化收尾 | 21.188161 |
| 全过程 | **380.189352** |
| 计时后全量检查与重开检查 | 29.911264 |
| 全部执行含最终关闭 | 410.193093 |

全过程吞吐 **52,605.37 行/秒**。公共 prepare/commit 操作组累计 222.233914 秒，CU 拆列和模型文件持久化累计 7.059505 秒；它们已包含在上述阶段内，不能再次相加。公共提交耗时约为全过程的 58.45%，仍占很大比例；不能把这部分简单归因于某个 CF。

| CF | 操作组耗时（秒） | 三 CF 操作组内部占比 | 占全过程墙钟 | 终点 SST 字节 |
| --- | ---: | ---: | ---: | ---: |
| index | 89.065741 | 67.6194% | 23.4267% | 269,397,961 |
| Delta | 42.493701 | 32.2616% | 11.1770% | 323,708 |
| cudesc | 0.156798 | 0.1190% | 0.0412% | 177,310 |

这些是粗粒度前台操作组的墙钟累计，包含参数构造、调用内等待和相应 CF 的显式 flush/清理，不是 CPU 采样比例；没有给逐行调用增加时钟。公共提交和后台压缩 CPU 不强行分配给某个 CF。收尾阶段与 CF 操作组存在包含关系。

本次 cudesc 确实写入了 1,670 条：1,336 条物理列 descriptor、334 条虚拟列 descriptor，全部进行了唯一性检查。它按 CU/列写入，相比 2,000 万条逐行 index、Delta 操作数量少，所以占比仍小。

## 最终内容与空间

持久化终点和重开后均全量验证：index 20,000,000 行、Delta 0 行、cudesc 1,670 行；全部 Delta 扫描/删除计数均为 20,000,000。对 index 的 key/TID、cudesc 内容、SST checksum、列文件每个字节和文件长度的检查全部通过。

- SST 总大小 **269,898,979B，约 257.40 MiB**；关闭后实际 22 个 SST 的总字节数与之相同。Delta 逻辑为空不要求物理 SST 字节为零。
- 模型列文件 **2,560,000,000B**，恰好为行数乘 128B；这是未压缩的 byte-column 模型文件，单独计量，不是 SST 空间膨胀。
- 模型 XLOG 长度 5,608,210,130B，是保留的模拟 journal，不包含在 SST 字节中。

这次增加了实际执行的工作，不能与历史前台模式的吞吐直接计算优化收益；本报告给出全过程的新测量口径。单次测量不代表重复测量的波动范围。

## 正确性与证据

Debug、Release、ASAN/LSAN 各 **26 个场景全部通过**，覆盖原有能力检查、前台模式、全过程模式、多 writer/bucket、CU 边界/短尾、非整除列宽、零字节列和非法参数。Python 使用独立容量预留 oracle 检查 CU/descriptor/删除计数，并独立生成预期列文件字节进行比对。大负载同样完成收尾后及重开后的全量校验，进程退出码为 0。

改动仅涉及模拟器、回归脚本与文档；引擎代码未改动。此前全引擎正确性结果见 [全套回归记录](full_correctness_20261103.md)；本轮新增覆盖以这里的 26 场景矩阵为准。

原始证据位于 `bench_logs/full-ingest-20261103/`：

- `debug-matrix-verified.log`、`release-matrix-verified.log`、`asan-matrix-verified.log`。
- `current-20m/current-20m.log`、`result.json`、`current-20m.time`、`exit-code.txt`。
- `current-20m/command.json`、`CMakeCache.txt`、固定二进制和 `source/` 源码快照、`changes.patch`、`sha256.json`；测量后源码/二进制摘要核对一致。
- 基础提交 `6c758f994c974eb50916912ac6948cb35252821f`；模拟器源码 SHA-256 `797428de6917113cce7c9d371d161e193dd9c7f3c519906d8c4301c2199f51be`。

## 模型边界

本轮补齐了 RocksDB 入库生命周期的主要确定调用。列文件、descriptor 编码和虚拟列 ID 是明确的模型；没有真实 PG tuple/collation、GaussDB CU 压缩、SQL 并发调度或 OBS 网络，不能将吞吐视为真实 GaussDB SQL 的端到端成绩。全量校验覆盖正常关闭和重开，新增全过程模式没有新增逐阶段断电故障注入；原有独立 XLOG redo 能力检查仍由原模式覆盖。

## 按要求补测 native 与 current 对比

native 使用同一份固定 Release 二进制，命令增加 `--native`；关闭 index、Delta、cudesc acceleration 及 Delta CU memtable。打开和重开日志均核实三个 CF 各 1 GiB LRU、index/filter metadata 入缓存、point index 关闭、Delta 使用 SkipList。行数、事务形态、全部 CU merge、持久化收尾、压缩和校验均与 current 相同。

| 阶段 | native 秒 | current 秒 | current 耗时减少 |
| --- | ---: | ---: | ---: |
| 前台入库及提交 | 400.055213 | 325.068730 | 18.74% |
| 全部 CU merge | 46.821733 | 33.484469 | 28.49% |
| 持久化收尾 | 72.505926 | 21.188161 | 70.78% |
| **全过程** | **519.812276** | **380.189352** | **26.86%** |

全过程吞吐从 native **38,475.43 行/秒**提高至 current **52,605.37 行/秒**，提高 **36.72%**（1.367 倍）。current 沿用首次结果，未额外重跑；这是每组一次测量，未统计波动。

| CF 操作组 | native 秒 / CF 内部占比 | current 秒 / CF 内部占比 |
| --- | ---: | ---: |
| index | 163.468068 / 58.7506% | 89.065741 / 67.6194% |
| Delta | 114.589780 / 41.1837% | 42.493701 / 32.2616% |
| cudesc | 0.183012 / 0.0658% | 0.156798 / 0.1190% |

公共提交为 native 221.357360 秒、current 222.233914 秒，基本接近；本次收益主要体现在 index/Delta 操作组及显式收尾。这里的操作组时间包含调用内等待和相应清理，不能当成 CPU 占比或用来证明单个内部算法的收益。

native 最终 SST **643,203,522B（613.41 MiB）**，current **269,898,979B（257.40 MiB）**。native index/Delta/cudesc 分别为 278,513,325 / 364,512,887 / 177,310B；关闭后的实际 SST 总大小与计时终点相同。两组 Delta 逻辑上均为零行，不能把原生剩余的物理 SST 当作仍有活行；未额外执行第二轮压缩来改变此次终点。两组模型列文件均为 2,560,000,000B，SST 压缩均开启。

native 收尾后及重开后全量校验均通过：index 20,000,000、Delta 0、cudesc 1,670，列文件完整字节校验通过，退出码 0，源码与固定二进制摘要一致。验证/重开额外耗时 47.241111 秒，不计入吞吐。

本比较是用户指定的完整配置对比：current 使用 4/1/1 GiB HyperClock 和 reader 持有 metadata，native 使用三个 1 GiB LRU 和缓存 metadata；加速开关还使 Delta 写缓冲从原生 2/1 变为 current 3/2。不能解释为等缓存配置下只替换数据结构的隔离实验。“native”仍为本分支关闭定制加速后的 GaussDB 事务路径。

新增证据：`bench_logs/full-ingest-20261103/native-20m/` 中的 `native-20m.log`、`result.json`、`exit-code.txt`、配置/命令/二进制及源码快照；汇总在 `bench_logs/full-ingest-20261103/comparison.json`。本轮仅补充测量和报告，没有修改引擎或模拟器源码。

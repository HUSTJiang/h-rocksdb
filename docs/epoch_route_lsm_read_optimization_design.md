# Route-LSM 外置读索引与恢复体系：当前实现与清理状态

更新：2026-10-15。本文是唯一方案文档，以当前源码、重新编译的二进制和原始日志为事实来源。

## 当前任务与验收边界

用户已明确停止性能优化，要求删除旧源码与历史实验产物，只保留新版本活代码；优化前 Route 证据和 leveling 证据不删除。源码清理与正确性验证完成后，用户要求先对冻结旧 Route 与 leveling 开启 16 GiB block cache 测 ops/sec，随后要求把当前新 Route 按同一逻辑数据和负载口径加入三方对照。此前新 Route 的基准入口强制 block cache 关闭，故此前三方主表统一 cache-off。用户本轮要求增加可选 DATA block cache，严格拒绝 native filter/index 配置，关闭缓存时保持原读取语义，并重测 16 GiB 三方对照；旧测量和原始证据保留。以上均为用户要求的比较，不代表恢复性能优化；原完整目标尚未完成。

用户于2026-10-15进一步要求先思考AMQ/精确目录与Route的结合及结构重规划。本轮仅分析源码、已有证据和候选设计，结论见文末；未授权的生产实现、编译或新优化吞吐测量不在本轮范围，未将设计推算记作完成优化。

新版本的 Route column family 必须显式使用 `NewRouteReadTableFactory`，设置持久化的一致 hash keys/generation，并启用 `enable_epoch_system`。普通 RocksDB column family 继续使用其原生实现。旧 Route native/side-point SST 后端已移除：不自动切换、不静默迁移、不通过旧 reader 回退。已有新格式 v2 SST 保持兼容；旧 Route 容量 Manifest 记录明确返回 NotSupported。已有 snapshot/旧 Version 是正常 MVCC 生命周期的一部分，不能按“旧版本源码”删除。

当前保留的是清理后的唯一实现，不再用 vXX 开关选择实验版本。此前 v42 的 canonical 中位数 2.745387M ops/sec、相对同期冻结 current 约 +40.27%、严格全 hit 2.421633M 是历史基线事实，不是当前清理版本验收。用户已取消 v48 负读优化阻塞；这不等于已证明任意负读指标通过。此前更晚实验的 Route-only 产物已按用户要求清理，不再引用已删除日志证明当前性能。

## 代码与职责

| 当前代码 | 职责 |
| --- | --- |
| `db/epoch/epoch_engine.*` | 拓扑、flush/scatter/sink、来源准入、点读、Version 同次发布和恢复 |
| `db/epoch/epoch_partition_index.*`, `epoch_types.h` | 物理文件视图、不可变 read source、借用的 route read view |
| `table/epoch_slab/read_hash_protocol.*` | CF namespace、规范化协议和独立域 hash 材料 |
| `table/epoch_slab/read_amq.*` | 成员门控、预备列、构造重试和预算计算 |
| `table/epoch_slab/read_head_directory.*` | 常驻精确链头目录、完整 fence 与块 extent |
| `table/epoch_slab/read_source_projection.*` | 完整来源证明、singleton/empty、紧凑多来源和有序回退 |
| `table/epoch_slab/read_capsule.*` | 文件绑定的完整来源胶囊与构建 handoff |
| `table/epoch_slab/read_table.*` | v2 SST 构建/解析、最新点读、完整历史读取与 iterator |
| `db/version_set.*`, `version_edit*` | 持久化协议、同次 Version 提交、Manifest 故障保护 |
| `env/io_posix.*`, `file_system.h` | 有界独立读文件流、原读取错误和资源生命周期 |
| `tools/db_bench_tool.cc`, `tools/epoch_*`, `tools/epoch_tool_db.h` | 当前新 reader 的使用入口与正确性工具 |

删除旧 RouteStateManager、RouteHandleIndex、RouteHandleLocator、RouteProjection、RouteSideBlock/Collector、SideBlockRegistry、CapacityCoordinator、旧 slab/cuckoo/handle 类型及其专用测试和构建入口。删除旧容量维护、信任修复、claim/retire、side metadata 发射、旧 Get 仲裁、oracle 双读和临时 profile/phase probe。新 reader 的完整历史回退 `GetFromOrderedSources` 保留；它也是新 reader 路径，不是旧实现。

删除的文件与实验工具分别记录在 [旧源码清单](bench_results/route_live_cleanup/removed-legacy-source.json) 和 [实验工具清单](bench_results/route_live_cleanup/removed-experiment-tools.json)。仅针对旧体系的七项测试删除，其余通用功能测试迁移至新 reader，并保持实际 key/value、可见性与故障断言。Makefile 旧目标和无人调用的 collector 安装/卸载接口也删除。四个 Epoch 工具通过有界 handle owner 显式打开 default/native 与 index/new-reader，隐式操作只转发到 index；不再以无 Route 引擎的 default CF 冒充 Route 工具验证。

## 读路径、接口和所有权

读者 pin SuperVersion/Version；EpochSnapshot 与该 Version 同次发布。route read view 借用对应 snapshot 的 ReadSourceProjection，不能越过此次 pin 生命周期。table reader、文件和其缓冲由对应 reader/file owner 持有；返回值复制至请求的 PinnableSlice，不返回失效的块内借用值。未增设全局 full-key 最新位置表。可选 DATA block cache 由调用者显式传入有限容量的 Cache；默认 nullptr 不创建缓存。

普通最新点读先查 memtable；来源投影给出完整来源证明后，以同一 hash 查询各来源 AMQ，再由常驻精确目录在读盘前选择 data block。不能预测失败后跨块二分。每个命中校验完整 user key、记录 tag、可见性与完整块校验和。专用 `GetLatestPoint` / `FindReadTablePoint` 只适用于无 callback、无历史/范围等复杂语义且已证明的最新读；不满足条件转新 reader 的完整路径。snapshot、callback、MultiGet、历史、删除、range tombstone 与 iterator 保持完整语义。

singleton 来源须证明文件与该 route 的完整来源一致；marker/dirty/hint/retired 等不构成最新来源证明，必须按 pinned Version 的完整新到旧顺序读取，再按 key range 选择 bottom。目录只定位完整 key 的版本链头；历史续块按实际可见性需要读取。来源 capsule 的 CF、hash generation、文件编号、逻辑位置和完整性与 Version 文件事实匹配后才可发布。flush/compaction 构建产物在同一个 Manifest/Version 事务接受或回滚，旧读者仍使用原来源视图。

## SST、AMQ 和概率边界

v2 SST 保存 framed data blocks、精确目录、AMQ、完整来源 capsule、range payload 与校验 footer/catalog。新 SST 不写原生 Bloom、原生 SST index 或旧 side point metadata。reader 拒绝损坏、截断、错误身份/协议及不支持的值类型；不接入 native SST 兼容回退。Comparator 必须是字节一致等价类且无 timestamp；不同字节能判等而无法规范化的 comparator 明确拒绝。非 bytewise 排序但等价类字节一致的 comparator 仍可由完整 reader 处理。

当前默认 upper active 14 位、bottom 9 位、prepared 16 位。AMQ 构造覆盖 distinct user keys，包括删除记录，全部成员验证通过才发布；系数重试只依赖构造条件，不用非成员查询挑 seed。主系数摘要冲突时用独立完整 key 系数域，guard 保持独立，查询按 descriptor 解释该模式。CF namespace、seed/generation 与 hash algorithm 持久化校验。

在独立随机 hash 模型、查询与种子无关、真实来源链头被精确选块、所有错误来源先 AMQ、新到旧来源顺序完整且 bottom 唯一/最后的前提下，普通最新 hit 的额外块概率由 union bound 控制：

```text
E_hit <= sum(reachable_upper q_f)
P(single data block | ordinary latest hit) >= 1 - E_hit
q_f = 2^-s_f 仅在相应 hash/构造假设成立时使用
```

该界不依赖文件间独立，不依赖回退很少。35 个 13 位 upper 的示例 E_hit=35/8192，单块下界 99.57275390625%；35 个当前默认 14 位 upper 对应 99.786376953125%。正常 hit 若到 bottom，该 bottom 是实际成员，因此不增加错误 bottom 项；负读另算所有 upper 加选定 bottom 的假阳性，不能以 hit 界证明负读性能。

`ComputeReadSourceBudget` 的模块验证覆盖完整来源数与 prepared 边界：16 位可支持最多 327 个错误 upper 的默认 99.5%预算，328 返回 TryAgain。**当前生产调用没有将该模块预算接入所有 publication 的宽度升级/来源准入，不能声称任意支持配置的全局概率已验收。** 不新增更低树上限、后台并发限制或写 stall 来掩盖此缺项。多 seed 模块测试用于模型验证，重复查询不作独立随机样本；清理后未新做完整来源分布的正式概率测量。

## I/O、资源和完整性

继续使用 RandomAccessFileReader 与缓冲 pread，不采用新增文件映射。default filesystem、buffered read、文件至少 1MiB 且至少 256 data blocks 时，尝试准备八个独立文件读流；额外 FD 全局上限 min(256, RLIMIT_NOFILE/8)。准备失败或 inode/文件身份不一致时关闭已准备资源并使用原文件读取；资源随 file owner 回收。自定义 filesystem、tracing、listener、rate limiter、校验和及原错误返回链不绕过。

独立读流机制不增加缓存或长期预留缓冲。本轮另外按用户要求增加可选 DATA block cache，关闭时继续使用原 ReadFrameContents 路径；不改变 block size、树大小、准备/drain、后台并发和原 logical DATA request 统计。运行时旧 Version 引用保留其 reader/FD；相关统计只构成部分内存/FD证据，不能替代完整内存账本。旧 POSIX mmap 支持仍是普通 RocksDB 功能，Route 本轮没有新增映射试验。kernel profile 占比不等同于计时 Get 的 pread 成本；已删除历史探针，本轮没有新的 syscall/bytes/CPU/缺页测量。

## 发布、恢复、备份和本次正确性修复

Manifest AddRecord/Sync 结果不确定时保护有关 SST/blob 编号；table cache eviction 与 GC 不能删除可能已经被磁盘 Manifest 引用的文件。只有新 descriptor 与 CURRENT 成功确立后才释放不确定集合。CURRENT rename 失败保留最后已确认 Manifest 编号/长度；备份使用已确认截断边界及替换的 CURRENT，保留旧 Manifest 直到安全提交。这些已有恢复修复随新实现保留，不属于被删除的历史候选。

恢复从持久化 PartitionMap/协议和 Version live files 重建物理视图、bottom 次序与 read-source capsule，校验后绑定恢复 Version；range payload、完整目录和 AMQ 由新 reader 检查。WAL recovery flush 的同次 file facts 与来源发布保持一致，错误使打开失败，不能发布部分 snapshot。

本次将通用随机 range 测试接到新 reader 后发现并修复实际统计契约错误：range deletion 原来只增加 num_entries/num_range_deletions，没有增加 num_deletions；原生补偿大小计算因此可下溢并引发除零。现在运行时 TableProperties.num_deletions 包括 point 与 range deletion。**v2 磁盘 catalog 编码保持原 point-only count**：Encode 减去 range 数，Decode 校验两者计数范围再加回，已有 v2 SST 不变更协议。模块测试断言运行时计数和原 wire 字段；随机 range、snapshot、正反 iterator、各 MultiGet 与 reopen 验证该修复。

明确不支持能力仍拒绝，包括绕过安装 hook 的 atomic flush、无法匹配的 hash/router/CF 配置及旧 Route 后端。普通 native CF、工具 native SST 分支保留。本次工具验证范围是四个 Epoch 工具的新 index CF、sst_dump 新格式校验与 ldb native CF；不据此声称通用 ldb 的全部 Route 管理操作或其他工具已穷尽验证。

## 清理证据与验证

本次原始构建、失败现场、修正后测试及源码/二进制摘要集中保存在 [清理验证目录](bench_results/route_live_cleanup/)。数据库测试均使用独立临时目录；编译、数据库测试和性能测量不重叠。清理验证本身没有性能测量；随后按用户指示执行的冻结旧 Route/leveling block-cache 对照记录在本文下方。

历史清理已删除 1975 个 Route-only 证据文件（1,223,390,832 bytes）及 30 个历史 Route DB/二进制条目；详见 [清理计划](bench_results/route_live_cleanup/artifact-cleanup-plan.json) 和 [清理结果](bench_results/route_live_cleanup/artifact-cleanup-result.json)。额外旧构建目录、旧执行程序/对象与临时实验目录的清单见 [生成产物清理](bench_results/route_live_cleanup/generated-artifact-cleanup.json)。最后按用户仅保留优化前 Route/leveling 的例外范围，另删除 v42 Route-only 历史产物及其 candidate DB；[范围收紧清单](bench_results/route_live_cleanup/v42-final-scope-cleanup.json)保留文件/字节明细，v42 混合目录的 leveling/current 日志与共享来源仍保留。当前 Release/ASAN 与当前清理验证产物保留。

保护优化前 `route_read_frozen_current_v18`、所有 route-current 与 leveling 原始日志，以及它们依赖的共享源码快照、二进制、运行环境和 DB。共享四组报告保持原字节，即便报告内含已删除候选的数值，也不能重写 leveling 证据。优化前源码 checkout 和既有旧 Route 背景设计资料是被保留的被动证据，不参与当前构建；当前方案以本文为准。最终受保护 13884 个文件用 [SHA256 注册表](bench_results/route_live_cleanup/protected-evidence-sha256.json) 核验。

最终 [验证结论](bench_results/route_live_cleanup/final-verification.json)：Release 46 项读索引、92 项 Epoch；ASAN 48 项读索引、98 项 Epoch、192 项 VersionSet、4 项读错误，共 480 项通过。最终四个 Epoch 工具的 Release/ASAN fixture、新 SST checksum 与 native ldb 共 11 项检查通过。工具 wrapper 首次 explicit Close 在关闭 DB 后才销毁 CF handles 导致崩溃；现改为先释放 handles，再关闭 DB，ASAN 写读/关闭/reopen 已通过。工具持有两个 CF handles 的有界 vector，由 wrapper 独占，不新增生产常驻读索引结构。最后只改工具 header，因此复用与最终版逐字节相同的六个测试二进制及其未变生产源码资格；摘要核对记录在 [最终环境](bench_results/route_live_cleanup/final/environment.json)。中间源码快照和临时清理前备份删除，只保留最终当前源码快照与指定历史例外。原始失败日志和摘要保留用于解释真实修复，不算已通过，也不混作历史性能证据。

## 原完整目标的审计状态

| 项目 | 本次结论 |
| --- | --- |
| 旧 Route 冗余体系 | 源码、构建入口、旧后端和实验工具已清除；保留指定被动证据 |
| 新 reader 正确性/功能 | 上述 480 项实测通过；通用功能测试未因旧体系移除而删减 |
| 故障恢复/旧 Version/备份 | 保留实际修复并运行有关回归；不将有限测试等同于穷尽故障证明 |
| 普通最新 ≥3M 且冻结 current ≥50% | 此前 cache-off `readrandom` pass1 为 2.528M（首条线程4M/4M；其余线程含 miss），相对旧 Route 约 +39%；低于 3M 和 +50%。strict all-hit 为 2.129/2.138M。pass2 虽为 3.365M，但只 found 2.529M/4M，不能按全 hit 计入。完整验收仍未通过 |
| 严格全 hit、负读吞吐与尾延迟 | cache-off 三方对照测了旧 Route、leveling、新 Route 的严格 hit 和负读吞吐；另有旧 Route/leveling 的 16 GiB 对照；尾延迟未测，不等同完整验收 |
| 概率 ≥99.5%/最低99% | 理论模型与模块测试保留；全 publication 准入缺项及正式多来源测量未闭合 |
| 其他性能最多退化3% | cache-off 三方对照及旧版本 16 GiB 对照都测了 fillrandom 和 fill/flush/drain 总墙钟；未覆盖持续写、发布、恢复/全部维护，也未验证原 3% 边界 |
| 低中间写与累计 WA | 全部持久化字节、失败重试/维护成本约束仍在，清理不证明通过 |
| upper≤32/bottom≤16 bits/key | 完整审计继续暂停；本轮显式 DATA cache 分列 payload、管理/分配开销及容量/usage/RSS，完整元数据 per-key 界未重新验收；无新增逐 key 表/映射，完整常驻元数据及峰值未宣布通过 |

停止优化是用户指令；清理完成仅说明当前新版本活代码经过相应编译与正确性验证，不能把原所有硬门槛标记为完成。

## 冻结旧 Route 与 leveling 的 block-cache 对照（2026-10-14）

本次按用户要求比较旧 `route-current` 与 `level-native`，使用 2026-09-14 benchmark script 的常用容量 16 GiB（`CACHE_SIZE=16*G`，历史提交 `51e3faa`），`cache_index_and_filter_blocks=true`、6 个 shard bits、high-priority pool 0.5、low-priority pool 0。先发现冻结 v18 的 epoch 初始化会把 Route `index` CF 强制设成 `no_block_cache=true`、`cache_index_and_filter_blocks=false`；因此单纯传 flags 没有形成用户要求的有效对照。随后从冻结 v18 源码快照构建隔离 Release benchmark binary，只去掉这项强制关闭，并用同一二进制跑 Route 与 leveling。活工作区源码保持不变。完整配置、补丁、编译摘要、环境、三轮结果和原始日志见[有效缓存对照](bench_results/route_cache_16g_oldroute_leveling_20261014/effective-cache/summary.md)；最初只传 flags 的诊断记录保留在同一父目录。

两组 DB 都从 8M-key workload 新建。读库分布为 Route 16 个 SST、568.3 MB；leveling 165 个 SST、590.8 MB。default CF 均为 `no_block_cache=false` 且 `cache_index_and_filter_blocks=true`；Route `index` CF 也记录相同设置。读测 8 线程、三轮、每线程 random/strict-hit 4M、negative 2M；strict-hit 单独测量。每进程先 preload table readers，再执行两遍同类 workload；第二遍 random 继续使用新的随机 key 流，并非同 key 重放。文件系统 page cache 未主动清除。

三轮中位数（M ops/sec，pass1 / pass2）：`readrandom` 旧 Route 2.463 / 3.327、leveling 1.965 / 2.431；严格全命中 2.191 / 2.206 对 1.778 / 1.794；负读 16.180 / 17.444 对 4.629 / 5.028。OPTIONS 确认两边都允许 data/index/filter block 进入 cache；data/index counters 显示两边都大量使用这两类 cache，leveling 另有约 80.9M filter hits/strict-hit 进程。Route 正命中的 filter hits 较少，负读主要由 route membership admission 快速拒绝；不能把负读速率直接解释为 filter cache 效果。

`fillrandom` 中位数为 0.608M 对 0.602M ops/sec，RocksDB `bytes.written` 为 896 MB 对 888 MB。包含 DB 打开、fill、flush/drain 与关闭的完整命令 wall time 为 18.61s 对 28.72s；以 8M keys 除全阶段 wall time 得 429.9k 对 278.6k keys/s。Route 自有统计记录约 9.3s epoch jobs、645.6 MB 输入/586.8 MB 输出、12 个 leaf jobs；leveling 记录 93 次 RocksDB compaction、合计约 16.78s compaction 时间。计数语义不同，不能直接把 job 数相除。写测 WAL 关闭，不能据此判断 WAL-on 写入或 WA。

这是特定旧版本、cache-enabled benchmark binary 与 workload 的对照，不改动生产源码，也不替代当前新 reader 的正式性能、尾延迟、3% 其他指标边界、恢复和完整内存审计。

## 旧 Route、leveling、当前新 Route 三方同口径对照（cache-off，2026-10-14）

用户随后要求把清理后的当前新代码加入同数据口径比较。当前 db_bench 的 `--epoch_slab=true --route_read_table=true` 明确要求 `cache_size=0` 且 `cache_index_and_filter_blocks=false`；因此无法和上一节 16 GiB 旧 Route/leveling 结果直接合并。为得到同 cache 策略的三方结果，本轮让旧 Route、leveling、新 Route 全部关闭 block cache，并以相同参数各自重新构建数据库。完整报告、脚本、36 份正式原始日志、三轮顺序、源码文件哈希和当前 Release 二进制见[三方对照目录](bench_results/route_three_way_same_workload_20261014/summary.md)。

三组使用同一 `db_bench` 逻辑数据参数：8M fill operations、key 72 B、value 24 B、seed 7、reverse key、无压缩、4 KiB block、write buffer 64 MiB、target file 4 MiB、max-bytes-base 16 MiB、fanout 4、non-bottom stages 4、WAL off。每个版本三次独立 fill；rep0 DB 各跑三轮读，每个进程执行两遍同类读。读取参数为 8 线程、`readrandom`/strict-hit 每线程 4M、负读每线程 2M；strict-hit 单独统计。读库分布为旧 Route 16 个 SST/568.3 MB、leveling 163 个 SST/601.7 MB、新 Route 16 个 SST/566.7 MB。文件系统 page cache 未清空。

三轮中位数（M ops/sec，pass1 / pass2；括号内为日志首条线程 found/query，不能据此判断全部线程命中）：

| workload | Frozen old Route | Native leveling | Current new Route |
| --- | ---: | ---: | ---: |
| `readrandom` | 1.818 (4.000/4M) / 2.449 (2.529/4M) | 1.725 (4.000/4M) / 2.302 (2.529/4M) | 2.528 (4.000/4M) / 3.365 (2.529/4M) |
| strict all-hit | 1.558 (4/4M) / 1.545 (4/4M) | 1.515 (4/4M) / 1.517 (4/4M) | 2.129 (4/4M) / 2.138 (4/4M) |
| negative read | 15.921 (0/2M) / 17.100 (0/2M) | 8.803 (0/2M) / 8.870 (0/2M) | 18.510 (0/2M) / 18.478 (0/2M) |

严格全 hit 是点读对照的独立数据：当前新 Route 比 cache-off 旧 Route 高约 36.6% / 38.4%，比 leveling 高约 40.5% / 40.9%（pass1/pass2）。`readrandom` 两遍均包含 miss；第一遍首条线程重放 fill key 流，显示 4M/4M，但其余线程各约 2.529M/4M。第二遍首条线程显示 2.529M/4M，不能把任一遍的吞吐当作严格 hit。每个版本的六个 strict pass 均由日志验证为 4M/4M，负读均为 0/2M。

写入/维护三轮中位数：`fillrandom` 为 0.602 / 0.613 / 0.605 M ops/sec（旧 Route / leveling / 新 Route）；RocksDB `bytes.written` 为 896 / 888 / 896 MB；完整 fill+flush+drain+close wall 为 18.77 / 28.45 / 18.71 s，即 426.2 / 281.2 / 427.6 k keys/s；峰值 RSS 为 754.0 / 146.1 / 442.3 MiB。WAL 关闭且未覆盖全部持久化/失败维护字节，不能视为 WA 结论。

本三方表是 cache-off 的同口径对照；新 Route 没有 16 GiB block-cache 数据，不能据此与上一节的 cache-on 吞吐作因果或回归结论。结果也不覆盖尾延迟、长期持续写、发布/恢复全成本、3% 边界或完整内存审计，不能代替原完整验收。原始文件及校验见[三方报告](bench_results/route_three_way_same_workload_20261014/summary.md)。

## 可选 DATA block cache 开发与重测（2026-10-14）

用户明确要求：开启 block cache 可用 DATA 缓存；严格拒绝 native filter/index；关闭缓存时无读取语义变化。当前新增 `RouteReadTableOptions.block_cache`，nullptr 默认关闭且无隐式 cache；db_bench 不再强制覆盖 cache_size=0，而将正容量的共享 Cache 传给新 factory。CLI 拒绝 Bloom/Ribbon、原生 index 模式、index/filter 缓存及 pin/partition 参数；factory 配置拒绝 native filter/index 字段，即使 ignore_unknown_options=true；cache_index_and_filter_blocks 只允许 false。Route 自有 AMQ 与精确目录是必需的常驻结构，保持不变且不进入 cache。

目录选定 DATA block 后才查 primary cache。缓存对象为自有的解压 DATA payload 与 verified 标志，不使用 secondary/persistent cache；key 采用 RocksDB 标准 16-byte OffsetableCacheKey、Route 专用域、打开会话及唯一 reader identity/block id，reader 重开和不同来源不共用 namespace。点读借用 cache handle 只至本次调用结束，返回值仍 PinSelf 复制；iterator/Block 保留原自有缓冲契约，cache hit 复制 payload 至默认分配的 BlockContents，不引入对 cache allocator 的额外外部生命周期依赖。Cache 不持有 reader/Version；reader 最后 owner 释放时逐 block Erase namespace，旧 pinned Version 仍用其独立 reader。

关闭缓存时保留原精确目录、read_tier、ReadFrameContents、校验和、pread/短读/IOError、值复制及 logical request 计数分支。启用缓存时 fill_cache=false 仍可命中现有缓存但不会插入；cache-only miss 不读盘；未校验项不能满足 verify_checksums=true，须重新正常读取并验证。读错/截断/校验失败不插入；缓存插入失败不改变已成功读取的结果。VerifyChecksum 强制绕过 DATA cache 检查文件，因此命中缓存不会隐藏显式完整性检查。与原生 block cache 一样，普通 hit 读取已缓存的不可变块；外部修改磁盘 SST 不会在普通 hit 上逐次重读检测，重开 reader 或显式 VerifyChecksum 会检查存储。此差异仅在显式启用缓存时存在。

新增成本：cache miss/fill 多一次 payload copy/分配，hit point 借用不复制整块但仍复制返回 value，iterator hit 仍有 payload copy；payload allocation + CachedData 对象计入 charge，LRU 自身还计 entry/key 管理开销。无全局逐 key 表、映射或无限预留；cache 有显式容量，单请求 miss fill 的额外工作内存至多一个 DATA payload。reader 增加固定的 cache-key/选项字段；其元数据仍由 ApproximateMemoryUsage 的 sizeof(reader) 计入。关闭 reader 的 namespace 清理为 O(data blocks)，需连同完整 fill/flush/drain/close wall 与 RSS 报告。16 GiB 是容量上限，不代表实际驻留 16 GiB；不宣称完整内存账本或原 per-key 上限已验收。

编译、针对性/全量正确性验证与正式性能测量严格分阶段，所有 DB 验证使用独立临时目录。证据集中于 [本轮目录](bench_results/route_data_cache_20261014/)，正式吞吐与结论在本节下方填写；历史失败日志保留且不算通过。

本轮最终编译及正确性：Release 52 项 read-index +95 项 Epoch；ASAN 54 项 read-index +103 项 Epoch，共304项全量测试通过，另6项针对性验证重复通过。9种 CLI native filter/index 配置被拒绝；cached/uncached smoke 通过。测试包括 cache hit 省去文件读取、cache-only、fill_cache=false、容量丢弃与显式插入失败、IOError/短读不缓存、未验证项不得满足校验读取、VerifyChecksum 绕过缓存、独立 reader namespace、并发调用、历史跨块、iterator 驱逐与返回值生命周期；已有 snapshot/range/并发 Version/恢复测试覆盖缓存两种模式。ASAN 开启 detect_leaks。Release 初始编译/测试失败日志保留，最终结果另记，不将失败轮替换为成功。

cache-off 同树诊断：修改前清理版本 binary 与本轮 binary 使用同一旧 fixture 的独立副本，交替三轮，每进程两遍严格 hit。before中位数2.339344/2.349919M、after 2.407511/2.418320M；所有12遍均32M/32M hit、32M logical DATA requests、cache tickers=0。ReadFrameContents 与 EncodeReadProtocolConfig 源码逐字节保持一致（[摘要](bench_results/route_data_cache_20261014/validation/uncached-wire-and-io-source.json)）。此项作为读取语义回归证据，不把约2.9%的小差异宣称为优化收益，亦不替代正式cache-on对照。

正式16GiB对照共36个命令均成功，三组各重新建库三次，读取rep0各三轮并轮换顺序；Release、8线程、8M fill、72B key/24B value、seed7、reverse key、4KiB blocks、原write-buffer/file-size/fanout/stages、原后台并发、WAL off、原准备/flush/drain过程保持一致。旧Route/leveling缓存DATA/index/filter，Bloom10bits；新Route仅缓存DATA，Bloom=0、metadata cache=false。新Route catalog证实16个logical level=2 upper SST、bottom=0、5,057,006个唯一key、129,674个DATA blocks；所有strict线程每遍均4M/4M、合计32M/32M。该来源分布是当前收益的适用范围，不能推及深层多来源/bottom/历史负载。

树分布补充核对：同轮旧Route strict原始日志也明确记录 `snapshots_files=16 bottom_files=0 max_partition_count=1`；此前16GiB旧Route/leveling对照及cache-off三方对照的旧Route日志同样无bottom。这不是本轮新reader独有的树缩减。fanout=4、non-bottom stages=4时，普通scatter须同一分区累计至少4个SST；sink须最后upper stage累计至少4个SST。新Route最终L2的16个分区各只有1个SST，尚不能继续scatter到L3或sink到bottom。`waitforcompaction`/drain等待并执行所有已满足条件的维护工作，不强制把不足窗口的文件下推到bottom；本轮无bottom是该负载和原维护规则的结果，不等于漏掉drain。fill过程本身曾为64个multi-source scopes，最终flush/drain才收敛成64个singleton scopes；纯读吞吐只测最终稳定状态，尚未测持续写入时的多来源吞吐。旧Route最终原始证据见 [strict日志](bench_results/route_data_cache_20261014/logs/route-current-strict-hit-0.log)，新Route变化见 [fill日志](bench_results/route_data_cache_20261014/logs/new-route-fill-0.log)。

三轮中位数（M ops/sec，pass1 / pass2）：

| workload | Frozen old Route | Native leveling | New Route DATA cache |
| --- | ---: | ---: | ---: |
| strict all-hit | 2.172873 / 2.188785 | 1.798020 / 1.804394 | 3.375684 / 3.394356 |
| readrandom（两遍均混有miss） | 2.454463 / 3.336733 | 1.985213 / 2.440420 | 4.096175 / 5.518367 |
| negative read | 16.507012 / 17.169482 | 4.628098 / 5.108106 | 19.217303 / 18.485740 |

strict all-hit 相对同轮冻结旧Route +55.36%/+55.08%；新Route两遍三轮范围分别3.366882–3.383851M、3.393322–3.396933M。此为用户指定的cache-on结果，不替代原cache-off canonical ≥3M/+50%验收，原完整目标仍未完成。readrandom的found文本仅展示首条线程；两遍全线程真实hit分别21,706,540/32M（67.833%）、20,228,452/32M（63.214%），第一遍也不是严格全hit。此前cache-off原始日志确认相同现象，本文件已澄清首条线程口径；受保护历史报告与原始日志未改写。

写入/完整维护墙钟：oldRoute/leveling/newRoute 的fillrandom中位数0.596751/0.596501/0.586225M，new相对old为−1.76%；包含open、fill、flush、drain、close的wall为18.86/28.75/19.11s，8M/full-wall为424.2/278.3/418.6k keys/s，new相对old为−1.31%。bytes.written为896/888/896MB。此两个吞吐退化在3%内，但未验证长期持续写、独立publication/compaction/recovery成本、尾延迟或WAL-on/完整WA，不由其他收益抵消缺项。

新增内存/关闭成本明确记录：新Route strict DATA cache charge约525.31MiB，其中DATA payload509.17MiB，余16.14MiB含cache对象/entry/key管理及allocation padding（约26.8 bits/唯一key的charge增量，不等同完整读元数据）；桶表等cache本体开销还须结合RSS。16GiB未预分配，常驻cache中没有filter/index；strict data.hit=64M、data.miss=129,674（fixture枚举阶段），index/filter hits/adds=0。新Route整strict进程wall21.04s、RSS1190.0MiB；oldRoute32.95s/1228.9MiB、leveling37.83s/1222.1MiB。RSS包含查询key fixture、数据库及cache，不将charge当RSS。namespace关闭清理也在完整进程wall内；尚未对其分阶段独立计时。启用缓存时完整常驻读元数据upper≤32/bottom≤16 bits/key未重新验收，不能宣称完整内存账本通过。关闭缓存未建立上述缓存对象/复制路径。

[正式报告](bench_results/route_data_cache_20261014/summary.md)包含所有读取、写入、完整进程user/kernel CPU/RSS及来源分布；这些CPU/缺页/上下文切换统计覆盖open/fixture/Get/close，不能归因成Get的pread成本。原始命令、运行顺序、源码快照、before/after差异、编译、全部成功/失败验证、binary/source/fixture/log摘要一并保留。结论为保留可选DATA cache实现；正常默认API仍无cache，新Route拒绝native filter/index配置。完整目标的功能穷尽、概率多seed及publication预算、3%全部指标、WA、完整内存和全部工具/维护审计仍未完成，不标记原目标完成。

## cache-on 三方外置读元数据估算（2026-10-14）

按用户要求，对上述三方 rep0 DB 的独立临时副本，在原已编译二进制中检查读取后的驻留对象与 cache roles；未修改生产代码，未重新开展优化。完整归属方法、字节公式、命令、诊断源码、成功/失败原始日志与摘要见[内存对照](bench_results/route_external_memory_20261014/summary.md)。

| MiB | 冻结旧 Route | leveling | 新 Route |
| --- | ---: | ---: | ---: |
| filter/index cache（含 entry 管理） | 7.9281 | 8.5494 | 0 |
| 已归属常驻读元数据，不含 DATA cache | 59.2439 | 8.8396 | 11.9778 |
| DATA cache（含 entry 管理） | 531.0103 | 573.9786 | 525.3084 |
| 上述读元数据 + DATA cache | 590.2543 | 582.8183 | 537.2861 |

新 Route 11.98 MiB 是精确目录、AMQ、reader/属性、来源 arena 和 live Version 文件查找表的已归属常驻开销，不是相对旧版本的增量；不含 DATA cache、查询 fixture、memtable 等。它比旧 Route 的对应估算少79.78%，比 leveling 多35.50%。旧 Route 还保留约24.12MiB `epoch.route_side.v1` 属性和约27.17MiB route 专有结构，不能只拿旧 filter/index 7.93MiB 与新 Route 全部11.98MiB比较。leveling filter/index 的实测是8.55MiB，比旧 Route 多7.84%；仅量级可统一说约8MiB。

本现场按5,057,006个唯一逻辑key归一化，partial/attributed 读元数据为旧98.27、leveling14.66、新19.87 bits/key；新Route来源仍是16个L2 upper SST、无bottom。估算使用reader自报、专用结构allocator usable allocations和cache charge；尚未覆盖完整通用DB/Version/文件拓扑、cache bucket/shard、所有allocator slack、旧Version/恢复/构建峰值。故不是完整常驻账本或RSS，也不宣称upper≤32/bottom≤16 bits/key完整验收通过；完整内存审计继续暂停。

## 4MiB write buffer、至少60% Route key在bottom的三方复测（2026-10-15）

用户要求key在route间均匀分布，write buffer降到4MiB，并扩大规模使至少60%的key进入bottom，再同规模重测旧Route、leveling、新Route。用户随后明确60%门槛用于新旧Route，leveling保留同规模对照。沿用既有已编译Release二进制、16GiB缓存角色设置及其他正式参数，未修改生产源码；所有新DB在独立临时目录。编译的是匹配原二进制头文件的诊断模块，编译、数据库census/验证和吞吐分开运行。正式36个命令全部成功，三轮建库/三轮轮换读顺序，固定rep0作为读fixture而不是事后挑选最好树；完整命令、成功/失败原始日志、源码/二进制摘要及结果见[本轮报告](bench_results/route_bottom60_4m_20261014/summary.md)。目录标识沿用本轮启动标识。

先校准8M Put、4MiB buffer：新旧Route均为255个upper SST（L0/L1/L2/L3分别3/12/48/192），bottom=0，最大SST分别3.3919/3.4034MiB。正式扩大为每库48M Put、48M候选key空间、seed7、单写线程，随机有放回写；最终30,337,156个唯一key。三组rep0全量合并活跃SST后key集合经独立重放精确bitmap验证，key/value FNV64指纹一致；DoWrite每次先消耗选库随机数再消耗key随机数，早期诊断漏掉前者的失败保留且不计成功。64个route的Put数748,327–752,853（最大相对偏差0.3804%），唯一key数473,177–475,264（最大相对偏差0.26285%）。

rep0的最新可见key在bottom比例：旧Route96.7800%（29,360,287），新Route80.1531%（24,316,186）；各route最小值分别96.7246%/80.0197%，均超过60%。bottom出现过的唯一key分别98.7921%/91.6541%，不能用该较高数字代替最新位置比例。leveling最深非空L5的最新key比例59.1300%（17,938,359），按用户确认保留，不作为Route门槛。旧Route为L1=4、L2=16、bottom=768个SST；新Route为L0=3、L2=16、L3=64、bottom=704；leveling L1–L5为4/16/67/271/687。同参数、同规模不等于同树/同来源分布，不把比较全归因于reader。

最终采用可核验计数下界：Put-only、完整flush/drain后，设U为活跃upper的物理point记录数，D为全部唯一逻辑key；latest-upper unique≤U，故latest-bottom/D≥1−U/D。旧U=978,783、新U=6,124,407，对应确定性下界96.7736%/79.8122%，在正式读测前验证。初始普通fanout窗口规划模型没有覆盖批量scatter（可取fanout×4输入，upper leaf仍为单输出），不能作为生产硬上界；原规划保留，最终证明另记，不偷换成已证明的理论保证。其余建库轮次也保留文件census，完整key集合与最新位置扫描只针对实际读库rep0。

三轮中位数（M ops/sec，读取pass1 / pass2）：

| workload | Frozen old Route | Native leveling | New Route |
| --- | ---: | ---: | ---: |
| strict all-hit | 1.551891 / 1.562845 | 1.204210 / 1.210211 | 2.288630 / 2.310538 |
| readrandom（混有miss） | 1.664605 / 2.162427 | 1.244537 / 1.549737 | 2.494237 / 3.502870 |
| negative read | 4.708854 / 4.679164 | 2.278081 / 2.311136 | 9.215735 / 9.694272 |
| fillrandom | 0.645705 | 0.475395 | 0.465222 |
| 全过程Put/s（open/fill/flush/drain/close） | 0.597461 | 0.351855 | 0.433369 |

strict新相对旧+47.47%/+47.84%，相对leveling+90.05%/+90.92%；本来源分布没有达到3M/+50%。此前3.39M是浅树无bottom的结果，不能沿用。每个新Route strict pass8线程合计32M hit/0 miss；leveling每进程64M Get与1,536,000,000成功value bytes闭合；旧Route首线程found不能证明全部线程，另以已有NotFound逐请求追踪开关验证相同8线程/两遍64M请求零miss，该补充验证吞吐不计正式三轮。random的完整hit/miss另见原始分布，不以其3.50M混合吞吐替代strict。

新fill吞吐相对旧−27.95%，全过程Put/s−27.46%，已经超出原3%边界；wall中位数80.34/136.42/110.76s。完整持续写、独立发布/恢复/维护与WA未穷尽。本轮同时保留各run的延迟分位数；strict P99.99中位数旧22.31/21.87μs、leveling32.47/29.78μs、新19.37/19.46μs，不能由这些改善抵消写入失败。

SST严格≤4MiB结论为失败：rep0旧Route有720/788个文件超限，最大5.8773MiB；新Route720/787超限，最大8.6940MiB。三轮全部计入后旧最大8.6799MiB、新最大13.4365MiB，超限不只在bottom。upper leaf不size-split且批量scatter扩大单leaf，4MiB memtable不能保证后续upper文件同样≤4MiB；bottom估计切分后仍有finish元数据，target不是完整物理文件硬上限。未通过改参数/强制sink/降低并发/隐藏drain/额外stall使其表面达标。

有限per-key guard也发现失败，完整内存审计没有恢复：冷开重建后的新Route upper reader partial=15,565,744B、source arena=11,931,696B，按6,020,970个唯一upper key归一化已为36.5356bits/key，超过32。bottom reader partial=53,425,584B，按27,805,247个唯一bottom key为15.3714bits/key；未计独立TableProperties及完整拓扑，不能宣称完整bottom≤16通过。DATA cache不计在这两个partial角色数中；新strict cache charge约3514.68MiB，整进程RSS中位数旧7199.7/leveling7618.9/新7347.9MiB包含query fixture、DB和cache。本负载不能搬用此前11.98MiB读元数据结果，也不能因完整审计暂停放行已知upper超限。

本轮结论是完成用户授权的同规模验证和复测，保留所有通过、失败及未验证项。未恢复性能优化，未修改已验证生产实现，未把原完整目标标记完成。

## 含bottom数据下相对leveling的读元数据净增量（2026-10-15）

用户要求统计新Route相对leveling的净增量。沿用上节48M Put、4MiB write buffer、16GiB cache的实际rep0数据，独立复制数据库，以原已编译Release二进制执行限定范围的驻留归属诊断；生产源码与正式二进制未改。两个模块编译、fixture复制与DB诊断顺序执行，诊断吞吐不计正式性能。完整命令、归属源码、原始成功/失败日志、分类字节、校验和及计算见[净增量报告](bench_results/route_net_memory_vs_leveling_20261015/summary.md)。

| 已归属常驻项（MiB） | 新Route | leveling | 净差，新−leveling |
| --- | ---: | ---: | ---: |
| reader，扣除原生属性自报项 | 65.7952 | 0.7255 | +65.0697 |
| 独立TableProperties，统一分配口径 | 0.6131 | 1.7304 | −1.1173 |
| native filter/index cache，含条目管理 | 0 | 57.1930 | −57.1930 |
| Route来源arena | 11.3790 | 0 | +11.3790 |
| Route snapshot/路由文件目录/状态 | 0.2601 | 0 | +0.2601 |
| 当前Version/FileMetaData已归属部分 | 0.6275 | 0.8601 | −0.2326 |
| 其他cache role | 0 | 0.000084 | −0.000084 |
| 合计，不含DATA cache | **78.6748** | **60.5091** | **+18.1658** |

净增量19,048,184B，相对leveling增加30.0216%，按两边共同的30,337,156个唯一逻辑key为5.0231bits/key。这是整库已归属读元数据净差，非upper/bottom各自净差，非完整DB/RSS/峰值差；不能搬用此前浅树11.98MiB，也不能改变upper partial 36.54bits/唯一upper key已经失败的结论。

leveling raw reader自报含TableProperties，新reader不含；因此从native raw扣除1,201,750B原属性估算，再给双方统一计属性对象/control、动态字符串和map节点的实际分配。reader剩余项仍用各自ApproximateMemoryUsage估算；缓存payload/entry用现场role charge与malloc usable allocations。短warm-up自然加载1043个native filter，最终通过各SST的原生filter虚函数准入全部1045个filter，不读DATA/value；最终1045个filter和1045个index条目全部计入，不把未加载内容记为零。两边cache各role与总usage闭合，SST复制件逐文件核对原摘要且inode独立，最终inferior正常退出。

DATA cache单列：新3514.6837MiB、leveling3807.4082MiB，差−292.7244MiB；已归属元数据加DATA为3593.3586/3867.9172MiB，差−274.5587MiB。DATA差包含树与块布局影响，不解释为索引元数据收益，也不抵消元数据增量。16GiB仍是容量而非usage。

完整内存审计仍暂停。本次只补齐可直接归属的读对象和部分当前Version/文件元数据；完整DB/CF/VersionSet/文件包装、table-cache拥有者、LRU bucket/shard、arena deque管理、所有allocator slack、旧Version及请求/构建/恢复峰值与OS page cache未计，不能把未知差额视为完全抵消，不能宣称完整DB净差恰为18.17MiB或完整bottom≤16通过。原完整目标保持未验收状态，未恢复性能优化。

## AMQ/目录与Route结合的候选重规划（2026-10-15，仅方案分析）

本节回应用户“先思考方案”，不是实现或实测成果。全部数字来自上节原始证据或明确标注的条件推算；本轮未修改生产代码、编译benchmark、运行数据库实验或新增吞吐结果。既有语义、完整来源证明、精确选块、全key校验、旧Version隔离、无native filter/index、错误回退、持久化/WA与内存约束继续保留。

### 事实依据与目标

48M Put的实际读库有64条route、83个upper SST、704个bottom SST；L0=3、L2=16、L3=64，各route可达upper来源恰为5个。这是该固定fixture的拓扑，不是任意运行状态的上界。最新key在bottom的比例80.1531%，只能用来确定优化覆盖面，不能直接冒充计时请求中bottom hit比例或CPU占比。当前bottom lookup未传入proven标志，走完整新reader；专用GetLatestPoint仅用于已有来源证明的upper并满足适用条件。

已有formal-new-route-strict-hit-0.log第一遍32M请求后的采样折算计数为source_clean_miss=25,073,408、bottom_probes=25,649,664、fallback_probes=2,356,480。前两项分别约为请求数的78.35%/80.16%，但这是采样统计而非逐请求来源oracle，fallback_probes还是候选文件次数而非回退请求数。它们说明多数请求已经跳过upper，并非每次Get都执行5个AMQ。因此B主要是空间合并和碰撞/回退路径收敛；不能据来源上界把“删除5个filter查询”乘到全部请求上估计CPU收益。

已知upper reader partial=15,565,744B、来源arena=11,931,696B，按6,020,970个唯一upper key为36.5356bits/key。仅使这个partial回到32，就要删除至少3,413,560B（3.2554MiB）；完整上限还须留出未计开销，不能以这个删减量直接宣布通过。整库已归属元数据新78.6748MiB、leveling60.5091MiB，净差18.1658MiB；不能把reader raw中的AMQ、目录及文件读流混合项直接归为某一个热点。推进空间候选前，需要有限的组件分项：AMQ solution/组管理、目录fence/physical/anchor/数值辅助数组、reader固定与读流、来源table/chunk/control/overlay。完整内存审计仍暂停，但新增结构和迁移共存成本必须单独核实。

### 候选A：底层文件选择、选块与普通最新点读共同收敛

第一步不改SST格式或添加逐key结构：在upper已按完整顺序处理、范围删除覆盖已处理、bottom范围精确选择唯一文件后，建立请求级的底层来源证明。把bottom普通最新读接入专用接口，适用条件继续包括无snapshot/callback/timestamp/merge未完成状态、无相关range复杂语义、支持的比较器/记录类型、同一Version/文件事实及完整AMQ准入。不满足条件返回needs-full-reader，仍走新reader完整路径。文件唯一只证明底层文件选择，不能证明key存在、序列可见或允许忽略更近的upper/范围删除。

随后考虑一个请求级借用结果：同一次定位得到(file metadata、reader identity、block id/extent、准入证明)，后续DATA cache/read和块内解析复用它。它不含长期key→位置表，不拥有Version/reader，不跨此次pin生命周期；绑定Version及reader，失效或复用到另一个key时拒绝。返回值仍复制，GetContext/Block/iterator的完整路径和错误链继续保留，统计计的是实际逻辑读块而不是接口次数。关闭DATA cache时同样保持完整读取语义。

可删除工作是底层的通用GetContext与Block/iterator生命周期、重复来源/目录解析和接口往返，而不是仅少一次比较。预计覆盖较大最新hit来源，但尚无计时Get阶段的CPU证据，不能预测必然达到3M或给出吞吐百分比。

第二步才评估底层route目录。当前FindBottomFile已经精确按范围选择文件，各SST目录也已有common-prefix、dense head ordinal与精确prefix interval优化，不能将这些已有工作重新算候选收益。可替代的是每SST的完整order_prefixes/prefix_bucket_bounds辅助数组：利用bottom文件有序不重叠，在同一Version下按route组织每16个链头的一组锚点，保留文件本身的压缩完整fence和physical extent，route层共享粗区间、文件/组定位。先得到合法文件和候选组，经AMQ后在常驻fence中完成精确块定位，随后才允许DATA读取；prefix相等/边界间隙/历史续块必须保留完整比较和文件范围证明。

route目录只替代原数值辅助数组，不在其上叠加一份展开的全块目录。若每16个head仅留一份8-byte数值锚，锚数组元素理论上可从H降至ceil(H/16)，但还需计文件/组映射、区间表、压缩fence解码与共享对象，不能把15/16直接称作整目录内存收益。代价可能是一次查询解码更多fence，故必须同时测吞吐。历史/独立reader可直接用原常驻压缩fence，不能依赖额外磁盘index或事后猜块。

所有权宜由不可变Version底层视图持有route辅助目录，借用被该Version固定的reader/fence；构建时不长期复制完整fence，采用受影响route的COW或批量组装。旧Version保有原视图，sink替换、恢复重建和发布必须完整。辅助目录不新增持久化索引体系；来源仍是校验后的SST目录与Version文件事实。若必须把全量aux arrays重复保留才能支撑通用reader，空间分支拒绝保留，不能把重复内容漏账。

#### 候选A在sink时的维护契约（方案细化，未实现）

当前PlanScatterTask已经通过SplitBottomOverlaps区分bottom_inputs与bottom_keeps；ApplyTaskDelta把keeps与sink outputs合并、排序，再SetBottom到下一EpochSnapshot。安装前验证所触及route的bottom文件集合与计划一致；无关route的新提交不应使整项任务失效。SetBottom采用目录/chunk的COW，VersionSet安装hook将快照和文件事实纳入同一Version/Manifest提交。候选目录应附着该过程，不新增独立发布点或writer锁。

布局应是“route视图→按文件绑定的不可变group segment”，而不是每次sink都整体重排的全route物理block数组。例如旧[A,B,C,D]中B/C被消费，输出X/Y后，新视图为[A,X,Y,D]；A/D复用原段，X/Y重新生成段，旧视图仍为[A,B,C,D]。局部组编号使用(file identity, local group/block id)，避免文件增删使后续所有块的全局编号失效。读取的最终extent取自匹配文件的校验目录，不能仅凭组摘要预测磁盘块。

sink worker随实际写出的SST目录生成新文件的组锚摘要，或在后台从已完成SST目录校验后生成；不能根据预计输出key范围编造。安装时基于当时current快照应用delta、校验触及route的文件身份/范围/目录代次并组装新route视图，其余route共享；粗区间表若因范围改变需要重算，按实际受影响route计算。新视图、upper来源移除/重建和native文件事实一次发布，不能先让查询看到新目录再安装文件，或让新来源配旧bottom目录。metadata-only sink未改变bottom物理文件时，复用原文件目录段；若身份/协议或目录内容变了则不复用。

所有权须进一步明确：目录段不能只是裸指针指向一个可被table cache驱逐的reader.string。可将文件的压缩目录/组锚抽为不可变共享owner，由reader和相应Version目录共同持有；目录owner本身不持有FD/reader，避免为常驻RAM辅助结构强制pin全部文件句柄。正常打开/重开必须复用匹配文件的owner或计入实际重复分配，不能假设共享已实现而漏账。旧请求pin旧Version，旧段/文件由已有生命周期保留；新请求pin新Version。请求借用token绑定Version、文件身份和reader，不能跨代使用，也不建立长期目录缓存/延迟回收队列。

新文件段构造/校验失败不发布该产物。仅RAM辅助查找结构不可用时，可以使用同Version的文件范围加原常驻压缩fence完成精确选块；这不增加预测失败后的data块探测。SST目录损坏、截断、IO错误则保留原错误，不能用旧段或native reader掩盖。Manifest写入/同步结果不确定时，遵守现有uncertain SST保护；未发布候选内存可释放，不据此提前删除可能已持久化引用的SST。恢复从已提交文件事实及校验目录重建route段，不新增另一份持久化全route目录。

维护不是O(1)：设输出新段共有G_out个组、受影响route有F_r个文件和G_r个组，基本段生成为O(G_out)，路由文件描述符复制/排序和粗表修订至少依赖F_r及所用粗表；若选择扁平route锚数组，保守会额外付出O(G_r)复制，不能称作仅增量更新。分段布局可避免复制未改文件的完整fence，但是否需要route级全量锚重排仍须按最终布局计时。峰值包括旧pinned段、新段、worker handoff、COW粗表和文件/reader拥有者共存；正常GC只释放最后owner已退出的旧段，不能提前回收或无限留代。段摘要的生成、校验、重建及失败重试必须计入sink/发布/flush-drain/恢复成本。若这些成本超过收益或必须保留两套完整辅助数组，则拒绝目录空间分支。

### 候选B：将upper来源选择与成员准入合并为按route维护的结构

这是主要空间重规划候选，不能通过把现有22-bit来源class直接当成员filter来实现。现有capsule保存每个upper SST、每个scope的完整I32集合，但没有每个完整key的独立guard/完整系数材料。将若干capsule简单并起来，并不能重建当前全key Ribbon AMQ；若为此增写guard/系数，新增持久化字节、构建/恢复材料及WA都须重新计入。

一种可复用既有证据的候选是：保留完整32-bit I的可逆压缩字典，输出该I在当前route所有upper来源中的成员集合，而不是仅最新handle。集合可用Version内紧凑来源编号、常见singleton编码及有界多来源列表/位图表示；涵盖删除、merge与全部历史出现位置。所有真实key产生的I必须包含其所有可达来源；不同完整key的I碰撞合并来源集合，增加假阳性候选，不覆盖或删除任何成员。查询得到来源集合后按原canonical顺序处理，空集合可跳过upper。范围删除仍先走完整range lane，不能由point集合的空结果授权跳过范围语义。

这样有机会以一个route级查询替代“来源class表 + 多个upper SST AMQ查询/常驻内容”，缩短候选来源集合，同时避免已有压缩class映射和文件guard的双重常驻表示。它仍没有full-key或逐key最新块位置。不能仅保存“最新I来源”然后将其当所有查询的真实最新来源；碰撞、历史与不同文件中的版本会使该结论不成立。

概率只作条件规划：在I32对不同key近似独立均匀、查询不适应seed、完整来源集合和精确选块的前提下，错误来源包含query-I的概率由其不同key数/2^32界定；整条route错误读块预算可用sum_f(n_f/2^32)，重复版本/文件重叠按物理来源分别保守计。该fixture upper物理point行共6,124,407，平均每route约95,694行；平均规模的32-bit碰撞union bound约0.00223%，而22-bit对应约2.28%。这些是平均规模条件推算，不是最坏route保证或多seed测量。完整预算仍须加入字典实现的额外误判/dirty回退、source不完整模式及文件AMQ路径；准入须逐route、逐publication使用实际可达来源，不能以平均值宣称≥99.5%。

这种结构省不省空间取决于I字典tag宽度、负载率、来源集合编码、多来源/碰撞例外与allocator/COW开销。I从22升到32会增大来源tag；省去文件AMQ不一定足以抵消。必须比较替代后的总bytes，不能只报删除了多少AMQ。高来源数、密集重复写和范围删除可能扩大集合或维护成本，需明确的有界编码和完整回退。

当前来源table在slot_bits≤16时能按一整个4-slot bucket批量取值；I32及多来源payload可能越过这条边界，使多数已clean-miss的请求也承担更宽的bucket读取。故更少的AMQ调用不等于更短的全请求路径。I32碰撞准入也不必然比现有“22-bit来源class + 独立SST guard”的组合拥有更低实测多块率，必须比较完整概率预算、独立样本和端到端吞吐。

更难的是所有权与完整回退：不能额外常驻新字典却保留全部原来源表/AMQ，还声称节省；不能在共享reader上原地删除旧Version依赖的AMQ。候选需要区分不可变SST数据/压缩目录owner与Version绑定的成员准入视图，并让尚在pin中的旧视图拥有其原内容。Capsule损坏/缺失、工具直接打开SST、历史与完整reader入口必须仍有文件级正确性和错误处理；文件AMQ可继续作为原SST中的恢复/回退依据，但是否能避免长期驻留、会否变成请求级metadata IO或抬高恢复峰值尚未解决。当前正常Open的AMQ格式/校验错误不能因不驻留而被隐藏。

因此B只有在替代后的常驻账、冷启动/损坏回退、旧Version与请求/构建/恢复峰值、全部维护工作均可闭合时才值得实际实施；保留原AMQ的诊断模型只能证明候选集合/CPU路径，不能计为完成空间优化。不能通过降低后台并发、新增stall、限制树规模或删除功能使它可行。

### 概率预算与不优先的结构

无论保留SST AMQ还是采用B，Route拓扑都应参与publication的完整概率预算。当前ComputeReadSourceBudget尚未接入全部生产发布，本节不将它冒充已有保证。可达upper少时理论上可以减少guard列，但共享SST覆盖多route，宽度应满足全部覆盖route及pinned视图的约束；未来来源增长还涉及升宽和双代成本。当前5个来源若都为10-bit guard，条件union bound为5/1024，刚好给出99.5117%单块下界；不意味着降宽对负读、尾延迟或完整内存一定合格，因此不作为主攻候选，也不通过改准备口径直接验收。

不优先做整route的union Bloom/AMQ叠加层：通常不能直接选SST，且会在保留各文件filter之上增加常驻内容和重建工作。只有能明确替代现有内容、测得其节省的IO/CPU超过维护成本时才重新考虑。

不优先做“每个key直接取回block id+guard”的统一检索表。4MiB/4KiB量级文件约有1024个块，block id本身约需10bit，bottom现用9-bit guard，原始结果已约19bit/key，还未计槽位余量、历史/异常与目录，难以满足完整bottom≤16；按route全部块编号更宽。分组后的小block码可以另作空间分析，但必须先有精确组定位、完整key校验和恢复信息，不能借此引入全局最新位置表或预测失败跨块搜索。

### 后续顺序与拒绝条件

若用户后续要求实际开发，先做有限组件拆分与计时Get阶段证据；优先A的底层普通最新接口同树验证，再分别比较A的组锚目录与B的upper联合结构，不同时改树、缓存、数据规模及AMQ精度。B先证明所有I成员的来源集合包含关系、碰撞/dirty/失效与故障回退，再实现明确替代关系；不得用分析原型结束实际开发任务。

每个候选须独立完成代码、Release编译、针对性正确性与故障/旧Version检查、同树cache-on和cache-off诊断；有稳定收益或明确空间收益后，才按原数据规模重新建库、三轮完整对照。strict all-hit独立，区分upper/bottom来源和真实请求分布；Get与open/recovery/fixture/close分别计时。原始命令、源码/二进制摘要、顺序与失败日志保存。维护/持续写/compaction/flush/drain/恢复、全部持久化与重试字节、相关增量内存及旧代峰值分别检查，不以读吞吐或DATA cache差额抵消失败项。

拒绝条件包括：AMQ假阴性或完整来源缺失、读盘前块选择不精确、跳过完整key/可见性/范围删除校验、旧Version原地失效、错误被缓存/忽略、必须叠加重复常驻结构、不能核算迁移/恢复峰值、原功能退化、维护/WA不闭合，以及仅表达式或微基准收益而端到端吞吐不稳定。现有SST>4MiB与upper partial超限继续作为已知失败；本节没有修复或验收这些问题。

## 候选A第一步：bottom普通最新点读（2026-10-15）

按用户指示只实现bottom专用普通最新点读，不实现bottom按route重组目录。`db/epoch/epoch_engine.cc` 在同一pinned Version完成upper点来源及range-tombstone处理、并由常驻bottom范围目录选出唯一文件后，将底层读标记为已证明来源。新reader仍执行AMQ准入、精确块选择、完整key校验、版本可见性和owned-value返回；未满足原Get适用条件的请求仍使用完整reader路径。该修改不增加持久化或常驻逐key结构，也不改变block cache关闭时的语义。

`EpochNewPathTest.FlushedKeysStayFastAcrossScatterSinkAndReopen` 在scatter、sink和reopen后找到一个只由bottom覆盖的最新key，核对完整value，并在Debug/SyncPoint构建中断言该请求没有创建通用`GetContext`。Release和ASAN目标均编译并通过。候选生产源码SHA-256为`8834e1692f24956eab2b4e3961c6b0cceae9ca64918b569c658c559ec36b0432`，测试源码SHA-256为`82e5cf4346d97467e990789da93241d0ede16fc1b4f773437b5b193b20db0a5c`；Release `db_bench` SHA-256为`6ce7ee7a1dfd19d66a7814120da692f0ff82fbdf3bad1c402d259def19666cf2`，冻结v48二进制为`3002b2ea351db3db512b58a5bd3caf77fad53509bac665d6d5a1a5a2bd33b7f8`。

同树三轮对照使用同一套独立复制的48M Put数据库、相同48M候选key空间和参数，最新key在bottom的全量census比例为80.1531%；每轮交错运行，单独报告每遍4M/thread、8线程严格全hit（每遍32M Get，4M/4M found）：

| 读负载 | v48中位 ops/s | 候选中位 ops/s | 变化 |
|---|---:|---:|---:|
| strict hit，第1遍 | 1.845270M | 1.889698M | +2.41% |
| strict hit，第2遍 | 1.863095M | 1.911939M | +2.62% |
| readrandom，第1遍，4M均命中 | 2.031817M | 2.121132M | +4.40% |
| readrandom，第2遍，2,527,974/4M命中 | 2.916909M | 3.019387M | +3.51% |

严格全hit收益稳定但幅度有限；混合readrandom的第二遍包含约36.8%未命中，不能替代strict hit。按用户指示，负读不作本候选可行性门槛；三轮原始日志仍保留。基于稳定但偏小的strict收益，本候选暂时保留，后续YCSB A-F仍须检查该路径在正常工作集中的适用性；它尚未达到3M ops/s或相对v48提升50%的总目标。完整命令、环境、数据库副本、运行顺序和全部日志见`docs/bench_results/route_bottom_candidate1_20261015/`。

## 候选A第一步：涉bottom db_bench后补YCSB A–F（2026-10-15）

完成bottom专用普通最新点读后，先按前述涉bottom fixture、Release参数和三轮交错顺序重测db_bench，再用同一组新Route/leveling基准fixture运行YCSB标准A–F操作组合。底层读候选保留；YCSB没有改动生产代码。

涉bottom db_bench的正式中位数及每轮原始输出保存在`docs/bench_results/route_bottom_candidate1_20261015/`。v48与候选均用48M Put数据库、最新key在bottom占80.1531%、固定16GiB block cache；严格全hit各自独立计时，8线程每遍32M Get且4M/4M命中。候选第1/2遍分别为1.889698M/1.911939M ops/s，v48为1.845270M/1.863095M，即+2.41%/+2.62%。该稳定收益远低于3M和+50%目标；候选仍暂时保留。readrandom是另一个含miss负载，不用其结果替代strict hit。

YCSB A–F采用标准工作负载比例和操作形状（A 50/50读/更新，B 95/5读/更新，C全读，D 95%最新记录读/5%插入，E 95%短范围扫描/5%插入，F 50%读/50%读改写），定义见[YCSB core workloads](https://github.com/brianfrankcooper/YCSB/blob/master/doc/coreworkloads.html)。这是本仓库的Release C++ profile adapter，直接经RocksDB C++ API访问两个引擎，并非上游Java YCSB客户端；各运行使用相同seed，Zipf theta=0.99，E的扫描长度在1–100条间均匀抽取。操作计时包括驱动的随机数生成、直方图计时和同步insert分配开销，因此这里只比较本驱动同平台的配对结果，不把绝对数值当作其他YCSB客户端/论文结果。

数据集有16,000,000个唯一key（高于1,000万），每个value 1,000B、key 72B；key为8字节little-endian ID加64个`'0'`，构建时启用`reverse_key_bytes=true`，64条Route各接收250,000个key，避免路由字节为零。两套数据库使用64MiB write buffer及64MiB target SST，关闭压缩；新Route为fanout=4、4个non-bottom stage，leveling为5层。完整fixture census确认Route最新key在bottom为15,697,507/16M（98.1094%，每route 245,272–245,276），leveling最深非空层为14,836,121/16M（92.7258%）；两者均超过80%，Route实际比例高于目标值。两边总文件数均280，Route有256个bottom SST、leveling最深层有256个SST。输入key数、Route路由分布、完整key/value摘要、层级和文件清单见`docs/bench_results/route_ycsb_ab_20261015/dataset-and-config.json`。

所有正式profile进程开启block cache，容量按各自建库后目录字节的25%计算：Route数据库17,685,376,746B、cache 4,421,344,186B；leveling数据库17,563,523,407B、cache 4,390,880,851B。新Route允许cache DATA并严格不启用filter/index；leveling启用Bloom filter及filter/index cache。每轮从独立DB目录副本打开，SST只读硬链接、元数据独立复制；运行前对SST请求`POSIX_FADV_DONTNEED`以降低OS页缓存带入，记录显示无请求错误，但该系统调用是best effort，不能保证每次均为冷页缓存。每个数据库×workload做三轮，每轮5M操作、8线程固定在CPU 0–7；engine和workload顺序交错，配对seed相同。

三轮吞吐中位数如下，括号内是三轮最小至最大值；ops/sec只计5M workload操作阶段，不包含打开、flush、drain和关闭：

| YCSB | 新Route ops/s（范围） | leveling ops/s（范围） | 新Route变化 |
| --- | ---: | ---: | ---: |
| A | 314,525（277,953–326,154） | 306,394（262,093–320,563） | +2.65% |
| B | 343,012（329,759–343,025） | 306,633（306,462–312,402） | +11.86% |
| C | 339,612（327,010–341,919） | 299,981（291,640–301,040） | +13.21% |
| D | 171,412（168,443–173,124） | 157,627（156,263–158,491） | +8.75% |
| E | 11,701（11,214–11,774） | 95,684（90,642–96,047） | −87.77% |
| F | 204,683（193,213–209,693） | 215,494（184,095–224,584） | −5.02% |

E每次短扫描1–100条，三轮每引擎每轮均约239.8M实际扫描记录、零错误；Route只有leveling约12.2%的操作吞吐。A–D的读偏重/读最新组合有2.65%–13.21%中位数增益，但A-D收益不能抵消E的范围扫描退化；F也有5.02%退化。因而候选A仅在普通最新点读方向显示小幅优势，不能宣称新Route在通用YCSB负载下整体胜出。

每轮还把非操作阶段独立计时。下表为三轮中位秒数，顺序为open/flush/drain/close：

| YCSB | 新Route open/flush/drain/close (s) | leveling open/flush/drain/close (s) |
| --- | ---: | ---: |
| A | 0.213/0.094/1.543/1.275 | 0.068/0.055/23.102/0.006 |
| B | 0.210/0.163/0.000/1.926 | 0.072/0.050/0.240/0.005 |
| C | 0.207/0.000/0.000/2.142 | 0.070/0.000/0.000/0.003 |
| D | 0.211/0.138/0.043/2.131 | 0.067/0.043/7.899/0.005 |
| E | 0.208/0.086/0.000/1.946 | 0.070/0.043/5.328/0.005 |
| F | 0.236/0.170/0.162/1.934 | 0.072/0.074/20.728/0.006 |

这组阶段计时显示Route打开和关闭较慢，而leveling在A/D/F的后台drain耗时明显更高；它们各自独立报告，不并入上述操作ops/s，也不据此改变workload吞吐结论。正式36组（2引擎×6 workload×3轮）全部退出码为0，每组均完整执行5M操作，所有Get、Put、scan和drain状态错误计数为0。该结果支持测试路径的功能运行，但不替代全面数据一致性、故障恢复或全功能正确性验证。

复现证据在`docs/bench_results/route_ycsb_ab_20261015/`：完整运行命令与顺序为`ycsb-run-order.jsonl`，每次运行的原始stdout/stderr及`/usr/bin/time -v`输出在`logs/r*-{A-F}-{new-route,leveling}.log`，汇总为`ycsb-results.json`；准备/构建日志、来源分布、页缓存建议、参数和数据校验在相邻manifest与日志中。运行时CPU为Xeon Gold 5218R，Linux 6.8.0-134，固定CPU 0–7。Release `db_bench` SHA-256=`6ce7ee7a1dfd19d66a7814120da692f0ff82fbdf3bad1c402d259def19666cf2`，profile driver SHA-256=`098813ae901b2a622ccb4e3f99ba1ed3fa64854945de1c4ce4dc752925bdb019`，其源码SHA-256=`d971da4243384911ac8bb7fcb7e179e000ee0ed4315e79d926a1afca9a7fde07`，链接的Release库SHA-256=`75c39826b93b5b4e883e8ebc87354312fac71cd48a8983c1057f6708cbfb2b5c`。候选生产源码和针对性正确性测试的摘要及结果记录在上一节。

本轮将候选A保留为一项普通最新点读局部优化，但其db_bench strict-hit收益只有约2.5%，YCSB-E和F又分别出现显著范围读与读改写退化。没有继续做bottom route目录（候选A第二步）或upper来源联合结构（候选B）；下一步若继续，先针对E的扫描路径定位成本并解释Route close/drain差异，再决定是否保留该优化，不能用A–D的增益平均掉E/F退化。原canonical 3M/+50%目标、其他负载3%边界及完整功能、WA和内存要求均未因此验收。

## 候选A第二轮：底层文件、块和返回值的单次直达路径（2026-10-15）

按用户“只做1”的范围，未实现route分组bottom目录或其他读路径候选。对上一轮bottom入口再收敛一次：`FindBottomFile`在当前请求绑定的EpochSnapshot上选出唯一bottom `SstRef`，随后只在同一pinned Version中解析一次`FileMetaData`。普通最新读适用时直接借用其resident `TableReader`，由一个`GetLatestPoint`调用执行AMQ准入、精确块选择、完整key和可见性检查、值复制；value/deletion/authoritative-absence结果直接返回最终Status，不再进入通用lookup闭包、`GetContext`或`FinishGet`转换。reader缺失、读选项复杂、范围墓碑/merge覆盖或专用reader拒绝时，使用已解析的同一`FileMetaData`转回完整新reader路径。reader/query/value仍只在本次pinned Version和调用中借用，没有新增常驻索引或改变block cache关闭时的文件读取/返回值所有权。

候选Release、ASAN目标均编译通过。`EpochNewPathTest.FlushedKeysStayFastAcrossScatterSinkAndReopen` 在无block cache的默认测试配置下验证scatter、sink、reopen后的bottom值，并用SyncPoint确认普通命中未创建通用`GetContext`；Release和ASAN均通过。另有`CacheOffAndDataOnly/EpochDataCacheTest`中范围、历史、reopen、LatestPoint可见性回退的4个cache-off/data-only参数化测试通过。新二进制的YCSB A–F smoke（12组×20k操作）全部退出码0、错误0；Release与ASAN的命令/输出保存在`docs/bench_results/route_bottom_shortpath_20261015/logs/epoch-validation-release.log`和`epoch-validation-asan.log`。

### 新代码的涉bottom db_bench对照

以本轮同一次交错测量的冻结v48为基准，使用原48M Put数据库、同一4MiB SST/write buffer、16GiB block cache、8线程和相同strict-hit/readrandom参数。v48与候选数据库均为独立复制；运行顺序按轮交错，所有18个进程均退出码0。当前轮严格全hit仍单独报告：每遍8线程合计32M Get，所有候选key均命中；三轮的两个readrandom pass分别取中位数：

| 读负载 | 冻结v48中位 ops/s | 新短路径中位 ops/s | 变化 |
| --- | ---: | ---: | ---: |
| strict hit，第1遍 | 2.330331M | 2.395400M | +2.79% |
| strict hit，第2遍 | 2.336304M | 2.401079M | +2.77% |
| readrandom，第1遍，4M/4M found | 2.483519M | 2.613409M | +5.23% |
| readrandom，第2遍，2,527,974/4M found | 3.499227M | 3.617282M | +3.37% |

新短路径在冻结v48上继续呈现小幅、方向一致的strict-hit增益，但绝对中位数2.395M/2.401M仍低于3M；含miss的第二遍不代替strict-hit。与上一次测量的吞吐不横向混合：本轮数据库重新完整复制，宿主页缓存和负载时点不同，故只使用本轮交错v48配对值计算提升。完整命令、每遍命中数、CPU/内存/系统I/O和原始日志见`docs/bench_results/route_bottom_shortpath_20261015/benchmark-environment.json`与`logs/r*-{v48,candidate2}-{strict-hit,random}.log`；冻结二进制SHA-256仍为`3002b2ea351db3db512b58a5bd3caf77fad53509bac665d6d5a1a5a2bd33b7f8`，本轮Release `db_bench` SHA-256为`46300c8004e4bd28051aa4e3b0f653a9ed1280290c0794be96c08360c757807c`。

### 重新运行leveling与新Route的YCSB A–F

沿用前节通过census的同一16M-key数据集与标准配置：64MiB write buffer/SST、Route fanout4和4个non-bottom stage（64条route，输入每route正好250k），leveling 5层；实际最新key在bottom/最深非空层比例为98.1094%/92.7258%。Route使用`reverse_key_bytes=true`，block cache按基础DB目录字节的25%设置：Route 4,421,344,186B/17,685,376,746B，leveling 4,390,880,851B/17,563,523,407B。两个引擎均开启block cache；Route仅DATA可进入缓存，leveling启用filter/index缓存。所有组使用同一Release C++ YCSB profile adapter和同seed配对，3轮交错、每引擎每workload 5M操作/8线程，操作计时和生命周期分项的口径与前节相同。

新短路径的每组原始吞吐及三轮中位数如下：

| YCSB | 新Route ops/s（范围） | leveling ops/s（范围） | 新Route变化 |
| --- | ---: | ---: | ---: |
| A | 335,649（276,449–337,404） | 289,703（249,343–329,093） | +15.86% |
| B | 335,900（334,684–343,511） | 300,514（295,087–314,301） | +11.78% |
| C | 341,884（338,072–343,512） | 300,261（296,823–302,193） | +13.86% |
| D | 173,426（170,631–173,607） | 157,159（153,385–159,654） | +10.35% |
| E | 11,863（11,703–11,908） | 97,860（93,401–97,965） | −87.88% |
| F | 200,997（186,588–236,209） | 224,374（180,461–226,658） | −10.42% |

E的三轮每次实际扫描记录数两边一一相同：239,812,529、239,875,076、239,848,778；新Route吞吐约为leveling的12.1%。A–D配对中位数较高，F低10.42%，E仍是显著范围扫描退化；这些项目分别保留，不用均值互相抵销。三轮每组完整执行500万操作，36组均退出码0，Get/Put/scan错误为0。该adapter的性质和限制仍见前节；这不是上游Java客户端结果或完整故障/功能验收。

三轮open/flush/drain/close中位秒数分开列出（小于0.0005秒的值四舍五入为0.000）：

| YCSB | 新Route open/flush/drain/close (s) | leveling open/flush/drain/close (s) |
| --- | ---: | ---: |
| A | 0.207/0.078/1.627/1.075 | 0.066/0.095/22.900/0.005 |
| B | 0.214/0.140/0.000/1.776 | 0.084/0.062/0.000/0.003 |
| C | 0.223/0.000/0.000/1.937 | 0.084/0.000/0.000/0.003 |
| D | 0.212/0.123/0.047/2.128 | 0.090/0.055/7.830/0.005 |
| E | 0.214/0.091/0.000/1.762 | 0.082/0.043/5.111/0.005 |
| F | 0.212/0.252/1.184/1.683 | 0.067/0.060/18.685/0.006 |

复现材料保存在`docs/bench_results/route_bottom_shortpath_20261015/`：YCSB的完整命令、seed、运行顺序、缓存比例和原始结果为`ycsb-run-order.jsonl`、`ycsb-results.json`及`logs/r*-{A-F}-{new-route,leveling}.log`；复用fixture的准备记录为`base-fixture-load-order-reference.jsonl`，构建命令和hash为`driver-build.json`、`logs/driver-build.log`。本轮profile driver SHA-256=`c764b4e4c2eb14e21f195b92b48b9b0f5db06b285342beefa882f70d219d195d`，链接Release库SHA-256=`cc3249112a4b718849aeb2dda7f7638aa23d1bd5163983554ecb76ca2f1361dd`，生产源码SHA-256=`ad0fb172d67156dfc478d404e0ad67365e752091bb8f8577479227ce3e9675f1`，针对性测试源码SHA-256=`82e5cf4346d97467e990789da93241d0ede16fc1b4f773437b5b193b20db0a5c`。

本轮证明该普通最新bottom路径在同轮db_bench strict-hit中保持约2.8%的收益，并已把文件到reader、块目录和值返回串为一次请求内的直达路径；但没有达到3M ops/s，YCSB-E/F相对leveling仍有显著退化。除这一项外没有实现其他结构优化。YCSB与目标测试只证明所测路径和profile成功运行，不证明范围删除、snapshot、backup、工具、全部损坏恢复、WA、内存上限等全部原约束通过；总体目标仍未据此宣告验收。

## db_bench与YCSB提升比例的口径核对（2026-10-15）

用户询问YCSB A–D提升为何小于db_bench。最近db_bench约2.8%是候选新Route相对冻结v48，并非相对leveling；YCSB A–D约10%–16%是新Route相对leveling，两组百分比不能直接比较。更早同为新Route相对leveling的db_bench strict-hit约90%，其设置为24B value、4MiB SST/write buffer、16GiB block cache；YCSB为1000B value、64MiB SST/write buffer、约4.1GiB cache（基础DB约16.4GiB，容量25%）。此前DATA cache实际charge约3.5–3.8GiB，16GiB容量足以容纳该数据集；这不等于证明每次Get均cache hit。数据块读取、缓存容量与值复制在两套配置中的权重不同，因此不能把约90%到约14%的变化直接归因为reader优化失效。

两组的树和来源也不同：此前Route/leveling最新key在bottom/最深非空层为80.1531%/59.1300%，YCSB基础fixture为98.1094%/92.7258%；这只是key census，Zipf请求的来源比例仍不能由其直接推出。YCSB A/B包含50%/5%更新，D包含5%插入，WAL开启；db_bench该读对照没有并发写且禁用WAL。YCSB C虽全读，仍有更大value、25%缓存、不同树、Zipf选择及逐操作随机数/计时/直方图开销，故不能单靠混合写解释C的差距。以上是已核实的配置差异；没有匹配配置的消融和计时阶段profile，尚不能量化各项对提升比例的贡献。

本次源码核对还发现此前D的标准性表述有误：`Zipfian::Next`返回`Fnv64(rank) % n`，D却把该散列值当作距最新已插入ID的偏移。该实现不能保留“距最新记录越近越热门”的Zipf秩分布。因此前两轮D原始吞吐仍作为该自定义负载的测量证据保留，但不能视为标准YCSB read-latest结果，也不能据其解释最新记录/memtable命中收益；标准D需修正采样并重测，当前未验证。该缺陷不影响A/B/C已有代码采用的散列Zipf选择。之前将全部A–F均称为标准profile完成的说法须据此收回D部分。

## 20M-key、无block cache的YCSB A/B/C/D/F重测（2026-10-15）

按用户要求，两边关闭block cache，leveling保留原生Bloom filter（10 bits/key）和index，并由TableReader常驻持有：`no_block_cache=true`、`cache_index_and_filter_blocks=false`、`max_open_files=-1`。新Route的block_cache为空，继续使用外置AMQ/精确目录，原生filter/index仍禁用。关闭block cache不等于关闭TableReader元数据或OS页缓存。生产源码和Release库未改动，本轮只调整测量驱动与负载；证据独立保存在`docs/bench_results/route_ycsb_nocache_20m_20261015/`。

两个基础DB各重新加载20,000,000个唯一key；72B key、1000B value、little-endian ID、64MiB SST/write buffer、8线程、fanout4/4个non-bottom stage与leveling 5层的设置沿用前轮。`fillseq --num=20000000 --threads=8`的实际语义是每线程写完整key空间，因此各执行160M Put，而不是20M Put；前轮16M-key同口径为128M Put。加载、flush、drain和全量census与正式吞吐测量分开。census确认两个DB均有20M唯一key，key摘要`a49b62bde52f2c83`、value摘要`c5a2838f0cf1608f`一致，64条route各312,500个key。新Route最新key在bottom为19,633,369（98.166845%），350个SST中320个bottom SST；leveling最深层为18,880,343（94.401715%），353个SST中327个最深层SST。基础DB的完整文件清单和分布见`dataset-and-config.json`。

修正D：各worker持有独立Zipf秩采样器，读取最近已成功提交的ID `high`，从`high+1`个记录的未散列Zipf秩中抽取距最新的偏移，随后返回`high-rank`；成功插入后才发布新的high，zeta随记录数增长增量维护。该行为参照[YCSB SkewedLatestGenerator](https://github.com/brianfrankcooper/YCSB/blob/master/core/src/main/java/site/ycsb/generator/SkewedLatestGenerator.java)及[ZipfianGenerator](https://github.com/brianfrankcooper/YCSB/blob/master/core/src/main/java/site/ycsb/generator/ZipfianGenerator.java)，本驱动使用包含全部已提交记录的`high+1`范围；仍是C++直接API profile adapter，不宣称与上游Java客户端绝对性能等价。A/B/C/F保留原散列Zipf选择，E按用户要求不测。1M次固定规模抽样的最新单key/最新1%/最新10%概率为5.2938%/72.2671%/85.9375%，对应Zipf求和预期5.29564%/71.8024%/85.7389%；增量扩展与直接初始化的100k次抽样一致，另1M次增长规模抽样均在已提交范围内，最新key命中53,366次。检查正常退出，原始输出见`logs/sampler-validation.log`；前轮错误D的数据继续保留，但不能与本轮视为同负载消融。

针对用户对500万操作窗口过短的疑问，正式每组提高到20M操作、三轮交错，共2引擎×5负载×3轮=30组/600M操作。key数量与操作数分开记录；Zipf重复访问热点，操作数达到key数不等于全key覆盖。正式前10组×20k操作的smoke全部退出0，Get/Put状态错误0，block cache容量/使用量/pinned量均0。正式30组现已全部完成，未用短运行代替正式结果。


三轮中位数如下，括号为全部三轮的最小–最大值；变化为新Route中位数/leveling中位数−1，所有轮次均纳入，没有挑选最好一轮。ops/sec仅计workload操作窗口；F的一次读改写仍计一次操作，内部Get/Put分别记录。

| YCSB | 新Route ops/sec（范围） | leveling ops/sec（范围） | 新Route变化 |
| --- | ---: | ---: | ---: |
| A | 270,318（249,637–332,293） | 195,423（174,395–216,535） | +38.32% |
| B | 563,280（554,549–572,549） | 516,328（516,244–546,988） | +9.09% |
| C | 579,428（579,302–579,562） | 530,196（525,764–532,307） | +9.29% |
| D | 605,754（593,369–637,407） | 582,256（508,073–612,109） | +4.04% |
| F | 223,165（222,862–229,630） | 164,599（160,526–205,555） | +35.58% |

A和F显示较大的中位数优势，但A两边吞吐随轮次降低、leveling F波动明显，尚未通过profile将波动归因。C最稳定：三轮配对增益分别9.26%/10.21%/8.88%，新Route自身最大最小差约0.045%。D三轮配对变化为−1.04%/+16.79%/+9.47%，中位数之比+4.04%不能描述成每轮稳定提升4%；它与旧版错误D也不能直接比较。B三轮配对分别+7.40%/+4.67%/+9.11%；中位数之比不是配对百分比的中位数。

三轮生命周期分项中位秒数如下（小于0.0005秒显示0.000）。打开、flush、drain和关闭都未合并进操作ops/sec，也没有删除drain工作。

| YCSB | 新Route open/flush/drain/close (s) | leveling open/flush/drain/close (s) |
| --- | ---: | ---: |
| A | 0.267/0.157/0.361/0.021 | 0.133/0.110/20.204/0.016 |
| B | 0.253/0.167/0.000/0.018 | 0.148/0.083/1.431/0.024 |
| C | 0.251/0.000/0.000/0.009 | 0.130/0.000/0.000/0.021 |
| D | 0.265/0.158/0.000/0.020 | 0.139/0.102/20.459/0.023 |
| F | 0.250/0.165/0.275/0.025 | 0.135/0.089/39.909/0.014 |

正式30组全部正常退出，每组实际完成20M操作，合计600M操作；Get合计528,006,956次、Put合计131,986,896次，状态错误0。相同seed配对的操作类型/Get/Put计数逐项一致。纯读C每引擎三轮合计60M Get，全部找到已加载记录且值长度1000B；所有point-read负载都将NotFound或异常value长度计为错误。两个引擎所有正式及smoke进程的block cache容量、使用量和pinned量均为0；native leveling的filter/index仍在TableReader中，不能把零block cache使用解释成零读元数据内存。这是所测路径的状态/长度检查，不等同于并发更新后的逐value对照或全功能/故障恢复验收。

正式期间固定CPU 0–7、OMP_NUM_THREADS=1，8个前台线程，后台16 jobs/16 compaction/4 flush；WAL开启、无压缩。每次从基础DB独立复制，SST只读硬链接、其他元数据复制；写入与compaction只改变本次目录，不串入下一负载。所有运行前均请求共享SST的POSIX_FADV_DONTNEED，未收到请求错误，但该建议不保证实际物理冷读；OS页缓存仍开启。基础DB目录体积为新Route22,279,902,108B、leveling21,948,489,876B，容量均设0，与目录体积无比例关系。完整准备、flush/drain、census、运行顺序和time -v输出保留，编译、准备/验证、吞吐各阶段没有并行执行。

复现文件均在`docs/bench_results/route_ycsb_nocache_20m_20261015/`：`load_and_probe.py`/`load-run-order.jsonl`和`dataset-and-config.json`记录新建库、完整树与key census；`build_ycsb_driver.py`、`build_tree_probe.py`及各build JSON保存完整编译命令与摘要；`run_ycsb.py`/`ycsb-run-order.jsonl`和`logs/r*-{A,B,C,D,F}-{new-route,leveling}.log`保存全部30组命令、seed、环境、顺序和原始输出。`ycsb-results.json`保留各组ops和分项计数/阶段，`comparison-summary.json`给出三轮汇总，`measurement-audit.json`核对操作计数、错误、配对和cache关闭。源文件/二进制运行前后摘要一致，见`source-and-environment.json`；含新增未跟踪源码的生产文件摘要目录为`production-source-file-hashes.json`。

本轮driver源码SHA-256=`547a250aba32140d117c0a5d6a5d5ee84d6375ac2c3c22606d6b1c9d09ea676d`，driver二进制=`e9ccc48322180f100d8f3da8e055b185bbfb7ce0246386ae83fae50d0b611d14`；Release静态库仍为`cc3249112a4b718849aeb2dda7f7638aa23d1bd5163983554ecb76ca2f1361dd`，建库db_bench仍为`46300c8004e4bd28051aa4e3b0f653a9ed1280290c0794be96c08360c757807c`，生产`epoch_engine.cc`仍为`ad0fb172d67156dfc478d404e0ad67365e752091bb8f8577479227ce3e9675f1`。这轮改动不涉及生产读算法或缓存关闭语义。相比前轮，key数16M→20M、每组操作数5M→20M、缓存/leveling元数据持有方式和D采样均发生变化，因此不能将跨轮绝对吞吐差异单独归因于关闭block cache；本轮只能直接支持相同新配置下的两引擎配对结论。E按要求未测，既有E退化证据未被本轮结果覆盖；原canonical点读目标、完整WA/内存/故障和功能约束也未因此新增验收结论。


## 20M-key YCSB-C的perf与I/O归因（2026-10-15）

本轮按用户要求分析C纯读吞吐较低、相对leveling优势有限的原因，没有修改生产代码或执行新优化。继续使用前节通过census的两套20M-key基础DB、72B key/1000B value、64MiB SST/write buffer、8线程CPU 0–7、block cache关闭；leveling的原生filter/index仍由TableReader常驻持有。每组20M Get，seed=20261082，所有命中、value长度1000B、状态错误0。独立临时目录为`/tmp/route-ycsb-c-perf-20261015/`；SST硬链接只读，其他元数据复制。证据独立保存于`docs/bench_results/route_ycsb_c_perf_20261015/`。

### 采样窗口与限制

从上一轮冻结driver复制诊断源码，只增加阶段控制和边界计数：DB打开/恢复、Zipf初始化完成后，通过perf control FD发送enable并等待ack；随后读取阶段起始rusage和`/proc/self/io`，进入原样的workload循环；worker join后记录结束计数并disable，再执行flush/drain/close。没有更改逐操作逻辑、查询分布、校验、DB接口、所有权或生产库。perf stat与perf record各单独运行，两引擎顺序执行，编译/短验证/统计/采样分开。record使用cycles、399Hz、frame-pointer调用栈；记录的常规准备条件依旧是逐SST请求POSIX_FADV_DONTNEED（best effort），不是假定物理全冷。

系统perf_event_paranoid=-1，硬件事件可用且stat事件显示100% running，无事件复用缩放。kptr_restrict=1、内核符号不可读，故不对内核地址强行命名。使用perf script完整调用栈把包含`__libc_pread`的内核样本与其他内核样本区分；不是把全进程kernel占比直接当作Get的pread开销。rusage和/proc计数只覆盖workload窗口，但含边界诊断读取、线程启动/退出和极少量后台日志活动；syscr是所有read类调用，不是精确pread trace，rchar为成功返回的逻辑读取量，read_bytes为进程归属的存储读取计账（可能包含预读），不是设备级逐请求跟踪。边界自身只有少数次read、百余字节，表中按近似读调用/Get报告。初次诊断驱动编译因缩进warning被-Werror拒绝，修正后已编译和短验证通过，失败和成功日志均保留。

### 正常准备条件下的Get成本

下表为一次独立perf stat诊断，每边20M Get。它不替换前节三轮正式吞吐中位数579,428/530,196 ops/sec（+9.29%）；本次stat为564,689/516,933（+9.24%），独立record为568,577/516,139（+10.16%），方向与正式测量一致。GB采用十进制。

| Get窗口指标 | 新Route | leveling |
| --- | ---: | ---: |
| 操作窗口秒数 | 35.418 | 38.690 |
| 用户CPU秒 | 46.641 | 70.850 |
| 内核CPU秒 | 51.044 | 54.039 |
| CPU微秒/Get（user+system） | 4.884 | 6.244 |
| 平均占用逻辑CPU（rusage/窗口） | 2.758/8 | 3.228/8 |
| userspace cycles/Get | 7,997 | 11,351 |
| kernel cycles/Get | 7,987 | 7,904 |
| 逻辑读取rchar | 86.850 GB | 88.085 GB |
| 存储读取read_bytes | 17.425 GB | 17.491 GB |
| read类调用/Get（近似） | 1.000 | 1.014 |
| 逻辑读取bytes/Get | 4,342.49 | 4,404.23 |
| 主动上下文切换 | 2,515,245 | 2,528,294 |
| major faults | 0 | 0 |

新Route用户CPU时间比leveling少34.17%，但两边内核cycles/Get同量级、存储读取量几乎相同，且都已接近每次Get一个读块调用：减少上层文件选择、索引和通用iterator工作，并未相应减少DATA I/O。1000B值必须所在的约4.3–4.4KB数据块完成读取和校验，再做完整key/版本判断与值复制。这与此前24B value、小DB且大block cache的db_bench strict-hit不是同一成本条件。两个8线程进程在窗口内平均只使用约2.8/3.2个CPU，并伴随约250万次主动切换，支持读等待在吞吐中占据重要位置；不能把8×墙钟减CPU的差值精确当作设备等待时间。major faults=0也不等于没有磁盘I/O，buffered pread的存储缺页不以本进程major fault计数体现。

### 调用栈与热点

两次record无丢失样本。新Route记录38,621个cycles样本，leveling为50,235个；以下均为period加权cycles占比，分母为各自Get窗口的全部CPU cycles（含内核），不是墙钟耗时。

| 归因 | 新Route | leveling |
| --- | ---: | ---: |
| 内核cycles样本占全部 | 50.35% | 40.83% |
| 带pread调用链的内核cycles占全部 | 49.78% | 40.31% |
| 内核样本中可由pread调用链归属 | 98.88% | 98.73% |
| 带DB Get调用链的cycles占全部 | 93.60% | 95.14% |
| worker中位于DB Get调用链之外 | 4.68% | 4.57% |

因此驱动的Zipf、key生成、逐操作时钟和直方图确实有成本，但本次约4.6%–4.7%的CPU cycles不足以解释大部分吞吐差距；有少量调用栈不完整，不能将该数当成无误差的驱动总成本。pread调用链只归属CPU执行，不包括线程睡眠等待，也尚不能细分内核复制、页缓存查找和设备完成的具体函数成本。

新Route的主要self热点：`ReadHeadDirectory::FindHeadBlock`5.91%、`ReadHead`2.29%、`PhysicalBlock`1.81%（三项独立self合计10.01%，不是无成本目录）；CRC32C 3.69%；upper来源投影`ReadPackedClasses::ReadBits`2.46%及`Lookup`1.15%；SST AMQ `Match`2.51%；`EpochEngine::GetWithRoute`2.43%、`GetFileMetaDataByNumber`1.92%、`FindBottomFile`1.24%；块内`FindReadTablePoint`1.08%。`GetVarint64Ptr`1.71%可能由多个编码路径共享，不全归给目录。ReadHeadDirectory既有numeric prefix查找，也有prefix tie时完整fence解码，physical目录还需从anchor解码delta/size；本次没有单独计量各分支请求比例，不能据热点直接宣称某个分支触发概率。

leveling的主要self热点是resident `IndexBlockIter::SeekImpl`11.42%、memcmp3.91%、`FastLocalBloomBitsReader::MayMatch`2.95%、`BlockBasedTable::Get`1.85%、XXH3 1.72%、`BlockFetcher::ReadBlockContents`1.45%，另有Version/TableCache/GetContext和data iterator成本。这支持新Route确实删除了一部分原生index/通用生命周期工作，但新目录、来源投影和AMQ也有自己的成本，且两边都必须完成读取、校验与返回值工作。各self函数占比可与同一self分母比较；inclusive调用链层层重叠，不能把多个inclusive项相加。

### 暖OS页缓存的诊断对照

为验证读等待推断，保持block cache关闭、相同基础DB、相同seed与20M Get，只保留前次C已访问的SST页，不再发DONTNEED。第一次独立stat按新Route→leveling，第二次record反转为leveling→新Route；两次每边read_bytes均为0，证明所测请求无需新的存储读取，不证明全DB所有页常驻。本项改变了准备条件，是归因用诊断，不能替换前节正式结果。

| 条件 | 新Route ops/sec | leveling ops/sec | 新Route变化 |
| --- | ---: | ---: | ---: |
| 正常准备，perf stat | 564,689 | 516,933 | +9.24% |
| 保留已访问页，perf stat | 2,368,507 | 1,727,495 | +37.11% |
| 保留已访问页，反序perf record | 2,357,236 | 1,675,124 | +40.72% |

暖页stat中read类调用仍为约1.000/1.014次/Get、逻辑读取量仍86.85/88.08GB，只有存储读取变为0；主动切换降至3/6次，平均CPU占用升至7.853/7.898（共8个CPU），CPU时间/Get降至3.316/4.572微秒。由此可将结论从“kernel样本较高”的猜测推进为有独立对照支持：正常准备下共同的存储读取及等待显著限制绝对ops/sec，并稀释新Route用户态路径优势；消除本次存储读取后，路径CPU差异才更充分反映在吞吐上。它不证明pread已免费：暖页kernel仍约4,512/4,549 cycles/Get。暖页新Route的目录FindHeadBlock/ReadHead/PhysicalBlock self分别7.37%/2.89%/2.18%，CRC5.23%，来源ReadBits2.37%、AMQ Match3.14%，因此余下CPU路径也有明确成本。

如果继续优化，当前证据支持先针对读I/O和等待进行受控诊断，再考虑精确目录的查询/解码、来源投影及AMQ；每Get已约一次读块调用，进一步删文件候选或通用包装并不会自动消除这一主要公共成本。本轮没有实施新的读接口、映射、缓存或数据结构调整，也没有根据采样宣布某个候选已获得吞吐收益。

复现入口为本证据目录的`build_ycsb_driver.py`、`run_profiles.py`及`run-order.jsonl`；命令与环境保留，`stat-*.csv`/`record-*.data`及`warm-*`是原始计数和采样，`report-*-{flat,inclusive}.txt`、`stacks-*.txt`、`stack-summary-*.json`保留热点与归属，`profile-summary.json`汇总完整阶段数据和摘要。诊断driver源码SHA-256=`ad588af01c38ffa2ec6b06e16889acc3727ecc6187afca206e88865758f28ddd`，二进制=`0d6feda8b248747f3a7363f6ae51b112f7056d82ee1e4c7e218aa25384fe471b`；链接的Release库仍为`cc3249112a4b718849aeb2dda7f7638aa23d1bd5163983554ecb76ca2f1361dd`，原正式driver二进制仍为`e9ccc48322180f100d8f3da8e055b185bbfb7ce0246386ae83fae50d0b611d14`，已重新核对。未改生产代码、原始正式结果和历史证据；本次仅完成C性能归因，不新增其他功能、内存或故障恢复验收结论。


### 为什么同为4KiB block，之前db_bench更快且相对leveling优势更大

再次核对了涉bottom strict-hit原始证据，差异不只在value大小。此前db_bench配置16GiB block cache，24B value；`--use_existing_keys=true`在Initialize阶段先用iterator扫描完整DB收集keys，ReadOptions默认fill_cache=true，扫描会预热DATA cache，然后才开始计时Get。新Route DATA charge约3.43GiB，小于16GiB容量。`route_bottom_shortpath_20261015/logs/r1-candidate2-strict-hit.log`两遍逻辑DATA请求32,000,196+32,000,163=64,000,359，进程data cache hits恰为64,000,359；miss/add均870,024，发生在包含fixture扫描的完整进程中。这些闭合计数支持计时Get的DATA请求被cache满足，不能把逻辑4KiB读块请求当成每Get一次4KiB pread。前一轮`route_bottom60_4m_20261014/formal-new-route-strict-hit-0.log`同样闭合。对照leveling的命令开启filter/index block cache，其日志还有64,936,962 index hits及161,420,813 filter hits；本次YCSB则把filter/index放在TableReader，不经过这部分cache查找。因此旧db_bench约90%的相对leveling提升也不能当作本次缓存关闭且元数据常驻TableReader的预期比例。

本次C关闭DATA block cache，并在运行前请求DONTNEED，没有先全库遍历查询fixture；诊断看到每Get约一次4.3KiB逻辑读取和每20M Get约17.4GB存储读取。已做的暖OS页对照仍保持相同4KiB级块和block cache关闭，却达到新Route2.37M/leveling1.73M（+37.1%），反序record为2.36M/1.68M（+40.7%）。因此“同是4KiB block”不等于每请求具有相同存储成本、缺页等待、系统调用或校验工作。较小value还缩小全库与工作集、减少返回值复制，不能理解为每个pread自动从4KiB降至24B。原db_bench的预生成key fixture与YCSB在线Zipf/key生成亦不同，但本次Get外驱动cycles约4.7%，未将它夸大为主要差距来源。此前cache-off db_bench没有本轮同样的逐阶段物理I/O计数，不能仅凭cache_size=0认定与本次同样冷；正式百分比始终使用各轮配对基线，v48到新候选约2.8%的增益也不等于新Route相对leveling约90%的旧对照。


用户进一步指出cache-off db_bench也曾超过3M。对此需要纠正只围绕cache-on旧实验解释的局限：关闭block cache与需要存储读取是两个不同条件。现存`route_three_way_same_workload_20261014/logs/new-route-random-0.log`明确cache_size=0、DATA cache hit=0，进程time-v的File system inputs也为0；它的两遍为2.527772M/3.364867M。同期strict-hit三轮中位数为2.129/2.138M，对leveling 1.515/1.517M，提升约40.5%/40.9%。其中3.365M这一混合readrandom第二遍约63.2%命中，不能等同于YCSB C的100%命中；该限定不否认其他历史cache-off负载出现3M吞吐。更早v48汇总也记录cache-off route-candidate readrandom 3.071588M、strict 2.595448M，两者负载必须区分。

旧cache-off实验24B value、约0.57GB新Route DB、未主动清OS页缓存，且strict在计时前全库扫描key；即使仍走pread，也可能由OS缓存提供，原始time-v零filesystem inputs支持该进程没有被计账的存储输入。它没有本次的Get阶段专用I/O细分，不能从零filesystem inputs推导精确的kernel子项。当前YCSB为1000B value、约22GB DB、测前请求DONTNEED，已测Get窗口有17.4GB存储读取。保持本次block cache关闭，单独保留同序列已访问OS页后，新Route2.37M、leveling1.73M、优势37.1%（另一次反序采样40.7%），与旧cache-off strict约40%的优势在量级上接近。因此正确解释应同时考虑OS页驻留、value与工作集、hit比例及树/请求路径，而不能把旧db_bench高吞吐主要概括为“它开了block cache”。


## 文献点读增益的基线筛选（2026-10-15）

用户要求比较论文时，基线必须是启用filter/index且元数据位于内存的leveling，不得把裸leveling或元数据缓存不足当成当前基线。进一步区分TableReader常驻、block cache中命中、仅OS页缓存驻留；三者即使无存储I/O，也仍有不同的查缓存/持有/解析成本。RocksDB官方[Memory usage](https://github.com/facebook/rocksdb/wiki/Memory-usage-in-RocksDB)说明：非分区index/filter在`cache_index_and_filter_blocks=false`时由table reader持有，`max_open_files=-1`可预加载并保留全部reader，关闭DATA block cache不关闭这些元数据。声明用了Bloom或配置了缓存不足以证明全部filter/index驻留；未核实的论文只能标未知，不能反过来称其基线为裸leveling。

本次查到的代表结果仅用于带条件的参考，未完成系统文献综述，不把1.2–2×称为该严格基线上的论文多数区间：

* [Bourbon，OSDI 2020](https://www.usenix.org/system/files/osdi20-dai_0.pdf)：5.2的纯查找加速1.23–1.78×主要是平均查找延迟的比较，主基线为WiscKey，主要数据驻留filesystem page cache；是CPU读路径参考，不是原生RocksDB、多线程ops/sec或已核实TableReader全常驻基线。不能拿内部查找2×左右的加速替代完整Get吞吐。
* [SlimDB，PVLDB 2017](https://db.cs.cmu.edu/papers/2017/p2037-ren.pdf)：5.4报告点读1.4–2×对LevelDB/RocksDB，但负载是semi-sorted key、100B value、100M条并限制4GB内存，紧凑索引改善元数据缓存是其设计收益之一；论文还指出8GB内存使多数数据可缓存时读性能接近。未核实原基线所有元数据常驻，因此不作为本项目严格内存驻留基线的直接范围。
* [SLM-DB，FAST 2019](https://www.usenix.org/system/files/fast19-kaiyrakhmet.pdf)：报告相对LevelDB读吞吐1.07–1.96×，但引入PM驻留B+-tree/PM memtable，所查文本没有证明其LevelDB全部filter/index驻留；仅有Bloom不等于驻留，也不能合并硬件/持久化路径变化作为本方案同类纯软件增益。
* [REMIX，FAST 2021](https://wuxb45.github.io/papers/remix.pdf)：整库YCSB B/C优于原生leveling，但原文5.1明确某些Get表组微基准比带Bloom的SSTables最差慢20%；不能把Seek或范围查询数倍收益当成严格命中Get收益，当前也未核实全部基线reader元数据驻留策略。
* [SuRF，TODS 2020](https://people.iiis.tsinghua.edu.cn/~huanchen/publications/surf-tods.pdf)：实验明确预热，使block indexes/filters缓存，但其所述point查询几乎全负读；不拿这个负读或范围读数字充当本项目普通最新全hit结果。

另有RocksDB官方[data block hash index](https://rocksdb.org/blog/2018/08/23/data-block-hash-index.html)报告纯缓存负载整体吞吐+10%、空间+4.6%，说明成熟缓存读路径的局部改进也可能只有十个百分点；这是工程参考，不计为上述论文样本，更不据此推断多数研究提升。当前本项目的暖页C+37.1%/40.7%与有存储读取C+9.29%必须分别报告；文献评价必须核对同样的metadata residency、DATA/OS缓存、hit比例、value、树分布及额外持久化/内存成本，不能仅以发表论文的摘要最大倍数判断当前方案强弱。


## RocksDB 论文实现的同参数 db_bench 实测（2026-10-15，已完成）

按用户要求实际下载、编译和测量公开 RocksDB 派生实现，不修改当前 Route 的生产读路径。证据为 `docs/bench_results/route_paper_dbbench_20261015/`，候选源码和数据库位于独立 `/tmp/route-paper-comparison-20261015/`。此前暂停优化仍有效，本轮不是恢复 Route 优化，也不改变 canonical 既有验收状态。

已下载的第一方仓库：[DobLIX](https://github.com/ah89/DobLIX)，VLDB 2025，提交 `1ca4e24f8ad27b3e9ffd1485298dfff3da69b184`，实际基于 RocksDB 5.1.2；[MooseLSM](https://github.com/NTU-Siqiang-Group/MooseLSM)，PACMMOD/SIGMOD 2024，提交 `ede0e343e700f27fe7c437d3deeb6d24810066a0`，实际基于 8.9.0；[TridentKV](https://github.com/emperorlu/Learned-RocksDB)，提交 `5bd1038c0fc2dc436ef97a038d7db2052f4fe7a6`，依赖本机尚无的 Intel MKL，未将其算作已运行。MooseLSM 主要优化 LSM 结构及 compaction 配置；DobLIX 字符串 learned index 更贴近本次读索引问题，优先进行大库实测。两个已编译候选均通过独立 200,000 key、1000B value 的写入、flush、逐值对照、更新、点删除、snapshot、关闭重开和 iterator 行数验证。随后按用户选择增加 DobLIX 的 24B value、4MiB buffer/SST 验证，仍通过。每个验证有 800,000 次预期状态/完整 value 核对（含更新后已删除 key 的 NotFound），另有 20,000 个从未写入的 key，800,000 次并非全 hit 性能负载；200,000 次使用旧 snapshot。本门槛不涵盖范围删除、MultiGet、损坏/故障恢复，也不能替代大库验证。

DobLIX 原始 CMake 在本机 CMake 4 失败，使用 `CMAKE_POLICY_VERSION_MINIMUM=3.5`；旧头文件缺失整数类型包含，使用 `-include cstdint`；Unix CMake 未正确启用 db_bench 的 gflags，显式加入 `-DGFLAGS=gflags` 并链接 gflags；加入 `-march=native`，其 LOG 已确认 Fast CRC32 supported=1。错误中间配置与全部编译日志保留。上述均为构建参数修复，没有改候选生产源码或 learned 查找算法。源码版本和底层实现差异须随结果报告，不能把所有差值直接归因于论文算法，更不能称为已将三者移植到同一 RocksDB 版本。当前 native 默认 SST checksum 为 XXH3，DobLIX 5.1 默认 CRC32C（旧版本无 XXH3），Route 自有块校验也与 native 格式不同；三者均启用完整块校验，不通过关闭校验追平参数，公开版本的校验实现差异属于本轮限制。

用户明确选定早先的小 value 口径：48,000,000 次随机 Put（单线程、seed=7）、72B key（前 8B little-endian id、后 64B ASCII 0）、24B value、4MiB SST/write buffer，level base=16MiB、倍率4、4KiB block、无压缩、WAL 关闭；读线程8、pinned CPU 0–7、block cache 关闭。leveling 与 DobLIX 使用 Bloom 10 bits/key及原生 index，`cache_index_and_filter_blocks=false`、`open_files=-1`，由 TableReader 保留元数据；新 Route 使用自己的 AMQ/目录且禁用原生 filter/index。三者均在 `small24b/` 下重新建库，完整 flush/drain 后读，不以全库 CompactRange 改造树。Route non-bottom stages=4，对应64个route；普通 leveling 使用其默认7层。历史同配方的完整输入证明为30,337,156个唯一key、key摘要`3afad13f096c8550`、value摘要`7f6e4da7f642961d`，新Route最新bottom比例80.15%；本次新树仍须独立核对，不能用历史比例冒充本次测量。

各版本 db_bench 随机 seed 推进及默认 Get 返回 API 有差异，因此在独立 benchmark 前端源码副本中统一 SplitMix64 读 trace、key 编码、`DB::Get(..., std::string*)`、返回状态和 value 长度检查、逐线程查询 digest 与命中计数；使用各自未改的生产库。DobLIX 旧前端首线程 seed 原为7，8.x 为8，前端补齐+1以复现相同48M输入。Route 按既有规则选择`index` CF。输入普查导出的相同 sorted-key id fixture供各边使用，在计时Get之前读取；只抽取确实存在的key，不将混合miss吞吐混入strict hit。本轮fixture是uint64 id向量，需公开其大小和峰值，属于请求准备数据而非引擎常驻索引。原 strict 前端保存完整 key string 并会先扫描DB，新前端不自动扫描预热；这及 std::string 返回接口变化使本轮ops/sec不能直接与旧PinnableSlice/全key fixture的数值相减。

benchmark适配patch、原/新前端SHA、库和二进制SHA、全部命令与环境保留；不改工作区`tools/db_bench_tool.cc`或原Release二进制。三轮轮换顺序和seed，每轮每边32M严格全命中Get（每线程4M），先请求SST DONTNEED，再单列同trace暖OS页对照；两种条件都关闭block cache，暖页不替代冷准备结果。DONTNEED为建议，不保证页已全冷。三轮已完成，结果和适用边界见下表。

先前按默认20M/1000B/64MiB准备的DobLIX load，在用户选择24B后收到SIGTERM并保留退出日志；没有完成建库或任何吞吐验收，不混入本轮结果。源代码、全部构建、验证和运行证据见`sources-and-environment.json`、`build-commands.jsonl`、`qualification-order.jsonl`、`run-order-24b.jsonl`和`logs/`。


### 三轮结果与口径核对

三者各自重新建库且完成 drain；完整输入普查均为 **30,337,156** 个唯一 key，完整 key/value 摘要分别为 `3afad13f096c8550` / `7f6e4da7f642961d`，与历史同配方一致。新 Route 的本次最新 bottom 比例为 **75.8632%**，每 route 最低 **75.6925%**，64 route 的唯一 key 数最大相对偏差 **0.26285%**；本次比例与历史80.15%不同，已据实际新树报告，不用历史比例覆盖新结果。Route 有825个 live SST、704个 bottom SST，缺失常驻 reader 为0。leveling与DobLIX分别为1054/953个 live SST，最深非空层均L5；各层文件/字节和物理记录数见 census 原始日志，不把物理记录比例冒充最新唯一 key 比例。

三轮顺序为 Route→leveling→DobLIX、leveling→DobLIX→Route、DobLIX→Route→leveling；数据库/持久化协议 seed 固定7，查询 seed 分别20261015–20261017。初次错误地将查询seed传入协议seed的尝试，在打开Route时被 `Route read CF protocol differs from committed Manifest` 拒绝，未开始计时Get；修正仅新增前端`--paper_read_seed`，保留失败时源码、前端二进制、patch于`failed-seed-frontend/`及失败日志。未绕过协议准入。修正后另做三者短测，才开始完整三轮；全部有效轮次纳入中位数。

18个有效读进程，每个8线程×4M Get，合计 **576,000,000次计时Get，全部命中、无错误状态或value长度异常**；每轮三者逐线程实际查询key摘要完全相同，首遍与暖页亦相同。leveling和DobLIX的大库各有额外302,812次Get与iterator完整value核对通过；独立验证包含更新、删除、snapshot和重开。正式Get逐次检查状态和value长度，完整value核对来自独立验证和普查抽样，不能宣称576M次都逐字节验证了value。三者所有有效读进程的block cache统计均为0。leveling不是裸基线：Bloom10 bits/key、原生index、全部reader常驻，filter/index由reader持有。

单位M ops/sec；cold-advice为测前对各SST请求DONTNEED后的首遍，warm-same-trace为保留前次OS页、重新打开同一DB的同序列读。两者block cache都关闭。

cold-advice：

| 实现 | 第1轮 | 第2轮 | 第3轮 | 中位数 | 相对leveling |
| --- | ---: | ---: | ---: | ---: | ---: |
| leveling（RocksDB 8.1.1） | 0.374906 | 0.375251 | 0.373841 | 0.374906 | +0.00% |
| DobLIX（RocksDB 5.1.2） | 0.399338 | 0.393238 | 0.389927 | 0.393238 | +4.89% |
| 新 Route（RocksDB 8.1.1） | 0.416448 | 0.422035 | 0.423842 | 0.422035 | +12.57% |

warm-same-trace：

| 实现 | 第1轮 | 第2轮 | 第3轮 | 中位数 | 相对leveling |
| --- | ---: | ---: | ---: | ---: | ---: |
| leveling（RocksDB 8.1.1） | 1.225563 | 1.236077 | 1.256328 | 1.236077 | +0.00% |
| DobLIX（RocksDB 5.1.2） | 1.364622 | 1.344295 | 1.372692 | 1.364622 | +10.40% |
| 新 Route（RocksDB 8.1.1） | 1.577789 | 1.625535 | 1.711328 | 1.625535 | +31.51% |

新Route相对DobLIX的中位数优势为首遍 **+7.32%**、暖页 **+19.12%**；这是公开实现与当前实现的跨版本系统对照，不是同一RocksDB版本上的算法消融。没有独立重建原生5.1.2对照，不把DobLIX相对8.1.1 leveling的+4.89%/+10.40%当成其论文原基线增益。新Route暖页三轮1.578–1.711M，最大/最小相差8.46%，因此不宣称其暖页吞吐已经达到某个稳定canonical目标，也不挑第三轮替代中位数。本轮没有重新检验v48普通读验收或其他性能3%边界。

`time -v`是整进程账本，包含打开/恢复、fixture、Get、统计输出和关闭。暖页Route/leveling三轮filesystem input均0，DobLIX每轮416个512B单位（208KiB）；后者未做Get阶段专属syscall归属，不能把全部416单位归给Get或宣称其Get物理读取严格为0。cold-advice整进程输入约3.50/3.62/4.21GiB（Route/leveling/DobLIX），不直接解释为Get专属字节。db_bench的ops/sec仅取计时readrandom；不混入打开、fixture、建库或drain。各版本micros/op字段的聚合定义不同，本轮只比较已核对墙钟口径的ops/sec。

### 成本和未验收项

相同的uint64查询fixture为242,697,248B（约231.45MiB），SHA-256=`664274e79aefdcfda6744f81fc930d660c06a43ee5b1cd198d8e462819f3b798`，三者相同，在Get计时前加载。它是测试请求key集合，不是新增的引擎full-key最新位置表或数据块缓存；本轮没有修改生产内存结构。

| 实现 | live SST总量GiB | 实际最大SST MiB | 超4MiB的SST | 暖页整进程峰值RSS中位数MiB | 单次准备fillrandom ops/sec |
| --- | ---: | ---: | ---: | ---: | ---: |
| leveling（RocksDB 8.1.1） | 3.620 | 8.129 | 565 | 310.62 | 543,968 |
| DobLIX（RocksDB 5.1.2） | 4.214 | 5.265 | 779 | 1183.02 | 229,991 |
| 新 Route（RocksDB 8.1.1） | 3.504 | 13.438 | 756 | 362.68 | 494,027 |

4MiB是输入的SST目标值，三者实际文件均有超限，**严格每SST≤4MiB均失败**，与历史同配方已记录的边界一致；没有偷偷降低候选target以掩盖超限。上述建库吞吐每边仅一次、顺序固定，旧5.1的后台线程API也与8.1不同，完整flush/drain耗时仍计入日志（DobLIX224.91s、Route103.47s、leveling113.63s）；该单次准备数据不作为三轮写性能或WA验收，不以读优势抵消其他成本。

DobLIX live SST比leveling大16.42%，953个footer解析出的learned-model持久化payload合计 **766,829,534B（731.31MiB）**；该数由冻结源码的footer编码读取，完整逐文件offset/size见`doblix-model-handles.json`，不是RAM占用。其 `BlockBasedTable::ApproximateMemoryUsage()` 只累加原生filter/index，遗漏`learned_index_model`和`learned_index_block_data`：普查报告的reader estimate 64,764,421B不能当完整常驻读元数据。原生leveling的对应estimate为61,670,612B，declared filter/index分别45,405,206/14,137,855B；DobLIX为43,859,549/20,897,729B，外加未包含在estimate中的model/数组。暖页整进程RSS中位数约1183MiB对leveling310.6MiB及Route362.7MiB，包含相同fixture、库、线程、分配器和阶段峰值，不能直接归一化宣称完整引擎bits/key。完整内存审计继续暂停，本轮不宣称其通过或任何候选达成项目per-key上限。

公开DobLIX实现的适用范围还有限制：本次实际执行的是固定`FinalizeRSSModel(128, 4*1024)`的公开代码，并未验证论文所述自适应调参覆盖；源码的model打开路径直接Read后反序列化，没有走普通block的校验读取路径，且临时`new char[]`由`unique_ptr<char>`持有。Release功能门槛通过不代表这些所有权/损坏路径已正确；没有为了取得吞吐修改这些公开生产实现。本轮只作为公开实现性能对照，不认定它已满足本项目完整错误语义或可直接替换reader。原生数据块校验均打开，版本之间CRC32C/XXH3及实现差异仍需保留。

最终状态：下载/编译、针对性正确性门槛、完整输入摘要、全hit同trace三轮ops/sec、metadata residency配置与零block-cache计数均有证据通过；严格4MiB文件上限失败；完整内存账本、AMQ多hash-seed概率预算、持续写、发布/compaction/flush吞吐3%边界、WA全持久化账本、范围删除/MultiGet、损坏故障恢复/备份工具等未在本次重新验收。没有新Route生产优化或旧源码清理变更，不因本轮点读比较结束而宣布原总目标完成。

复现和审计入口：`candidate-build-manifest.json`、`build_comparison.py`、`run_comparison_24b.py`、`audit_24b.py`；输入/拓扑见`dataset-24b.json`、`fixture-files-sha256.json`和各census原始日志；完整18组结果见`results-audited-24b.json`，汇总为`summary-24b.json`与`measurement-audit-24b.json`。原失败尝试、停止的1000B准备、短测和所有正式日志均保留。审计核对生产db_bench、Release库、epoch_engine和原benchmark源码的摘要与本轮开始时相同。


### 用户质疑绝对吞吐偏低的离线复核（2026-10-15；未重跑）

仅复核已有原始日志、命令、源码和编译摘要，没有重新执行benchmark、数据库测试、profile或编译。需要修正上一条简短结论中的“同参数”表述：本轮恢复了24B/4MiB/48M Put等主要逻辑参数，但主动新增SST DONTNEED准备、更换了benchmark读前端，并按cache-off/reader-resident元数据策略运行；与历史绝对ops/sec不构成完整同口径回归对照。

| 严格全命中条件 | 新Route M ops/sec | leveling M ops/sec | 关键准备/树差异 |
| --- | ---: | ---: | --- |
| 历史8M Put、cache-off三方中位数 | 2.129 / 2.138 | 1.515 / 1.517 | 未清OS页，计时前遍历全部key；新Route16个SST、约0.567GB、无bottom |
| 历史48M Put、cache-on涉bottom | 优化后2.395400 / 2.401079 | 1.204210 / 1.210211 | 16GiB block cache；扫描fixture预热DATA；leveling另将filter/index放cache |
| 本轮48M Put、cache-off首遍中位数 | 0.422035 | 0.374906 | 每次对SST发DONTNEED，fixture改从外部id文件加载，不再全库扫描预热 |
| 本轮48M Put、cache-off暖页中位数 | 1.625535 | 1.236077 | 同一DB/同查询序列保留前次OS页；filter/index由leveling TableReader持有 |

“历史48M优化后新Route”来自`route_bottom_shortpath_20261015/logs/r*-candidate2-strict-hit.log`的三轮中位数；leveling来自相同48M配方的`route_bottom60_4m_20261014`冻结对照，故不是把更早未优化的新Route数字搬来。旧8M cache-off的3.365M来自混合miss的readrandom第二遍，不能当全hit参照；但旧8M确实另有超过2M的cache-off严格全hit，不否认这项历史结果。

已证实的最大口径差异是OS页准备。本轮同树、同trace的首遍→暖页，新Route由0.422035到1.625535M（3.85倍），leveling由0.374906到1.236077M（3.30倍）。第1轮整进程filesystem inputs为新Route7,348,504、leveling7,588,536个512B单位，分别约3.50/3.62GiB；暖页两者均0。主动上下文切换分别从4,934,507/5,154,689降至818/10,035。整进程计数没有单独切Get窗口，不能据此声称精确Get存储字节；但同树受控读对照及I/O计数共同支持首遍的存储读取/等待显著压低吞吐。此前8M cache-off严格读整进程filesystem inputs为0，没有本轮DONTNEED条件，因此不能把0.4M当成相对旧暖页2M的代码回归。

暖OS页与DATA block cache也不是相同路径。旧48M优化后新Route第1轮两遍的逻辑DATA请求为32,000,196+32,000,163，cache DATA hits恰为64,000,359，miss/add均870,024，位于含fixture准备的整进程账本，支持计时DATA请求由cache满足。当前`LoadCachedData`在已验证cache命中时直接返回缓存内容；cache-off的`LoadDataContents`仍进入`ReadFrameContents`，由RandomAccessFileReader读块并做CRC32C，即使底层页已由OS提供也没有省掉这段接口/复制/校验。故新Route旧2.4M与本轮暖页1.626M的缓存路径不同。旧48M leveling约1.204/1.210M、本轮暖页1.236M，leveling没有在这组参照中下降；旧leveling缓存filter/index，本轮reader直接持有，也不能仅按开关DATA cache预测其差值。

旧cache-off2.13M/1.52M参照的树也不同：新RouteSST从16个/约0.567GB增长为本轮825个/3.762GB，约6.64倍字节、51.6倍文件数；从无bottom浅树变为75.8632%最新key在bottom、其余在多来源upper的新树。历史48M新Route最新bottom为80.1531%，本轮为75.8632%。相同48M输入不保证后台调度后来源拓扑相同，这些是已测条件差异，不是已量化的各自性能贡献。

此外前端有实际变化：历史`use_existing_keys`扫描DB后保存完整key字符串，Get时直接借用该Slice；本轮保存242.7MB的uint64 id集合，Get时重新编码72B key，增加查询digest并更换随机生成器。历史Get复用PinnableSlice，本轮调用std::string返回API，在当前RocksDB中包装临时PinnableSlice。源码同时表明不能简单断言每次都额外复制一次value：`Get(..., std::string*)`只在返回外部pin时另行assign，Route的PinSelf可直接写入调用方string。没有隔离测试/profile，不能把所有暖页差额归给这个API或断言其具体百分比。

如果参照的是刚测过的cache-off暖页YCSB C 2.3685M/1.7275M，那里使用Zipf theta=0.99、20M key/1000B value、64MiB buffer/SST，Route最新bottom约98.17%；本轮为均匀抽取既存key、24B、48M随机Put、75.86% bottom。即使YCSB整库更大，Zipf热点和来源分布仍不同，不能把它当成当前均匀db_bench吞吐的直接下限。

已排除统计分母误用：本轮第1轮新Route暖页日志明确32,000,000 operations / 20.282s≈1.578M，与打印1,577,789一致；0.4M首遍同样由32M/Get墙钟计算，未多除一次8线程，未把打开/fixture/关闭耗时塞入readrandom分母。原Release库SHA仍为`cc3249112a4b718849aeb2dda7f7638aa23d1bd5163983554ecb76ca2f1361dd`，与上轮YCSB/profile一致，本轮只改独立benchmark前端，未改生产Get实现。结论是：此前更高数字属实，本轮新增冷准备解释了最大的绝对落差，缓存路径、规模/拓扑、分布与前端又限制了暖页跨轮可比性；现有证据不能精确分摊剩余差额，也不支持宣称生产代码突然退化。本次只补充离线解释，保留所有原始测量，不重跑、不替换结果。


### RocksDB 论文实验口径核查（2026-10-15；仅文献，不新增实验）

本节使用论文正文和作者公开实现；不执行数据库、benchmark、编译或profile，不修改生产代码。文献证据保存到`docs/bench_results/route_literature_methods_20261015/`，原文URL和SHA-256见`sources.json`。所有倍率均为作者各自基线下的报告，不能替换本项目同树对照。下表中的“未证明常驻”不意味着基线关闭了filter/index，也不意味着已证明常驻；只说明论文披露不足以满足本项目逐文件TableReader驻留核验。

| 论文、地位与实现 | 测试方式 | 作者报告及适用范围 |
| --- | --- | --- |
| DobLIX，PVLDB 18(11), 2025，3965–3978；正文称RocksDB 8.1.1；公开代码实际5.1.2 | 5995WX/256GB RAM/980 Pro NVMe；6个64M KV数据集；默认8B key、64B value；每负载10M操作，默认Zipf且从既存key抽取；纯读、90/10、50/50、10/90读写及YCSB；配置默认，另测cache 4–512MB | **正式发表版**§4.2.1纯读相对RocksDB跨数据集平均2.21×，峰值105K ops/s；90/10为1.22×，50/50为1.31×，10/90为1.04×。512MB cache专项实验为1.81×；这不是关闭所有cache的结果。前台线程数、逐表filter/index驻留未在核查段落中明确给出 |
| MountDB，arXiv:2605.23815v1，2026-05-22预印本；RocksDB 8.10.0 | 双E5-2690v4/126GB/500GB NVMe；统一移植DobLIX、TridentKV到8.10.0；16前台、8 compaction；2个64MB Memtable；默认8B/100B；200M-key级数据；约55GB大型实验每轮500M操作，3轮均值，均匀访问；另测Zipf、YCSB A–F、value大小；DATA cache默认32MB，大型2GB，无压缩 | 大型纯读最高1.77×RocksDB、1.29×DobLIX；50/50最高1.44×RocksDB。小value专项最高2.8×RocksDB，不能当大型实验常态。全工作集缓存1.34–1.52×各基线，10%缓存1.2–1.3×；作者用direct reads构造存储访问场景时，各系统吞吐几乎相同。明确保留Bloom且block cache仅放DATA，未证明全部原生filter/index常驻TableReader |
| SpanDB，FAST 2021；RocksDB 6.5.1 | 双20核Xeon Gold6248/256GB；SATA RAID5与NVMe/Optane组合，同硬件RocksDB也将WAL放快盘；4个1GB Memtable，6 compaction/2 flush；512GB库、1KB KV item；20M请求前额外30%预热；YCSB A含Zipf/均匀，B/E/F主要报告Zipf；C省略、D按类似B省略 | 纯写7.6–8.8×；YCSB A Zipf 2.6–4.0×、均匀1.7–2.4×；B/E读重或扫描1.03–1.66×。这些不是纯点读7–9倍。收益包含异步执行、SPDK、并行WAL与跨设备数据放置；自建64KB TopFS cache也须计入。未给本项目要求的filter/index全常驻证明 |
| MatrixKV，USENIX ATC 2020；基于RocksDB，L0放NVM矩阵容器 | 双24核2.20GHz/32GB；SSD+Optane PMM；公平NVM对照各8GB；80GB库；默认16B key/4KB value、64MB Memtable/SST、层倍率10；db_bench随value大小变化，读前等待树平衡；YCSB A–F各1M操作 | 4KB value随机写为RocksDB-L0-NVM的3.6×、NoveLSM的2.6×；平衡后80GB库纯读四者相近，作者解释90%数据在SSD。另有全8GB数据都在NVM的隔离实验：随机读9→157.9MB/s（约17.54×），其适用范围不能扩展成整个80GB库点读增益。filter/index驻留未核实 |

直接来源：[DobLIX正式发表PDF，§4.1–4.6](https://www.vldb.org/pvldb/vol18/p3965-heidari.pdf)、[DobLIX作者代码](https://github.com/ah89/DobLIX)、[MountDB正文，§4.3/5](https://arxiv.org/html/2605.23815v1)、[SpanDB正文，§5](https://www.usenix.org/system/files/fast21-chen-hao.pdf)、[MatrixKV正文，§5](https://www.usenix.org/system/files/atc20-yao.pdf)及[作者可访问副本](https://ranger.uta.edu/~jiang/publication/Conferences/2020/atc20-yao.pdf)。

版本和语义核查：DobLIX早期arXiv v1的纯读平均1.92×被正式版2.21×取代；最终汇报采用正式版，不混用版本。正式版§4.1.6称默认参数，§4.6明确默认32MB cache并另做cache扫描，没有据此宣称其主实验cache-off。其tail latency定义是最慢5%操作的平均值，不是P99，也不能拿来与本项目P99.99直接对照。作者公开5.1.2实现缺少论文RL tuner；MountDB也明确指出这点，因此本地公开代码+10.40%暖页结果不是正式论文2.21×的同版本完整复现。

MountDB所谓single I/O是一次FilePrefetchBuffer读取最多3个相邻块：PGM误差1，块大小设为默认的1/3；作者报告78%落预测中块、14%左块、8%右块。它没有满足本项目“读盘前精确目录选定单个块，不能跨块试探”的约束；不能借其one-I/O措辞放宽当前reader语义。其默认DATA-only cache说明filter/index未占用该cache，但正文提到index进OS page cache，不等价于本项目全TableReader驻留证明。文献支持“缓存/物理I/O状态显著决定索引CPU优化的端到端收益”，不支持将全部差距定量归为某个单一原因。

TridentKV（TPDS 2022，DOI 10.1109/TPDS.2021.3118599）是值得继续核查的RocksDB读优化强候选；目前未取得可逐项审计的完整正文，故不把摘要的7–12×写成已核实同口径纯hit结果。MountDB论文中的统一移植比较与TridentKV原论文自己的实验也须分开。Bourbon原始系统基于WiscKey/LevelDB，本轮不把它列为原生RocksDB实现的论文。

本节只完成文献证据整理；没有新增本项目正确性、性能、概率、WA、内存或恢复验收通过项。


### 新的小KV、深树 db_bench 标准及实测（2026-10-15协议；2026-10-16完成）

本节记录对leveling与新Route的一次建库、冻结树、纯正读/纯负读测试。它不覆盖历史canonical的实测与失败项，不恢复已停止的生产优化，也不替代Route优化目标验收。正式 fixture、bottom资格、吞吐与资源日志已完成；另有一项全缓存ticker分段核验，过程和限制见下文。

**固定主体：512,000,000个唯一key；16B key+80B value=96B；64MiB write buffer与64MiB SST target；fanout4、4个non-bottom stages、64条route；8读线程；纯正读和纯负读两个独立负载。** 逻辑用户数据49,152,000,000B，约45.78GiB，不含internal key、块编码、元数据和历史版本，实际物理DB尺寸必须另报。选择该规模是为64MiB树提供较大体量、避免沿用4MiB配方的数千万候选key；不是从字节容量推导bottom比例保证。不能通过缩浅Route树或强制CompactRange制造高bottom比例。

| 项目 | 固定设置/门槛 |
| --- | --- |
| key | `LE64(id)`+8个ASCII `'0'`；id∈[0,512000000)，两种引擎编码完全相同；`reverse_key_bytes=true, gaussdb_num_tables=0, keys_per_prefix=0` |
| 均匀route | 当前ordered route为`first_byte>>2=(id%256)>>2`。N是256的整数倍，完整连续ID集合在64条route各恰有8,000,000个唯一key。这是key集合的确定性性质；写入/查询时间顺序另行随机化并报告每route计数 |
| load | 每个实现各建库一次：`filluniquerandom --threads=1 --num=512000000 --writes=512000000 --seed=7`，完整随机排列、每key恰好一次Put；各引擎实际输入排列digest须一致，不假定跨RocksDB版本同seed自然相同。不得用多线程fillseq重复整空间，不得用有放回fillrandom的候选空间冒充唯一key数 |
| 准备成本 | 当前KeyGenerator为UNIQUE_RANDOM分配N个uint64，即4,096,000,000B（3.815GiB）的临时排列数组；单写线程避免复制多份。该请求生成缓冲计入建库进程峰值及完整wall，读取新进程不保留数组；不是引擎常驻元数据。生成/shuffle时间和Put计时的边界分别记录 |
| 物理参数 | block=4096，block_restart_interval=16；buffer=67108864，target SST=67108864，target_file_size_multiplier=1；level base=268435456、level multiplier=4、num_levels=7、dynamic level bytes=false；无压缩，无mmap、direct reads、row cache、secondary cache |
| 并发与后台 | 读8线程固定CPU0–7；辅助1/16线程分别单列；max_write_buffer_number=8、jobs=16、compactions=16、flushes=4。不改引擎已有stage/sink/背压策略，不降低后台并发换取读收益 |
| 写入与结束 | WAL开启、sync=false；完整正常flush和epoch/native后台drain完成后冻结读fixture。分别记录load、flush/drain、close、恢复/open；所有持久化字节和失败重试保留。不得通过强制全库compact或额外旧版本保留改变树 |
| 底层资格 | 对每个Route读fixture，全量census要求`latest_bottom_unique/N>0.75`，并要求每条route也>0.75；不是bottom曾出现记录/物理记录比例。记录upper文件、来源数、bottom SST数及每route最新分布。无snapshot/删除时以`1-U/N`（U为upper物理point数）作为独立确定性下界；它不能从target大小直接换算。leveling按相同数据规模对照，不强制其最深层比例等同Route |
| 正式Get | 命中使用`readrandom --threads=8 --reads=128000000 --num=512000000 --read_random_exp_range=0`，所有fixture key存在；每线程128M、每进程1,024M Get=2N，seed为17/27/37。每次请求由db_bench的公开Get/PinnableSlice路径执行，核验每线程found=128M和成功状态；全树census另核对key/value digest。吞吐只计db_bench报告的readrandom阶段 |
| 纯负Get | 本轮用原生`readmissing`，其实现将`key_size`从16增至17；实际查询为`LE64(id)`加9个ASCII `'0'`，fixture key为8个填充字节，因此所有请求因长度不同而NotFound，且首字节route不变。该负读是17B，不等同于设计中同长度、只改末尾填充字节的理想负读 |
| 统计 | statistics/histogram/checksum开启且保持不变；每进程单列OpenDb、`readtocache`全库预热和计时Get，进程总CPU/RSS/fault/I/O由`/usr/bin/time -v`记录。吞吐只用计时Get总数/墙钟，不混打开和预热。本轮未做perf、syscall次数或按Get阶段归属的物理读取字节统计；GNU time的filesystem input计数不是按阶段拆分的读字节 |

**缓存分组固定，分别报告，不互相替代。** 主标准沿用关闭block cache，但明确预热OS页：`cache_size=0, use_direct_reads=false, mmap_read=false`。leveling启用完整Bloom10bits/key与原生binary index，`cache_index_and_filter_blocks=false, open_files=-1, preload_table_readers=true`，census验证reader/filter/index实际驻留。新Route仅自己的AMQ/精确目录，原生Bloom=0且拒绝原生filter/index。官方说明filter/index默认可在block cache外由reader持有，关闭DATA cache并不自动使其落盘：[RocksDB Block Cache](https://github.com/facebook/rocksdb/wiki/Block-Cache)。

本轮每个读进程以`readtocache`单线程顺序遍历512M条记录，之后关闭计时外的预热段，不执行drop/DONTNEED；预热时长单独留在日志，主机仍有OS页缓存。因没有逐页驻留采样或Get阶段物理读字节统计，`cache_size=0`应称为“RocksDB block cache关闭、OS页经全库扫描预热”，不能称冷存储。warm-up不是重复正式查询trace；每个正式seed不同、两引擎逐线程配对。

为清楚展示省掉读块接口/复制/校验后仍能删除的工作，另设**64GiB DATA block cache**组（同引擎同容量、64 shards、相同LRU；filter/index仍放TableReader）。每个进程扫描全库预热；cache gate的直接核验在预热后重置`Statistics` ticker，再运行1,024M严格正读。该核验的miss/add计数、插入字节及失败添加数单独报告，不能仅因配置64GiB就宣称全命中。DATA cache与OS页会重复占用内存，该组不能替代cache-off结果。

实际缓存预算补充组容量为13,749,977,088B（约12.81GiB），即`ceil(25%*max(Route/leveling live-SST bytes)/MiB)*MiB`，两引擎拿相同绝对容量。该组预热口径与主组相同，不能把25% DATA cache称作25%的总内存。

同一比较中的各实现使用相同Release/前端/API/输入、同build/read seed配对；**每个实现一次建库并冻结，再对每个缓存/负载组合做3次独立读进程**。读seed预定17/27/37，同轮各实现trace相同、轮间不同；每进程都重新执行相同固定预热，不从前一进程继承DATA cache或把第一轮当预热后丢弃。轮换实现运行顺序，保留全部原始轮次及中位数/范围；Get前后核验SST清单、文件摘要与拓扑未变化。该重复方式衡量同树查询和运行噪声，不覆盖独立建库/后台调度造成的树形波动，不将3次读称为3次独立建库复现。独立建库稳健性可另行补做，不在主比较中同时改变树与查询。

Route fixture在正式读测前通过bottom门槛；准确分布见实测结果。该结果只对应这一次冻结树，不覆盖独立建库/后台调度引起的树形变化，也不将新口径吞吐与历史72B/24B、4MiB基线直接相减。

#### 纯正读、纯负读实测结果（2026-10-16）

Route和leveling各建一次512M-key数据库，每个引擎在cache=0、64GiB、12.81GiB三组中，对纯正读和纯负读各运行3个独立query seed；合计36个正式读进程。两数据库的key/value digest一致，各64条Route各8M key。Route latest bottom为397,753,803/512M=77.6863%，每条Route在77.6563%–77.7176%；leveling deepest non-empty level 5为298,442,861/512M=58.2896%。Route共861个live SST（640个bottom），leveling共896个（550个最深层）；live SST分别54,998,456,669B和54,540,833,268B。

每轮均为8线程×128M Get=1.024B操作，读seed 17/27/37在两引擎间逐线程配对，轮间轮换引擎与缓存组顺序。严格正读每线程128M/128M found；纯负读每线程0/128M found；36轮操作数、found状态和进程退出码均通过校验，读前后SST清单一致。正读是16B fixture key；负读是上述17B `readmissing` key，因此负读吞吐应按“17B miss”解释，不视为等长key对照。

| block cache | 负载 | Route中位数 ops/s（范围） | leveling中位数 ops/s（范围） | Route变化 |
|---|---|---:|---:|---:|
| 关闭 | 严格全正读 | 1,600,150（1,599,938–1,607,617） | 1,139,369（1,123,948–1,164,726） | +40.44% |
| 关闭 | 纯负读（17B） | 5,018,559（4,948,712–5,034,320） | 3,593,649（3,558,056–3,606,431） | +39.65% |
| 64GiB | 严格全正读 | 1,757,330（1,529,412–1,768,123） | 1,365,980（1,324,553–1,395,334） | +28.65% |
| 64GiB | 纯负读（17B） | 5,002,441（4,991,334–5,021,512） | 3,898,283（3,871,135–3,898,681） | +28.32% |
| 12.81GiB（约25% SST） | 严格全正读 | 1,045,892（1,023,472–1,048,158） | 822,538（801,822–825,925） | +27.15% |
| 12.81GiB（约25% SST） | 纯负读（17B） | 4,955,472（4,953,698–4,977,054） | 3,480,818（3,377,486–3,490,138） | +42.37% |

各轮均计时全体1.024B Get。三轮P99/P99.99微秒中位数（Route / leveling）分别为：cache=0正读9.72/20.57 vs 13.50/30.20，负读2.99/16.04 vs 8.50/16.03；64GiB正读9.74/20.96 vs 12.45/31.33，负读2.99/17.22 vs 7.13/18.95；12.81GiB正读14.82/88.69 vs 20.30/40.97，负读2.99/20.84 vs 10.23/27.11。注意25%组正读的Route P99.99高于leveling，不能用吞吐优势抹掉该尾延迟。

64GiB cache gate使用独立核验进程，查询seed17：预热后通过新增`resetstatistics`调用`Statistics::Reset()`，再跑1.024B正读。Route为1,024,146,701个data-cache hit事件、0 miss、0 add failure；leveling为1,067,285,667 hit、0 miss、0 add failure。由于一个Get可能访问多个候选data block，hit事件数可超过Get数；直接gate按data-cache事件计为100%，两引擎均通过≥99.5%。这是每引擎一轮直接ticker核验；正式三seed矩阵的吞吐数据仍完整保留。此前单独执行db_bench `resetstats`只重置DB内部属性统计，不会清除`Statistics` ticker；该尝试的日志保留为无效分段证据，不用于gate结论。

构建日志中Route `filluniquerandom`为288,497 ops/s、leveling为332,534 ops/s；Route构建计时的约35秒与少量smoke和增量编译重叠，因此只归档、不作为干净的构建性能对比。正式读进程的`OpenDb`中位数Route约17.15s、leveling约0.26s；完整`readtocache`预热中位数在Route cache=0/12.81/64GiB为105/192/209s，在leveling为112/150/220s。`/usr/bin/time -v`进程峰值RSS中位数按cache=0/12.81/64GiB分别是Route约1.54/22.54/53.17GiB、leveling约0.81/27.49/53.27GiB；这是进程峰值，不是完整常驻内存账本。读进程均无swap使用，major faults中位数为0，但个别轮有少量major fault。cache开启时RSS包含block cache及进程页缓存，存在数据重复驻留。

正式数据、seed、完整命令、顺序、源/二进制摘要、各轮`/usr/bin/time -v`与原始db_bench输出均保存在`docs/bench_results/route_smallkv_standard_20261015/`；吞吐中位数与range见`results-summary.md`，延迟、缓存计数、open/preload、RSS、CPU、fault和I/O字段见`results-summary.json`。正式readrunner报告的DATA cache ticker是全进程累计值，含readtocache预热；因此另用`resetstatistics`直接核验64GiB组Get段。诊断过程、独立二进制、构建和smoke日志也保存在同一目录。此次只改变benchmark工具的读seed/统计诊断入口，没有新增Route生产路径优化。当前严格命中最高约1.76M ops/s，没有达到3M ops/s，且相对leveling最高收益约40.44%，没有达到+50%目标。

### 新 Route 收尾：强制关闭缓存与合并 delta（2026-10-16）

本轮按用户要求停止继续优化，将当前活的新 Route reader 收尾并集成至 `mix-final`。本节取代此前“可选 DATA block cache”的生产配置约定；历史开启缓存的测量仍为历史证据，不能解释为当前代码还支持该模式。Route 自有 AMQ、精确 data-block 目录和来源证明继续保留，关闭的是 RocksDB block cache 与原生 SST Bloom/filter/index，而非这些必需的外置结构。原生 leveling/delta 文件格式仍保留它们自己的必要索引，不能把新 Route 的禁用规则套用到原生 SST 后破坏 delta。

代码变化：`RouteFactory` 在构造及配置阶段清空 cache 指针与 metadata-cache 标志；旧配置文件中的 cache/filter/index 设置被忽略，不为其解析或分配缓存。删除 reader 的 DATA cache lookup/insert、缓存 namespace、pin、fill-copy 与 reader 析构逐块清理；点读、历史读、iterator 和 checksum verification 统一使用原 uncached DATA 读取。`fill_cache` 不能重新启用缓存，`kBlockCacheTier` 仍保持无 IO 的原 uncached 行为。无缓存时的块选择、校验、IO/截断错误、借用 scratch 和值复制规则不变，文件格式与持久化 hash/config 协议不变。`db_bench` 对 Route 也跳过原生 cache/filter/index 的构造及相关互斥检查，并打印有效 DATA cache 容量/使用量为0；原生引擎参数处理保持原路径。

构建支持用户指定的 `cmake .. -DCmake_build_type=Release`，将该拼写显式映射到 `CMAKE_BUILD_TYPE`，避免实际落入 Debug；同时指定相冲突的两种变量会报错。Release 默认 benchmark 构建将两个 Route 测试目标注册到 CTest，不再出现 Release 下 `ctest` 没有这些测试的情况。

独立临时目录 `/tmp/route-final-integration-20261016/` 保留编辑前完整工作区补丁与文件归档及本轮测试数据库。使用无附加配置参数的上述 CMake 命令，默认全部目标（静态库、共享库、工具、benchmark、Route 测试）编译成功；52项读索引测试与95项数据库路径测试全部通过。新增/改写的回归检查覆盖程序传入 cache 对象立即不再被 factory 持有、1TiB/不支持 cache 配置无需分配即被忽略、native filter/index 配置强制无效、每次 hit 仍读取文件、cache-only 无 IO、校验和/截断/错误、历史版本、iterator 与并发读取。已有测试继续覆盖 snapshot、MultiGet、范围/单点删除、来源准入、旧 Version、Manifest 故障、恢复和备份。

全部命令、环境、构建/测试原始日志、源码/二进制摘要与小规模同树测量保存在 `docs/bench_results/route_final_integration_20261016/`。下文在实测完成后记录吞吐和组合分支验证结果。本轮没有重新宣称3M/+50%目标、完整内存账本、全性能3%边界或全累计WA约束已经通过。

默认构建的链接口径检查：历史正式二进制为静态链接（`ROCKSDB_BUILD_SHARED=OFF`），原 CMake 默认开启共享库时会同时把 db_bench 改为链接 `librocksdb.so`。最初三轮“历史静态 baseline 对新默认共享候选”的两个全命中读段中位数分别为1,889,077/1,960,524与1,829,186/1,869,594 ops/s。这不是严格隔离读路径变化的同链接对照，全部原始结果保留为诊断证据，不能挑掉后宣称候选吞吐提升。现在 CMake 仅固定 db_bench 链接本次生成的静态库，共享库仍正常生成，其他库/工具的链接选择不变；默认 cmake 命令因而也能沿用此前 benchmark 的链接口径。随后另做静态/静态的三轮配对核验。

静态/静态最终同树回归：重新构建48,000,000次随机Put（72B key+24B value，4MiB write buffer/SST，64条route，cache=0，seed7），fill计时453,124 ops/s、含flush/drain/close完整wall116.86秒。冻结本轮临时SST后，before/forced-off轮换顺序各3个独立读进程，每进程8线程、每线程4M Get、两遍全命中；`use_existing_keys`完整扫描准备在计时外，两边OS页均已预热。各进程重复同一预定seed7，此为同树性能回归检查，不是多seed随机概率验收。两个读段before中位数2,013,436/2,026,643 ops/s，forced-off为1,991,988/2,017,270（-1.07%/-0.46%）；全部found为4M/4M。第二轮候选故意配置16GiB cache、Bloom10和index/filter cache开关，仍报告有效DATA cache=0且原生filter/index disabled。三轮前后SST逐文件尺寸与SHA256完全一致；未混入负读。该结果支持取消缓存不改变原uncached性能口径，不视为新增吞吐优化。共享/静态初始诊断、全部配对结果及完整命令均保留。

`mix-final` 合并验证：保留 Delta 原有 `delta/`、`DeltaOptions`、L0 分区、GDCT 事务与 table-range backup/restore 源码；这些目录/接口相对合并前 `9b5efdc` 无变化。新 reader、epoch engine 和 Route 工具采用已验证的 `f0d58ae` 实现，不恢复旧 projection/handle/capacity 体系；Manifest 同时保留新的 read protocol tag952 与 Delta 原有8202、8210–8214标签，退休的951只用于识别并拒绝旧格式。Delta runtime 仍在 WAL/XLOG 重放前安装。新增混合 CF 测试在同一DB中使用原生default/delta与新Route index，检查实际factory/缓存约束、Delta L0分区、跨CF批写/flush、snapshot下旧版本、点删除以及三个CF未flush WAL尾部一起恢复。

组合树提交前使用新的独立build目录验证：原样 `cmake .. -DCmake_build_type=Release`、默认ALL编译通过，7个CTest目标合计182项检查全部通过；另用Debug静态库构建并完整运行选定11套测试，共502项全部通过：reader54、epoch数据库103、混合CF1、GDCT事务81、table backup24、VersionSet192、block13、dbformat8、CRC9、CUID collector6、global delete table11。Debug包含Release中关闭的SyncPoint/故障测试，未把这些测试用空实现代替。原生全仓库其余测试未全部构建/运行，本节不将502项等同于全仓库测试完成。所有数据库测试使用独立临时路径。该段属于提交前过程记录，最终提交后证据见下文。

用户追加48M对照：保持上述72B+24B、4MiB、48M Put规模与输入seed7；新Route强制DATA cache关闭，原生Bloom/index为0；leveling同规模新建一次DB，16GiB DATA cache（足以覆盖该规模全部live SST的容量预算），Bloom10与原生binary index均设置 `cache_index_and_filter_blocks=true`，不采用TableReader独立持有filter/index的常驻口径。`open_files=-1`、64 cache shards、0.5高优先池，两者后台参数/数据编码不变。正式读取每实现每seed一个新进程，seed17/27/37，顺序交替；每进程同口径完整`use_existing_keys`准备、`readtocache`和一段独立随机读预热后，打印cache角色统计并执行`Statistics::Reset()`；仅随后两段`readrandom`作为正式结果，预热一段单独保存。正式每段8线程×4M Get=32M严格全命中，两段分别报告，不能选择最好一段；计时后再记录cache角色占用及hit/miss/ticker。此对照刻意不等缓存容量，不是等内存预算比较，也不替代此前cache-off/等容量实验。源码、静态二进制摘要、顺序、各阶段/完整进程wall、CPU/RSS、全部原始结果及冻结SST摘要均另存同一证据目录。


用户最终收尾指令（2026-10-16）：不支持历史数据库，不保留旧 Route 兼容逻辑；以最快速度先合并提交、提交后测试。此前用单独 index 分支 tag16 的临时 fixture 打开 mix-final 时失败，原始日志保留，但该跨分支历史格式不属于最终支持范围。为此撤销试加的历史 tag16 解码适配与相关迁移测试；最终格式只有 Route placement tag20、Delta tags16–19，Delta既有持久化标签不变。混合CF新库测试保留。中途测试按用户要求停止，不计为最终提交后的验证。最终版本在提交后使用最终二进制重建48M Route/leveling数据库，再做新Route关闭cache、leveling16GiB cache且filter/index进cache的对照。

最终代码已先提交再测试：Route收尾提交 `f0d58ae1697bb433cf22bb7e89f68637b0e3483a`，`mix-final`合并提交 `0c1d885d24cfbd0ddcbd7f3d66197c8408358eb6`，另一父提交为原delta组合树 `9b5efdc2ac3c1617c7d4b8d9ce7f085a055fcd29`。提交后重新执行指定拼写的Release配置和默认ALL构建，均成功；7个Release测试程序共182项全部通过。Debug完整运行选定12套程序共528项全部通过，含上述502项及VersionEdit的26项。最终不包含历史格式迁移测试。测试覆盖范围仍为这些选定套件，不等于全仓库全部测试。完整测试计数、源码tree和Release可执行文件/静态库/共享库摘要见 `postcommit-validation.json` 与 `logs/postcommit-*.log`；其后生产代码保持不变。生产db_bench SHA256为 `6756562729216a4ab5d47320dec2845e30facc8bca697ac593ce13ce09c6e4f7`。

0c1d885提交时的GaussDB接入边界核查（后续短路径扩展见下节）：无cuckoo结构或其扩容配置。启用Route需要DB级 `enable_epoch_system=true`、名为`index`的CF、该CF使用RouteReadTable及稳定非零hash keys，单开布尔值不替换table factory。默认router取前8个原始key字节，不做整数大小端转换；KVPack式db/table前缀可保持同前缀共路由，但不自动保证均匀分流。GaussdbTxn::Get的事务可见性callback使其不满足无callback普通最新读的GetLatestPoint直入条件；仍走新reader的路由/来源/AMQ/目录和完整可见性路径，不能把db_bench无callback吞吐当作事务查询实测。只有被识别为index的CF由epoch engine接管；default/delta保留各自路径，共享DB级WAL/VersionSet等资源。本轮通过模拟KVPack comparator与混合CF测试，未执行真实GaussDB服务端端到端验证。

48M最终对照已在上述`0c1d885`提交后二进制上完成：每引擎一次新建库，3个独立读seed17/27/37、交替顺序，每进程一段随机预热后两段32M严格全命中。新Route两段中位数为1,983,816/1,985,419 ops/s，leveling为1,236,049/1,246,363，分别+60.50%/+59.30%。三轮leveling正式段的DATA/index/filter cache miss及add failures全部为0，DATA hits分别64,871,990等（多候选请求可超过64M Get）；每轮原生L0/L1/L2+/memtable hit合计严格64M。角色报告为DATA约3.65GiB、filter43.58MiB、index13.63MiB，均在16GiB cache中。Route每线程分布均4M hit、0 miss、有效cache0。完整数据和资源计数见`final48m-results.json`、`final48m-results.md`，6份读日志及commands保留；未混负读，三轮SST尺寸与SHA256完全一致。

两个最终新库的全部key/value摘要与独立重放48M Put的输入bitmap一致，实际唯一key均30,337,156。新Route897个live SST、3,957,761,464B；最新key bottom占66.6948%，不是此前独立建树的80%，也不满足后来另定的>75%深树标准，不能称该门槛已通过。leveling1066个live SST、3,906,770,910B，最深层key占58.9758%。两边target_file_size_base/write_buffer均4,194,304B；实际SST中位数4,255,951/4,261,247B，最大7,822,068/8,523,403B；目标大小不表示所有尾文件、compaction输出都严格等于4MiB。逐文件/逐route及读分布见两份`final48m-census-*.log`与JSON。本轮是新Route无block cache对leveling全缓存的指定非对称比较，不是等内存比较，也不证明3M目标、全性能3%边界、完整内存及WA通过。旧二进制以`db_bench-mix-final-0c1d885`独立保留，随后GaussDB改动不混入这份测量。

### GaussDB comparator 与事务可见性短路径扩展（2026-10-16）

用户随后要求GetLatestPoint支持KVPackComparator并让GaussDB点查使用该入口。以`/home/cky/gaussdb-read-reference/`三份原附件为接口参考，而非把该目录旧ANALYSIS中已退休的handle/cuckoo结构作为当前源码。TxnGet/TxnGetForUpdate设置snapshot_csn/xmin但未设置RocksDB ReadOptions::snapshot；GaussdbTxn::Get仍必须经过事务write batch和实际GaussdbTxnReadCallback。最新物理版本不等于该CSN可见版本；即使大多数请求头版本可见，也不能省略验证。

本次将块内chain-head定位按真实CF comparator比较，保留标准Bytewise专用实例；不按comparator名称猜测所有payload可以memcmp。支持前提沿用reader已有timestamp_size=0、CanKeysWithDifferentByteContentsBeEqual=false的契约，返回前完整核对key字节，契约冲突报Corruption。AMQ、精确目录、来源证明及同一pinned Version均不变。GetLatestPoint借用ReadCallback仅限同步调用，在值或删除返回前调用IsVisible(sequence)；候选超出序号、不可见或类型复杂时返回NeedsFullReader，由完整reader继续处理同key历史链及更旧来源，不把不可见删除变为NotFound。显式RocksDB snapshot、range、merge、row cache等既有门禁保留。没有新增常驻表、块缓存或跨请求借用状态。不可见头版本可能付出一次额外读块，这是本轮需要明确的转移成本，不能把该分支当单块保证。

已编译验证自定义非字节序块定位与完整iterator差分，以及真实GaussdbTxn::Get调用链中的可见头、他人未提交写入/删除、本事务已flush写入、write batch本地值、CSN之前/之后提交、回滚和重开恢复。新增测试以GAUSSDB事务策略打开default/index/delta混合CF，index使用严格packed-key比较器模型（metadata字节比较、LE32属性数值顺序，故不等于原始字节顺序）；断言upper内300次真实事务Get全部到达GetLatestPoint通过可见性检查后的直接返回点，再实际scatter/sink并确认该route所有upper队列清空，bottom的300次Get也全部直接返回。Debug断言分别为300和累计600，目标测试已通过；Release同一case也通过。支持真实KeyComparator采用的是调用CF原comparator接口，不是将其名称伪装成Bytewise或把RAW/collation语义改为memcmp。真实KVPack附件依赖的GaussDB/ICU及基础packer未完整提供，因此没有编译完整真实比较器或运行GaussDB服务端SQL；本轮证据到仓库实际GaussdbTxn::Get入口，不把模型测试当完整服务端验证。

实现已提交至mix-final：功能提交36e0025，生产收尾168e023，最终含bottom回归的代码提交`4ec3cffdaceb8b366273c5a618cb2da5d5414294`。先提交再编译/测试；初次编译的XLOG mock签名、测试私有参数及Release SyncPoint条件问题已修正，保留失败日志。bottom测试起初一次积累16份root输入，批量scatter将重复key合并成一份leaf而未sink；只修改测试为每闭包发布，生产调度规则未改。最终Release默认ALL构建成功，7套CTest共184项通过；随后增强的bottom目标单独重编并通过。Debug最终源完整运行4套相关回归共241项全部通过：读索引55、Route数据库103、真实GaussDB/混合CF2、Delta事务81。无缓存、显式snapshot、历史版本、MultiGet、iterator、范围及单点删除、故障/校验与恢复的既有测试继续通过；未声称全仓库所有测试已运行。

用户收敛为仅完成GaussDB请求真正走最短路径，故不追加性能测试，不声称吞吐收益或实际SQL的短路径覆盖比例。生产没有新增每key结构或借用对象跨请求滞留。完整命令、参考附件/源码/Release及Debug二进制摘要、路径断言、失败尝试和最终回归日志保存于`docs/bench_results/route_gaussdb_shortpath_20261016/`；前一次构建日志路径由manifest明确引用。本次修改使现有GaussDB TxnGet接口可用短路径，无须上层去掉callback；完整key查询、最新候选对CSN可见且满足来源/range等门禁时直返，其余保留完整正确性路径。SQL等值谓词若实际执行为prefix/range iterator，则不属于GetLatestPoint的覆盖范围。

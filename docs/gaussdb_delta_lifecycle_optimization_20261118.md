# GaussDB Delta、Index 与 CUDesc 存储优化

本文汇总 2026-11-18 至 2026-11-19 的实现、回放、性能对照和设计。以 `d2ede12` 为历史基线，覆盖 Delta 生命周期、CU 读写路径和 setup、insert、delete 三类纯 RocksDB 接口负载。

## 当前结果

- Delta L0 按 run 构建迭代器，优先通过元数据晋升下沉纯 DATA SST，并行构建按 CU 切分的 flush 输出。最新版本继续加入 CU/TID 路由、DATA 与 consume 区间匹配、CU 分段直读、事务内清理压缩、CU 目录切分和冲突 CU 分路回退。
- 最新两轮 64 并发配对中，insert 耗时缩短 8.15% 和 9.71%，三阶段总耗时缩短 1.33% 和 13.01%，Delta SST 输出减少 18.8% 和 1.3%。候选版两轮均无混合 flush SST。delete 耗时分别变化 +7.42% 和 −22.73%。
- 最新源码的 12,076 个启用 CTest 用例全部通过。早期的 GDCT、普通 LSM 和 Vacuum 数据保留各次实验的配置与统计口径。

[生命周期与物理回收](#生命周期实现与物理回收实验) · [各版本回放](#64-并发原生接口回放与版本对照) · [最新 CU 优化与验证](#cu-读写优化配对回放与验证) · [setup 优化方向](#setup-优化方向)

## 生命周期实现与物理回收实验

### 初始版本结论

当前候选在本次 Delta-only TPC-C 入库模拟中比固定 GDCT build 快约 3.89 倍，P99 低约 87.4%，CPU/行低约 56.2%；但 Delta 累计 SST Append 是 GDCT 的约 2.08 倍。当前结果说明 CU 组织与本地生命周期路径的执行吞吐更高，不说明写放大更低。GDCT 的消费路径没有产生普通 SST deletion 记录；当前实现同样把直接消费 span 编码进独立 consume SST 的专用页，而不是 DATA block 中的逐键 tombstone。两者仍可能在消费覆盖元数据体积、DATA 重写量和维护频率上有显著差异。

本次完整正确性测试累计覆盖全部 12,070 个启用用例并通过；另有 58 个仓库标记为 Disabled 的用例未运行。首轮全量运行发现一个测试将 DATA-only SST 误认作 consume SST，按消费目录实际条目筛选后，该项单独重跑通过。该修正只调整回归测试的文件选择条件，没有改变生产代码。

### 上层调用特征与瓶颈

GaussDB 的 Delta 数据由事务写入并按 CU/offset/event 编址；后台 merge 根据 CU 读取多版本记录，按精确消费范围删除已吸收的数据。Index 保存主键到 CTID/CU 位置的映射，唯一性检查需要走 AllVersions 和事务快照；CUDesc 按列与 CU 查询元数据，依赖快照可见性。三类 CF 的查询都与 RocksDB 的 memtable、Version/SST 路由和块读取相连。

CU 生命周期带来两种不同优化机会：在仍可安全修改的内存阶段，精确消费可以让 DATA payload 退出后回收内存；在持久化阶段，删除事实仍须覆盖已落盘的 DATA，且受事务终态、快照、读者 lease、WAL 和恢复边界约束。若消费事实仍以普通 Delete 流经 LSM，会产生 SST deletion 和后续 compaction 成本。Index/CUDesc 的收益点主要是减少点查路径的重复路由、解码与候选文件/块扫描，不能代替事务可见性检查。

### 实现概述

本次代码围绕以下结构实现：

- Delta CU memtable 增加可回收 payload 页及退役 extent 管理；精确消费索引辅助定位可回收 DATA。内存页采用独立所有权和读者 lease，安全退役后再释放与复用空间，并将实际分配计入 memtable/WBM 统计。
- Delta flush/compaction 维护 DATA 与 consume 的精确语义、CU 边界和持久化版本元数据；对整 CU 输出保留完整边界，不在尚不能准确描述独立版本范围时按目标大小拆开同 CU 数据。
- SST 与 Version 元数据携带消费/文件角色和 CU 范围信息，读路径据此跳过无关文件、块或数据区域；失配或无证明时保留原生 RocksDB 读取路径。
- Index 与 CUDesc 的访问增强复用 SST 层级/块元数据进行路由和精确定位，最终仍由原有事务快照与可见性逻辑判定结果。
- 共享 flush、compaction、checkpoint、repair、import、reopen 和 VersionEdit 路径同步传播新元数据，避免只在正常写入路径上维护状态。

安全边界：事务/CSN/xmin 判定、提交顺序、WAL、snapshot 语义、prepare/abort、恢复与校验仍由原生事务和 RocksDB 生命周期约束。未知状态、快照保护、未覆盖事件、reader lease 存活或跨版本证明不足时，不回收对应 payload 或持久化消费范围。此前已清理的无效 MemPurge 专属 Delta 路径及自动阈值覆盖没有恢复；通用 MemPurge 功能仍可由其他 CF 显式使用。

### Delta-only GDCT 对照

测试入口为临时 Delta-only harness；Index/CUDesc 构建、读写和唯一性检查均被排除。保留 Delta DATA Put、stock Delta 历史扫描、CU AllVersions merge、精确 consume Delete、默认 WAL、后台 drain、checkpoint/close/reopen 及最终数据校验。它是存储引擎上层调用模拟，不是完整 SQL 服务测试。

两边使用相同的 16 客户端 trace，每客户端 1,800 批、每批 1,200 行，共 28,800 笔事务和 34,560,000 行；256 MiB memtable、3 个 write buffers、2 个 buffer merge 阈值，默认 WAL。当前版链接 `build-stage4-lifecycle-release/librocksdb.a`；GDCT 链接固定源码 `1368eb859c29e3007d04090baca8da4d9500ae0e` 构建的 `/tmp/opencode/bench-gdct-release/librocksdb.a`。GDCT 旧共享库与头文件 ABI 不匹配，启动前崩溃；最终数据使用匹配 commit 的静态库完成。两边各运行一次。

| 指标 | 当前版 | GDCT |
| --- | ---: | ---: |
| Delta 写入阶段吞吐 | 415,499 行/s | 106,827 行/s |
| 写入阶段耗时 | 83.177 s | 323.513 s |
| 含 merge drain 和 close 吞吐 | 397,051 行/s | 102,968 行/s |
| 事务 P99 | 81.052 ms | 640.873 ms |
| CPU | 22,321 ns/行 | 50,970 ns/行 |
| Delta 累计 SST Append | 10,479,113,759 B | 5,029,004,139 B |
| WAL Append | 6,005,566,307 B | 5,244,465,825 B |
| 最终 Delta live SST | 127,796,182 B | 268,414,210 B |
| Delta flush 逻辑删除行数（TableProperties 计数，非普通 SST tombstone 数） | 34,379,100 | 0 |

当前版入库吞吐为 GDCT 的 3.889 倍（含排空 3.856 倍）；当前版 P99 低 87.35%，CPU/行低 56.21%。当前版累计 Delta SST 写入多 108.37%。最终 live SST 更小不抵消累计写入差异。`num_deletions` 对 span 按覆盖行数累计，因此 34,379,100 是逻辑删除规模，不能推导成同等数量的普通 SST tombstone。GDCT 的累计写入更低仍是真实观测，但仅凭这个计数不能归因；需拆出 DATA SST、consume SST 专用页、compaction 重写和 WAL 的字节数。

该结果为单轮，不提供统计显著性；后台 merge 由工作负载时序触发，GDCT 侧发生 8,351 次 stock merge，当前版 1,889 次，因而总吞吐差距还受调度和维护次数影响。结果不能将差距单独归因于某个锁、索引或 memtable 结构，也不能外推为端到端 GaussDB SQL 性能。用户要求约一分钟运行，但实际运行分别为 83 秒和 324 秒；未进行额外重复轮次。

原始证据和可复核源码位于 `bench_logs/delta-only-gdct-20261118/`，trace 配置及生成脚本说明在该目录的 manifest 和 `trace-config.txt`。此前运行产生的临时完整 trace 位于 `/tmp/delta-only-20261118/trace`。两边结果均为 `durable_final=1`、`data_errors=0`，退出码 0；reopen 后 payload/消费集合校验、存活键数量校验和 `VerifyChecksum` 通过。

### 正确性与验证范围

本次 Delta-only benchmark 验证了指定数据集下的写入、merge/consume、checkpoint、close/reopen 和 checksum 闭环。此前本工作区记录过 Delta CU 组件并发、reader lease、部分消费、快照、事务状态、mutable/immutable flush 与 reopen 等定向回归，以及 version edit 和 compaction picker 回归；那些定向结果不替代本次当前源码的完整测试套件。

完整测试执行于 `build-stage4-lifecycle-release`，命令为 `cmake --build build-stage4-lifecycle-release -j72` 和 `ctest --test-dir build-stage4-lifecycle-release -j72 --output-on-failure`。首轮 CTest 用时 997.67 秒，12,069/12,070 启用项通过；失败项 `DeltaCuRepTest.ConsumeSstHasNoDuplicateDataDeletesAndPreservesSnapshots` 原先在第一个带目录属性的 DATA SST 上断言消费记录数量，未区分空消费目录。测试现在只对 `consumption.NumEntries() > 0` 的文件核对 512 条消费记录、512 条删除及零个普通 DATA block。重建 `delta_cu_rep_test` 后定向用例通过，并以 `ctest --test-dir build-stage4-lifecycle-release --rerun-failed -j72 --output-on-failure` 重跑该唯一失败项通过。因此累计全量覆盖为 12,070/12,070 启用项通过，58 项 Disabled 未运行。

大型持久化目录回归验证 DATA 与 consume 作为独立 SST 时仍可解码目录，并在保留快照下正确读取 132 个采样键。目录 seek 锚点是 cache-only 可选路径；目录节点未缓存时保留原生索引 seek。底层 `SeekFromDataBlockAnchor` 的缓存命中、边界与回退行为由 `BlockBasedTableReader` 定向单元测试覆盖。

本次修复没有变更生产代码，只有回归测试筛选条件与大型目录测试的文件布局断言发生变化，因此不会改变运行时性能路径。现有候选的性能结果仍以本页 Delta-only GDCT 配对数据为准；该单轮结果显示吞吐/P99/CPU 改善，同时 Delta 累计 SST 写入高于 GDCT，不能据此宣称写放大下降。

### 下一阶段：CU 消费抵消与快速物理回收

#### 先校准当前事实

当前 `HEAD` 的 direct-consume 路径并非把消费写成普通 DATA SST tombstone。调用链是：`FlushJob` 收集 `GetConsumeRuns()` 的 CU span，经 `BuildTable` 传入 `AddConsumeSpan` / `AddAffineConsumeSpan`；`BlockBasedTableBuilder` 把事实压进独立 consume SST 的 `DeltaCuConsumePagesBuilder` 页和目录块。该路径没有逐删除键 DATA block，也没有给普通 DATA SST 重复插入相同 Delete。若输入/选项不满足 direct-consume 前置条件，仍须保留原生 fallback 语义；本次 bench 走的是 span 编码路径。`TableProperties::num_deletions` 与 `raw_key_size` 按 span 覆盖的逻辑行数记账，所以本次 34,379,100 是逻辑删除行数，不是磁盘上 34,379,100 条 tombstone。

因此，“不把删除事实写成普通 SST 记录”已经满足；再实现一次普通 tombstone 替换不会带来预期收益。当前真正可优化的是：消费 SST 页的物理字节和独立文件成本、与 consume 相关的扫描/元数据维护、消费覆盖后 DATA 的实际退役速度，以及仍然存活的 DATA 是否被过早切代或重复重写。GDCT 的低累计写入是对照事实，但当前 A/B 没有按 DATA SST / consume SST / compaction 分别归因，不能把差异简单归到 tombstone。

#### 结构推导

Delta 的最小生命周期对象不是独立键，而是 `(relation, CU, offset, event, sequence)`。对一个确切 event 的 Delete 只改变对应 CU offset 的可见状态；它不需要永久保留为普通键值记录。DATA payload 和消费覆盖在 mutable CU 页中已经共存，当前代码也会在提交/安全 frontier 后回收 mutable payload。跨越 memtable 后，flush 将 DATA 与压缩消费页分开输出；磁盘回收器再扫描重叠 DATA SST，判断整文件可删或安装 partial extent mask，最后仍依赖 compaction/obsolete-file 生命周期真正腾出物理空间。

主要结构缺口有两类：一是同一个逻辑 CU 可跨多个 immutable/SST generation，消费必须继续作为 sidecar 才能覆盖旧 DATA；二是一个 DATA SST 可装多个 CU，partial extent mask 只让读路径跳过已退休范围，不能物理释放 immutable SST 内部空间。只删除 consume sidecar 会复活旧 DATA，只写一个位图但不处理原始 DATA 也不会减少磁盘占用。能同时消掉消费事实和被消费 DATA 的唯一安全方式，是在同一 durable VersionEdit 中让新基线可见、移除旧基线与消费覆盖，并严格受快照/事务终态和 reader 生命周期约束。

#### 当前已做的抵消与剩余缺口

不要重复实现已经存在的抵消逻辑：mutable CU 已有 consume 索引与 payload retire；flush 收集整个 immutable 前缀的 spans，以 `DeltaMemtableReclaimFilter` 从 DATA 输出中过滤安全覆盖版本；`DeltaFlushNoOlderData` 证明不存在更早 SST 依赖时可一并省掉 consume span；消费历史会按事务/快照 frontier 折叠；磁盘侧已能整文件退役，partial extent mask 会跳过逻辑上已死的数据，reclaim debt 也会影响 compaction 优先级。因此“没有逐键 tombstone”和“同 flush 可安全抵消”都不是新功能。

真正缺口是：

- span 收集/折叠只在当前 flush job 的 immutable 输入内做；仍依赖磁盘 DATA 的 consume sidecar 跨多个 flush 存活，需再次路由/维护。
- `ReclaimDeltaFiles` 为证明 file/page 是否全死，仍扫描每条 DATA 记录并向 consume overlay 查询；partial file 识别之后先更新 Version extent mask，空间要等后续整 SST compaction/unlink 才物理归还。
- DATA SST 可以包含多个 CU。一个 CU 完全死时，如果同文件还有活 CU，当前标准 SST 不能直接释放其中部分 block；常规 vacuum 需要读取并重写整个文件。
- reclaim 候选的收益度量以逻辑扫描估算为主，压缩后物理 dead bytes 不够精确；太早 compact 会增加写放大，太晚又延迟空间回收。

#### 推荐方案：CU Net-State + Debt-Driven Vacuum

持久化语义从“累积 DATA generation + 累积消费事件”逐步收敛到“CU 当前基线 + 最小必要覆盖”。不改 RocksDB WAL 和事务记录；先改删除回收的决策和物理单位。

1. **CU generation 闭包继续前移。** 在 flush 的统一输入计划中先合并每个 `(CU,event,offset)` 的 DATA/consume 序列，再做一次快照/事务状态求值，产出 `live DATA / required overlay / fully cancelled` 三类结果。当前代码已完成安全的流式过滤和 span elision；新工作是减少同一证明在 DATA 输出、消费输出、reclaim scan 中重复执行，并把跨相邻 flush 的终态 span 放入现有 overlay coalescer，而不是增加一个新的用户键索引。

2. **持久化 CU 负空间摘要：紧凑 block death certificate。** DATA builder 对可证明简单的 data block 记 `CU prefix + min/max offset + event mode(constant/affine)+event id/intercept + max DATA sequence + physical block bytes`。block 若跨 CU、含非 Value/opaque 事件或 event 不能由一个常量/仿射函数描述，就只记 opaque 标志，不做完整 membership bitmap。consume run 若覆盖整个 offset 区间、event 函数一致、消费 sequence 大于该 block 最大 DATA sequence，且 `DeltaCanReclaimSequence` 的事务终态与快照证明成立，就能不读 DATA block 证明该 block 已死。现有 data directory 已逐 block 记录 first/last key 和 handle；把有界证书并入该页/目录，reclaimer 先比较证书与 consume spans，再决定是否需要打开文件 iterator。全文件所有 DATA blocks 均已证明死亡时，直接原子 VersionEdit 删除 SST 和依赖 consume overlay；有 opaque/live block 时才用原有精确扫描。这样首先消除“判断全死文件”时的逐行读取，而不是为每个 offset 持久化一张昂贵 bitmap。证书尺寸受每文件上限控制，超限后新 block 变 opaque，旧 reader/旧 VersionEdit 按无证书路径读取。

3. **Debt-driven 原子 Vacuum。** 用被确认的压缩物理 bytes 而非原始 row bytes估算 debt。给候选打分 `expected_reclaimed_bytes / (input_read_bytes + live_output_bytes + consume_metadata_bytes)`，并减去将增加的文件/目录维护成本；优先纯 dead file 零重写，其次同文件多个 dead CU 可一次扫描后高比例回收的批次，低比例且无空间压力时继续等。death certificate 可证明死亡的 block 在 vacuum 输入中直接跳过读取；opaque/live block 仍走校验过的原生 iterator。一次 vacuum 把同 SST 内所有命中 CU 合并处理，输出只含 snapshot 可见的 live DATA，单个 VersionEdit 同时替换 DATA 并删除已失去全部 DATA 依赖的 consume page。避免“partial mask 安装一次、普通 compaction 再读写一次”的双阶段额外工作；若当前 compaction picker 能直接吸收已验证的 vacuum inputs，则复用已有 job/output 路径，不再创建第二套 compactor。

4. **生命周期 cohort 降低文件级回收粒度。** flush 仍按 CU 边界停止输出，但避免把具有高删除/高更替频率的 CU 与长寿命 CU 混入同一不可分 SST。利用已经观测到的 consume density、CU 规模和 generation 更新频率，在每个输出窗口按“相近回收周期”打包：热变更 CU 形成更小 cohort，稳定 CU 合并保持大 SST。目标是让常见删除集合更接近 whole-file retirement，减少 live sibling 导致的重写。用文件数量、L0 read amp 与 compaction concurrency 做硬约束；不能退化为每 CU 一个小 SST。

以上四步仍使用普通 SST 格式。它们的高风险前置条件是 per-CU 目录信息的内存/磁盘成本和 cohort 增加的文件数，先用原始基准证据逐级验证。

#### 更有突破性的存储方向：CU Extent Pack

现有 immutable SST 的删除粒度主要是整文件；部分 extent mask 只能省扫描成本，不能释放文件中部字节。若端到端验证显示部分 CU 删除占主导，推荐的下一代方向是 Delta 专属的 **CU Extent Pack**：DATA 以不可变、校验和保护的 CU/Page extent 追加到 pack；pack directory 将 `(CU, page, generation)` 映射到物理 extent，RocksDB Version 只安装/移除 pack 和目录 generation。consume 发生时只更新内存 overlay；安全 Vacuum 原子切换目录 root，使 dead extent 不再可见；旧 Version/reader 退出后再把 extent 对齐的文件区间 punch-hole 或放入可复用 extent pool。这样能以目录切换代替部分 DATA 重写，并让密集消费回收从“写 surviving file”降为“写新目录 + 物理释放旧 extent”。

该方向不能直接在标准 SST 数据块内部打洞：SST block/index/checksum、BlockHandle 和压缩流引用关系会失效。Extent Pack 必须是独立表工厂/reader/builder 和 Versioned directory，普通 RocksDB CF、备份/checkpoint、ingest、repair、remote/tiered FS 走原生 SST fallback。持久顺序必须是：先写新 pack/directory 并同步；再用 MANIFEST VersionEdit 原子安装新 root；等旧 SuperVersion/reader lease 退出后才 punch/unlink；崩溃后依据 MANIFEST 中的 extent 引用重建 free map，未 punch 的孤儿空间可重试回收，绝不能先 punch 后发布 root。这个设计潜力最高，但实现/运维风险和验证范围最大，应由后述 CU Net-State/Vacuum 结果决定是否进入。

#### 方案比较与选择

| 方案 | 可减少什么 | 主要限制 | 判断 |
| --- | --- | --- | --- |
| 把 Delete 从普通 SST key 换成现有 consume 页 | 避免普通 tombstone/index/filter 成本 | 当前 direct-consume 路径已经如此 | 不重复实现 |
| 更强的 span/bitmap 压缩与 consume 文件合并 | consume SST 的实际字节、文件和路由成本 | 不会回收旧 DATA；需避免位图按 event 膨胀 | 近期可测量、低风险 |
| Flush CU 闭包抵消 | 同一闭包中已死 DATA 和 consume 页的全部写入 | 当前已有安全过滤/span elision；需要验证是否还有跨 job/重复证明的缺口 | 保持并补齐边界 |
| CU 摘要驱动原子 Vacuum | reclaimer 全行扫描、partial DATA 重写和无效 consume 历史 | 目录摘要需有严格预算；Vacuum 需要读旧 DATA | 下一阶段主攻 |
| CU Extent Pack / 原地 extent 退役 | 部分删除场景下重写整个 SST 的成本 | 新格式、remote FS、checkpoint、崩溃恢复复杂 | 高收益探索，不先于前两项 |

#### 持久化与语义边界

- 消费事务未 commit、prepare 状态不稳定、snapshot/xmin 可能观察旧值、事件身份不精确、冲突范围未覆盖、reader lease 尚存时，不得把相应状态抵消或物理释放。
- Flush 的输出 DATA、consume sidecar、VersionEdit 和 WAL log-number advancement 必须保持现有原子发布关系。先落数据和目录、完成同步，再发布 MANIFEST；恢复只接受完整新版本或完整旧版本。
- 删除后 reinsert 是新 DATA generation；净状态不能按 `(CU,offset)` 单独合并，必须保留 event 与 sequence。Abort、rollback、同 offset 不同 event、跨 memtable 的较新 DATA 都需要被 differential tests 覆盖。
- native snapshot 读旧视图时保留旧基线和最早必要 consume sequence；snapshot release 后才能升级 Vacuum frontier。不能用固定延时替代事务状态或 reader quiescence 证明。
- Checkpoint/export/import/repair/secondary DB 只能看到已发布完整目录 generation；禁用加速后仍能读取新 format，或明确拒绝并安全 fallback，不可静默忽略消费覆盖。
- 空 CU/consume-only flush 可以只推进 WAL/Version 水位，不创建空 DATA SST；如果控制元数据消失会让旧 DATA 可见，则必须保留 sidecar。

#### 迭代实施顺序

1. **归因而非重新跑一遍总吞吐。** 给既定 workload 采集每个 `delta_role` 的真实 SST bytes、consume page encoded bytes、flush/compaction bytes read/write、WAL/manifest bytes、CU dead/live 统计、whole-file unlink 数、partial extent debt 和 file count。当前 A/B 的 SST Append 是总和，不能区分哪一类成本。
2. **先做 death-certificate 原型。** 复用当前 DATA directory 的每块页项，加可选、限额的 CU/event/offset/sequence 证书；不加密集 bitmap，不改变读者结果。单测证书覆盖/不匹配/跨 CU/版本和快照边界，再测 reclaim planner 的 data-block read bytes、CPU、全死文件识别率；opaque 输入精确 fallback，不改变写入/compaction 调度。
3. **让已有 Vacuum 直接产出 replacement。** 将全死 file、partial dead CUs 与其 consume overlay 分组为一次有界的 compaction-like job，排序后顺序读输入、一次写 surviving DATA 和精简 overlay，原子 VersionEdit 发布。跳过现有“先写 partial mask、再由普通 compaction 重复重写”的路径；snapshot/事务 frontier 不允许清理时只压缩 sidecar，不触碰 DATA。
4. **验证 cohort 策略。** 先对高更替 CU 与稳定 CU 分桶并对比 file count、L0 seek/bytes、whole-file retirement、CPU、P99 和 compaction bytes；收益为正才调整 window grouping，禁止“一 CU 一 SST”。
5. **再评估 Extent Pack。** 只有前四步后仍有大量 partial rewrite，才为此投入新 format；否则保留原生 SST 与已有目录维护成本。

#### 性能假设与证伪

同次 flush 内闭包抵消当前已实现；新增吞吐收益取决于这类可完全闭合的 consume 在工作负载中的占比，不能从逻辑删除行数外推。它最多省去该批 payload 的 DATA SST 字节和对应 consume 页字节；事务 WAL 仍需持久化，不能算作可省写入。全文件 retire 可在空间/IO上最便宜，因为直接移除文件而不重写；CU 摘要若能让这个决定免于全 DATA 扫描，还可提升回收速度。partial CU Vacuum 可减少死数据在未来 compaction 中被重复复制，但执行本身要读取旧 DATA、重写 surviving DATA，因此应在独立低优先级队列做批量 work，只有预估未来写入节省大于一次性 vacuum 成本时才触发。压缩后的 consume sidecar 已避免普通逐键 tombstone 开销，单纯换一种编码不会自动产生大幅收益。

性能对照以稳定提交 `d2ede12` 为基线，固定 64 线程和既定删除/merge trace；高压入库 trace覆盖完整 insert→merge→consume→drain 生命周期。两组统一 memtable、WAL、缓存、后台线程、目录位置、预热及数据规模，并报告稳态、排空后累计 DATA/consume SST 写入与读取，不把逻辑计数当物理写入。每个结构改动用配对轮次记录端到端 ingest/delete 吞吐、P50/P99、CPU、block/cache miss、compaction bytes read/write、consume bytes、文件数、MANIFEST/WAL bytes、磁盘物理占用和锁/队列等待。性能是第一排序；正确性/恢复为硬门槛；重复轮次中局部回收成本下降且端到端无明确超出噪声与 3% 线的退化才保留。

#### 当前判断

继续“抵消消费 CU”有价值，但当前实现已经有 mutable 回收、flush 闭包过滤/事实 elision、专用压缩覆盖页、整文件退役和 partial extent mask。下一步不是再写一个抵消算法，而是加速“证明哪些磁盘范围确实已死”并避免为少数 dead CU 重写同文件活数据：首选 **有界 CU/page 负空间摘要 + debt-driven batch Vacuum**。预计消费密集且高删除的负载中会减少重复 DATA 读取、重复 compaction 写入并加快整文件/整 CU 淘汰；入库吞吐是否上升取决于设备是否受 I/O 限制和 vacuum 的调度占用。partial CU 的完整物理释放若仍是主成本，再升级为 CU Extent Pack。当前 3.89x 对 GDCT 的入库速度与 2.08x SST 累计写入只能说明 CPU/调度与持久化成本之间有权衡，不能保证新的物理回收设计必然再提升 ingest 峰值。

### 下一阶段实施记录

候选在现有 DATA directory 的表属性中增加可选 block death certificate 扩展，每个文件最多编码 128 KiB。证书记录 CU、offset 范围、常量或仿射 event、DATA sequence 范围及物理 block 字节。自定义事务检查器只对块内证明确实存在的连续 sequence 求终态。整文件全部可证时通过原有 VersionEdit 退役。缺少证书、超限、跨 CU、稀疏事务 sequence 和证据不足的范围保留逐行路径。外部文件 sequence 覆盖也走原有路径。

候选用证书确认的物理 dead bytes 计算回收收益，以输入读取、存活输出及消费元数据为成本。在收益足够时直接进入现有同层 compaction。替换输出同步后，同一 VersionEdit 发布替换 DATA 及可证明已无依赖的 consume SST 删除。还有 DATA 或 memtable 依赖的 consume 继续保留。部分回收 compaction 仍使用原生 DATA iterator，整文件证书快路径可完全省去 DATA iterator。纯 consume 的通用 collector 标记由专用 overlay 维护接管，避免普通 compaction 持续报告待处理却没有可选输入。

对照使用固定的 `d2ede12` 加同一测量补丁，基线与候选均以 Release 构建。删除回放的客户和并发数均为 64。入库回放使用 64 客户端、每端 100 批、16 warehouse，共 768 万行，包含自然 merge、consume、排空、reopen 与 checksum 校验。文件完成事件报告各 SST 角色的生成字节，文件系统 append 统计还包含本地和远端副本写入。后台计数分别报告 Delta job 的文件大小和所有 CF 的实际 compaction I/O。后续结果与命令、输入哈希、构建选项、补丁和原始日志一同保存在 `bench_logs/delta-vacuum-20261118/`。

#### 64 线程配对结果与采纳判断

每个 workload 做两轮，首轮先基线、次轮先候选。表中百分比均为候选相对基线的变化，SST 和 compaction 字节以排空后的累计值计算。

| 指标 | 第一轮 | 第二轮 |
| --- | ---: | ---: |
| 入库吞吐，含排空 | +2.53% | −12.87% |
| 入库事务 P99 | +7.92% | −27.79% |
| Delta SST append 字节 | +36.30% | −11.79% |
| Delta compaction 输入文件字节 | +25.56% | −26.83% |
| Delta compaction 输出文件字节 | +197.20% | −21.95% |
| 删除吞吐 | +0.51% | −3.92% |
| 删除 P99 | −6.25% | +9.49% |

四次入库回放均完成排空、reopen 与 checksum，结果为 `durable_final=1`、`data_errors=0`。四次删除回放均通过，最终 Delta 行数为 0，数据摘要一致。自然 merge 调度随运行时序浮动，入库两轮的读写字节收益方向相反，且第二轮含排空吞吐下滑超过 3% 门槛。

证书和原子 Vacuum 原型通过定向回归，包括整文件零 DATA 扫描、旧 reader 保持文件可读、快照释放后部分替换，以及输出同步和 MANIFEST 发布前后的四个进程崩溃点。首次全量发现事务证书区间可包含未实际出现的 sequence，收紧证明后对应 GaussDB 并发回归通过。首次入库排空遇到被通用 collector 标记的纯 consume SST，通用 picker 持续报告待处理并返回空输入。独立 picker 回归覆盖此排空问题。

原型未通过性能保留门槛，代码与测试以 `candidate.patch` 归档。工作树保留 I/O 归因、纯 consume SST 的后台排空修复及其回归。候选两轮同层 Vacuum 输出分别为 0 和 360,546 B，排空时记录的 partial extent mask debt 均为 0。第二轮的同层 Vacuum 输出约为本轮 Delta SST append 的 0.02%。该 trace 的剩余同层改写规模不足以支持启用 cohort 或立项 CU Extent Pack。原始日志、配对摘要、输入归档和复现脚本见 `bench_logs/delta-vacuum-20261118/`。

保留版本使用 Debug 配置重新构建并运行 `ctest --test-dir build-stage4-lifecycle-release -j72 --output-on-failure`。12,071 个启用用例全部通过，58 项 Disabled。完整日志为 `bench_logs/delta-vacuum-20261118/retained-ctest.log.gz`。 保留版本另以同一份 64 线程输入各执行一次删除与入库回放，两项均通过排空、reopen 与 checksum 校验。

### 原始性能证据摘要

Delta-only 当前版：`ingest_seconds=83.177056962`，`seconds=87.041608866`，`rows_per_s=397051.484`，`ingest_rows_per_s=415499.192`，`cpu_ns_per_row=22321.206`，`delta_sst_append=10479113759`，`wal_append=6005566307`，`durable_final=1`，`data_errors=0`。

Delta-only GDCT：`ingest_seconds=323.512845873`，`seconds=335.639019897`，`rows_per_s=102967.766`，`ingest_rows_per_s=106827.288`，`cpu_ns_per_row=50970.064`，`delta_sst_append=5029004139`，`wal_append=5244465825`，`durable_final=1`，`data_errors=0`。

完整正确性测试：启用项 12,070/12,070 通过（全量首轮加唯一失败项修正后的 CTest 重跑）；Disabled 58 项未运行。`git diff --check` 通过。

## 早期高压回放与 Index 配置敏感性

### 测量范围

使用 `d2ede12` 加上一轮保留补丁构建的同一份 Release 库。两条回放各开 64 个客户端，分开测前台窗口。入库保持逐行主键全版本检查、Index 发布、Delta 批发布和后台 CU merge，去掉 stock UPDATE。删除使用 `new_order` 和 `order_line` 的有索引范围，扩展独立仓库和 TID 区间，计时前落盘预置数据。被删除的索引条目、Delta 事件和后续 merge consume 都通过 GaussDB 事务接口写入。

删除选用逐行事件路径。上层也有按 CU 写 bitmap 的路径，选择取决于语句触发条件和表类型。回放使用同盘 NVMe 和逻辑 payload，逐行 DELETE 的标记值用空串表示。开启 RocksDB WAL，前台写 `sync=false`。SQL 执行器、上层冲突锁、真实列文件、XLOG、备库和生产多实例调度均在测量范围外。日志和采样脚本见[复现步骤](../bench_logs/delta-load-study-20261119/reproduce.md)。上层路径见[单行和 bitmap 分支](../../gaussdb-read-reference/access/cstore/cstore_htap_am_delete.cpp#L649)、[Delta 写接口](../../gaussdb-read-reference/access/clsm/clsmdelta.cpp#L87)、[主键唯一性检查](../../gaussdb-read-reference/access/kvstore/kv_handle.cpp#L300)。

### 入库

38,400 个事务在 825.0 秒内写入 3,456 万逻辑行，前台 41,891 行/秒，事务 P50 824 ms、P99 10,806 ms。含后台排空、checkpoint 和关闭为 874.9 秒及 39,503 行/秒，累计引擎 append 31.75 GB。重开后核对全部 Index 主键及指向的 TID、Delta 可见集合及 payload，并通过文件校验和检查。

| 指标 | 前台长跑 |
| --- | ---: |
| Index 写入及发布的采样事务累计时间 | 92.71% |
| 主键全版本检查的采样事务累计时间 | 6.59% |
| Delta DATA 写入及发布的采样事务累计时间 | 0.49% |
| 平均进程 CPU 核数 | 8.33 |
| NVMe 2 秒采样平均 / P95 `%util` | 60.8% / 91.7% |
| WAL append | 7.89 GB |
| Index compaction 输出 | 15.22 GB |
| Delta SST append，含 tiering 路径 | 5.84 GB |
| Delta 同层 Vacuum 输出 | 0.37 MB |

600 个事务提供阶段墙钟时间，各线程的采样区间重叠。CPU 栈采样有 46.5% 落在主键全版本检查的调用链，28.3% 落在 `CompleteParallelMemTableWriter` 的调用链。这两项描述 CPU 花费，不能当作事务墙钟占比。设备利用率含同盘其他写入，WAL 和 SST 的引擎计数是成功 append 量。Index compaction 输出取前台窗口内完整完成的原生 job，单项作业最大输出 424 MB，涉及 17 个 L0 和 226 个 L1 文件。 [阶段与耐久结果](../bench_logs/delta-load-study-20261119/ingest/bench.log) · [引擎事件](../bench_logs/delta-load-study-20261119/ingest/engine-summary.json) · [CPU 调用栈](../bench_logs/delta-load-study-20261119/ingest/perf-inclusive.txt)

Index CF 有 383 条 immutable stop、304 条 L0 slowdown 报告，Delta CF 有 2 条 immutable stop。报告是写压力状态变更日志，`STALL_MICROS` 记录 366.2 秒的引擎停写/限速时间，不能累加到各客户端耗时。发布 Index 的每行调用都进入共用写队列。触发全库停写的状态由 CF 报告、DB 控制器执行，所以也会挡住同一 DB 的 Delta 发布和维护。 [CF 停写条件](../db/column_family.cc#L1296) · [DB 写入限速](../db/db_impl/db_impl_write.cc#L1865) · [RocksDB 写停顿说明](https://github.com/facebook/rocksdb/wiki/Write-Stalls)

回放器 Index 的 `write_buffer_size` 为 8 MiB，目标 SST 为 1 MiB。本地参考配置中的 Index 两项均为 64 MiB，短跑单变量对照用于判断这组压力对配置的敏感度。原生事件记录的 619 次 Index flush 中，369 次少于 4,096 条记录，中位数只有 203 条。`ShouldFlushNow` 按 arena 已分配容量判定，日志 `memory_usage` 则扣除分片中的未用空间。这两种口径使分片浪费成为可验证的早 flush 原因。 [参考配置](../../gaussdb-read-reference/gaussdb_kvstore_rocksdb_options.ini#L212) · [触发判断](../db/memtable.cc#L178) · [分片空间统计](../memory/concurrent_arena.h#L70)

### 逐行 DELETE

64 个客户端在 279.925 秒内执行 49,152 条有索引范围 DELETE，准确命中 2,703.36 万行，前台 96,575 行/秒。语句 P99 1,145 ms，100 行的 `new_order` 与 1,000 行的 `order_line` 分别为 377 ms 和 1,273 ms。前台 WAL append 3.16 GB、Index SST append 3.30 GB、Delta SST append 117 MB。Index CF 使用 64 MiB buffer，前台记录了 1 条 Index immutable stop，`STALL_MICROS` 为 1.74 秒。 [阶段原始日志](../bench_logs/delta-load-study-20261119/delete/bench.log) · [引擎归因](../bench_logs/delta-load-study-20261119/delete/engine-summary.json)

独立 merge 以 19.93 秒消费 5,406.72 万条原始记录与删除事件。含前台、排空、消费和关闭耗时 342.08 秒。预置 91.08 秒、oracle 81.10 秒和重开 1.69 秒单独记录。逐语句核对命中 TID，DELETE 后和消费后分别做独立 digest 校验。重开后 Index 和 Delta 可见行均为 0，CUDesc digest 和所有文件校验和验证通过。 [耐久结果](../bench_logs/delta-load-study-20261119/delete/bench.log)

| 指标 | `new_order` | `order_line` |
| --- | ---: | ---: |
| 每行 Index Delete + Delta Put + 发布的累计事务时间 | 88.29% | 91.98% |
| 引擎 `write_thread_wait_nanos`，与发布阶段重叠 | 84.16% | 86.25% |
| Delta 查找及迭代器销毁 | 9.30% | 7.39% |
| 索引范围查找 | 0.57% | 0.27% |
| 当前线程 WAL 执行时间 | 0.13% | 0.12% |

阶段按 3,072 条语句采样，WAL 和写队列计数来自调用线程的 PerfContext，跨线程代写的 CPU 工作量单凭该计数无法计齐。合计每个已采样影响行约 11.9 次底层子迭代器 seek，1,689,600 行共 8,566 次引擎块读。平均进程 CPU 用 12.28 核，约 4,200 万次上下文切换。CPU 采样有 38.8% 的 cycles 经过 `CompleteParallelMemTableWriter`，29.98% 经过逐行 `ReadRow`。最后几个请求还出现 ext4 journal 等待，设备 flush 达约 200 次/秒，采样无法区分这些同步操作的文件来源。 [汇总数据](../bench_logs/delta-load-study-20261119/delete/summary.json) · [CPU 调用栈](../bench_logs/delta-load-study-20261119/delete/perf-inclusive.txt) · [线程等待采样](../bench_logs/delta-load-study-20261119/delete/waits.jsonl) · [设备采样](../bench_logs/delta-load-study-20261119/delete/iostat.log)

### Index 配置对照

使用固定 64 线程、576 万行和同一二进制，保持 Index 目标 SST 1 MiB、两代 buffer 和原后台作业数。两个对照分别只切换 Index buffer 或 arena block 这个显式参数。各跑一次，前台均约 40 秒，均通过重开校验。这组数据用于归因，长跑表现仍需同配置重复配对验证。

| 指标 | 8 MiB buffer / 1 MiB arena | 64 MiB buffer / 1 MiB arena | 8 MiB buffer / 128 KiB arena |
| --- | ---: | ---: | ---: |
| 前台秒数 | 44.31 | 38.43 | 41.01 |
| 前台行/秒 | 129,996 | 149,891 | 140,465 |
| 含排空关闭行/秒 | 115,070 | 135,158 | 119,504 |
| 事务 P99 | 661 ms | 475 ms | 487 ms |
| Index flush / 小于 4,096 条 | 68 / 25 | 5 / 0 | 43 / 0 |
| `STALL_MICROS` | 2.10 s | 0 | 0 |
| 前台完整 Index compaction 输出 | 973 MB | 120 MB | 747 MB |
| 排空后总引擎 append | 3.634 GB | 2.337 GB | 3.690 GB |

在 8 MiB 不变时，缩小 arena 消除了 25 次小 flush，前台吞吐提升 8.0%，P99 降低 26.3%，支持分片浪费推动早 flush 的解释。同一轮的 Delta append 从 0.91 GB 增到 1.12 GB，总 append 增加 1.5%。这说明评价存储降压要看排空后的各 CF 与 WAL 合计。扩大 buffer 则在这轮同时改善了吞吐和总 append，说明 8 MiB 长跑的 Index 停顿与重写量受配置显著影响。 [默认日志](../bench_logs/delta-load-study-20261119/index-8m/bench.log) · [64 MiB 日志](../bench_logs/delta-load-study-20261119/index-64m/bench.log) · [128 KiB arena 日志](../bench_logs/delta-load-study-20261119/index-arena128k/bench.log)

### 设计方向

#### 按记录数选择 WriteGroup 的 MemTable 安装方式

上层每次 `FlushWriteBufferToDB()` 仍同步返回，DB 继续按现有规则聚 `WriteGroup`、分配序号和写 WAL。已经进同一组且每个 batch 很小的请求，由组 leader 在现有串行 `InsertInto` 路径一次装入；只做完成通知，省去每个 follower 的 parallel apply 唤醒和最后一次 barrier。大 Delta 批、或目标 MemTable 安装工作量足够大时，走现有并行路径。入口是组 leader 已经计算的 `total_count`、总字节数和 batch 个数。首版可用固定上限做分桶对照，测到临界点后再按近期队列长度和组内安装时间调节。一个混合组按总工作量选择一次执行方式，保留成员和原顺序。 [组内序号分配和并行选择](../db/db_impl/db_impl_write.cc#L419) · [并行 apply 和发布](../db/db_impl/db_impl_write.cc#L544) · [follower 通知](../db/write_thread.cc#L624)

同一组复用原始 WAL 记录、pre-release CSN/LSN 回调、publish sequence 和 prepared WAL 保留规则。验证覆盖单写队列与双写队列、包含有数据和只有 prepare/commit marker 的组、MemTable 切换和 WAL、回调、MemTable 错误注入，逐项核对返回状态与重放结果。直接对照每千行的 `AwaitState` 时间、上下文切换次数、每组 follower 唤醒次数、事务 P99、前台 rows/s 和排空后 WAL/SST bytes。入库/删除分别测，加入 bitmap DELETE 以及大小批混合验证调度退化。这个方案的预期收益在发布等待与 CPU。

#### 给高并发 Index MemTable 按需发放 arena 分片空间

给会进入并行写的 Index MemTable 从小块开始发放分片空间，分片持续吃完小块后再增长，尺寸上限受该代 MemTable 总预算与实测活跃分片数约束。长尾分片持有的空闲空间维持上限，避免少量记录占掉大量分配额度。继续按物理已分配空间触发硬限制。每代在密封时记录已分配/使用字节、最大分片数和触发原因，检验减少的 flush 能否转化为减少的 L0 文件、下层重写、全库 stall 与 P99。小块的中央 arena 补充次数与锁竞争是主要代价，原型应按实际使用率增长容量。优先用于 8 MiB 级紧预算组、或在实际配置下也证实存在小 flush 的场景。旧格式和 WAL 兼容性沿用原路径。 [ConcurrentArena 分片发放](../memory/concurrent_arena.h#L129) · [当前单分片上限](../memory/concurrent_arena.cc#L20)

参考配置下若仍有大规模的 Index L0→L1 改写，先在文件元数据上做离线收益评估。用真实比较器的有序键区间估计哪些新键能落入不重叠的 Index run，以及分割后减少的 L1 重叠字节。只有净收益大且读放大达标才试有限分片的常规 SST 输出，重叠区间沿用普通 compaction，互不重叠的输出复用 trivial move。发布仍走原生 VersionEdit，分片数受 L0 读扇出和文件数限制。长事务、reinsert 和 range tombstone 继续参与原来的重叠与 clean-cut 判断。 [trivial move 的现有约束](../db/compaction/compaction.cc#L440)

#### 对主键全版本检查做文件级否定路由

只对比较器和上下界能证明为单个用户键的 `AllVersions` 请求启用，在已捕获 `Version` 中按键范围先筛文件，再用经过校验的 whole-key filter 排除不含这个用户键的 SST。将重叠 L0 文件的 filter 分桶后在一个紧凑目录中求候选集合，目标是在构造 BlockBasedTableIterator 前就排掉多数文件。该目录放在 `Version` 内并限内存预算，构建走慢路径，热读只查路径。L1 及以上可以复用已有的层内有序范围。可变/immutable MemTable 仍走实时检查，无法证明比较器兼容、存在 range tombstone、目录缺失或文件元数据不完整时保留原生迭代器。所有阳性均执行原 `AllVersions` 可见性判断，允许返回活跃 XID，以及同键旧版本、删除后重插等历史。读取固定在原 `SuperVersion` 和 reader lease 下。验收指标为每次唯一性检查实例化的子迭代器数、block-cache lookup、CPU/行和命中主键场景 P99。 [已捕获读视图的现有越界判断](../db/db_impl/db_impl.cc#L1919) · [AllVersions 延迟建立迭代器](../utilities/transactions/gaussdb/utils/all_versions_iterator_impl.cc#L66)

同样的思路可以用于 DELETE 的 Delta 读，但目标换成一次 `Seek` 选出该 CU 可能使用的 SST。用文件级 CU 目录在 `Version` 内维护保守的 `(relation, CU) → sources`，同一 CU 的高频请求复用候选来源，各迭代器仍读取各自原来的读视图。对 `prefix_same_as_start` 只收窄到已验证的 CU 边界，`Next` 可看到该边界内更大的 offset，换 CU 时重选。始终包含可变 MemTable、consume 来源和旧格式/不完整目录文件。等发布等待降下来、每行约 12 次 child seek 仍构成压力时，再用配对结果决定是否实现。 [现有 SST 内目录 seek](../table/block_based/block_based_table_reader.cc#L1183) · [现有 L0 候选构造](../db/version_set.cc#L2578)

### 验证和优先级

先做 WriteGroup 安装策略的最小原型。用同一输入、相同配置和固定 64 线程，交替重复对照至少两轮，比较前台 rows/s、语句/事务 P99、CPU/行和上下文切换/千行。增加单线程、小事务/大 CU 批混合、bitmap DELETE 和高竞争同键对照。回收与 I/O 的对比延伸到相同的后台 drain 边界，同时记录 WAL、Index flush/compaction、Delta DATA/consume、MANIFEST 和实际磁盘写入。验收需通过快照、prepare/commit/rollback、reinsert、reader lease、旧 SST 以及 WAL/manifest 注入故障与恢复测试。方案需要在代表性负载上显示稳定收益，已有路径的吞吐和 P99 不应出现明确超过 3% 的退化。

若小批应用策略消化了主要队列等待，依据剩余 CPU 判定先做 Index 否定路由还是 Delta CU 路由。若 DELETE 尾部同步等待仍高，先按文件类型统计 `fsync` 次数和耗时，定位 CSNLOG SLRU、WAL、SST、MANIFEST 各自占比。若确认是 CSNLOG 的前台脏页逐次同步，候选方案是按 segment 提前写出冷页，将同一 segment 的同步合并。沿用 checkpoint 和恢复规则，校验页代际，只有已同步且代际一致才释放可回收 slot，保留原同步驱逐路径处理压力和错误。 [CSNLOG 现有同步驱逐](../utilities/transactions/csnlog/slru.cc#L665)

当前入库长跑在排空后只留下 0.37 MB 的同层 Vacuum 输出，已经确认较大的开销在 Index 重写、WAL 以及共用发布路径。该轮证据不足以支持继续为这两个前台负载优化 Extent Pack 或扩大 consume 配对改动。

## 64 并发原生接口回放与版本对照

### 负载与口径

从 `gaussdb-read-reference/test/` 的 `gen_data.py`、`gen_workload.py` 和 `gen_workload_delete.py` 取得负载形状，保存为 RocksDB 原生调用数据。计时回放持有已经生成的 key 和不透明 value，直接调用 `BeginTransaction`、`Get`、`GetIterator/Seek/Next`、`PutUnlock`、`Delete`、`FlushWriteBufferToDB`、`Prepare`、`CommitWithCsn`。Index 和 CUDesc 照常调用，指标只报告 Delta CF。使用 RocksDB 的 native WAL 和 MANIFEST。计时段没有 SQL 解析、谓词计算、行值编解码或结果校验。

只有 setup、insert、delete 三类前台负载，各用 64 个工作线程。setup 按脚本先批量导入、再构建主键索引。源负载为 64 客户端、每客户端 8 批、每批 200 个订单、7 个 warehouse。打开 4 个本地 DB bucket，Delta memtable 为 256 MiB，其他 CF 为 64 MiB，各 CF 的 SST 目标大小为 64 MiB，使用共享 6 GiB HyperClockCache。Delta 生命周期选项将 max/min write buffers 调整为 3/2。 [原脚本和参数摘要](../bench_logs/gaussdb-test-delta-20261119/profile.json) · [引擎构建](../bench_logs/gaussdb-test-delta-20261119/engine-source.txt) · [原生回放与后台触发](../bench_logs/gaussdb-test-delta-20261119/make-automerge.py) · [复现脚本](../bench_logs/gaussdb-test-delta-20261119/reproduce-native.sh)

后台 worker 在这三类负载期间运行。写入侧等待 CU 关闭、事务提交以及三秒入队延迟。已落 CU 的变更累计 1,000 条后触发更新合并。触发后直接扫描 Delta 事件、更新不透明 CUDesc，再对原 key 做 `TxnDelete`。后台操作计入发生时的阶段。采用一个本地后台 worker 和 25 ms 空闲轮询，生产 worker 数、调度和物理路由需要部署环境的轨迹才能校准。 [参考自动合并路径](/home/cky/gaussdb-read-reference/access/cstore/cstore_htap_buffer_automerge.cpp#L156)

读取调用用原事件涉及的 relation 和 TID、已知的索引前缀及 CU 边界构造。批量删除使用逐行 Delta 事件形状。无主键的 `history` 保留每个 CU 的原生前缀遍历，所返回的 value 不做解释。捕获文件末尾少 74 个无写入的 history 事务，保留了全部 2,457,600 个入库窗口 Delta Put 和 2,407,179 个删除窗口 Delta Put。带行更新或删除事件的调用按原客户端归并到工作线程，批量插入和无写的调用按 XID 分配，原事务边界保留。64 线程重放的交错与源捕获不同。

通过固定执行量控制时长。setup 在共享 CF 内按不同数据库 key 前缀复制输入，分批导入并在全部导入后建主键。insert 在其中部分命名空间回放完整事务。delete 在原命名空间对每个工作队列的完整轨迹做固定数量的等距抽取，保留队列顺序和事务内调用。直接截每队列前 1,024 条在一次预跑中漏掉全部 history 调用，delete 只用了 1.588 秒。这次预跑用于确认如何缩量。 [前缀抽样预跑](../bench_logs/gaussdb-test-delta-20261119/scaled-v6-summary.jsonl)

扩容、筛选和读取轨迹均在计时前完成。阶段按事务正常完成结束。

### 实测

保留版引擎在 14 倍和 7 倍 setup 都出现了 `VersionBuilder` 后台错误。7 倍回放已完成 58.581 秒批量导入，随后在主键构建期间被错误打断。两次均为 Delta L0→L0 归并选择同一 epoch 的部分 SST，输出区间覆盖了该 epoch 仍留在 L0 的文件。输出沿用最早输入的 epoch，VersionBuilder 的一致性检查拒绝安装结果。临时诊断构建只对启用 Delta 局部生命周期的 CF 跳过 L0→L0 fallback，保留自动 flush、普通 L0 向下层的 compaction 及一致性检查。 [14 倍原构建错误](../bench_logs/gaussdb-test-delta-20261119/scaled-v3-l0-error.log) · [7 倍原构建错误](../bench_logs/gaussdb-test-delta-20261119/scaled-v4-l0-error.log) · [诊断构建差异](../bench_logs/gaussdb-test-delta-20261119/diagnostic-epoch-guard.patch)

诊断构建采用 6 份 setup、3 份 insert 和每线程固定 2,304 个 delete 事务。三个阶段均完成全部预定调用，时长均在 30–120 秒内。setup 的批量导入和主键构建分别为 63.55 秒和 19.50 秒。delete 包含 12,258 个 history 事务。

| 阶段 | 实测秒数 | 前台事务或批次 | 前台 Delta Put | 后台 Delta TxnDelete | Delta flush 输出 | Delta compaction 输入 / 输出 |
|---|---:|---:|---:|---:|---:|---:|
| setup | 83.05 | 768 | 21,558,786 | 8,520,000 | 2.19 GiB | 0.26 / 0.26 GiB |
| insert | 67.03 | 3,691,008 | 7,372,800 | 17,948,446 | 0.64 GiB | 2.26 / 2.26 GiB |
| delete | 50.61 | 147,456 | 283,234 | 1,280,146 | 0.14 GiB | 0.61 / 0.61 GiB |

- **setup** 的主要压力是批量写入和 flush 跟不上突发入库。Delta 输出 81 个 flush SST，四个 bucket 在 setup 期间共记录 8 次 Delta immutable memtable 达上限的写停顿。全进程中共享 WriteThread 等待栈占 16.8% 采样 CPU cycles。该等待涉及多个 CF，Delta 的停顿由其独立日志确认。
- **insert** 的主要 Delta SST 成本是背景重写。阶段内 compaction 输出是 flush 输出的 3.56 倍，同时后台完成了 1,795 万次 Delta TxnDelete。这个比率描述发生在本阶段的输出，含上阶段留下的文件和回收积压。CPU 采样有 65.3% 的叶符号未解析，因此无法将整个 insert 阶段的吞吐限制归到某个 CF 或函数。
- **delete** 的主要 CPU 路径是 Delta 多路迭代和逐版本处理。Delta Fetch 栈占 95.8% 采样 CPU cycles，单独的堆下沉占 14.3%，memcmp 占 10.5%，DBIter 寻找下一条用户记录占 9.0%。CSNLOG 查询的包含栈占 5.0%。这轮应优先减少扫描中的合并与比较工作。相比之下，另一个更长、数据布局不同的诊断运行显示了 CSNLOG 锁的高占比，因此可见性优化优先级应随文件布局和扫描行为复核。

[完整日志](../bench_logs/gaussdb-test-delta-20261119/scaled-v8-replay.log) · [阶段数据](../bench_logs/gaussdb-test-delta-20261119/scaled-v8-summary.jsonl) · [CPU 采样](../bench_logs/gaussdb-test-delta-20261119/scaled-v8-cpu.jsonl) · [采样工具](../bench_logs/gaussdb-test-delta-20261119/native-window-profile.py)

SST 刷写字节来自已完成的 Delta SST 输出，按完成时落入阶段。compaction input 是引擎选中的文件字节，compaction output 是实际 SST 大小。WAL 与 MANIFEST 按 RocksDB 原生路径工作，其中 WAL 为各 CF 共享，表格仅统计 Delta SST，阶段结束仍可能有未处理的后台写入。

### 优化方向

1. 让 Delta L0→L0 picker 按输出 epoch 做范围闭合。选择候选后，按输出将继承的最小 epoch 检查留在 L0 的同 epoch 文件。如果将覆盖它们，扩展输入直到闭合，或者拆分输出范围。如果输入冲突或超过字节预算，回退到普通 L0 向下层归并。保持 VersionBuilder 一致性检查，回归覆盖同一次 flush 分裂出的多个 DATA SST 和跨 epoch 归并。
2. 为 Delta 前向扫描增加连续有序段快路径。已有数据目录提供 block 边界。当前子迭代器的数据段严格早于其他子迭代器和 tombstone 的下界时，让该子迭代器连续推进，仅在段尾维护合并堆。相交范围沿用逐条合并，DBIter 继续按原有快照判断各版本。用每百万次 Next 的 heap 更新次数和取值 CPU 验证。 [合并迭代器](../table/merging_iterator.cc#L389)
3. 给 Delta 迭代器一个有界的 CSN 终态区间目录。在正式事务提交发布后按页或连续引擎 sequence 区间发布不可变终态摘要，迭代器按页 pin 后在本地比较 `CSN < snapshot`。事务自己的写入仍优先处理，提交中、缺失区间、旧快照和 epoch 不匹配走原始 CSNLOG。现有回调内的终态缓存按 sequence 取模且只在一个读回调内复用。共享目录针对高并发扫描反复落回 SLRU 读锁的成本，先用每百万 `Next()` 的加锁次数和 delete 吞吐验证效果。 [现有回调](../utilities/transactions/gaussdb/callback.cc#L24) · [SLRU 取锁](../utilities/transactions/csnlog/slru.cc#L472)
4. 对已经切出 CU 边界的 Delta flush 试验有界并行构建。让独立的 CU 窗口分别压缩成 SST，先汇总所有子窗口的 consume 保留判定，再通过一次原有 VersionEdit 安装整批输出。先比较 immutable 等待时间、单位 DATA 字节压缩 CPU 以及各 bucket 的写停顿，再判断是否值得改变 flush 执行方式。 [现有 CU 窗口构建](../db/flush_job.cc#L1081)

### 复现

从仓库根目录运行，输出目录需为空。临时静态库是保留版归档加上上面链接的单行诊断保护，校验和记录在证据目录。基础捕获轨迹保存在本机 `/tmp/gaussdb-test-delta-20261119/captured`。以下命令重复相同的固定规模并校验三段时长。 [诊断库校验和](../bench_logs/gaussdb-test-delta-20261119/diagnostic-epoch-guard.sha256) · [捕获轨迹校验和](../bench_logs/gaussdb-test-delta-20261119/native-fixture.sha256)

```bash
study=/tmp/gaussdb-test-delta-20261119
evidence=bench_logs/gaussdb-test-delta-20261119
output="$(mktemp -d /tmp/gaussdb-delta-replay.XXXXXX)"
ROCKSDB_ARCHIVE="$study/epoch-guard/librocksdb.a" \
  bash "$evidence/reproduce-native.sh" "$study/captured" "$output" 6 3 2304
python3 "$evidence/scaled-summary.py" "$output/native-replay.log"
python3 "$evidence/native-window-profile.py" "$output/native-replay.log" "$output/native.perf"
```

### 相同固定执行量的 GDCT 与普通 LSM 对照

GDCT 采用本地 port/delta 的 e048d5d，启用该版本默认的 GDCT 和 Delta L0 分区。普通 LSM 对照使用同一二进制，在 Delta CF 关闭这两项，继续通过相同的 GaussDB 事务接口回放。纯上游 RocksDB 的接口不足以执行同一份 GaussDB 轨迹。两个对照的 memtable 均是端口自身的 SkipListFactory，当前诊断版的 Delta 使用专用 CU memtable。所有版本保持同一 KVPack comparator、6 GiB 共享 HyperClockCache、64 并发、256 MiB Delta memtable、3/2 write buffers、64 MiB SST 目标、LZ4HC、相同原生 WAL 和同一张操作轨迹。保留各引擎正常的自动维护和相同的上层 merge 触发模型。

| 指标 | 当前诊断版 | GDCT | 普通 LSM |
|---|---:|---:|---:|
| setup 耗时 | 83.05 秒 | 135.28 秒 | 115.91 秒 |
| insert 耗时 | 67.03 秒 | 107.13 秒 | 101.37 秒 |
| delete 耗时 | 50.61 秒 | 405.53 秒 | 435.73 秒 |
| 三段合计 | 200.69 秒 | 647.94 秒 | 653.01 秒 |
| 三段 Delta flush + compaction SST 输出 | 6.10 GiB | 7.13 GiB | 8.16 GiB |

| 阶段 Delta SST 输出（flush / compaction） | 当前诊断版 | GDCT | 普通 LSM |
|---|---:|---:|---:|
| setup | 2.19 / 0.26 GiB | 2.51 / 1.21 GiB | 2.43 / 2.43 GiB |
| insert | 0.64 / 2.26 GiB | 0.36 / 2.33 GiB | 0.46 / 2.08 GiB |
| delete | 0.14 / 0.61 GiB | 0.00 / 0.72 GiB | 0.00 / 0.77 GiB |

三个版本完成了完全相同的前台调用。当前诊断版的 setup、insert、delete 吞吐分别为 GDCT 的 1.63、1.60、8.01 倍，为普通 LSM 的 1.40、1.51、8.61 倍。delete 的 CSNLOG 查询栈占采样 CPU cycles 的比例依次为 5.0%、92.7%、93.4%。port/delta 两个模式主要耗在同一事务可见性查询链路。当前版还有 Delta 读迭代器和文件布局变化，单轮对照只能定位主要差距，归因到某个优化需要单独消融。

GDCT 比普通 LSM 的累计 Delta SST 输出少 12.6%，三段合计耗时接近。当前诊断版累计 Delta SST 输出比 GDCT 少 14.5%，比普通 LSM 少 25.2%。当前 insert 窗口的输出高于这两个对照。各阶段上层 merge 的时间分布不同，三段合计 TxnDelete 数均约 2,775 万。SST 输出按完成的文件事件交叉核对，保留与前台阶段相同的观测边界。

port/delta 中的提交 1fd5288 已在 Delta 的相关 L0→L0 picker 路径加入同 epoch 范围闭合。本次未修改的两种端口配置均完成，当前版的对照数字依赖临时诊断保护。 [port/delta 范围闭合实现](/tmp/gaussdb-test-delta-20261119/port-delta-src/db/compaction/compaction_picker_level.cc#L570)

[GDCT 日志](../bench_logs/gaussdb-test-delta-20261119/compare-port-gdct-replay.log) · [普通 LSM 日志](../bench_logs/gaussdb-test-delta-20261119/compare-port-native-lsm-replay.log) · [GDCT CPU 采样](../bench_logs/gaussdb-test-delta-20261119/compare-port-gdct-cpu.jsonl) · [普通 LSM CPU 采样](../bench_logs/gaussdb-test-delta-20261119/compare-port-native-lsm-cpu.jsonl) · [对照源码和构建摘要](../bench_logs/gaussdb-test-delta-20261119/compare-port-release-source.txt)

按固定执行量对照。慢版本的阶段可以超过 120 秒，以保持比较对象的命令和逻辑写入量相同。当前列保留上一轮临时 L0→L0 保护，两个对照采用未修改的 port/delta 引擎。不同版本的 SST 布局、上层 merge 完成量和未排空后台文件仍可能不同。 [对照复现脚本](../bench_logs/gaussdb-test-delta-20261119/reproduce-port-comparison.sh) · [回放适配](../bench_logs/gaussdb-test-delta-20261119/prepare-port-replay.py)

### 三项结构优化后的回放

当前工作区启用了 Delta L0 按 epoch 的 run 迭代器、DATA SST 元数据晋升、有界 CU 并行 flush，以及 Delta 扫描线程的终态 CSN 复用。使用原 L0→L0 路径和一致性检查。测试使用同一捕获轨迹、64 个工作线程、6 份 setup、3 份 insert、每线程 2,304 个 delete，Delta memtable 为 256 MiB，SST 目标为 64 MiB。三份对照使用上节的历史结果。普通 LSM 为 port/delta 关闭 GDCT 和 Delta L0 分区的配置。 [当前回放](../bench_logs/gaussdb-test-delta-20261119/structure-complete-replay.log) · [诊断版](../bench_logs/gaussdb-test-delta-20261119/scaled-v8-summary.jsonl) · [GDCT](../bench_logs/gaussdb-test-delta-20261119/compare-port-gdct-summary.jsonl) · [普通 LSM](../bench_logs/gaussdb-test-delta-20261119/compare-port-native-lsm-summary.jsonl)

| 版本 | setup 秒 | insert 秒 | delete 秒 | 合计秒 | Delta compaction SST 写入 GiB | Delta SST 总输出 GiB |
|---|---:|---:|---:|---:|---:|---:|
| 当前 | 65.23 | 58.55 | 47.99 | 171.77 | 0.76 | 3.68 |
| 诊断版 | 83.05 | 67.03 | 50.61 | 200.69 | 3.13 | 6.10 |
| GDCT | 135.28 | 107.13 | 405.53 | 647.94 | 4.26 | 7.13 |
| 普通 LSM | 115.91 | 101.37 | 435.73 | 653.01 | 5.27 | 8.16 |

- 相对诊断版，setup、insert、delete 分别缩短 21.5%、12.6%、5.2%，合计缩短 14.4%。Delta SST 总输出减少 39.6%，其中 compaction 写入减少 75.7%。当前版在 setup 通过 MANIFEST 晋升 59 个 SST，合计 1.54 GiB。setup 和 insert 阶段内完成的 compaction SST 输出为 0，delete 阶段完成 0.76 GiB 重写。当前版与诊断版全程均完成约 2,775 万次后台 Delta TxnDelete。SST 统计截至各前台阶段结束，后台作业可跨阶段完成，仍可能留有未处理的重写。 [阶段计数](../bench_logs/gaussdb-test-delta-20261119/structure-complete-summary.jsonl) · [SST 事件核对](../bench_logs/gaussdb-test-delta-20261119/structure-complete-sst-events.jsonl)
- Setup 的 9 个有产出的 Delta flush 作业均观察到多个构建线程。Delta flush 作业中位耗时从 6.63 秒降到 3.20 秒。触及 immutable memtable 上限的停写事件在两轮均为 8 次，日志只记录事件次数。 [当前 flush 和晋升统计](../bench_logs/gaussdb-test-delta-20261119/structure-complete-audit.jsonl) · [诊断版 flush 统计](../bench_logs/gaussdb-test-delta-20261119/structure-diagnostic-audit.jsonl)
- 在启用结构优化、尚未跨 Delta 迭代器复用终态 CSN 的试跑中，delete 用时 360.74 秒，88.75% 的 CPU cycles 栈经过 CSNLOG。当前版重新读取权威终态时会填充线程本地缓存，后续迭代器以当前快照比较同一终态。当前 delete 对应 CSNLOG 栈比例为 1.86%，诊断版为 4.98%。同一固定执行量下，当前 delete 的归并堆下沉采样 cycles 相对诊断版约少 10.5%。这组结果比较完整版本，run 迭代器的独立收益仍需消融。 [未复用终态的试跑](../bench_logs/gaussdb-test-delta-20261119/structure-promotion-without-csn-replay.log) · [该试跑采样](../bench_logs/gaussdb-test-delta-20261119/structure-promotion-without-csn-cpu.jsonl) · [当前采样](../bench_logs/gaussdb-test-delta-20261119/structure-complete-cpu.jsonl)
- 244 项相关 CTest 通过，覆盖同 epoch L0 闭合、晋升选择、并行 flush 安装、双向扫描、快照、重新打开，以及不同快照使用相同终态。64 并发回放完成三个阶段，未出现一致性错误。 [CTest 日志](../bench_logs/gaussdb-test-delta-20261119/structure-complete-ctest.log)

从仓库根目录复现当前版，`retained-build` 是现有的 Release CMake 构建目录。 [捕获轨迹校验和](../bench_logs/gaussdb-test-delta-20261119/native-fixture.sha256) · [本次二进制校验和](../bench_logs/gaussdb-test-delta-20261119/structure-complete-build.sha256)

```bash
study=/tmp/gaussdb-test-delta-20261119
evidence=bench_logs/gaussdb-test-delta-20261119
build=/tmp/delta-vacuum-20261118/retained-build
output="$(mktemp -d /tmp/gaussdb-delta-structure.XXXXXX)"
cmake --build "$build" --target rocksdb --parallel 14
ROCKSDB_ARCHIVE="$build/librocksdb.a" GAUSSDB_RECORD_PERF=1 \
  bash "$evidence/reproduce-native.sh" "$study/captured" "$output" 6 3 2304
python3 "$evidence/scaled-summary.py" "$output/native-replay.log"
python3 "$evidence/structure-audit.py" "$output/db/primary" "$output/native-replay.log"
python3 "$evidence/native-window-profile.py" "$output/native-replay.log" "$output/native.perf"
```

## CU 读写优化配对回放与验证

使用同一 GaussDB 捕获轨迹做纯 RocksDB 回放。64 线程，6 份 setup、3 份 insert、每线程 2,304 个 delete，Delta memtable 256 MiB，各 CF 的 SST 目标 64 MiB。测试器记录 Delta 迭代返回条数，并用硬链接留存 Delta SST。setup、insert、delete 分别耗时 55.77、56.81、49.73 秒。这些耗时用于确认负载规模。 [回放日志](../bench_logs/gaussdb-test-delta-20261119/cu-overlap-replay.log) · [基线结果](#64-并发原生接口回放与版本对照)

### 前台读取

| 阶段和查找范围 | 调用数 | 返回 0 或 1 条 | 返回记录总数 | 结束时落在请求前缀之外 |
|---|---:|---:|---:|---:|
| insert，20 字节 TID | 3,379,200 | 25.41% | 177,013,670 | 99.81% |
| delete，20 字节 TID | 135,010 | 88.81% | 13,968,025 | 99.20% |
| delete，16 字节 CU | 73,548 | 50.96% | 165,164,064 | 0% |

delete 的整 CU 历史扫描占该阶段返回记录数的 92.20%，有结果时平均返回 4,567 条。这部分来自回放中的 12,258 个 history 事务，每次访问同一组 6 个 CU。越界计数表示退出读取循环时，引擎已经定位到请求前缀之外的一条可见记录。块 I/O 需要独立计量。 [回放计数](../bench_logs/gaussdb-test-delta-20261119/cu-overlap-replay.log)

GaussDB 的 TID 路径经 DeltaPointMvccScanBegin 进入 KVStoreScan::InitTxnScan 的 prefix 重载。MultiDBCursor 设置 prefix_same_as_start，再在 Seek 和 Next 后检查调用方的完整前缀。Delta CF 的 16 字节 extractor 只能限制到 CU。20 字节窗口可用于内部路由。只要调用者继续请求合法结果，迭代器仍需打开后续窗口。Seek 若遇空 TID，也必须返回原语义要求的下一条合法记录。insert 中 74.59% 的 TID 查找返回多条，应按完整 TID 历史设计。

整 CU 可以先做 Version 内的只读路由计划。用各 run 的 DATA block fence 和 consume 目录划分键段。一个键段只有一个 DATA 来源、且证明不存在更早的竞争项时，直接顺扫该来源，段边界回到通用归并。事务自身写入、未决提交和未知文件格式继续走现有校验。路由计划缓存源和边界，可见性仍按每个 reader 的 CSN、xmin 和事务状态判定。先测单源段覆盖的记录比例、逐条堆归并次数、consume 页解码量，再成对比较 Delta CPU/记录和前台耗时。 [现有 L0 路由入口](../db/version_set.cc#L2642) · [当前逐条归并](../table/merging_iterator.cc#L386)

### 后台 DATA 重写

历史测试 db-1 的 job 71 从 L0 下沉到 L4。8 个 L0 SST 共 319,512,238 字节，17 个 L4 SST 共 496,157,706 字节。输入和输出各 11,881,141 条记录，输出 816,837,338 字节，历时 34.08 秒。历史 MANIFEST 证明 flush job 65 生成的混合 SST #67 范围覆盖了全部 17 个 L4 文件。其中 7 个 L4 文件、合计 230,392,890 字节，与其余 7 个纯 DATA L0 SST 的范围均不相交。#67 的 6,481,120 条记录中有 5,286,233 条内部删除项。按 sequence 下限从存留输出归到 #67 的 DATA 值为 1,134,866 条，少于它的 1,194,887 条非删除项，历史混合输入的精确 DATA CU 集合仍有缺口。 [历史作业和 MANIFEST 范围统计](../bench_logs/gaussdb-test-delta-20261119/cu-overlap-layout.log) · [存留输出的序列号检查](../bench_logs/gaussdb-test-delta-20261119/cu-overlap-historical-output.tsv)

本轮未重现该作业。关闭后的 MANIFEST 共 62 个 Delta L0 文件和 52 个 L4 文件。走 native 目录读取 DATA block 和 consume 页，必要时解码跨 CU 的块，按完整 CU 身份判断两层相交。全桶 1,481,408,935 字节 L4 DATA block 中，58.07% 只与 L0 consume 有共同 CU，8.47% 两条通道都无共同 CU。单看 db-1，551,975,232 字节的 L4 DATA block 中，22.72% 与两条通道都无共同 CU。字节包括 block trailer。实际抵消仍取决于 offset、event、sequence 和快照，普通 L4 还要求文件键范围有序且无交叠。 [物理统计](../bench_logs/gaussdb-test-delta-20261119/cu-overlap-layout.log) · [SST 读取工具](../bench_logs/gaussdb-test-delta-20261119/cu-overlap-blocks.cc)

改动前，事件和 offset 交错会使 `OrderDeltaConsumeSpans` 将整个 flush 退回同一个迭代器。诊断目标是将兼容处理缩到冲突 CU，保留其余 CU 的编码路径并通过一个 VersionEdit 发布。配对回放据此比较混合 SST 数、Delta SST 写入字节和 L0 停写。 [flush 分路条件](../db/flush_job.cc#L1048) · [span 排序约束](../db/delta_consume_projection.h#L251)

### 复现

需要历史 db-1 的 LOG、MANIFEST 和存留 SST，以及原捕获轨迹。后台调度随回放变化。 [诊断补丁](../bench_logs/gaussdb-test-delta-20261119/cu-overlap-replay.patch) · [复现脚本](../bench_logs/gaussdb-test-delta-20261119/reproduce-cu-overlap.sh)

```bash
base=/tmp/gaussdb-test-delta-20261119
ROCKSDB_ARCHIVE="$base/structure-complete-librocksdb.a" \
  bash bench_logs/gaussdb-test-delta-20261119/reproduce-cu-overlap.sh \
  "$base/captured" "$(mktemp -d /tmp/gaussdb-cu-study.XXXXXX)" \
  "$base/structure-replay-complete/db/primary/db-1/LOG"
```

### 六项优化实现

| 方向 | 实现与边界 |
|---|---|
| CU/TID 路由 | Delta 原生 L0 run 用完整 seek key 二分定位文件。目标 CU 落在文件间隙时跳过该 run。20 字节 TID 用于定位，`Next()` 仍可遍历同一 CU 的其余 offset。文件格式和前缀设置决定是否可以启用。 [L0 路由](../db/version_set.cc#L1820) |
| DATA 与 consume 区间匹配 | 用 DATA block 的上界和下一条 consume 键或待加载 consume 页的下界判断是否可以独立前进。区间重叠时逐键归并。 [SST 迭代器](../table/block_based/block_based_table_reader.cc#L695) |
| 事务清理压缩 | 同一 CU 内连续 offset 且 event 恒定或连续递增的清理调用暂存为有界 run。顺序、savepoint 和提交边界将 run 展开为原有 WriteBatch point delete，保留 WAL 格式和逐键保护。 [事务暂存](../utilities/transactions/gaussdb/gaussdb_txn.cc#L162) |
| CU 目录规划 flush 切分 | 用 memtable CU 目录的 DATA 字节量规划连续分片，串行或并行 worker 按相同边界扫描和构建 SST。CU 目录不可用时仍可通过扫描规划。 [flush 规划](../db/flush_job.cc#L1312) |
| flush 分路回退 | 夹杂多组历史的冲突 CU 生成独立 consume SST，其余 CU 继续编码为压缩 consume 页。DATA、压缩 consume 和兼容 consume 文件由同一个 VersionEdit 发布。 [flush 分路](../db/flush_job.cc#L1459) |
| CU 分段直读 | 在当前 DATA block 上界严格小于其余来源的最小键且无活跃范围墓碑时，直接从当前来源推进。在块边界或交叠处恢复堆归并。DBIter 仍逐键检查可见性。 [归并迭代器](../table/merging_iterator.cc#L386) |

### 64 并发配对回放

同一测试器、同一捕获轨迹和固定执行量。按旧版 1、候选 1、候选 2、旧版 2 的顺序执行，旧版为本轮改动之前的三项结构优化版。测试器在计时阶段直接调用 RocksDB 的全 DB 接口，自动 merge 与三个前台阶段并行。每轮 setup 768 个命令，insert 3,691,008 个命令，delete 147,456 个命令，其中 12,258 个含 history CU 扫描。每阶段都在 30–120 秒内。 [运行顺序](../bench_logs/gaussdb-test-delta-20261119/cu-path-pairs-run.log) · [回放轨迹校验和](../bench_logs/gaussdb-test-delta-20261119/native-fixture.sha256) · [二进制校验和](../bench_logs/gaussdb-test-delta-20261119/cu-path-pairs.sha256)

| 版本 | setup 秒 | insert 秒 | delete 秒 | 合计秒 | Delta flush GiB | Delta compaction 写入 GiB | Delta SST 总输出 GiB |
|---|---:|---:|---:|---:|---:|---:|---:|
| 旧版 1 | 60.58 | 62.63 | 44.67 | 167.87 | 2.91 | 0.75 | 3.67 |
| 候选 1 | 60.13 | 57.53 | 47.98 | 165.64 | 2.98 | 0.00 | 2.98 |
| 旧版 2 | 68.94 | 64.90 | 59.80 | 193.64 | 2.99 | 0.00 | 2.99 |
| 候选 2 | 63.65 | 58.59 | 46.20 | 168.44 | 2.95 | 0.00 | 2.95 |
| 诊断版，历史 | 83.05 | 67.03 | 50.61 | 200.69 | 2.97 | 3.13 | 6.10 |
| GDCT，历史 | 135.28 | 107.13 | 405.53 | 647.94 | 2.87 | 4.26 | 7.13 |
| 普通 LSM，历史 | 115.91 | 101.37 | 435.73 | 653.01 | 2.89 | 5.27 | 8.16 |

历史列使用相同规模的既有回放。普通 LSM 是 port/delta 关闭 GDCT 和 Delta L0 分区的配置。SST 字节以完成作业统计，含物理 DATA block、consume 页和表内元数据，与全盘写入、WAL 或 MANIFEST 写入各自计量。本轮未强制排空后台。 [历史配置和日志](#64-并发原生接口回放与版本对照) · [旧版 1](../bench_logs/gaussdb-test-delta-20261119/cu-path-baseline-1-summary.jsonl) · [候选 1](../bench_logs/gaussdb-test-delta-20261119/cu-path-candidate-1-summary.jsonl) · [旧版 2](../bench_logs/gaussdb-test-delta-20261119/cu-path-baseline-2-summary.jsonl) · [候选 2](../bench_logs/gaussdb-test-delta-20261119/cu-path-candidate-2-summary.jsonl)

- 两轮 insert 分别缩短 8.15% 和 9.71%，命令吞吐从 58.9k、56.9k/s 升到 64.2k、63.0k/s。setup 分别缩短 0.74% 和 7.68%，Delta immutable memtable 停写事件均为 8 次。四轮执行了约 2,775 万个后台 Delta `TxnDelete`，阶段间的完成分布有波动。 [旧版 1 flush 审计](../bench_logs/gaussdb-test-delta-20261119/cu-path-baseline-1-audit.jsonl) · [候选 1 flush 审计](../bench_logs/gaussdb-test-delta-20261119/cu-path-candidate-1-audit.jsonl) · [旧版 2 flush 审计](../bench_logs/gaussdb-test-delta-20261119/cu-path-baseline-2-audit.jsonl) · [候选 2 flush 审计](../bench_logs/gaussdb-test-delta-20261119/cu-path-candidate-2-audit.jsonl)
- 旧版每轮各生成一个混合 flush SST，大小分别为 70,332,036 和 64,146,625 字节。候选版分别对 5 和 2 个冲突 CU 分路，两轮共输出 226 个纯 DATA SST 和 17 个纯 consume SST，混合 flush SST 为 0。旧版 1 的混合 SST #66 进入 job 70，该作业读取 808,465,987 字节、写入 809,546,186 字节，输入和输出均为 11,666,537 条记录。旧版 2 和两轮候选版在观测窗口内均无重写。候选版的总 SST 输出分别减少 18.8% 和 1.3%，幅度随旧版是否发生重写而变。 [旧版 1 SST 事件](../bench_logs/gaussdb-test-delta-20261119/cu-path-baseline-1-events.jsonl) · [旧版 1 重写事件](../bench_logs/gaussdb-test-delta-20261119/cu-path-baseline-1-rewrite.log) · [候选 1 SST 事件](../bench_logs/gaussdb-test-delta-20261119/cu-path-candidate-1-events.jsonl) · [旧版 2 SST 事件](../bench_logs/gaussdb-test-delta-20261119/cu-path-baseline-2-events.jsonl) · [候选 2 SST 事件](../bench_logs/gaussdb-test-delta-20261119/cu-path-candidate-2-events.jsonl)
- insert 阶段在可解析的 Delta 读取栈上，估算 cycles 分别从 0.644、0.718 万亿降到 0.598、0.597 万亿。该阶段全进程估算 cycles 分别增加约 19% 和 15%，样本的大部分 leaf 符号无法解析。delete 耗时两轮分别变化 +7.42% 和 -22.73%，候选版的采样 cycles 约 97% 仍在 Delta 读取调用栈，归并堆下沉约 14%，`memcmp` 约 12%。当前测量支持 insert 和布局收益，完整 CU 扫描加速仍缺少稳定结果。六项优化在同一二进制中启用，此对照测量合并效果。 [旧版 1 CPU](../bench_logs/gaussdb-test-delta-20261119/cu-path-baseline-1-cpu.jsonl) · [候选 1 CPU](../bench_logs/gaussdb-test-delta-20261119/cu-path-candidate-1-cpu.jsonl) · [旧版 2 CPU](../bench_logs/gaussdb-test-delta-20261119/cu-path-baseline-2-cpu.jsonl) · [候选 2 CPU](../bench_logs/gaussdb-test-delta-20261119/cu-path-candidate-2-cpu.jsonl)

从仓库根目录运行配对脚本。脚本检查新旧测试器源码逐字节一致，使用留存的旧版二进制和当前 Release 静态库，并落盘同一套窗口统计和 CPU 采样。 [配对复现脚本](../bench_logs/gaussdb-test-delta-20261119/run-cu-path-pairs.sh) · [SST 事件汇总](../bench_logs/gaussdb-test-delta-20261119/cu-path-events.py)

```bash
cmake --build /tmp/delta-vacuum-20261118/retained-build --target rocksdb --parallel 14
bash bench_logs/gaussdb-test-delta-20261119/run-cu-path-pairs.sh
```

### 正确性验证

完整 CTest 的 12,076 个启用用例全部通过，58 个 Disabled 用例由 CTest 跳过，耗时 1,019.25 秒。定向用例覆盖 CU 间隙、TID 的后续 offset、双向迭代、consume 页边界、分路后旧快照与 reinsert、savepoint 回滚、带逐键校验的 WAL 恢复及重新打开。`git diff --check` 通过。 [完整 CTest](../bench_logs/gaussdb-test-delta-20261119/cu-path-full-ctest.log) · [定向用例](../memtable/delta_cu_rep_test.cc#L4648) · [定向日志](../bench_logs/gaussdb-test-delta-20261119/cu-path-focused.log)

```bash
cmake --build build-stage4-lifecycle-release -j32
ctest --test-dir build-stage4-lifecycle-release -j72 --output-on-failure
```

## Setup 优化方向

最新 64 并发候选第一轮的 setup 用时 60.13 秒，其中 COPY 对应的 RocksDB 调用用时 36.08 秒，导入后建主键用时 24.05 秒。第二轮的共用写入路径约占 66% 采样 CPU，flush 约占 10%，compaction 约占 1.4%。两轮 Index 分别触发 12 和 11 次停写，Delta 每轮触发 8 次。日志记录事件次数。停写累计时间还需独立测量。 [分段回放](../bench_logs/gaussdb-test-delta-20261119/cu-path-candidate-1-replay.log#L18) · [CPU 采样](../bench_logs/gaussdb-test-delta-20261119/cu-path-candidate-2-cpu.jsonl)

- **Delta COPY 优先复用已经解析的 CU 批次。** 在现有 `FlushWriteBufferToDB` 路径识别单 CU 内有序、无重复的纯 Put，复用确定子批次数时取得的记录边界，交给现有 CU 批量安装。保留 WAL 格式、sequence 分配和事务发布边界。其他批次沿用通用安装。
- **Index 建主键先拆出检查和写入耗时。** 若写入主导，在同一 WriteGroup 内按键区间合并安装已进入写组且互不冲突的小批，保留逐事务 sequence、WAL 标记、显式发布和错误状态。若全版本检查主导，使用可证明无匹配键的精确否定路径，其余请求沿用原可见性检查。
- **CUDesc 复用共用写入优化。** 两轮 setup 未观察到 CUDesc SST 输出或停写，当前数据支持先验证共用批量路径。

以上方案可沿用当前 GaussDB 调用接口。验收使用相同 64 并发轨迹分段比较 COPY、建主键、每行 CPU、各 CF 停写累计时间和相同后台排空边界的 SST 字节。

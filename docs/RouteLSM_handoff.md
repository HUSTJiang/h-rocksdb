# RouteLSM 项目、论文与实验交接

## 2026 年 12 月 13 日审阅版

本轮已暂停。先看[中文全文](../paper/RouteLSM_zh.pdf)（21 页），再对照[英文稿](../paper/RouteLSM.pdf)（含参考文献 12 页）和[英文实验补充材料](../paper/experiments/controls.pdf)（14 页）。中文稿保留英文原图，翻译了图题、表格、公式说明和正文。两版共用图表与公式编号及 26 条参考文献。中文页码与英文不同。

| 阅读重点 | 中文页码 | 本轮改动 |
| --- | --- | --- |
| 摘要、引言与动机 | 1–3 | 从正确的过滤器仍需反复探测切入，给出代价、位置下界和贡献。摘要只列同一套原生复测的代表性结果。 |
| 设计与实现 | 4–8 | 用同一组文件解释短哈希冲突、并发刷盘和合并，说明哪些文件可以跳过、何时必须回退，补上后缀检查与一致发布条件。 |
| 实验设置和主对比 | 8–11 | 图 5 把配对倍率、绝对吞吐和读 P99 分为三栏。图 6、7 分别给出完整值校验的 db_bench 和 YCSB。表 1 单列单客户端 D、E、F。 |
| 消融、更新与规模 | 11–18 | 固定文件分离来源导航与文件内快速路径。分别报告内存表排序、完整刷盘和整机吞吐。紧凑子图保留并发、内存和重叠度对照。图 11 单列千万键实验。 |
| 相关工作、讨论与结论 | 18–19 | 区分成员判断、来源定位和有序扫描，说明重建条件、设备读和热点合并造成的限制。 |

### 主要数据的读法

下表按每组装载分别选择 RocksDB*、RemixDB、DiscoDB 中吞吐量最高者，用 RouteLSM* 的前台吞吐量除以它的吞吐量，再对各组比值取中位数。星号表示两种 RocksDB 系引擎采用相同的 1 KiB 块、重启间隔 4、4 MiB 哈希内存表、串行插入和完整键布隆过滤器。各引擎使用 8 个客户端，值长 80 字节，关闭同步写。原始配置的同批对照在补充材料第 8 页。

| 数据量与内存 | 配对组数 | db_bench 10% 缺失 | YCSB C | YCSB B | B 计入排空 |
| --- | ---: | ---: | ---: | ---: | ---: |
| 100 万键，256 MiB | 6 | 1.224 | 1.137 | 0.743 | 0.788 |
| 1,000 万键，2 GiB | 4 | 1.310 | 1.226 | 1.314 | 1.483 |

[配对数据](../paper/experiments/review_ratios.csv)列出每个分母、赢得的组数、范围和逐次删去一组后的中位数。摘要的 46.1% 和 55.2% 来自另一个协议，比较原生设置下的 RouteLSM 和调优的 RocksDB。不能与表中按组取最快基线的倍率混用。原生配置经过筛选，详见补充材料第 14 页。

**仍存在的差距。** 百万键 B 的 6 组前台吞吐都落后于两个跨段索引引擎。相对 RocksDB* 的中位数为 1.240。千万键 B 的前台排名反转，但更新 P99 仍为 21.5 µs，对照的 RemixDB 为 8.5 µs、DiscoDB 为 8 µs。两个规模使用不同的装载和每键内存预算，另有合并写入量差异。各引擎的日志提交语义也不同。详见第 5.5、5.7 节和补充材料第 10 页。

**刷盘实现。** 分区刷盘避免重复构造有序迭代器。可选的[版本链哈希内存表](../memtable/versioned_hash_memtable.cc)只对不同键的链头分组排序，沿链输出各版本。流式迭代相对于完整指针数组减少了 29.7% 的排序遍历 CPU 时间。在后续独立复测中，紧凑分桶在 B 更新流上将这部分 CPU 时间再减少 7.0%，但完整阻塞刷盘耗时比为 1.126，范围为 0.795–1.621。保留已有流式方案，[新变体和完整测量](../paper/experiments/heads/stream/bins/README.md)仅作补充对照。主图带星号的计时版本只建一次临时跳表，不能把主图增益归因于后续版本链优化。

**验证与暂停。** [集成回归](../paper/experiments/engine/integration/README.md)在当前工程和由归档重建的工作树上分别通过发布版 169 项、调试版 185 项。已收完主对比 276 个窗口、千万键 96 个窗口、链头 124 个窗口、扫描 104 个窗口和续查 72 对。其余 17 个运行程序已在数据库之间暂停，未完成的测量不参与论文统计。本机 `build/route-triptych/` 下的 `user-pause.jsonl`、`summary-pause.log`、`audit-pause.log` 记录暂停位置及校验结果，原始工作目录保留。后续复测需先区分冻结性能树与当前集成树。

**源码与复现。** [英文精简排版包](../paper/RouteLSM_typesetting.zip)供 Overleaf 使用，主文件为 `main.tex`。[英文完整复现包](../paper/RouteLSM_Overleaf_revised.zip)包含本轮清单中的 615 个文件，解压后运行 `python3 -B reproduce.py --check`。两种归档重编译后均与英文成品逐页文字、像素一致。[中文源码包](../paper/RouteLSM_zh_source.zip)含字体和编译说明，主文件为 `main_zh.tex`，使用 XeLaTeX。中文包也经过独立解压重编译和逐页比对。原始参考稿和用户上传文件保留。

[写作依据](RouteLSM_section_review.md)记录了逐节改写时对 MirrorKV 等论文的参考。作者、单位、联系方式和公开工件地址仍待补充，出版信息沿用模板占位符。下文为历次工作记录，实验口径和页码以本节及对应的归档为准。

### 从 Git 检出后

当前正文为 [paper/main.tex](../paper/main.tex) 和 [paper/main_zh.tex](../paper/main_zh.tex)。按[构建说明](../paper/README.md)生成 PDF 和英文归档。[审阅清单](../paper/review-files.txt)限定本轮复现包的内容。[后续实验计划](../paper/experiments/REPLAY.md)另行保留，其中未完成的测量不计入本轮结果。[早期稿件](main.tex)与[旧版打包工具](../tools/route_paper_package.py)需配合本地原始上传包使用。

[增补记录](RouteLSM_experiment_updates.md)保留了相对 `paper` 分支提交 `f31cb6c` 新增的全部 39 节实验及两处索引。完整的 `docs/RouteLSM_experiment_log.md` 留在本机，另有压缩备份 `build/route-git-review/RouteLSM_experiment_log.md.gz`。审阅包的离线校验无需这份本地日志。

如需还原本次整理时的完整日志，可从含 `f31cb6c` 的仓库导出该提交中的同名文件。按原文件行号，将增补记录第 5–36 行插在第 3 行后，第 37–42 行插在第 9 行后，第 43 行起的内容追加到文末。保留换行符，按增补记录开头的 SHA-256 核验。下文的工作树状态仅描述当时的快照。

## 前一版工作记录

**上一版排版记录。** 当时的正文共 13 页，含 1 页参考文献，补充材料共 7 页。[逐节改写依据](RouteLSM_section_review.md) 对照 MirrorKV、WOLVES 等论文解释组织方式。请以 [Overleaf 包](../paper/RouteLSM_Overleaf_revised.zip) 内的证据和脚本复现这一版，工作树还包括独立测量中的程序。

**本轮新增。** [图 9](../paper/figures/block_size.pdf) 将数据块目标从 4 KiB 降至 1 KiB，在 10% 缺失、单字段 YCSB C 和 B 中分别提高吞吐量 26.2%、26.1%、14.7%。只调整 RouteLSM 的块大小。前两项四组都胜过同批 RemixDB 和 DiscoDB，B 的更新路径仍有开销。第 5.6 节将固定前缀造成的分区失衡和缓冲区容量分开。第 5.8 节在相同文件上比较保留标记、清理后缀和位置掩码。

**引擎复核。** [集成版本](../paper/experiments/engine/integration/README.md) 加入版本链有序刷盘、显式分区边界、安全清理和恢复回归。归档保留性能实验用的代码版本以及后续修复，各结果只对应实际运行的版本。作者信息、录用后的出版信息和公开工件地址仍需补充。

## 早期批次及工作目录

**2026 年 12 月 12 日修订。** [原生 db_bench](../paper/figures/dbbench_native.pdf) 现用图 5 展示配对吞吐倍率和绝对速率，原表数值见[数据附件](../paper/experiments/native_results.csv)。四引擎 db_bench 和 YCSB 分列图 6、7。辅助曲线压成单栏图 8 和三联图 9，原大图在附件。新增十字段长 B、四引擎 D/E/F、千万条固定文件内存实验和静态选源精度对照。10% 缺失和单字段 B 分别补做参数与设计实验，全量结果见表 4 和[实测分析](RouteLSM_evaluation_review.md)。原四引擎主图、五组留出结果、工程分支和默认参数均保留。

**最新结论。** [单字段 C](../paper/experiments/read_c/README.md) 独立四组配对中，1 KiB 块相对 4 KiB 为 1.261 倍，快于同批 RemixDB、DiscoDB，文件增大 1.56%。[单字段 B 有序刷盘](../paper/experiments/ordered/README.md) 的原生入口重复建立分区写出不会使用的全序迭代器。仅跳过这次构造，短 B 在临时跳表下的刷盘 CPU 为 0.805 [0.587, 0.963]，前台为 1.039 [0.898, 1.112]。固定只建一次，排序指针相对临时跳表的长 B 前台为 0.997 [0.898, 1.138]。[对照附图](../paper/experiments/ordered/compare.pdf)的长窗口面板同时改变了两个因素，排序单因素见[独立复核](../paper/experiments/ordered/single/confirm_pairs.csv)。[C 日志](RouteLSM_experiment_updates.md#e2-ycsb-c-block-001)与[B 日志](RouteLSM_experiment_updates.md#e2-ycsb-b-ordered-001)分开归档。

**当前工程。** 工作树的 db/flush_job.cc 只在普通刷盘分支建立通用迭代器，分区写出仍自建点与范围迭代器。保留原哈希表实现，排序实现以[可重放补丁](../paper/experiments/ordered/ordered.patch)保存在附件。db/epoch/epoch_engine.cc 在历史读取中保留内存表已发现的范围删除覆盖序号，db/epoch/epoch_new_path_test.cc 增加显式快照 Get、MultiGet 与重新插入回归。当前工程构建在 build/route-ordered/repo，读取索引 53 项和 epoch 路径 96 项均通过。计时库来自冻结版，未包含快照修复，B、C 不发起显式快照或范围删除。原始反例与修复库见[36 库的可见性验证](../paper/experiments/ordered/single/validation/README.md)和[日志](RouteLSM_experiment_updates.md#v-epoch-range-snapshot-001)。

**前一轮单字段 B。** [写入与内存表研究](../paper/experiments/writers/README.md)额外测了 80 个新库，其中 48 个用于性能对照，32 个用于分阶段诊断。以表 4 最后一行的组合为新参考，HashLinkList 整键分桶配置的前台与含排空分别为 1.104 [1.001, 1.174]、1.103 [1.027, 1.130]。刷盘 CPU 为参考的 2.518 [1.783, 3.190]。表 4 及四引擎主图保持原批次，后续数据放在第 5.4 节与[附图](../paper/experiments/writers/writers.pdf)。另有[原直方图复算](RouteLSM_experiment_updates.md#e2-ycsb-b-tails-001)、[新窗口与回归](RouteLSM_experiment_updates.md#e2-ycsb-b-writers-001)。

## 1. 新对话从哪里接手

| 找什么 | 当前入口和状态 |
|---|---|
| 正式正文 | 编辑 [paper/main.tex](../paper/main.tex)，对应 [13 页论文 PDF](../paper/RouteLSM.pdf)。题目为 *RouteLSM: A Compact Index for Overlapping SSTables*。英文稿采用 PVLDB 模板，含引论、背景、动机、设计与正确性、评估、相关工作、讨论和结论，共 9 图、6 表，参考文献始于第 13 页。 |
| 可转交的完整项目 | [修订版 Overleaf ZIP](../paper/RouteLSM_Overleaf_revised.zip) 含正文、参考文献、图和实验附件。解压后用 pdfLaTeX 和 BibTeX 独立编译，13 页文字与渲染一致。解压副本中重新核算实验与制图后，343 个文件与打包版均逐字节相同。ZIP 和 PDF 的 SHA-256 分别以 `3980df4a672dd93b` 和 `b194a24e7d072a31` 开头。原用户上传的 `(1).zip` 和 `docs/main.tex` 属于较早版本。 |
| 实验证据 | [统一实验日志](RouteLSM_experiment_log.md) 约 88 MiB，首页有批次索引。新结果归入这份文件，只记目的、设置和数据。论文可分发的脚本、协议和机器可读表由[实验附件索引](../paper/experiments/README.md)导航。四引擎结果可读[配对汇总](../paper/experiments/four_engine_summary.csv)和[延迟表](../paper/experiments/four_engine_latency.csv)。调参过程可查[参数实验日志条目](RouteLSM_experiment_updates.md#tuning-point-resources-dec12)或[四页参数图](../paper/experiments/tuning/results/parameter_search.pdf)。 |
| 工程代码 | 工作目录 `/home/jx/h-rocksdb`，集成分支 `mix-final`，交接时 HEAD 为 `b70181c089cc33944afa4cd1f66dbd2c61efdfd8`。截至快照，`paper/` 和统一日志是工作区未跟踪文件。迁移到另一台机器时一并携带，单独检出分支只能恢复已提交的工程内容。 |
| 论文实测代码 | RouteLSM 使用冻结提交 `f31cb6c1bb335a772f1ff25fb133deb66c751995` 加块内键重启间隔补丁，本地工作树为 `build/route-paper-worktree/`。上游 RocksDB 8.1.1 为 `6a436150417120a3f9732d65a2a5c2b8d19b60fc`。本地 `/home/jx/YCSB-C` 为 `785b78126f609a224bc8132450fd172f9d6c9978`。发布附件支持从公开源码重建并核验 1,291 个构建输入。[引擎复现说明](../paper/experiments/engine/README.md) |

[学术模型回复](学术模型回复.md)和[早期研究清单](../paper/RESEARCH_NOTES.md)解释了为何要做归因、外部对照和资源边界。清单中的若干建议已经完成，当前进度以下面的实测表和正文为准。

## 2. 工程实现与论文贡献

工程的起点是 RocksDB 中的 Index 列族。论文抽象出的核心问题是，当多个上层 SSTable 的键域重叠、文件过滤器已很有效时，读者仍可能为了找一条记录而反复测试多个文件。主要实现可从以下三处读起。

| 环节 | 工作方式与代码入口 |
|---|---|
| 选择文件 | 原型按键前 8 字节确定稳定路由，论文主配置用 16 个路由。路由内以完整键算出 32 位身份，再折叠成默认 22 位的哈希类。每个有记录的类保存规范查找顺序中最早的上层文件句柄。哈希碰撞时，候选文件的位置只可能早于或等于目标键的真正首来源。底层文件范围互不重叠，由范围目录定位。[路由规则](../db/epoch/route_router.cc) · [来源投影与目录](../table/epoch_slab/read_source_projection.h) |
| 验证结果 | 最新值 Get 固定一次 SuperVersion，先处理内存表和覆盖范围删除。覆盖证据完整时，`CleanMiss` 可以跳过上层点文件，`Proven` 可以先查一个候选。文件内再核验完整键、版本、删除和可见性。候选无法给出终局答案时恢复规范遍历。显式历史快照使用历史读路径。跨文件导航与文件内短路径可以独立开关。[EpochEngine::Get / GetWithRoute](../db/epoch/epoch_engine.cc) · [RouteReadTable 读取器](../table/epoch_slab/read_table.cc) |
| 维护与发布 | 上层 SST 的 capsule 保存文件身份、覆盖信息和点记录的 32 位身份。flush 更新首来源。部分归并安装时，只替换当前仍属于输入文件的 owner，从而保留并发 flush 的新 owner。被移除且暂时无法重新证明的 owner 留下 marker，读者恢复规范顺序。目录和文件视图一并发布，旧读者继续使用已固定的视图。恢复从已提交的文件布局和有效 capsule 重建。[投影编辑器的 Flush / Compact](../table/epoch_slab/read_source_projection.cc) · [文件证据](../table/epoch_slab/read_capsule.cc) · [正确性测试](../db/epoch/epoch_new_path_test.cc) |

当前集成分支还支持 GaussDB 事务 Get 在检查回调可见性后使用短路径。工程侧另有一组 DWS 存储层模拟，用一次 Index 点查、一次 Delta 定位和 14 次 CUDesc 点查组成一条查询，整条读链测得 1.89×。其测量单位是整条本地读链。论文的主指标是单引擎完整值 Get 或 YCSB 事务，生产 SQL 端到端性能仍需单独测量。[GaussDB 集成设计与验证](epoch_route_lsm_read_optimization_design.md) · [本地读链报告](Index与CUDesc本地读链测试总结.md)

## 3. 正文已经具备的证据

此前新增 76 次独立建库、124 个正式计时窗口，共 **1,581,989,888 次计时请求或事务**。其中四引擎 db_bench 的每个库提供四个共享文件的窗口，C、B、A 和缓冲实验每库各一个窗口。统计单位是同种子的新装载组，倍率是组内相除后取中位数。原生与适配版、单字段与十字段、不同批次均分别报告。

| 正文位置 | 问题与结果 |
|---|---|
| [图 5](../paper/figures/dbbench_native.pdf)、[图 6](../paper/figures/dbbench_peers.pdf) | 原生 db_bench 的五对结果见第 4 节。将 readrandom 接入四个完整值适配器，在全命中、10%、50%、90% 缺失下，RouteLSM/DiscoDB 为 0.896、0.987、1.586、3.728。10% 时双方各赢两组。[64 个窗口](RouteLSM_experiment_updates.md#e2-dbbench-peers-001) |
| [图 7](../paper/figures/ycsb_peers.pdf) | 单字段 YCSB C/B/A 相对 RocksDB 的前台倍率为 1.427、1.115、0.951，相对 RemixDB 为 1.068、0.546、1.101，相对 DiscoDB 为 0.913、0.534、1.749。B/A 计入排空后，对 RocksDB 为 1.135 和 0.935。A 的更新 P99 和超过 1,999 µs 的次数给出不同排序。[48 个窗口](RouteLSM_experiment_updates.md#e2-ycsb-peers-001) · [混合负载延迟分布](../paper/experiments/ycsb_tail.pdf) |
| 表 2、[短 B 附图](../paper/figures/ycsb_buffer.pdf) | 十字段 B 将写缓冲从 4 增到 16 MiB，RouteLSM 前台 1.156×，含排空 1.067×［0.760, 2.075］。相同缓冲下计入排空，RocksDB 六组全胜。维持 4 MiB 参考值。[12 个窗口](RouteLSM_experiment_updates.md#e1-ycsbc-buffer-b-001) |

第一轮扩展在前批之外增加 **128 个新库、156 个计时窗口、1,712,185,344 次 Get 或事务**。其中定向对照和交叉实验各用 40 和 24 个新库，长 B 用 12 个，D/E/F 用 48 个，映射读取用 4 个新库做 8 个窗口。固定文件实验复用六个已装载的库，做 24 个窗口。汇总不含预热、诊断、静态精度普查和单独的计数回放。

| 正文位置 | 本轮新证据 |
|---|---|
| 表 1 | [四引擎 D/E/F](../paper/experiments/extended/README.md)用单客户端控制插入和扫描顺序。相对 DiscoDB 的前台倍率依次为 0.534×、0.265×、0.444×。不与八客户端 C/B/A 横比。 |
| 表 3 | [十字段长 B](../paper/experiments/ycsb/sustained/README.md)每库 67,108,864 次事务。16/4 MiB 前台 1.713×、含排空 3.147×。RouteLSM 排空 108.37→2.55 秒。使用相同 16 MiB 缓冲时，含排空为 RocksDB 的 0.617×。未新增长 A。 |
| 表 4 与同文件读取 | [定向参数](../paper/experiments/targeted/README.md)中，10% 缺失用 1 KiB 块相对原配置 1.262×。单字段 B 独立交叉实验同批 1 KiB、内存表过滤、同时开启为 1.147×、1.108×、1.210×。保留[原地读取负结果](../paper/experiments/borrow/README.md)，独立回放跳过了 99.56% 的映射帧复制，吞吐变化中位数为 −1.31%。 |
| 图 8、图 9 | [同文件探测](../paper/figures/probe_cost.pdf)保留命中位置和缺失率。线程曲线和[千万条读预算](../paper/figures/read_resources.pdf)整合，六个原库内分别调整 1/2/3/4 GiB 读取预算，对上游倍率为 1.014×、0.977×、1.407×、1.341×。每窗口 160 万次命中，计时不含顺序预读、打开和读取器准备。 |
| 第 5 节空间与维护 | [文献与源码核对](RouteLSM_academic_baselines.md)后未定位到可核验的 Chucky、GRF 作者整机。另测[固定空间静态目录](../paper/experiments/research/README.md)，独立来源组合目录在两个可容纳布局上的首文件选择更精确。该实验未测整机吞吐。 |

两种研究系统使用 [Disco 作者制品的两个模式](../paper/experiments/peers/README.md)，按文件尾标志校验。首次混合负载试跑遇到校验锁与引擎引用相互等待，修正客户端后从空库重跑所有 B/A。[原批与预检](../paper/experiments/peers/mixed/diagnostics.json)单列。重叠写入期间对同一键的读检查完整字段格式，其他读逐字节核对，重开后全库核对终值。原版 LevelDB 只保留在旧对照中，尚未移植并验证来源导航。

在项目根目录运行 `python3 -B paper/experiments/verify_results.py` 可离线复核新旧批次的配对、计时、请求摘要、直方图及正文表 1、3、4。安装 Matplotlib 后可运行 `python3 -B paper/figures/plot_evaluation.py all` 和 `python3 -B paper/experiments/tails.py --write`。图 5 及单字段 B/C 附图分别用 paper/figures/plot_native.py 和 paper/experiments/ordered/plot_compare.py 加 --check 复核。十字段长 B 和 D/E/F 附图分别使用 ycsb/sustained/plot_long.py 和 extended/plot_tails.py。完整复现入口见[附件](../paper/experiments/README.md)。

### 其他证据与历史对照

| 论文问题 | 已取得的证据 |
|---|---|
| 为什么值得减少文件探测 | 自然装载下，6,144 次采样均匀命中中约 89.9% 的首条匹配记录位于第二或第三个上层文件。打开导航后，过滤器探测从 2.349 降至 1.010 次/Get，两端的逻辑数据块请求均约为 1。另在 8 个重叠文件的受控负查中，reader CPU/Get 降低 53.9%。[自然布局计数](../paper/experiments/data/natural_paths.csv) · [动机实验日志](RouteLSM_experiment_log.md#m1-motivation) |
| 目录为何值得压缩 | 30 万个上层键、三个来源时，22 位投影与目录占 1.626 B/键，首文件精确率为 97.67%，空间口径不含磁盘 capsule。与同后端全位置位图相比，交错维护时首来源方案的投影峰值空间低 25.8%，编辑 CPU 为位图的 1.60×。部分归并后某检查点的底层命中仍需尝试 3 个上层文件。离线重建 15 份 capsule 的中位成本为 10.47 ms 线程 CPU，在线触发和发布成本仍是研究问题。[有效的 M2 批次](RouteLSM_experiment_log.md#m2-motivation) · [维护数据](../paper/experiments/data/owner_maintenance.csv) · [重建数据](../paper/experiments/data/rebuild_cpu.csv) |
| 完整引擎收益如何归因 | 在相同 RouteLSM SST、相同请求、投影均驻留的四格实验中，保持文件内短路径开启，只打开跨文件导航，均匀命中、YCSB C、约 90% 缺失分别为 **1.063×、1.101×、1.406×**。关闭短路径后，对应倍率为 0.993×、1.038×、1.317×。整机与 RocksDB 的对照还包含布局、过滤器和读取器的差异。[四格消融](RouteLSM_experiment_updates.md#e1-standard-four-way-001) |
| 常见读写负载 | 旧稿紧凑单字段 YCSB 的 C/B/A 前台吞吐比分别为 1.506×、1.157×、0.989×。原生十字段版本用 100 万条、每条 10 × 100 B 和 2 GiB 总预算，按字段更新。其 C/B/A 前台比为 1.422×、0.998×、0.761×，计入最后 flush 与后台排空为 1.422×、0.696×、0.176×。两组还改变了键编码和路由占用，十字段 A 的结果说明持续写入与后台债务值得优先解释。[紧凑记录逐对数据](../paper/experiments/data/small_record_pairs.csv) · [十字段设置](../paper/experiments/ycsb/README.md) · [十字段逐对数据](../paper/experiments/ycsb/field-pairs.csv) |
| 历史完整值对照，仅作补充 | 在共同客户端、8 线程、256 MiB、读取并校验完整 80 B 值的独立批次中，均匀命中／约 90% 缺失相对 LevelDB 1.23 为 3.569×／13.944×，相对 RemixDB 为 1.074×／4.461×，相对 DiscoDB 为 0.865×／3.884×。DiscoDB 在成功查找上领先。Chucky、GRF 已有机制层的相关工作分析，当前稿中没有其作者实现的端到端测速。[多引擎协议与数据](../paper/experiments/point/README.md) · [DiscoDB 逐对数据](../paper/experiments/data/disco_full_get.csv) |
| 适用边界和正确性 | 已做固定 256 MiB 的工作集／热点实验、三种键编码、两个 Twitter 缓存样本的 GET 地址回放。地址回放衡量省去的文件尝试次数，原始缺失、写入、TTL 和到达节奏均未重演。部分大规模装载触发过 OOM，日志保留了未配对结果。正文另报告 152 个回归用例、8 个双输出归并用例、6 个 MANIFEST 安装切点，433,152 次完整 Get 与参考路径一致。故障模型是进程中止和重开。[工作集记录](../paper/experiments/data/working_set_trials.json) · [键编码](../paper/experiments/data/key_encoding.csv) · [地址回放](../paper/experiments/data/twitter_addresses.csv) · [恢复切点](../paper/experiments/data/manifest_recovery.csv) |

早期动机材料建议从统一日志首页按 ID 查找。空间／精度采用修正命名空间后的 `M2-MOTIVATION-002`，部分归并采用 `M6-PARTIAL-002`，冻结视图重建采用 `M7-REBUILD-001`。早期 SYS1/SYS2 的文件内短路径关闭，其计时窗口有各自的写入与 flush 设置。[批次索引](RouteLSM_experiment_log.md)

## 4. 参数筛选与独立复测

筛选覆盖 100 万至 800 万条、80/256 B 值、256–2,048 MiB 的 8 组规模与内存组合，各测 1/4/8/16 个读线程，共 32 组。先用一个种子初筛，再用两个新种子精调，每一格都按**绝对吞吐**选 RocksDB 最快的已测读取器。共同配置以均匀命中和单字段 YCSB C 两项配对倍率中的较小值排名。锁定配置后，用五对新库各测 400 万次和 1,600 万次。两个窗口共享库和请求前缀，长期结果取 1,600 万次。排名协议、未胜出的缓存和逐线程校验均可追溯。[选择记录](../paper/experiments/tuning/results/study.json) · [全部配置](../paper/experiments/tuning/results/configurations.csv)

**正文主配置采用 100 万条、32 B 键、80 B 值、8 个读线程和 256 MiB 总内存。** 预热后正式计时，RouteLSM 使用 4 KiB 块、块内键重启间隔 4、数据块缓存 0，使用 mmap 和页缓存。两端从装载开始各用独立 cgroup v2，总预算包含引擎、客户端与计费的文件页，禁用 swap。原生 db_bench 单写线程随机排列装载、刷盘、等待归并，读进程先全库扫描。单字段 YCSB C 使用本地 C++ 客户端、二进制哈希键和 scrambled Zipf 分布，按同分布预热。[主机与工具链](../paper/experiments/data/environment.json) · [复现步骤](../paper/experiments/README.md#repeating-the-parameter-search)

| 8 线程负载 | 上一稿 R/U（库对数） | 新五对 R/U 中位数［观测范围］ | 新吞吐，R/U 百万次/s | 新读 P99，R/U µs | 新 RocksDB 重启间隔／块缓存 MiB |
|---|---:|---:|---:|---:|---:|
| db_bench 均匀命中 | 1.458×（6） | **1.461×**［1.366, 1.597］ | 4.569 / 3.100 | 2.73 / 3.89 | 4 / 0 |
| 单字段 YCSB C | 1.506×（6） | **1.552×**［1.426, 1.684］ | 4.325 / 2.636 | 3 / 5 | 4 / 0 |
| db_bench 约 90% 缺失 | 2.148×（3） | **2.268×**［1.760, 2.544］ | 15.611 / 6.489 | 1.85 / 2.99 | 4 / 64 |

R 指 RouteLSM，U 指上游 RocksDB 8.1.1。两列的调参批次、种子和部分基线选项不同。倍率先在同种子内相除再取中位数，两端绝对吞吐各取中位数。括号内范围为观测极值。短窗口下三行的中位数依次为 1.498×、1.663×、1.976×。摘要采用长窗口的 **46.1% 均匀命中提升、55.2% YCSB C 提升**，并将 **2.268×** 明确限定为高缺失负载。[五种子逐对结果](../paper/experiments/tuning/results/confirmation_pairs.csv)

| 单因素对照 | 已验证的结果与解释 |
|---|---|
| 单独改变线程 | 锁定两端间隔 4、块缓存 0，在另三对新库上各做 1,600 万次均匀命中。1/4/8/16 线程为 1.267×/1.344×/1.399×/1.505×，16 线程达到 7.487 对 5.060 百万次/s。原稿的线程图随线程数改变请求总数，已替换为固定请求总数的曲线。[固定读量线程对照](../paper/experiments/tuning/results/uniform_threads_pairs.csv) |
| 单独改变千万条大值库的内存 | 1,000 万条、32 B 键、256 B 值、8 线程、每端 320 万次均匀命中，SST 约 2.8 GiB。两端块缓存均为 0，重启间隔 R/U 为 4/16。原稿三对在 1 GiB 下为 **0.663×**［0.653, 0.679］。新三对在 1 GiB 下为 **0.994×**［0.899, 0.998］，在 4 GiB 下为 **1.341×**［1.247, 1.441］。三对都随预算增加而从落后转为领先。低内存下差距的幅度跨批次变化。内核输入块及主缺页计数覆盖整个读进程，含全表预热。[原三对](../paper/experiments/data/large_dbbench.csv) · [新三对的两个预算](../paper/experiments/tuning/results/large_memory_pairs.csv) |

初筛、精调、留出复测、大库内存和独立线程五批分别完成 288、126、100、12、24 个正式窗口，合计 **550 个窗口、3,582,400,000 次计时请求**。两次采集中断均以原种子重建对应数据库并重测整组，中断前的四个完整诊断窗口单列。逐窗口输入、速率、P99、命中及审计摘要保存在[全部窗口表](../paper/experiments/tuning/results/all_windows.csv)。本机原始命令、输出和锁定协议位于 `build/route-config-dec12/run/`。在仓库根目录运行 `python3 build/route-config-dec12/validate_export.py` 可从已有文件复算结果，无需重新计时。

## 5. 后续工作顺序

| 顺序 | 下一项交付与完成条件 |
|---|---|
| 1．单字段 B 与成功读 | 按[定向实验](RouteLSM_evaluation_review.md)中最值得复核的设置，先测独立的全命中、多个缺失率、热点和扫描。沿用单次构造，比较更新率、每次请求等待与后台停顿，检查较小数据块对混合写入的影响。保留同一套校验与确认条件。 |
| 2．十字段混合写 | 用独立 A 检验 16 MiB 的收益。在固定载荷与内存下对比原生与二进制键的路由分布，测底层区间的重复改写。任何合并调度改动都需核对并发发布、快照和恢复。 |
| 3．投稿准备 | LevelDB 若进入主图，配对测试原版和接入导航版并验证删除、快照、文件替换和重开。署名、单位、公开制品地址与目标会议要求还需核实。 |

后续计时使用独立输出目录，在同一台主机串行跑受测引擎。新的主结果应先锁定工作负载和对方读取器，再用独立装载／读取种子验证。代码修改若发生在 `mix-final`，为新版标出提交和二进制指纹，单列与论文冻结版的同设置比较。完整重放命令、制图入口和运行环境均在[实验附件说明](../paper/experiments/README.md)。

**可直接发给新对话的首条指令**

> 请先读 `docs/RouteLSM_handoff.md` 和 `docs/RouteLSM_evaluation_review.md`。以 `paper/main.tex`、修订版 Overleaf ZIP 和随附配对数据为基线，沿用重叠 SSTable 的紧凑来源导航定位。优先验证 1 KiB 块在多种缺失率与更新率下的泛化能力，单字段 B 使用单次构造并保留双次构造对照，十字段 A 同时考虑底层改写和排空。保持前台与排空分列，按新种子配对。新测试的目的、设置和结果追加到 `docs/RouteLSM_experiment_log.md`。

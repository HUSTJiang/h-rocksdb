# Route-LSM 外置读索引与恢复体系：完整替代设计

日期：2026-10-11。状态：架构职责与语义协议已完整覆盖，实现规格待冻结，未实现、未通过性能验收。本文统一规定新方案的文件格式职责、来源投影、读写语义、持久化、恢复和成本约束；旧 side-block/排名残差方案不再是新格式的实现契约。此前“设计定稿”指职责与语义覆盖，不表示具体算法、字节编码、接口及参数已全部确定。代码现状只用于说明迁移边界，不能作为新方案已经通过性能验收的证据。

## 1. 目标、基座与验收口径

保留 route-LSM 和适配它的大型 compaction tree。树减少中间输出及重复索引构建，不新增全局 full-key 最新位置表，不改变现有 WAL、sequence、snapshot 和原生 Version 的提交职责。

完整 32-bit 身份 `I` 不是 key。沿用身份代表的强有效性：flush 覆盖该身份的代表；在匹配的读版本下，代表所对应记录经完整 key 和可见性校验通过后，是这个 key 的权威最新记录。下面的压缩 class `C` 只是来源投影的存储等价类，不能未经证明继承完整身份的强有效性。

| 约束 | 新设计的契约 |
| --- | --- |
| 点读 | 普通最新版本 hit 默认保证随机化单块概率 ≥99.5%，最低要求 ≥99%；回退进入率不作为证明前提 |
| 块读取 | 读盘前在常驻自定义目录中确定块；取消预测块失败后的跨块二分 |
| 原生索引 | 新 SST 完全不生成、不依赖原生 Bloom 和原生 SST index；正确性回退也使用新 reader |
| 常驻空间 | 全部新增读元数据平均大致非底层 32、bottom 16 bits/key；同时报告空槽、旧代和构建峰值 |
| 生产拓扑 | fanout=8；六层分区数 1/8/64/512/4096/32768；数据SST至少16 MiB，推荐32/64 MiB |
| 写放大 | 全部新持久化字节计费后，不劣于当前 route-LSM；也保留不劣于经典 leveling 的总体要求 |
| 写吞吐 | Release、重新建库、包含 drain 的持续写 ops/sec 不劣于当前方案 |
| 负读 | 完整 missing Get 的吞吐与尾延迟不退化，不能只比较过滤器 microbenchmark |
| 范围及历史 | 保留完整正确性，不承诺范围操作性能；不将其混入普通最新 hit 的单块保证 |

单块指每个 Get 的逻辑 data-block 请求数；OS cache 命中仍计一次，block-cache 命中可以为零。普通最新 hit 指默认最新视图中，一条完整的内联 Put/受支持值记录即可给出结果的请求。历史 snapshot、改变可见性的 callback、外置 blob value 的读取单独计费。删除结果也统计，但不伪装成 Put hit。若产品把这些请求合并计入 hit，必须把它们的多块比例纳入同一目标。

32/16 是生产分布下的加权平均目标，不是任意 Comparator、任意 key/value 长度分布、任意墓碑数量和无限 compaction 积压下的普适上限。本文规定核算方式和不合格时的处理，不能用未计费结构维持表面数字。

### 1.1 六层拓扑的精确定义

逻辑数据阶段为五个 upper（l=0…4）和一个 bottom（l=5），分区数为8^l。最细 bottom leaf 为 b∈[0,32768)，upper 路径分区为 `p_l=floor(b/8^(5-l))`；来源投影的 scope 采用最后一个 upper 分区 `r=p_4=floor(b/8)`，共有4096个。一个投影 route 共享给8个 bottom leaves，不复制八份 per-key 来源表。读请求同时携带 r 和 b，来源/范围仲裁用 r，bottom 文件选择用 b及完整 key range。

Bottom在每个projection scope r内保持有序不重叠的文件区间。Comparator连续的ordered-prefix模式可用文件区间/span覆盖相邻logical leaves；hash-route模式保持r归属及其8个child的共享候选目录，再按完整key范围选择文件，不把hash leaf误认为连续key范围。同一query只选一个文件，iterator对共享文件去重。树仍有五个upper阶段，最终bottom接口区分projection scope与leaf，不新增中间输出、不为leaf数量拆小SST。32/64 MiB是生产目标建议，保留树已有更大输出，不为了索引强行拆成小文件；验收报告实际文件大小分布。

当前 [epoch_partition_index.h](../db/epoch/epoch_partition_index.h) 的 PathPartition 使用H−1步数，Recover 的route_count也按8^(H−1)构造；新格式接口必须明确分离4096个projection routes与32768个bottom leaves，不能仅将H加一而意外增加一个upper阶段。范围胶囊可按r裁剪并共享给其children；不得复制八份范围负载。placement/span事实、共享catalog与完整性覆盖都计入空间及恢复验证。

范围专用元数据没有点记录，按实际范围字节持久化，不padding到16 MiB；它不是用于绕过块定位空间预算的tiny data SST。纯DeleteRange、空数据库和受控flush边界的语义不得为追求文件大小而丢失。生产点读验收仍使用16/32/64 MiB数据SST，范围元数据开销单列并计入总WA/RAM。

### 1.2 开发基线必须先明确

进入整库集成前，记录采用的实际compaction树实现、输入闭包、placement/FIFO规则、现有来源积压上限，以及r/b与物理文件span的映射。当前浅scatter与目标大型树的差异见第7节；必须确认作为比较基线的大型树实现，不能默认二者相同。读索引前后对照保持相同树、输入选择、文件大小政策和drain标准；若另行调整树，单独验证并报告其影响，不能把树变化的WA/QPS收益归给读索引。

支持配置的实际文件大小、key/value、Comparator、历史版本及墓碑分布也属于基线。第4/13节的示例数字不能替代这份输入；无需重开架构探索，但必须据此确定实现参数和成本预算。

## 2. 唯一事实来源与四个平面

| 平面 | 内容 | 是否持久化 | 是否能独立决定缺失 |
| --- | --- | --- | --- |
| 原生事实 | Version live-file 集合、placement、FIFO 顺序、sequence、WAL、snapshot | 原生 WAL/Manifest/SST | 按原生可见性协议决定 |
| 来源投影 | `C→handle`、overlay、dirty/retired 状态、完整性 | 由事实和胶囊重建；只持久化常量配置 | 仅完整且可信的 clean miss 能跳过非底层 |
| SST 读索引 | full-key AMQ、精确块目录、可选目录模型 | SST 自定义 meta | AMQ 拒绝只证明本 SST 无该 key |
| 恢复与范围证据 | 非底层 full-I 存在性胶囊、range fragments、完整性目录 | 同一 SST 自定义 meta | 有完整来源覆盖时参与来源/墓碑仲裁 |

读视图固定为一个不可变元组：

```text
ReadView = (native Version/SuperVersion, read sequence,
            route placement/order, projection generation,
            handle catalog, AMQ layouts/widths, range evidence)
```

来源 handle 是该代的局部码；它通过 catalog 指向稳定 `FileToken=(CF identity, file number, format generation)`。禁止跨代解释相同数值 handle。原生文件号复用规则、CF 生命周期和 reader pinning 共同防止 ABA。

同一 Version 的提交是唯一发布入口。`EpochDelta` 仍是进程内 install payload，不假定它已经写入 Manifest；当前 [epoch_delta.h](../db/epoch/epoch_delta.h) 明确规定其不持久化。持久化配置必须真正编码到 VersionEdit。

## 3. 文件格式：取消原生 Bloom/index 后仍可独立读取

新格式有独立 magic/version 和 reader。只关闭 RocksDB 选项、保留原生 BlockBasedTable 的 Seek 路径不能运行。

| 区域 | 最小内容及职责 |
| --- | --- |
| Data blocks | 原有内部 key 排序、记录编码、restart、压缩类型与 checksum；记录不跨 data block |
| Physical directory | 每个块的真实 offset/size、物理顺序及必要解码基址 |
| Latest-head directory | 含新 user-key 链头的块的精确下界 fence、到物理块号的映射 |
| AMQ meta | distinct user-key 成员集合的静态 GF(2) 解、系数配置、独立 hash seed、预备列数、有效误差界 |
| Recovery capsule | 非底层 point 的 full32 身份，以及 route 分段与完整性；bottom 不存 point 胶囊 |
| Range evidence | 保留 sequence 的范围墓碑及路由裁剪信息；含显式完整空集 |
| Footer/meta directory | 自定义 meta 的 offset/length、checksum、Comparator/身份协议标识、placement/FIFO 事实及 feature bits |

大胶囊和 AMQ 不放进常驻 TableProperties 字符串。Footer 能直接定位独立 meta；TableProperties 最多保存小 descriptor。物理目录与 latest-head directory 共享块号和编码，不复制两份 offset 数组。原生 range-deletion 表示可作为新 reader 的兼容编码，但只能有一个权威范围负载，不能同时复制完整原生 range block 和完整新范围胶囊而不计费。

Meta 分段带 checksum 与长度；完整性标记区分“已知为空”“存在且完整”“缺失/损坏”。空段可以由覆盖 bitmap 表示，不能以没有段默认完整空集。文件范围、路由段和 placement 必须一致；超界长度、错误 Comparator、未知必需 feature 均报错。

Data block 的原有 framing 不保证在块目录损坏后仍能盲扫恢复。目录不可恢复时返回 Corruption 或从备份恢复；不承诺免费自描述块修复。若未来添加自描述长度字段，全部字节必须进入写放大预算。

### 3.1 文件编码与reader接入规格

本节规定的是格式职责，尚不是可直接编写encoder/decoder的字节协议。冻结格式前须给出magic/version、字段顺序与宽度、字节序/varint规则、offset基准、CRC覆盖、对齐、完整性bitmap及feature兼容规则；胶囊须明确route目录与point32/range引用编码。为正常、空、range-only及损坏文件提供编码样例和确定的解码结果，不由各模块分别猜测格式。

接入规格须列明TableFactory/新builder/新TableReader的边界，以及Get、MultiGet、internal iterator、range iterator、properties、内存统计和工具reader的实现归属。可以复用原有data block编码、解压和校验组件，但不能留下原生index Seek的隐式依赖。cache-only、错误传播和PinnableSlice/文件/meta的生命周期按第7/8节落实到接口。

HashProtocol、ClassSpec及必要placement事实须明确其CF/route/file作用域、Manifest字段和版本兼容方式。已有route capacity记录不自动携带这些新事实；EpochDelta仍不持久化。二进制格式、恢复decoder和VersionEdit编码必须使用同一份规格，迁移规则见第16节。

## 4. 成员门控：随机化单块保证的基础

### 4.1 构造与误差契约

对每个 SST 的 distinct user keys 建立静态成员门控，删除记录也属于成员；多个历史版本只构建一个成员。候选为非 homogeneous Ribbon/BuRR 风格 GF(2) retrieval：

```text
coeff_f(k) · solution_column[j] = H_guard(k)[j]
```

校验哈希 `H_guard` 必须与来源选择及系数输入联合独立；`H_epoch` 与 `H_coeff` 允许共用输入摘要，因为它们不决定查询key的guard。在独立随机哈希模型下，查询非成员 `x` 时，解的返回值即使不均匀，只要它与独立的 `H_guard(x)` 无关，匹配 s 位的概率仍为 `2^-s`。实际实现必须说明随机性假设和额外误差，不把域名本身当成独立性证明。一般 retrieval 的“非成员任意输出”自身不等于误差证明。[BuRR的原始说明](https://github.com/lorenzhs/BuRR)区分了retrieval和AMQ；本文采用后者的无假阴性契约。

新库HashProtocol输出模型独立的两份64-bit材料 `(a,g)`：由a导出稳定I32和文件系数寻址，g提供guard各列。它们可由一次合格宽哈希完成，避免为每个候选重扫key；协议包含CF namespace、Comparator规范化ID、算法/seed及输出契约，作为CF常量事实持久化并由SST descriptor引用。当前 [slab_types.h](../table/epoch_slab/slab_types.h) 的SlabHash先算XXH3-64，再由该结果确定性混出另一word；二者不满足独立guard证明，禁止直接套用。宽哈希也须明确随机模型/额外误差，不能用64-bit摘要的可逆mix冒充。物理router保持原协议；已有router哈希如果需要另算，其工作继续计费。guard必须也与router材料独立，不从已用于hash分区的位直接取guard。

I32仍是身份，flush覆盖该身份，完整key仲裁语义不变；新HashProtocol不与旧胶囊I值混用。若实现采用多个独立域而非一次宽哈希，其额外key遍历须计入负读/写CPU，不能在成本模型中按一次扫描计费。

所有哈希必须作用于 Comparator 等价类的一致编码。字节不同而 Comparator 判等时，不得产生假阴性。当前支持的路由 Comparator 若提供一致的 bytewise key 编码，可直接使用；不能规范化的 Comparator 不属于新格式的合格配置，不能靠查询时跳过 AMQ 来假装满足概率与负读要求。

有限摘要碰撞、特殊求解模式及实际布局引入的额外误差统一进入文件的有效 `q_f`。只在已经证明适用时采用 `q_f=2^-s`。系数 seed 重试只依据系数矩阵的秩/构造成功条件，不依据非成员查询结果挑 seed；不得让重试条件依赖 guard 标签而破坏独立性。构建失败重选系数 seed/调整求解空间，始终验证全部成员；禁止发布全通过门控、可能假阴性的门控或 fallback 原生 Bloom。

若两个成员的base系数摘要a碰撞，仅mix文件seed不能将它们分开。构建必须检测相同摘要/秩不足，必要时从未提交data重算独立完整key系数域；该组descriptor记录系数域/seed，guard仍使用原独立g。查询识别该模式并缓存额外域材料；重算、额外hash和重试全部计费。不能在这种情况无限重试同一摘要，也不能合并两个不同full keys的guard约束。

### 4.2 全部可达来源预算

对 pinned route 中该 key 可能到达的错误候选集合 `A`，包括来源 hint、marker/dirty 回退及一个按 key range 选出的 bottom 文件，要求：

```text
E_route = Σ(f∈A) q_f < 0.005
P(普通最新 hit 读取至少两个 data blocks) ≤ E_route
```

证明由三条操作规则组成：错误来源先做 AMQ；真实来源的链头在读盘前精确定位；在读取任何可能包含同 key 的旧来源前，先排除更新来源。于是额外读取只可能来自不含目标 key 的文件的 AMQ 假阳性。Union bound 不要求不同文件独立，也不依赖 fallback 请求很少。

默认五个非底层阶段各七个错误来源、一个错误 bottom 的示例：

```text
35/8192 + 1/4096 = 0.0045166015625
单块概率 ≥ 99.54833984375%
```

35 是示例，不是树的容量上限。大型 compaction 批量、积压和共享 SST 都按真正可达文件数计算。bottom 可能有多个不重叠文件，但单个 query 只选择一个；若某模式会检查多个 bottom 文件，也必须逐个计入。

上述包含一个错误bottom的界是保守计算。第7节实际流程更强：bottom唯一且排在upper之后，普通hit若在upper已结束，若到bottom则该文件是真实成员。因此正常hit之前的错误候选全部在upper，实际可用 `E_hit_route=Σ_upper q_f`；35个13位upper为0.42724609375%，单块下界99.57275390625%。实现以该完整顺序证明进行预算校验；只有未来引入错误bottom试读的模式才增加对应bottom项。缺失读仍计入bottom假阳性，不能省略其负读成本。

这允许将bottom成员位宽与hit概率预算分开。bottom采用由当前filter实际空间/负读误差及新总字节账本确定的s_B，常见候选9～12位；若旧Bloom为10 bits/key，9位AMQ可以作为节省磁盘字节的首选候选，但仍须通过完整负读CPU/尾延迟门槛。12位配置保留为更强负读门控的档位，不再为了hit证明强制所有bottom持久化12位。

正常publication validator用所有可达upper的q之和作为E_hit_route（包括可能为真实成员的upper，保守计费），它给出正常hit错误候选概率和的可计算上界；bottom正常选址证明一起校验。负读另算 `E_negative_route=Σ_upper q+q_bottom`。二者不能混用来取消bottom负读验收。

| 错误非底层来源数 | upper s | bottom s | 示例 E_route |
| ---: | ---: | ---: | ---: |
| 35 | 13 | 12 | 0.4517% |
| 70 | 14 | 12 | 0.4517% |
| 140 | 15 | 12 | 0.4517% |
| 280 | 16 | 12 | 0.4517% |

仅最低99%时，36个错误文件全部12位得到0.8789%的上界；默认仍以99.5%配置。文件服务多个 route 时，采用其最强需要，按实际宽度计费。

### 4.3 预备列与发布

一次求解全部预备列，磁盘保存宽解，内存保留当前需要的前 s 列。来源增加时先加载、打包扩展列，再原子发布新来源与新宽度；来源减少后按旧 reader pinning 回收宽布局。不重新扫描 keys、不重新求解、不改写 data blocks。

预备宽度由支持的最大可达来源数和总字节预算共同决定。例如保守额外计一个bottom12位错误时，upper预备16位可覆盖311个错误upper来源，312个超预算；20位可覆盖4986个。按正常bottom唯一且最后的精确hit证明，16位可覆盖327个错误upper，20位可覆盖5242个。bottom持久化所选s_B列，upper默认预备候选为16位，是否足够须覆盖当前系统实际 admission/backlog 上限；不能新增更低的文件限制或写 stall 来满足该数字。更宽格式的全部磁盘字节仍需计费。

若受支持配置需要更宽，首次输出就准备相应列并通过第13节成本核算。超过已准备的宽度时必须在来源变更前完成升级；无法同时满足来源上限、空间和写成本的配置不能声称已通过新方案验收。不能发布超预算视图，然后将普通回退算作“例外”。

概率取自索引种子，适用于与种子无关的固定 query/工作负载，不要求 key 均匀。请求加权的期望多块比例也不超过 E_route；重复热点会使请求相关，不额外声称独立请求的集中界。故障/损坏模式不冒充正常概率保证。

### 4.4 负读执行

同一个Get缓存一次HashProtocol材料 `(a,g)`，来源I与文件系数复用a，各SST混入自身寻址seed，不为每个错误候选重扫key。先检查同一解的4列，匹配后才查剩余列；全部配置位通过才允许data I/O。理想13位非成员平均检查列数至多 `4+9/16=4.5625`，bottom9/12位分别为4.3125/4.5。共享guard不破坏union bound；摘要长度的误差仍计入q。

采用交错列和小数量相邻系数块读取，不能每位一次随机访存。列数不是 CPU 时间或 cache miss 数。仓库 [ribbon_alg.h](../util/ribbon_alg.h) 可复用构造原理，但现有分层列加载能力不能被当作已经实现。

### 4.5 Hash分组与构建资源阶段

默认AMQ按系数摘要hash分组，查询O(1)选唯一组后立即门控，不为负读增加key区间二分。组选择仅依赖系数材料及文件seed，与guard独立；一次文件查询仍只有一个q_f，不把组数乘进误读预算。分组不拆SST、不产生中间文件和额外Sync。组seed、数量、slots及异常系数域进入自定义meta和空间账本。

普通构建材料使用紧凑word：持久化预备宽度w时，保存p位系数材料和w位guard，p+w≤64；默认upper w16/p48，bottom按s_B选择p。新I32定义为基础a的低32位，与p≥32的普通系数材料兼容；guard仍来自独立g。摘要碰撞必须按第4.1节检测并切换独立完整key域，不能因压缩材料而合并成员。更宽配置需要更宽word时照实计费。

输出stream仅对distinct Comparator user-key收集材料，历史版本不重复加入。材料可按最终组数在RAM中做整数hash分桶，随后一次只求解一个有预算的组；不做full-key排序、不第二次遍历正常data输出。已完成组的材料及时释放，构建解可直接交给reader或meta writer，避免重复持有原始解/整份查询副本。目标组大小32K/64K仅是大文件起点；实际由solver工作空间、分组固定成本及全局reservation决定。小组的真实γ不得按1.01虚报。

资源阶段为：收集紧凑AMQ材料及scoped-I集合；封口存在性胶囊并释放去重集合；分组求解；完成目录/meta并安装。胶囊可由集合生成，收集阶段不再保留另一份全量point-record对象。默认8-byte材料替代当前filter的8-byte hash entries；非底层同时取消含hash的RouteSidePointRecord（当前结构布局24 bytes/条）和ownership Finalize工作。底层没有这项side预算，solver工作空间必须从实际全局旧峰值/新常驻节省中预留，不能每个worker另加未计费的大矩阵。

全局builder reservation覆盖材料、scoped集合、矩阵、解、目录、handoff和宽列打包，峰值不得超过当前同负载/同并发度上限。不得通过降低实际write/drain吞吐达成内存比较；组大小、solver并发及构造参数必须同时通过RAM、WA和写吞吐门槛。异常重试/未提交data重读也计费，不作为正常第二pass；没有预算的可选重建延后，不能挤占必需输出资源。

### 4.6 AMQ与HashProtocol的实现选择要求

Ribbon/BuRR风格是候选类别，γ=1.01是条件算例；目前尚未选定同时满足空间、查询及构建成本的具体实现。全面集成前须明确后端、系数宽度/生成方法、分组规则、装载参数、重试策略、解的磁盘/常驻列布局、4列门控加载方式，以及增宽/打包操作。现有Ribbon求解与查询代码可以作为复用基础，独立guard、预备列及布局变化需逐项适配，不能直接沿用现有filter就声称满足新协议。

HashProtocol须确定实际算法、namespace/规范化输入、seed生成与持久化、a/g提取、与router的关系，以及随机模型和有效q的推导。系数摘要碰撞的检测、异常组重算和成员验证流程须落实，不能仅写“换seed”。所选实现必须保留第4.1节的独立性和无假阴性条件。

先验证候选的真实γ（含小组/framing）、hit/missing查询CPU、构建ops/sec、重试尾部、临时峰值和宽列成本，再冻结默认upper/bottom位宽及构造参数。该验证用于选择实现，不能代替第16节整库负读、持续写和drain验收；仅把它们列成强制门槛，也不构成存在一个实现能同时通过全部门槛的证明。

## 5. 精确块定位、版本链与表内 reader

物理块可能从上一个 key 的历史版本开始；同一个 user key 可以跨多个块。最新读目录只索引含至少一个新 user-key 链头的块，保存该块第一个新 key 的精确 lower fence，或满足前块最后新 key < fence ≤ 本块第一个新 key 的可比较分隔键。只有历史续链的块没有最新读入口。

对存在的 key，在目录中找到最后一个 fence≤key，其映射块必然包含该 key 的链头。文件内的第一条该 key 记录按原生 internal-key 顺序是最新版本。目录组 front coding、offset delta、位图及例外都计费。不能用一个仅定位物理首 key 的粗略目录，在版本跨块时假定还满足链头一次读取。

可选宽松模型返回保守目录区间；模型无法证明覆盖时在整个常驻目录二分。定位过程完全在内存中完成。模型失效只增加 CPU，不能先读取预测块。模型不是必需结构，若其空间/CPU无收益则省略；不要求 MMPHF 或每 key rank 残差。固定长度路由Comparator不能比较任意截短字符串时，fence编码可压缩，但解码后必须重建合法完整比较对象；不将原始短separator直接传入Comparator。

块内使用随块读入的 restart offsets、Comparator、sequence/type 和完整 key 校验。单条最新内联记录不跨块，普通最新查询的读 sequence 必须覆盖该 pinned Version 中已经发布的记录；隐式读视图采集顺序由原生协议保证。历史 snapshot 从链头开始续读到可见版本，可跨块；它不影响普通最新保证。

范围及 internal iterator 共用物理目录。Seek(user key) 先定位链头块，再定位实际首个 ≥目标的 internal key；不存在时顺序前进即可。SeekForPrev 可从该位置向前定位后再回退，跨块使用物理 predecessor；定位过程中先前进至目标 internal-key 的 upper bound，再退回最后一个 ≤目标的记录，跨块时同样执行。即使历史版本很长也保证正确，不承诺反向 Seek 的单块性能。文件首尾、纯历史续链块和全删除文件必须处理。模型只用于入口，不影响 Next/Prev 的物理相邻块导航。

### 5.1 精确目录的编码必须实算

链头入口规则已足够实现正确定位，但“平均8 bytes/block”尚未在当前72-byte key、Comparator及生产分布下成立。实现规格须选定合法fence的生成/重建方法、front coding分组与随机访问基址、物理offset/size编码、链头块映射和例外表示，分别给出磁盘、常驻与解码暂存字节及比较开销。

用目标32/64 MiB及树实际更大SST、4/8 KiB block核算完整目录，覆盖版本跨块、纯续链块、首尾、删除记录及不可压缩边界。可选模型只有在实算有收益时加入；无模型的全RAM二分应先具备正确实现。目录超出第13节预算时须调整编码/参数并重新验证，不能用tiny SST、遗漏基址或原生index回退补足。

## 6. 来源投影：完整身份与可枚举压缩 class

### 6.1 投影职责及权威性

完整身份的强有效性保持不变。精确完整身份的已证明代表可直接尝试其权威文件；压缩 class 命中需有下述来源顺序证明才可直接尝试，否则只提供 hint。不能从“候选文件里找到同名 key”推导一个压缩 class 候选一定是该 key 的最新身份代表。 完整I分支仅适用于无折叠ClassSpec（U=2^32）或已有确切身份及代表证据的配置；默认折叠C配置不额外保存full-I常驻表，也不将短tag命中称为完整I命中。

新投影增加一个不占 per-key 位数的证明：若 C 指向按 canonical order **第一个含有该 class 任一身份的文件**，则此前文件不含该 C，也就不含查询 key。候选文件完整 key 命中因此可以权威结束；冲突导致候选不含查询 key时，从候选后的来源继续有序查找；已证明不含该 C 的前缀无需重查。该证明依赖文件集合覆盖和顺序，与完整 I 的代表强有效性分别成立。

具体用每个 `(route, handle)` catalog 的 `first_source_proven` 位表示：为 true 时，该 handle 下的所有可用 C 都满足上述最前来源不变量；不确定时整 handle 置 false，不为每 key 增加证书。

| 事件 | 如何维护最前来源证明 |
| --- | --- |
| 冷恢复/完整证据重建 | 按 canonical order 从新到旧枚举完整胶囊，同 C 只取首次出现；成功插入且桶可信的条目有证明 |
| Flush | 新 stage0 输出批次在 canonical order 最前；按该批次 canonical order 为同 C 选最前文件，不能让后处理的较旧输出覆盖它；其 C 覆盖及 overlay 有证明，插入失败部分仍标 dirty |
| 同 class 容量迁移 | 搬运条目和 catalog 位，不改变来源顺序，证明继续成立 |
| Compaction | 只 remap consumed owner；按 canonical order 处理输出，同 C 首次 remap 成功后不再改写。只有旧 owner 本来有证明，且 placement/FIFO 证明该替换不跨过任何可能含 C 的未消费来源时，输出 handle 才可置 true；任一转入条目不满足则整 handle 为 false |
| 树跳过中间输出、跨未消费来源或顺序证明不充分 | 输出 handle 置 false；若无法证明未改写 handle 的不变量继续成立，保守将该 route 所有相关 handle 置 false |
| Sink/删除 owner、证据缺口 | 保留 marker/dirty；不能把失去最前 owner 的条目变成可信缺失 |

Compaction 的默认可证明充分条件是：旧 owner 有证明，在该 route 的 canonical source list 中，以保持顺序的输出替换完整连续输入区间，且未跨过任何未消费文件。更一般的树移动允许继续执行，但不靠它自动取得证明。判断只用现有文件 placement/FIFO/输入输出 catalog，最坏 O(K)；不查询未消费 SST 的 per-key metadata，不增加写 pass。完整重建可重新取得所有可用条目的证明。发现可能位于候选前面的未知 point 证据时，取消相关证明；整 route point coverage 缺失时保守取消该 route 所有证明，而非保留一份局部重建的权威 catalog。

没有该证明的压缩 hint 在读块前执行**更新来源排除**：若 hint 位于 canonical source order 的第 j 项，先在内存中检查所有可能比它更新的文件。前缀全部 AMQ 拒绝才直接读 hint；前缀出现 maybe 则先处理这些文件，从新到旧读第一个 maybe。找到完整 key 的首个可见终态即返回。hint 被拒绝或误匹配后继续后缀，已探测文件不重复读。

这些规则不需要 per-key full-I 常驻副本：有完整身份或最前来源证明时，只查询一个候选的 AMQ/目录；其余情况才执行内存前缀验证。catalog 证明位及状态更新计入辅助成本。前缀验证可能增加内存门控次数，必须计入负读和 hit CPU，不能把压缩 class 名义改成 identity 来省略验证。

完整且可信的 class clean miss 仍有价值：每个可能非底层 point 身份必须被表示为同一 C，或被 dirty/retired 证据覆盖。两候选桶可信、没有 overlay、范围证据完整时，clean miss 证明非底层无该 key，直接查询唯一 bottom 文件。这条证明只需要集合覆盖，允许 class 碰撞；是底层占主导工作负载的主要 route 专属捷径。

### 6.2 容量无关的 class 定义

每 route 配置固定代描述 `ClassSpec=(permutation seed, U)`，`C=π(I) mod U`；U 取2的幂。容量变化只改变 C 的槽位编码，不改变哪些完整身份互为别名。增加 U/更换 seed 是身份区分度重建，与容量迁移分开。

设偶数桶数 B、P=B/2，编码：

```text
tag = floor(C/P); aux = C mod P
p = Range(Mix(tag XOR bucket_salt), P)
b1 = (p + aux + 1) mod B
b2 = (2*p - b1) mod B
```

从任一驻留桶 b 和 tag 可反解：

```text
d = (b-p) mod B
aux = min(d, B-d) - 1
C = tag*P + aux
```

合法成员 d 不为0；aux=P-1 对应反射固定点，候选只有一个桶，不能重复计数。每桶4槽；stash 必须保存可反解 C，不能只存不可逆 mixed signature。slot 空/marker 用 handle code 表示，tag=0 是合法数据。

对允许的最小 P，tag 位宽至少为 `ceil(log2(ceil(U/P_min)))`。常见9-bit只是满足该式的一档，不能所有容量固定截9位。小 route 不强制分配现有巨大最小表；允许容量0并用完整有序回退，其 catalog/AMQ照常计费。route 固定开销也进入总内存。

π采用常量空间的32-bit可逆算术mix（可逆xor/shift与奇数乘法等），不分配2^32项置换表。slot、dirty bitmap和局部catalog在共享arena中按实际长度组织；不为每个小route预留4 KiB页或旧最小桶数。COW复制实际改变的共享块/段，旧pin和对齐都计费。

代内枚举主表和 stash，恢复所有 C、handle 和 marker；因为 class 定义不变，容量 grow/shrink 无须读取 SST。旧容量诱导的 class 不满足这个性质，首次迁移必须从 full-I 胶囊建立新 class，不能直接枚举旧槽冒充信息完整。

### 6.3 插入失败、退休与完整性

投影状态显式区分TrustedEmpty、Trusted、PartiallyTrusted、Untrusted。TrustedEmpty必须由完整证据证明upper无point，允许不分配主表；capacity=0仅是没有主表，不能自行推导TrustedEmpty。eviction/未知证据的capacity=0走完整回退。point覆盖与range_complete仍独立校验。

Flush 仍以完整身份事件覆盖代表；新压缩投影记录相应 C hint。overlay 保存 pending 新证据，先于主表查询，不能用 overlay miss 覆盖主表。overlay 预算有界，不能堆积成第二份全键字典。

Compaction 只条件 remap 当前仍属于 consumed 输入的代表；并发 flush 的新 handle 不属于 consumed，保持原位。压缩投影按第6.1节维护最前来源证明，不确定的 handle 使用前缀验证；不改变完整身份权威协议。

插入执行有界 relocation，失败将受影响 C 的候选桶标 dirty，仍发布部分可信投影；不强制所有 route 满表后阻塞写入。Dirty 查询执行有序回退，继续享有 AMQ 的单块概率界。marker/retired 不表示缺失；sink 或输入移除时保留必要的负证据。清理 marker 只有在完整枚举 live upper 胶囊、重建覆盖后才能重新获得 clean miss。

容量迁移不能清除 dirty/retired 语义。对旧 dirty 桶无法反解的遗漏集合，将其对应的 C 集合或保守闭包映射到新桶；闭包计算限于本次 O(S) 工作/内存预算，无法在预算内表达时直接将候选整体 Untrusted，按完整有序回退读取。不无限枚举 U，不累积多代 dirty-predicate 链。恢复可信需要第11节证据重建，不能把标记丢失当成重建成功。

### 6.4 投影实现规格

反解和迁移规则已经明确；C++实现仍须确定slot/bucket/stash的真实布局、空/marker/handle码、位宽升级、共享arena分配与COW粒度、overlay上限及物化方式。ClassSpec、最小P和允许容量序列须满足第6.2节位宽条件，不能用固定9-bit示例覆盖所有容量。

catalog证明位、dirty闭包和条件remap须明确由worker提供的材料、install修改范围及失败后的状态。源码中的旧projection/handle结构可以提供接入点，其容量相关身份编码、handle持久化和旧dirty迁移规则不能直接继承。模型检查须转为实现级验证，并按实际分配字节核算小route、空槽和旧pin。

## 7. 最新点读的完整状态机

1. 固定原生读视图；按原生顺序检查 memtable/imm 的 point 与范围删除。读到点删除终态不得继续找旧值。
2. 取得该视图完整的 covering-range 水位，或启用完整原生范围证据回退；不能从不完整范围平面权威返回值/缺失。
3. 严格 bottom-only route 直接选择一个 bottom 文件。否则 overlay→投影；可信 clean miss 跳过 upper，有完整身份或最前来源证明的候选直接尝试，其余 class hint 按第6.1节排除更新来源，dirty/retired/Untrusted 走有序回退。
4. 每个候选先检查 file range，再检查 full-key AMQ。旧 `skip_filters=true` 不能跳过此准入门控。
5. AMQ 通过后，在常驻目录中决定唯一链头块，读块、检查完整 key、type、sequence 和覆盖墓碑。不存在则继续；值或点删除等终态按原生规则结束。
6. upper 完成后，按 key range 查询至多一个不重叠 bottom 文件。无法证明 bottom 覆盖时回到完整文件集合并计入实际 E_route。
7. 全部来源已排除且范围证据完整，才能返回 NotFound。AMQ 假阳性仅增加工作，任何元数据缺口都不生成可信 NotFound。

Canonical source order 沿用 route-LSM 的 stage depth 优先、阶段内 FIFO 新到旧，不能按全局新 file number 排序；scatter 输出可能携带更旧数据。compaction 输入选择、输出 placement 和 FIFO lineage 必须保持“首次找到可见同 key 终态就是最新”的原生不变量。若未来改变树的输入规则，必须重新证明该顺序，不能用本文 AMQ 界掩盖错误版本选择。

保留大型fusion树时，输入/placement必须继承原有逐key版本顺序闭包：越过的未消费文件若可能含同key旧/新版本，必须有现有输入闭包或精确范围不相交等确定性证明；不能用AMQ假阳性概率证明版本顺序。这不要求写中间SST，也不为了C证明缩小树。当前 [epoch_partition_index.cc](../db/epoch/epoch_partition_index.cc) 的BuildTreeNode实际返回浅scatter，旧融合路径已被该代码移除；本设计保留用户要求的大型树基座及闭包契约，不将当前浅实现误报为已实现大型fusion。C最前来源证明只能在有其更强文件顺序证据时保留，缺证书时按第6节验证，不改变树的写路径。

MultiGet 为每个 key 执行同一语义，共享元数据 pin、hash 摘要和已读块；不得跨不同 read sequence 复用终态。批量共享 I/O 另报总量，单 key 概率仍按该 key 的错误来源预算。

ReadOptions 的cache-only/read-tier限制继续生效：需要读取未缓存data/meta时返回Incomplete，不能伪装成NotFound。checksum、压缩/字典、文件I/O错误和PinnableSlice生命周期由新reader接入原生接口；临时解压/值缓冲属于峰值内存。其余原生过滤器相关选项对新格式不产生跳过AMQ的隐式捷径。

### 7.1 点读接口与上下文要求

整库实现前须确定每Get的上下文及EpochEngine→TableCache→新reader的传递方式：包括规范化user key、缓存a/g、read sequence、所属ReadView、普通最新读资格及已经探测的来源。它可以接入现有GetContext或专用内部接口，但必须给出具体所有权与生命周期，避免每个候选重新hash或在热点路径分配全键对象。

最新快路径资格须显式处理snapshot、visibility callback及外置value，不能只看snapshot指针是否为空。GetContext终态、点删除、范围水位和错误传播仍按原生语义衔接。MultiGet逐key保留相同资格和版本约束；同一文件/块共享不能导致漏校验或错误终态复用。上述接口目前需要冻结，不能用文档状态机代替接口设计。

## 8. 范围扫描、snapshot 与 iterator

范围查询不使用身份代表枚举 key。建立全部相关 memtable、upper、bottom 和 tombstone lane 的 internal iterators，按原生 internal Comparator 合并；route 边界裁剪只减少输入集合，不能漏掉祖先分区文件。

Seek/SeekForPrev 使用新目录与第5节表内导航；Next/Prev 使用物理相邻块。合并层处理同 key 多版本、point deletion、snapshot sequence、上下界和 range-deletion aggregator。正反向切换、空区间、exclusive upper bound、prefix 限制遵循原生 API 语义。full-key AMQ 不能用于判断某范围为空，也不能拿其拒绝某入口 key 来跳过整个 SST。

Ordered-prefix模式跨route扫描按Comparator区间顺序拼接，并对祖先/共享SST去重或显式裁剪。Hash-route模式的key集合不连续，必须对相关route输入做全局internal-key合并，不能串接route编号。C/身份空间不能充当key排序；扫描完整性由物理router和live-file集合决定，Comparator路由契约通过现有PartitionMap验证。

Iterator/snapshot pin 对应的 Version、目录、范围证据和文件；文件删除等待引用释放。普通 snapshot 只保证可见性，不加速旧版本；长版本链、反向扫描、范围墓碑碎片多时可以读取更多块。不能通过提前释放旧 SST 来控制内存而破坏历史语义。

### 8.1 Iterator与范围聚合器接入要求

语义已定义，实现规格须明确新internal iterator、range iterator与原生合并/聚合器的调用边界，以及目录、解压块、fragment backing、arena和旧Version的pin关系。唯一范围负载由哪一层持有、是否需要查询辅助结构及其失效方式必须确定；不能因接入方便复制完整新旧负载。第16节正反向、历史读与墓碑验证必须覆盖实际接口，而不止独立设计模型。

## 9. 点删除、范围删除与墓碑生命周期

点 Delete/SingleDelete 的合法使用条件沿用原生 API，最新删除记录进入 AMQ 和身份覆盖；读到删除是终态，不是一次 full-key mismatch。压缩 source hint 指向删除文件时同样先排除更新来源。SingleDelete 的配对、snapshot 冲突处理由原生 compaction iterator 承担。

DeleteRange 为半开区间 `[a,b)`，保留原始 sequence t。读取 sequence s 时只采用 t≤s 的有效片段；对 sequence p 的点记录，覆盖且 t>p 时该点被删除，type/特殊规则仍由原生 GetContext/aggregator 执行，不自行改成 `t≥p`。可见的新 Put 可以覆盖较旧的范围删除。

Comparator连续模式的路由裁剪保留FullRoute/Prefix/Suffix/Interior的显式形状及边界开闭。无界端不是空key，不把空字节串传给固定长度Comparator。跨route宽墓碑覆盖全部目标route，不只覆盖point胶囊出现的route。Hash-route模式不生成假的连续route区间：保留原始 `[a,b)` 墓碑及其原生全局范围负载，所有相关query共享同一backing/原生可见性聚合，不复制每route完整负载。其GC须证明全部可能受影响的hash scopes已无受保护旧记录，不能仅因单route sink就丢全局墓碑。Range normalization仅合并同sequence的重叠/相邻片段，保留历史可见性。

最新 point Get 即使绕过 upper data blocks，也必须观察全部相关 upper/tombstone lane 的覆盖证据。range_complete 独立于 point_complete；任一范围负载缺失时禁止 trusted clean miss 和未经范围仲裁的权威值返回。完整回退可从有效 SST range meta 建立按该读视图的 aggregator；这是 meta 读取，单独报告，不能宣称“单 data-block”就代表“总共一次 I/O”。合格稳态的普通最新路径要求所需范围证据常驻。

Range suite复用原生/现有epoch的精确可见性聚合语义，输入是唯一fragment负载；结果为 `max{t | fragment覆盖key且t≤read_sequence}`，空集为无覆盖。显式形状由typed边界判断，不用身份hash判断覆盖。共享fragment backing及查询结构计入T账本，不新增per-key墓碑水位表、不同时保留新旧完整range副本。flush/compaction按同代live事实安装或失效结构；旧reader继续pin旧suite，不把新水位写进旧代。历史读可从相同负载经原生range iterator建立所需聚合，性能不作保证。

Compaction 使用现有 snapshot/earliest-conflict/SnapshotChecker 与范围聚合器；保留 sequence，正确裁剪输出边界，不新建第二次数据遍历。跨块同 key 不改变墓碑覆盖，跨输出边界不丢 exclusive end。

墓碑 GC 必须同时证明：受保护 snapshot 不再需要被隐藏版本；本次输入涵盖该 key/range 所有可能更旧的数据；没有未消费的 upper、bottom、tombstone lane 或共享分区来源会使旧值复活。大型树只减少中间写，不能省略这个闭包证明。不能用“已到 bottom”“AMQ 拒绝一次查询”或“某身份代表退休”删除墓碑。不满足则继续持久化，空间与写成本照实计费。

## 10. 持久化：随 SST 的恢复胶囊

### 10.1 用 full-I 取代持久化 handle

每个非底层 SST 写一份不可变 recovery capsule，属于同一文件且使用同一次文件 Sync。每 route point 段记录该文件实际包含的distinct full32 I，每条4 bytes；文件和route由段/文件上下文给出。该记录证明身份存在于文件，不把presence冒充该身份当前latest owner。handle 在 publication/recovery 分配，不封进记录。bottom 不存 point 胶囊；range-only 文件仍存范围与完整性。

当前 [route_side_block.cc](../table/epoch_slab/route_side_block.cc) 的普通point是5 bytes（fp16/handle8/aux16），dirty是4 bytes，固定header48 bytes、段目录44 bytes。新格式在已有输出流以 `(r,I32)` 去重：同一身份出现在不同route时各保留一条，不能做整文件纯I32去重而丢失route覆盖。路由在Comparator顺序上连续时可逐route释放I32集合；非连续模式使用临时scoped集合。不排序、不增加数据遍历；同I的不同full keys仍全部进入AMQ，不能据此去重data。一次集合插入替代旧side ownership/witness Finalize，CPU实测计费，集合分配与solver合计不得超过被取消full128/filter/witness材料及旧builder同并发度的预算。完整user-key去重仍在已有有序输出流执行。 I32=0也是合法身份，临时集合使用独立occupied状态，不用0作为空槽哨兵。

新 capsule 只记录完整的身份存在性及文件/route级证据完整性；不再持久化normal-owner和per-identity dirty两份状态。旧dirty32中的身份同样属于文件的存在性输入。插入失败dirty、retired和最前来源证明都由该Version的投影过程推导；实际placement/coverage缺口仍导致Untrusted，不能作为完整空集发布。去重保证不会将旧dirty unique集合扩成重复key记录，也消除了handle预留、claim floor、ownership witness失败产生的durable dirty冗余。

胶囊字段至少包括：版本、CF/FileToken 绑定、身份协议 ID、placement/FIFO lineage、route 覆盖目录、point32存在性段的数量和 offset、range 段或唯一负载引用、完整性 bitmap、长度及 checksum。结构字段从小 footer/meta 引用复用，不重复每条 owner。空段用覆盖 bitmap，避免每个空 route 都付一份44-byte目录。

### 10.2 不新增 per-identity 持久化层

不采用全局 `I→source` 数据库、checkpoint+redo、退休 ledger 或持久化 refcount。flush/compaction 不新增随机元数据写、第二次 fsync、跨文件两阶段提交或每身份 Manifest 记录。FileToken、容量/ClassSpec 及必要 placement/FIFO 是常量级事实，随现有 VersionEdit 提交。

消除持久化 handle 后，claim floor/adopted handle replay 不再是恢复职责；进程内 catalog 仍存在，handle 位宽按活跃来源数选择，不能把 catalog 内存也说成消除了。文件descriptor全局共享；route局部catalog保存紧凑FileOrdinal和状态/证明位，不为每个route复制完整FileMetaData。route固定数组、分配粒度和共享span引用仍按实际字节计费。

### 10.3 发布与崩溃矩阵

| 时刻 | 崩溃恢复结果 |
| --- | --- |
| 新 SST/meta 未封口或未 Sync | 不进入 committed Version，按原生未提交文件回收 |
| SST 已 Sync，Manifest 未提交 | 孤儿输出不参与来源投影；WAL/旧 Version 继续负责恢复 |
| 原生 VersionEdit 提交成功 | live-file 集合唯一有效；读取对应胶囊及自定义索引恢复 |
| 内存候选构建好但 generation 已变化 | 丢弃候选，释放 build reservation，不能持久化未发布容量 |
| 文件删除已提交但旧 reader 仍 pin | 新视图不引用，旧读仍使用旧 catalog/meta；物理删除等待 pin |
| Manifest/必要文件/meta 校验失败 | 报错或进入明确的修复模式，不生成 trusted empty |

flush/compaction 输出完成 member/目录/范围 meta 后才能提交。发布临界区对精确 commit base 做条件 remap、更新投影/locator、验证范围完整性和 E_route，一次安装配对读视图。耗时求解和 meta 加载在临界区外完成；所有必须安装的内存和宽列先预留。提交后的 apply 不进行可能失败的额外文件 I/O。

容量/ClassSpec 只在实际成功发布的同一个 VersionEdit 中写入，不能在任务开始或资源预留时写入。重建生成的 generation 对不上则不发布；不靠另一个 writer gate 创建第二套顺序。

### 10.4 发布流程的实现规格要求

当前同一次Version提交的install hook可复用，但原则尚需收敛成可执行流程。规格须逐项说明：worker封口并携带哪些存在性/remap材料；候选meta和宽列如何在临界区外准备及预留；install如何对精确commit base重新判断来源顺序、证明位、范围完整性及q预算；Manifest提交前失败、提交成功和Version发布后分别转移哪些对象/释放哪些资源。

若准备期间commit base改变并需要更多列，必须明确退出本次准备/提交尝试、临界区外补齐、重新验证的状态转换和重试调度；不能在提交后补读，也不能先发布超预算视图。须确定失败时复用已完成SST的条件、pending-output保护、WAL/旧Version责任和最终放弃时的回收方式，避免一次重试无条件重写data。重试/资源争用仍计入写吞吐，不以无限重试或新增writer gate消除竞态。

新read meta、投影候选及旧代的生命周期和峰值须画出同一份所有权流程；第10.3节crash cuts落实到实际hook阶段并验证。流程不要求第二套提交源，但不能只凭“原子发布”四字假定接口和失败处理已完成。

## 11. 冷恢复、重建、扩缩容与修复

### 11.1 一个接口、两类输入

```text
BuildRouteView(pinned Version, target Capacity/ClassSpec,
               input = EnumerableProjection | LiveCapsules,
               memory reservation) -> candidate + completeness + E_route
```

容量变化且 class 不变时优先 EnumerableProjection；冷恢复、首次格式迁移、class refinement、marker GC 和证据缺口修复使用 LiveCapsules。两类输出遵守同一 publication、完整性和概率预算，不能把“resize 必须扫 SST”固化为所有任务的行为。

### 11.2 冷恢复流程

1. 按原生规则恢复 Manifest/WAL，得到唯一 committed live-file 集合和 committed route 配置；不 replay 进程内 EpochDelta。
2. 校验新格式 footer、Comparator/身份协议、placement/FIFO、custom directory/AMQ descriptor；为每个文件建立一次 catalog。
3. 按 canonical stage/FIFO 顺序流式读取各非底层文件的 full-I 段，映射到 C，构建每 route 来源 hint、覆盖与 dirty 状态。一个文件的段读取一次；不按 route 重复打开/解码整份 SST。
4. 同时读取唯一范围负载，按 route 裁剪并建立 range_complete。point 为空但 bottom 非空的 route 可建立可信空投影；任何缺段都独立标缺口。
5. 为活跃文件分配代内 handle，加载满足真实来源预算的 AMQ 列和精确目录，核算全部 RAM；旧 handle 码不采纳。
6. 仅在文件集合、点/范围证据和预算校验完毕后发布首个 ReadView。WAL 恢复的 memtable 仍按原生较新层读取；未 flush 的身份无需额外写胶囊。

输入缓冲按文件/段分页，不保留所有胶囊展开的 `vector<Point>` 再逐 route复制。可用全局 placement/FIFO catalog 建立有序文件遍历，将 segment 流直接送到各 route builder；builder 的已见 class 可由新表/dirty状态承担，不默认再建 O(N) full-I map。范围排序暂存与 solver 暂存均受 reservation 约束。

冷恢复必须枚举可影响投影的 live upper 身份证据；在没有第二份 durable projection 的前提下，不能保证不读任何 SST meta。改进目标是只读取必要独立 meta、每段一次、内存有界，不扫描 data blocks，不构建全量 TableProperties 副本。证据条目量 E 可以大于 live unique keys N，恢复工作按 E 而非 N 报告。

### 11.3 容量迁移与身份区分度重建

同 class 的 grow/shrink 枚举旧投影，按第6节反解 C，重新插入新几何，重绑定该代 handles，并搬运 marker/dirty 闭包。工作 O(槽数+stash+catalog)，无 SST/meta I/O、无 per-key 持久化写。重新打包 AMQ 的宽度变化单独计费，不混称容量迁移。

扩大 U/更换 class seed 时，原槽不能恢复被折叠的完整 I。必须读取该 route 对应 live capsule 段，重新生成 C，恢复所有别名；不能把容量扩大误认为身份区分度也变强。冷/热 route 的 class 规格可不同，均随配置提交，slot 位宽按实际最小容量计费。

插入失败/negative CPU 触发重建有 hysteresis 与工作 credit：grow 达到高水位，shrink 低于独立低水位且满足最小驻留期；class refinement 需要累计足够更新/退化 credit。可选重建不足 credit 时保留原表或可信部分，查询执行有序 AMQ 回退，不阻塞 foreground 写。不能为了尽快“全 trusted”反复全 route 扫描。

### 11.4 缺证据与损坏

Point capsule 损坏而 data/目录/AMQ 有效：禁用相关 clean miss/hint authority，使用完整 placement 文件集合有序回退；仍可保持第4节概率界。要恢复投影，可显式 repair 通过新 iterator 扫描该文件 data 重建 full-I。这是故障修复成本，不纳入正常 resize 的零 I/O承诺。

AMQ 缺失或损坏：不能作为拒绝证据。修复模式用有效精确目录和完整原生可见性回退，或暂停受影响文件读并重建 AMQ；此时明确不具备正常单块概率/负读保证。目录损坏或 data checksum 错误按 Corruption/备份恢复处理。范围证据损坏若无可校验的另一唯一原生负载可重建，则不能返回可能被墓碑遮蔽的值。

常规恢复必须加载全部正常索引后再开放服务；lazy 加载模式只能作为明确的可选运行模式，并报告额外 meta I/O，不宣称完全常驻的读性能。

## 12. 能力边界与正确性回退表

| 情形 | 正确处理 | 正常单块随机界 |
| --- | --- | --- |
| 完整 I 权威命中 | AMQ→链头目录→完整 key/可见性/范围仲裁 | 有 |
| 有最前来源证明的 C / 身份冲突 | 直接查候选，拒绝/不匹配后查后缀 | 有 |
| 无证明的压缩 C hint | 先排除更新来源，再有序 AMQ 查找 | 有 |
| dirty/retired/容量0/投影缺口 | 完整 route 文件集合有序回退 | 有，前提 AMQ/目录/范围正常且 E_route 合格 |
| 目录模型失败 | 全常驻精确目录二分 | 有 |
| snapshot / visibility callback | 新 reader 的原生历史可见性 oracle；必要时续链 | 不承诺 |
| iterator / range scan | internal 合并迭代、完整墓碑聚合 | 不承诺 |
| point 胶囊损坏 | 禁用来源加速，以正常文件索引回退并 repair | 可保留，不能隐瞒 repair 成本 |
| AMQ/目录/范围损坏 | 可证明的修复读取或报错 | 故障模式不承诺，不返回伪缺失 |
| 来源数超过预备宽度 | 发布前准备合格布局/格式升级；无法满足则配置不合格 | 禁止静默取消界限 |
| 旧格式文件 | 迁移 reader 可读旧结构，明确统计；最终全新格式无原生依赖 | 不计作新格式完全替代验收 |

当前 [EpochEngine::Recover](../db/epoch/epoch_engine.cc) 已拒绝 merge_operator 和 user-defined timestamps；本设计不新增这些能力。将来支持 Merge、事务可见性或 timestamp 必须重做版本/概率/空间协议，不能通过通用回退名字宣称已经支持。Get、MultiGet、iterator、oracle、backup/restore、ingest/repair 和工具 reader 都必须认识新格式；未知格式给明确错误。

备份包含 committed Manifest/WAL和引用的新格式 SST，胶囊随文件转移；恢复后重新分配局部 handle。外部 SST ingest 必须具有合格 Comparator、身份协议和完整 custom meta/placement，或由明确的转换步骤建立它们；不能只接纳一份没有胶囊的文件再标 trusted。

## 13. 空间与写放大：统一账本

### 13.1 常驻平均空间

设 N_U/N_B 为各层 SST distinct user-key 条目数，R为来源代表数，S为实际slot数，K为活跃文件数，T为保留范围片段数，γ为成员解倍率，D/H为精确目录/模型与版本入口 bytes。真实账本为：

```text
M_U = S*(tag_bits+handle_bits)/8 + stash + overlay + dirty
      + Σ_f γ_f*s_f*N_f/8 + D_U + H_U + catalogs_U + range_U
M_B = Σ_f γ_f*s_f*N_f/8 + D_B + H_B + catalogs_B + range_B
平均 bits/key = 8*M_U/N_U，8*M_B/N_B
峰值 = 稳态 + pinned旧代 + COW增量 + 构建/打包暂存
```

另报按当前唯一逻辑 key 归一化值，不把同 key 多 SST 副本当作免费稀释。来源表用代表数R计费，不能总是假定 R=N_U；空槽、marker、小route catalog、stash和overlay不可省略。范围片段按 T单独列出其增量和摊到key后的值。

以tag9/handle6、装载率90%、R≈N_U、γ=1.01的合格样例：

此处slot按15-bit真实紧凑存储计费；若四槽bucket实际按64-bit对齐，则每slot是16 bits，来源项变成17.78 bits/key，不能仍报16.67。所有对齐、最小分配和页级COW均以分配字节而非字段位数核算。选择跨word紧凑读取还是bucket对齐是CPU/空间实测取舍。

| 部分 | upper bits/key | bottom bits/key |
| --- | ---: | ---: |
| 来源表含空槽 | 16.67 | 0 |
| AMQ，upper13、bottom9～12列 | 13.13 | 9.09～12.12 |
| 精确目录/模型目标 | 1.5～2.5 | 2.5～3.5；s_B较小时可将剩余空间用于更快目录 |
| 辅助结构示例余量 | 0.5 | 0.5 |
| 合计 | 31.80～32.80 | 12位档15.12～16.12；9位档12.09～13.09，允许增加目录预算 |

γ=1.01需要具体构造达到，不是任意 stock Ribbon 配置的保证；示例余量也不是无界墓碑和旧代的上限。宽度、handle或tag增大后按实际分布重新计算；35/70/140/280来源、handle6/7/8/9和AMQ13/14/15/16时，目录2+辅助0.5的示例为32.30/34.42/36.54/38.66 bits/key。

若每个block平均40个distinct key，精确目录平均8 bytes/block为1.6 bits/key；72 bytes/block则为14.4。生产不可压缩边界下，不能假装仍满足16-bit bottom。先选择4/8 KiB等合格 block size、front coding和分隔键编码，计入定位CPU、读放大和压缩成本；SST保持16 MiB以上，不能靠 tiny SST规避问题。

### 13.2 持久化字节不重计节省

对同一输出流、相同data/range保留政策，记普通point数P、旧dirty去重数Q，旧side framing A_old，旧原生Bloom/index字节 F_old/X_old；新capsule framing A_new，完整持久化AMQ G_new，精确目录D_new。必须核算：

```text
Recovery_new = 4*C + A_new，C为新胶囊distinct-(route,I)数，C ≤ P+Q
Recovery_old = 5*P + 4*Q + A_old
要求 Recovery_new ≤ Recovery_old

New_meta = Recovery_new + G_new + D_new + Range_new + Other_new
Old_meta = Recovery_old + F_old + X_old + Range_old + Other_old
要求累计 New_meta ≤累计 Old_meta
```

第一条仅证明胶囊替代side不膨胀，不能证明整个新索引的WA。point节约的1 byte不能同时支付预备列和另一套checkpoint。16列相对常驻13列按γ=1.01增加约0.379 bytes/upper key；20列增加约0.884，全部计入 G_new。bottom所选s_B列与旧Bloom真实大小及目录差额单独核算。

封口时记录实际编码账单，包括footer/CRC/对齐/Manifest配置、修复和格式升级写。正常路径只有一次数据输出；不新增identity日志、checkpoint周期写、增宽SST改写或第二次Sync。总WA分子包括WAL、Manifest、所有SST/meta、额外临时持久化及迁移字节，不能只看steady-state文件大小。

字节预算不能靠删除需要保留的墓碑、降低upper位宽破坏E_hit_route、降低bottom位宽破坏负读门槛、漏目录或引入原生Bloom回退达成。若实际编码不能满足，修订编码/构造并重新资格验证；这项失败意味着配置/实现未满足用户约束，不能宣称方案验收完成。

一个可核算的编码可行样例：旧Bloom占10 bits/key，旧index和新精确目录均为8 bytes/block、平均40 keys/block，新增固定framing摊0.02 bytes/key且范围负载不变。upper旧meta为 `5+1.25+0.2=6.45` bytes/key，新meta为 `4+16×1.01/8+0.2+0.02=6.24`；bottom使用9位时旧为1.45，新为 `9×1.01/8+0.2+0.02=1.35625`。在这些编码条件下两个层别均不增WA；upper常驻约31.90 bits/key，bottom约11.19，再加速目录也有16位余量。此为条件算例，不是已测出的文件字节；真实directory/framing或旧filter不同必须重算。它避免依赖持续upper节省去补贴bottom的固定膨胀。

冻结默认实现时，将算例替换为所选codec/solver/arena的参数账本：逐项对应实际对象和持久化区域，使用真实γ、装载率、目录基址、framing、旧pin和并发构建峰值；列出正常、积压增宽及小route分布下的预算。理论字节核算与候选测量共同决定参数，最终是否满足32/16、WA及吞吐仍由第16节全路径验收判断。不得将未确定的编码成本继续填成目标值，然后据此宣称实现已可同时满足全部约束。

## 14. 时间、空间与均摊保障

### 14.1 有证明前提的工作上界

| 操作 | 工作上界/保证 | 前提 |
| --- | --- | --- |
| 普通最新hit | hash O(key length)，最多J次AMQ；目录O(log B)比较；期望data块≤1+E_route | 完整新格式、正常range/meta、canonical顺序、全部q有效 |
| missing | 最多J次AMQ；期望data块≤Σq，range查询另计 | 不把同一候选重复探测 |
| 同class容量迁移 | O(S+stash+catalog)，零SST读、零per-key持久化写 | 保留dirty闭包，class不变 |
| 冷恢复/证据重建 | O(E+目录/范围输入+插入工作)，每胶囊段一次 | placement/FIFO catalog可排序，构建有界 |
| iterator | 合并O(log K)每internal步，块访问与版本/墓碑数相关 | 不承诺优于旧范围性能 |
| flush/compaction索引 | 输出流单pass；hash总输入字节线性；GF(2)构造采用已验证的期望线性配置 | 计入失败重试、列数和并发solver临时内存 |

普通hit的 `1+E_route` 期望块数成立，因为每个错误文件至多读一个块。AMQ 假阳性后不为了确认“不在本文件”续读历史链；链头目录已确定存在key的唯一入口，块中无key便继续下个文件。历史oracle可续链但单独统计。

Cuckoo插入限制单事件relocation步数，无法安置时以dirty保正确性。因此单次安装不因随机hash坏实例出现无限搬迁。静态AMQ求解采用分段builder、资源预留和有限单轮工作；失败保留材料重选seed，不发布坏结构。期望线性不等于每次构建都有确定常数时间；必须报告重试尾部及其写吞吐影响。

### 14.2 重建均摊与资源调度

几何grow/shrink用不同阈值，固定增长倍率g>1，不强制倍增；选择g与阈值时把增长后空槽计入平均预算，不把90%触发水位当作全生命周期装载率。一次O(S)迁移由Ω((g−1)S)占用变化或等价credit支付，均摊O(1/(g−1))工作/变化事件；固定g时为O(1)。人为反复resize不享有此界，过小g的维护常数也必须通过写吞吐门槛。

全证据/class重建成本按E收取credit，不假定E=O(R)。积累不足时保留旧class及有序回退；mandatory恢复/首次迁移成本单独计费。后台任务失败或generation变化只返还未用预算，不立即无限重试；累计冲突达到阈值时延后到稳定版本或缩小route任务。不能用“异步”把CPU、读I/O和写退化排除在统计外。

全局reservation同时覆盖solver、投影候选、AMQ打包和旧代pin。可选重建没有预算时延后，foreground flush仍可安装部分可信投影并使用正常AMQ回退。只有当前原生写流本来就需要的资源/stall可作为比较基线；新索引额外引入的stall算写退化。

不可变文件读索引跨Version共享，来源COW仅复制改变部分；不为每次Version复制全部AMQ/目录。长snapshot/iterator导致的原生历史数据与旧投影pin无法在任意持续写输入下同时保证恒定RAM和零写stall；必须报告同负载旧方案峰值与新增峰值，不能把无限pin假设纳入32/16硬证明。

### 14.3 下限与不能伪造的吞吐保障

输出N条记录至少需要Ω(输出字节)工作；无第二份可用身份状态时，冷恢复/提高class区分度需要获取遗漏身份信息，不能一概宣称O(R)且零meta读取。AMQ误差q所需成员空间至少约log2(1/q) bits/key；所选s_B位底层门控接近该项下限，剩余预算支付目录及辅助结构。[BuRR 的说明](https://github.com/lorenzhs/BuRR)给出了这项AMQ下限及紧凑构造背景。

精确有序边界的空间受key/Comparator可压缩性影响，没有对任意字符串的固定几字节/block保证。范围墓碑T、保留历史版本和长pin也有独立空间成本。这些下限决定资格范围，不通过隐藏分母或省略语义消除。

算法O(N)、更少Sync和更小文件都不能证明固定硬件的ops/sec不降。吞吐下限保障分为：已证明的有限工作/字节界；资源调度避免无credit重复维护；Release全路径基准的强制验收。后者不通过则不能将方案投入替代当前方案。负读、持续写吞吐和整体峰值RAM均属于这个门槛，不能降格成可选观察指标。

## 15. route-LSM 相对 leveling 的优势与边界

表内AMQ和精确块目录也能安装到leveling；MMPHF/目录模型本身不是route专属收益。route特有配合为：完整身份权威来源或C最前来源证明可跳过更新文件；可信投影clean miss直接转bottom；同route完整来源集合可配置全路径E_route；compaction tree减少中间输出和静态索引重复构建。

无最前来源证明的压缩C hint仍须内存前缀验证，其导航CPU优势不能凭“通常一个候选”保证。bottom-only占多数时，双方共享的表内收益占比会很大；不能把这部分算作route比leveling更大的新增优势。低WA基座继续保留，但用户要求的更大新增点读收益仍须四组对照证明。

定义 `G_route=QPS(route,new)/QPS(route,current)` 和 `G_level=QPS(level,new)/QPS(level,native)`。必须分别报告严格bottom-only、可信clean miss、完整身份authority、有证明C、无证明C hint、dirty/marker六类，验证G_route>G_level或明确某优化依赖route的权威协议；不能只比较route_new和level_native。

此前Release重新建库基线约route189.7万、level184.4万ops/sec，条件为8线程、72-byte key、24-byte value、无压缩、4 MiB SST、fanout4；SST index Seek约13.7%、block Seek约8.1%。它说明导航值得优化，不能作为本文新格式或生产fanout8/32～64 MiB已实现的成绩。

## 16. 实现替代清单与验收

### 16.1 当前开发准备度

本文足以启动分模块开发与候选验证，尚不足以仅按现有文字完成整套替换并确信满足全部性能约束。职责完整、实现规格冻结和性能验收是三个不同状态；当前达到第一个状态。准备度不以缺乏依据的完成百分比表示。

| 部分 | 已明确的内容 | 开发前仍须落实 |
| --- | --- | --- |
| 点读与版本仲裁 | 完整状态机、终态及回退语义 | 第7.1节上下文/reader接口 |
| 来源投影与同class扩缩容 | 反解、覆盖、证明维护及dirty规则 | 第6.4节布局、arena与install材料 |
| 胶囊与恢复 | 存在性输入、单一事实源、crash语义 | 第3.1/10.4节编码、Manifest及发布流程 |
| 范围/历史读 | 原生可见性、合并及GC闭包 | 第8.1节iterator/聚合器接入与生命周期 |
| AMQ/HashProtocol | 随机模型、无假阴性和来源预算 | 第4.6节具体算法/参数及成本验证 |
| 精确目录 | 链头入口及RAM定位正确性 | 第5.1节真实codec和空间/CPU核算 |
| 并发与资源 | 同Version发布和峰值计费原则 | 第10.4节竞态、增宽与重试流程 |

### 16.2 实现规格冻结与开发顺序

在本单一文档对应章节补齐以下最小规格，不另造一套相互独立的方案：实际树/配置基线；具体AMQ与HashProtocol；目录/文件/胶囊/Manifest字节编码；核心对象接口、所有权及发布状态转换；默认参数与完整成本账本。各项目前仍待落实，不能因列入本节而认为已经完成。

先完成第1.2节基线确认，并优先验证AMQ/哈希和目录编码这两项决定空间、负读与写吞吐可行性的选择；投影、胶囊及接口的独立开发可同步推进。候选不满足联合预算时先收敛参数/实现，不能把问题推迟至全部集成后。规格与候选成本成立后，再依次接入builder/reader、发布与恢复、范围/历史及工具，最后执行同基座四组Release验收。

局部原型和模块正确性通过仅说明该部分可实现；新格式整体替代须包含下面全部职责和门槛。99.573%示例是规定随机模型及来源顺序下的单块概率下界，32/16、写放大、写吞吐及负读不退化尚是未验收目标；强制门槛不等于联合性能可行性已被证明。

### 16.3 旧职责替代与迁移

| 旧职责 | 新职责 | 最终删除/保留 |
| --- | --- | --- |
| point5B side + sealed handle | point32 recovery capsule +代内catalog | 删除持久化handle/claim floor/adopt replay |
| 所有resize遍历route全部SST | 同class内存枚举；证据修复/class refinement读胶囊 | 删除容量变更的强制fanin |
| per-key rank residual | 精确链头块目录+可选RAM模型 | 删除残差及依赖它的试读 |
| 原生Bloom/index及skip_filters捷径 | 自定义AMQ/目录准入 | 新格式完全删除原生依赖 |
| 单独side范围副本 | 唯一range负载+route完整性目录 | 保留原生范围语义与GC闭包 |
| 全量TableProperties恢复缓存 | 独立meta流式decoder | 删除所有胶囊展开常驻副本 |
| 原生Version/WAL/compaction tree | 同一事实来源和树 | 保留 |

迁移分为新reader可读、builder输出新格式、install使用新catalog、恢复/resize新协议、全部工具覆盖、最终新库无原生meta六个步骤。混合格式仅是迁移阶段，不是新方案能力回退。生产完全替代验收必须重新建库，且扫描live SST证明无原生Bloom/index和旧side point5B。

混合HashProtocol的route不对旧I胶囊做数值转换，不发布跨协议trusted clean miss/最前来源证明；使用完整原生可见性及各自reader回退，直到live point文件全部采用新协议后由新胶囊重建。自然flush/compaction完成转换，不额外引入强制重写；主动全库转换的读写字节单列，不保证静止旧库在零额外写条件下立刻变成全新格式。迁移期旧reader的Bloom/index依赖属于旧格式，不能算作最终方案的隐藏fallback。

正确性验收覆盖：full-I碰撞与C别名、更新/删除/并发flush-compaction、hint包含旧同key的前缀验证、跨块多版本、dirty/retired、grow/shrink固定点反解、class refinement、正反向iterator、snapshot、边界裁剪、宽DeleteRange、墓碑GC闭包、多CF/原子Version提交，以及第10节每个crash cut。异常路径验证“不返回伪NotFound/旧值”，不能只验证没有崩溃。

### 16.4 全路径验收

性能验收用Release、重新建库、fanout8/六层、32/64 MiB SST、4/8 KiB block；block cache关闭，正常全部读元数据常驻。四组采用相同数据、压缩、线程、snapshot/墓碑分布和drain标准。至少报告：

| 项目 | 强制通过条件 |
| --- | --- |
| 随机化读界 | 每个正常pinned route有效E_hit_route<0.005；bottom的唯一/最后证明不成立时增加其错误候选项；多seed验证实际非成员行为，无假阴性 |
| 实际hit | 请求加权多块率<0.5%，最低不能达到1%；报告各来源分支，不用sampled诊断计数替代精确测量 |
| 内存 | 完整账本平均大致32/16；unique-key归一化、range增量、旧代/构建峰值均公开；不劣于同负载当前方案 |
| 写字节 | 新capsule≤旧side，全部累计WA≤当前route；另报与leveling比较 |
| 写吞吐 | 持续写+drain ops/sec≥当前route，索引求解/宽列/重建的资源争用包含在内 |
| 负读 | bottom-only、范围内/外missing、C alias、marker/dirty和积压路径吞吐/尾延迟均无退化 |
| 相对新增优势 | 四组与分支增益，验证route专属机制和G_route/G_level |
| 完全替代 | Get/oracle/iterator/恢复/工具全部只用新格式；无隐藏原生Bloom/index fallback |

预算或性能不通过时，修订构造/编码后重做相关门槛；不能通过把正常dirty、积压、负读或宽墓碑移出统计来宣布合格。设计完成不等于实现验收完成。

## 17. 总审核结论与证明边界

本次审核按“读取准入—版本仲裁—同代发布—恢复证据—成本账本”的同一协议检查，而非分别给每个功能一个不相容方案。

| 审核项 | 发现并已在设计中修正的关键点 | 结论 |
| --- | --- | --- |
| 最新正确性 | full-I强有效性不自动传给压缩C；独立最前来源证明，无证明时读块前排除更新来源 | 已闭合操作规则及证明维护，第6/7节 |
| 单块概率 | 所有错误来源union bound，覆盖100%回退；不把真实旧key成员计为假阳性；正常bottom不消耗hit误读预算 | 条件概率证明成立，第4/5/6/7节 |
| 多版本块定位 | 物理首key目录不一定等于链头目录；显式head-bearing块映射 | 已定义唯一正确入口，第5节 |
| 范围/删除 | 范围完整性独立于point，保留sequence及半开裁剪和GC闭包 | 语义闭合，第8/9节 |
| 持久化 | EpochDelta不是durable log；handle由Version上下文推导，不再每key写入 | 单一提交源，第2/10节 |
| 冷恢复与resize | 冷恢复仍需身份信息；固定class容量迁移可内存枚举，区分度提升须重读 | 信息不丢失，第6/11节 |
| Dirty迁移 | 旧dirty桶不能直接复制到新几何或丢弃；保守class闭包/Untrusted | fail-closed正确性，第6/11节 |
| WA | 省下point1byte不能重花；预备列及完整目录计入全部meta | 核算约束完整，第13节 |
| 均摊 | 容量迁移以变化credit支付；全证据重建按E计费，不假定E=R | 已给前提与界，第14节 |
| 哈希契约 | 当前两个SlabHash word不是独立guard；新协议明确输出契约、seed、迁移及摘要碰撞重试 | 第4/16节，未将实际mix当成数学证明 |
| 构建RAM | I32去重替代full128/witness材料，组solver有界；空槽与对齐真实计费 | 第4/10/13/14节，仍须同负载峰值验收 |
| 六层拓扑 | projection4096与bottom32768分离，共享索引及范围负载，不新增upper输出 | 第1节定义及接口迁移要求 |
| 实际吞吐 | 更少字节和线性构造不能证明ops/sec；强制current-route对照门槛 | 不伪称实测通过，第14/16节 |
| route增益 | generic SST收益不独占；C路径前缀CPU及bottom-only分布纳入四组 | 机制与验证分开，第15节 |
| 故障边界 | 损坏/旧格式/不支持Comparator不是正常概率例外 | 回退与拒绝明确定义，第12节 |
| 实现准备度 | 完整协议不等于具体算法、编码及并发接口已冻结；条件算例不证明联合性能可行性 | 第1.2/3.1/4.6/5.1/6.4/7.1/8.1/10.4/16节，允许模块开发，全面替代前需补齐规格并验收 |

设计层面已给出覆盖全部职责的替代体系，不再依赖旧side-block实现承担未定义职责；具体算法、字节编码、接口与发布流程仍待实现规格冻结。可证明的是正常合格格式下的正确性规则、随机化单块上界、无额外per-identity日志和同class容量迁移的零SST读取；平均32/16、总WA不增、负读/写吞吐不降及更大的route新增增益仍需具体编码和Release验收。它们是不可放松的落地门槛，未实现前不得写成已经得到的性能结论。

### 17.1 本次审核的已执行验证

核对了当前源码的5-byte point/4-byte dirty、48/44-byte framing、EpochDelta非持久化、range覆盖使用严格t>p、Merge/timestamp拒绝，以及route_count/PathPartition现状。并执行独立模型/数值检查：

| 检查 | 结果及范围 |
| --- | --- |
| 反射槽位反解 | 136154次通过，含非2幂桶数、固定点、tag0及容量变化 |
| 跨块链头目录 | 24069个存在key通过，含长版本链及纯续链块 |
| 静态C最前来源 | 600个随机文件布局通过，覆盖class别名和候选包含旧同key的情形 |
| 增量证明维护 | 107895个可证明class状态通过，覆盖flush与连续输入、多输出compaction；跨未消费来源按协议取消证明，不假装此模型证明任意树变换 |
| 生产路由公式 | 全部32768个bottom leaves通过，对应4096个共享projection scopes |
| 误读与字节算例 | 保守/精确union预算、16/20列支持边界及upper6.45→6.24、bottom1.45→1.35625 bytes/key算例通过 |
| 构建材料与胶囊覆盖 | 40000个紧凑word反解通过，保留I32低位和guard；2000个scoped去重布局通过，含跨route同I及I32=0 |
| 文档结构 | 章节、围栏、本地源码链接及要求主题核对；最终文件单独检查空白和引用 |

以上验证是设计模型和源码契约审核，不是新reader、新哈希实现或Release生产性能测试。未实现的性能门槛保持未验收状态；本文不以模型通过代替它们。

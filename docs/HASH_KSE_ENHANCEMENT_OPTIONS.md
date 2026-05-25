# Hash KSE 增强方案对比（V1.1）

## 背景

这份文档整理的是“增强当前 hash KSE 语义”的候选方向，目标是在不破坏正确性的前提下，支持更强的压缩空间、减少重叠、减少墓碑与旧版本滞留的 compaction 能力。

当前实现的关键约束：

- 全局只有一个 `hash_fanout`。
- KSE epoch 由各逻辑层文件数计算：`epoch = sum(n_i * fanout^i)`。
- 非倒数第二个 hash logical level 只允许 FIFO 队头 `fanout` 个文件做 scatter。
- 倒数第二层到 bottom 允许 FIFO 队头 `k * fanout` 个文件做 compaction。
- 分区内文件默认是“等权 FIFO 队列”，`Locate()` 只依赖计数，不依赖更细粒度元数据。

这些约束让当前实现简单、高效，但也带来了明显的 steady-state 残留，尤其在 `fanout=4` 时，中间层会保留大量非底层 SST、旧版本和墓碑。

相关代码入口：

- [util/kse_helper.cc](/home/cky/h-rocksdb/util/kse_helper.cc)
- [util/hash_tree_routing.h](/home/cky/h-rocksdb/util/hash_tree_routing.h)
- [db/compaction/compaction_picker_hash.cc](/home/cky/h-rocksdb/db/compaction/compaction_picker_hash.cc)
- [db/version_set.cc](/home/cky/h-rocksdb/db/version_set.cc)
- [util/hash_cuckoo_filter_manager.cc](/home/cky/h-rocksdb/util/hash_cuckoo_filter_manager.cc)

V1.1 说明（融合式改进，不替换原结构）：

- 保留原文的 A-H 全量对比结构和详细分析。
- 将评审中有价值且与代码一致的点并入正文，包括：
  - `fanout=4` steady-state 的量化基线；
  - A 方案的 epoch/delta/Locate 公式、溢出边界、并发 install 不变量；
  - flush 路径、filter/manifest 兼容迁移策略；
  - E/C/H 的边界条件细化。
- 对评审里不够准确或过度泛化的表述（例如把当前 Locate 简化成纯 O(1)）做了修正后再吸收。

## 目标

主目标：

- 降低 hash 模式下的总 SST 大小与 SST 个数。
- 降低中间层旧版本、墓碑、重叠带来的空间放大。
- 在正确性不退化的前提下，尽量保住或提升前台 ops。

次目标：

- 控制实现规模，不做无边界的大重构。
- 尽量支持分阶段落地。
- 将恢复、manifest、filter 状态、调试复杂度纳入设计评估，而不是只看理论能力。

## 非目标

- 直接退化成普通 leveled compaction。
- 用实验性 hack 牺牲 KSE / filter / recovery 正确性换 benchmark 分数。
- 只靠参数 sweep 解决结构性空间问题。

## 评估维度

每个方案统一从以下维度评估：

- `能力上限`：该方案最多能支持到什么 compaction / 重编组能力。
- `空间收益`：降低 SST 总大小、SST 个数、非底层残留的潜力。
- `空间成本`：为了支持该 KSE 语义，需要额外引入多少元数据、索引、coverage 状态、filter 状态；是否会显著放大内存、manifest、SST 附带信息，甚至让 cuckoo filter / generation store 的空间成本成倍增长。
- `ops 上限`：该方案是否有现实机会在空间下降的同时不损失前台 ops，甚至提升。
- `正确性风险`：KSE、filter、manifest、恢复、重启后重建状态出错的风险。
- `实现复杂度`：代码和测试改动规模。
- `维护成本`：后续继续演进、排查线上问题、恢复兼容、调试成本。
- `落地友好度`：是否适合分阶段实现。

这里特别强调：**不能只因为某个方案理论能力强就采纳它。维护成本高、恢复语义难、线上定位难，本身就是重要负担。**

## 维护成本具体看什么

本文中的“维护成本”不是一句泛泛的主观评价，而是至少包含下面这些实际负担：

- `元数据负担`：是否要长期维护新的 SST 字段、manifest 字段、内存态索引或额外账本。
- `不变量负担`：系统里需要长期保证的语义规则是否明显变多，是否更难证明“任何 compaction 后都成立”。
- `恢复负担`：重启恢复、manifest replay、版本重建时，是否要恢复更多派生状态，是否更容易出现线上只在恢复路径暴露的问题。
- `调试负担`：出现错路由、错清理、错过滤、错安装时，是否能从现有日志和元数据直接解释，还是需要回放复杂隐式状态。
- `演进负担`：以后再加新的 compaction 行为、调度策略、filter 逻辑时，是否必须同步修改多套语义层。
- `测试负担`：单测、回归测试、崩溃恢复测试、兼容性测试是否会成倍增长。

因此，本文不会因为某个方案“理论上最强”就给出高推荐。**采纳优先级取决于：收益是否足够大，以及这些收益是否值得长期背负对应的维护成本。**

## 空间成本具体看什么

本文中的“空间成本”单独评估，避免把“空间收益高”误读成“实现代价也低”。这里主要看：

- `文件元数据膨胀`：每个 SST 是否要新增常驻字段，例如 span、coverage 区间、generation、segment 描述等。
- `manifest 膨胀`：VersionEdit / MANIFEST 是否需要持久化更多字段，是否会明显拉大日志与恢复输入规模。
- `内存态索引开销`：VersionStorageInfo、partition 辅助索引、coverage 索引、逻辑片段索引是否显著增大常驻内存。
- `filter 附带开销`：是否需要让 cuckoo filter、generation store、partition filter 保存更多状态，或引入额外 side metadata。
- `恢复期临时开销`：重启 replay、索引重建、filter 恢复时是否需要额外临时内存。

这里特别强调：**不能因为某个 KSE 更强，就接受它把 filter / 索引 / 元数据空间抬到原来的数倍。**  
如果一个方案的空间收益主要来自“多花很多额外元数据空间换来的可调度性”，那它的综合价值要打折。

## 当前基线与倍率估算模型

为了避免“空间成本”停留在主观印象，下面给出本文统一使用的理论基线。

### 1. 当前 filter 条目基线

当前 hash filter 的核心类型是：

- [util/hash_filter_types.h](/home/cky/h-rocksdb/util/hash_filter_types.h)
  - `CuckooFilter<uint64_t, 16, KSE, ...>`
- [util/cuckoofilter/singletable.h](/home/cky/h-rocksdb/util/cuckoofilter/singletable.h)
  - tag 为 16 bit
  - `UserData = KSE`，而 `KSE` 本体是 16 bit

因此，**当前每个 filter 槽位的理论有效载荷**可以近似看成：

- `16-bit fingerprint + 16-bit KSE = 4 B / entry`

忽略 bucket padding、power-of-two rounding 和对象头之后，若某方案把每条 filter entry 的附带状态增加 `x` 字节，则：

- `filter_entry_ratio ≈ (4 + x) / 4`

典型值：

- 多 2B：`1.5x`
- 多 4B：`2.0x`
- 多 8B：`3.0x`

所以，**凡是需要在 cuckoo filter 每条 entry 旁边再挂 4B~8B 状态的方案，都要高度警惕**，因为它们很容易把 filter 空间直接拉到 `2x~3x`。

### 2. 当前每文件 hash 元数据基线

从 hash 语义角度，当前每个文件最核心、已持久化的增量元数据主要是：

- `epoch_number`：8B
- `logical_level`：4B

也就是大致：

- `12 B / file`

这还没有算 VersionEdit tag/varint 编码的少量额外开销，但足够拿来做理论倍率。

如果某方案额外给每个文件增加 `y` 字节 hash/KSE 相关元数据，则：

- `file_hash_meta_ratio ≈ (12 + y) / 12`

典型值：

- 多 2B：`1.17x`
- 多 4B：`1.33x`
- 多 8B：`1.67x`
- 多 12B：`2.0x`

### 3. 额外索引/账本的系统倍率

有些方案不一定把状态直接塞进 filter entry 或文件元数据，而是引入额外 side index / delta ledger / logical index。  
这类方案更适合这样估算：

- 若每个 live key / filter entry 还要常驻 `z` 字节 side-state：
  - `filter_subsystem_ratio ≈ (4 + z) / 4`
- 若每个 live file 还要常驻 `w` 字节 side-state：
  - `file_subsystem_ratio ≈ (12 + w) / 12`

因此：

- `z = 4B` 时，filter 子系统约 `2.0x`
- `z = 8B` 时，filter 子系统约 `3.0x`

这也是为什么本文会对需要“可重建逻辑索引”或“复杂 coverage 索引”的方案给出很高的空间成本评级。

## F4/L4 steady-state 量化基线（V1.1 新增）

为了避免“空间收益=高/中/低”只停留在定性表述，这里给出 `fanout=4, num_levels=4` 的统一基线。

### 1. 理论质量上限与 backlog 指标

设：

- `f = 4`
- `num_hash_levels = num_levels - 1 = 3`
- `one_round = f^num_hash_levels = 64`

在理想 steady-state 下，每层每路径非底层文件数接近 `f - 1 = 3`，对应：

- `ideal_mass = Σ((f-1) * f^i), i=0..2 = 3*(1+4+16)=63`

这个值与 `one_round=64` 非常接近，意味着：

- `f=4` 下只要任一层路径文件数超过 `f-1`，很快就会累积成可观察的中层 backlog。

现代码中的 hash compaction score 也在显式计算该风险：

- `excess(path) = Σ max(0, n_i(path) - (f-1)) * f^i`
- 见 [db/version_set.cc](/home/cky/h-rocksdb/db/version_set.cc)

### 2. 现有实验快照（来自 four_angles_result）

基于 [four_angles_result.md](/home/cky/h-rocksdb/four_angles_result.md) 的 `F4/L4` 数据：

- `leveling` vs `hash_no_filter` 的 `LiveSST大小` 比值约 `1.13x ~ 2.25x`
- `leveling` vs `hash_no_filter` 的 `LiveSST数` 比值约 `2.48x ~ 4.14x`
- `hash_no_filter` 的非底层文件残留（四个角度）分别约：
  - `136`（Hash-0:8 + Hash-2:128）
  - `224`（Hash-1:32 + Hash-2:192）
  - `40`（Hash-0:8 + Hash-1:32）
  - `32`（Hash-1:32）

结论不是“hash 一定比 leveling 差”，而是：

- 当前 hash 语义在 F4/L4 下确实存在“容易形成非底层残留峰值”的结构性风险；
- 是否触发峰值强依赖负载形态和 compaction 时机。

### 3. 不增强的基线风险

如果保持现状不做 KSE 增强，主要风险是：

- 在高 churn 或 write-heavy 周期，中层残留可能显著抬高 `SST count`，放大读放大与元数据开销；
- 仅靠调参数（如 filter 容量）通常难以彻底消除由“等权 FIFO 计数语义”导致的结构性残留。

## 采纳原则

对当前目标而言，一个方案至少要同时满足下面几条，才值得优先做：

- 能明显降低 SST 总大小、SST 个数，或者明显降低中间层版本/墓碑滞留。
- 有现实机会保持 `F4/L4` 当前 ops，不是只在理论上“也许更快”。
- 正确性边界可解释，可验证，不需要引入过多隐式状态。
- 维护 KSE 的额外代价可控，不会让后续排障、恢复、继续演进显著变难。

如果某个方案能力很强，但只能以明显更高的维护成本换来有限收益，那么它就不应排在前面。

## 16-bit KSE 与无 IO 精确定位前置筛选

本文所有保留方案都满足下面三个硬约束：

1. `KSE` 本体必须继续保持 16-bit
2. 从 `cuckoo filter` 返回的信息，必须能在**不做额外 IO**的情况下精确定位对应 SST
3. 所有与 `filter_capacity` / live filter entries 同阶放大的状态，空间开销相对当前实现最多只能到 `1.5x`

这里第 2 条要特别澄清：

- **允许** filter 在 `16-bit KSE` 之外，再返回一个很小的第二身份
- 但这个第二身份必须仍然满足第 3 条，也就是不能把同阶空间开销推到 `1.5x` 以上
- **不允许** 为了从 KSE 精确落到 SST，再去查额外磁盘索引、generation store、外部逻辑索引，或者任何其他 IO 路径

因此，这里真正最危险的额外内存项，通常不是 per-file 元数据，而是：

- `filter_entry` 本身
- 或任何与 live key / live entry 同阶的 side-state

因为它们都会被 `filter_capacity` 线性放大。  
按当前基线 `4B / entry` 计，`1.5x` 上限意味着：

- 总体上限约 `6B / entry`
- 也就是额外同阶状态最多还能增加约 `2B / entry`

按这个标准重新筛过后：

- 保留：`A / C / E / F / H`
- 直接淘汰：`B / D / G`

淘汰原因：

- `B. Partition-delta KSE`
  - 很容易引入与 live key 同阶的 delta ledger，稳态或热态空间都不稳，超 `1.5x` 风险大
- `D. Overlap-aware path KSE`
  - 路径 hint / side-state 很容易把同阶空间推到 `2x~3x`
- `G. Rebuildable logical-index KSE`
  - 精确定位依赖额外逻辑索引，且这套索引本身很容易形成 `3x~5x` 的同阶开销

## 总表

| 方案 | 核心思路 | 最多可支持的能力 | 空间收益 | 空间成本 | ops 上限 | 正确性风险 | 实现复杂度 | 维护成本 | 落地友好度 | 结论 |
|---|---|---|---|---|---|---|---|---|---|---|
| A. Per-file span KSE | 每个 SST 带 `epoch_span`，`Locate()` 按带权 FIFO 前缀和定位 | 当前 scatter、penultimate drain、同层自合并、后续有限 overlap | 高 | 低 | 中到高 | 中 | 中 | 中 | 高 | 最推荐的一阶段地基 |
| C. Segment KSE | 分区语义单位从“文件”升级为“带权 segment” | 同层自合并、受约束 overlap、部分跨层重编组、未来更多 drain 策略 | 很高 | 中到高 | 高 | 高 | 高 | 高 | 中 | 仅在不引入 >2B/entry hint 时保留 |
| E. Level-profile KSE | 每层独立 fanout / weight profile | 分层 fanout 的 scatter / drain；本身不直接解决自合并 | 中 | 低 | 中 | 中 | 中到高 | 中 | 中 | 拓扑增强器，不是单独解法 |
| F. Generation-tag KSE | KSE 负责粗粒度 epoch，generation/ordinal 负责细粒度文件身份 | 当前动作、同层自合并、有限 overlap | 中 | 中 | 中 | 中到高 | 中 | 中到高 | 中 | 仅在第二身份可压到 <=2B/entry 时保留 |
| H. Fanout-decoupled coverage KSE | KSE 改为显式维护逻辑覆盖区间/质量，`fanout` 只作为物理拓扑或输出 shaping 参数 | 理论上支持任意数量文件参与 compaction、同层 merge、跨层 merge、受约束 overlap、动态输出数 | 很高 | 高 | 中到高 | 很高 | 很高 | 很高 | 低 | 仅在不引入同阶 side index、且无 IO 精确定位时保留 |

## 详细方案

### A. Per-file span KSE

#### 核心思路

给每个 hash SST 增加一个显式字段，例如 `hash_epoch_span`。  
当前“每个文件等权”的模型，变成“每个文件代表一定 epoch 质量”的带权 FIFO 模型。

典型约定：

- flush 输出：`span = 1`
- scatter 输出：`span = 输入 span 之和`
- 同层自合并输出：`span = 输入 span 之和`

`Locate()` 不再按固定 `fanout^level` 直接除，而是按分区内文件 span 的前缀和查找落点。

#### 最多可支持的能力

- 当前 FIFO-prefix `fanout` 文件 scatter
- 当前 penultimate -> bottom 的 `k * fanout` drain
- 同层 FIFO-prefix `fanout` 文件自合并
- 同层 FIFO-prefix `k * fanout` 文件批量自合并
- 后续有限度 overlap compaction，只要 overlap 后输出仍能维护 weighted FIFO span 守恒

#### 优点

- 非常适合先支持“同层自合并”
- 显式状态在 SST 上，恢复和调试都比隐式 delta 更清楚
- 对现有 `F4/L4` 拓扑最友好，最有机会在不明显伤 ops 的情况下减少碎片和多版本残留
- 是后续扩展 overlap 的自然台阶

#### 代价与风险

- `FileMetaData`、VersionEdit、manifest、恢复逻辑都要加字段
- `Locate()` 逻辑从“按计数推索引”升级为“按 span 前缀和推索引”
- filter 迁移要跟新的文件身份模型保持一致

#### 维护成本判断

中等。  
它的优势是“状态显式”，后续 debug 和线上解释能力较强；劣势是会永久引入一个新的核心元数据字段，所有与文件生命周期相关的代码都要理解它。

具体看：

- 元数据负担：中等，新增字段但语义直观
- 恢复负担：中等，需要 replay / rebuild 理解 span
- 调试负担：中低，问题通常能从文件元数据直接看出来
- 演进负担：中等，后续同层 merge / 受限 overlap 都还能复用这套语义

#### 空间成本判断

低。  
它通常只需要给每个文件增加一个很小的显式字段，例如 `epoch_span`，不会天然要求 cuckoo filter 额外保存一整套新索引。

具体看：

- 文件元数据膨胀：低，通常是每文件 1 个小字段
- manifest 膨胀：低，VersionEdit 多一个轻量字段
- 内存态索引开销：低，最多是读取后保存这个字段
- filter 附带开销：低，通常不要求 filter 结构级扩容

理论倍率：

- 若 `epoch_span` 用 `uint16_t`：`file_hash_meta ≈ (12 + 2) / 12 = 1.17x`
- 若 `epoch_span` 用 `uint32_t`：`file_hash_meta ≈ (12 + 4) / 12 = 1.33x`
- `filter_entry ≈ 1.0x`
- `filter_subsystem ≈ 1.0x`

这是本文里最“省空间”的增强方案之一。

#### A 中“有限度 overlap”的具体限制

这里的“有限度 overlap”不是指可以像完全自由的 leveled overlap compaction 那样，任意挑一批重叠文件然后随意重写。  
在 `span-KSE` 下，它至少要满足下面这些限制，否则只靠 `16-bit KSE + 内存态元数据` 就无法稳定、无 IO 地精确落到 SST。

1. `span 必须可守恒`
   - 输入文件的 `span` 总和必须等于输出文件的 `span` 总和
   - 不能出现 compaction 后凭空新增或丢失逻辑质量

2. `每个输出文件都必须对应一个连续的逻辑 span 区间`
   - 不能让一个输出文件同时承载两个离散的旧 span 片段
   - 否则 `Locate()` 无法只靠前缀和稳定解释

3. `同一条 hash path 上，非底层文件的 span 顺序不能被打乱`
   - 允许合并、允许收缩文件数
   - 但不允许把时间上较老的 span 块搬到较新的 span 块后面

4. `对任意 (KSE, user_key)，同一 span 区间内非底层至多只能有一个可解释候选 SST`
   - 不同 span 区间之间可以共存并按顺序定位
   - 但在同一 span 区间内，如果还存在不可分流的 key-range 重叠，就不再能无 IO 精确定位

5. `overlap 的输入集合必须能压缩成一个或少数几个连续 span 块`
   - 如果 overlap 输入在逻辑时间线上是离散、交错、跨多个不连续块的，就不适合 `span-KSE`
   - 这种情况更接近 `coverage-KSE` 或逻辑索引方案的适用范围

换句话说，A 方案能支持的 overlap，更接近：

- “对一个连续逻辑时间窗口做 compaction，并保持窗口内顺序不变”

而不是：

- “把任意重叠输入拿出来，按 key-range 自由重写成全新布局”

#### A 的“受限率”大概有多少

这个问题没有单一固定百分比，要看你怎么定义“自由度”。

如果按**输入选择自由度**来度量，可以给一个很直观的理论上界：

- 假设某一条 path 上有 `n` 个候选文件
- 完全自由的 overlap 允许选择任意非空子集，数量是：
  - `2^n - 1`
- `span-KSE` 若只允许选择“连续 span 窗口”，合法输入集合数量大致是：
  - `n * (n + 1) / 2`

因此，相对自由 overlap 的理论选择率约为：

- `r(n) = [n * (n + 1) / 2] / (2^n - 1)`

几个例子：

- `n = 4` 时：`10 / 15 = 66.7%`
- `n = 8` 时：`36 / 255 = 14.1%`
- `n = 12` 时：`78 / 4095 = 1.9%`
- `n = 16` 时：`136 / 65535 = 0.21%`

这说明一件事：

- **如果把对比对象设成“任意子集都能拿来 overlap”**，那么 `span-KSE` 的受限率是非常高的，合法输入空间会随 `n` 增大而迅速缩小。

但这个比较也偏悲观，因为真实 compaction picker 本来就不会枚举任意子集。

如果按**更接近实际的 leveled overlap closure**来度量，那么可以更务实地理解成：

- 当 overlap closure 对应的是一个连续 span 块时，`A` 基本可以做
- 当 overlap closure 横跨多个离散 span 块、或者 compaction 后会把同一逻辑时间块打散成交错布局时，`A` 基本不能做

所以从工程直觉上看：

- 对“连续窗口式 overlap”，`A` 的支持率可以很高
- 对“自由重写式 overlap”，`A` 的支持率会很低

这也是为什么我把它叫“后续**有限度** overlap”，而不是“真正通用的 overlap”。

#### A 的 epoch / delta / Locate 公式细化（V1.1 新增）

在 `span-KSE` 下，建议把“按文件计数”改为“按带权质量”统一表达。

设某 key 的 path 上，第 `i` 层总 span 质量为 `m_i`，则：

- `epoch16 = (Σ(m_i * fanout^i)) & 0xFFFF`
- `one_round = fanout^(num_hash_levels)`
- `delta = (epoch16 - kse) & (one_round - 1)`

Locate 的层边界由：

- `D_i = Σ(m_j * fanout^j), j=0..i`

决定。实现上建议：

- 保持当前“先按层判断，再定位层内文件”的流程；
- 但层内定位由“按索引”改为“按 span 前缀和”。

另外需要明确一处现实细节：

- 当前 `Locate()` 并非严格数学意义上的纯 O(1)，它至少要遍历 hash levels（上界很小）；  
- `span-KSE` 第一版若每次线扫层内文件，复杂度会变成 `O(num_hash_levels + files_in_partition)`；
- 因此更推荐在 `VersionStorageInfo` 构建 per-partition prefix-sum，定位用二分，避免热路径退化。

#### A 的 16-bit 边界与 span 溢出策略（V1.1 新增）

需要同时处理三类边界：

1. `one_round` 边界  
   - 仍必须满足现有 16-bit 几何约束（例如 `fanout=4` 时 hash levels 不能让 `f^L` 超过约束上限）。

2. 单文件 span 边界  
   - 不建议首版使用 `uint16_t span`，因为多轮 scatter/self-merge 后易溢出；
   - 更稳妥是 `uint32_t span`，并用 64-bit 临时变量做乘加。

3. 质量累计边界  
   - epoch 仍最终折叠到 16-bit；
   - 但内部计算必须避免隐式截断，并在 install 校验阶段检测异常增长（防止“静默回绕”）。

#### A 的并发 compaction 与 install 语义（V1.1 新增）

这里要区分“计算并发”和“版本发布”：

- compaction 作业可并发执行；
- 但版本发布经 `LogAndApply` 串行生效，flush 结果也通过 `TryInstallMemtableFlushResults` 串行提交。

对应地，A 方案最关键的不是先加 partition 锁，而是补齐 install 不变量：

- `span 守恒`：输入 span 总和 = 输出 span 总和（按目标分区分别校验）；
- `顺序可解释`：install 后 path 内文件仍可线性化解释；
- `manifest 可重建`：replay 后能重建一致 span 视图。

#### A 的 flush 路径与元数据赋值（V1.1 新增）

现有路径要点：

- flush 文件先分配 `epoch_number`
  - [db/flush_job.cc](/home/cky/h-rocksdb/db/flush_job.cc)
- 写表时每个 key 的 KSE 来自 `ComputeEpochFromVersionStorage()`
  - [db/builder.cc](/home/cky/h-rocksdb/db/builder.cc)

建议的 A 方案最小改法：

- 保持 `epoch_number` 语义不变（避免牵连现有排序/兼容逻辑）；
- 新增 `hash_epoch_span`，flush 输出固定写 `1`；
- compaction 输出写 `sum(input spans)`；
- KSE 仍 16-bit，不改 filter entry 位宽。

#### A 的 filter / manifest 兼容迁移（V1.1 新增）

建议采用“在线渐进迁移”，避免强依赖 offline rebuild：

1. `dual-read`：允许旧格式（count-KSE）和新格式（span-KSE）共存读取；
2. `new-write`：新 flush/compaction 文件全部写 span 字段；
3. `drain-upgrade`：依赖常规 compaction 渐进替换旧文件。

实现上建议：

- 在 manifest 新增轻量布局版本字段（如 `kse_layout_version`）；
- Locate 按文件版本分派解释路径，避免在混合期做隐式推断。

#### A 的 bottom 边界（V1.1 新增）

为了避免“非底层 miss 后 bottom 是否必查”的语义模糊，建议补一条可校验约束：

- 对任意 path，非底层可解释的逻辑质量窗口必须可被显式界定；
- 若 KSE 不落在该窗口，必须进入现有 bottom key-range 路径。

这条约束不要求重写 bottom 组织方式，但能把 A 的边界条件讲清楚，减少线上歧义。

#### 结论

这是我最推荐的第一阶段方案。  
能力足够强，风险和维护成本都在可控范围内。

### B. Partition-delta KSE

> 按本文当前硬约束，此方案已淘汰：主要原因是与 live key 同阶的 delta ledger 很容易超过 `1.5x` 空间上限。

#### 核心思路

不直接改每个文件，而是在 partition / logical level 上维护额外的 delta 状态，KSE 解释时把这些 delta 叠加进去。

#### 最多可支持的能力

- 当前 scatter / penultimate drain
- 一部分同层自合并
- 一部分 overlap compaction
- 某些局部路径重编组

但它不适合频繁、复杂、长期积累的任意重编组。

#### 优点

- 少改文件元数据本身
- 表面上看可能比 span 更轻

#### 代价与风险

- 状态隐式：一个 key 的语义不再只由文件状态决定，还依赖分布式 delta ledger
- 恢复和 manifest 重建复杂
- 排查线上问题时，很难快速判断“是文件状态错了，还是 delta 状态错了”

#### 维护成本判断

高。  
这类隐式状态方案，理论上很好看，工程上很难长期维护。

具体看：

- 元数据负担：表面较低，但隐式状态负担高
- 恢复负担：高，delta replay 和主状态一致性难保证
- 调试负担：高，问题往往无法从单个 SST/VersionEdit 直接解释
- 演进负担：高，每加一种 compaction 行为都可能引入新的 delta 规则

#### 空间成本判断

中到高。  
单个文件未必增很多字段，但系统容易额外背一套 partition / level delta ledger，这些账本既可能常驻内存，也可能推动 filter/generation store 保存额外辅助状态。

具体看：

- 文件元数据膨胀：低到中
- manifest 膨胀：中，可能需要持久化额外 delta
- 内存态索引开销：中到高，delta ledger 需要常驻
- filter 附带开销：中，容易引入辅助映射

理论倍率：

- 若仅文件上多 2B~4B 标记：`file_hash_meta ≈ 1.17x~1.33x`
- 若常驻 delta ledger 为每个“被重写 key”再存 16B~24B 操作状态：
  - 热路径临时 `delta_state / entry ≈ 4x~6x` 于当前 `4B` filter entry 基线
- steady-state `filter_entry` 可以维持 `1.0x`
- 但 `filter_subsystem` 在 compaction / install 热区可能达到 `1.5x~3.0x`

它的问题不在单个 SST，而在“隐式账本”很容易吞掉额外内存。

#### 结论

不推荐优先采用。  
除非非常明确想避免给 SST/manifest 增字段，否则不如做显式 span。

### C. Segment KSE

#### 核心思路

把 partition 的语义单位从“文件队列”升级成“带权逻辑 segment 队列”。  
文件只是 segment 的物理承载体，不再是 KSE 语义里的唯一基本单元。

#### 最多可支持的能力

- 当前 scatter / penultimate drain
- 同层自合并
- overlap compaction
- 部分非严格等权的 split / merge
- 更丰富的 drain 策略

#### 优点

- 理论能力很强
- 能比较自然地表达后续更多 compaction 行为
- 如果 hash compaction 要长期演进，这是很扎实的中长期架构

#### 代价与风险

- 不是小扩展，是新的核心语义层
- 版本、恢复、filter、调试、工具链都要一起理解 segment
- 需要新的测试体系来覆盖 segment 重建和跨 compaction 演化

#### 维护成本判断

高。  
一旦引入 segment，后续所有围绕 hash compaction 的代码和运维心智都要升级。

具体看：

- 元数据负担：高，需要长期维护 segment 抽象和文件映射关系
- 恢复负担：高，恢复时要重建 segment 视图
- 调试负担：高，语义层级增加后定位会更绕
- 演进负担：中到高，后续能力扩展更自然，但所有新特性都必须理解 segment

#### 空间成本判断

中到高。  
segment 方案的核心代价之一，就是文件之外还要维护“逻辑片段”这层语义；如果 segment 不是完全内嵌在文件元数据里，就很容易带来额外索引空间。

具体看：

- 文件元数据膨胀：中，文件可能要带 segment 描述
- manifest 膨胀：中到高，segment 信息要持久化
- 内存态索引开销：中到高，需要从文件映射到 segment
- filter 附带开销：中，若 filter 需要理解 segment，会继续变重

理论倍率：

- 若每文件仅 1 个 segment 描述，且描述占 8B~12B：
  - `file_hash_meta ≈ (12 + 8) / 12 = 1.67x`
  - 到 `≈ (12 + 12) / 12 = 2.0x`
- 若平均每文件 `s` 个 segment，且每个 segment 8B：
  - `file_hash_meta ≈ (12 + 8s) / 12`
  - `s = 2` 时约 `2.33x`
- `filter_entry` 若仍只存 16-bit KSE，可保持 `1.0x`
- 若 filter 还要带 2B~4B segment hint，则 `filter_entry ≈ 1.5x~2.0x`

所以它的空间风险主要取决于“segment 粒度是否继续细化”。

V1.1 补充一个容易被忽略的点：

- 上面的 `s` 讨论默认是“每文件有几个 segment”（`s >= 1`）；
- 但如果工程上允许“segment 粗于文件”（多个文件共享一个 segment），理论上会出现 `s < 1` 的区间，此时文件元数据成本可能下降；
- 代价是 segment->file 映射和恢复一致性复杂度上升，维护成本通常不会同步下降。

因此，C 方案的关键参数不只是“是否做 segment”，而是“segment 粒度落在哪个区间”。

#### 结论

值得作为中长期方向，但不适合作为第一步落地。

### D. Overlap-aware path KSE

> 按本文当前硬约束，此方案已淘汰：主要原因是 path hint / side-state 很容易把同阶空间推到 `2x~3x`。

#### 核心思路

让 KSE 直接理解“因为 overlap compaction 导致的整条路径重写”，而不是先通过 span 或 segment 过渡。

#### 最多可支持的能力

- 当前 scatter / penultimate drain
- 直接 overlap-aware scatter / merge
- 中层带 overlap 的 stale-version 清理
- 一次 compaction 改写多个逻辑边界

#### 优点

- 终局能力最强之一
- 理论上最有希望最大化清理旧版本/墓碑/重叠

#### 代价与风险

- blast radius 最大
- picker、Locate、manifest、filter、恢复都会一起被卷进来
- 最难证明正确，也最难定位边界 bug

#### 维护成本判断

很高。  
不是做出来就完了，后续每次调度和恢复 bug 都会更难分析。

具体看：

- 元数据负担：高，需要让 KSE 直接承载路径级改写语义
- 恢复负担：很高，路径级状态一旦不一致，恢复非常难解释
- 调试负担：很高，错误可能跨多个层级和多个分区联动出现
- 演进负担：很高，以后每改一处 compaction 策略都要重新审视路径语义

#### 空间成本判断

高。  
它往往不只是在文件上多几个字段，而是会逼出更复杂的路径重写状态、辅助索引和恢复信息，因此很容易把 metadata/filter 的体积一路推高。

具体看：

- 文件元数据膨胀：中到高
- manifest 膨胀：高，路径重写信息需要更多持久化描述
- 内存态索引开销：高，常需要额外路径级映射
- filter 附带开销：高，filter 若要协同路径重写，空间成本容易显著增加

理论倍率：

- 若每文件多 8B~16B 路径语义字段：`file_hash_meta ≈ 1.67x~2.33x`
- 若每个 live entry 还要带 4B 路径/版本 hint：
  - `filter_entry ≈ (4 + 4) / 4 = 2.0x`
- 若需要 8B 级 side-state：
  - `filter_subsystem ≈ (4 + 8) / 4 = 3.0x`

这类方案非常容易把“filter + 路径索引”整体推到当前的 `2x~3x`。

#### 结论

这是终局型方案，不建议直接作为第一步。

### E. Level-profile KSE

#### 核心思路

把单个全局 `hash_fanout` 改为每层独立 fanout profile，例如 `[4, 4, 2, 2]`。  
对应权重变为：

`weight_i = fanout[0] * fanout[1] * ... * fanout[i-1]`

V1.1 补充边界：

- profile 模式下同样存在 one-round 约束：
  - `one_round = Π fanout[i], i=0..num_hash_levels-1`
- 该乘积仍必须落在现有 16-bit KSE 语义可承受范围内，否则需要在配置校验阶段直接拒绝。

#### 最多可支持的能力

- 分层 fanout 的 scatter
- 分层 fanout 的 penultimate drain
- 分层 residual threshold

它本身不天然解锁同层自合并，也不天然解锁 overlap。

#### 优点

- 拓扑调节能力强
- 可以前层保留更宽扇出和吞吐特征，后层更积极 drain

#### 代价与风险

- routing、KSE weight、filter state 都要理解 fanout vector
- 单靠它不能解决“中层碎片和等权队列残留”问题

#### 维护成本判断

中等。  
比 overlap 低很多，但所有 fanout 相关代码都会变成“读 profile”，不再是读一个整数。

具体看：

- 元数据负担：中低，主要是 profile 配置和解释逻辑
- 恢复负担：中低，只要 profile 是静态配置，恢复压力不大
- 调试负担：中等，需要把“每层权重”都讲清楚
- 演进负担：中等，后续所有 fanout 相关逻辑都要以 vector 方式思考

#### 空间成本判断

低。  
它主要增加的是配置解释复杂度，而不是文件级大量元数据。只要 profile 是静态配置，通常不会把 cuckoo filter 或 manifest 空间推高很多。

具体看：

- 文件元数据膨胀：低
- manifest 膨胀：低
- 内存态索引开销：低
- filter 附带开销：低

理论倍率：

- 若 fanout profile 仅为 CF 级静态配置：`file_hash_meta ≈ 1.0x`
- `filter_entry ≈ 1.0x`
- `filter_subsystem ≈ 1.0x`

它几乎没有按 key / 按 file 的空间放大，因此从空间角度非常友好。

#### 结论

它更像“拓扑增强器”，不是独立主方案。  
最适合和 `span-KSE` 一起用。

当 `E + A` 叠加时，A 中的带权计算应同步改写为：

- `epoch16 = (Σ(m_i * weight_i)) & 0xFFFF`
- `D_i = Σ(m_j * weight_j), j=0..i`

也就是说，E 不是只改 picker，还会改 A 的 epoch/Locate 权重解释。

### F. Generation-tag KSE

> 此方案当前仅在一个前提下保留：用于精确定位 SST 的第二身份必须能压到 `<= 2B / entry`，并且全程不需要额外 IO。

#### 核心思路

把语义拆成两层：

- `KSE` 负责粗粒度 epoch 定位
- `generation / ordinal` 负责 partition 内更细粒度的文件身份

#### 最多可支持的能力

- 当前 scatter / penultimate drain
- 同层自合并
- 一部分 overlap
- 一部分更不规则的 partition 内文件重编组

#### 优点

- 比纯 span 更灵活
- 如果你认为“文件身份”是独立问题，这个模型更清楚

#### 代价与风险

- 语义被拆成两段，理解成本高于 span
- 恢复时不仅要恢复 epoch，还要恢复 generation 顺序

#### 维护成本判断

中到高。  
维护难度主要来自“双重定位语义”，不是来自代码量本身。

具体看：

- 元数据负担：中等，需要维护 generation / ordinal
- 恢复负担：中到高，要保证 epoch 与 generation 两套顺序都一致
- 调试负担：中到高，很多问题都要同时看两套身份语义
- 演进负担：中等，新能力可做，但会不断加重“双重语义”负担

#### 空间成本判断

中等。  
它比纯 span 更重，因为除了粗粒度 epoch 之外，还要为文件身份维持 generation / ordinal；但如果控制得当，仍明显轻于覆盖索引或可重建逻辑索引这类方案。

具体看：

- 文件元数据膨胀：中
- manifest 膨胀：中
- 内存态索引开销：中
- filter 附带开销：中，尤其当 filter 要感知 generation 时

理论倍率：

- 若每文件新增 `generation + ordinal = 4B~8B`：
  - `file_hash_meta ≈ 1.33x~1.67x`
- 若 filter 保持只存 `KSE`：`filter_entry ≈ 1.0x`
- 若 filter 还要附加 2B generation hint：`filter_entry ≈ 1.5x`
- 若附加 4B generation hint：`filter_entry ≈ 2.0x`

因此，这个方案能否保持轻量，关键在于 generation 是否只存在于文件元数据，而不渗透到每条 filter entry。

#### 结论

可以作为 `span-KSE` 的替代中间路线，但不如 span 直接。

### G. Rebuildable logical-index KSE

> 按本文当前硬约束，此方案已淘汰：主要原因是精确定位依赖额外逻辑索引，且同阶空间成本明显超线。

#### 核心思路

KSE 只负责给出粗定位；精确到哪个文件、哪个逻辑片段，由一个可重建的 partition-local 逻辑索引决定。

#### 最多可支持的能力

- 当前 scatter / penultimate drain
- 同层自合并
- overlap compaction
- 近乎任意 partition 内重编组
- 未来更丰富的逻辑路径重写

#### 优点

- 能力非常强
- 如果未来 hash compaction 想发展成更独立的子系统，这条路最灵活

#### 代价与风险

- 新增了一套元数据系统
- 恢复正确性和 manifest 重建会很重
- 工程成本和维护成本都最高

#### 维护成本判断

很高。  
每一次演进都会涉及逻辑索引一致性问题。

具体看：

- 元数据负担：很高，相当于新增一套长期存在的逻辑索引系统
- 恢复负担：很高，逻辑索引重建与 manifest 一致性都要单独证明
- 调试负担：很高，数据错位时要同时看物理文件与逻辑索引
- 演进负担：很高，任何新 compaction 能力都可能触发索引规则扩张

#### 空间成本判断

很高。  
这类方案最容易出现“语义很强，但空间副作用也最大”的问题，因为它实质上新增了一套长期存在的逻辑索引系统。

具体看：

- 文件元数据膨胀：中到高
- manifest 膨胀：高
- 内存态索引开销：很高，逻辑索引往往常驻
- filter 附带开销：高，若 filter 与逻辑索引协同，空间成本可能接近成倍增加

理论倍率：

- 若每文件仅新增 8B~12B 索引锚点：`file_hash_meta ≈ 1.67x~2.0x`
- 更关键的是 side index。若每个 live entry / logical fragment 常驻 8B~16B：
  - `filter_subsystem ≈ (4 + 8) / 4 = 3.0x`
  - 到 `≈ (4 + 16) / 4 = 5.0x`
- 若 filter 也要带额外 2B~4B 协同 hint：
  - `filter_entry ≈ 1.5x~2.0x`

这是本文里最容易把整体 filter/索引空间推到当前 `3x~5x` 的方案之一。

#### 结论

只有在准备做真正大改时才值得考虑。  
短中期不推荐。

### H. Fanout-decoupled coverage KSE

> 此方案当前仅在一个前提下保留：不能引入与 live key / entry 同阶的大型 coverage side index，且 `Locate()` 必须只靠内存态元数据完成精确定位。

#### 核心思路

把当前“`KSE` 由 `fanout` 和各层文件计数推导出来”的模型彻底改掉。  
新的语义不再依赖 `fanout^level` 这种固定权重，而是给每个文件、segment，或者逻辑片段维护显式的逻辑覆盖信息，例如：

- 一个连续逻辑区间 `[begin, end)`
- 一个显式 `logical_mass`
- 一组可重建的 coverage fragment

这样一来：

- `fanout` 不再是 KSE 正确性的前提
- `fanout` 只负责物理拓扑、目标分区数、或者输出文件 shaping
- 每次 compaction 可以选择任意数量的输入文件，只要输入覆盖和输出覆盖守恒

换句话说，这个方案追求的是：**让 KSE 从“计数驱动语义”变成“覆盖驱动语义”。**

#### 能否做到

能做到，但前提是接受这已经不是“微调现有 KSE”，而是一次核心语义升级。

在当前实现里，下面这些地方都直接或间接依赖 `fanout`：

- epoch 计算方式依赖 `fanout^level`
- `Locate()` 依赖“每个文件等权、每层固定权重”
- picker 合法性依赖 FIFO-prefix `fanout` 文件
- scatter 输出路径依赖固定扇出树

所以如果目标是：

- `KSE` 不再依赖 `fanout`
- 每次 compaction 可以任意选择输入文件数量
- 甚至允许 compaction 后输出任意数量文件

那就必须把上述几类逻辑一起改掉，不能只改 picker。

#### 最多可支持的能力

- 同层任意 `N` 文件自合并
- 跨层任意 `N` 文件 compaction
- overlap-aware compaction
- 非固定 fanout 的 scatter / gather
- 按负载动态决定输入数量与输出数量
- 后续支持“更积极清理旧版本 / 墓碑”的 compaction 策略

从“最多能做什么”角度看，这是本文里能力上限最高的一类方案之一。

#### 优点

- 完全摆脱“必须按 `fanout` 个一组动作”的限制
- 最容易支持“看到空间放大就多拿一些文件处理”的激进空间优化策略
- 更适合未来引入自适应 compaction，而不是固定拓扑规则
- 如果设计好，`fanout` 可以退化为纯性能调参项，而不是语义约束项

#### 代价与风险

- `KSE` 的数学模型会从简单算术规则，升级成显式 coverage 维护
- `Locate()`、picker、install、manifest、恢复、filter 都会被一起卷进来
- 需要重新定义“什么叫合法 compaction”，而不是沿用现在的 FIFO-prefix 规则
- 很多现有“看文件个数就能推断语义”的地方都要失效

#### 维护成本判断

很高。  
这类方案的问题不是“能不能做出来”，而是“做出来之后，未来还能不能长期稳定维护”。

具体看：

- 元数据负担：很高，必须长期维护 coverage 元数据或逻辑索引
- 不变量负担：很高，要持续证明 coverage 守恒、顺序一致性、install 后可恢复
- 恢复负担：很高，重启后必须可靠重建 coverage 视图
- 调试负担：很高，错路由、错清理、错重写都不再能靠简单 fanout 规则解释
- 演进负担：中到高，能力会很强，但以后所有 compaction 新策略都必须接入 coverage 语义
- 测试负担：很高，需要新增大量随机化、恢复、兼容、边界重编组测试

#### 空间成本判断

高。  
即便做的是 MVP，它也大概率要引入显式 coverage 区间、额外持久化字段，以及某种形式的 coverage 辅助视图；如果继续增强到 fragment / richer index，空间成本还会继续上升。

具体看：

- 文件元数据膨胀：中到高，至少要有 `kse_begin/kse_end`
- manifest 膨胀：中到高，coverage 字段要持久化
- 内存态索引开销：中到高，通常需要 coverage-aware 视图
- filter 附带开销：中到高，如果 filter 需要与 coverage/generation 协同，成本可能明显上升

理论倍率：

- 在 16-bit KSE 约束下，MVP 至少要给每文件增加：
  - `kse_begin(2B) + kse_end(2B) + wrap/flags/alignment`
  - 实际常见增量约 `4B~8B`
- 因而 `file_hash_meta ≈ 1.33x~1.67x`
- 若 filter 仍只存当前 `16-bit KSE`，则 `filter_entry ≈ 1.0x`
- 若为了消除歧义再给每条 entry 增加 2B~4B side hint：
  - `filter_entry ≈ 1.5x~2.0x`
- 若 coverage-aware side index 平均每 entry 额外 4B：
  - `filter_subsystem ≈ 2.0x`

所以 H 的关键不是“文件字段会不会多 4B”，而是**能不能严格克制住，不把 coverage 语义继续外溢成每条 filter entry 或大规模 side index**。一旦外溢，空间成本会很快逼近 `2x~3x`。

#### 与其他方案的关系

这个方案本质上不是和 `C`、`G` 完全平行的轻量替代，而更像它们的“总方向”：

- 如果做得偏轻，容易落到 `C. Segment KSE`
- 如果做得偏重，容易落到 `G. Rebuildable logical-index KSE`
- 如果只做最小显式覆盖信息，也可能演化成 `A. Per-file span KSE` 的更强版本

也就是说，**“解耦 fanout 和 KSE”是能做到的，但实现上通常会落在 span / segment / logical-index 这几类具体技术形态里。**

#### 结论

可以做，而且能力非常强。  
但如果你的约束是“尽快落地、尽量保 ops、又不想把维护成本拉爆”，那它不适合作为第一步。

更合理的理解方式是：

- 它是一个长期目标架构
- 不是当前分支上最该先做的增量优化
- 如果未来真要支持“任意数量文件 compaction 合法化”，大概率需要沿它这个方向演进

#### H 的最小可实现版本（MVP）

如果真的要把 H 往“可落地工程方案”收，而不是停留在理论能力层面，我建议它的最小版本这样定义：

- 保留现有 hash 物理拓扑，`fanout` 仍用于决定分区树和 key -> partition 的路由
- 但 `KSE` 不再通过 `fanout^level` 和文件个数反推出位置
- `KSE` 改成显式逻辑票据，文件显式声明“自己覆盖了哪些逻辑票据区间”
- `Locate()` 从“算术解码”改成“按 coverage 查找命中文件”

这样做的关键目的是：**先把 `fanout` 从 KSE 正确性里拿掉，但不立刻把整个 hash 路由体系也推倒重来。**

#### MVP 最少需要新增哪些元数据

如果追求最小化改动，我不建议一上来就做复杂的 fragment 列表，而是先要求每个非底层文件只维护一个连续 coverage 区间：

- `kse_begin`
  - 文件覆盖的 16-bit KSE 环形区间起点
- `kse_end`
  - 文件覆盖的 16-bit KSE 环形区间终点，采用半开区间语义
- `coverage_version`
  - 可选；如果担心 manifest 兼容和后续语义升级，最好加一个轻量版本号
- `wraps`
  - 可选；标记该区间是否跨越 16-bit 环尾部，例如 `[65530, 10)`

V1.1 补充：wraparound 需要统一规范化表示，避免 manifest/replay 出现多义。

建议首版固定 canonical form：

- 非跨环：`kse_begin < kse_end && wraps = 0`
- 跨环：`kse_begin > kse_end && wraps = 1`
- 全覆盖区间禁止用单文件表达（避免与空区间语义冲突），必须拆分
- `[65530, 10)` 与 `[65530, 65536) + [0, 10)` 只允许前者作为持久化形式

这里必须接受一个现实约束：**KSE 仍然只能是 16-bit，不能扩成更大位宽。**

原因很直接：

- 当前实现已经把 KSE 视为 16-bit 值，扩大位宽会把现有 filter / manifest / 查找路径一起卷进去
- 既然位宽不能变，H 的 MVP 就必须直接建立在“16-bit 环形 coverage 语义”之上
- 这会比单调票据版本更难，因为必须显式处理 wraparound 和区间跨环问题

如果连 `kse_begin/kse_end` 都不愿意加，只想靠一个 `span` 值，那就已经退回 `span-KSE` 了，无法真正实现和 `fanout` 的语义解耦。

这也意味着，H-MVP 的第一版最好继续加一条工程限制：

- 单个非底层文件最多只允许表达一个连续环形区间
- 如果 compaction 结果天然形成两个离散区间，就拆成两个输出文件，而不是给一个文件挂多段 fragment

这样虽然不够“终局”，但能避免在 16-bit 约束下把 metadata 复杂度直接推爆。

#### MVP 对合法 compaction 的最小约束

H 的终局能力可以非常激进，但 MVP 不应该一开始就允许“任意子集任意重写”。  
更可控的最小约束应当是：

- 输入文件数可以是任意 `N`
- 但输入覆盖在各目标分区上必须能表示成连续区间
- 输出文件也必须继续满足“每个文件一个连续 coverage 区间”

这意味着 MVP 最适合先支持这些动作：

- 同一分区内，任选连续逻辑窗口的 `N` 个文件自合并
- 一个分区向下 scatter 时，输入可以不再固定是 `fanout` 个文件，只要其 coverage 连续
- penultimate -> bottom 可以一次拿任意 `N` 个文件，只要 install 后 coverage 仍一致

而这些动作先不要做：

- 非连续 coverage 的任意子集拼接
- 一个输出文件承载多个离散 coverage fragment
- 同一个逻辑票据同时映射到多个非底层活文件

原因不是做不到，而是这些能力一旦放进第一版，元数据、恢复和调试复杂度会明显上一个台阶。

#### Locate() 要怎么改

当前实现里，`Locate()` 的本质是：

- 先按每层文件数算出当前 epoch
- 再用 `delta = current_epoch - kse` 落到某层、某个 FIFO 下标

这套逻辑现在直接写在：

- [util/kse_helper.cc](/home/cky/h-rocksdb/util/kse_helper.cc)
- [db/version_set.cc](/home/cky/h-rocksdb/db/version_set.cc)

这里补充一个实现层面的精确说法：

- 当前路径虽然是算术反推，但仍要按 hash levels 遍历边界；
- 在现有限制下它接近常数成本，但并不是严格数学意义的 O(1) 直接索引。

H 的 MVP 下，`Locate()` 应改成下面这套流程：

1. 用 `hash(key)` 仍然计算该 key 在每个逻辑层对应的 partition  
   也就是说，`fanout` 仍用于物理路径选择

2. 沿着这条 partition path 收集候选文件  
   非底层仍然只看该 path 上的 partition，不扫描全库

3. 对每个候选文件检查它的 coverage 是否包含该 key 的 `KSE`  
   即判断该 `key_kse` 是否命中该文件的 16-bit 环形半开区间  
   非跨环区间可写成 `kse_begin <= key_kse < kse_end`  
   跨环区间可写成 `key_kse >= kse_begin || key_kse < kse_end`

4. 命中后直接 probe 该文件  
   如果一个 path 上理论上有多个文件同时覆盖该 KSE，MVP 应把它视为不合法状态，而不是把它当常态

5. 如果非底层都没有 coverage 命中，再按现有 bottom 路径查找  
   bottom 仍可继续按 key-range 搜索，不必第一版就重写

这意味着 `Locate()` 的本质变化是：

- 以前：`KSE + counts + fanout => 唯一文件位置`
- 以后：`KSE + coverage metadata + hash path => 候选文件`

从实现角度看，最小版本甚至不一定要保留 `KSEHelper::Locate()` 现在这个接口形状。  
更合理的是引入一个类似 `LocateByCoverage()` 的新路径，再逐步替换旧逻辑。

#### install / manifest / recovery 要新增哪些不变量

这是 H 方案真正难的地方。  
MVP 至少要明确下面这些不变量：

1. `coverage 守恒`
   - 一次 compaction install 前后，输入 coverage 的并集必须等于输出 coverage 的并集
   - 如果 scatter 到多个子分区，则要按目标分区分别守恒

2. `非底层唯一归属`
   - 对任意一个逻辑票据，在同一条 hash path 上，最多只能有一个非底层活文件覆盖它
   - 否则 `Locate()` 会退化成“多候选并探测”，复杂度和正确性都明显变差

3. `分区内有序且不重叠`
   - 同一个 partition 内，活文件的 coverage 区间必须能在线性化后排序
   - 区间之间不允许交叉重叠；跨环区间需要有统一的规范化表示

4. `manifest 可重建`
   - `kse_begin/kse_end` 以及必要的 wraparound 表示必须持久化进 VersionEdit / MANIFEST
   - 重启 replay 后，必须能仅凭 manifest 重建出和 install 前一致的 coverage 视图

5. `filter 一致性`
   - 如果 filter 为某 key 返回了一个 KSE，那么 install 后必须至少存在一个合法候选文件，其 coverage 能包含这个 KSE
   - 否则 filter 会把查找引到一个永远不可能命中的位置

6. `bottom 边界清晰`
   - bottom 仍按 key-range 组织时，要明确“哪些 KSE 还可能在非底层，哪些已经只可能在 bottom”
   - 否则会出现非底层 miss 后，bottom 是否一定该查的语义模糊

其中第 2 和第 4 条是第一版最不能妥协的。  
如果不能保证“非底层唯一归属”和“manifest 可重建”，那 H 的 MVP 工程上就不稳。

#### 它和 span-KSE 的边界到底在哪里

这是最关键的一点。  
很多看起来像 H 的想法，最后其实只是更强一点的 `span-KSE`，并没有真的完成 `fanout` 解耦。

两者的边界可以这样划：

- `span-KSE`
  - 文件只知道自己有多“重”，不知道自己具体覆盖哪些逻辑票据
  - `Locate()` 仍靠前缀和 / 权重累计做算术反推
  - 本质上还是“计数/权重驱动语义”
  - 适合 FIFO-prefix、自合并、有限连续重编组

- `H. Fanout-decoupled coverage KSE`
  - 文件显式知道自己覆盖哪些逻辑票据区间
  - `Locate()` 变成 16-bit coverage membership 查询，不再依赖 `fanout^level`
  - 本质上是“覆盖驱动语义”
  - 才真正支持“输入文件数量任意化、fanout 退化为物理拓扑参数”

更直白地说：

- `span-KSE` 回答的是“这个文件代表多少历史质量”
- `coverage-KSE` 回答的是“这个文件具体代表哪一段历史质量”

前者更轻，后者更强。

如果每个文件永远只处理连续 FIFO 块，而且 `Locate()` 永远只需要通过累计权重确定位置，那么 `span-KSE` 就足够了。  
只有当你明确想要：

- 不再依赖固定 fanout 权重
- 支持任意数量文件 compaction
- 未来支持更自由的 overlap / 自合并 / 重编组

这时 H 才值得引入。

#### 对 H-MVP 的最终判断

如果只看“最小能跑起来”的版本，我认为 H 的 MVP 不是完全不可做。  
但它至少意味着下面几件事一起发生：

- KSE 编码语义变更
- 16-bit 环形区间语义与 wraparound 处理增加
- 文件元数据持久化格式变更
- `Locate()` 主路径改写
- install 后 coverage 校验逻辑增加
- recovery / manifest replay 增加新一致性检查

所以它虽然叫 MVP，实际仍然是一个中大型工程。  
从工程性价比看，它更像：

- 比 `span-KSE` 强很多
- 也比 `span-KSE` 重很多
- 适合作为长期主线候选
- 不适合作为“先拿点低成本收益”的第一步

## 推荐排序

如果把“收益、实现成本、维护成本、正确性风险”，再加上“同阶空间 <= 1.5x、无 IO 精确定位 SST”这两个硬约束一起考虑，我的排序是：

1. `A. Per-file span KSE`
2. `E. Level-profile KSE`，但更适合作为 `A` 的增强项
3. `C. Segment KSE`
4. `F. Generation-tag KSE`
5. `H. Fanout-decoupled coverage KSE`

这个排序不是按理论能力，而是按“综合收益 / 实现代价 / 维护代价”的综合性价比。

## 推荐路线

### 第一阶段

落地 `A. Per-file span KSE`，先支持：

- `F4/L4` 下的同层自合并
- 同层 `fanout` 文件压缩
- 减少 SST 碎片和中间层残留

这是最有机会在不明显伤 ops 的情况下，把空间放大和文件数压下来的路径。

### 第二阶段

在 `span-KSE` 稳定后，视收益决定是否叠加：

- `E. Level-profile KSE`
- 受限的 `Segment KSE`
- 满足 `<= 1.5x` 同阶空间约束时的 `Generation-tag KSE`

### 不建议的第一步

不建议直接上：

- `H. Fanout-decoupled coverage KSE`

原因不是它不强，而是它虽然还没被硬约束直接淘汰，但第一阶段的实现和验证代价仍然偏高。

### 已淘汰方案

按当前硬约束，下面这些方案不再进入推荐路线：

- `B. Partition-delta KSE`
- `D. Overlap-aware path KSE`
- `G. Rebuildable logical-index KSE`

淘汰原因分别是：

- `B`：与 live key 同阶的 delta ledger 空间不稳，超 `1.5x` 风险大
- `D`：path hint / side-state 很容易把同阶空间推到 `2x~3x`
- `G`：精确定位依赖额外逻辑索引，且同阶空间成本显著超线

## 结论

如果目标是：

- 明显降低 hash 方案的总 SST 大小和个数
- 减少多版本、墓碑、重叠导致的空间放大
- 还希望前台 ops 不低于当前 `F4/L4`
- 同时不把系统带进一个维护成本失控的新语义泥潭

那么最推荐的主线是：

`Per-file span KSE -> 先支持同层自合并 -> 再评估是否扩展 overlap / 分层 fanout`

这条路线的平衡性最好：能力足够强，维护成本和实现复杂度又没有直接跳到不可控的档位。

换句话说，本文的核心判断不是“谁最强”，而是“谁最值得先做”。  
在当前目标下，**可维护地增强 KSE** 比 **激进地增强 KSE** 更重要。

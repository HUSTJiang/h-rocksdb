# index CF 原生 KVPack 点读目录优化

更新日期：2026-10-23。

本文描述当前核心目录及已实现的三项轻量优化。代码以基于 `6484f234149b20ccaed72c6fbf58f6656c993002` 的工作区为准，正确性验收结果单独记录。

本轮追加的 resident 块目录、DATA 延迟重建和请求内 Bloom hash 复用见 [增强实现与验收方案](kvpack_point_read_next_design.md)。下述 24/32B 布局继续用于 cached INDEX；resident 增强将主数组替换为 48B 条目，有 first-key 时另计 16B，不常驻两份主数组。

## 1. 目标与约束

只作用于名字为 `index` 的 CF，支持真实 GaussDB KVPack Comparator 的标准 API。KVPack 前 8B metadata 按原始字节序比较，后续字段排序仍由真实 Comparator 解释。

派生目录只消费当前 SST 已装载的原生 INDEX separator，与所属 INDEX 对象同生命周期。Put、Delete、DeleteRange 和事务提交不增加逐 key 维护；flush/compaction 沿用原生 INDEX 构建与文件发布。目录不扫描 DATA、不重读 SST、不访问其他文件，也不改变 DATA 或 SST 格式。

点读保持原生可见性、删除、范围墓碑和跨块继续读取语义。收益来自减少目录查找的重复工作和内存访问，不能依靠扩大缓存或增加 fallback。增强后的新增常驻内存以不超过 16bit/最新存活 key 为验收目标，包含已有目录，并计入对象布局、对齐、分配器和旧 reader 保留的新增部分。

## 2. 当前实现与配置

### 2.1 核心目录

对于符合条件的 binary INDEX、INDEX restart interval=1、无 user timestamp 的点读，当前目录采用两种固定布局：

```text
单 metadata：key_offset32 + key_size32 + raw_suffix[16] = 24B
混合 metadata：key_offset32 + key_size32 + raw_metadata[8] + raw_suffix[16] = 32B
```

完整 separator 引用原 INDEX 字节。构建时检查原始前缀的区分度和方向；查询前缀只提出候选位置，随后由真实 Comparator 验证全局边界：

```text
previous < query <= candidate
```

只有边界成立才定位到该 INDEX 项，否则在同一个 INDEX 上执行原生 Seek。完整 internal key、sequence/type 和 global sequence 的比较规则保持原样。

布局、方向和公共 metadata 在构建时确定。普通请求直接借用已有 user-key 字节，短请求才补零；模式及方向在二分循环外选择。目录、段表和一次构建状态由 INDEX 专属对象持有，不增加 DATA 专属目录字段。字节采样显式按大端解码为固定宽度比较值，与宿主端序无关。

### 2.2 生命周期

INDEX 常驻 TableReader 时，首次符合条件的点读通过 `BuildComparatorPointIndexOnce` 建立不可变目录，之后复用。范围迭代和 compaction 输入扫描不触发这条惰性构建路径。

INDEX 进入 block cache 时，目录在对象发布前建立并计入 charge，随 INDEX 淘汰而释放。重启后重新装载 INDEX 并按需派生，无新增 MANIFEST/WAL 记录。flush/compaction 的新输出文件独立构建自己的目录，输入文件目录随已有引用释放。

### 2.3 配置与基准前提

新增 DB 参数及默认值为：

```text
enable_index_cf_acceleration=true
index_cf_block_cache_size=4294967296
index_cf_block_cache_type=kHyperClock
index_cf_cache_index_and_filter_blocks=false
```

缓存容量、类型和 INDEX/filter 位置独立于加速总开关，只对 index CF 生效。`index_cf_cache_index_and_filter_blocks=false` 表示原 INDEX/filter 常驻 TableReader；为 true 时接入 block cache。

给定 index CF 的 Bloom 配置为：

```text
prefix_extractor=rocksdb.Noop
whole_key_filtering=false
filter_policy=bloomfilter:10:false
```

Noop 将完整 key 原样交给 prefix Bloom。基准工具已补齐该配置，并在计时读取前检查非空 SST 的实际 `filter_size`、`num_filter_entries` 和 `prefix_extractor_name`。配置不符时要求重新建库。缓存用量读取实时属性，INDEX/filter 明细采集在计时结束后进行。

## 3. 保留的优化

### 3.1 目录状态只由 INDEX 持有

**已实现。**目录所有权、方向和分段信息归入 INDEX 专属状态。该状态在启用加速的 INDEX 对象发布前分配，复用公共 Block 原有可选读放大指针的位置；类型标志利用现有布局余量。DATA 保留原有读放大统计指针语义，无目录专属指针或方向字段。

构建通过 `call_once` 串行化，完整目录只发布一次；发布指针使用 release/acquire，允许内存估计与首次构建并发读取。析构随所属 INDEX 的已有引用回收，其他 CF 不分配该状态。

这是整体内存优化，不增加 separator 解码。typed cache 用静态断言保证 `Block_kData`、`Block_kIndex` 与 `Block` 大小一致，按实际类型构造并统一释放可选状态。charge 包含状态对象、目录对象、entry buffer、实际段表以及可取得的分配器可用尺寸。

### 3.2 构建期准备与单 metadata 压缩

**已实现。**目录构建时确定 metadata 模式和搜索方向，查询直接使用这些结果，消除每次 Seek 的首尾比较。模式及升降序分支位于二分循环外，循环采用固定布局和固定比较方向。

查询直接借用请求的 user-key Slice；足长请求安全读取所需字节，短请求沿用有边界检查的补零准备。不为普通请求复制完整 24B，也不增加跨请求状态。原始字节到固定宽度比较值的转换尽量在构建时完成，保持字节序含义。

整份 INDEX 具有公共 metadata 时，公共 8B 仅保存一次：

```text
INDEX 头：common_metadata[8]、模式、方向
目录项：raw_suffix[16] + key_offset32 + key_size32 = 24B
```

利用已有 restart 地址检查首尾 separator，先选定布局，再在原有正向解码中验证并直接追加。中间 metadata 也必须与公共值一致。separator 不足 8B 或 metadata 混合时继续使用 32B 项，保留现有候选搜索路径。

该优化减少公共模式目录主体 25% 的内存，以及所有模式的重复准备和循环内分支。保留两侧真实 Comparator 验证，不减少事务或 DATA 查找步骤。

### 3.3 多 metadata 的小型分段目录

**已实现。**原有 separator 解码同时识别连续相同的完整 8B metadata，为混合模式增加一个小型有序段表：

```text
metadata[8] + begin32 + count32 + 段内方向/对齐
```

每段复用原 32B 目录项，完整 separator 和 BlockHandle 仍取自原生 INDEX。构建时只增加块级 metadata 边界识别与方向记录，无逐用户 key 状态，无新增 SST 内容。

段间 metadata 顺序和段内原始 suffix 方向分别验证；各域可以有不同升降序。构建始终保留原有全局候选数组及其适用性检查结果，分段不适用时直接使用该数组。一次解码同时完成两种适用性检查，不重新解码 INDEX，也不转换或复制整份目录。

段表采用有序数组二分。先选 metadata 段，再在该段内按固定方向比较 suffix，避开大数组搜索中的反复 metadata 比较。单 metadata 直接走 3.2 的公共模式。

适用门槛在构建时判定：先将段数上限设为 64，并要求每段至少 64 个目录项。超过上限或段过小时，查询继续使用原有全局候选路径，不承担段表查找。构建期间使用最多 64 项的临时段头，超限后停止追加；发布时仅按实际段数分配段表，不常驻整个预留容量。全局数组继续在同一次解码中构建。范围扫描和后台输入读取不使用段表。

该门槛用于将额外常驻空间与查询准备限制在小范围。域内搜索从约 `log2(B)` 缩小到 `log2(B/P)`，其中 B 为本 INDEX 项数、P 为本 INDEX 段数。段表仍有约 `log2(P)` 次比较，收益主要来自小段表的 CPU cache 局部性和段内更简单的循环，不宣称总比较次数必然减少。

候选必须保留全局边界语义：

- 域内查到末尾时，考虑下一个全局 separator；缺失 metadata 时也必须正确处理相邻段。
- DATA block 可以跨 metadata 边界，不能由段表中缺失 metadata 推断文件不存在该 key。
- 候选及其前驱均使用全局 INDEX 位置，以真实 Comparator 验证 `previous < query <= candidate`，包括 internal sequence 边界。
- 对原有全局目录已可处理的请求，分段不得新增 fallback。普通自定义 Comparator 的不适用情况保留现有搜索策略。

## 4. 维护和读语义

三项优化共享所属 INDEX 的构造、发布、cache charge 和释放流程。新增内容均在同一次 separator 解码中生成；查询只读取不可变状态。INDEX 首次构建、随 cache 装载预建及淘汰重建的成本分别记录。

GetContext、DATA seek、GaussdbTxn/WBWI、ReadCallback/CSN、merge、点删除、范围墓碑和跨块继续读取保持原生语义。显式 RocksDB 历史 snapshot 维持现有适用条件；GaussDB snapshot_csn/xmin 与 callback 继续执行真实可见性检查。Delta、default、cudesc 及其他 CF 的读写、缓存和 table factory 保持自身行为。

### 4.1 点读调用内的冗余消除

以下四项不增加常驻目录字段、逐 key 内存、写入维护或 SST 格式：

1. index CF 启用加速且 Comparator 不带用户时间戳时，DATA Seek 可将已经进行的真实用户 key 比较结果传给当前记录的 SaveValue。二分和线性定位共用原比较逻辑，global sequence 仍参与内部键比较；原生 hash 路径仅在确认相等且定位有效时提供结果。未比较的边界、hash 不适用记录及时间戳路径继续执行原相等判断。证明只存在于 Get 的栈变量中，首次 SaveValue 前取走并清空，Next、callback 跳过、merge 继续和跨块读取均不能继承。可见性、删除和范围墓碑处理不跳过。
2. 目录构建已经验证一个 restart 对应一个完整 INDEX 条目。候选通过两侧 Comparator 验证后，复用 separator 地址和长度，由原 restart 边界恢复当前 value Slice，不再重解条目头。仍保留原 BlockHandle/first-key 解码、global sequence 修正、Next 和损坏目录不发布规则。
3. NewIterator 先 acquire 读取已发布目录，非空时直接借用；尚无目录时才进入原 call_once，再 acquire 读取。并发发布、空目录和不适用文件继续由既有同步机制处理。
4. block-cache tracing 的命中引用大小仅在原 tracing 记录分支计算。保留轻量命中标记，不缓存 tracing 开关，从而维持 tracing 运行中启停及记录字段的原有处理。

这些是 CPU 冗余消除，尚不据此宣称实际吞吐提高。专项验收包括字节不同但 Comparator 相等的 KVPack BPCHAR、内部版本/global sequence、不同 restart 间隔、hash 碰撞与不适用类型、时间戳不复用、callback 后移动失效、INDEX 完整/差分 value 与 first-key/Next，以及 tracing 记录内容。

## 5. 空间预算

令 Bc 为公共 metadata 模式的常驻目录项数，Bm 为混合模式常驻目录项数，S 为段头实际分配字节数，H 为对象、对齐、分配器、charge 及旧 reader 保留的新增开销，L 为最新存活 key 数：

```text
新增 bit/key = 8 × (24×Bc + 32×Bm + S + H) / L
```

resident 增强中，令 Bd 为 48B 条目数，F 为可选 first-key Slice 数，R 为 radix/metadata 表及容量字节数；总式改为 `8 × (24×Bc + 32×Bm + 48×Bd + 16×F + R + S + H) / L`。同一 INDEX 只采用一种主数组。

段头只在混合模式且符合门槛的 INDEX 上保留，构建期间的临时段头空间也需记录。以每块 40 个最新存活 key 为理论示例，24B 主体为 4.8bit/key，32B 主体为 6.4bit/key；段头和对象开销另计。目录字段从 DATA 对象移除，是控制总开销的重要组成部分。

原生已有 INDEX/filter 不算新增目录内存，但其 cache 竞争仍需考虑。物理版本和最新存活 key 数的比例会随更新、删除和 reader 保留改变，验收需覆盖这些状态；单凭每块固定字节数无法证明任意历史放大下都有固定 bit/最新存活 key 上界。

## 6. 实施与验证

先完成 INDEX 状态归属，再完成构建期准备和公共模式，最后接入有门槛的混合 metadata 分段。三项方案沿用现有总开关，不增加 DB 配置项。

正确性以原生 INDEX lower_bound 差分为核心，覆盖：

- 单域、64 域、超过段数上限、过小段及 metadata 高 7B 相同；缺失域、段尾、跨域 DATA block、截短 separator 和短 key。
- 各域不同 DESC、NULL、复合字段、collation/BPCHAR 等价键，以及 internal sequence/global sequence 边界。
- 事务 callback、历史快照、持续增删改、merge、范围墓碑、范围扫描和跨块继续读取。
- 并发首次构建、compaction、cache 淘汰/no-IO、文件回收、重启恢复与其他 CF 隔离。

构建与测试同时检查布局选择、段表门槛、一次构建复用、完整 charge，以及原来可用的目录请求没有增加 fallback。额外内存核算包含 DATA 对象布局和旧 reader。

性能采样使用正确 Bloom 配置下的最新候选，区分工具、SST 探测、INDEX、DATA 和 cache 成本。候选与原生使用同一 fixture、Comparator 和 cache/filter 参数，记录自然 drain 后层级分布。40M keys、72B/24B、64MiB SST/write buffer、4KiB DATA、8 线程；metadata 使用 64 个值，每线程读次数及测量轮数按用户当次要求执行。

编译、正确性、性能分开运行。点读同时核验准确返回值；入库、flush、drain/compaction、范围/删除、首次目录构建、cache 重建与恢复成本分别报告。完整命令、摘要与原始日志归档，以实际验证确认收益和非点读性能边界。

### 本次正确性验收

Debug 五个测试目标与 Release 基准工具编译通过。58 个不同检查项通过：17 项 NativePoint 目录/数据库检查、10 项 block、21 项 table/index/cache、4 项参数、6 项 GaussDB index/Delta 集成与 Delta 回归。覆盖真实 Comparator API 的 KVPack 语义模型、64 域不同方向、内部版本、分段门槛、并发一次构建及内存估计、完整 cache charge、有效 Noop Bloom、范围墓碑、快照、callback、并发 compaction、淘汰/no-IO、WAL 和重启恢复。

初轮一处缓存模式构建时机的测试断言已修正，并单项复验通过；最后补齐完整编码 INDEX value 的长度边界检查后，重新编译 Debug/Release 并复验 8 项目录专项，全部通过。未运行性能测试或测量实际内存增长，也未进行独立 GaussDB SQL/wire/ICU 集成验收。源码标识、完整命令、初轮及复验原始日志见[验收记录](../bench_logs/native-point-three-20261023/summary.md)。

### 点读冗余消除验收

4.1 节四项优化实现后，统一完成 Debug 八个测试目标和 Release 引擎/基准工具编译，再集中执行正确性检查。87 项全部通过，无失败或重跑。新增 5 项覆盖 DATA 真实比较结果复用、callback 后失效、已验证 INDEX 的直接定位和 Next、global sequence/first-key，以及已发布目录跳过构建入口；现有 tracing、时间戳、Comparator、版本/范围/事务、并发压实、恢复及 CF 隔离回归均通过。未执行性能或实际内存增长测量。完整命令、源码标识和原始输出见[冗余消除验收记录](../bench_logs/point-read-cpu-cleanup-20261023/summary.md)。

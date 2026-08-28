# RocksDB Epoch-Slab LSM 开发文档

## 0. 文档目标

本文定义一个基于 RocksDB 的 Epoch-Slab LSM。系统复用 RocksDB 的 WAL、MemTable、internal key、标准 SST、TableCache、BlockBasedTable、缓存、压缩、迭代器、Version/Manifest 基础设施和后台线程池，并实现以下研究机制：

1. 全局绝对 Flush Epoch；
2. 统一 fanout 的 radix Carry；
3. Epoch Slab 非底层点查定位；
4. 基于 Epoch 的 Compaction 计划；
5. 空分支消除、整 SST trivial move 和多层 Carry Fusion；
6. 组织独立标准 SST 的 Epoch Bundle 元数据目录；
7. 全部位于 RocksDB physical L0 的 Epoch stages 与有序底层。

系统的首要目标是在保持 RocksDB 标准 SST 数据格式与读取能力的前提下，验证 Epoch、Slab、Carry、Bundle 与 L0-only bottom 的端到端正确性。性能部分仅在三个固定 `db_bench` workload 中比较 RocksDB Leveling、关闭 Slab 的 Epoch 方案和完整 Epoch-Slab 方案。

---

## 1. 实现范围

- 单 Column Family；
- 一个全局 64-bit absolute Epoch；
- 全局统一 fanout `f`；
- 固定非底层阶段数 `H`；
- 可配置 Path Allocator：稳定 hash 路径或可比 prefix/range 路径；
- 每次 MemTable seal 分配一个 Epoch；
- 每个 SST 保存 Epoch、阶段、分区和 sequence 属性；
- 可开关的不可变 Epoch Slab；
- 可开关的 Slab DRAM/EVS 二级访问模式；
- latest-value `Get` 的 Slab 加速路径；
- `Delete` 与 `DeleteRange` 的 latest/snapshot 正确性；
- Column Family 要求 `merge_operator == nullptr`，`DB::Merge` 返回 `NotSupported`；
- Slab 关闭时的 Epoch Registry 点查路径；
- Epoch Carry Picker；
- `m=0` 空输出消除；
- `m=1` 整 SST metadata promotion；
- `m>1` 标准 RocksDB 物理归并；
- 多层 Carry Fusion；
- Epoch Bundle occupancy/member directory；
- physical L0 中由 Registry 管理的有序底层 SST members；
- Manifest 原子安装与恢复；
- 正确性验证，以及三个固定系统组的限定 `db_bench` 比较。

范围查询通过标准 SST iterator 与 RocksDB merge iterator 保持正确；运行比较仅使用第 19 节规定的三个 `db_bench` workload。

---

## 2. 标准 SST 与 Epoch Bundle

每个数据 member 都是一个独立、完整的 RocksDB `.sst` 文件，由标准 `TableBuilder` 生成并由标准 `TableReader` 读取。文件保持标准 data block、index、filter、properties、metaindex、footer、internal-key 排序、checksum 与 compression。TableCache、block cache key、文件生命周期和 RocksDB SST 工具都继续以独立 `file_number` 工作。

Epoch Bundle 是不可变的控制面目录，不是数据容器。它把同一次 Flush 或 Carry、同一 Epoch interval/stage/generation 下的独立 SST 文件组织为一个安装和调度单元：

```text
EpochBundleRecord
  bundle_id / epoch interval / stage / generation
  path_count
  occupancy bitmap
  member directory
    path 0 -> [file_number, key range, seq range, bytes]
    path 1 -> empty
    path 2 -> [file_number, key range, seq range, bytes]
    ...
  aggregate key/byte statistics
  metadata checksum
```

Bundle record 存在 MANIFEST，并在内存中由 Epoch Registry 展开为 path index 与 key-range index。它不拼接、复制或包裹 SST 数据；每个 member 的文件路径、footer、Bloom、index 和故障域均保持原生 RocksDB 语义。

空 path 只在 occupancy bitmap 中表现为 0，不创建 SST。Compaction Planner 读取 Bundle record 后直接枚举真实 member，因此空分区不形成虚假文件、文件打开或 data-block I/O。

---

## 3. RocksDB 物理层映射

全部数据 member 都登记在 RocksDB physical L0：

```text
RocksDB physical L0
  stage 0..H-1：非底层 Epoch members
  stage H：有序底层 members
```

Epoch stage 是附加在标准 L0 member 上的生命周期元数据。Registry 对 `stage=H` 维护额外不变量：底层 members 按完整 user-key range 互不重叠。RocksDB VersionSet 保存 physical L0 member 身份；Epoch Registry 负责阶段、绝对时间、底层范围索引和查询顺序。

在 ordered-prefix 模式中，每一级路径都对应连续 user-key range，可以直接按路径边界生成底层 member。在 hash 模式中，非底层路径由 hash digit 决定，同一路径中的 key 依旧按 user-key comparator 排序，但不同路径的 key range 可以重叠；最终 Carry 汇合所有相关 hash 路径，重新按 user-key range 输出互不重叠的 bottom members，并继续登记在 physical L0。

物理布局具有以下性质：

- 所有 Epoch stages 都符合 RocksDB L0 允许范围重叠的文件模型；
- 标准范围 iterator 可以合并全部 L0 SST members；
- 非底层 Carry 可以执行 L0 文件删除与新 L0 文件添加；
- 底层 Carry 在 L0 内删除旧 bottom members并添加新 bottom members；
- BlockBasedTable 的内部语义保持标准格式；
- Bundle record 一次解析即可得到 occupancy 与成员范围。

RocksDB 原生的 L0 score-based 自动 Compaction由 Epoch Carry Picker 接管。Flush、WAL、MemTable、TableBuilder、TableReader 与 iterator 继续复用。数据库使用 physical L0-only 数据布局；所有 L0 replacement、bottom merge 和 Bundle metadata edits 通过自定义 VersionEdit 安装。

### 3.1 L0-only 点查顺序

Compaction 新生成的 bottom member 具有较新的 file number，但其中可能包含比当前上层 member 更旧的 sequence。点查询由 Epoch Registry 编排，而不是以 physical L0 file number 代表数据新旧：

```text
MemTables
→ active non-bottom Epoch intervals, newest first
→ ordered bottom range index
→ standard TableCache/TableReader full-key verification
```

Slab 开启时由 Slab 缩小非底层候选；Slab 关闭时由 Registry 遍历非底层 Epoch groups并使用每 member Bloom。Snapshot Get 由 Registry 按 snapshot sequence 合并候选结果。

---

## 4. 全局 Epoch 与状态模型

### 4.0 统一坐标模型

本方案的根本不是把 Epoch、Path、Slab 和 KSE 当成四套独立索引，而是用它们依次回答四个问题：

```text
absolute Flush Epoch E：这个版本何时进入 LSM？
stage/path P_s(key)：在该阶段属于哪个空间分区？
Slab S=[b,e)：当前需要查询哪个有界 Epoch 区间？
KSE delta：该 key 在 S 中最新一次出现于哪个源 Flush Epoch？
```

其中 KSE 在本文中严格表示 **Key Source Epoch offset**，即键的源 Flush Epoch 相对当前 Slab 起点的偏移，不是 RocksDB SequenceNumber、SST file number、run slot，也不是 `Epoch mod W`：

$$
\delta=KSE_S(key)=E_{source}(key)-S.begin
$$

空间坐标与时间坐标正交。Path Map 只由 `(key,stage)` 决定，不因 Compaction 改变；源 Epoch 只在 MemTable seal 时分配，也不因 Compaction 改变。Compaction 只替换 Registry 中“Epoch interval + stage + path 到标准 SST members”的映射。因此 latest point lookup 的完整反演链是：

```text
(key, visible SuperVersion)
  -> newest matching Slab S
  -> E_source = S.begin + KSE_S(key)
  -> Registry.ResolveActiveInterval(E_source, SuperVersion)
  -> (epoch interval I, current stage s, generation g)
  -> PathAllocator.AssignForStage(key, s)
  -> EpochRunRecord(I, s, path, g)
  -> Bundle member directory
  -> standard SST TableReader::Get(full internal key)
```

Slab 不按 path 分裂，也不保存 path/run/file number；Path Map 不保存逐 key Epoch；KSE 离开所属 Slab 的 `absolute_epoch_begin` 就没有独立含义；Registry 是把时间坐标和空间坐标连接到当前物理文件的唯一权威目录。任何实现都不得跳过 `ResolveActiveInterval`，直接由 `E mod W` 猜测当前 stage 或 generation，因为异步 Carry、逐 tile bottom 安装和旧 SuperVersion 会使物理状态暂时不同于纯理论 radix 状态。

配置：

$$
f=\text{global fanout},\qquad
H=\text{non-bottom stages},\qquad
W=f^H
$$

系统使用两个 Epoch 计数：

```text
allocated_epoch：MemTable seal 时分配
committed_epoch：SST 与 base Slab 已原子安装的最大连续 Epoch
```

Epoch 在 MemTable seal 时分配，保证同 key 的时间顺序与 sequence 顺序一致。FlushJob 可以并行构建，但按 Epoch 顺序提交；完成较早的高 Epoch flush 放入 `PendingFlushInstall`。

已提交 Epoch 数为 `N` 时，理论 radix digit 为：

$$
n_i(N)=\left\lfloor\frac{N}{f^i}\right\rfloor\bmod f
$$

完整 cycle：

$$
W=f^H
$$

新旧比较始终使用 absolute Epoch；`E mod W` 只参与 radix state 计算。所有 Manifest、Slab header 和任务状态保存 absolute Epoch。

### 4.1 Radix interval 与数据演化

stage `s` 的一个完整非底层 run 覆盖长度为 `f^s` 的对齐源 Epoch 区间：

$$
I(s,g)=[g f^s,(g+1)f^s),\qquad 0\le s<H
$$

stage 0 的 Base run 覆盖一个 Flush Epoch。`f` 个相邻 stage `s` sibling intervals 收齐终态后 Carry 成一个 stage `s+1` interval；到达 `s=H` 时安装到底层，不再形成非底层 run。理论 digit `n_s(N)` 表示当前 radix 状态在 stage `s` 上有多少个尚未继续进位的 interval group，物理 Registry 还会保存 pending/retiring generation。

数据 Carry 和 Slab Carry 使用相同的对齐 Epoch interval 代数，但拥有独立 generation，可以异步完成：数据 Carry 改变 SST 所在 run，Slab Carry把 `f` 个时间目录合成一个更大的时间目录。二者都不改变源 Epoch；查询通过 Registry generation 将 Slab 候选解析到当前数据位置。

### 4.2 Epoch 状态机

```text
ALLOCATED
  -> FLUSH_BUILDING
  -> FLUSH_DURABLE
  -> INSTALLED
  -> CARRY_PENDING
  -> CARRY_RUNNING
  -> CARRIED
  -> BOTTOM_INSTALLED
  -> RETIRED
```

数据文件与 Slab 有独立 generation，但由同一个 Manifest snapshot 解析。任何状态转换都不能原地覆盖当前可读 generation。

Epoch 是否完成不由生成的 SST 数量决定。每个 `(epoch_interval, stage, path, generation)` 都维护结构状态：

```cpp
enum class PathMaterializationState : uint8_t {
  kPending = 0,  // Scatter/Compaction 尚未完成，不能参与 Carry
  kEmpty = 1,    // 已完成并确认无输出 SST
  kMember = 2,   // 已完成并发布一个或多个 SST
};

enum class EmptyReason : uint8_t {
  kNone = 0,
  kEmptyInput = 1,
  kEmptyAfterFilter = 2,
};
```

只有 `kEmpty` 和 `kMember` 是已提交终态。Carry readiness 统计 `f` 个相邻 interval 的终态凭证，不统计 SST 文件数；因此空 path 不会阻塞 radix 进位。`kPending` 只能存在于后台任务和未提交 generation，不能出现在已发布 SuperVersion 中。

---

## 5. 可配置 Path Allocator

PathAllocator 提供两种互斥路径分配模式：

```cpp
enum class PathAssignmentMode : uint8_t {
  kHash = 0,
  kOrderedPrefix = 1,
};
```

该选项只改变非底层文件如何分组和 Carry，不改变 SST 内部 internal-key 排序、Get 语义或最终底层的 user-key 顺序。

当前实现固定一个覆盖完整 key space 的 stage 0 root。非底层 stage `s` 有 `f^s` 个逻辑 partitions，bottom 有 `f^H` 个有序 ranges：

```text
fanout=4, H=4
stage 0:   1 partition
stage 1:   4 partitions
stage 2:  16 partitions
stage 3:  64 partitions
bottom:  256 ordered ranges
```

对任意 key，其非底层完整空间路径为：

$$
Path(key)=\langle P_0(key),P_1(key),\ldots,P_{H-1}(key)\rangle
$$

其中 `P_0(key)=0`，且 `P_s` 的 parent 必须是 `P_{s-1}`。`partition_id` 只在 `(partition_map_version,stage)` 内解释，不能脱离 stage 单独比较。一次 Flush 产生 stage 0 Base run；当 stage `s` 的 `f` 个时间 sibling runs Carry 时，输出按 key 的 `P_{s+1}` Scatter 到下一 stage 的空间 children。时间 sibling 是相邻 Epoch intervals，空间 child 是 Path Map 节点，两种“sibling”不能混用。

### 5.1 Hash 路径

Hash 模式计算稳定 64-bit hash：

$$
h=Hash64(CFID\Vert UserKey,seed_{path})
$$

再把 hash 解释为 base-`f` 路径 digit：

$$
PathDigit_i=\left\lfloor\frac{h}{f^i}\right\rfloor\bmod f
$$

stage `s>=1` 的 hash partition 由前 `s` 个 digits 组成：

$$
P_s(key)=\sum_{j=0}^{s-1}PathDigit_j(key)f^j
$$

所以 `P_s mod f^{s-1}=P_{s-1}`，一个 parent 恰有 `f` 个 hash children。stage 0 恒为 root 0。进入 bottom 时不再把 hash partition 当作有序范围；所有相关末级 hash inputs 按完整 user key 汇合并切到全局 ordered bottom ranges。

工程实现应使用乘法高位映射或预计算 radix digit，避免 `f` 非 2 的幂时产生明显 modulo bias。`path_hash_seed` 持久化到 OPTIONS 与 Manifest，数据库创建后不能在线修改。

Hash 模式性质：

- 分配通常更均衡；
- 不依赖 key 的业务前缀分布；
- 单一极热 key 仍无法被拆分；
- 非底层不同 hash 路径的 user-key range 可以重叠；
- Scan 必须合并全部相关 L0 文件，不提供范围局部性优化；
- 进入 bottom stage 前按完整 user key 重新排序和范围切分。

Base Flush 只写 stage 0 root，不执行 hash Scatter。当 upper Compaction 向 stage `s>=1` 的 hash children Scatter 时，输入流按 user key 有序但目标 hash paths 彼此交错；`PartitionedCompactionWriter` 为活跃 child path 保持独立标准 TableBuilder。每个 builder 接收原有序流的子序列，因此输出仍是合法有序 SST。builder 数量必须受 `max_open_partition_builders` 限制，必要时分批 spill，但不能把未排序记录直接追加到 SST。

### 5.2 可比 Prefix/Range 路径

Ordered-prefix 模式从 user key 提取保持比较顺序的 prefix：

```text
ordered_prefix_bytes = 0  -> 使用完整 user key
ordered_prefix_bytes > 0  -> 使用前 N 个可比字节
```

随后依据静态 quantile boundaries 选择连续 key range：

```text
stage 0 range
  -> f 个 stage 1 child ranges
  -> ...
  -> f 个 bottom child ranges
```

depth/stage `s` 的 boundary table 精确包含 `f^s` 个连续、互不重叠且覆盖完整 key space 的 ranges。`P_s(key)` 是唯一包含该 key 的 range ID；每个 stage `s+1` range 完整包含于唯一 stage `s` parent。Flush/Compaction 必须使用 Manifest 中同一 `partition_map_version` 的 boundary table，不能按当前数据分布临时重算。

`stage H-1 -> stage H bottom` 保留一次空间 fanout，因此 bottom 的逻辑范围数是末级非底层 partition 数的 `f` 倍。Ordered-prefix 模式中，每个末级 path 严格对应 `f` 个固定 bottom child ranges；hash 模式不存在连续范围意义上的一对 `f` 父子关系，而是所有相关末级 hash paths 汇合后，统一重排到扩展后的全局有序 bottom ranges。这次分裂只增加最终输出的空间并行度，不增加 radix 时间位；bottom 不保存第 `H+1` 个 digit，不建立 bottom Slab，完整 Epoch cycle 仍为 `W=f^H`。

保留该分裂的原因是沉底时每个 child range 可以独立估算 overlap、分配 I/O credit、生成 SST 和原子提交。它把单个 bottom 任务的目标范围缩小到约 `1/f`，并允许空 child、无重叠 child 和热点 child 分别处理。均匀稠密数据下它不承诺降低 bottom 总读写字节；代价是最多 `f` 倍的 bottom range 元数据、更多 SST 边界以及过小数据集上的小文件风险。实现通过 `target_file_size`、Bundle member 上限和合并相邻小输出控制文件数，不取消这一级空间 fanout。

只有 bytewise comparator，或者显式提供了满足单调性的 `PathPrefixExtractor` 时，才能使用固定字节 prefix：

$$
k_1<k_2\Rightarrow Prefix(k_1)\le Prefix(k_2)
$$

若 extractor 不满足单调性，数据库必须拒绝启动，不能退化为静默 hash 分配。共享同一 prefix 的 key 无法被路径边界继续拆开，因此正确性测试必须覆盖 prefix-skew。

Ordered-prefix 模式性质：

- 非底层路径是连续 user-key range；
- Carry 输出天然适合按范围切 SST；
- 标准 Scan 利用文件边界，并通过现有 RocksDB merge iterator 验证正确性；
- 边界质量依赖采样和 prefix 分布；
- quantile boundaries 在数据库创建时固定并持久化。

### 5.3 静态 Path Map

数据库创建或 bulk-load 完成后生成固定 Path Map。Hash 模式保存 radix/path 编号规则；ordered-prefix 模式保存比较器和 quantile boundaries。Path Map 在数据库生命周期内保持不可变；偏斜 path 通过多个独立标准 SST、有限 `compaction_tile_bytes`、有界后台队列和写入反压承载。运行时持续记录每个 path 的 bytes、keys 和 Compaction queue，用于不变量检查和故障诊断。

Partition Map 持久化字段：

```cpp
struct PartitionBoundary {
  uint32_t stage;
  uint64_t partition_id;
  std::string smallest_user_key;
  std::string largest_user_key_exclusive;
  uint64_t parent_id;
  std::array<uint64_t, f> child_ids;
};
```

实际 C++ 实现不能使用运行时 `f` 作为 `std::array` 模板参数；存储格式使用 length-delimited vector。伪代码只表达逻辑关系。

Ordered-prefix 模式下，Flush 和 Compaction 输出必须在目标 Path Map 边界处结束当前 SST。Hash 模式下，记录按目标 hash digit 分派给不同 builder；每个 builder 内仍按 user key 排序。若一个 path 超过 `target_file_size`，允许输出多个标准 SST，它们在该 path 内范围不重叠。

### 5.4 Path 配置持久化与兼容性

Manifest/OPTIONS 必须保存：

```text
path_assignment_mode
path_hash_seed
ordered_prefix_bytes
path_prefix_extractor_name/version
path_map_version
```

这些选项影响文件归属，打开已有数据库时必须与持久化值完全一致。每个数据库实例创建时固定一种 Path 模式，后续打开必须复用该模式。

### 5.5 `fanout=4、H=4` 端到端定位例子

假设 key `alice` 最近一次 point 写入的源 Flush Epoch 是 `37`，当前命中的 Slab 为 order 2：

```text
S = [32,48)              // length = 4^2 = 16
KSE_S(alice) = 37 - 32 = 5
```

查询不能把 `5` 当成全局 Epoch，也不能直接由 `37 mod 256` 猜 stage。它在当前 SuperVersion 中执行：

```text
E_source = 32 + 5 = 37
Registry.ResolveActiveInterval(37) -> I=[32,48), stage=2, generation=7
PathAllocator.AssignForStage(alice, 2) -> partition 11
Registry.FindRun(I, 2, 11, 7) -> Bundle members [1008,1012]
member key-range binary search -> SST 1012
TableReader::Get(alice) -> full-key verified result
```

如果随后数据 Carry Fusion 把包含 Epoch 37 的数据移动到 stage 3，新 SuperVersion 的 `ResolveActiveInterval(37)` 会返回新的 stage/generation，再计算 `P_3(alice)`；Slab `[32,48)` 中的 KSE 仍是 5，不做逐 key 更新。

如果发生的是 Slab Parent Carry，把 `[0,16)、[16,32)、[32,48)、[48,64)` 合成 `[0,64)`，Parent builder 会把 absolute source Epoch 37 重新编码为 KSE 37。这是创建新 Slab generation，不是修改旧 entry。若 `alice` 被 active DeleteRange coverage命中，则跳过上述 Slab point fast path，交给 RangeDelete-aware Registry Get。

---

## 6. SST 与 Manifest 元数据

### 6.1 Table properties

每个标准 SST 写入以下 user-collected properties：

```text
epoch_slab.format_version
epoch_slab.epoch_begin
epoch_slab.epoch_end
epoch_slab.stage
epoch_slab.partition_id
epoch_slab.path_assignment_mode
epoch_slab.partition_map_version
epoch_slab.generation
epoch_slab.sequence_min
epoch_slab.sequence_max
epoch_slab.cycle_id
```

`[epoch_begin, epoch_end)` 表示该文件包含的数据所属原始 Flush Epoch 区间。物理 Compaction 可以扩大区间，但不能改写每条记录的 sequence。

### 6.2 File metadata

在 RocksDB fork 中为 `FileMetaData` 增加内存字段，或维护由 `file_number` 索引的并行 `EpochFileMeta`：

```cpp
struct EpochFileMeta {
  uint64_t file_number;
  uint64_t epoch_begin;
  uint64_t epoch_end;
  uint32_t stage;
  uint64_t partition_id;
  uint64_t partition_map_version;
  uint64_t generation;
  SequenceNumber smallest_seqno;
  SequenceNumber largest_seqno;
};
```

推荐使用并行 metadata map，减少对 RocksDB 公共结构的侵入；VersionEdit 中增加向前兼容的自定义 record tag。

### 6.3 Epoch Run Registry

Registry 管理 Epoch 区间到标准 SST 列表的映射：

```cpp
struct EpochRunKey {
  uint64_t epoch_begin;
  uint64_t epoch_end;
  uint32_t stage;
  uint64_t partition_id;
  uint64_t generation;
};

struct EpochRunRecord {
  EpochRunKey key;
  std::vector<uint64_t> file_numbers;
  PathMaterializationState materialization;
  EmptyReason empty_reason;
  RunState lifecycle;
};
```

`EpochRunRecord` 是 Bundle members 的阶段与时间注册项。每个 `file_number` 对应一个独立、完整的标准 SST 文件。

Registry 必须支持：

```text
ResolveActiveInterval(epoch, superversion)
FindRun(interval, stage, partition, generation)
FindFilesByUserKey(run_record, user_key)
ListCarrySiblings(stage, interval, partition)
ResolveGeneration(superversion, run_key)
```

`ResolveActiveInterval` 先在指定 SuperVersion 的 interval topology 中找到包含源 Epoch 的可见数据 interval，并返回其 `epoch_begin/end、stage、generation、partition_map_version`。随后才用 `AssignForStage(key,stage)` 计算空间 partition。不能先猜 partition 再调用一个未带 stage 的 `FindContainingEpoch`；这种顺序在 Carry pending、旧 reader 或 bottom tile 部分安装时存在歧义。若 interval 的目标范围已通过 relocation marker 沉底，则 Registry 直接把该范围解析到同一 SuperVersion 的 BottomRangeIndex。

文件列表按 smallest key 排序，点查使用文件边界二分，不增加 per-key router。

Registry 约束：

```text
materialization == kPending -> record 不可见
materialization == kEmpty   -> file_numbers.empty()
materialization == kMember  -> !file_numbers.empty()
materialization == kEmpty   -> empty_reason != kNone
materialization == kMember  -> empty_reason == kNone
```

`kEmpty` 是持久化的结构凭证，而不是省略记录。`EmptyReason` 至少区分 `kEmptyInput` 与 `kEmptyAfterFilter`，用于恢复校验和正确性测试。

### 6.4 Range-tombstone lane

每个 Epoch interval/generation 还维护一个不属于 point path 的 lane record：

```cpp
struct RangeTombstoneLaneRecord {
  uint64_t epoch_begin;
  uint64_t epoch_end;
  uint32_t stage;
  uint64_t generation;
  PathMaterializationState materialization;
  std::vector<uint64_t> tombstone_sst_file_numbers;
};
```

lane member 是只包含标准 RocksDB range-deletion block及必要 properties/footer 的完整 SST，以普通 file number 注册在 physical L0。它不进入逐 path occupancy，不进入 BBHash，也不改变 path count；Registry Get、Snapshot、iterator、恢复和 bottom Compaction必须把可见 lane 纳入输入。每个 interval 的 point paths 和 lane 都达到 `kEmpty/kMember` 后，该 interval 才满足 Carry readiness。

Upper Carry 可以把 `f` 个 sibling lanes归并成覆盖 parent interval 的新 tombstone lane，但不能仅因 point path Carry 完成就删除 child lanes。到达 bottom 时，ordered bottom Compaction把相关 lane 与 upper point inputs、overlapping bottom members放进同一个标准 CompactionJob，之后按 RocksDB snapshot/bottommost 规则决定保留或丢弃 tombstone。

---

## 7. Epoch Slab

### 7.0 功能开关与访问模式

Epoch Slab 是独立可配置组件：

```text
enable_epoch_slab = false
  不构建、不加载、不查询 Slab；
  latest Get 使用 Epoch Registry 顺序和每 SST member filter。

enable_epoch_slab = true
  Flush/Slab Carry 构建不可变 Slab；
  latest Get 优先走 Slab，失败后进入标准 bottom/fallback。
```

Slab 开启后支持两种内存访问模式：

```cpp
enum class SlabAccessMode : uint8_t {
  kFullyResident = 0,
  kTwoTier = 1,
};
```

`kFullyResident`：所有 active/required-retiring Slab retrieval 数据常驻 DRAM。普通本地开发和测试固定使用该模式，即 `enable_slab_secondary_cache=false`。Slab 文件仅用于进程重启恢复，不参与正常 lookup。

`kTwoTier`：生产环境使用。OBS 上的 RocksDB FileSystem 管理 WAL 之外的数据 SST；Slab 独立写入本机 NVMe/SSD 的 `slab_local_dir`。DRAM 固定保存 header、shard directory 和 synopsis，并用容量受限的 primary cache 保存热点 retrieval page。DRAM miss 从本地 Slab 文件读取完整页并放入 cache。

这里的 EVS 就是专用本地 Slab 文件目录，不映射为 RocksDB `SecondaryCache`，也不创建嵌套 RocksDB 实例。OBS 只保存标准 SST；本地目录必须能够容纳完整 active、required-retiring 和 building Slab。Slab 可由 OBS SST 重建，因此本地盘损坏不能导致已确认用户数据丢失。

配置约束：

```text
enable_slab_secondary_cache = false -> SlabAccessMode::kFullyResident
enable_slab_secondary_cache = true  -> SlabAccessMode::kTwoTier
enable_epoch_slab = false           -> secondary cache option 必须关闭或被拒绝
```

二级模式必须避免一次 negative lookup 触发多个 EVS page read。每个 Slab 的 DRAM synopsis 先判断该 key 是否可能存在；只有 synopsis 命中才读取对应 retrieval page。需要分别统计 synopsis false positive 和 Slab tag false route。

#### 本地 Slab 文件落盘

每个 Slab generation 对应一个不可变文件：

```text
<slab_local_dir>/<db_uuid>/<cf_id>/
  slab-<slab_file_number>-<generation>.eslab
```

落盘使用 RocksDB `FileSystem`/`WritableFileWriter` 抽象，执行：

```text
write slab-*.tmp
→ append header/shards/KSE/tag/build-stream/footer
→ Flush + Fsync file
→ atomic Rename to *.eslab
→ Fsync containing directory
→ publish SlabIntervalRecord in MANIFEST
```

Manifest 发布前崩溃留下的 `.tmp` 或未引用 `.eslab` 是 orphan。Manifest 已引用但本地文件缺失或 checksum 错误时，数据库以 `EpochRegistryGet` 启动服务，并在后台从 OBS SST 重建 Slab；不能把 Slab 文件当作用户数据的唯一副本。

文件的数据区按 `slab_secondary_page_bytes` 对齐，默认 64 KiB，每页独立 checksum。`kTwoTier` 使用 `RandomAccessFileReader` + `use_direct_reads=true` 读取对齐页，避免操作系统 page cache 与 Slab primary cache 双重缓存；metadata header/directory/synopsis 通过启动时顺序读常驻 DRAM。`kFullyResident` 使用 buffered sequential read 一次加载完整 retrieval 区，不使用 mmap/`mlock`，从而保持内存占用可统计且行为跨平台一致。

### 7.1 Slab 语义

Slab 是本地 Slab store 上的不可变 Locator：

$$
(CFID,UserKey)\rightarrow(Tag,KSE_{16})
$$

系统使用一个 Column Family，hash 输入保留 CFID。`KSE_{16}` 是固定 `uint16_t` local Epoch offset；Slab 不保存 file number。Compaction 改变文件位置后，逐 key entry 无须修改。

对 Slab `S=[b,e)`，令该 key 以 point record（Put、Delete 或合法 SingleDelete）在区间内出现过的源 Flush Epoch 集合为 `A_S(key)`。retrieval entry 严格定义为：

$$
E_S(key)=\max A_S(key),\qquad KSE_S(key)=E_S(key)-b
$$

不存在该 key 时不建立 entry。KSE 是相对当前 Slab 的无符号偏移，范围为 `[0,e-b)`；它不取模，必须与 Slab header 中的 absolute `b` 一起解码。Base Slab 长度为 1，所以 KSE 恒为 0；Parent Slab 合并时先恢复 child absolute Epoch，再保留最大值并相对新的 parent begin 重新编码。

定义 order 为 `k` 的 Slab：

$$
Slab(k,g)=[g f^k,(g+1)f^k)
$$

最大 order 为 `H-1`，不建立大小为 `W` 的非底层 Slab。每阶最多 `f-1` 个 active Slab：

$$
P_{max}=H(f-1)
$$

Slab 是按时间区间分块，不是按路径或 stage 文件分块。对于 `fanout=4、H=4`，合法 Slab 长度依次为 `1、4、16、64` 个 Epoch；任一时刻每种长度最多有 3 个 active intervals，因此最多 12 个。某个 Slab 可以同时包含许多空间 paths 的 key，但一个 key 在该 Slab 中只保存一个最新源 Epoch offset。查询按 `epoch_end` 从新到旧探测 active/required-retiring Slabs。

数据 run 与 Slab 的 interval 边界使用同一个 base-`f` 规则，但没有一一绑定的物理文件关系。数据 Carry 可以改变一个 Epoch 当前所在的 stage/run，Slab entry 仍保存原始 `E_source`；查询通过 `ResolveActiveInterval(E_source,SuperVersion)` 找到新 run。因此普通 Compaction、Carry Fusion 和 SST 切分都不更新逐 key KSE。

### 7.2 Slab 文件格式

```text
Header
  magic/version
  backend_id = BBHASH_V1
  absolute_epoch_begin/end
  order/cycle/generation
  fanout/H
  hash_algorithm = XXH3_128
  hash_seed
  kse_bits = 16
  tag_mode = PACKED12 or ALIGNED16
  shard_count
  has_range_tombstones
Shard Directory
BBHash Shards
Aligned uint16_t KSE Arrays
Packed or uint16_t Tag Arrays
Exact Range-Tombstone Coverage Directory
Hash-Collision Exception Directory
Front-Coded Build Stream
Checksums
Footer
```

每个 shard 同时满足：

```text
keys_per_shard <= Kmax
bytes_per_shard <= Bmax
```

Slab hash 不包含 PartitionID，避免 Locator 物理布局绑定 path shard。`slab_hash_seed` 与 `path_hash_seed` 独立。持久化格式固定使用带 seed 的 XXH3-128：低 64 bit 作为 BBHash key，高位生成 tag。构建时检测低 64 bit 相同但完整 key 不同的碰撞组，将其移入极小的 full-key exception directory；正常 BBHash 集合中不存在重复 hash，因此哈希碰撞不会造成集合内 key 覆盖。Range tombstone 不进入 BBHash，只把精确覆盖范围写入 fallback coverage directory；完整 tombstone 仍保存在标准 SST range-deletion block 中。

### 7.3 BBHash Slab 后端

```cpp
class BbhashSlabTable {
 public:
  Status Build(KeyEpochIterator* input,
               const SlabBuildOptions& options);
  LookupResult Lookup(const Slice& cfid_user_key) const;
  Status Verify() const;
};
```

生产实现固定使用分片 BBHash/BooPHF 算法，不暴露 backend 选择项。每个 shard 以完整序列化 `(CFID, user_key)` 作为逻辑集合，以去碰撞后的 64-bit hash 构建 MPHF。BBHash 返回稠密 slot，slot 对应两列不可变数据：

```cpp
using KSE = uint16_t;

KSE kse_by_slot[n];
PackedTagArray<12> tag_by_slot;  // slab_align_tags=false
```

KSE 固定为 16-bit `uint16_t`，保存 Slab interval 内的 Epoch offset，不随 fanout、H 或 tag 配置改变。启动时必须验证最大非底层 Slab interval 不超过 65536 个 Epoch，即 `f^(H-1) <= 65536`；不满足时拒绝该配置，不自动扩展 KSE。

tag 与 KSE 分开保存，并只提供一个布局开关。默认 `slab_align_tags=false`：每个 tag 使用完整 12 bit，连续打包到 64-bit word array；lookup accessor 处理跨 word 读取，不执行未对齐类型加载。设置 `slab_align_tags=true`：每个 tag 使用对齐的 `uint16_t` 并使用完整 16 bit。Slab 不可变，因此两种布局都不需要原子更新。

BBHash 结构目标约为 3 bit/key。默认 packed-12 tag 时 retrieval 主体约为 `3 + 16 + 12 = 31 bit/key`；aligned-16 tag 模式约为 `3 + 16 + 16 = 35 bit/key`，另加 shard directory 和极小的碰撞例外表。

构建失败时按 shard 独立更换 BBHash seed，最多重试 `slab_mphf_max_retries` 次；仍失败则把 shard 二分后重建。构建结果必须通过全 key replay 验证 tag 和 `uint16_t KSE` 后才能安装。正确性测试使用普通 `std::unordered_map<full_key, KSE>` 作为进程内 oracle，不形成第二种持久化 Slab backend。

#### 哈希、冲突与正确性边界

Slab 依赖哈希，但不依赖“普通哈希表槽位不冲突”这一假设。构建时先检测 XXH3 低 64 bit 碰撞，再由 BBHash 为普通集合内每个不同 key hash 建立确定槽位；构建器通过换 seed、重建 shard 或切小 shard 解决不可构建情况。集合内两个完整 key 不会因为哈希相同而互相覆盖。

对不属于该 Slab 的 key，MPHF 仍会返回某个槽位，所以查询必须先比较独立 tag；tag 命中后才读取同 slot 的 `uint16_t KSE` 并还原候选 Epoch。误命中概率在 packed-12 模式为 `2^-12`，在 aligned-16 模式为 `2^-16`；它不是正确性证明。最终读取 Bundle 所引用的独立 SST 后，标准 `TableReader::Get` 比较完整 internal key。完整 key 不一致就继续探测更旧 Slab，因此哈希碰撞或 tag 碰撞最多增加一次误路由，不会返回错误值，也不会覆盖集合内 key。

查询先检查 collision exception directory；命中碰撞组时比较完整 key 并直接取得 tag/KSE。普通 key 才进入 BBHash。异常目录为空是常见情况，但实现不能把“64-bit 碰撞极少”当作正确性条件。

### 7.4 Base Slab 构建

Flush 的标准 SST builder 同时向 `SlabInputCollector` 发送 point user key，并把 `DeleteRange` 的 start/end 发送到 coverage collector。point 输入按 internal key 排序，因此对同一 user key 只保留该 Flush Epoch 的一条 Locator entry；完整 range tombstone 及其 sequence 写入该 Epoch 的标准 tombstone-lane SST member。

Base Slab 覆盖单 Epoch，offset 恒为 0。构建顺序：

```text
MemTable sealed and epoch allocated
→ build standard SST files
→ collect distinct point user keys + exact range coverage
→ if enabled, build base Slab on EVS
→ fsync/checksum SST and optional Slab
→ one Manifest install
```

Slab 覆盖整个 Epoch interval，不按 path 建立。某个 point path 为 `kEmpty` 时，该 path 没有 point key，也不需要 KSE entry；同一 Epoch 其他 path 的 key 正常进入 Base Slab，range tombstone由 interval-global lane独立表达。若 point-key 集合为空但存在 range tombstone，不创建 BBHash retrieval shard，但仍创建 coverage directory并发布 `COMPLETE_MEMBER`。只有 point-key 和 range-tombstone 集合都为空时，才发布零 entry 的 `SlabIntervalRecord`：

```text
epoch_begin/end
order/generation
entry_count = 0
state = COMPLETE_EMPTY
```

该 descriptor 证明 interval 已完成，不能通过“没有 Slab 文件”表达，否则恢复和 Parent Carry 会把它误判为尚未构建。

### 7.5 Parent Slab Carry

当 `f` 个相邻同阶 `SlabIntervalRecord` 都进入 `COMPLETE_EMPTY/COMPLETE_MEMBER` 终态：

```text
enumerate child key streams
→ merge by user key
→ retain newest absolute Epoch per key
→ union child range coverage for fallback routing
→ encode local offset from parent begin
→ build immutable parent shards
→ persist and verify
→ Manifest replaces child Slab records with parent
```

Parent builder 枚举非空 child 的 point-key stream 与 range-tombstone stream，并把空 child 作为零长度输入。只有全部 child 同时没有 point key 和 range tombstone，才生成覆盖父 interval 的 `COMPLETE_EMPTY` descriptor。Slab Carry 的 readiness 因而只依赖 interval completion，不依赖物理 Slab 文件数。

BBHash 本身不可枚举，因此每个 Slab 保存紧凑可枚举 build stream，也可以从当前非底层 SST member 的 key sidecar 重建。在本地 `.eslab` 文件内附加 front-coded `(CFID, user_key, KSE16)` build stream；空间统计把它计入 Slab 持久化空间，fully-resident 模式只加载 retrieval 部分。

### 7.6 DeleteRange side index

`DeleteRange(begin,end)` 可能删除一个在该 Slab 中没有 point entry 的 key，因此不能由 BBHash/KSE 表达，也不能依靠 tag 误命中。初版不让 Slab 直接裁决 range deletion；每个 Slab 只保存精确、有序、合并相邻区间后的 coverage directory：

```cpp
struct SlabRangeDeleteCoverage {
  std::string start_user_key;
  std::string end_user_key;
};
```

coverage lookup 只有两个结果：`definitely_not_covered` 可以继续 Slab 快速路径；`covered` 必须切换到 `EpochRegistryRangeDeleteAwareGet`。它不能直接返回 NotFound，也不保存或比较 tombstone sequence。所有 active/required-retiring Slab 的 coverage directory 在 fully-resident 和 two-tier 模式下都常驻 DRAM，并单独计入 `slab_range_delete_coverage_bytes`。目录使用 Column Family comparator 精确检查 `[start,end)`；概率 synopsis可以在目录前减少比较，但不能产生 false negative。

`EpochRegistryRangeDeleteAwareGet` 枚举指定 SuperVersion 中所有可能相关的 point members、全局 tombstone-lane members 和 bottom member，并复用 RocksDB 完整 internal sequence、GetContext 与 RangeDelAggregator 语义。Snapshot Get 和 iterator 始终走同一 Registry/标准 RocksDB 路径。这样 DeleteRange 正确性不依赖 KSE 保存多个版本，代价是被 active upper range tombstone覆盖的 latest Get 失去 Slab 快速路径。

完整 range tombstone及其 sequence 存放在独立、标准 RocksDB tombstone-lane SST member 的 range-deletion block 中。lane 以 Epoch interval/generation组织但不属于 hash/ordered point path，不参与逐 path occupancy；Bundle/Registry 单独记录它的 file number、interval 和 terminal state。Upper point Compaction 可以暂不回收被覆盖的数据；最终进入 bottom 的全局有序 Compaction必须把相关 lane members 纳入同一个标准 CompactionJob。lane 在其所有依赖 Carry 完成前不能删除。

Column Family 创建和打开时必须验证 `merge_operator == nullptr`。本实现支持 Put、Delete、SingleDelete 在 RocksDB 原生合法性边界内以及 DeleteRange；`DB::Merge` 明确返回 `NotSupported`，因此 Slab 不需要保存同一 interval 内的 operand/base version chain。

### 7.7 tag 误路由率与验证

令一次点查实际进入 tag 比较的 Slab 数为 `M`。单个 Slab 对集合外 key 的 tag 误命中概率为：

$$
p_b=2^{-b},\qquad
b=\begin{cases}12,&slab\_align\_tags=false\\16,&slab\_align\_tags=true\end{cases}
$$

一次点查至少发生一次 tag 误路由的概率为：

$$
P_{route}(M,b)=1-(1-2^{-b})^M
$$

误路由次数期望为：

$$
E[C\mid M]=M\cdot2^{-b}
$$

对于默认 `fanout=4`、`H=4`，最多存在 `P_max=H(f-1)=12` 个 active Slab。若 radix 状态在完整 cycle 中均匀出现，则时间平均 active Slab 数为：

$$
E[M_{active}]=H\frac{f-1}{2}=6
$$

对需要检查全部 active Slab 的 miss 或 bottom-key 查询，在不计 synopsis 剪枝时：

| tag 模式 | 单 Slab误命中 | 平均 `M=6` 至少一次误路由 | 最坏 `M=12` 至少一次误路由 |
|---|---:|---:|---:|
| packed-12 | `1/4096 = 0.024414%` | `约 0.1464%` | `约 0.2926%` |
| aligned-16 | `1/65536 = 0.001526%` | `约 0.00915%` | `约 0.01831%` |

对命中非底层的 key，`M` 只计算真实 Slab 之前探测的更新 Slab；真实 Slab 的 tag 必然匹配，不计作碰撞。若粗略假设目标在平均 6 个 active Slab 中等概率分布，则平均约有 `2.5` 个更新 Slab，误路由次数期望约为：packed-12 `2.5/4096 = 0.0610%`，aligned-16 `2.5/65536 = 0.00381%`。频繁命中最新 Slab 的热点 key 更接近 0；miss 和 bottom key 则接近表中的 `M=6` 平均值。

因此不存在与 workload 无关的唯一“平均碰撞率”。对任意查询分布，准确期望为：

$$
E[C]=\frac{E[M(q)]}{2^b}
$$

其中 `M(q)` 必须从实际 Slab probe 统计得到。BBHash 构建时的 64-bit hash 碰撞由 full-key exception directory 精确处理，不计入上述 tag 误路由率。

这是 tag 候选误路由率，不是返回错误值的概率。tag 命中只生成候选 Epoch，最终必须由标准 RocksDB `TableReader::Get` 验证完整 internal key；错误 tag 命中不能停止查询。DRAM synopsis 会降低实际 `M`，因此运行时平均值使用：

$$
\widehat{P}_{route}=\frac{epoch\_slab\_false\_routes}{epoch\_slab\_lookup\_count},\qquad
\widehat{M}=\frac{epoch\_slab\_probes}{epoch\_slab\_lookup\_count}
$$

### 7.8 Slab cache key 与淘汰

二级模式的缓存键必须包含完整 generation 身份：

```text
(slab_file_number, slab_generation, shard_id, page_id)
```

cache key 使用完整 generation 身份，cache value 是校验后的 immutable page。淘汰策略使用分片 LRU 或 CLOCK。

Slab 安装后先发布 generation，再允许 cache fill；Slab 退休时先从可见 generation 移除，cache 中旧页可以 lazy eviction，但任何查询都必须通过当前 SuperVersion 的 generation 检查。

---

## 8. 写入与 Flush 流程

### 8.1 Epoch 分配

在 MemTable 进入 immutable queue 时：

```cpp
epoch = epoch_manager->AllocateAtMemTableSeal();
immutable_memtable->SetFlushEpoch(epoch);
```

同一 WriteBatch 和同一 MemTable 中的 sequence 顺序由 RocksDB 保证。跨 MemTable 的 epoch 顺序必须与 sequence 区间顺序一致。

### 8.2 Flush 输出

Flush iterator 构建 stage 0 root 的标准 SST；空间 Scatter 从后续 Carry 开始：

```text
MemTable internal-key stream
→ PathAllocator::AssignForStage(user_key, 0) == root 0
→ standard TableBuilder
→ one or more target-size physical L0 SST for root point run
→ independent standard tombstone-lane SST when DeleteRange exists
```

Point records按 user key 分派。Range tombstone `[start,end)` 不复制到各 point paths，而是写入该 Epoch 独立的标准 tombstone-lane SST range-deletion block；Slab 同时记录精确 coverage range用于决定 latest Get 是否回退。lane 对 hash 和 ordered-prefix 使用相同语义，Bundle/Registry 单独保存其终态，因此 range deletion 不依赖 key hash，也不会把一个 tombstone放大到所有 hash partitions。逐 path occupancy 只描述 point members；interval Carry readiness还必须同时等待 tombstone lane 进入 `EMPTY/MEMBER` 终态。

Base generation 的 root point state 与 tombstone-lane state 先初始化为 `kPending`；各自完成后转为 `kEmpty/kMember`，二者都终结后才进入顺序安装队列。后续 Carry Scatter 到多个 child paths 时，同样先把全部目标 child states 置为后台 `kPending`，空 child发布 `kEmpty(kEmptyInput)` 且不创建 SST，所有 children 与 lane 都终结后才能安装。

### 8.3 顺序安装

Flush 可以并行 build，但 `EpochInstallCoordinator` 只提交从 `committed_epoch+1` 开始的连续完成项：

```cpp
pending[epoch] = durable_flush_artifacts;
while (pending.contains(committed_epoch + 1)) {
  InstallFlushAndBaseSlab(pending[next]);
  committed_epoch = next;
}
```

这样查询的新旧顺序、Slab 顺序与 RocksDB sequence 顺序一致。

---

## 9. 点查询执行

### 9.1 latest-value 快速路径

```text
1. RocksDB mutable MemTable
2. RocksDB immutable MemTables
3. exact upper Slab range-delete coverage directory；命中则 Registry fallback
4. optional fixed-size Hot KSE Cache
5. active/retiring Epoch Slabs, newest first
6. reconstruct absolute source Epoch
7. Registry 解析 active interval/stage/generation
8. PathAllocator 按 resolved stage 计算候选 path
9. Bundle directory + member range 定位标准 SST
10. TableCache/TableReader::Get with full internal-key verification
11. 必要时查询 ordered bottom range index
12. 返回经过标准 TableReader 完整 key 验证的最新 point/point-delete
```

若任何 active/required-retiring Slab 的精确 range-delete coverage directory覆盖查询 key，整个查询立即改走 `EpochRegistryRangeDeleteAwareGet`，由标准 RocksDB sequence/RangeDelAggregator 裁决，Slab 不直接判删除。未触发该 fallback 时，Slab candidate没有找到完整 key就继续旧 Slab；可能原因包括 tag collision、候选 path 为 `kEmpty`、候选 member 边界、旧 generation 或正在迁移的 Compaction。`kEmpty` 只描述该 path 没有 point SST，不是某个完整 key 的确定性 negative proof，不能据此终止点查。Column Family 没有 MergeOperator，不存在 operand/base continuation。

### 9.2 Slab 关闭时的 Registry Get

Slab 关闭时，`EpochRegistryGet` 按以下顺序执行：

```text
MemTables
→ non-bottom EpochRunRecords by absolute interval descending
→ candidate Bundle members by key range/hash path
→ per-member Bloom/index/TableReader::Get
→ bottom range index
```

Registry 使用 absolute Epoch 和 member sequence range 排序，不使用 L0 file number 代表新旧。该模式既是 Slab OFF 的正式执行路径，也是 Slab 故障时的安全回退路径。

### 9.3 Snapshot Get

显式 Snapshot、历史 sequence 和复杂 read callback 使用 `EpochRegistrySnapshotGet`：按 Registry 枚举所有可能包含 snapshot-visible point versions 和 range tombstones 的非底层 groups，并在底层 member 中继续查找。候选结果按 RocksDB internal-key sequence、point deletion 和 RangeDelAggregator 语义组合；Column Family 要求 `merge_operator == nullptr`。

接口选择：

```cpp
if (read_options.snapshot != nullptr || read_callback != nullptr) {
  return EpochRegistrySnapshotGet(...);
}
if (options.enable_epoch_slab) {
  return EpochSlabLatestGet(...);
}
return EpochRegistryLatestGet(...);
```

### 9.4 bottom 查询

底层 members 全部位于 physical L0，但 Registry 的 bottom range index 始终按完整 user key 维护范围不重叠。查询根据 key 二分定位一个独立 SST member，再执行标准 Bloom/index/data block 查询。该规则对 hash 和 ordered-prefix 两种上层路径都相同。

### 9.5 correctness oracle

开发和 debug 模式使用覆盖所有 physical L0 members 的标准 merging internal iterator 作为 oracle：

```text
result_fast = EpochSlabLatestGet
result_reference = FullL0MergingIteratorGet
assert(result_fast == result_reference)
```

Release 模式遇到 Slab checksum、generation 或 cache-page 校验失败时进入 `EpochRegistryGet`。Registry 本身恢复失败时数据库进入受控只读诊断状态。

---

## 10. Epoch Compaction

### 10.1 文件组与 Carry

每个非底层 `EpochRunRecord` 表示一个 Epoch interval/path 的已提交结构状态。记录可以引用标准 SST 文件，也可以是显式 `kEmpty`。收齐 `f` 个相邻 sibling interval 的 `kEmpty/kMember` 终态记录时形成 CarryTask；缺少记录或出现 `kPending` 都表示尚未收齐。

Carry Planner 输入：

```text
absolute epoch interval
source stage
target stage
partition range
path assignment mode
source file metadata
occupancy bitmap
range-tombstone lane metadata/state
estimated bytes/keys
bottom overlap metadata
```

输出是一组独立 range tile。

### 10.2 空输出状态与 Empty elimination

空输出有两种来源，二者不能混淆。

`kEmptyInput` 在规划阶段即可确定：目标 tile/path 没有任何输入 member，不运行 CompactionIterator：

```text
Bundle occupancy bit = 0
member count = 0
PathMaterializationState = kEmpty
EmptyReason = kEmptyInput
直接推进 occupancy/carry state
```

`kEmptyAfterFilter` 只能在存在输入并完整执行标准 RocksDB Compaction 后确定。例如所有版本在 snapshot、tombstone 和底层覆盖规则下均可安全丢弃，最终没有生成输出 SST。任务必须先完成全部输入读取和过滤，再发布：

```text
delete all consumed input members
Bundle occupancy bit = 0
PathMaterializationState = kEmpty
EmptyReason = kEmptyAfterFilter
publish replacement EpochRun/Bundle generation atomically
retain old Slab descriptors until replacement Slab is ready
```

`kEmptyAfterFilter` 不能走规划阶段的 `m=0` 快捷路径，也不能仅因输出 builder 尚未创建就提前判空。其删除合法性完全沿用 RocksDB 对 snapshot、point/range tombstone 和 bottommost-level 的判断。旧 Slab 在 replacement ready 前可以继续给出 stale candidate；Registry 解析到 `kEmpty` 后继续查询，因此只增加探测，不影响结果。无论哪种空状态，结构凭证都参与后续 Carry readiness，但不创建 SST。

逐 path 的 `m=0` 只表示该 point path 无输入，不代表同一 Epoch interval 没有 range tombstone。tombstone lane 使用独立终态和 Carry；它不强迫空 point path 创建 SST，也不能因所有 point paths 为空而被遗漏。

### 10.3 `m=1`：整 SST metadata promotion

只有一个来源且来源 member 可以完整归属目标 path 时，直接把标准 SST member 重新登记到新的 Epoch stage/group：

```text
physical file number unchanged
physical RocksDB level remains L0
EpochRunRegistry ownership changes
no data read/write
```

Ordered-prefix 模式下，若唯一来源 member 跨越目标 range boundary，则使用标准 CompactionJob 重写为边界对齐 SST 文件。Hash 模式下，若 member 同时包含多个下一阶段 hash digit，也进行重写和分派；每个阶段输出按下一阶段 PathAllocator 规则切分，提高整 member promotion 比例。

### 10.4 `m>1`：标准物理归并

多个来源存在时，使用 RocksDB 标准 merging iterator、CompactionIterator 和 TableBuilder：

```text
standard SST member inputs
→ internal-key merge
→ snapshot/tombstone processing
→ PathAllocator-aware output cutting/dispatch
→ independent standard SST files registered as L0 Bundle members
```

所有输出成员加入 physical L0。进入 bottom stage 时，输入与 Registry 中重叠的 bottom members 一起归并，输出新的范围不重叠 bottom members。

高层 Scatter 与 bottom merge 不是两套 Compaction。所有 `m>1` 都复用同一个 RocksDB CompactionJob、merging iterator、CompactionIterator 和 TableBuilder；区别只在 Picker 提供的输入集合与输出分区器：

```text
upper physical Compaction:
  sibling/Carry upper inputs
  -> one merge/CompactionIterator pass
  -> child-path SST outputs

bottom physical Compaction:
  sibling/Carry upper inputs + overlapping existing bottom SSTs
  -> the same one merge/CompactionIterator pass
  -> non-overlapping bottom SST outputs
```

因此“高层少一步 overlap merge”精确地说，是同一次物理 Compaction 少了 `overlapping existing bottom SSTs` 这一组输入，并不是少执行一个独立 merge pass。Scheduler 可以给两者不同资源类别，但执行引擎和正确性语义必须完全一致。

### 10.5 多层 Carry Fusion

若 radix 状态表明 Carry 连续跨越 `r` 个阶段，Planner 不依次生成中间 L0 SST，而是：

```text
collect all source standard SST members in carry subtree
→ compute final target path/range tiles
→ per tile prune empty/non-overlap sources
→ one physical merge directly to final non-bottom stage or bottom
```

中间阶段只出现在任务计划中，最终输出是独立标准 RocksDB SST，并登记到目标 Epoch Bundle record。Hash 模式进入 bottom 时，Fusion 的最终输出器切换为 ordered bottom partitioner，将所有 hash 路径重新汇合为全局 user-key 有序 bottom members。

Fusion 的正确性条件：

- 输入 internal key 集合与逐层执行相同；
- 所有相关 range-tombstone lanes 在 upper 阶段被等价 Carry，并在最终 bottom Compaction 中完整纳入；
- 输出 comparator 顺序相同；
- CompactionIterator 使用相同 snapshot/tombstone horizon；
- 每个最终 path/range tile 的输入集合完整；
- VersionEdit 原子删除所有被替代输入并添加最终输出；
- 未参与目标 tile 的文件不能被误删。

### 10.6 Range tile

大 Carry 按最终连续 key range 切成 tile：

```text
tile_bytes <= compaction_tile_bytes
tile_input_files <= max_tile_inputs
running_tiles <= max_background_tiles
```

每个 tile 独立生成标准 SST files。普通非底层 Carry 可以在所有 tile 完成后用一个有界 VersionEdit 安装；bottom Carry 使用第 12.6 节的逐 tile 原子安装，避免超大沉底任务等待所有输出完成后才整体可见。两种安装方式都必须保证单个 VersionEdit 和 Bundle directory 不超过配置上限。

### 10.7 底层 Compaction

Registry 中的 bottom stage 保持范围不重叠不变量，所有 bottom members 仍位于 physical L0。最终 Carry 的每个 tile：

```text
upper L0 Epoch members
+ relevant range-tombstone lane members
+ overlapping bottom-stage L0 members
→ standard physical merge
→ new non-overlapping bottom-stage L0 members
```

进入 bottom 时，目标范围数相对末级非底层 partition 数继续扩大 `f` 倍。这是最终空间分区，不是额外 Epoch stage：`H`、Slab order、KSE 范围和 `W=f^H` 均保持不变。Ordered-prefix Planner 分别处理每个末级 path 的 `f` 个 children；hash Planner 汇合所有相关 hash paths后按全局 bottom boundaries 重排。最终 bottom ranges 的 user-key 范围互不重叠，可以由独立 bottom tile 执行。

Ordered-prefix 模式按已有连续 path range 选择 bottom overlap。Hash 模式在 cycle 最终 Carry 时同时纳入可能产生该 user-key tile 的所有 hash paths，再按 ordered bottom boundaries 输出；Planner 对 hash-path completeness 进行断言和 Manifest 校验。

若目标底层范围为空且输入是一个完整、边界对齐的标准 SST member，Registry 将其直接登记为 bottom-stage member；存在重叠时执行物理归并。

---

## 11. Epoch Bundle 实现

### 11.1 Bundle 元数据

```cpp
struct BundleMemberMeta {
  uint64_t file_number;
  uint64_t file_size;
  uint64_t path_id;
  SequenceNumber smallest_seqno;
  SequenceNumber largest_seqno;
  std::string smallest_internal_key;
  std::string largest_internal_key;
};

struct EpochBundleMeta {
  uint64_t bundle_id;
  uint64_t generation;
  uint64_t cycle_id;
  uint64_t epoch_begin;
  uint64_t epoch_end;
  uint32_t stage;
  uint64_t path_count;
  DynamicBitmap occupancy;
  std::vector<PathMaterializationState> path_states;
  std::vector<EmptyReason> empty_reasons;
  std::vector<BundleMemberMeta> members;
  PathMaterializationState tombstone_lane_state;
  std::vector<BundleMemberMeta> tombstone_lane_members;
  uint64_t total_member_bytes;
  uint32_t metadata_checksum;
};
```

每个 `file_number` 指向普通、独立的 RocksDB SST 文件。Bundle 只保存成员关系、每 path 终态、tombstone lane 终态和聚合统计，不保存 SST offset 或数据字节。`occupancy[path]` 是 point `path_states[path] == kMember` 的派生位，不包含 lane；`kEmpty` 必须有显式 state，不能只靠 member 缺失推断。已发布 Bundle 的 paths 和 lane 都不允许包含 `kPending`。Registry 从 Bundle record 建立 path index、smallest-key index和独立 range-tombstone lane index。

### 11.2 Bundle 构建与安装

```text
Flush/Compaction internal-key stream
→ PathAllocator dispatch
→ standard TableBuilder per non-empty path
→ standard tombstone-only TableBuilder when DeleteRange exists
→ finish and persist independent RocksDB SST files
→ finalize every point path and tombstone lane as kEmpty or kMember
→ collect FileMetaData, path states and occupancy bitmap
→ build EpochBundleMeta
→ one VersionEdit publishes files + Bundle + EpochRun + optional Slab
```

Bundle builder 不参与 SST 写入，不改变 TableBuilder 输出。一个 Flush Epoch 生成一个 base Bundle；一次 Carry 的最终 stage 按有界 range tile 生成一个或多个 Bundle records。每个 record 的成员数和编码字节数由以下配置限制，以控制 MANIFEST record、恢复内存和单次计划开销：

```text
member_count <= bundle_max_members
encoded_metadata_bytes <= bundle_max_metadata_bytes
```

### 11.3 Compaction 输入规划

Planner 从 Registry 中直接读取已解码的 Bundle directory：

```text
SourceMask = bundle.occupancy intersect target_paths
members = bundle.path_index[SourceMask]
m = number of members overlapping the target tile
```

- `m=0` 且无输入：发布 `kEmpty(kEmptyInput)`，只推进 Carry/occupancy 状态；
- `m=1`：边界一致时只更新 member 的 Bundle/Registry ownership；
- `m>1`：按 `file_number` 打开真实标准 SST，建立 RocksDB merging iterator；执行后零输出则发布 `kEmpty(kEmptyAfterFilter)`。

Bundle 让 Planner 在打开 SST 前就知道空 path、真实成员、key range、sequence range 和估算字节，因此不需要遍历整个 physical L0 或试开每个候选文件。Range tile 可在计划阶段并行生成；普通非底层 Carry 使用一个有界 VersionEdit，超大 bottom Carry 按互不重叠 tile 分别原子发布。

### 11.4 实际收益边界

Epoch Bundle 优化控制面，而不合并数据文件：

1. 空 path 保存 `kEmpty` 完成凭证和 occupancy 0，不生成空 SST；
2. Compaction 从 Bundle path index 直接取得输入集合，减少 L0 全表扫描、候选排序和重复 overlap 计算；
3. `m=0/m=1/m>1` 可在打开数据文件前判定，空消除和 metadata promotion 的决策成本稳定；
4. 每个可见替换单元的文件增删、Bundle ownership、EpochRun 与必要的 bottom range index 由同一个 edit 原子安装；bottom Carry 的父完成状态由 tile completion bitmap 汇合；
5. 恢复时按 Bundle record 重建 radix/occupancy/成员拓扑，不需要从文件名或逐 SST properties 猜测分组；
6. 聚合统计支持按 Bundle 进行优先级、反压、tile 预算和 Carry Fusion frontier 计算。

Bundle 本身不减少非空 SST 的文件数、open/close、SST fsync、OBS 对象数或 `m>1` 归并的数据字节。Compaction 数据 I/O 的实质减少来自 Empty elimination、metadata promotion 和 Carry Fusion；Bundle 的作用是快速、可靠地识别并调度这些机会，尤其避免高空分区率时的枚举开销。

### 11.5 Manifest 与生命周期

一个原子替换单元的 VersionEdit 同时发布：

```text
RocksDB AddFile/DeleteFile for independent physical L0 SSTs
EpochBundleAdd/Delete(bundle_id, metadata_checksum, encoded directory)
EpochBundleMemberMove(file_number, old_bundle_id, new_bundle_id)
EpochRunAdd/Replace
BottomRangeIndexEdit when stage == H
SlabAdd/Delete when enabled
```

`m=1` promotion 只改变 member 的 Bundle/Registry ownership，`file_number` 和 SST 文件不变。旧 Bundle record 在其 generation 不再被任何 SuperVersion 引用后释放内存；SST 文件仍由 RocksDB 原有 obsolete-file 规则回收。恢复时校验 Bundle metadata checksum、member file existence、FileMetaData 一致性以及以下状态不变量：`kPending` 不可见、`kEmpty` 无 member、`kMember` 至少有一个 member、occupancy 与 path state 完全一致。

### 11.6 Bundle 配置

```cpp
struct EpochBundleOptions {
  uint32_t bundle_max_members = 4096;
  uint64_t bundle_max_metadata_bytes = 8ULL << 20;
};
```

Epoch Bundle 始终作为 Epoch Carry 的元数据组织单元存在；阈值只决定一个 Carry 使用多少个有界 Bundle records，不改变 SST 文件布局或查询结果。

---

## 12. Compaction 调度与反压

### 12.1 确定性 Carry 预测

每次 `committed_epoch` 推进后，Scheduler 根据 radix 状态计算预测窗口内每次 Carry 的触发 Epoch、深度和最终 Frontier。预测不靠历史概率猜测；Epoch 决定 Carry 时间，Bundle/Registry 提供实际 occupancy、member bytes 和 bottom overlap：

```text
UpcomingCarryForecast
  trigger_epoch
  carry_depth
  frontier_paths/ranges
  upper_input_bytes
  overlapping_bottom_bytes
  estimated_output_bytes
  estimated_read_bytes
  estimated_write_bytes
  estimated_tile_count
  estimated_cpu_nanos
  estimated_builder_memory_bytes
  estimated_output_files
```

对下一次沉底，保守估计：

```text
W_bottom_next = estimated_read_bytes + estimated_write_bytes
T_until = estimated time until trigger_epoch
T_drain = (bottom_backlog_io_bytes + W_bottom_next)
          / bottom_reserved_io_bytes_per_sec
```

`estimated_output_bytes` 使用输入 live-byte 比例和最近同类 bottom tile 的压缩/删除统计估算，并乘 `compaction_output_reservation_ratio`；估算不足只影响调度，不能影响输入完整性或删除判断。预测在 occupancy、bottom overlap、写入速率或可用带宽显著变化时重算，并把 forecast generation 与其依据的 Registry generation 绑定，禁止使用过期预测启动任务。

### 12.2 全局 I/O credit 与资源预留

后台任务不能只依赖线程数限流。Scheduler 使用统一 byte-credit ledger，至少区分：

```text
flush/WAL reserve
bottom Carry reserve
heavy/ordinary upper Carry reserve and budget
Slab builder budget
foreground-read headroom
```

`compaction_device_budget_bytes_per_sec` 表示压测得到的可持续设备或 OBS 数据面预算；`bottom_reserved_io_fraction` 为即将到来的 bottom Carry 保留份额，`upper_carry_reserved_io_fraction` 防止高层重型 Compaction 长期饥饿。未使用的 reserve 可以临时借用，但 forecast 进入相应预警窗口后必须可回收，不能由已启动的大任务长期占用。Slab builder 使用独立线程与较低优先级，不得消费 bottom 或 heavy-upper reserve。

启动 physical merge tile 前必须同时取得：

```text
estimated read credits
estimated write credits
output-space reservation
one task slot
```

本地文件系统预留临时输出空间；OBS 模式预留本地 staging bytes、上传并发和预计对象字节。任务结束后按实际字节结算 credit 并释放多余空间。无法取得空间 reservation 时不启动新 merge，转入提前反压，避免输出中途耗尽空间。

### 12.3 提前反压与硬上限

反压同时使用 deadline 和 backlog 两类条件。若：

```text
T_drain >= T_until * (1 - bottom_deadline_margin)
```

则在沉底 Carry 正式触发前逐步降低写入速率；如果预计 drain time 继续恶化，或达到任一硬阈值，则停止接收新的 MemTable seal，直到 backlog 回落：

```text
pending_groups > Q
pending_bytes > B
bottom_backlog_io_bytes > bottom_hard_backlog_io_bytes
allocated_epoch - committed_epoch > Emax
retiring_generations > Rmax
output reservation unavailable
```

软反压速率由“在 deadline 前排空预测工作量”反推，并设置最小/最大变化步长，避免吞吐振荡。该判断同时覆盖下一次沉底和预测窗口内的大规模非底层 Compaction：后者的 deadline 是其输出必须供下游 Carry 使用或队列达到生命周期上限之前。即使当前队列很短，只要任一预测重型 Carry 无法在剩余时间内完成，也必须提前限流；路径可分离时优先对产生该 Frontier 的相关路径局部反压。任何情况下都不得突破 Locator 可覆盖的 absolute-Epoch 生命周期。

### 12.4 任务优先级

推荐优先级：

```text
1. bottom carry blocking cycle retirement
2. sealed queue approaching limit
3. carry depth larger的任务
4. hot partitions
5. ordinary upper carries
6. Slab parent build
```

同优先级内使用 deadline 和已等待时间排序，防止热点 path 或连续 bottom wave 使普通 upper Carry 永久饥饿。Flush/WAL 和 foreground read 的保留资源不参与该优先级竞争。

### 12.5 有界队列与自适应重型 Carry 并发

每个 partition/stage 维护：

```text
active groups
pending carry groups
running generation
sealed queue length
```

达到以下任一阈值时对写入施加反压：

```text
pending_groups > Q
pending_bytes > B
allocated_epoch - committed_epoch > Emax
retiring_generations > Rmax
```

KSE 回绕窗口保持由 `fanout` 和 `non_bottom_stages` 确定的固定上界；队列达到阈值时直接反压，避免 backlog 突破 Locator 可覆盖的 Epoch 生命周期。

全局并发还满足：

```text
running_tiles <= max_background_tiles
0 <= running_bottom_tiles <= max_bottom_tiles
```

固定为 1 或 2 个 bottom workers 可能使沉底持续过久，固定开满又会耗尽磁盘带宽、设备队列和压缩 CPU。因此 `max_bottom_tiles` 只是经过设备压测得到的绝对上限，运行时由闭环控制器在 `[min_bottom_tiles,max_bottom_tiles]` 内选择 active limit；没有 bottom backlog 时 active limit 为 0。

同一控制必须覆盖大规模非底层 Compaction。深层 Carry Fusion 即使尚未触及 bottom，也可能一次读取大量 upper SST、把记录 Scatter 给大量 child builders并重新压缩；hash 模式还包含额外的 hash dispatch 和跨 builder 写入。Scheduler 按预计资源成本而不是仅按目标 stage 分类：

```text
metadata-only: m=0 或可直接 promotion 的 m=1
ordinary-upper: 小规模非底层 Carry
heavy-upper-compaction: estimated I/O、Carry depth、builder memory
                        或 output files 任一超过阈值
bottom: 包含 bottom overlap 或最终输出到 bottom
```

这些名称只是 Scheduler resource classes，不定义新的 Compaction 类型或执行路径。`metadata-only` 不占 physical merge slot；`ordinary-upper` 使用剩余普通预算；`heavy-upper-compaction` 和 `bottom` 都执行第 10.4 节的标准 physical Compaction，并受全局 I/O/CPU/内存安全线以及各自动态并发上限约束。Carry Fusion 的最终 tile 按实际最终目标分类：进入 bottom 的 tile 计入 bottom，停在非底层但成本很大的 tile 计入 heavy upper。

每个控制周期计算两个值：

```text
C_required = ceil(remaining_bottom_io_bytes
                  / (remaining_deadline_seconds * per_tile_io_rate_ewma))

C_safe = min(max_bottom_tiles,
             io-credit允许的并发,
             device latency/queue headroom允许的并发,
             background CPU headroom允许的并发,
             output-space/OBS request credit允许的并发)

C_target = min(C_safe, max(min_bottom_tiles, C_required))
```

`per_tile_io_rate_ewma` 和每 tile CPU 成本按最近同类型、相近输入规模的任务更新。设备保护不能只看 bandwidth utilization：NVMe 在带宽未满时也可能因 queue depth 导致前台读尾延迟升高，因此同时观察实际读写 bytes/sec、I/O completion latency、queue depth、RocksDB read P99、Flush lag 和 write stall。CPU 水位使用 Compaction/压缩线程消耗占整机 CPU capacity 的比例，不使用单核百分比。前台 P99 baseline 在预热期和无资源压力窗口采集，只允许缓慢更新；高压窗口不能把已经恶化的延迟学习成新基线。

控制器使用带迟滞的 AIMD：只有 bottom backlog 或 deadline 要求增加并发，并且连续 `bottom_ramp_up_stable_intervals` 个周期满足 I/O、CPU、前台延迟和 Flush 水位，才把 active limit 增加 1；任一高水位越界时立即按 `bottom_concurrency_decrease_factor` 降低，至少减少 1。降并发不取消正在写 SST 的 tile，只停止补充新 tile，避免留下额外临时文件。

资源安全具有最高优先级：任何时刻都不能为了满足 bottom deadline 令 `C_target > C_safe`，也不能借用 Flush/WAL reserve 或 foreground headroom。若 `C_required > C_safe`，Scheduler 必须把差额转化为更早、更强的写入反压，重新计算 `T_until`；持续无法收敛时进入硬 stall。这样并发不会因保守固定值长期过低，也不会用磁盘或 CPU 饱和来掩盖后台吞吐不足。

末级非底层到 bottom 的额外 `f` 路空间 fanout 提供足够的独立 tile，控制器只在 credit、空间和前台 headroom 同时允许时启动其中一部分。OBS 模式还必须把 upload request concurrency、staging bandwidth 和远端限流纳入 `C_safe`。

Heavy upper 使用同样的 `C_required_upper/C_safe_upper/C_target_upper` 计算和 AIMD 规则。全局还必须满足：

```text
running_bottom_tiles + running_heavy_upper_tiles
  <= global_heavy_tile_limit

sum(actual I/O credits of all Carry classes)
  <= global device budget after foreground/Flush headroom
```

`upper_carry_reserved_io_fraction` 保证深层 Scatter 不会因 bottom reserve 长期饿死。bottom reserve 在预警窗口之外可以被 heavy upper 临时借用，但必须能在进入 bottom forecast warning window 时停止补充 upper tiles并及时归还；已经运行的 tile 不强制中断。反过来，heavy upper reserve 也不能让 bottom 错过 cycle retirement deadline。

当 heavy upper 与 bottom 同时积压时，Scheduler 对 Carry dependency DAG 使用 deadline-aware weighted fairness：bottom critical path 的前置 upper tile可以获得与 bottom 相同的 deadline 优先级，其余任务按 reserve 和等待时间轮转。若两个类别的 `C_required` 之和大于全局 `C_safe`，优先减少写入 offered load，而不是让两个控制器分别开满各自上限。

### 12.6 Bottom tile 独立原子安装

超大 bottom Carry 使用固定、互不重叠的 bottom child/range tile。进入末级非底层前，输出 SST 必须在未来 bottom boundary 处切断；hash 模式也必须同时在最终 ordered-bottom boundary 处切文件。由此一个输入 SST 只能归属一个 bottom tile，禁止通过一次 edit “部分删除”跨 tile SST。

每个 tile 完成后使用独立 VersionEdit 原子执行：

```text
delete this tile's upper input members
delete this tile's overlapping old bottom members
add this tile's new standard bottom SST members
replace this range in BottomRangeIndex
remove this range's upper members from the source EpochRun
publish a relocated-to-bottom range marker and this tile's Bundle records
set CarryTileCheckpoint[carry_id, tile_id] = INSTALLED
```

单个 edit 前后该 key range 都是完整可读的；其他未完成 range 继续读取旧 generation。源 `EpochRunRecord` 在部分完成期间仍是已发布的 `kMember`，其 member directory 只保留未安装 tile 的输入，并用 `relocated-to-bottom` marker 覆盖已安装范围。latest Get、Snapshot Get 和 iterator 遇到 marker 时不再寻找已删除的 upper member，而是在同一 SuperVersion 的 BottomRangeIndex 中读取替代输出。

父 Carry 维护持久化 completion bitmap，只有全部 tile 进入 `INSTALLED` 后才发布 `CarryTaskComplete`、推进逻辑 radix 状态并退休源 interval。旧 child Slab 在父 Carry 完成前保留；已安装 tile 的 stale Slab candidate 由 Registry relocation marker 导向 bottom，因此只增加一次候选探测，不改变结果。

若某个输入 SST 跨越 tile boundary，Planner 必须合并相邻 tile，或先生成边界对齐的标准 SST 后再执行；不能对同一个 file number 进行多个并发删除。每个 tile 的 input file set、bottom overlap set 和 output range 在启动前冻结，并由 `CarryTileCheckpoint` 保存摘要，以支持幂等恢复。

### 12.7 读写隔离

Carry task 使用 RocksDB RateLimiter 和后台线程池。第 19 节的三项运行固定以下参数：

- Compaction bytes/sec；
- Compaction thread count；
- Slab build thread count；
- foreground read thread count；
- write offered load。

不要让 Slab builder 与 Compaction 默认抢占全部 CPU，否则无法判断瓶颈来自数据 I/O 还是 Locator 构建。

---

## 13. Manifest、安装与恢复

### 13.1 Manifest 扩展记录

建议扩展 VersionEdit，加入：

```text
EpochCounterRecord
EpochFileMetaAdd/Delete
EpochRunAdd/Delete
EpochRunStateChange
SlabAdd/Delete
SlabIntervalAdd/Delete
PartitionOccupancyUpdate
PathMaterializationUpdate
RangeTombstoneLaneAdd/Delete
RangeTombstoneLaneStateChange
CarryTaskCheckpoint
CarryTileCheckpoint
CarryTaskComplete
EpochBundleAdd/Delete
EpochBundleMemberMove
BottomRangeIndexEdit
```

同一个原子替换单元的 RocksDB file edit 与 Epoch metadata edit 必须写入同一个 MANIFEST log record 或同一个不可分割 edit batch。替换单元是一次 Flush、一次普通非底层 Carry，或一个独立 bottom tile；不能先发布文件删除，再单独发布对应 Registry/BottomRangeIndex 更新。

### 13.2 Flush 安装顺序

```text
1. 完成 root point SST、可选标准 tombstone-lane SST 与 footer
2. 按 RocksDB policy 持久化并校验全部 SST 文件
3. 将 root point state 和 lane state 从后台 kPending 终结为 kEmpty/kMember，并生成 Bundle directory、occupancy 与 checksum
4. 若 Slab 开启，完成并持久化 base Slab及 range-delete coverage；point/range 都为空时生成 COMPLETE_EMPTY SlabIntervalRecord
5. 一个 VersionEdit 同时发布 SST files、Bundle/path/lane states、EpochRun、occupancy 与 optional Slab interval
6. fsync MANIFEST
7. 发布新的 SuperVersion 并更新 committed_epoch
```

任何在步骤 5 前崩溃的 SST 或 Slab 都未被引用，恢复后作为 orphan 清理；Bundle record 尚未进入 MANIFEST，因此无需单独回收物理对象。

### 13.3 Carry 安装顺序

```text
1. build independent standard point SST files and required tombstone-lane SSTs
2. persist/verify output SSTs and build Bundle path/lane metadata records
3. 普通非底层 Carry 用一个有界 VersionEdit 安装；bottom Carry 按第 12.6 节逐 tile 安装并记录 completion bitmap
4. Slab 开启且此次包含 Slab carry 时，build required parent Slab
5. 若生成 parent Slab，persist/verify parent Slab
6. 全部 bottom tiles 安装后发布 CarryTaskComplete，并原子推进 radix/interval 状态
7. old SSTs/Bundle records/slabs wait for SuperVersion readers
8. normal RocksDB obsolete-file purge and retired metadata release
```

数据 Carry 和 Slab Carry 可以不在同一个后台任务完成。若 parent Slab 未准备好，旧 child Slabs 保持可查询；不能先删除旧 Slab 再等待 parent。

### 13.4 进程崩溃恢复

```text
replay RocksDB MANIFEST
→ rebuild VersionSet
→ rebuild EpochRunRegistry
→ rebuild EpochBundle directory and member ownership index
→ verify every visible path and tombstone lane is kEmpty or kMember
→ rebuild bottom range index for stage H members in physical L0
→ restore allocated/committed Epoch
→ Slab 开启时 validate active Slab headers/checksums
→ validate SlabInterval coverage, including COMPLETE_EMPTY intervals
→ validate Slab range-delete coverage against visible tombstone-lane SSTs
→ validate Bundle metadata checksum, occupancy and referenced SST FileMetaData
→ replay CarryTileCheckpoint and verify installed tiles against BottomRangeIndex
→ reconstruct unfinished tile queue from frozen input/range digests
→ reconstruct pending Carry queue from radix state + terminal run records
→ delete unreferenced temporary artifacts
```

已安装 bottom tile 不得重复删除或重写；未安装 tile 根据 checkpoint 幂等重建。只有 completion bitmap 全满且存在 `CarryTaskComplete` 时才推进父 Carry。未进入 Manifest 的输出是 orphan，由文件扫描清理；Manifest 可达的任何 SST 都不能因 checkpoint 不完整而被静默删除。

恢复后检查：

$$
ManifestEpochTopology=RecomputedRadixTopology
$$

拓扑不一致时进入只读诊断；Slab 不可用但 Registry 与 Bundle records 完整时，查询切换到 `EpochRegistryGet`。任何恢复路径都不能静默丢弃 Manifest 可达 SST。

### 13.5 本地 Slab store 丢失

系统提供后台 rebuild job，从 OBS 中所有 active non-bottom L0 Bundle point members顺序枚举 user key，并从 tombstone-lane members重建精确 range-delete coverage，在新的 `slab_local_dir` 重建对应 Slab。stage H 的 bottom members 不进入 Slab。

重建完成前数据库使用 `EpochRegistryGet` 提供服务，只是失去 Slab 加速。

---

## 14. RocksDB 代码集成点

具体文件名会随 RocksDB commit 变化，开发前必须固定上游 commit。需要检查的主要模块如下：

| RocksDB 模块 | 修改 |
|---|---|
| DBImpl / MemTable switch | seal 时分配 Epoch |
| FlushJob / BuildTable | 按静态分区构建独立标准 SST、收集 Slab key stream与 Bundle member metadata |
| TablePropertiesCollector | 写入 Epoch/partition properties |
| VersionEdit / MANIFEST | 持久化 EpochRun、range-tombstone lane、Slab、Bundle/member 与 bottom range index records |
| VersionSet / VersionStorageInfo | 维护 physical L0 members 与 Epoch metadata side map |
| DBImpl::Get integration | 接入 Slab latest path、Registry Get 与 Registry Snapshot Get |
| TableCache | 不修改；按独立 file number 复用标准 SST Get |
| FileSystem / WritableFileWriter / RandomAccessFileReader | `.eslab` 原子落盘、目录 fsync、fully-resident 顺序加载与 two-tier 本地 direct read |
| CompactionPicker | 替换为 Epoch Carry Picker |
| CompactionJob / Subcompaction | 支持最终 Frontier、tombstone-lane 输入与边界切分 |
| JobContext / obsolete purge | Slab/SST orphan、member retirement 与 Bundle metadata release |
| EventListener / Statistics | 暴露 Epoch/Slab/Carry 指标 |
| db_bench | 接入三个指定 workload 所需的 Epoch/Slab/Carry counters |

建议新增目录：

```text
db/epoch/
  epoch_manager.{h,cc}
  epoch_manifest_records.{h,cc}
  epoch_run_registry.{h,cc}
  epoch_compaction_picker.{h,cc}
  epoch_compaction_plan.{h,cc}
  epoch_install_coordinator.{h,cc}
  partition_map.{h,cc}
  path_allocator.{h,cc}

table/epoch_slab/
  slab_format.{h,cc}
  slab_builder.{h,cc}
  slab_reader.{h,cc}
  slab_manager.{h,cc}
  slab_page_cache.{h,cc}
  slab_synopsis.{h,cc}
  bbhash_slab.{h,cc}
  bbhash_serialization.{h,cc}
  slab_collision_exceptions.{h,cc}
  slab_correctness_oracle.{h,cc}

table/epoch_bundle/
  epoch_bundle_meta.{h,cc}
  epoch_bundle_builder.{h,cc}
  epoch_bundle_index.{h,cc}
```

`third_party/bbhash` vendoring BooPHF/BBHash 构建算法，`third_party/xxhash` 固定提供 XXH3-128。构建系统记录两者的源码 revision。`.eslab` 使用本文定义的字段编码，不直接持久化第三方库的原生对象或 ABI；BBHash 层级 bitvectors、rank directory 和 seeds 由 `bbhash_serialization` 显式编码，避免编译器或依赖升级改变磁盘格式。

新增代码应通过接口隔离，避免把 Epoch 条件散布到普通 RocksDB 热路径。

---

## 15. 核心接口草案

```cpp
class PathAllocator {
 public:
  virtual uint64_t AssignForStage(const Slice& user_key,
                                  uint32_t stage) const = 0;
  virtual Status ValidateComparator(const Comparator& comparator) const = 0;
};

class EpochManager {
 public:
  uint64_t AllocateAtMemTableSeal(SequenceNumber min_seq,
                                  SequenceNumber max_seq);
  uint64_t committed_epoch() const;
  RadixState ComputeState(uint64_t committed_epoch) const;
};

class EpochRunRegistry {
 public:
  Status Install(const EpochVersionEdit& edit);
  std::optional<ResolvedEpochLocation> ResolveActiveInterval(
      uint64_t absolute_epoch,
      const EpochSuperVersion* version) const;
  const EpochRunRecord* FindRun(
      const ResolvedEpochLocation& location,
      uint64_t partition_id,
      const EpochSuperVersion* version) const;
  void FindCandidateFiles(const EpochRunRecord& run,
                          const Slice& user_key,
                          std::vector<FileMetaData*>* files) const;
};

class EpochSlabManager {
 public:
  void LookupNewestFirst(const Slice& cfid_user_key,
                         const EpochSuperVersion* version,
                         std::vector<SlabCandidate>* candidates) const;
  Status BuildBaseSlab(const FlushArtifacts& flush);
  Status BuildParentSlab(const std::vector<SlabRef>& children);
  bool MayBeCoveredByRangeDelete(
      const Slice& user_key,
      const EpochSuperVersion* version) const;
};

class SlabPageCache {
 public:
  virtual CacheLookupResult Lookup(const SlabPageKey& key) = 0;
  virtual void Insert(const SlabPageKey& key,
                      std::shared_ptr<const SlabPage> page) = 0;
  virtual void EraseGeneration(uint64_t slab_generation) = 0;
};

class EpochCompactionPicker {
 public:
  std::optional<EpochCompactionPlan> Pick(
      const RadixState& state,
      const EpochRunRegistry& registry,
      const BottomVersion& bottom);
};

class EpochBundleIndex {
 public:
  const EpochBundleMeta* Find(uint64_t bundle_id,
                              const EpochSuperVersion* version) const;
  void FindPathMembers(const EpochBundleMeta& bundle,
                       uint64_t path_id,
                       std::vector<FileMetaData*>* files) const;
};
```

### 15.1 latest Get 伪代码

```cpp
Status EpochDBImpl::GetLatest(const ReadOptions& ro,
                              ColumnFamilyHandle* cf,
                              const Slice& key,
                              PinnableSlice* value) {
  auto sv = GetAndRefSuperVersion(cf);

  auto mem_result = GetFromMemTables(sv, key, value);
  if (mem_result.IsTerminal()) return mem_result.status();

  if (!options_.enable_epoch_slab) {
    return EpochRegistryLatestGet(ro, sv, key, value);
  }

  if (slab_manager_->MayBeCoveredByRangeDelete(key, sv)) {
    return EpochRegistryRangeDeleteAwareGet(ro, sv, key, value);
  }

  for (const auto& candidate :
       slab_manager_->LookupNewestFirst(MakeSlabLookupKey(cf, key), sv->epoch)) {
    uint64_t epoch = candidate.slab_begin + candidate.local_offset;
    auto location = registry_->ResolveActiveInterval(epoch, sv);
    if (!location.has_value() || location->relocated_to_bottom) continue;

    uint64_t path = path_allocator_->AssignForStage(key, location->stage);
    const auto* run = registry_->FindRun(*location, path, sv);
    if (run == nullptr) continue;

    std::vector<FileMetaData*> files;
    registry_->FindCandidateFiles(*run, key, &files);
    for (auto* file : files) {
      auto result = table_cache_->Get(ro, *file, key, value);
      if (result.VerifiedValueOrPointDeletion()) return result.status();
    }
  }

  return GetFromBottomRegistry(ro, sv, key, value);
}
```

必须使用 RocksDB 当前版本的 internal lookup key、sequence、point deletion 和 range-deletion处理接口；上述辅助返回类型只表达控制流。不能在检查全部可见 Slab 的精确 range-delete coverage directory 前返回 value。Column Family 创建、打开和 Get 热路径均断言 `merge_operator == nullptr`。

---

## 16. 配置项

```cpp
struct EpochSlabOptions {
  bool enable_epoch_slab = true;
  bool enable_slab_secondary_cache = false;
  std::string slab_local_dir;  // default: <db_path>/epoch_slab
  bool slab_use_direct_reads = true;
  bool slab_fsync = true;
  size_t slab_primary_cache_bytes = 0;
  size_t slab_secondary_page_bytes = 64 << 10;
  size_t slab_pinned_synopsis_bytes = 0;

  PathAssignmentMode path_assignment_mode =
      PathAssignmentMode::kOrderedPrefix;
  uint64_t path_hash_seed = 0;
  uint32_t ordered_prefix_bytes = 0;
  std::string path_prefix_extractor_name;
  uint32_t max_open_partition_builders = 64;

  uint32_t fanout = 4;
  uint32_t non_bottom_stages = 4;
  bool slab_align_tags = false;
  uint64_t slab_hash_seed = 0;
  double slab_bbhash_gamma = 2.0;
  uint32_t slab_mphf_max_retries = 8;
  uint64_t slab_shard_max_keys = 1 << 20;
  uint64_t slab_shard_max_bytes = 64 << 20;
  uint32_t max_pending_groups = 2;
  uint64_t max_pending_bytes = 4ULL << 30;
  uint64_t compaction_tile_bytes = 256ULL << 20;
  uint32_t max_tile_inputs = 64;
  uint32_t max_background_tiles = 8;
  uint32_t min_bottom_tiles = 1;
  uint32_t max_bottom_tiles = 4;
  uint32_t min_heavy_upper_tiles = 1;
  uint32_t max_heavy_upper_tiles = 4;
  uint32_t global_heavy_tile_limit = 6;
  uint64_t heavy_upper_io_threshold_bytes = 1ULL << 30;
  uint64_t heavy_upper_builder_memory_threshold_bytes = 256ULL << 20;
  uint32_t heavy_upper_output_file_threshold = 32;
  uint32_t heavy_upper_depth_threshold = 3;
  uint32_t bottom_control_interval_ms = 1000;
  uint32_t bottom_ramp_up_stable_intervals = 3;
  double bottom_concurrency_decrease_factor = 0.50;
  double device_io_high_watermark_fraction = 0.80;
  double background_cpu_high_watermark_fraction = 0.60;
  double foreground_p99_guard_multiplier = 1.50;

  bool enable_predictive_carry_scheduler = true;
  uint32_t compaction_forecast_epochs = 0;  // 0 means one W=f^H cycle
  uint64_t compaction_device_budget_bytes_per_sec = 0;
  double bottom_reserved_io_fraction = 0.50;
  double upper_carry_reserved_io_fraction = 0.10;
  double flush_reserved_io_fraction = 0.15;
  double foreground_io_headroom_fraction = 0.20;
  double bottom_deadline_margin = 0.20;
  double compaction_output_reservation_ratio = 1.20;
  uint64_t bottom_hard_backlog_io_bytes = 0;  // 0 means derived
  uint64_t max_carry_version_edit_bytes = 8ULL << 20;

  uint32_t slab_builder_threads = 2;
  bool enable_hot_kse_cache = false;
  size_t hot_kse_cache_bytes = 0;
  bool verify_against_full_l0_oracle = false;

  EpochBundleOptions bundle;
};
```

启动时验证：

```text
fanout >= 2
Column Family merge_operator == nullptr，DB::Merge 返回 NotSupported
non_bottom_stages >= 1
f^H 不溢出 uint64
f^(H-1) <= 65536，KSE 始终为 uint16_t
slab_align_tags=false 时 tag_bits=tag_storage_bits=12
slab_align_tags=true 时 tag_bits=tag_storage_bits=16
enable_epoch_slab=false 时 secondary cache 必须关闭
slab_local_dir 位于本地 FileSystem；生产环境不能指向 OBS URI
slab_hash_seed=0 时创建数据库生成随机 seed并持久化，重开数据库复用
slab_bbhash_gamma >= 1.0
slab_mphf_max_retries >= 1
two-tier 模式下 slab_primary_cache_bytes、page_bytes 和 direct-read alignment 合法
slab_secondary_page_bytes 是底层设备 logical block size 的整数倍
hash 模式下 path_hash_seed 与 Manifest 一致
ordered-prefix 模式下 prefix extractor 保持 comparator 单调性
Path Map comparator 与 Column Family comparator 一致
所有 Epoch members 注册到 physical L0
stage H 的 bottom range index 全局范围不重叠
stage H 的逻辑 child range 数是 stage H-1 的 f 倍，但 W 仍为 f^H
1 <= min_bottom_tiles <= max_bottom_tiles <= max_background_tiles
1 <= min_heavy_upper_tiles <= max_heavy_upper_tiles <= max_background_tiles
global_heavy_tile_limit <= max_background_tiles
heavy upper Compaction 的 I/O、builder memory、output-file 和 depth thresholds > 0
bottom control interval/ramp-up stable intervals > 0
bottom concurrency decrease factor 在 (0,1)
device I/O 与 background CPU high watermark 在 (0,1)
foreground P99 guard multiplier >= 1
compaction_tile_bytes > 0 且 max_tile_inputs > 0
enable_predictive_carry_scheduler=true 时，device budget 取显式配置或 RocksDB RateLimiter；两者都为 0 则拒绝启动
bottom/upper/flush reserve 与 foreground headroom 均在 [0,1]，四者之和 <= 1
bottom_deadline_margin 在 [0,1) 且 output reservation ratio >= 1
max_carry_version_edit_bytes > 0 且不大于可接受的 MANIFEST record 上限
所有可能进入 bottom 的输入 SST 均在固定 bottom boundary 处切断
自定义 L0 replacement edit 与 Epoch Picker 已接管原生 automatic compaction
```

---

## 17. 可观测指标

### 17.1 点查

```text
epoch_slab_lookup_count
epoch_slab_probes
epoch_slab_tag_hits
epoch_slab_false_routes
epoch_slab_verified_hits
epoch_slab_bottom_fallbacks
epoch_slab_registry_fallbacks
epoch_slab_hot_cache_hits
sst_data_reads_per_get
```

### 17.2 写入与 Compaction

```text
epoch_flush_allocated/installed
epoch_pending_flush_installs
epoch_carry_depth histogram
epoch_empty_tiles
epoch_metadata_promotions
epoch_physical_merge_tiles
epoch_fused_levels
epoch_compaction_input/output_bytes
epoch_intermediate_bytes_avoided
epoch_pending_groups/bytes
epoch_write_stall_micros
epoch_forecast_upper/bottom_io_bytes
epoch_forecast_error_ratio
epoch_forecast_deadline_misses
epoch_bottom_backlog_io_bytes
epoch_bottom_drain_seconds_predicted/actual
epoch_io_credits_granted/wait_micros by class
epoch_output_bytes_reserved/used
epoch_output_reservation_failures
epoch_running_tiles/bottom_tiles
epoch_bottom_concurrency_required/safe/target
epoch_heavy_upper_concurrency_required/safe/target
epoch_heavy_upper_compaction_tasks/io_bytes/cpu_micros
epoch_heavy_upper_builder_memory/output_files
epoch_bottom_concurrency_ramp_ups/downs
epoch_heavy_upper_concurrency_ramp_ups/downs
epoch_bottom_concurrency_limited_by_io/cpu/read_latency/flush/space/obs
epoch_heavy_upper_limited_by_io/cpu/memory/read_latency/flush/bottom_reserve
epoch_global_heavy_tiles
epoch_device_io_utilization/latency/queue_depth
epoch_background_compaction_cpu_fraction
epoch_foreground_read_p99_guard_trips
epoch_bottom_tiles_planned/installed/retried
epoch_bottom_tile_install_latency
epoch_carry_version_edit_bytes
```

### 17.3 Slab

```text
slab_entries
slab_distinct_keys
slab_duplicate_factor
slab_bytes_memory/evs
slab_build_cpu_micros
slab_build_read/write_bytes
slab_parent_builds
slab_retiring_generations
slab_recovery_seconds
slab_synopsis_checks/hits/false_positives
slab_primary_cache_hits/misses
slab_secondary_evs_reads/read_bytes
slab_page_evictions
slab_range_delete_coverage_ranges/bytes
slab_range_delete_coverage_checks/hits
slab_range_delete_registry_fallbacks
epoch_tombstone_lane_files/bytes/carries
```

### 17.4 Path 分配

```text
path_assignment_mode
path_keys/bytes histogram by stage
path_max_to_avg_bytes_ratio
path_empty_ratio
path_open_builders_peak
path_builder_spill_count
hash_bottom_fanin_files
ordered_prefix_collision_groups
```

### 17.5 Epoch Bundle

```text
epoch_bundle_record_count/metadata_bytes
epoch_bundle_members
epoch_bundle_empty_paths
epoch_bundle_occupancy_ratio
epoch_bundle_planner_members_examined
epoch_bundle_l0_files_skipped
epoch_bundle_m0/m1/many_decisions
epoch_bundle_manifest_record_bytes
epoch_bundle_recovery_decode_micros
```

所有指标接入 RocksDB `Statistics`、`PerfContext` 或 EventListener，并支持按时间输出，不能只记录运行结束总量。

---

## 18. 正确性测试

### 18.1 单元测试

- absolute Epoch 分配与顺序提交；
- radix digit 与 Carry depth；
- 对齐 interval `I(s,g)` 的长度、parent/child 与 Registry active-stage resolution；
- cycle 边界；
- Partition Map 边界 key；
- ordered-prefix 下 stage H-1 的每个 path 精确映射到 f 个 bottom children；hash 下验证全量末级输入被无遗漏、无重复地重排到扩大 f 倍的有序 bottom ranges；两者都不改变 `W=f^H`；
- hash path digit 与不同 fanout；
- ordered-prefix 单调性验证；
- hash/ordered 两种模式的 Get 差分一致性；
- Slab local offset 编解码；
- KSE 是 `E_source - slab_begin` 而不是 `E mod W`，同一 offset 在不同 Slab 中不能混用；
- `KSE -> absolute Epoch -> resolved interval/stage -> path -> run -> member` 全链与 Full-L0 oracle 一致；
- KSE 固定为 `uint16_t`，验证 0、65535 边界与 interval 超限拒绝；
- packed-12 tag 编解码和跨 64-bit word 边界；
- aligned-16 tag 使用完整 `uint16_t`，并与 packed-12 路径保持相同查询语义；
- BBHash seed retry、shard split 与 serialization round-trip；
- 人工构造相同低 64-bit hash，验证 full-key collision exception directory；
- tag collision 后继续查询；
- parent Slab dedup 保留最新 Epoch；
- parent Slab 合并前后使用 absolute Epoch 选择最新 point，再相对 parent begin 重编码；
- `merge_operator != nullptr` 的 Column Family 创建/打开被拒绝，`DB::Merge` 返回 NotSupported；
- DeleteRange 生成标准 tombstone-lane SST 与精确 Slab coverage directory；
- coverage miss 不得漏掉实际 tombstone，coverage hit 必须进入 RangeDelete-aware Registry fallback且不能由目录直接判删除；
- hash/ordered 两种 path 模式下 DeleteRange 不复制到所有 point paths，lane Carry 与 interval readiness 正确；
- point paths 全空但 tombstone lane 非空时 interval/Slab 为 COMPLETE_MEMBER；
- bottom Compaction完整纳入相关 tombstone lanes，latest/snapshot/iterator 与原生 RocksDB 一致；
- EpochRunRegistry interval lookup；
- 多 SST 文件范围二分；
- `m=0/m=1/m>1` 计划分类；
- `kPending` 不可见，`kEmpty/kMember` 才计入 Carry readiness；
- scatter 空 path 生成 `kEmptyInput` 且不创建 SST；
- 有输入但零输出生成 `kEmptyAfterFilter`，并经过 RocksDB 删除安全性判断；
- `kEmpty` 与缺失 record 在运行和恢复时严格区分；
- 零 entry SlabIntervalRecord 参与 parent readiness；
- 四个 child interval 混合 empty/member 时 parent Slab 的 key 集合与 uint16_t KSE 正确；
- multi-level Fusion 输入集合；
- Carry forecast 的触发 Epoch、深度、Frontier、bottom overlap 和估算字节；
- 高层非底层 Compaction 根据 I/O、depth、builder memory 和 output files 正确进入 heavy-upper 调度类，但仍使用与 bottom 相同的 CompactionJob；
- Carry Fusion 中最终进入 bottom 与停在非底层的 tiles 分别计入正确资源类别；
- deadline 软反压先于 pending queue 硬上限触发；
- I/O credit 不突破全局预算，bottom reserve 可回收借出的 credit；
- output-space reservation 失败时不启动 physical merge；
- `running_bottom_tiles <= max_bottom_tiles`；
- backlog/deadline 增长且资源连续低于水位时，active bottom limit 逐级增加而不是固定为最小值；
- I/O、CPU、前台 P99 或 Flush 任一越过高水位时停止补充新 tile 并降低 active limit；
- `C_required > C_safe` 时增强写入反压，绝不令 active limit 突破 `C_safe`；
- bottom 与 heavy-upper 同时积压时不分别开满上限，合计不突破 global heavy limit 和 device budget；
- bottom 预警窗口到达后停止补充借用其 reserve 的 upper tiles，正在运行的 tile 正常结束；
- bottom critical path 的前置 upper tile 不被普通 upper 或无依赖 bottom tile 饿死；
- AIMD 迟滞在阈值附近不发生每周期上下振荡；
- bottom tile 的 upper/bottom input file sets 两两不相交，跨 boundary SST 被拒绝；
- 逐 bottom tile VersionEdit 前后该 range 的 Get/iterator 与 Full-L0 oracle 一致；
- completion bitmap 未满时不发布 CarryTaskComplete，满后只推进一次 radix 状态；
- Manifest encode/decode；
- checksum 与 orphan 识别；
- Slab disabled 时不生成或读取 Slab；
- fully-resident 与 two-tier 返回相同候选；
- Slab page cache generation 隔离；
- synopsis negative 不产生 EVS page read。
- `.eslab` header/page/footer checksum 与损坏检测；
- fully-resident load 不产生 lookup-time 文件读；
- two-tier 对齐 direct read、page cache generation 隔离与单次 negative lookup 读页上界；
- 本地 Slab 文件缺失时切换 Registry Get 并从 SST 重建；
- Bundle directory/occupancy encode/decode；
- Bundle member file number 与 RocksDB FileMetaData 一致；
- occupancy bit 与非空 member list 双向一致；
- Bundle path index 与 key-range index 查询一致；
- bottom-stage physical L0 members 的范围索引始终不重叠；
- `m=1` Bundle ownership move 前后 SST file number 与内容不变。

### 18.2 差分测试

同一随机操作序列同时运行：

```text
unmodified RocksDB model
Epoch-Slab RocksDB with FullL0MergingIterator oracle
```

操作包括：

```text
Put/Delete/SingleDelete/DeleteRange
random Flush
manual Carry
process restart
iterator scan
snapshot reads through EpochRegistrySnapshotGet
```

每一步比较 latest Get、iterator 输出和 snapshot Get。

### 18.3 故障注入

在以下位置注入 crash：

- SST footer 前后；
- SST 已持久化但 Bundle/VersionEdit 未安装；
- tombstone-lane SST 已持久化但 lane state/Slab coverage 未安装；
- parent tombstone lane 已安装但 child lane 尚被旧 SuperVersion 引用；
- Bundle record encode 完成但 MANIFEST 未 append；
- Slab footer 前后；
- `.eslab.tmp` 写入、file fsync、rename、directory fsync 前后；
- MANIFEST 已引用 `.eslab` 后模拟本地盘文件丢失；
- Manifest append 前后；
- Manifest fsync 前后；
- Carry 输出完成但未安装；
- bottom tile 输出已持久化但其 VersionEdit 未安装；
- 某些 bottom tiles 已安装、completion bitmap 未满；
- 最后一个 tile 已安装但 CarryTaskComplete 未发布；
- CarryTaskComplete 已发布但旧 SuperVersion 尚未释放；
- output-space reservation 成功后、输出创建前；
- path 尚为后台 kPending 时崩溃；
- 空 path 终态已编码但 VersionEdit 未安装；
- `kEmptyAfterFilter` 输出判定完成但输入删除 edit 未安装；
- COMPLETE_EMPTY SlabIntervalRecord 安装前后；
- parent Slab 完成但未安装；
- old file 标记 obsolete 前后；
- Bundle ownership move 已安装但旧 SuperVersion 尚未释放。

恢复后必须满足：不丢已确认写入、不返回错误 value、没有 Manifest 引用缺失对象、未引用对象可回收。

---

## 19. `db_bench` 运行验证

只比较以下三个固定系统组：

```text
A. RocksDB Leveling：标准 leveled compaction
B. Epoch LSM without Slab：Epoch Carry/Bundle/L0-only bottom，enable_epoch_slab=false
C. Epoch-Slab LSM：与 B 相同的数据组织，enable_epoch_slab=true，Slab fully resident
```

三组的全部 SST filter/index 都常驻内存。Leveling 组固定使用同一 RocksDB commit，并满足：

```text
compaction_style = kCompactionStyleLevel
max_open_files = -1
BlockBasedTableOptions.no_block_cache = true
BlockBasedTableOptions.cache_index_and_filter_blocks = false
使用非 partitioned 的完整 index/filter
固定一种标准 Bloom 或 Ribbon filter 及 bits/key
正式计时前打开全部 TableReader 并完成 metadata warm-up
通过内存统计确认所有 SST index/filter 已驻留且计时期间没有 metadata read
```

`no_block_cache=true` 关闭 data block cache；`cache_index_and_filter_blocks=false` 使 index/filter 由 TableReader 持有而不参与缓存淘汰；`max_open_files=-1` 保持 TableReader 生命周期。B、C 组对其 physical-L0 SST 使用相同配置。因此三组的数据块命中率恒为零，候选 SST 的 data block read 直接反映点查定位效果。C 组额外常驻 Slab，报告中单独列出这部分增量 DRAM；A、B 组没有对应内存。

数据库预装载完成后，对三个系统分别执行以下三个 RocksDB `db_bench` workload：

```text
--benchmarks=readrandom
--benchmarks=readwhilewriting
--benchmarks=updaterandom
```

### 19.1 `readrandom`

在相同预装载数据上执行随机点查，比较 operations/sec、micros/op、P50/P95/P99/P99.9、CPU 和 SST data reads。B 组记录 Registry 枚举的 Epoch groups、filter probes 与候选 SST；C 组额外记录 Slab probes、false routes 与 Registry fallback；A 组记录 filter useful/positive。运行前后分别执行正确性校验，确认三个系统与参考模型一致。

### 19.2 `readwhilewriting`

使用相同的 `db_bench` read-while-write 线程数、写入比例和运行时长，在后台持续写入时执行随机点查。B、C 组运行必须跨越多个完整 `W=f^H` cycle，并覆盖 Flush、Carry、空 path、预测式提前反压、逐 tile bottom merge 和 CarryTaskComplete；C 组同时覆盖 Slab parent build。比较读写吞吐、读延迟、write stall、后台读写字节和 CPU；结束后对三个数据库执行全量 key/value 校验和重启校验。

### 19.3 `updaterandom`

在相同固定 key space 上执行随机更新，使同一 key 跨多个 Epoch 产生版本，并覆盖 Flush、Carry 和 bottom merge。比较更新吞吐、延迟、write stall、后台读写字节和 CPU；正确性以三组更新后的最终值、Snapshot 与重启恢复结果一致为准，B、C 组还必须与 Full-L0 oracle 一致。`kEmptyAfterFilter` 由包含 Delete 和 Snapshot 边界的正确性测试构造。

三项比较使用同一 RocksDB commit、WAL、compression、block size、key/value 大小、线程数、运行时长和预装载数据。三组统一关闭 data block cache，并常驻全部 SST filter/index。Bloom/Ribbon 类型、bits/key、Path 模式和其他参数在实验开始前固定；B 与 C 唯一配置差异是 Slab 开关及其增量内存。每项至少重复三次，报告中位数及单次结果范围，同时报告各组 resident index/filter、Registry 和 Slab 字节数。

---

## 20. 开发阶段与退出条件

### 阶段 1：Epoch metadata

完成：Epoch seal、SST properties、Manifest records、Registry、restart。

退出条件：关闭 Slab/自定义 Compaction 时，行为和标准 RocksDB 差分一致。

### 阶段 2：BBHash Slab correctness

完成 XXH3-128 hash/collision exceptions、分片 BBHash、uint16_t KSE、packed-12/aligned-16 tag、latest Get、Registry Get、unordered-map oracle 与 Full-L0 oracle 双读验证。

退出条件：随机操作和 crash 测试中快速路径与 Full-L0 merging iterator oracle 一致。

### 阶段 3：Slab 持久化与 Parent Carry

完成自定义 BBHash serialization、tag、shard、front-coded build stream、`.eslab` 原子落盘、parent build、retirement、fully-resident load 和 two-tier direct-read page cache。

退出条件：达到目标误路由率，构建失败可重试，空间和恢复统计完整。

### 阶段 4：Epoch Bundle

完成 Bundle metadata format、builder、path/key-range index、Manifest 安装、恢复与 generation retirement。

退出条件：Bundle index planner 与 physical-L0 full-enumeration oracle 的输入集合一致；Get、Snapshot、iterator 与 Compaction 结果一致；故障注入后无悬空 SST 引用。

### 阶段 5：Epoch Carry

完成 Picker、`m=0/m=1/m>1`、L0-to-L0 标准 SST 文件重建和 stage H bottom merge。

退出条件：多个 cycle 后 Version/Registry/Full-L0 oracle 一致，bottom range index 始终范围不重叠。

### 阶段 6：Carry Fusion

完成最终 Frontier 计划和一次物理输出。

退出条件：与逐层参考执行结果逐 key、逐 sequence 一致，并能量化中间 I/O 减少。

### 阶段 7：预测式沉底调度

完成 Carry forecast、byte-credit ledger、输出空间 reservation、deadline 反压、I/O/CPU/内存/前台延迟反馈驱动的自适应 bottom 与 heavy-upper 并发，以及逐 tile 原子安装/恢复。

退出条件：跨多个完整 cycle 时 bottom range 始终完整且不重叠；深层 upper Scatter 与 bottom 均经过资源分类，有资源余量和 deadline 压力时并发能逐级提升，任一高水位越界时停止补充 tile 并下降，组合 `C_required > C_safe` 时只增强写入反压；forecast、credit、reservation、backlog、resource guard 和 deadline 指标完整；在每个 tile 安装边界注入崩溃后与 Full-L0 oracle 一致。

### 阶段 8：`db_bench` 运行验证

完成 RocksDB Leveling、Epoch without Slab、Epoch-Slab 的 `readrandom`、`readwhilewriting` 和 `updaterandom` 三项固定配置比较，并在每项结束后执行正确性与重启校验。

退出条件：三个 workload 均无后台错误、数据错误或恢复错误；三组 data block cache 均关闭，计时期间 SST index/filter 保持常驻，C 组 Slab 保持常驻；保存三组吞吐、延迟、CPU、后台 I/O 与 resident metadata 字节数。

---

## 21. 主要风险与处理

| 风险 | 处理 |
|---|---|
| physical L0 SST 过多影响 Registry Get/iterator | Epoch Bundle path/key-range index + bounded pending groups + 强制物理 merge |
| Slab 对 bottom/miss 探测多个表 | DRAM-resident Upper-Union Synopsis 先排除不存在于非底层的 key，并记录 synopsis 误判率 |
| BBHash 构建拖慢 flush | shard 并行构建、独立 builder、seed retry/shard split 与有界顺序安装队列 |
| Flush 完成乱序 | EpochInstallCoordinator 顺序提交 |
| Carry backlog 破坏理论状态 | 预测下一次 Frontier/I/O、预留 bottom credit，并在 deadline 失守前提前反压 |
| 同步沉底占满磁盘 I/O、设备队列或 CPU | byte-rate credit + 自适应 tile 并发双重控制；任一资源高水位立即停止补充 tile，Flush/前台 reserve 不可借用 |
| bottom 并发过度保守导致沉底持续过久 | 根据 deadline 计算 C_required，资源连续安全时逐级升并发；若 C_required 超过 C_safe 则提前压低写入源头 |
| 高层 upper Compaction 未沉底却占满 I/O/CPU/内存 | 按预计资源而非 stage 分类 heavy upper，与 bottom 共用 CompactionJob 和全局安全线，并设置独立动态并发上限 |
| bottom 与 heavy upper 各自合法但合计过载 | global heavy tile limit、统一 credit ledger 和 dependency-aware weighted fairness |
| 超大 bottom Carry 长时间不能发布 | 固定 range tile、互斥输入文件集、逐 tile VersionEdit 与持久化 completion bitmap |
| 逐 tile 安装中崩溃导致重复删除 | CarryTileCheckpoint 保存冻结输入摘要，恢复时校验 BottomRangeIndex 并幂等续做 |
| Compaction 输出耗尽本地或 OBS staging 空间 | 启动前按保守输出估算预留，无法预留时提前反压 |
| Snapshot 与 latest Slab 不一致 | snapshot 全部走 EpochRegistrySnapshotGet |
| 文件跨 child boundary 不能 trivial move | 输出时提前按未来边界切 SST |
| 极端写偏斜导致 path 大小失衡 | hash 模式提供均衡路径；ordered-prefix 保持静态边界并使用单 path 多 SST、range tile、有界队列与反压 |
| Slab 与数据安装不一致 | 同一 Manifest edit发布可解析 generation |
| Bundle metadata 与 SST 集合不一致 | 同一 VersionEdit 原子发布、metadata checksum、恢复时逐 member 对照 FileMetaData |
| RocksDB 上游结构变化 | 固定 commit，避免开发中追随主干 |

---

## 22. 完成定义

系统完成必须同时满足：

1. 每个 Bundle member 都是独立、完整的标准 RocksDB SST 文件；
2. TableCache 与 TableReader 无须理解 Bundle，按原生 file number 读取 member；
3. Flush 和普通 Carry 的可见 generation 原子安装；超大 bottom Carry 的每个不重叠 range tile 独立原子替换，父 Carry 仅在 completion bitmap 全满后完成；
4. latest Get 快速路径与 Full-L0 merging iterator oracle 差分一致；
5. snapshot/iterator 通过 Registry 顺序保持 RocksDB sequence、point deletion 与 DeleteRange 语义正确，Column Family 始终满足 `merge_operator == nullptr`；
6. absolute Epoch、Registry、Bundle directory、bottom range index 和 Slab 可从 Manifest 恢复；
7. 多层 Carry Fusion 不生成中间 SST；
8. `m=0` 不创建 member，`m=1` 在边界对齐时不重写 SST 文件；
9. 所有 stage 都位于 physical L0，stage H bottom members 始终全局范围不重叠；
10. RocksDB Leveling、Epoch without Slab、Epoch-Slab 三组均在 data block cache 关闭、SST filter/index 常驻条件下完成 `readrandom`、`readwhilewriting`、`updaterandom` 比较及运行后正确性校验；
11. Slab 开关和二级缓存开关不改变查询结果；
12. hash 与 ordered-prefix PathAllocator 均保持 latest Get 和标准 iterator 正确；
13. hash 模式进入底层后生成全局 user-key 范围不重叠的 standard SST members，并继续注册在 physical L0；
14. Bundle index planner 与 physical-L0 full-enumeration oracle 选择相同 Compaction 输入；
15. Bundle metadata 故障注入、SST orphan 回收和 Slab EVS 丢失恢复均不丢已确认数据。
16. 每个已发布 path 都处于 `kEmpty/kMember`，空 path 不阻塞 Epoch/Carry，零 entry Slab interval 不阻塞 Parent Slab Carry；
17. `kEmptyInput` 与 `kEmptyAfterFilter` 均通过崩溃恢复和 Full-L0 oracle 验证。
18. 唯一生产 Slab backend 为分片 BBHash；KSE 始终是 `uint16_t`，`slab_align_tags=false` 使用 packed-12 tag，`true` 使用完整 aligned-16 tag；
19. 本地测试的 fully-resident 模式和生产的本地 Slab store two-tier 模式均通过崩溃测试；本地 Slab 丢失时 Registry Get 可用并能从 OBS SST 重建。
20. stage H-1 到 bottom 保留一次 `f` 路空间 fanout，但不增加 Epoch digit、Slab order 或 `W=f^H`；
21. 预测式调度在沉底 deadline 失守前触发反压，任何任务启动前取得 I/O credit 与输出空间 reservation；
22. `running_bottom_tiles <= max_bottom_tiles`，逐 tile 安装和任意安装边界崩溃恢复均与 Full-L0 oracle 一致。
23. bottom active concurrency 同时受 `C_required` 与 `C_safe` 约束：资源安全时可以提升，I/O、CPU、前台延迟或 Flush 高水位触发时不得启动新 tile，追赶 deadline 不能突破资源保护线。
24. 高层非底层物理 Compaction 按 I/O、CPU、builder memory 和 output-file 成本进入 heavy-upper 调度类，但不产生第二套执行路径；它与 bottom 复用 CompactionJob，区别仅为 bottom 多包含 overlap inputs。两者合计并发、credit 和内存不得突破全局安全线。
25. 对任意 Slab candidate，`KSE -> absolute source Epoch -> active interval/stage -> path -> run -> Bundle member` 的反演链唯一，并在 pending/retiring/部分 bottom 安装状态下与 Full-L0 oracle 一致；
26. KSE 只表示所属 Slab 内的 source-Epoch offset，不取模、不保存 path/run/file number，数据 Carry/Fusion 不更新逐 key KSE；
27. `DeleteRange` 由标准 tombstone-lane SST 持久化，Slab coverage hit 只触发 RangeDelete-aware Registry fallback；hash/ordered 两种模式及 latest/snapshot/iterator 均与原生 RocksDB 一致，`DB::Merge` 始终返回 NotSupported。

系统结构最终为：

```text
RocksDB WAL + MemTable
        |
        v/
physical L0: independent standard SST files
        |
        +-- Epoch Slab: time interval + per-key KSE offset
        +-- PathAllocator: key + resolved stage -> spatial path
        +-- Epoch Run Registry: time/path -> Bundle SST members
        +-- Range-tombstone lane + exact fallback coverage
        +-- deterministic Carry Picker
        |
        v
physical L0 stage H: Registry-ordered bottom members
```

研究贡献集中在 Epoch 时间模型、Slab 定位和确定性 Compaction；RocksDB 负责标准 SST 数据面与成熟读写基础设施。

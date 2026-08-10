# Cuckoo 路由过滤器二级缓存设计方案

## 1. 背景

当前 hash compaction 的快路径依赖每个逻辑分区一份 Cuckoo 路由过滤器（`HashFilterVersionState::partitions`）。过滤器全量常驻内存，因此**能装载的 partition 数量直接被内存容量卡死**，而快路径命中率又与"有多少 partition 有可用 filter"成正比。

原有的 generation store / mmap store 方案（`util/hash_filter_mmap_store.*`、`util/hash_filter_file_format.*`）已在工作区删除，本方案不再考虑其兼容性。其核心缺陷值得记录，因为新方案必须避免：

- 以 generation 为文件单位（`HashFilterFileFormat::Header::generation`），每次版本推进都要重写整代文件，写放大与版本生命周期强耦合。
- 文件里带 checksum / 布局校验，把一份**可重建的派生状态**当成了需要持久化保证的数据。

本方案的定位完全不同：

- 目的**只有一个**：让磁盘替内存存更多 `cuckoo_filter`，把 filter 容量做大，从而大幅提升快路径命中率。
- 本地磁盘是**易失性只读二级缓存**。不做写缓存，不做持久化承诺，不参与恢复。
- 未来 SST 等持久化内容接入 OBS，本地盘只是内存的下一级；本设计与该方向天然一致。

## 2. 现状事实核对

以下均为在当前工作区（分支 `index-beta`）实际核对的结论，是本设计的依据。

### 2.1 单个 partition filter 的真实开销

`CuckooFilter` 实例化为 16 bit tag + 4 字节 `HashFilterEntry` userdata（`util/hash_filter_types.h:277`）：

```
using CuckooFilter =
    cuckoofilter::CuckooFilter<uint64_t, 16, HashFilterEntry,
                               cuckoofilter::SingleTable,
                               cuckoofilter::ExactHash32RouteHasher>;
```

`SingleTable` 的每桶开销（`util/cuckoofilter/singletable.h:80`、`:92`）：

- tag 区：`(16 * 4 + 7) >> 3` = **8 B/桶**
- userdata 区：`sizeof(HashFilterEntry) * 4` = **16 B/桶**
- 合计 **24 B/桶**

构造函数按 `UpperPowerOfTwo(capacity / 4)` 取桶数（`util/cuckoofilter/cuckoofilter.h:296`）。默认 `hash_cuckoo_filter_capacity = 1000000`（`include/rocksdb/advanced_options.h:1122`）：

```
num_buckets = UpperPowerOfTwo(1000000 / 4) = 262144
frac = 1000000 / 262144 / 4 = 0.954  (<= 0.96, 不翻倍)
table  = 262144 * 24 B = 6 MiB
bitset = 4 * 1000000 bits = 488 KiB      (hash_overflow_bitset_capacity=0 时取 4x)
每 partition ≈ 6.5 MiB
```

`fanout=4`、6 层时非底层 partition 数为 `4 + 16 + 64 + 256 + 1024 = 1364`，即 **约 8.7 GiB** 纯 filter 内存。这就是当前的装载上限墙。

### 2.2 filter 是可重建的派生状态

`BuildVersionStateFromRouteShardsImpl`（`util/hash_cuckoo_filter_manager.cc:623`）从 SST 内的 route shard 完整重建任意 partition 的 filter。因此**两级缓存都可以是易失的**，丢失只影响性能，不影响正确性。这是整个方案能大幅简化的根基。

### 2.3 快路径的三态语义（最重要的正确性锚点）

`db/version_set.cc:1015` 起：

```cpp
lookup_result = filter_mgr->LookupInFilter(
    hash_filter_state, partition_id, filter_key, &kse, &block_ordinal);
if (lookup_result == HashFilterLookupResult::kUnavailable) {
  record_probe(HashFilterProbeResult::kUnavailable);
  return finish_with_stats(false);          // 退出快路径
}
if (lookup_result == HashFilterLookupResult::kMiss) {
  record_filter_miss(logical_level, partition_id);   // 可能推导"权威 NotFound"
  continue;
}
```

`TryHashFastPath` 返回 false 后，`db/version_set.cc:3313` 的 `if (!early_return)` 分支落到 `HashFilePicker` 正常查找路径。

由此得到两条铁律：

- **`kUnavailable` 永远安全**：只损失性能，回退到完整查找。
- **`kMiss` 是有语义承诺的**：它会参与 `IsPartitionMissAuthoritative` / `IsBucketMissAuthoritative` 推导权威 NotFound。对一个"数据其实存在、只是 filter 不在内存"的 partition 返回 `kMiss`，就是**假阴性 → 用户可见的错误结果**。

> 因此本方案的第一不变量：**任何非常驻 partition 必须返回 `kUnavailable`，绝不能返回 `kMiss`。**

### 2.4 版本间共享与 copy-on-write

`ApplyDelta`（`util/hash_cuckoo_filter_manager.cc:896`）：

```cpp
new_state->partitions = base_state->partitions;   // 复制 map，共享 shared_ptr
...
next_filter = base_filter->Clone();               // 只克隆被 delta 命中的 partition
```

推论：

- 一个 `CuckooFilter` 对象会被**多个存活 version 同时引用**。所以缓存分层状态必须是**全局的（按对象）**，而不是 per-version 的。
- 只有被 delta 命中的 partition 会产生新对象，未命中的在版本推进中零成本延续。

### 2.5 ApplyDelta 在 DB mutex 之内

`ApplyDelta` 的唯一调用点在 `ProcessManifestWrites` 内（`db/version_set.cc:6525`），而该函数入口即 `mu->AssertHeld()`（`:6350`），直到 `:6631` 才 `mu->Unlock()`，中间无任何解锁。

> 这条约束否决了"写路径直接同步回读基底"的朴素做法，详见第 10 节。

### 2.6 探测只触碰极小数据

一次探测只需要 2 个候选桶（`i1`、`AltIndex(i1, tag)`），即 **2 × 24 B = 48 B**，而整份 filter 是 6 MiB。二者相差 13 万倍。

> 这决定了一个关键取舍：**磁盘层必须支持原地探测，不能"命中即整份加载"**。整份加载 6 MiB 去回答一次 48 B 的探测，代价比直接走 `HashFilePicker` 回退还大。

### 2.7 长生命周期 view 会跨越大量 key

`db/compaction/compaction_job.cc:1855` 取一次 `GetImmutablePartitionLookupView`，随后在整个 compaction 循环里复用。而 view 里持有的是裸指针：

```cpp
struct ImmutablePartitionLookupView {
  const CuckooFilter* base_filter = nullptr;
  ...
};
```

> 若期间发生降级/释放，裸指针悬垂。**view 必须能钉住（pin）常驻性**，且被钉住的 slot 不可淘汰。

### 2.8 现有可复用设施

- 异步调度：`Env::Schedule(..., Env::Priority::LOW, ...)` + 析构期 `UnSchedule`（`util/hash_cuckoo_filter_manager.cc:1201`、`:858`），与权威重建同一套模式。
- 序列化：`SerializeSnapshot` / `DeserializeSnapshot`（`util/cuckoofilter/cuckoofilter.h:455`），magic `CF1S`，版本 1.4；表体是 `memcpy` 级 POD。
- 统计出口：`db/internal_stats.cc:2236` 已打印 filter partition 数 / entry 数 / MB。

### 2.9 选项现状与一处缺口

`include/rocksdb/advanced_options.h:1106-1133` 现有 4 个相关选项。但在 `options/cf_options.cc` 的 type-info 表中**只有 `hash_overflow_bitset_capacity` 被注册**（`:779`），其余三个无法通过 option string / 配置文件设置。新增选项必须补齐注册，不要延续这个缺口。

## 3. 正确性不变量

实现与评审都以这 7 条为准绳：

| # | 不变量 |
|---|--------|
| I1 | 非常驻（`kAbsent`）partition 的探测结果只能是 `kUnavailable`，绝不能是 `kMiss`。 |
| I2 | 二级缓存关闭且预算为 0（默认）时，探测路径不新增任何锁、引用计数、原子 RMW 与分支语义差异，行为与未实现该特性完全一致。 |
| I3 | 磁盘探测结果必须与"同一份 filter 常驻内存时"的探测结果逐位一致，包括 victim 命中与 `rejected_inserts_` 语义。 |
| I4 | 被 view 钉住的 slot 不可被降级或释放。 |
| I5 | 曾被淘汰的 partition，其后续 delta 不得凭空生成一份"看似完整"的 filter；必须先物化基底，否则该 partition 的 miss 不可为权威。 |
| I6 | 任何磁盘 IO 失败、空间不足、目录不可用，都退化为 `kAbsent`（安全）并记日志，绝不阻塞或失败 flush / compaction / Get。 |
| I7 | 进程重启后磁盘缓存一律丢弃，不参与恢复，不与 MANIFEST 耦合。 |

I5 是一个容易被忽略的坑：`ApplyDelta` 现有逻辑在"没有基底 filter"时会**新建一份 filter**（`util/hash_cuckoo_filter_manager.cc:964-973`）。该行为对"从未有过 filter 的新 partition"是正确的，但对"有过、被淘汰了"的 partition 就会丢失历史 entry，制造假阴性。必须区分 `never_had_filter` 与 `evicted`。

## 4. 总体架构

在 `partitions` 的值类型上引入一层间接：`shared_ptr<const CuckooFilter>` → `shared_ptr<HashFilterSlot>`。

```
HashFilterVersionState (per version, immutable/COW)
   partitions: unordered_map<partition_id, shared_ptr<HashFilterSlot>>
                                                  │
                          多个 version 共享同一 slot（对象级）
                                                  ▼
                                        ┌──────────────────┐
                                        │  HashFilterSlot  │
                                        │  tier: 原子三态   │
                                        └──────────────────┘
                                          │        │       │
                                     kMemory   kDisk   kAbsent
                                          │        │       │
                              常驻 CuckooFilter  磁盘槽位   无
                              (纯 CPU 探测)    (2 次页读)  (kUnavailable)

HashFilterTierManager（每个 RocksDB 实例一份、跨 CF 共享）
   ├── 内存 LRU + 内存记账
   ├── 磁盘 LRU + 磁盘记账
   ├── SlotArena 分配器（size class + mmap/pread）
   └── 后台降级/释放任务（Env::Priority::LOW）
```

`HashFilterSlot` 生命周期由 `shared_ptr` 自然管理：最后一个引用它的 version 销毁时，slot 析构并归还磁盘槽位。`PruneToActivePartitions` 擦除条目即触发回收，无需额外簿记。现有 `HashCuckooFilterManager` 仍可保留为 per-CF 的 filter 构建/版本状态管理器，但其中的容量记账、arena 与淘汰队列必须下沉到 RocksDB 实例共享的 `HashFilterTierManager`；否则一万张表会把同一份 DN 预算错误地放大一万倍。

关于是否复用 `SecondaryCache` / `Cache`：**不复用**。理由是单对象 6 MiB 而探测只需 48 B，`Cache` 语义强制整对象装载；且我们需要自己的三态机与"跨 version 对象共享"的钉住语义。可选地复用 `CacheReservationManager` 把 filter 内存计入 block cache 预算，作为后续增强。

## 5. 参数设计

### 5.1 新增选项

下列字段展示行为语义。`hash_cuckoo_filter_memory_budget`、二级缓存开关、磁盘预算和 cache path 是**每个 RocksDB 实例的共享资源选项**，不能让每个 CF 各自获得一份完整 quota；`hash_cuckoo_filter_capacity`、`hash_overflow_bitset_capacity` 和后文的 per-level capacity 仍是 CF 级布局选项。若阶段一为减少改动暂时把预算字段放在 `ColumnFamilyOptions`，则 DB open 时必须校验所有 CF 配置相同，并只据此创建一份共享 tier manager，不能逐 CF 建池。

```cpp
  // Maximum in-memory footprint of hash routing filters for this DB instance,
  // in bytes. Counts whole-filter tables, verified pages, exception metadata,
  // descriptors, in-flight reads, and promotion buffers. When the budget is
  // exceeded, the coldest partition filters are
  // evicted; evicted partitions return "unavailable" from the fast path and
  // fall back to the ordinary lookup, which is always correct.
  //
  // When 0, the footprint is unbounded and no eviction ever happens, which
  // reproduces the behavior of builds without a filter cache.
  //
  // Default: 0
  uint64_t hash_cuckoo_filter_memory_budget = 0;

  // Enable the local-disk secondary cache for hash routing cuckoo filters.
  // Filters evicted from memory are spilled to local disk and probed in place
  // there instead of being dropped, which raises the number of partitions
  // that can keep a usable filter and therefore the fast-path hit rate.
  //
  // The disk tier is a volatile read-only cache: it is never a write cache,
  // never authoritative, discarded on open, and excluded from recovery.
  //
  // Default: false
  bool hash_cuckoo_filter_secondary_cache_enabled = false;

  // Maximum local-disk footprint of the hash routing filter secondary cache,
  // in bytes. Only used when hash_cuckoo_filter_secondary_cache_enabled is
  // true. When the budget is exceeded, the coldest spilled filters are
  // dropped.
  //
  // When 0, the secondary cache stays disabled regardless of the enable flag.
  //
  // Default: 0
  uint64_t hash_cuckoo_filter_disk_budget = 0;

  // Parent directory for the hash routing filter secondary cache. When empty,
  // uses <dbname>/hash_filter_cache. The cache creates an owned db-id
  // subdirectory and never deletes unrelated parent-directory contents.
  //
  // Default: ""
  std::string hash_cuckoo_filter_cache_path = "";

  // Optional sub-limits. Zero means derive from the total memory budget.
  // All sub-limits are included in, not added on top of, memory_budget.
  uint64_t hash_filter_exception_metadata_budget = 0;   // auto: memory / 8
  uint64_t hash_filter_verified_page_cache_budget = 0;  // auto: memory / 4

  enum class HashFilterDiskReadMode : uint8_t {
    kAuto = 0,
    kMmap,
    kPreadMulti,
  };
  HashFilterDiskReadMode hash_filter_disk_read_mode =
      HashFilterDiskReadMode::kAuto;

  // Maximum concurrent foreground page reads. Zero selects an implementation
  // default; admission failure returns unavailable instead of waiting.
  uint32_t hash_filter_max_inflight_disk_reads = 0;
```

前四项是用户开启功能所需的主参数；后四项是压测/部署用专家参数。无论如何拆分，`whole-filter heap + verified pages + exception metadata + descriptor/in-flight/promotion` 的实时总和都不得超过 `hash_cuckoo_filter_memory_budget`。子预算设置之和超过总预算时 open 失败并返回 `InvalidArgument`，不能静默突破总上限。

### 5.2 两种模式的语义

用户诉求是"关时加内存上限参数，开时加硬盘上限参数"。落地为：**两个预算都存在，但内存预算超限时的动作不同。**

| | 二级缓存关闭 | 二级缓存打开 |
|---|---|---|
| 用户主要需要设置 | `memory_budget` | `disk_budget` |
| 内存超限动作 | **直接淘汰**（→ `kAbsent`） | **降级到磁盘**（→ `kDisk`） |
| 磁盘超限动作 | 不适用 | **直接淘汰**（→ `kAbsent`） |
| 总容量由谁决定 | 内存预算 | 磁盘预算 |

打开时若用户未设 `memory_budget`，sanitize 阶段派生一个默认值（见 5.3），使用户只需新增磁盘预算这一个参数即可工作。

### 5.3 Sanitize 规则

实例资源参数在 DB options sanitize 处集中处理，CF 布局参数仍在 CF options sanitize，避免把条件散落到运行期：

1. 某 CF 的 `hash_fanout` 无效或 `hash_cuckoo_filter_enabled == false` → 该 CF 不注册 filter slot；不能因此清零其他 CF 共用的实例预算。若实例内没有任何 eligible CF，tier manager 保持 idle。
2. `secondary_cache_enabled == true` 且 `disk_budget == 0` → 二级缓存关闭并 `ROCKS_LOG_WARN`（避免"以为开了其实没开"）。
3. `secondary_cache_enabled == true` 且 `memory_budget == 0` → 派生 `memory_budget = clamp(disk_budget / 8, 64 MiB, 2 GiB)`，并记日志说明派生值。
4. 两个 budget 都是不可突破的硬上限，sanitize 绝不擅自调大。若 `disk_budget` 小于最大 filter size class，告警并让放不下的 filter 直接转 `kAbsent`；其余 filter 仍可使用二级缓存。
5. `secondary_cache_enabled == true` 且 `hash_overflow_bitset_capacity == 0` → **不再取 `4 × capacity`**，将 `65536`（8 KiB）作为 dense bitmap 的上限，并记日志。实际是否分配 dense bitmap 由第 5.4 节的自适应表示决定。

### 5.4 bitset 改为有界的自适应 exception metadata

`bucket_miss` 记录 overflow 和 32-bit hash collision，决定一次 filter miss 能否成为权威 NotFound，因此它不能被简单丢弃。现有 dense bitset 还会在 Get 路径由 `RecordBucketMissInexact` / `RecordHashCollision` 更新；若对磁盘 artifact 原地写回，就会违反“EVS 只作只读缓存”的约束。

采用 immutable base + mutable overlay：

- artifact 可携带生成时的不可变 base exception 集合；其页只读、带 CRC，读取失败时返回 `kUnavailable`；
- 运行期新异常只写 slot 的内存 overlay，不原地修改 EVS；生成下一份 artifact 时再合并；
- 查询同时检查 base 和 overlay，任一部分不可用时都不能返回 authoritative miss。

每个 partition 的 exception metadata 使用三态自适应表示：

1. 无异常时不分配容器，只保留 `has_exception=false`。
2. 少量异常保存排序后的 32-bit bit index；读侧使用 immutable snapshot，写侧 copy-on-write 合并。最多保留 512 项或 4 KiB，以先到者为准。
3. 超过阈值时不再扩容，而把 partition 标成 `inexact` 并释放详细集合。该 partition 的 miss 返回 `kUnavailable`；若 collision 无法安全地区分，则该 partition 整条快路径都返回 `kUnavailable`。

可选 dense 表示只用于经压测证明异常较多但仍值得保留权威 miss 的极热 partition，并受全局 exception budget 约束。dense bit 数必须是 65,536 的整数倍，推荐取 2 的幂，避免当前 modulo 映射放大 victim 的影响范围。`hash_overflow_bitset_capacity=65,536` 是 dense 表示的上限起始值，不代表为每个 partition 固定分配 8 KiB。

该设计把最坏内存从“active partition 数 × 固定 bitset”改成“实际异常数 + 有界 overlay”。预算耗尽只会让更多 partition 变为 `inexact` 并回退普通路径，不会产生假阴性。DWS 的具体最坏值和 256 MiB 全局硬上限见第 20.5 节。

### 5.5 注册与可见性

实例资源选项放入 `DBOptions` / `ImmutableDBOptions`，登记进 `options/db_options.cc` 的 `db_immutable_options_type_info`，字符串名与字段名一致；path 用 `OptionType::kString`，read mode 用 enum parser，其余按字段使用 `kUInt64T` / `kUInt32T` / `kBoolean`。`hash_cuckoo_filter_capacity_by_level`、`hash_overflow_bitset_capacity` 等布局选项继续登记在 `options/cf_options.cc`。同时**补齐 `hash_cuckoo_filter_enabled` 与 `hash_cuckoo_filter_capacity` 的缺失注册**，相应 options test 同步更新。

预算类参数理想上应可通过 `SetDBOptions` 动态调整。阶段一可保持 immutable，在 `DBImpl` open 时建立共享 tier manager，再把共享引用传给各 `ColumnFamilyData`；动态缩容列入阶段四。若为了兼容已有分支而暂存 CF options，必须执行第 5.1 节的“所有 CF 配置一致、实例只建一池”过渡规则。

## 6. 数据结构

### 6.1 HashFilterSlot

```cpp
// util/hash_filter_slot.h
enum class HashFilterTier : uint8_t { kMemory = 0, kDisk = 1, kAbsent = 2 };

class HashFilterSlot {
 public:
  // 探测用：常驻则返回强引用，非常驻返回空
  std::shared_ptr<const CuckooFilter> PinResident() const;

  // 磁盘层原地探测所需的常驻小元数据
  struct DiskMeta {
    uint64_t num_buckets = 0;
    uint64_t num_items = 0;
    uint64_t victim_index = 0;
    uint32_t victim_tag = 0;
    HashFilterEntry victim_data;
    bool victim_used = false;
    bool rejected_inserts = false;
    bool legacy_route_encoding = false;
    bool spread_exact_route_domain = true;
    uint8_t exact_route_hash_bits = 32;
  };

  HashFilterTier tier() const { return tier_.load(std::memory_order_acquire); }
  bool WasEvicted() const { return was_evicted_; }   // 支撑 I5

 private:
  const uint64_t filter_id_;                         // 单调递增，对象身份
  std::atomic<HashFilterTier> tier_;
  std::shared_ptr<const CuckooFilter> resident_;     // kMemory 时有效
  DiskMeta disk_meta_;                               // kDisk 时有效
  SlotRef disk_ref_;                                 // arena 文件 + 槽位下标
  bool was_evicted_ = false;
  mutable std::mutex transition_mutex_;              // 只保护层级迁移，不在探测路径
};
```

`filter_id_` 的必要性：磁盘槽位标识的是**某一个不可变 filter 对象**，不是"某 version 的 partition N"。因为 partition N 在版本推进中会被 `Clone()` 出新对象，旧对象仍被旧 version 引用（见 2.4）。用 `(partition_id, generation)` 做键会同时产生错误命中与泄漏；用对象身份则天然正确。

### 6.2 探测视图改造

`ImmutablePartitionLookupView` 增加一个**条件性**强引用：

```cpp
struct ImmutablePartitionLookupView {
  const CuckooFilter* base_filter = nullptr;       // 保持原字段与探测代码不变
  std::shared_ptr<const CuckooFilter> pin;         // 仅在可能发生淘汰时填充
  const HashFilterSlot* disk_slot = nullptr;       // kDisk 时走磁盘探测
  const BucketMissBitSet* bucket_miss_bits = nullptr;
  size_t bucket_miss_bucket_count = 0;
  bool unavailable = false;
};
```

- 淘汰不可能发生时（关闭 + 预算 0）：`pin` 保持空，`base_filter` 仍是裸指针 → **零引用计数开销，满足 I2**。
- 淘汰可能发生时：填 `pin`，一次原子增减，代价与既有 `FindPartitionBaseFilter`（`util/hash_filter_types.h:545`，注释明确说明就是为了防悬垂）一致。
- `pin` 非空即构成"钉住"，LRU 通过 `shared_ptr::use_count()` 之外的显式 pin 计数判断不可淘汰，满足 I4 与 2.7 的长生命周期 view 场景。

`kAbsent` 时置 `unavailable = true`，直接落到既有 `kUnavailable` 分支，满足 I1。注意此路径在 `db/version_set.cc:1015` 会立即 return，不会走到 per-version 的 `unavailable_partitions` 判定，因此**无需在淘汰时去改动任何存活 version 的集合**——这是分层状态放在 slot 而非 version 里带来的关键简化。

## 7. 磁盘格式与分配器

### 7.1 桶交错布局（不复用 SerializeSnapshot 的排布）

`SerializeSnapshot` 是 tag 区整块 + userdata 区整块（`util/cuckoofilter/cuckoofilter.h:987-990`）。这个排布下一次探测要碰 4 个离散区域。改为**按桶交错**：

```
slot 内偏移        内容
0                  bucket 0: [8 B tags][16 B userdata]
24                 bucket 1: [8 B tags][16 B userdata]
...
b * 24             bucket b
```

一次探测 = 读 `i1 * 24` 与 `i2 * 24` 两处各 24 B，各落在一个页内 → **2 次页触碰**。头部元数据（`DiskMeta`）不放盘内，常驻内存，避免第三次读。

`SerializeSnapshot` 仍保留用途：整份物化（写路径回读）时可直接用，或同样走交错格式反填。两条路径共用同一份 `num_buckets` 校验。

### 7.2 Size-class arena 分配器

filter 桶数恒为 2 的幂，天然适配 size class。

- 每个 size class 一组 arena 文件：`<cache_path>/hfc_<class>_<seq>.arena`
- 单文件固定含 `K` 个等长槽位（`K` 取到文件约 256 MiB 上限）
- 槽位分配：per-class free list；无空闲则在磁盘预算内新建 arena 文件
- 释放：槽位入 free list；arena 全空且（超预算或空闲超阈值）→ `munmap` + `DeleteFile`
- 文件用 `Env::NewWritableFile` 写入，用 `Env::NewRandomAccessFile` 或 `NewMemoryMappedFileBuffer` 读取

好处：inode / fd / mmap 数量与 partition 数解耦，避免"每 filter 一文件"在万级 partition 下的 fd 与元数据风暴。

### 7.3 读取方式：mmap 为默认，pread 为兜底

- **mmap**：探测退化为普通内存 load，代码路径最简，页缓存自动做第三级；缺点是读路径可能触发缺页（延迟不可控）、RSS 记账变模糊、无法用 direct IO。
- **pread**：延迟可控、记账清晰、可配 direct IO；代价是每探测 1–2 次 syscall。

默认 mmap（本设计的磁盘层本就定位为"内存的下一级"，页缓存参与是正收益），提供开关切到 pread 以应对不支持 mmap 的 Env 或需要严格记账的场景。两者共用同一份"给定字节地址如何探测"的实现，只在取字节的方式上分叉。

## 8. 磁盘原地探测

### 8.1 消除双实现风险

I3 要求磁盘探测与内存探测逐位一致。最大风险是把 `GenerateIndexTagHash` / `AltIndex` / `FindTagInBucket` 的逻辑抄一遍然后慢慢漂移。

做法：把索引与 tag 的推导、桶内 tag 匹配抽成**不依赖 `SingleTable` 实例的纯函数**，放进 `util/cuckoofilter/cuckoo_probe.h`，令内存路径与磁盘路径都调用同一份实现。内存路径改为调用共享函数（行为不变，由既有 27 个用例守护），磁盘路径新增。

```cpp
// 纯函数：给定桶字节，判定 tag 命中并取出 userdata
bool ProbeBucketBytes(const char* bucket24, uint32_t tag, HashFilterEntry* out);
```

### 8.2 探测流程

```
1. 读常驻 DiskMeta（含 exact_route_hash_bits / spread 标志 / legacy 标志）
2. 用共享函数算 (i1, tag)，i2 = AltIndex(i1, tag)
3. 取 bucket i1 的 24 B → ProbeBucketBytes；命中则返回 kHit
4. 取 bucket i2 的 24 B → ProbeBucketBytes；命中则返回 kHit
5. victim_used 且匹配 victim（index/tag/data）→ 按内存路径同样规则处理
6. legacy_route_encoding → 绝不允许直接命中（与内存路径一致）
7. 否则 kMiss
```

第 5、6 步是易漏点：victim 与 `rejected_inserts_` 直接决定 miss 是否权威。`DiskMeta` 完整承载这些字段就是为此。

## 9. 淘汰与升降级

### 9.1 三态迁移

```
                 内存预算超限                磁盘预算超限
   kMemory ──────────────────► kDisk ──────────────────► kAbsent
      ▲            (降级/spill)    │      (释放槽位)          │
      │                            │                         │
      └────────────────────────────┘                         │
              命中且通过准入（提升/promote）                    │
      ▲                                                      │
      └──────────────────────────────────────────────────────┘
                    权威重建 / 写路径物化

   二级缓存关闭时：kMemory ──► kAbsent（内存超限直接淘汰，无 kDisk 态）
```

### 9.2 内存层淘汰

- 策略：LRU（探测时更新访问位，CLOCK 近似即可，避免热路径写 LRU 链）。
- 触发：记账值越过预算的水位（高水位触发、低水位停止，避免抖动）。
- 执行：`Env::Priority::LOW` 后台任务，复用权威重建那套调度与析构期 `UnSchedule` 模式。
- 不可淘汰：pin 计数 > 0 的 slot（I4）、以及"写热"标记未过期的 slot（见第 10 节）。
- 降级动作：分配槽位 → 按交错格式写出 → 落 `DiskMeta` → 原子切 `tier_` 为 `kDisk` → 释放 `resident_`。切换在 `transition_mutex_` 下完成，且必须等 pin 计数归零。

### 9.3 磁盘层淘汰

- 策略同样 LRU，按 slot 粒度。
- 触发：磁盘记账越过 `disk_budget` 水位。
- 执行：归还槽位 → `tier_ = kAbsent` → 置 `was_evicted_ = true`（I5）。
- 此后该 partition 的探测返回 `kUnavailable`，快路径退化但结果正确；后续可由权威重建（`SubmitAuthoritativeRebuildAsync`）重新物化。

### 9.4 提升（磁盘 → 内存）

磁盘探测本身只要 1–2 次页读且常命中页缓存，**没有激进提升的必要**，激进提升反而制造抖动。策略：

- 准入条件：内存层有余量（低于低水位），或该 slot 在窗口内命中达到阈值（默认 2 次）。
- 冷却：同一 slot 提升失败后一段时间不再尝试。
- 提升在后台线程完成，不阻塞探测；探测该轮仍走磁盘。

## 10. 写路径交互

### 10.1 被 delta 命中的非常驻 partition：ApplyDelta 持有 DB mutex

`ApplyDelta` 需要 `base_filter->Clone()`。若基底在 `kDisk`，就需要整份物化（6 MiB 读）。这里有一个已核实的硬约束，直接决定了本节的设计：

```
db/version_set.cc:6345  Status VersionSet::ProcessManifestWrites(...)
db/version_set.cc:6350    mu->AssertHeld();                  // DB mutex 已持有
db/version_set.cc:6525    filter_mgr->ApplyDelta(...)        // ← 在锁内
db/version_set.cc:6631    mu->Unlock();                      // 之后才释放
```

6350 与 6525 之间没有任何 unlock。**`ApplyDelta` 在 DB mutex 之内执行**。因此：

> 在 `ApplyDelta` 内部做同步磁盘读是被禁止的——6 MiB 读会在全局锁内阻塞所有写入、flush 调度与版本安装。

对应设计（不是可选优化，是必须项）：

**a) 进锁前预取。** delta 的 partition 集合在进锁前就已完全确定，落点明确：

- flush：`db/flush_job.cc:1454` `edit_->SetHashFilterDelta(...)`
- compaction：`db/compaction/compaction_job.cc:3358` `edit->SetHashFilterDelta(...)`

在这两处遍历 `delta->partitions()` 的 key，对处于 `kDisk` 的 slot 批量发起异步物化，并等待其完成（此处在锁外，等待是安全的）。走到 `ProcessManifestWrites` 时基底已常驻。

**b) 锁内绝不阻塞。** 若进锁时某基底仍非常驻（预取失败、超时、或期间又被降级），`ApplyDelta` **不得**同步读盘，只能二选一：

1. `was_evicted_ == false`（从未有过 filter）→ 保持现有新建行为，正确；
2. `was_evicted_ == true` → `MarkPartitionInexactMiss(partition_id)` 并调度权威重建。该 partition 的 miss 变为不权威，快路径退化但结果正确（满足 I5）。

**c) 写热 pin。** 最近 N 个 generation 内被 delta 命中过的 partition 直接标为不可降级（pin 住），从根源上避免"锁内发现基底不在"。hash compaction 的输出 partition 由路由决定、可预测，该标记简单有效。

三者叠加后，锁内路径退化为纯内存操作，与今天一致。

### 10.2 曾被淘汰的 partition（I5）

这是最危险的一类。现有逻辑在无基底时直接新建 filter：

```cpp
if (has_base_filter) {
  next_filter = base_filter->Clone();
} else {
  next_filter = std::make_unique<CuckooFilter>(...);   // 新建
}
```

必须按 `was_evicted_` 分流：

- `was_evicted_ == false`（从未有过 filter，新 partition）→ 保持现有新建行为，正确。
- `was_evicted_ == true` → **不得**新建一份"看似完整"的 filter。两种可选处置：
  1. 先从磁盘/route shard 物化基底，再 `Clone()`（首选，保住快路径）；
  2. 物化失败时，`MarkPartitionInexactMiss(partition_id)` 并调度权威重建，使该 partition 的 miss 不再权威。

第 2 条是兜底，保证任何物化失败都只降级为"不权威"，不会产生假阴性。

### 10.3 写热保护

把最近 N 个 generation 内被 delta 命中过的 partition 标为"写热"，降级时优先跳过。hash compaction 的输出 partition 由路由决定、可预测，因此这个标记简单有效，能显著减少"刚下盘就被写路径拉回"的往返。

## 11. 记账

### 11.1 内存

```
memory_charge(slot) = ApproximateCuckooFilterMemoryUsage(*filter)  // 已有，util/hash_filter_types.h:282
                    + bitset_bytes(partition)                      // ConcurrentBitSet::memory_bytes()
```

按 **slot 去重**统计，而非按 version 累加——多个 version 共享同一对象，重复计费会严重高估。既有 `GetVersionStateMemoryStats` 已按裸指针去重（`util/hash_cuckoo_filter_manager.cc:1227`），改为按 slot 去重即可。

### 11.2 磁盘

```
disk_charge = Σ 已分配槽位字节（含 arena 内碎片）
```

按已分配槽位而非实际内容计，使记账与文件真实占用一致，不会出现"账面没超、磁盘已满"。

### 11.3 与 block cache 的关系

阶段五可选：用 `CacheReservationManager` 把 filter 内存计入 block cache 预算，使总内存有单一上限。默认不启用，避免改变既有内存画像。

## 12. 生命周期与重启

- **Open**：若启用，在 `<cache_path>/<db_cache_id>/` 创建带 owner marker 的专属子目录；只清理由该 marker 和 `hfc_*` 命名规则共同确认归属的旧 arena。磁盘层是易失读缓存（I7），不解析旧 artifact、不参与恢复，但也绝不能递归清空用户给出的父目录。
- **Close**：删除本进程创建的 arena 文件；即使漏删，下次 Open 也只清理上述 owned 子目录。
- **DropColumnFamily**：随 CF 的 tier manager 一并清理。
- 不写 MANIFEST，不进 WAL，不参与 `GetLiveFiles` / backup / checkpoint。需在这些接口的文件枚举处显式排除该目录，避免被误当作 DB 文件。

## 13. 失败处理

依照头文件既有策略（"Filter failures are non-fatal"，`util/hash_cuckoo_filter_manager.h:44`）：

| 失败 | 处置 |
|---|---|
| 目录创建失败 | 二级缓存整体关闭，退回单层内存 + 告警 |
| 槽位分配失败 / ENOSPC | 本次降级放弃；slot 转 `kAbsent` |
| 写槽位失败 | 归还槽位，slot 转 `kAbsent` |
| 读槽位失败 / 校验不符 | slot 转 `kAbsent`，本次探测返回 `kUnavailable` |
| mmap 失败 | 该 arena 降级为 pread |

全部路径的共同点：**只会让结果从"快且准"退化为"慢且准"，不会退化为"快且错"**（I6）。

## 14. 可观测性

扩展 `db/internal_stats.cc:2236` 已有输出：

```
Hash routing filter tiers: resident 812 partitions / 4.8 GiB,
  spilled 9204 partitions / 55.1 GiB, absent 143 partitions
Hash routing filter tier ops: demote 1204, promote 318, drop 143,
  materialize-on-write 76, disk probes 8.9M (hit 41.2%), disk read 428 MiB
Hash routing filter resident metadata: 9.1 MiB bitsets + 0.6 MiB headers
```

新增计数器接入 `HashFilterOperationStats` 的 per-core 结构（`util/hash_cuckoo_filter_manager.h:107`），沿用现有 `RecordOperationStats` 批量刷入模式，避免热路径共享原子变量。

关键排障指标：`absent partitions` 持续偏高说明预算不足；`materialize-on-write` 偏高说明写热保护失效；`disk probe hit` 偏低说明提升策略或分区选择有问题。

## 15. 测试方案

### 15.1 零偏差（I2，最高优先级）

- 默认配置下跑通全部既有用例：`util/hash_cuckoo_filter_manager_test.cc` 现有 27 个 `TEST_F`、`db/compaction/hash_compaction_integration_test.cc`、`db/version_set_test.cc`、`db/column_family_test.cc`。
- 新增用例断言：`memory_budget == 0 && secondary_cache_enabled == false` 时，降级/提升/淘汰计数器恒为 0，且 view 的 `pin` 恒为空。

### 15.2 差分等价（I3）

核心用例：随机构造 filter，对同一批 key 分别在 `kMemory` 与 `kDisk` 下探测，断言 `(result, kse, block_ordinal)` **完全一致**。必须覆盖：victim 已占用、`rejected_inserts_` 已置位、`legacy_route_encoding`、各档 `exact_route_hash_bits`（fanout 2/4/8/16 × 多层级）、桶数为各 size class 边界值。

### 15.3 无假阴性（I1 / I5）

压力用例：写入已知 key 集合 → 把预算压到极小迫使大量淘汰 → 全量 `Get` 校验**每个 key 都能读到正确值**。这是最关键的一类回归，需覆盖：淘汰后再写入该 partition、淘汰后权威重建、淘汰与 compaction 并发。

单独用例：对 `was_evicted_ == true` 的 partition 施加 delta，断言其后 miss 不被判为权威。

### 15.4 预算与并发

- 内存/磁盘预算各自的上限遵守；关闭时磁盘目录始终为空。
- 探测与降级并发（I4）：`SyncPoint` 在降级中途卡住，验证 in-flight 探测不崩且结果正确。
- 长生命周期 view 场景：compaction 持 view 期间强制触发淘汰，断言该 slot 未被降级。

### 15.5 故障注入

`FaultInjectionTestEnv` 覆盖第 13 节各失败点，断言均退化为 `kUnavailable` 且 DB 操作全部成功。

### 15.6 重启

写入 → 关闭 → 检查缓存目录被清空 → 重开后结果正确、快路径可自行回暖。

## 16. 落地阶段

| 阶段 | 内容 | 可独立验证 |
|---|---|---|
| 一 | `HashFilterSlot` 间接层 + 内存预算 + 内存淘汰（不含磁盘）。默认 0 预算，先把 I1/I2/I4 与"关闭时零偏差"钉死 | 15.1、15.3、15.4 |
| 二 | `cuckoo_probe.h` 共享探测函数抽取 + 内存路径切换。纯重构，行为不变 | 既有 27 用例 |
| 三 | arena 分配器 + 交错格式 + 磁盘原地探测 + 降级/提升。二级缓存可用 | 15.2、15.5 |
| 四 | 写路径物化/预取/写热保护 + 预算动态化（`SetOptions`） | 15.3、15.4 |
| 五 | 可观测性完善、bitset 下盘探索、`CacheReservationManager` 接入 | 15.6 |

阶段一二完成后即已交付"内存预算 + 自动淘汰"这一半需求，且风险最低；阶段三才引入磁盘。

## 17. 风险与取舍

| 风险 | 等级 | 缓解 |
|---|---|---|
| 磁盘探测与内存探测行为漂移，制造假阴性 | **高** | 共享纯函数（阶段二先做）+ 差分等价用例（15.2） |
| `was_evicted_` 分流遗漏，凭空新建 filter | **高** | I5 显式建模 + 专项用例（15.3） |
| 降级与探测竞争导致悬垂 | 中 | pin 计数 + 降级等 pin 归零 + `SyncPoint` 用例 |
| bitset 常驻抵消下盘收益 | 中 | sanitize 改默认值 + 选项注释明示 + 常驻元数据指标 |
| 锁内同步 IO 阻塞全库（`ApplyDelta` 持 DB mutex，已核实） | **高** | 进锁前预取 + 锁内禁止读盘 + 写热 pin（10.1）；用例断言锁内零 IO |
| mmap 缺页造成读延迟长尾 | 低 | 提供 pread 开关 |
| arena 碎片 | 低 | size class 对齐 2 的幂桶数，天然低碎片 |

明确接受的取舍：

- 磁盘探测每次 1–2 次页读，比内存探测慢，但远快于回退到 `HashFilePicker` 扫 SST。这是本方案的收益来源。
- 磁盘层不做压缩。6 MiB 的 cuckoo 表压缩收益有限，而解压会毁掉"只读 48 B"的原地探测优势。
- 磁盘层使用 page-level CRC32C。易失性只意味着校验失败后可以丢弃 artifact，不意味着可以接受错误的 tag、payload 或 bitmap；否则损坏页可能制造 authoritative false miss。CRC 放在 4 KiB page header 中，校验开销约为 0.4%，已包含在第 19.1 节的页对齐预算中。

## 18. 与 OBS 方向的一致性

未来 SST 迁至 OBS 后，本地盘只剩两类用途：内存的读缓存、以及纯本地临时数据。本方案的磁盘层完全落在第一类里：

- 只读、易失、开机即清、不参与恢复 —— 与"本地盘不可作写缓存"完全一致。
- filter 可从 route shard 重建，而 route shard 随 SST 走 OBS。即本地盘全丢也只影响快路径命中率。
- 层级关系天然可扩展为 内存 → 本地盘 → OBS：`kAbsent` 时当前退回 `HashFilePicker`，将来同一个位置可改为"从 OBS 拉 route shard 重建"，三态机与不变量都不用改。

## 19. 一万亿条数据的容量核算与预算建议

本节使用如下输入：

- 记录数：`N = 10^12`；
- key：通常 74 B；value：16 B；二者只用于估算数据规模，**不进入 cuckoo filter 槽位**；
- `hash_cuckoo_filter_capacity = C = 1,000,000`；
- 16-bit tag、4 个 slot/bucket、`HashFilterEntry = 4 B`；
- 内存上限 16 GB、本地磁盘上限 100 GB。下文的二进制换算统一使用 GiB；磁盘 option 最终按字节记账，100 GB 按 `100,000,000,000` B 计算。

### 19.1 单个 filter 与 bitset

当前布局的桶数和大小为：

```text
bucket_count = UpperPowerOfTwo(C / 4) = 262,144
tag_bytes    = 262,144 × 8  = 2,097,152 B
userdata     = 262,144 × 16 = 4,194,304 B
filter_table = 6,291,456 B  = 6.000 MiB
```

当 `hash_overflow_bitset_capacity = 0` 时，当前代码按 `4 × C` bits 分配：

```text
bitset = 4,000,000 bits = 500,000 B = 488.281 KiB
```

因此，一个 partition 的 heap 记账下限约为 `6.477 MiB`，还要加 `CuckooFilter` 对象、`ConcurrentBitSet` 对象、slot descriptor 和 allocator 碎片。工程预算应按 **6.5 MiB/filter** 估算，不能只按 6 MiB 估算。

磁盘采用第 7 节的 4 KiB 交错页：每页 16 B header + 170 个 24 B bucket record。262,144 个 bucket 需要：

```text
ceil(262,144 / 170) = 1,543 pages
1,543 × 4 KiB = 6,320,128 B = 6.027 MiB/filter
```

这是不把 bitset 放盘时的磁盘成本。arena header、free-list 和对齐碎片应另外预留 3%～5%。

### 19.2 不能直接用 `N / C` 推导当前 partition 数

当前 hash tree 的 `partition_id` 是“逻辑层 + hash 前缀”，不是一百万条数据一个物理 partition。以文档前面使用的 `fanout=4、6 个逻辑层` 为例，非底层 filter 数量上限是：

```text
4 + 16 + 64 + 256 + 1024 = 1,364
```

若这 1,364 个 partition 都有完整的默认 filter：

| 项目 | 数量 |
|---|---:|
| filter table | 1,364 × 6 MiB = **7.992 GiB** |
| 默认 bitset | 1,364 × 488.281 KiB = **0.635 GiB** |
| heap 合计（不含对象/碎片） | **8.627 GiB** |
| 交错磁盘 filter image | **8.029 GiB** |

也就是说，在这个具体拓扑下，16 GiB 足以容纳全部 filter，二级缓存不会明显增加 filter 数量；应先确认线上实际 `active_partitions` 是否远大于 1,364，或者是否使用了更多逻辑层。

### 19.3 如果业务模型确实是“每百万条一个 partition”

只有在明确把 partition 定义为每 `C = 10^6` 条记录时，才有：

```text
partition_count = 10^12 / 10^6 = 10^6
```

这时完整 filter 的理论总量为：

| bitset 配置 | filter table | bitset | 总量（未计对象/碎片） |
|---|---:|---:|---:|
| 当前默认 `4C` bits | **5,859.375 GiB** | **465.661 GiB** | **6,325.036 GiB** |
| 建议 `65,536` bits | **5,859.375 GiB** | **7.629 GiB** | **5,867.004 GiB** |

这不是 16 GB 内存或 100 GB 磁盘能够完整缓存的规模。100 GB 十进制磁盘最多只能容纳约 **15,822 个** 6.027 MiB 的 filter image；若按 90 GB 运行预算，则约 **14,240 个**。若部署平台把磁盘 quota 按 100 GiB 解释，上限才是约 16,989 个。因此二级缓存只能提高“可用 filter 覆盖率”，不能覆盖全部一万亿条数据对应的 partition。

key/value 大小对应的原始用户数据约为：

```text
10^12 × (74 + 16) B ≈ 90 TB（未计 internal key、索引、压缩和副本）
```

它不改变单 filter 的 6 MiB 计算；它只说明不能把“用户数据量”误当成“filter 可缓存量”。

### 19.4 bitset 的修订建议

`65,536 bits = 8 KiB/partition` 比默认值好很多，但在一百万 partition 的最坏情况下仍需 7.629 GiB 常驻内存，已经占掉 16 GiB 的近一半。因此 1e12 规模下不建议继续采用“每个有异常的 partition 固定分配 8 KiB dense bitset”。

建议将 bitset 改为自适应异常元数据：

1. 无 overflow/collision：不分配对象，只保留 `has_exception=false`。
2. 少量异常：保存排序后的 32-bit bit index，按异常数线性或二分查找。
3. 异常数超过阈值（建议 512 个）或稀疏结构超过 4 KiB：设置 `partition_inexact=true`，释放详细 bitmap。该 partition 的 miss 全部返回 `kUnavailable`，但正命中仍可继续使用 filter；如果 collision 语义无法安全区分，则整个 partition 的快路径都返回 `kUnavailable`。
4. disk artifact 只保存 immutable 的异常 bitmap；运行期新发现的异常写入内存 overlay，绝不原地修改磁盘。下次生成新 filter artifact 时再合并 overlay。

这样 bitset 的最坏内存开销从 `N × 8 KiB` 变成“异常 partition 数 × 小型稀疏集合”，并且不会因为缓存淘汰而产生 authoritative false miss。

### 19.5 推荐的 16 GiB / 100 GiB 分配

在不知道 RocksDB block cache、memtable 和后台线程实际占用的情况下，不建议把全部 16 GiB 都交给 filter。推荐初始配置：

```text
hash_cuckoo_filter_secondary_cache_enabled = true
hash_cuckoo_filter_memory_budget            = 12 GiB
hash_cuckoo_filter_disk_budget              = 90,000,000,000 B  # 90 GB decimal
hash_cuckoo_filter_cache_path               = 独立本地 SSD 目录
hash_overflow_bitset_capacity               = 65536（并采用自适应稀疏表示）
```

按默认一百万容量估算：

| 层 | 可容纳 partition 数（近似） | 计算依据 |
|---|---:|---|
| 12 GiB heap | **约 2,045** | `6 MiB + 8 KiB + descriptor` |
| 90 GB disk | **约 14,240** | `6.027 MiB/image`，预留约 10 GB 文件系统余量 |
| 两级合计 | **约 16,285** | 不含 OS page cache 自身的回收波动 |

如果确认 6 层、`fanout=4` 的实际非底层 partition 永远只有 1,364 个，应改用：

```text
secondary_cache_enabled = false
memory_budget           = 10 GiB
```

这样全部 1,364 个 filter 可以驻留内存，路径更简单，也避免无意义的磁盘写入和页缺失。只有当 `active_partitions` 超过约 2,000，或实际 filter size 明显大于默认值时，才打开 90 GiB 二级缓存。

### 19.6 运行时容量策略

- 内存预算按 `filter table + 异常元数据 + in-flight promotion/demotion` 计费；不能只统计 `shared_ptr` 指向的对象。
- 二级缓存开启时，内存超限先按收益/字节比选择 partition 降级到 disk；disk 超限先淘汰 disk entry，再尝试写入新 artifact。
- disk 无法写入、arena 无法扩展或单个 artifact 大于剩余 quota 时，直接释放该 filter 为 `kAbsent`，返回 `kUnavailable`，不为了缓存而突破内存预算。
- filter 的“覆盖率”应按 `resident + disk_resident` / `active_partitions` 监控，而不是用一万亿条记录作为分母；同时记录 overflow/inexact partition 比例，否则可能出现 filter 数量增加但快路径命中率不升反降。

本节的数字是容量规划值，不是语义保证。最终上线前必须从 `VersionStorageInfo::FilesByPartition()` 统计实际 active partition 数、每个 filter 的 `SizeInBytes()` 分布和异常 bitset 的 cardinality，再决定是否采用 12/90 GiB 初始预算。

## 20. DWS 四节点部署下的参数设计

本节使用 DWS 的一万张表、4 DN、每 DN 16 GB 内存/100 GB EVS 和约 125 并发请求约束，**取代第 19.5 节面向 filter-only 场景的 12 GiB/90 GB 通用示例**。第 19 节的单 filter 公式仍有效，但 DWS 上线参数以本节为准。

### 20.1 单节点规模

按数据均匀分布到 4 个 Data Node、CU 接近满载估算：

```text
全局记录数                 = 10^12
单 DN 记录数               = 2.5 × 10^11
单表全局记录数             = 10^8
单表单 DN 记录数           = 2.5 × 10^7
单表全局 CU 数下界         = ceil(10^8 / 60,000) ≈ 1,667
单表单 DN CU 数下界        ≈ 417
单 CU 用户数据             = 60,000 × (74 + 16) B = 5.4 MB
```

CU 行数是上限，因此 1,667/417 是 CU 数下界。下文“每 SST 约 10 个 CU”均指**满载 CU 等价数**；若实际 CU 平均填充率为 `u`，CU 数应再除以 `u`，但按行数定义的 SST/filter 目标不变。

加入 internal key、序列号、block index 和表元数据后，容量规划按约
`6.3～6.8 MB/CU`、`105～115 B/record` 估算。因此单 DN 约承载 22.5 TB
用户数据，未压缩 SST 规划量约 26～29 TB。OBS 承担该持久化容量，EVS 只缓存热点。

这里的 16 GB 内存和 100 GB EVS 都是**每个 DN 的总预算**，不能给一万张表分别配置。一个 RocksDB 实例内的 filter tier manager 必须跨 CF 共享，cache key 使用 `(db_cache_id, cf_id, filter_id)`；每个 CF 只保留统计与可选权重，不拥有独立硬 quota。若一个 DN 启动多个 RocksDB 进程，进程间不能假定能共享内存 LRU，必须由 DWS 节点级 quota allocator 分配实例预算，并保证所有实例的内存/EVS quota 之和分别不超过本节的 2 GiB/60 GB。

### 20.2 推荐几何：`fanout=4, num_levels=3`

推荐第一版采用：

```text
hash_fanout = 4
num_levels  = 3              # 2 个非底层 hash level + 1 个 bottom level
```

单表在单 DN 上的几何为：

| logical level | partition 数 | 均匀分布时平均记录数 |
|---|---:|---:|
| 0 | 4 | 6,250,000 |
| 1 | 16 | 1,562,500 |
| bottom 2 | 64 | 390,625 |

这个组合的关键性质：

- 一次快路径最多探测 2 个非底层 filter；冷 filter 最坏触碰约 4 个 bucket page；
- `OneRound = 4^2 = 16`，远低于 16-bit KSE/epoch 边界；
- 每表最多 20 个非底层 partition filter，每个 DN 的几何上限为 20 万个；
- 每个 bottom partition 平均约 6.51 个满载 CU 等价、39 万行；一个 54 万～60 万行的 SST 平均只跨约 1.4～1.5 个 bottom partition，hash 分区粒度与 SST 粒度基本匹配；
- `fanout=2` 需要更多层和更多 filter probe；`fanout=8` 每个 partition 最多滞留 7 个 FIFO 文件，单 filter 容量和 compaction 峰值都会明显增大。

`num_levels=2` 只有 16 个 bottom partition，每个约 26 个 CU、156 万行，bottom overlap 和热点分区 compaction 峰值偏大。`num_levels=4` 则把 bottom 切成 256 份，每份只有约 1.63 个 CU；一个 SST 会跨 5～6 个 bottom partition，不能减少物理 SST probe，却会把非底层 filter 从 20/table 增加到 84/table，并多做一层 filter IO。因此 3 层是当前 CU/SST 粒度下更均衡的首发值；只有实测 bottom overlap 成为主要瓶颈时才对照压测 4 层。

该结论依赖“单表约 2,500 万行落在单 DN”这一均匀假设。通用选层公式为：

```text
target_bottom_rows = 300,000 ～ 600,000
num_levels = max(2, ceil(log_fanout(N_table_on_dn / target_bottom_rows)))
```

对 2,500 万行和目标 45 万行，`ceil(log4(25M/0.45M))=3`；若某张表的 1 亿行集中在一个 DN，则结果为 4。上线应使用各 DN 上单表行数的 p95/p99 计算，而不是用集群平均值掩盖 key-range 倾斜；不同 CF 必要时使用不同 `num_levels`。

### 20.3 SST 目标：约 10 个满载 CU 等价 / 60 万行

SST 目标首先按记录数而非压缩后字节数定义：每个输出文件约 9～10 个 CU，即 54 万～60 万行。按 `105～115 B/record` 规划，对应约 57～69 MB 未压缩逻辑数据。这样任一非底层 partition 在稳定态最多保留 `fanout - 1 = 3` 个 FIFO 文件，约 162 万～180 万个 entry，能装入第 20.4 节的 2M 档 filter。

当前 picker 会把 `target_file_size_base` 乘以 `hash_fanout`，作为 hash scatter 和 bottom level-style 的**物理输出文件**目标。因此 option 必须按实测压缩比 `r = physical_sst_bytes / logical_input_bytes` 调整：

```text
目标 hash SST 物理大小       = 64 MiB × r
target_file_size_base       = 16 MiB × r       # 再取整到 MiB
target_file_size_multiplier = 1
max_compaction_bytes        = 1 GiB
```

例如不压缩时 `r≈1.0`，base 取 16 MiB，实际 hash SST 约 64 MiB；若线上 `r≈0.75`，base 应取 12 MiB，物理 SST 约 48 MiB；若 `r≈0.5`，base 应取 8 MiB。不能在压缩比 0.5 时仍使用 16 MiB base，否则单 SST 的行数会接近翻倍，2M filter 很快 overflow。

按 54 万～60 万行目标，单表单 DN 约产生 42～47 个 SST，单 DN 总计约 42 万～47 万个 SST。这个范围需要 OBS 侧元数据和 table cache 支持，但仍明显优于把行数目标再减半带来的近两倍文件数。上线调参以 table properties 中 `num_entries` 的 p99 为准，要求非底层 SST 的 p99 不超过约 65 万行；超过时按比例下调 `target_file_size_base`，而不是盲目扩大所有 filter。

不建议使用默认 64 MiB base，因为 hash picker 会把实际输出推到约 256 MiB；一个文件约 220 万～240 万行，3-file FIFO 会迫使单 filter 使用 8M 左右容量，严重降低二级缓存能容纳的 partition 数。

### 20.4 filter capacity：现有 option 直接取 2,000,000

每层需要容纳的 unique entry 上界按下面的较小值估算，再留约 10% 名义余量：

```text
entries_l = min(N_table_on_dn / fanout^(l+1),
                (fanout - 1) × p99_entries_per_sst)
capacity_l >= entries_l / 0.90
```

F4/L3、每 SST 目标不超过 60 万行时，level-0 上界约 180 万，level-1 受单表分区总量约束为 156 万；二者都落在 2M capacity 对应的同一个 12 MiB size class。因此首发版本不需要新增 per-level option，直接使用现有 `hash_cuckoo_filter_capacity` 即可：

这里的 `fanout - 1` 是 compaction 正常跟上时的稳态值，不是代码层面的硬上限。若 `FilesByPartition()` 的 file-count p95 长期超过 3，应先增加/调度 hash compaction worker、消除 backlog；不能通过无限放大 filter 掩盖后台堆积。backlog 期间 2M filter overflow 必须安全退化为 `inexact/kUnavailable`。

| logical level | capacity | filter table | 依据 |
|---|---:|---:|---|
| 0 | 2,000,000 | 12 MiB | 最多 3 个约 54 万～60 万行 FIFO SST |
| 1 | 2,000,000 | 12 MiB | 单 DN 每 partition 全量约 156 万行，约 28% 名义余量 |

即：

```text
hash_cuckoo_filter_capacity = 2000000
```

这里刻意不使用 `2,097,152`。当前构造器先计算 `UpperPowerOfTwo(capacity / 4)`，若装载率 `frac > 0.96` 又把 bucket 数翻倍；capacity 恰为该 2 的幂时，表会从预期 12 MiB 膨胀到 **24 MiB**。使用 2,000,000 时 `frac≈0.954`，实际表才是上表中的 12 MiB。该 size-class 边界必须加入 option 单元测试，防止以后容量计算再次翻倍。

按几何上限，每表 filter table 为：

```text
4 × 12 MiB + 16 × 12 MiB = 240 MiB/table
```

每个 DN 的理论最大 filter table 约 2.29 TiB，整个 4-DN 集群约 9.16 TiB，因此无论如何都不可能全量驻留。二级缓存的目标必须是热点覆盖，而不是全量覆盖。

如果统一使用 1,048,576（6 MiB/filter），level 0/1 的 overflow miss 会明显升高，不建议用它换取表面上的 cache partition 数。若后续对照实验改为 F4/L4，才建议新增兼容选项 `hash_cuckoo_filter_capacity_by_level=[2000000, 2000000, 500000]`，让更深的 level-2 filter 使用 3 MiB 档；不要把 2M 无差别扩散到深层。

### 20.5 bitset 上限

若继续使用默认 `4 × capacity` dense bitset，每表上限为：

```text
level 0: 4 × 1,000,000 B  = 3.815 MiB
level 1: 16 × 1,000,000 B = 15.259 MiB
合计                        = 19.073 MiB/table
```

一万张表在单 DN 上会达到约 186.3 GiB，完全不可接受。即使每个 partition 固定 65,536 bits（8 KiB），20 万个 partition 的最坏值仍是 1.53 GiB。

因此第 5.4 节的自适应 exception metadata 在 DWS 配置中是必选项，并增加单 DN 全局硬上限：

```text
hash_filter_exception_metadata_budget = 256 MiB
```

超过 256 MiB 时，不再为异常密集 partition 扩展 bitmap，而是将其标为 inexact；其 miss 或整个快路径回退普通路径。该动作只影响性能，不能丢弃标记后继续返回 authoritative miss。

### 20.6 单 DN 内存与 EVS 分配

16 GB 内存首先要保证实时写入和 125 并发请求，不应沿用第 19 节面向 filter-only 场景的 12 GiB filter 预算。推荐每 DN 初始分配：

| 内存用途 | 预算 |
|---|---:|
| WriteBufferManager / memtable 写缓存 | 7 GiB |
| hash filter 子系统总预算 | 2 GiB |
| RocksDB block/table metadata cache | 2 GiB |
| 线程、compaction、allocator、OS headroom | 3 GiB |

显式预算合计 14 GiB。这样即使硬件标称的 16 GB 是十进制容量（约 14.9 GiB），仍留有约 0.9 GiB 安全垫；若实际 cgroup limit 是 16 GiB，则安全垫约 2 GiB。不要把四项直接配满到 16 GiB，否则 compaction 峰值或 allocator 碎片会触发 OOM。

2 GiB filter 子预算进一步拆分，并把临时内存也纳入硬上限：

```text
resident whole-filter heap = 1 GiB
verified 4 KiB page cache = 512 MiB
exception metadata         = 256 MiB
slot descriptor、in-flight pread、promotion 暂存 = 256 MiB
```

在 16 GB 紧预算和 125 并发随机读下，DWS 默认使用 `pread/MultiRead + 有界 page cache`，不使用不可控 RSS 的全 segment mmap。一次 filter probe 的两个候选页应并行提交；CRC 校验完成后才进入 verified page cache。前台磁盘页读令牌初始设为 256，恰好覆盖约 125 个请求各自并发读取两个候选页；令牌耗尽时本轮返回 `kUnavailable` 走普通路径，不能无界排队放大 p99。

100 GB EVS 需要同时服务 filter 和热点 SST/data block，建议每 DN：

| EVS 用途 | 预算 |
|---|---:|
| query-native filter artifact | 60 GB |
| SST/data block 读缓存 | 35 GB |
| arena GC、文件系统和故障余量 | 5 GB |

本配置的两层 filter 都是 12 MiB table；计入 4 KiB 页头与对齐后，每个磁盘 image 约 12.05 MiB。60 GB 大约能容纳 4,748 个 disk filter，1 GiB whole-filter heap 约容纳 85 个 resident filter。相对于单 DN 最多 20 万个 filter，原始 filter 覆盖率约为 2.4%；若按每张表 20 个 filter 计算，60 GB 最多完整覆盖约 237 张最热表，不能对一万张表做平均保底。

淘汰不能按 CF 平均切 quota。一次落到底层的快速 miss 需要同一路径上的 level-0 与 level-1 filter 都可用，因此准入/淘汰以“两 filter 路径 bundle”的收益为主要信号：孤立地只保留一个父 filter 或子 filter，通常不能完成快路径。对最近 5 分钟有访问的路径先给短期成对保护，剩余空间统一按：

```text
priority = decayed_probe_count × estimated_fallback_latency / artifact_bytes
```

做全局 CLOCK-Pro 淘汰，并对不能组成完整热路径的孤立 filter 降权。冷路径的保护位到期后立即回收，避免一万张冷表长期占满 EVS。

### 20.7 推荐起始配置

每个 Data Node 的初始压测配置为：

```text
hash_fanout                                = 4
num_levels                                 = 3
target_file_size_base                      = 12 MiB       # 假设实测 r≈0.75；按 16 MiB × r 调整
target_file_size_multiplier                 = 1
max_compaction_bytes                       = 1 GiB
hash_cuckoo_filter_capacity                = 2000000
hash_overflow_bitset_capacity              = 65536
hash_cuckoo_filter_memory_budget            = 2 GiB       # 单实例值；同 DN 多实例之和 <= 2 GiB
hash_filter_exception_metadata_budget      = 256 MiB      # included above
hash_filter_verified_page_cache_budget     = 512 MiB      # included above
hash_cuckoo_filter_disk_budget              = 60,000,000,000 B  # 同 DN 多实例之和 <= 60 GB
hash_cuckoo_filter_secondary_cache_enabled = true
hash_filter_disk_read_mode                 = pread_multi
hash_filter_max_inflight_disk_reads        = 256
```

上线门槛不是单看 cache hit rate。至少同时满足：

- memtable stall 和 flush backlog 不因 filter heap 增加；
- p99/p999 filter disk probe 延迟低于普通 OBS fallback；
- level 0/1 overflow ratio 不超过 10%～15%；
- EVS filter cache 与 SST/data cache 的综合 OBS byte reduction 高于任一方独占 95 GB 的结果；
- 125 并发下 page cache、in-flight pread buffer、slot descriptor 和 promotion 临时内存都计入 2 GiB 硬预算；不得只限制 whole-filter heap。

若 level 0/1 overflow 持续超过 15%，先把非底层 SST 的 `num_entries` p99 从约 60 万下调到约 45 万（按实测压缩比同步下调 `target_file_size_base`），再考虑扩大 capacity；若 EVS filter hit rate 低于 5%，则把 filter disk budget 从 60 GB 下调给 SST/data cache，而不是继续扩大 filter 数量。

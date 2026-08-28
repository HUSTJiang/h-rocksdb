# 基于KSE的极简LSM设计

## 概述

本文档描述一种极简的LSM设计，完全摒弃Bundle、Lane、Slab Interval、虚拟占位符等复杂概念，仅依赖KSE（Key Sequence Encoding）实现高效查找和compaction。

**核心思想**：
- Key的位置由其KSE唯一确定，永不改变
- 通过数学公式直接定位SST，无需FIFO或其他辅助结构
- VersionStorageInfo按partition组织SST，查询时动态计算
- Compaction仅基于物理SST数量触发

**完全删除的概念**：
- ❌ Bundle
- ❌ Lane  
- ❌ Slab Interval
- ❌ 虚拟占位符
- ❌ Empty closure
- ❌ Epoch水位线
- ❌ FIFO表
- ❌ bitmap
---

## 核心概念

### 1. Hash Tree结构

```
F=4, L=3 (3个hash levels + 1个bottom level):

Level 0: 4^1 = 4 个partition
Level 1: 4^2 = 16 个partition
Level 2: 4^3 = 64 个partition (倒数第二层)
Level 3 (bottom): 64 个partition (继承Level 2，不再fanout)

每个partition对应一个route (共64个routes)
```

**Key属性**：
- 每个key根据**可比前缀**映射到唯一的route
- Key在不同level属于不同的partition
- Compaction沿着这条partition路径移动keys

### 2. KSE (Key Sequence Encoding)

**定义**：
```
E = n_0*f^0 + n_1*f^1 + n_2*f^2 + ... + n_{L-1}*f^{L-1}

其中：
- n_i = 该key的partition在level i的SST数量
- f = fanout
- L = hash levels数量
```

**关键不变量**：
```
Scatter compaction（Level 0到L-2之间）保持E不变：
  Level i: 删除f个SST → n_i -= f
  Level i+1: 添加1个SST → n_{i+1} += 1
  
  ΔE = -f * f^i + 1 * f^{i+1} = -f^{i+1} + f^{i+1} = 0

Sink compaction（Level L-1到bottom）：
  不保持E不变，通过从Cuckoo删除keys来处理
```

**因此**：
- Scatter compaction中，Key的KSE永不改变
- Sink compaction中，Key从Cuckoo删除，移到bottom

### 3. Partition路径

```
伪代码：
// 给定key和level，计算其所属的partition
function GetPartition(key: string, level: integer) -> integer {
    route = DetermineRouteByPrefix(key)  // 按可比前缀
    return route / power(fanout, L - 1 - level)
}

示例：route=37, fanout=4, L=3
  Level 0: partition = 37 / 16 = 2
  Level 1: partition = 37 / 4 = 9
  Level 2: partition = 37 / 1 = 37
  Level 3 (bottom): partition = 37
```

### 4. Compaction类型

**Scatter Compaction（Level 0到L-2之间）**：
```
定义：
- 从Level i到Level i+1的compaction
- Level i删除f个SST，Level i+1添加1个SST到每个子partition
- Keys分散（scatter）到fanout个子partition

特点：
- KSE保持不变（ΔE = 0）
- Cuckoo不需要更新
- 只更新VersionStorageInfo
- 严格禁止SST切分：每个子partition只生成1个SST
```

**Sink Compaction（Level L-1到Bottom）**：
```
定义：
- 从Level L-1（倒数第二层）到Bottom的compaction
- Level L-1的SST直接下沉（sink）到同一个bottom partition
- 不需要scatter到多个子partition（因为已经一一对应）

特点：
- 必须与bottom现有的SST做overlap merge
- 从Cuckoo中删除被sink的keys
- Bottom的keys通过扫描查询
- 允许SST切分：可以生成多个SST

为什么需要overlap merge：
- Bottom层允许多个SST
- 同一个key可能在多个bottom SST中存在旧版本
- 必须merge才能保证正确性和清理旧版本

为什么允许SST切分：
- Bottom层积压可能很多keys
- 单个巨大的SST不利于后续管理
- 可以按大小切分成多个SST
```

**二者的关系**：
```
Scatter和Sink是两种完全独立的compaction类型：
- Scatter：Level 0→1, 1→2, ..., L-3→L-2，每个子partition生成1个SST
- Sink：Level L-1 → Bottom，可以生成多个SST

都统称为Compaction，但处理逻辑不同
```

---

### 5. Sink Compaction的自由触发优化

**关键观察**：
```
Level L-1（倒数第二层）的特殊性质：
- 每个partition对应唯一的route
- 每个partition对应唯一的bottom分区
- Level L-1 → bottom是sink，不是scatter
```

**核心问题**：
```
如何让Level L-1可以随时sink到bottom，而不破坏KSE定位？

难点：
- Scatter compaction保持KSE不变：ΔE = -f*f^i + 1*f^{i+1} = 0
- 但Sink compaction：Level L-1删除所有SST，bottom添加新SST
- 会导致 sst_counts[L-1]变为0，epoch改变

要求：
- Level L-1可以随时sink（不受fanout限制）
- Bottom可以积压任意多SST
- KSE定位仍然正确
```

**解决方案：Sink后从Cuckoo中删除**
- 会导致 ΔE ≠ 0，破坏KSE定位

要求：
- Level L-1可以随时sink（不受fanout限制）
- Bottom可以积压任意多SST
- KSE定位仍然正确
```

**解决方案：Sink后从Cuckoo中删除**

**关键理解**：
```
Cuckoo的作用：
- 维护非底层keys的KSE，用于快速定位
- Bottom层的keys不需要在Cuckoo中
- Bottom层通过全量扫描或其他方式查询

因此：
- Sink到bottom后，直接从Cuckoo中删除这些keys
- 不需要重新编码，不需要更新KSE
- 简单、高效、正确
```

**实现：全量sink Level L-1**

```
伪代码：

procedure SinkToBottom(route: integer) {
    // 1. 读取Level L-1的所有SST（全部sink）
    L1_ssts = vstorage.GetPartitionSSTs(route, L-1)
    if L1_ssts is empty { return }
    
    L1_keys = ReadAllSSTs(L1_ssts)
    
    // 2. 读取Bottom的overlapping SST
    bottom_ssts = vstorage.GetPartitionSSTs(route, bottom)
    overlapping_ssts, overlapping_keys = FindOverlapping(bottom_ssts, L1_keys)
    
    // 3. Merge
    all_keys = L1_keys + overlapping_keys
    sorted = Sort(all_keys)
    merged = MergeAndCompact(sorted)
    
    // 4. 写新的Bottom SST
    new_ssts = WriteSSTs(merged)
    
    // 5. 更新VersionStorageInfo
    vstorage.RemoveSSTs(L1_ssts + overlapping_ssts)
    vstorage.AddSSTs(route, bottom, new_ssts)
    
    // 6. 从Cuckoo和Journal中删除所有被sink的keys
    RemoveFromIndex(route, L1_keys)
}

### 提前 Sink 的 epoch 补偿

H-1 位于 epoch 编码的高位，但高位变化仍会参与模 `W` 的减法，不能简单
认为它对仍在浅层的 key 没有影响。允许 H-1 在不足 `f` 个 SST 时提前 sink
时，必须将物理计数和逻辑 epoch 分离：

```
physical_epoch = Σ physical_sst_count[i] * f^i
logical_epoch  = (physical_epoch + sink_epoch_bias) mod W
W = f^L
```

其中 `sink_epoch_bias` 是 route 级（实现上可集中存放并按 route 读取）的
持久化元数据，初始为 0。一次提前 sink `r` 个 H-1 SST 后：

```
physical_epoch    -= r * f^(L-1)
sink_epoch_bias   += r * f^(L-1)       (mod W)
```

因此：

```
logical_epoch' = (physical_epoch - r*f^(L-1)
                  + sink_epoch_bias + r*f^(L-1)) mod W
                = logical_epoch
```

所有仍位于非底层的 key 继续使用未改变的逻辑 epoch 解码；被 sink 的 key
从 Cuckoo/Journal 移除并由 bottom 的有序、不重叠 SST 负责查询。后续 flush
或 scatter 推进物理计数时，仍按同一个 `sink_epoch_bias` 计算逻辑 epoch。

当一次 sink 恰好处理完整的 `f` 个 H-1 SST 时，补偿量为
`f * f^(L-1) = W`，在模 `W` 下等于零，因此与原有完整 closure 语义一致。

**更新原子性与恢复**：

提前 sink 必须在同一个 VersionEdit/MANIFEST 记录中原子发布：

1. H-1 输入和 bottom overlap 输出的 VersionStorageInfo 变更；
2. 受影响 route 的 Cuckoo/Journal 删除；
3. `sink_epoch_bias` 增量。

恢复时先恢复物理 SST 布局，再重放 route 的 sink bias；查询只能使用恢复后的
`logical_epoch`。不得仅根据当前物理 SST 数量重算 epoch，否则提前 sink 后的
旧 KSE 会被错误解码。

procedure RemoveFromIndex(route: integer, keys: list<KV>) {
    cuckoo = route_cuckoos[route]
    journal = route_journals[route]
    
    // 从Cuckoo中删除
    for each kv in keys {
        cuckoo.Delete(kv.key)
    }
    
    // 从Journal中删除
    new_journal_entries = empty list
    for each entry in journal.entries {
        if entry.key not in keys {
            new_journal_entries.append(entry)
        }
    }
    journal.entries = new_journal_entries
    
    // 与SST变更一起追加route delta到同一个MANIFEST VersionEdit
    AppendRouteDeltaToVersionEdit(route, deleted_keys, sink_epoch_bias)
}
```

**为什么全量sink最简单**：

```
全量sink后：
  Level L-1: 所有SST都被删除，变为空
  sst_counts[L-1] = 0
  
  浅层（Level 0到L-2）：
    完全不受影响
    这些层的keys的KSE不需要任何调整
    查询这些keys时：
      - Cuckoo中找到KSE
      - 使用新的sst_counts[L-1]=0计算epoch
      - 正确定位
  
  被sink的keys：
    从Cuckoo中删除
    查询时扫描bottom
    
无需调整任何KSE！
```

**正确性验证**：

```
假设：
  Level 0有2个SST，keys: A, B
  Level L-1有3个SST，keys: X, Y, Z
  
Sink前：
  sst_counts = [2, 0, ..., 3]
  epoch = 2*f^0 + 3*f^{L-1}
  
  Key A的KSE基于某个旧epoch_A
  delta_A = epoch - kse_A
  → 正确定位到Level 0

Sink后：
  sst_counts = [2, 0, ..., 0]
  new_epoch = 2*f^0 + 0*f^{L-1}
  
  Key A的KSE仍然是kse_A（未改变）
  delta_A = new_epoch - kse_A
  → 仍然正确定位到Level 0
  
  为什么正确？
    完整 closure 删除的 f 个 H-1 SST 对 epoch 的贡献为
    f*f^(L-1)=W，在 mod W 下等于 0，因此浅层 key 的 delta 不变。

正确！若少于 f 个 SST 提前 sink，则必须使用上一节定义的
sink_epoch_bias，不能直接用未补偿的 physical_epoch 解码。
```

**查询流程更新**：

```
伪代码：

function Lookup(key: string) -> LookupResult {
    route = DetermineRouteByPrefix(key)
    
    // 1. 先查Journal
    journal = route_journals[route]
    for entry in journal.entries {
        if entry.key == key {
            if entry.type == Deletion {
                return Deleted
            }
            // Journal中的key fallback到全量扫描
            return FallbackToFullScan(key)
        }
    }
    
    // 2. 查Cuckoo
    cuckoo = route_cuckoos[route]
    kse = cuckoo.Lookup(key)
    
    if kse == NOT_FOUND {
        // 不在Cuckoo中，可能在bottom
        // 检查范围墓碑
        if IsCoveredByRangeTombstone(route, key) {
            return Deleted
        }
        
        // 扫描bottom
        return ScanBottom(route, key)
    }
    
    // 3. 在Cuckoo中，通过KSE定位
    sst_counts = ComputeSSTCounts(key)
    current_epoch = (ComputeEpoch(sst_counts) +
                     route_state[route].sink_epoch_bias) & (one_round - 1)
    location = Locate(kse, current_epoch, sst_counts)
    
    sst = vstorage.GetSST(location.partition, location.position)
    return ProbeSST(sst.file_number, key)
}

function ScanBottom(route: integer, key: string) -> LookupResult {
    bottom_ssts = vstorage.GetPartitionSSTs(route, bottom)
    
    for each sst in bottom_ssts {
        if key in [sst.smallest, sst.largest] {
            result = ProbeSST(sst.file_number, key)
            if result != NotFound {
                return result
            }
        }
    }
    
    return NotFound
}
```

**性能考虑：开销分析**

```
Sink操作的开销：
1. 读取Level L-1的SST
2. 读取Bottom的overlapping SST
3. Merge + Compact
4. 写新的Bottom SST
5. 删除Cuckoo条目
6. 在同一个MANIFEST VersionEdit中追加route delta

关键洞察：
  这些开销无论如何都要支付！
  
  不sink的情况（等到scatter）：
    Level L-1达到fanout → scatter到bottom
    → 相同的读、写、merge开销
    → 还要处理scatter逻辑
  
  提前sink的情况：
    Level L-1有少量SST → 直接sink
    → 相同的读、写、merge开销
    → 但开销更小（SST数量少）
    → 删除Cuckoo条目比更新KSE更轻量
```

**负载平滑优势**：

```
传统方案（等到fanout才scatter）：
  - 高负载时触发：Level L-1积压 >= fanout
  - 必须立即执行：阻塞写入
  - 开销集中：大量SST IO
  
提前sink方案（低负载时主动sink）：
  - 低负载时触发：系统空闲 + Level L-1有少量SST
  - 异步执行：不阻塞写入
  - 开销分散：SST数量少，单次开销小
  - 删除Cuckoo条目：比scatter的KSE更新更轻量
  
结果：
  ✓ 高负载时的compaction压力减轻
  ✓ 低负载时的资源利用率提高
  ✓ 写入延迟更加平滑
  ✓ Cuckoo维护更简单（删除而非更新）
```

**触发策略**：

```
伪代码：

// 后台线程定期检查
procedure BackgroundSinkScheduler() {
    while true {
        sleep(check_interval)  // 例如 5秒
        
        if not ShouldRunBackgroundSink() {
            continue
        }
        
        // 选择候选routes
        candidates = SelectSinkCandidates()
        
        for each route in candidates {
            if not ShouldRunBackgroundSink() {
                break  // 负载变高，停止sink
            }
            
            SinkToBottom(route)
        }
    }
}

function ShouldRunBackgroundSink() -> boolean {
    // 条件1：后台负载低
    if background_compaction_count > 0 {
        return false  // 有大型compaction任务在运行
    }
    
    // 条件2：写入压力低
    if memtable_flush_pending {
        return false  // 有pending的flush
    }
    
    // 条件3：CPU/IO空闲
    if cpu_usage > cpu_threshold or io_usage > io_threshold {
        return false
    }
    
    return true
}

function SelectSinkCandidates() -> list<integer> {
    candidates = empty list
    
    for each route from 0 to total_routes - 1 {
        count_L1 = vstorage.GetPartitionSSTCount(route, L-1)
        
        // 选择Level L-1有少量SST的route
        if count_L1 > 0 and count_L1 <= max_sink_sst_count {
            candidates.append(route)
        }
    }
    
    // 按Level L-1的SST数量排序（少的优先）
    sort(candidates, by=lambda r: vstorage.GetPartitionSSTCount(r, L-1))
    
    // 限制每轮sink的数量
    return candidates[0:max_sink_per_round]
}
```

**配置参数**：

```
max_sink_sst_count = fanout / 2 
min_sink_sst_count = 1
  Level L-1有多少个SST时才考虑sink

max_sink_routes_per_round = 4
  每轮探测最多sink多少个route
  避免一次性占用太多资源

cpu_threshold = 50%
io_threshold = 60%
  系统资源使用率阈值
  超过则停止新的后台sink

check_interval = 5秒
  检查间隔
  太短：检查开销大
  太长：响应不及时
```

**监控指标**：

```
需要记录：
- background_sink_count: 后台sink执行次数
- background_sink_keys_reencoded: 重新编码的key数量
- background_sink_duration: sink操作耗时

用于：
- 评估负载平滑效果
- 调整触发参数
- 发现异常（例如某些route从不sink）
```

**总结**：

```
Level L-1的自由Sink优化 = 负载平滑 + 总开销不变

核心优势：
1. 总开销不变：
   - 这些keys最终都要重新编码
   - 提前sink只是更新元数据，不需要SST IO
   - 比等到scatter更轻量

2. 负载平滑：
   - 低负载时：主动sink，利用空闲资源
   - 高负载时：减少compaction压力
   - 写入延迟更平滑

3. 触发条件清晰：
   - 后台负载低（无大型compaction）
   - 写入压力低（无pending flush）
   - CPU/IO空闲（低于阈值）
   - Level L-1 SST少

4. 实现简单：
   - 后台线程定期检查
   - 异步执行，不阻塞写入
   - 可配置、可监控
```

---

## 四个核心结构

### 1. Cuckoo Hash (per-route, 内存)

```
伪代码：
struct RouteCuckooHash {
    route_id: integer
    table: CuckooHashTable  // key → kse (uint16)
}
```

**用途**：
- O(1)查找key是否存在
- 返回key的KSE（永不改变）
- 提供authoritative miss
- 哈希冲突时插入失败，冲突的key进入Journal

### 2. Journal (per-route, 内存)

```
伪代码：
struct RouteJournal {
    route_id: integer
    entries: list of JournalEntry
}

struct JournalEntry {
    key: string
    kse: uint16
    type: ValueType  // Put/Delete
}
```

**用途**：
- Cuckoo hash冲突时的扩展表
- 只存储发生哈希冲突且后到的keys
- 这些keys不参与快速定位，直接fallback到全量扫描
- 查找时先查Journal（因为可能包含最新更新的冲突keys）

### 3. Range Tombstones (per-route, 内存)

```
伪代码：
struct RouteRangeTombstones {
    route_id: integer
    tombstones: list of RangeTombstone
}

struct RangeTombstone {
    start_key: string
    end_key: string
    kse: uint16
}
```

**用途**：处理DeleteRange操作

### 4. VersionStorageInfo (全局, 持久化)

```
伪代码：
class VersionStorageInfo {
    // 按partition组织的SST元数据
    files_by_partition: map<partition_id, list<FileMetaData>>
    
    function GetPartitionSSTCount(partition_id) -> integer
    function GetSST(partition_id, index) -> FileMetaData
}
```

**用途**：
- 存储所有SST的元数据（file number, key range等）
- 按partition索引，支持快速查询
- 持久化到MANIFEST

---

## 查找流程

```
伪代码：
function Lookup(key: string) -> LookupResult {
    // 1. key → route (按可比前缀)
    route = DetermineRouteByPrefix(key)
    
    // 2. 先查Journal (可能包含哈希冲突的最新keys)
    journal = route_journals[route]
    for entry in journal.entries {
        if entry.key == key {
            if entry.type == Deletion {
                return Deleted
            }
            kse = entry.kse
            // Journal中的key不参与快速定位，fallback到全量扫描
            return FallbackToFullScan(key)
        }
    }
    
    // 3. 查Cuckoo hash
    cuckoo = route_cuckoos[route]
    kse = cuckoo.Lookup(key)
    
    if kse == NOT_FOUND {
        // 检查范围墓碑
        if IsCoveredByRangeTombstone(route, key) {
            return Deleted
        }
        return NotFound  // Authoritative miss
    }
    
    // 4. 从VersionStorageInfo动态计算sst_counts
    hash_value = Hash(key)
    sst_counts = array of size L
    for level from 0 to L-1 {
        partition = GetPartition(key, level)
        sst_counts[level] = vstorage.GetPartitionSSTCount(partition)
    }
    
    // 5. 计算逻辑epoch；提前 sink 的物理计数变化由 route bias 抵消
    current_epoch = (ComputeEpoch(sst_counts) +
                     route_state[route].sink_epoch_bias) & (one_round - 1)
    
    // 6. 定位SST
    location = Locate(kse, current_epoch, sst_counts)
    
    // 7. 读取SST
    sst = vstorage.GetSST(location.partition, location.position)
    return ProbeSST(sst.file_number, key)
}
```

### ComputeEpoch

```
伪代码：
function ComputeEpoch(sst_counts: array of integer) -> uint16 {
    epoch = 0
    power = 1
    
    for i from 0 to length(sst_counts) - 1 {
        epoch += sst_counts[i] * power
        power *= fanout
    }
    
    return epoch & 0xFFFF  // 截断到16位
}
```

### Locate (基于Boundary)

```
伪代码：
struct KeyLocation {
    level: integer
    partition: integer
    position: integer  // SST在partition中的位置
    is_bottom: boolean
}

function Locate(kse: uint16, current_epoch: uint16,
                sst_counts: array of integer) -> KeyLocation {
    one_round = power(fanout, L)
    delta = (current_epoch - kse) & (one_round - 1)
    
    if delta == 0 {
        // 最新的key，在level 0的最后一个SST
        if sst_counts[0] > 0 {
            return KeyLocation{level=0, partition=partition, 
                              position=sst_counts[0]-1, is_bottom=false}
        }
        return KeyLocation{level=0, partition=partition, 
                          position=0, is_bottom=false}
    }
    
    // 计算累积边界
    cumulative = 0
    power = 1
    
    for level from 0 to L-1 {
        cumulative += sst_counts[level] * power
        
        if delta <= cumulative {
            // Key在level
            offset = cumulative - delta
            position = offset / power
            partition = GetPartition(key, level)
            
            return KeyLocation{level=level, partition=partition,
                              position=position, is_bottom=false}
        }
        
        power *= fanout
    }
    
    // 超出所有hash levels，在bottom
    return KeyLocation{level=L, partition=partition, 
                      position=0, is_bottom=true}
}
```

**原理**：
```
示例：sst_counts = [2, 5, 3], fanout=4, L=3

边界计算：
  D_0 = 2 * 4^0 = 2
  D_1 = 2 * 4^0 + 5 * 4^1 = 2 + 20 = 22
  D_2 = 2 * 4^0 + 5 * 4^1 + 3 * 4^2 = 2 + 20 + 48 = 70

查找 kse=50, current_epoch=70:
  delta = 70 - 50 = 20
  
  delta=20 <= D_0=2? NO
  delta=20 <= D_1=22? YES!
  
  level = 1
  offset = 22 - 20 = 2
  position = 2 / 4 = 0  (第0个SST)
```

---

## Flush流程

```
伪代码：
procedure OnFlush(memtable: Memtable) {
    // 1. 按route分组keys
    route_keys = map<route_id, list<KV>>
    for each kv in memtable {
        route = DetermineRouteByPrefix(kv.key)
        route_keys[route].append(kv)
    }
    
    // 2. 为每个route写SST
    for each (route, keys) in route_keys {
        if keys is empty { continue }
        
        // 2.1 计算当前epoch
        hash_value = Hash(keys[0].key)
        sst_counts = array of size L
        for level from 0 to L-1 {
            partition = GetPartition(keys[0].key, level)
            sst_counts[level] = vstorage.GetPartitionSSTCount(partition)
        }
        current_epoch = (ComputeEpoch(sst_counts) +
                         route_state[route].sink_epoch_bias) & (one_round - 1)
        
        // 2.2 写SST到Level 0
        sst = WriteSST(keys)
        partition = GetPartition(keys[0].key, 0)
        vstorage.AddSST(partition, sst.file_number, sst.smallest, sst.largest)
        
        // 2.3 更新Cuckoo/Journal
        cuckoo = route_cuckoos[route]
        journal = route_journals[route]
        
        for each kv in keys {
            success = cuckoo.Insert(kv.key, current_epoch)
            if not success {
                // Cuckoo哈希冲突，插入Journal
                journal.entries.append(JournalEntry{
                    key = kv.key,
                    kse = current_epoch,
                    type = kv.type
                })
            }
        }
        
        // 2.4 在flush的VersionEdit中追加route delta
        AppendRouteDeltaToVersionEdit(route, inserted_keys, current_epoch)
        
        // 2.5 检查是否触发compaction
        if sst_counts[0] + 1 >= fanout {
            TriggerCompaction(partition, level=0)
        }
    }
}
```

---

## Compaction流程

### Compaction类型

**Scatter Compaction（Level 0到L-2）**：
```
触发条件：某个partition的SST数 >= fanout

执行：
- 构建物理树（从触发partition递归向下）
- 收集所有节点的keys
- Scatter到子partitions
- KSE保持不变
```

**Sink Compaction（Level L-1到Bottom）**：
```
触发条件：
1. Level L-1的SST数 >= fanout（强制触发）
2. Level L-1的SST数 < fanout（可选的后台sink）

执行：
- 读取Level L-1的所有SST
- Merge到同一个bottom partition
- 从Cuckoo删除这些keys
- Bottom扫描查询
```

### 核心原则

**完全基于物理SST**：
- ✅ 只处理实际存在SST的partition
- ✅ Scatter触发条件：物理SST数量 >= fanout
- ✅ 物理树：自底向上递归扩展，只包含有SST的节点
- ❌ 无需虚拟树、虚拟占位符、空闭包处理

### Scatter Compaction触发条件

```
伪代码：
// Flush完成后，检查刚写入的partition
procedure AfterFlush(partition: integer, level: integer) {
    sst_count = vstorage.GetPartitionSSTCount(partition, level)
    
    if level < L-1 and sst_count >= fanout {
        TriggerScatterCompaction(partition, level)
    }
    
    if level == L-1 and sst_count >= fanout {
        TriggerSinkCompaction(route)
    }
}
```

**触发时机**：
- Flush后，Level 0到L-2某个partition达到fanout个SST → Scatter
- Flush后，Level L-1某个route达到fanout个SST → Sink
- Scatter完成后，子partition达到fanout → 触发连锁Scatter
- Bottom层允许无限积压，永不触发

### Scatter Compaction的物理树扩展

**定义**：
```
伪代码：
struct PhysicalNode {
    partition: integer
    level: integer
    input_ssts: list<FileMetaData>  // 该partition的所有物理SST
    children: list<PhysicalNode>    // 会触发连锁反应的子节点
    is_leaf: boolean                // 叶子=输出目标
}
```

**扩展算法**：
```
伪代码：
function BuildPhysicalTree(partition: integer, level: integer,
                          ancestor_ssts: list<FileMetaData>) -> PhysicalNode {
    node = new PhysicalNode
    node.partition = partition
    node.level = level
    
    // 读取该partition的所有物理SST
    node.input_ssts = vstorage.GetPartitionSSTs(partition, level)
    
    // 情况1：下一层是bottom
    if level == bottom_level - 1 {
        // Scatter到Level L-1，作为叶子
        node.is_leaf = true
        node.children = empty
        return node
    }
    
    // 情况2：检查每个子partition是否有keys会输出到它
    node.children = empty
    
    // 合并当前节点的SST和祖先SST，形成总的输入
    all_inputs = ancestor_ssts + node.input_ssts
    
    for i from 0 to fanout - 1 {
        child_partition = partition * fanout + i
        
        // 检查所有输入SST中，是否存在至少一个key会落入child_partition
        if AnyKeyBelongsToPartition(all_inputs, child_partition, level + 1) {
            // 会产生输出到这个子partition，加入树
            child_node = BuildPhysicalTree(child_partition, level + 1, all_inputs)
            node.children.append(child_node)
        }
    }
    
    // 如果没有任何子节点，当前节点就是叶子
    node.is_leaf = (node.children is empty)
    
    return node
}

// 初始调用
root = BuildPhysicalTree(trigger_partition, trigger_level, empty_list)
```
root = BuildPhysicalTree(trigger_partition, trigger_level, empty_list)
```

**AnyKeyBelongsToPartition（关键）**：
```
伪代码：
function AnyKeyBelongsToPartition(ssts: list<FileMetaData>,
                                 partition: integer,
                                 level: integer) -> boolean {
    // 检查这些SST中是否存在至少一个key属于目标partition
    
    if mode == kHash {
        // Hash模式：必须扫描keys才能确定
        // 简化：只要SST非空就认为可能有key属于该partition
        return ssts is not empty
    } else {
        // Ordered模式：通过key range判断
        for each sst in ssts {
            smallest_route = DetermineRouteByPrefix(sst.smallest_key)
            largest_route = DetermineRouteByPrefix(sst.largest_key)
            
            if RouteRangeOverlapsPartition(smallest_route, largest_route,
                                          partition, level) {
                return true
            }
        }
        return false
    }
}
```

**物理树的形态**：
```
示例：F=4, Level 2某个partition触发

假设 Level 2 partition=5 有4个SST（触发点）
这些SST包含的keys分布在route 20, 22, 23

构建过程：
1. 根节点：partition=5, level=2, input_ssts=[4个SST]
   
2. 遍历4个子partition (20, 21, 22, 23)：
   - partition 20: 祖先SST中有key属于它 → 加入树
   - partition 21: 祖先SST中没有key属于它 → 不加入
   - partition 22: 祖先SST中有key属于它 → 加入树
   - partition 23: 祖先SST中有key属于它 → 加入树

3. 递归检查partition 20（假设level 3是bottom）：
   - level 3是bottom，partition 20是叶子
   - 需要和bottom现有的SST做overlap merge

4. 递归检查partition 22（level 3是bottom）：
   - 同样是叶子，需要bottom merge

5. 递归检查partition 23（level 3是bottom）：
   - 同样是叶子，需要bottom merge

最终物理树：
       [P=5, L=2]  ← 触发点：4个SST
       /    |    \
  [P=20] [P=22] [P=23]  ← 3个叶子（bottom）
  
物理树只包含这4个节点。partition 21没有keys，不在树中。
```

### 执行流程

```
伪代码：
procedure ExecuteCompaction(root: PhysicalNode) {
    // 阶段1：收集所有节点的keys（包括叶子和非叶子）
    all_keys = empty list
    CollectAllKeys(root, all_keys)
    
    // 阶段2：全局merge + compaction
    sorted_keys = Sort(all_keys)
    merged = MergeAndCompact(sorted_keys)  // 处理覆盖、删除
    
    // 阶段3：收集所有叶子节点
    leaves = empty list
    CollectLeaves(root, leaves)
    
    // 阶段4：分发到叶子partitions
    leaf_data = map<PhysicalNode, list<KV>>
    
    for each kv in merged {
        target_leaf = FindTargetLeaf(kv.key, leaves)
        leaf_data[target_leaf].append(kv)
    }
    
    // 阶段5：为每个叶子写新SST
    for each (leaf, keys) in leaf_data {
        if keys is empty { continue }
        
        if leaf.level == bottom_level {
            // Bottom层：需要和现有SST做overlap merge
            existing_ssts = vstorage.GetPartitionSSTs(leaf.partition, bottom_level)
            
            // 读取overlapping的bottom SST
            overlapping_keys = empty list
            for each sst in existing_ssts {
                if SSTOverlapsKeys(sst, keys) {
                    overlapping_keys.append(ReadAllKeys(sst.file_number))
                    MarkForDeletion(sst)
                }
            }
            
            // Merge新keys和overlapping的旧keys
            all_bottom_keys = keys + overlapping_keys
            sorted_bottom = Sort(all_bottom_keys)
            final_keys = MergeAndCompact(sorted_bottom)
            
            // 写新的bottom SST
            new_sst = WriteSST(final_keys)
            vstorage.AddSST(leaf.partition, bottom_level, new_sst)
        } else {
            // 非bottom层：直接写SST
            new_sst = WriteSST(keys)
            vstorage.AddSST(leaf.partition, leaf.level, new_sst)
            
            // 检查是否触发新的compaction
            new_count = vstorage.GetPartitionSSTCount(leaf.partition, leaf.level)
            if new_count >= fanout {
                TriggerCompaction(leaf.partition, leaf.level)
            }
        }
    }
    
    // 阶段6：删除所有非叶子节点的输入SST
    DeleteNonLeafSSTs(root)
    
    // 阶段7：删除被overlap merge的bottom SST
    DeleteMarkedSSTs()
}

procedure CollectAllKeys(node: PhysicalNode, all_keys: list<KV>) {
    // 读取该节点的所有SST
    for each sst in node.input_ssts {
        keys = ReadAllKeys(sst.file_number)
        all_keys.append(keys)
    }
    
    // 递归处理子节点
    for each child in node.children {
        CollectAllKeys(child, all_keys)
    }
}

procedure CollectLeaves(node: PhysicalNode, leaves: list<PhysicalNode>) {
    if node.is_leaf {
        leaves.append(node)
    } else {
        for each child in node.children {
            CollectLeaves(child, leaves)
        }
    }
}

function FindTargetLeaf(key: string, leaves: list<PhysicalNode>) -> PhysicalNode {
    route = DetermineRouteByPrefix(key)
    
    for each leaf in leaves {
        if KeyBelongsToPartition(key, leaf.partition, leaf.level) {
            return leaf
        }
    }
    
    // 不应该到这里
    assert false
}
```
```

### 虚拟树？完全不需要！

**旧设计的问题**：
```
虚拟树 = 所有理论上应该处理的partition，即使没有SST
例如：F=4, Level 2 partition=5触发
  虚拟树包含：partition 5的全部16个子partition (20-35)
  
问题：
- 需要维护16个虚拟Bundle（即使没有数据）
- 需要处理空闭包
- 需要epoch水位线
- 元数据访问放大严重
```

**新设计**：
```
物理树 = 只包含有keys会输出到的partition

例如：同样场景
  假设partition 5的SST只包含route 20, 22, 23的keys
  
  物理树构建：
  - 遍历4个子partition (20, 21, 22, 23)
  - partition 20: 祖先中有key属于它 → 加入树
  - partition 21: 祖先中无key属于它 → 不加入
  - partition 22: 祖先中有key属于它 → 加入树
  - partition 23: 祖先中有key属于它 → 加入树
  
  最终只包含：partition 20, 22, 23（3个节点）
  
优势：
- 零虚拟元数据
- 不处理空partition
- 不需要epoch水位线
- 只包含真正会产生输出的partition
```

**空partition如何处理**：
```
完全不处理！

如果某个partition从来没收到过keys：
- VersionStorageInfo中该partition的SST列表为空
- GetPartitionSSTCount返回0
- 查询时sst_counts[level]=0，计算epoch时该层贡献为0
- Scatter构建物理树时，该partition不会出现

无需任何特殊逻辑！
```

### Scatter Compaction的关键不变量

**KSE永不改变**：
```
Scatter compaction前后，每个key的KSE保持不变：
  - Level i: 删除f个SST → n_i -= f
  - Level i+1: 添加1个SST → n_{i+1} += 1
  
  ΔE = -f * f^i + 1 * f^{i+1} = 0
  
因此：
- Flush时写入Cuckoo：key → kse
- Scatter compaction完全不更新Cuckoo
- 查询时通过kse和当前sst_counts定位

注意：物理树的构建和执行完全不影响KSE的不变性
```

**只更新VersionStorageInfo**：
```
Scatter compaction的唯一元数据操作：
1. 从MANIFEST删除非叶子SST的元数据
2. 向MANIFEST添加叶子SST的元数据

Cuckoo、Journal、Range Tombstones完全不变！
```

---

## Sink Compaction流程

Sink compaction专门处理Level L-1到Bottom的下沉操作。

### Sink Compaction触发

**强制触发**：
```
当Level L-1的SST数 >= fanout时强制触发sink
```

**可选的后台Sink**：
```
当Level L-1的SST数 < fanout时，可以选择性地后台sink
- 在低负载时主动清理Level L-1
- 利用空闲资源
- 负载平滑
```

### Sink Compaction执行

```
伪代码：

procedure ExecuteSinkCompaction(route: integer) {
    // 1. 读取Level L-1的所有SST（全量sink）
    L1_ssts = vstorage.GetPartitionSSTs(route, L-1)
    if L1_ssts is empty { return }
    
    L1_keys = ReadAllSSTs(L1_ssts)
    
    // 2. 读取Bottom的overlapping SST
    bottom_ssts = vstorage.GetPartitionSSTs(route, bottom)
    overlapping_ssts, overlapping_keys = FindOverlapping(bottom_ssts, L1_keys)
    
    // 3. Merge
    all_keys = L1_keys + overlapping_keys
    sorted = Sort(all_keys)
    merged = MergeAndCompact(sorted)
    
    // 4. 写新的Bottom SST
    new_ssts = WriteSSTs(merged)
    
    // 5. 更新VersionStorageInfo
    vstorage.RemoveSSTs(L1_ssts + overlapping_ssts)
    vstorage.AddSSTs(route, bottom, new_ssts)
    
    // 6. 从Cuckoo和Journal中删除所有被sink的keys
    RemoveFromIndex(route, L1_keys)
}

procedure RemoveFromIndex(route: integer, keys: list<KV>) {
    cuckoo = route_cuckoos[route]
    journal = route_journals[route]
    
    // 从Cuckoo中删除
    for each kv in keys {
        cuckoo.Delete(kv.key)
    }
    
    // 从Journal中删除
    new_journal_entries = empty list
    for each entry in journal.entries {
        if entry.key not in keys {
            new_journal_entries.append(entry)
        }
    }
    journal.entries = new_journal_entries
    
    // 在sink的VersionEdit中追加route delta
    AppendRouteDeltaToVersionEdit(route, deleted_keys, sink_epoch_bias)
}
```

### Sink Compaction的正确性

**全量sink Level L-1最简单**：

```
全量sink后：
  Level L-1: 所有SST都被删除，变为空
  sst_counts[L-1] = 0
  
  浅层（Level 0到L-2）：
    完全不受影响
    这些层的keys的KSE不需要任何调整
    查询这些keys时：
      - Cuckoo中找到KSE
      - 使用新的sst_counts[L-1]=0计算epoch
      - 正确定位
  
  被sink的keys：
    从Cuckoo中删除
    查询时扫描bottom
    
无需调整任何KSE！
```

**正确性验证**：

```
假设：
  Level 0有2个SST，keys: A, B
  Level L-1有3个SST，keys: X, Y, Z
  
Sink前：
  sst_counts = [2, 0, ..., 3]
  epoch = 2*f^0 + 3*f^{L-1}
  
  Key A的KSE基于某个旧epoch_A
  delta_A = epoch - kse_A
  → 正确定位到Level 0

Sink后：
  sst_counts = [2, 0, ..., 0]
  new_epoch = 2*f^0 + 0*f^{L-1}
  
  Key A的KSE仍然是kse_A（未改变）
  delta_A = new_epoch - kse_A
  → 仍然正确定位到Level 0
  
  为什么正确？
    Key A在Level 0，其位置只依赖：
      - sst_counts[0] = 2（未变）
      - 其他更浅层的sst_counts（未变）
    Level L-1的变化不影响Level 0的定位！

正确！
```

### Sink Compaction的元数据更新

```
Sink compaction的元数据操作：
1. 从MANIFEST删除Level L-1 SST的元数据
2. 从MANIFEST删除被overlap的Bottom SST元数据
3. 向MANIFEST添加新的Bottom SST元数据
4. 从Cuckoo删除被sink的keys
5. 从Journal删除被sink的keys
6. 在同一个MANIFEST VersionEdit中持久化route delta

注意：Scatter只更新VersionStorageInfo，Sink还要更新Cuckoo/Journal
```

---

## 持久化机制

### MANIFEST

```
所有Epoch状态仅持久化到MANIFEST：
- 所有SST的元数据（file_number, key_range, partition等）
- 物理SST与逻辑空槽组成的partition FIFO
- 每个route的最新key→KSE、Range Tombstone和sink_epoch_bias
- flush/sink只追加本次最小route delta
- MANIFEST rollover生成压缩状态快照并丢弃旧delta历史

恢复时：
1. 从MANIFEST压缩快照恢复VersionStorageInfo和所有route状态
2. 回放快照之后的增量记录
3. 从route最新key→KSE确定性重建Cuckoo + Journal
4. 查询时动态计算sst_counts和epoch
```

---

## 空数据处理

**无需任何特殊处理**：

```
伪代码示例：

// 空route的表现
if route_cuckoos[route].IsEmpty() {
    // 任何查询都返回NotFound
}

// 空partition的表现
sst_count = vstorage.GetPartitionSSTCount(partition)
if sst_count == 0 {
    // sst_counts[level] = 0
    // 计算epoch时该level贡献为0
}

// 空compaction
if all input SSTs are empty {
    // 什么都不做，不产生新SST
    // Cuckoo不变，VersionStorageInfo不变
}
```

**完全不需要**：
- ❌ Epoch水位线
- ❌ 虚拟占位符
- ❌ Empty closure处理

---

## 完整示例

```
F=4, L=3

当前状态：
  Partition 2 at Level 0: 2个SST
  Partition 9 at Level 1: 5个SST (超过f=4，积压)
  Partition 37 at Level 2: 3个SST

查找 key="foo", route=37:
  1. Cuckoo[37].Lookup("foo") → kse = 50
  
  2. 计算sst_counts：
     sst_counts[0] = 2  (partition 2)
     sst_counts[1] = 5  (partition 9)
     sst_counts[2] = 3  (partition 37)
  
  3. 计算epoch：
     current_epoch = 2*4^0 + 5*4^1 + 3*4^2
                   = 2 + 20 + 48
                   = 70
  
  4. 计算delta：
     delta = (70 - 50) % 64 = 20
  
  5. 定位：
     cumulative = 0
     
     Level 0: cumulative += 2*1 = 2
              delta=20 > 2, continue
     
     Level 1: cumulative += 5*4 = 22
              delta=20 <= 22, found!
              offset = 22 - 20 = 2
              position = 2 / 4 = 0
     
  6. 返回：{level=1, partition=9, position=0}
  
  7. 读取：vstorage.GetSST(partition=9, position=0)
```

---

## 总结

### 极简架构

**4个内存结构**：
1. Cuckoo Hash (per-route) - key → kse
2. Journal (per-route) - Cuckoo溢出
3. Range Tombstones (per-route) - DeleteRange
4. VersionStorageInfo (全局) - partition → SST元数据

**1个持久化机制**：
- MANIFEST - 原子持久化VersionStorageInfo、逻辑槽位和route状态

### 核心优势

1. **极简结构**：只有4个核心组件，无复杂抽象
2. **KSE永不变**：Scatter compaction保持KSE不变
3. **数学定位**：通过公式直接计算SST位置
4. **无虚拟元数据**：不维护任何空占位符
5. **物理树compaction**：只处理有keys的partition
6. **动态计算**：查询时从VersionStorageInfo动态计算sst_counts
7. **空数据自然**：空route/partition无需特殊处理
8. **Level L-1优化**：可自由sink到bottom，不影响KSE定位

### Compaction完整流程

**触发**：
```
partition的SST数 >= fanout → 触发scatter compaction
Bottom层永不触发（允许无限积压）
Level L-1可选择性sink到bottom（通过重新编码保持KSE正确）
```

**构建物理树**：
```
从触发partition开始递归：
1. 检查祖先SST中是否有key属于子partition
2. 有key → 加入树，继续递归
3. 无key → 不加入树
4. 到达bottom → 标记为叶子
```

**执行**：
```
1. 收集所有节点的keys
2. 全局merge + compact
3. 分发到叶子partitions
4. Bottom叶子：overlap merge现有SST
5. 非bottom叶子：直接写SST，检查连锁
6. 删除所有非叶子SST
```

**关键不变量**：
```
- Scatter compaction：KSE永不改变（ΔE=0）
- Sink compaction：通过重新编码受影响的keys保持KSE正确
- 只更新VersionStorageInfo
- Cuckoo、Journal在scatter时不变，在sink时更新
```

### 空间开销

```
假设 fanout=8, L=6, 32768 routes:

Per-route内存：
- Cuckoo Hash: 动态（只包含实际keys）
- Journal: 通常很小（<1KB）
- Range Tombstones: 通常很小
- 总计：~几MB到几十MB（取决于key数量）

持久化：
- MANIFEST: 压缩状态快照 + 快照后的增量
```

### Level L-1 Sink策略

**核心规则**：

```
Level L-1的SST数量决定行为：

1. SST数 < fanout：
   ✓ 允许后台异步sink
   ✓ 在低负载时主动清理Level L-1
   ✓ 通过重新编码保持KSE正确
   
2. SST数 >= fanout：
   ✓ 无需特判
   ✓ 大的Compaction调度器会自动触发scatter
   ✓ 正常的scatter compaction逻辑处理
```

**为什么只在 < fanout时后台sink**：

```
< fanout时：
  - 不会触发强制的sink compaction
  - Level L-1可能长期积压少量SST
  - 适合后台异步sink：
    * 删除Cuckoo条目开销小（SST数量少）
    * 利用低负载时的空闲资源
    * 及时清理Level L-1

>= fanout时：
  - 已经触发了强制的sink compaction
  - Compaction调度器会自动处理
  - 无需后台sink：
    * 强制sink已经会处理这些keys
    * 避免与强制sink竞争
    * 由统一的Compaction逻辑管理
```

**后台Sink触发条件**：

```
伪代码：

function ShouldRunBackgroundSink() -> boolean {
    // 条件1：后台负载低
    if background_compaction_count > 0 {
        return false  // 有大型compaction任务在运行
    }
    
    // 条件2：写入压力低
    if memtable_flush_pending {
        return false  // 有pending的flush
    }
    
    // 条件3：CPU/IO空闲
    if cpu_usage > cpu_threshold or io_usage > io_threshold {
        return false
    }
    
    return true
}

function SelectSinkCandidates() -> list<integer> {
    candidates = empty list
    
    for each route from 0 to total_routes - 1 {
        count_L1 = vstorage.GetPartitionSSTCount(route, L-1)
        
        // 只选择 SST数 < fanout 的route
        if count_L1 > 0 and count_L1 < fanout {
            candidates.append(route)
        }
    }
    
    // 按Level L-1的SST数量排序（少的优先，删除Cuckoo条目开销小）
    sort(candidates, by=lambda r: vstorage.GetPartitionSSTCount(r, L-1))
    
    // 限制每轮sink的数量
    return candidates[0:max_sink_per_round]
}
```

**配置建议**：

```
max_sink_per_round = 10
  每轮最多sink多少个route
  避免一次性占用太多资源

cpu_threshold = 50%
io_threshold = 60%
  系统资源使用率阈值
  超过则停止后台sink

check_interval = 5秒
  检查间隔
  平衡检查开销和响应及时性
```

**优势总结**：

```
1. 规则简单清晰：
   < fanout → 可以后台sink
   >= fanout → 由强制sink处理
   
2. 避免冲突：
   后台sink和强制sink不会竞争同一个route
   
3. 负载平滑：
   低负载时主动清理Level L-1
   高负载时由强制sink处理
   
4. 开销分析：
   Sink操作包含SST IO和Cuckoo删除
   无论何时sink，这些开销最终都要支付
   提前sink在低负载时分散开销，更平滑
```

---

## 总结

### 极简架构

**4个内存结构**：
1. Cuckoo Hash (per-route) - key → kse，只维护非底层keys
2. Journal (per-route) - Cuckoo哈希冲突扩展
3. Range Tombstones (per-route) - DeleteRange
4. VersionStorageInfo (全局) - partition → SST元数据

**1个持久化机制**：
- MANIFEST - 原子持久化VersionStorageInfo、逻辑槽位和route状态

### 核心优势

1. **极简结构**：只有4个核心组件，无复杂抽象
2. **两种Compaction**：
   - Scatter（Level 0到L-2）：KSE不变
   - Sink（Level L-1到Bottom）：从Cuckoo删除
3. **数学定位**：通过KSE公式直接计算SST位置
4. **无虚拟元数据**：不维护任何空占位符
5. **物理树compaction**：只处理有keys的partition
6. **动态计算**：查询时从VersionStorageInfo动态计算sst_counts
7. **空数据自然**：空route/partition无需特殊处理
8. **Level L-1优化**：可后台sink，负载平滑

### Compaction完整流程

**Scatter Compaction（Level 0到L-2）**：
```
触发：partition的SST数 >= fanout
执行：
1. 构建物理树（递归向下，只包含有keys的partition）
2. 收集所有节点keys，全局merge
3. Scatter到子partitions
4. KSE保持不变，只更新VersionStorageInfo
```

**Sink Compaction（Level L-1到Bottom）**：
```
强制触发：Level L-1的SST数 >= fanout
后台触发：Level L-1的SST数 < fanout（低负载时）

执行：
1. 读取Level L-1所有SST
2. Merge到同一个bottom partition（overlap merge）
3. 从Cuckoo/Journal删除被sink的keys
4. 在同一个VersionEdit中更新VersionStorageInfo和route delta
```

**关键区别**：
```
Scatter：
- KSE不变
- 只更新VersionStorageInfo
- Cuckoo/Journal不变

Sink：
- 从Cuckoo/Journal删除keys
- 在同一个VersionEdit中更新VersionStorageInfo和route delta
- 浅层keys的KSE不受影响
```

### 空间开销

```
假设 fanout=8, L=6, 256K routes:

Per-route内存：
- Cuckoo Hash: 动态（只包含非底层keys）
- Journal: 通常很小（<1KB）
- Range Tombstones: 通常很小
- 总计：~几MB到几十MB（取决于key数量）

持久化：
- MANIFEST: 压缩状态快照 + 快照后的增量
```

---

**文档版本**: v5.0 - Scatter和Sink两种独立的Compaction  
**日期**: 2026-09-01  
**核心**: 完全基于物理SST，Scatter保持KSE不变，Sink从Cuckoo删除

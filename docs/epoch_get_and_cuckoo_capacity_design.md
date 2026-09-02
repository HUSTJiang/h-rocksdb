# Epoch Get 与 Route Cuckoo 容量/信任管理最终方案

## 1. 文档定位

本文是 Epoch Get、route Cuckoo、全局容量控制和 Manifest 重建的唯一设计规范。若旧文档、旧代码注释或历史实验与本文冲突，以本文为准。

本文解决：

1. Get 如何在 Cuckoo 完整、局部不可信或整体不可信时始终返回最新正确结果；
2. 所有 route 如何共享一个以 Cuckoo entry capacity 计量的总容量；
3. 插入失败、局部损坏、驱逐、扩容和重建如何组成无歧义的状态机；
4. flush、scatter、sink、Version、EpochSnapshot 和 Manifest 如何原子发布；
5. 如何在不引入 `.eslab` 的前提下支持全量恢复和单 route 重建。

明确不在本文范围内：

- 不考虑两个不同 full key 的 128-bit hash 完全碰撞；
- 不实现磁盘二级 Cuckoo cache；
- 不保留 `.eslab` 格式、读取、写入或兼容逻辑；
- 不把 Compaction 调度、逻辑槽位和物理 SST 树的完整设计重复到本文。

16-bit fingerprint 碰撞属于正常情况，必须由 full-key SST probe 和 route-local fallback 保证正确性。

---

## 2. 核心数据模型

### 2.1 每 route 一个 Cuckoo

每个 route 独立维护一个 4-slot、双桶探测 Cuckoo table。普通 entry 的有效载荷固定为：

```text
fingerprint/tag : 16 bit
KSE             : 16 bit
------------------------
payload total   : 32 bit = 4 B/key
```

4 B/key 是正常 entry 的理论 payload 上限。bucket occupancy、dirty bucket bitset、route header、结构共享节点和 allocator 对齐属于非 per-key 或装载率开销，必须单独统计，不能伪装进 payload。

KSE 与查询所在 EpochSnapshot 的 global epoch、route FIFO/direct locator 共同定位唯一非底层 SST。Cuckoo 不保存 file number，不保存 key 的历史版本链，也不遍历 layer。

### 2.2 不可变读视图

一个可供 Get 使用的 EpochSnapshot 至少包含：

```text
global epoch
route state directory
每个 route 的 Cuckoo generation/state
每个 route 的 dirty bucket bitset
KSE -> physical SST direct locator 所需的 route/FIFO 元数据
logical occupancy/empty-slot 元数据
ordered bottom range index
range tombstone 查询所需元数据
```

EpochSnapshot 必须绑定到同一个 SuperVersion，并与该 SuperVersion 的 Version 一起发布。Get 只能使用自己已经 pin 住的 SuperVersion 中的 EpochSnapshot，禁止再单独读取一个全局最新 EpochSnapshot。

### 2.3 Manifest 是唯一持久化真相

Manifest 持久化恢复 route Cuckoo 所需的：

- flush/sink key delta 与 KSE；
- route/FIFO/direct locator delta；
- logical occupancy delta；
- route generation 和必要的 epoch 元数据；
- Manifest rollover 时的压缩 route 快照。

压缩 route 快照保存规范化的 live non-bottom key identity、最新 KSE 和重建所需元数据，不保存 Cuckoo bucket 的内存布局。即使运行时 Cuckoo 已经局部或整体不可信，Manifest 快照仍必须是可独立校验、可重建的真相。

`.eslab` 被彻底删除。内存 Cuckoo 可以随时丢弃，并从 Manifest 中按 route 重建。

---

## 3. 必须始终成立的不变量

### 3.1 读视图一致性

```text
Version、EpochSnapshot、Cuckoo trust、KSE locator
必须属于同一个 SuperVersion publication。
```

任何 Get 都不能组合旧 Version 与新 EpochSnapshot，或新 Version 与旧 EpochSnapshot。

### 3.2 authoritative miss 不变量

只有在查询涉及的两个 Cuckoo bucket 均可信时，Cuckoo miss 才能证明：

```text
同一读视图中，该 route 的全部非底层 SST 均不存在该 key 的最新版本。
```

此时只允许定位并探测 0 或 1 个 ordered bottom SST；结果必须 terminal，不得 fallback。

### 3.3 不可信不产生假阴性

Cuckoo 不完整或损坏本身可以发生，但不可信数据绝不能参与 authoritative miss：

```text
可信 bucket       -> hit/miss 均可用于快速路径
不可信 bucket     -> route-local fallback
整个 route 不可信 -> route-local fallback
```

### 3.4 logical empty slot 不可探测

logical slot 用于保持 epoch/KSE 的相对位置。`file_number == 0` 或 occupancy 为 empty 的 slot 不能传入 TableCache，也不能终止 fallback。

### 3.5 发布前构造，发布后不可变

Cuckoo table、dirty bitset、locator 和 route state 一经发布即不可变。写端只构造最小增量所需的新节点/页，并通过一次 SuperVersion publication 使其生效；旧对象由现有读视图生命周期延迟回收。

### 3.6 容量守恒

任意时刻均满足：

```text
AccountedCapacity
  = ResidentCapacity
  + BuildReservation
  + RetiredCapacity
  <= Q
```

容量单位始终是 table 可承载的逻辑 entry 数，不是当前 key 数、bucket 数、内存字节或文件大小。

---

## 4. 当前已暴露的 Get 问题

### 4.1 Version/EpochSnapshot 分裂

旧实现 pin 住 `SuperVersion*` 后仍读取独立的全局 EpochSnapshot。并发 sink 可以产生：

```text
Cuckoo/KSE/locator -> file 20
Version            -> file 21
LookupFile(20)     -> NotFound
```

route fallback 若仍使用旧 EpochSnapshot，同样看不到 file 21，因此不能修复该错误。

### 4.2 stale flush candidate 覆盖 sink

旧 flush 可以基于旧 snapshot 提前构造完整 candidate；sink 发布后，flush 又发布该 candidate，从而恢复已经被 sink 删除的 key、KSE、FIFO 和 locator。

最终设计禁止发布预先复制的完整 candidate。flush/sink 只产生 raw delta，并在唯一 publication 临界区内基于当时最新状态 finalize。

### 4.3 fallback 探测 logical zero slot

旧 fallback 直接遍历 partition files，可能先探测逻辑空槽位并错误终止。最终 fallback 必须显式跳过 empty occupancy 和 `file_number == 0`。

### 4.4 direct probe 与 fallback probe 语义不一致

两条路径必须复用同一个 SST probe primitive，并区分：

- `Found` 或 `Deleted`：terminal；
- 正常 full-key miss：direct hit 转 fallback，fallback 继续下一个 SST；
- 真实 I/O error 或 corruption：返回错误；
- locator 不属于当前 Version：视图不变量被破坏，返回 corruption/diagnostic，不能伪装成 NotFound。

---

## 5. Get 最终状态机

### 5.1 查询入口

latest Get 的顺序为：

```text
1. mutable memtable
2. immutable memtable
3. 从同一个 pinned SuperVersion 取得 Version + EpochSnapshot
4. 计算 route、hash、tag、b1、b2
5. 查询同一 EpochSnapshot 中的 route range-tombstone index
6. 按 route Cuckoo 状态选择快速路径或 route-local fallback
```

非 latest snapshot、ReadCallback 语义无法由 Epoch 索引表示或 Epoch 模式关闭时，使用 RocksDB 标准读取路径。

range-tombstone index 必须能在内存中给出该 key 的最新 covering tombstone sequence，并与 point result 的 sequence 按 RocksDB 可见性规则比较。若该 index 对当前 route 不可信，禁止只执行 point direct hit/miss，必须进入同时检查 point 和 range tombstone 的 route-local fallback。由其他 SST 中更新的 range tombstone 覆盖 point 时，不能仅凭 point SST 返回旧值。

### 5.2 唯一状态矩阵

| Route 状态 | 查询桶 | Cuckoo 结果 | 行为 |
|---|---|---|---|
| `Available` | 必然可信 | hit | direct locator，探测一个非底层 SST；full-key miss 才 fallback |
| `Available` | 必然可信 | miss | authoritative miss，探测 0/1 bottom SST 后 terminal |
| `PartiallyUntrusted` | `b1`、`b2` 都 clean | hit | 与 `Available hit` 相同 |
| `PartiallyUntrusted` | `b1`、`b2` 都 clean | miss | 与 `Available miss` 相同 |
| `PartiallyUntrusted` | 任一 bucket dirty | 不读取 Cuckoo 结论 | route-local fallback |
| `Untrusted` | 不适用 | 不读取 Cuckoo | route-local fallback |

### 5.3 trusted hit

```text
Cuckoo lookup once
  -> KSE
  -> epoch/FIFO direct decode
  -> physical locator
  -> LookupFile(one SST)
```

`Found` 和 `Deleted` 立即 terminal。由于 16-bit tag 允许不同 full key 成为同一候选，单 SST 的正常 full-key miss 必须进入 route-local fallback；这不是常规路径，也不允许把该候选 miss 错误解释为 authoritative miss。

fallback 必须记录并跳过刚刚 direct-probe 过的同一 SST identity，避免碰撞路径重复探测。

### 5.4 authoritative miss

```text
trusted Cuckoo miss
  -> 跳过全部非底层 SST
  -> ordered bottom range index 定位 0 或 1 个 SST
  -> 无候选：NotFound
  -> 有候选：LookupFile(one bottom SST)
  -> 无论 Found、Deleted 或正常 miss，均 terminal
```

bottom SST 必须按 route 内 key range 有序且不重叠。候选数为 0/1 时直接判断；需要在多个 range 中选择时使用二分，不得线性扫描。

### 5.5 route-local fallback

fallback 只允许探测该 key 唯一 route 路径上的分区：

```text
非底层：按新到旧
  -> 跳过 logical empty slot
  -> 对每个物理 SST 执行统一 probe
  -> 第一个 Found/Deleted terminal

bottom：通过 ordered range index 定位至多一个 SST
  -> probe 后 terminal
```

fallback 必须把 route range tombstone 与 point version 按 sequence 一起归并，返回最新可见的 value/deletion；不能把“找到 point”无条件当作 terminal。

普通 latest Get 不允许退化为全局 L0 scan、跨 route scan 或完整 Version scan。若 route 元数据本身无法提供完备 fallback，整个 EpochSnapshot 不可发布为可读状态。

### 5.6 读侧性能约束

- Get 热路径无业务互斥锁；
- immutable snapshot 的读取不修改共享结构；
- 不为 trusted hit/miss 构造候选 vector；
- 不扫描 layer，不解析 Registry，不复制 route 元数据；
- 热度和统计使用线程本地采样，不能在每次 Get 上引入共享锁或强制共享原子竞争；
- 只有 tag/full-key 冲突、dirty bucket 或 `Untrusted` 才构造 fallback 状态。

---

## 6. Route Cuckoo 的三个状态

### 6.1 状态定义

系统只有三个对读侧可见的状态：

```text
Available
PartiallyUntrusted
Untrusted
```

`Evicted`、`Rebuilding`、`Corrupt`、`EmptyTrusted` 不存在。驱逐和重建是动作；`rebuild_inflight`、failure reason、generation、retire token 是元数据，不是状态。

#### Available

- Cuckoo 覆盖该 route 的全部非底层最新 key；
- dirty bucket bitset 全零；
- hit 和 miss 均可用于快速路径。

#### PartiallyUntrusted

- 损坏被严格限制在 dirty bucket bitset 标出的 bucket；
- 查询的两个候选 bucket 均 clean 时，hit/miss 仍可信；
- 任一候选 bucket dirty 时走 fallback；
- dirty bit 只能由一次完整 Manifest 重建清除。

#### Untrusted

- route state 中 `cuckoo == nullptr`；
- 所有查询走 route-local fallback；
- 它同时表示已驱逐、无法局部界定的损坏以及等待重建的状态。

### 6.2 bucket 级标脏规则

查询和插入的候选桶为：

```text
b1 = FirstBucket(hash.low64)
b2 = AlternateBucket(b1, tag)
```

发生可归因的插入失败时，必须同时标记待插入 key 的 `b1` 和 `b2`，因为失败证明的是整组候选位置无法安全表示该 key。

若踢出过程中丢失一个仍存活的 victim entry，必须标记 victim 的两个候选桶。若无法可靠恢复 victim 的两个候选桶，则不能局部标脏，route 直接转为 `Untrusted`。

以下故障允许进入或保持 `PartiallyUntrusted`：

- bounded relocation/stash 耗尽，且可精确确定候选桶；
- 某个 bucket 的校验失败，且损坏边界可证明不外溢；
- 可精确归因到候选双桶的 live entry 丢失。

以下故障必须进入 `Untrusted`：

- 无法确定受影响 bucket；
- Cuckoo header、bucket directory 或 dirty bitset 损坏；
- collision directory/stash 的损坏可能影响未知 bucket；
- Manifest delta 链不完整，无法证明 table 覆盖性；
- 整 route 被容量系统驱逐。

### 6.3 dirty 阈值

```text
DirtyRatio = popcount(dirty_bucket_bitset) / bucket_count
threshold  = 40%
```

- `0 < DirtyRatio < 40%`：`PartiallyUntrusted`；
- `DirtyRatio >= 40%`：发布 `Untrusted` 并清理 resident Cuckoo；
- 达到阈值只唤醒后台 monitor，不直接创建重建请求。

dirty bitset 的理论开销按 4 slots/bucket、目标装载率 0.90 估算：

```text
1 / (4 * 0.90) = 0.278 bit/key ~= 0.035 B/key
```

### 6.4 唯一状态迁移图

```text
Available
  -- 可归因 bucket failure --> PartiallyUntrusted
  -- 整体损坏/容量驱逐 -----> Untrusted

PartiallyUntrusted
  -- 新 dirty bucket，比例仍 <40% --> PartiallyUntrusted
  -- dirty ratio >=40% ----------> Untrusted
  -- 无法局部界定的损坏 --------> Untrusted
  -- 被 monitor 选中且准入成功 -> Untrusted -> rebuild -> Available

Untrusted
  -- rebuild 成功并原子发布 ----> Available
  -- rebuild 失败 --------------> Untrusted
```

不存在通过局部修补从 `PartiallyUntrusted` 回到 `Available` 的迁移。

普通 delta 的处理规则固定为：

| 当前状态 | 成功的 flush/sink delta | 可归因的新失败 | 无法界定的新失败 |
|---|---|---|---|
| `Available` | 保持 `Available` | `PartiallyUntrusted`，dirty set 取并集 | `Untrusted` |
| `PartiallyUntrusted` | 保持原状态，dirty bit 不清除 | dirty set 取并集，并重新计算 40% 阈值 | `Untrusted` |
| `Untrusted` | 只记 Manifest canonical delta，不维护 Cuckoo | 保持 `Untrusted` | 保持 `Untrusted` |

删除、覆盖或后续成功插入均不能清除 dirty bit。只有完整 Manifest rebuild 成功发布时才能回到 `Available`。

### 6.5 发布 Untrusted 的严格顺序

任何 whole-route trust loss 都必须执行：

```text
1. 构造 state=Untrusted、cuckoo=nullptr 的新 route state；
2. 随新 EpochSnapshot/SuperVersion 原子发布；
3. 新读者立即改走 route-local fallback；
4. 旧 Cuckoo generation 进入 retire queue；
5. 等待引用旧 SuperVersion 的读者全部退出；
6. 释放内存，并从 RetiredCapacity 归还容量。
```

禁止先释放 Cuckoo 再发布 `Untrusted`。驱逐完成后的状态就是 `Untrusted`，不引入 `Evicted`。

---

## 7. 容量模型与默认值

### 7.1 route 初始容量和增长

```text
C0                  = 65536 entries
TargetLoadFactor    = 0.90
GrowthFactor        = 2
```

所有 route 使用相同的初始容量，但不存在 route 级硬上限。route 可以按 `C0, 2*C0, 4*C0, ...` 增长，是否允许增长只由共享总容量账户决定。

创建或重建 table 时，容量必须满足：

```text
Crequired >= ceil(unique_live_keys / 0.90)
```

并向上取到实现支持的合法 bucket/capacity 档位。不能按当前 `NumEntries()` 记账，也不能在 rebuild 过程中边插入边扩容。

### 7.2 共享总容量

若用户未显式配置，或显式设置 `Q=0`：

```text
Q = unlimited
```

`Q` 是所有 route 共享的 capacity budget。没有任何 route 预先独占配额，避免局部热 route 因固定小上限提前击穿。

### 7.3 三类容量账户

```text
ResidentCapacity : 当前已发布 route state 持有的 table 容量
BuildReservation : 已被正式 rebuild/grow 请求独占的目标 table 容量
RetiredCapacity  : 已从新视图移除、但仍等待旧读者退出的容量
```

旧 generation 从新 route state 移除时，其容量在同一个线性化操作中从 resident 转入 retired。实现记账时，同一 generation 只能属于一个账户，禁止 resident 与 retired 重复计数。逻辑总式为：

```text
AccountedCapacity = ResidentCapacity + BuildReservation + RetiredCapacity
```

所有 reserve/transfer/release 操作由容量协调器线性化，且始终保证 `AccountedCapacity <= Q`。

### 7.4 水位线

```text
hard limit       = 100% Q
eviction trigger =  90% Q
eviction target  =  75% Q
rebuild limit    =  80% Q
```

- 达到 90% 时唤醒驱逐 monitor；
- 驱逐持续到 accounted capacity 低于 75%，避免频繁抖动；
- 只有 formal rebuild 创建后总 accounted capacity 不超过 80% Q，才允许后台主动重建；
- 前台维持正确性所需的状态降级不受 80% 限制，但永远不能突破 hard limit；
- 水位事件只唤醒 monitor，不直接改变 route state 或隐式创建任务。

---

## 8. 增量插入、扩容与失败处理

### 8.1 flush 和 sink 才改变 key 状态

- flush：为进入非底层的新/更新 key 增量 upsert `tag16 + KSE16`；
- scatter：KSE 语义不变，不更新 route Cuckoo key 集合；
- sink：只删除本次沉底 key 对应的非底层 Cuckoo entry；
- bottom merge：不向 Cuckoo 增加 bottom-only key。

所有操作只处理本次受影响 key，不允许扫描或重建整个 route aggregate。

### 8.2 可预测扩容

写端在 apply route batch 前，根据当前 key count、batch 的净增量和 0.90 目标装载率判断现有 table 是否接近不足。正常扩容应在达到硬容量前由后台预构建，普通写仍只应用增量；不得把整 route rebuild 放进每次 flush 的 publication 临界区。

若需要增长：

1. 计算下一合法容量 `Cnext`；
2. 尝试原子预留 `Cnext`；
3. 预留成功则在 publication 外构建新 generation，并增量 catch-up；
4. 随 Version/EpochSnapshot 一次发布；
5. 旧 generation 转入 retire；
6. 预留转换为 resident capacity。

若容量不足，禁止冒险发布一个可能产生假阴性的 table。route 必须按第 6.5 节发布 `Untrusted`，当前写入仍由 SST/Manifest 正常提交，读通过 fallback 保证正确性。

### 8.3 非预期插入失败

若当前总容量充足但 bounded Cuckoo insertion 仍失败：

- 能精确归因到 bucket：发布 `PartiallyUntrusted`，标记候选双桶；
- 无法精确归因或丢失范围未知：发布 `Untrusted`；
- monitor 被唤醒，但不由失败现场直接创建 rebuild 请求。

即使理论上可立即扩容，从失败发生到新 table 发布之前，受影响 bucket/route 仍必须处于不可信状态。

---

## 9. 驱逐与候选评分

### 9.1 候选集合不是状态

重建候选是从当前 route directory 派生的视图：

```text
RebuildCandidates = all Untrusted + all PartiallyUntrusted
```

不维护独立的 `UntrustedCandidates`、高/低优先级队列或必须同步的候选状态。严格优先级为：

```text
Untrusted > PartiallyUntrusted
```

同一状态内综合以下因素评分：

- 加权热点访问频率；
- fallback 的实际成本；
- 等待时间，防止永久饥饿；
- dirty ratio；
- 所需 build capacity。

热点统计使用线程本地/分片采样并由后台汇总，不在每次 Get 上更新共享锁保护的计数器。

### 9.2 整 route 驱逐

磁盘二级缓存未实现，因此容量驱逐只允许整 route 驱逐。选择 victim 时优先：

- 已经 `Untrusted` 且仍有待 retire 内存的 route；
- 低热、fallback 成本低、容量大的 `PartiallyUntrusted` route；
- 低热、fallback 成本低、容量大的 `Available` route。

一旦选择 victim，严格执行第 6.5 节的 Untrusted publication 顺序。不得逐 bucket 释放 table，也不得留下残缺 table 却继续声明 `Available`。

---

## 10. Manifest 预检与正式重建请求

### 10.1 route-addressable Manifest

Manifest rollover 写入压缩 route 快照：

```text
[route_id][payload_length][compressed canonical route state]
```

同时维护 route 到 snapshot offset 和后续 delta 范围的索引。单 route 重建只读取：

```text
该 route 最近快照 + 该快照之后属于该 route 的 delta
```

不扫描其他 route，不依赖 `.eslab`，也不要求重启 DB。

### 10.2 preflight

monitor 选中候选后先执行只读 preflight：

1. 回放该 route 的规范化 Manifest snapshot + delta，而不是读取运行时 Cuckoo bucket image；
2. 得到精确 unique live non-bottom key identity 集合及其最新 KSE；
3. 计算一次性容纳全部 key 的精确合法容量 `Cbuild`；
4. 验证 Manifest 链完整且生成状态与当前 route generation 兼容。

preflight 不改变 route 状态，不预留容量，不创建任务。

### 10.3 formal rebuild request

正式请求只有一种语义：

```text
source = Untrusted
target = Available
capacity = Cbuild
```

请求创建必须由容量协调器完成一个线性化事务：

```text
verify watermarks and capacity
ReserveBuildExactly(Cbuild)
publish/enforce source state Untrusted when needed
enqueue RebuildRequest(route, source_generation, manifest_position, Cbuild)
```

事务对 worker 可见时，route 已经是 `Untrusted`，且 `Cbuild` 已被完整预留。不存在无 reservation 的 formal request，也不存在只预留部分容量的请求。

上述事务必须全成或全败：任一检查或 publication 失败时，撤销 reservation，不暴露请求；每个 `(route_id, source_generation)` 至多存在一个 formal request，使用 `rebuild_inflight` 元数据去重，而不是增加新状态。

若候选原为 `PartiallyUntrusted`：

- admission 失败：保持 `PartiallyUntrusted`，不清除 dirty bit，不创建请求；
- admission 成功：在同一协调事务中预留 `Cbuild`、发布 `Untrusted`、retire 旧 table 并入队请求。

### 10.4 一次定容、一次构建

worker 只构建一个容量恰为 `Cbuild` 的 table：

- rebuild 期间禁止 resize；
- 构建结果的 dirty bitset 全零；
- 完成后回放 preflight 结束位置之后的同 route catch-up delta；
- catch-up 后仍能在 `Cbuild` 和目标装载率内表示，才允许发布；
- 超出 `Cbuild`、插入失败、Manifest generation 改变或校验失败时，丢弃 candidate、释放 reservation，route 保持 `Untrusted`，稍后重新 preflight。

成功发布执行：

```text
1. 在 publication 临界区验证 source_generation；
2. 将 BuildReservation(Cbuild) 转为 ResidentCapacity；
3. 发布 Available + new Cuckoo generation + clean bitset；
4. 后续 Get 重新启用 hit/authoritative miss。
```

### 10.5 DB open 全量恢复

DB open 先从 Manifest route snapshot + delta 恢复 canonical route state、Version 和 locator，再按共享容量 Q 构建内存 Cuckoo：

1. 对每个 route 计算精确 live key 数和合法容量；
2. 能在 Q 内容纳时构建并发布为 `Available`；
3. 若所有 route 的目标容量总和超过 Q，优先恢复预计 fallback 成本高、容量收益比高的 route；
4. 未获得容量的 route 直接发布为 `Untrusted/nullptr`，不能发布残缺 table；
5. DB 可以在这些 route 仍为 `Untrusted` 时开放，读取走 route-local fallback，后台 monitor 后续按统一评分重建。

恢复只增加 Manifest replay 与 Cuckoo 构建计算，不增加另一套持久化协议。

---

## 11. 唯一 publication 事务

flush、scatter、sink、Cuckoo 状态变化和 rebuild 最终都必须通过同一个 publication 边界安装：

```text
1. 后台工作在 publication 外生成 SST 输出和 raw metadata delta；
2. 进入短暂 writer publication gate；
3. 读取当前最新 Version/EpochSnapshot；
4. 检查输入 generation 和 being_compacted 条件；
5. 基于最新状态 finalize 最小 delta；
6. 追加 Manifest record；
7. 安装 Version + EpochSnapshot 到同一个新 SuperVersion；
8. 一次原子发布；
9. 退出 gate；
10. 旧结构通过 SuperVersion 生命周期异步 retire。
```

禁止：

- flush 提前保存完整 snapshot，稍后覆盖 sink；
- 分别发布 Version 和 EpochSnapshot；
- 为普通增量复制全局 route directory、完整 Cuckoo 或完整 locator map；
- 在 gate 内执行 SST merge、Manifest route replay 或 Cuckoo 全量构建；
- 发布无法执行完备 route fallback 的 snapshot。

Manifest 记录与内存状态属于同一个逻辑提交。进程崩溃后只允许恢复已提交记录，不得恢复半个 Cuckoo delta。

---

## 12. flush、scatter、sink 的状态影响

### 12.1 flush

- 写入新 SST/逻辑 occupancy；
- 按 route 聚合、去重并增量 upsert 最新 `tag+KSE`；
- 增量更新 locator；
- 若 route 已 `Untrusted`，无需维护 resident Cuckoo，但 Manifest delta 仍必须完整，以便未来重建；
- 所有 route delta 聚合到本次唯一 Manifest commit 中。

### 12.2 scatter

- 不改变 key 的 KSE，不修改 route Cuckoo key 集合；
- 只增量更新本次受影响的 logical occupancy、physical locator、Bundle/Bitmap 和 Version edit；
- 空输出发布显式 logical empty occupancy，保证其他 SST 的 epoch/KSE 相对位置不偏移；
- 不得触发 route Cuckoo 全量 rebuild。

### 12.3 sink

- 输出 bottom SST 或 logical result；
- 从非底层 Cuckoo 中增量删除本次实际沉底的 key；
- 增量更新 locator、sink epoch/bias、occupancy 和 bottom range index；
- bottom 保持 route 内 range 有序且不重叠；
- Cuckoo 删除、Version edit、bottom locator 和 Manifest delta 必须同事务发布。

---

## 13. 并发与生命周期

### 13.1 读侧

Get 只访问 pinned SuperVersion 中的不可变结构。对象生命周期由 SuperVersion/refcount/epoch reclamation 保证，不在 route lookup 上加锁。

### 13.2 写侧

- 不同 route 的 raw delta 可并行构建；
- 同 route 多线程 delta 先合并为一个 route batch；
- 每个受影响 route 只 apply 一次最小增量并生成一个新 route generation；
- 全部 route 完成后由一次 publication 安装；
- 容量 reserve/release 只在线性化容量账户时同步，不把全局容量锁扩展到 Cuckoo 构建或 SST I/O。

### 13.3 retire

发布新 generation 后，旧 generation 不能立即释放。其容量从 resident 转入 retired，直到所有旧 SuperVersion reader 退出，再释放内存并从 `RetiredCapacity` 扣除。

---

## 14. 必须观测的指标

指标按 route 状态和 Get 分支拆分，且不能显著污染热路径：

```text
Get:
  cuckoo_hit
  authoritative_miss
  partial_clean_lookup
  partial_dirty_fallback
  untrusted_fallback
  direct_probe_full_key_miss
  fallback_sst_probes
  bottom_sst_probes
  logical_slots_skipped

State:
  routes_available
  routes_partially_untrusted
  routes_untrusted
  dirty_bucket_count
  dirty_ratio_distribution
  trust_loss_by_reason

Capacity:
  capacity_limit_Q
  resident_capacity
  build_reservation
  retired_capacity
  accounted_capacity
  eviction_count
  capacity_admission_failure

Rebuild:
  preflight_count/time
  exact_Cbuild
  request_queue_time
  rebuild_success/failure_by_reason
  catchup_overflow
  manifest_bytes_replayed_per_route
```

必须另报 allocator 实际内存、Cuckoo payload、dirty bitset 和 route metadata，不能只报告 logical capacity。

---

## 15. 正确性与状态机测试

### 15.1 Version/Epoch 原子发布

构造确定性 SyncPoint 测试：

```text
S0: key K -> non-bottom file 20
flush F 基于 S0 生成 raw delta 后暂停
sink: file 20 -> bottom file 21，并发布
恢复 F
```

验收：F 必须基于 sink 后状态 finalize；任何 Get 不得看到 `locator=20, Version=21` 的混合视图。

保留集成压力复现：

```bash
./build/tools/epoch_insert_stress \
  100000 8 /tmp/epoch_insert_stress_get_repro
```

### 15.2 Get 分支完备性

分别覆盖：

- trusted hit 一次 SST 命中；
- tag collision 导致 direct SST full-key miss 后 route fallback 找到正确最新版本；
- authoritative miss 的 bottom 0 候选与 1 候选均 terminal；
- `PartiallyUntrusted` clean 双桶继续快速路径；
- 任一 dirty bucket 强制 fallback；
- `Untrusted` 不读取 Cuckoo；
- fallback 跳过 logical `file_number=0`，仍找到更旧物理 SST；
- fallback 遇到普通 SST miss 继续，遇到 I/O error 返回错误；
- range tombstone 与 point version 返回 RocksDB 正确可见结果；
- fallback 只访问 route path 和至多一个 bottom SST。

### 15.3 bucket 信任边界

- 可归因插入失败同时标记 `b1/b2`；
- victim 丢失同时标记 victim 的两个候选桶；
- 无法定位 victim 桶时整 route 转 `Untrusted`；
- 39% dirty 保持 `PartiallyUntrusted`；
- 40% dirty 原子发布 `Untrusted` 后再 retire/free；
- dirty bit 不能被普通插入、删除或局部修复清除。

### 15.4 容量和驱逐

- 默认 `C0=65536`、load factor `0.90`；
- 部分 route 在测试负载下发生 1 至 2 次增长；
- 无 route 硬配额，热 route 可使用共享余量；
- 三类容量账户任意并发下均不重复、不为负且不超过 Q；
- 90% 触发驱逐，降至 75% 后停止；
- 驱逐先发布 `Untrusted/nullptr`，旧读者仍可安全完成，之后才释放容量。

### 15.5 Manifest 单 route 重建

- 从 route snapshot + route delta 恢复，与全量 DB 恢复结果一致；
- 单 route replay 不读取无关 route payload；
- 正式请求创建时一次性预留精确 `Cbuild`；
- 无足额 reservation 时没有请求进入队列；
- rebuild 期间不 resize；
- catch-up 超容时丢弃 candidate、释放 reservation 并保持 `Untrusted`；
- 成功时一次发布 `Available + clean bitset + new generation`；
- rollover 后仍可单 route 重建；
- 仓库与测试运行均不创建或读取 `.eslab`。

### 15.6 增量更新

- flush 工作量为 `O(本次受影响 key 数)`；
- sink 工作量为 `O(本次沉底 key 数)`；
- scatter 不扫描 route Cuckoo keys；
- 普通事务不复制全局 Registry/route map 或完整 route Cuckoo；
- Manifest 每个 flush/scatter/sink 事务只有一个聚合 commit，其中 delta 按 route 可寻址；
- logical empty scatter 只产生最小 occupancy/locator delta。

---

## 16. 性能验收

正确性测试全部通过后才进行性能验收。统一使用 release 构建、相同硬件、相同 SST/table 配置和相同 workload，并分别报告 cold-open 与 warm-open。

至少覆盖：

```text
fanout=4
non_bottom_stages=3
8M key space
自定义 route 均匀随机 fill
8 threads * 4M readrandom
waitforcompaction 后开始读
```

同时覆盖单版本、约 5 版本、存在 key 与不存在 key 混合、range tombstone 和 read-while-writing。

验收要求：

- trusted hit 正常为 1 次 Cuckoo lookup + 1 次 SST probe；
- authoritative miss 正常为 0/1 次 bottom SST probe且不 fallback；
- Get 分支比例与底层实际 SST probe 计数一致；
- 普通 flush/scatter/sink 不出现 route/global 全量元数据复制；
- 写入、稳定等待和读取吞吐达到 RocksDB leveling 同级别水准；
- 应尽可能消除全局锁、全量复制、重复序列化和冗余 SST 处理，而不是把这些开销作为可接受差距保留。

---

## 17. 最终验收定义

方案完成必须同时满足：

1. Version、EpochSnapshot、Cuckoo trust 和 locator 同一 SuperVersion 原子发布；
2. 三态状态机是读侧唯一判断依据，不存在隐藏的第四状态或重复候选队列；
3. `Available` 和 partial-clean 查询不会因 Cuckoo 管理产生假阴性；
4. partial-dirty 和 `Untrusted` 始终通过完备 route-local fallback 返回最新正确结果；
5. authoritative miss 只访问至多一个 bottom SST 且 terminal；
6. 所有 route 严格共享容量 Q，扩容、retire、驱逐和 rebuild 的容量守恒；
7. formal rebuild request 总是 `Untrusted -> Available`，并在入队前一次性获得精确容量；
8. Manifest 支持全量恢复与单 route 在线重建，完全不依赖 `.eslab`；
9. flush/sink 只更新受影响 key，scatter 不改 Cuckoo key 集合，常规路径无全量重建；
10. 全部正确性、并发、恢复、容量和压力测试通过，读写性能达到 leveling 同级别水准。

在以上条件全部满足前，不能宣称 Epoch Get 完备或 Cuckoo 容量/信任系统完成。

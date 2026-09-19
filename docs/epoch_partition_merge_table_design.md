# Epoch 分区归并表（Partition Merge Table, PMT）设计与实施方案

状态：设计稿（先设计后实现，未动代码）
关联：
- `docs/epoch_gaussdb_single_table_read_design.md` §11.6–§11.9（问题实测与已接受的差异）
- `docs/epoch_simple_unified_design.md`（分区/层级/发布模型）
- `docs/handle_locator_design.md`（Cuckoo/定位器点读路径）
- `docs/epoch_publication_consistency.md`（发布一致性）
- 论文参考：REMIX: Efficient Range Query for LSM-trees, FAST'21（run selectors + sparse
  index + cursor offsets + 增量维护）；相关思想亦见 LSM-trie、PebblesDB、Dostoevsky 等。

---

## 0. 摘要

为每个**非 bottom 分区**（level L∈[0,H)，partition p）维护一张按 user key 有序、
每 key `ceil(log2(slots))` bit 的归属选择器表（PMT）：

- 每个 key 一个 **run selector**，指向该分区内持有该 key 最新版本的 FIFO slot（文件）；
- 稀疏 anchor（每 A 个 key 一个 key 前缀）+ 段级 per-slot owner 计数 + 可选 cursor
  offset，使范围扫描可以：
  1. 二分定位窗口；
  2. 只打开“窗口内有主的 slot”，而不是该 route 路径上的全部文件；
  3. 每层得到一个按 key 单调的 owner 流，层间以“浅层新于深层”组合，再与 bottom 惰性
     迭代器合并；
- PMT 在 compaction/flush 的 install 阶段**增量维护**（输出 key 流 + 旧表，REMIX 式，
  不重读数据），并可作为 side block 持久化、恢复时重建；
- PMT 的 per-file/per-segment 统计（存活量、被覆盖量、owner 分布）反过来作为
  compaction 决策信息：stale 比例、partial queue 是否值得下沉、index-driven GC。

**收益前提**：窗口内 owner slot 的偏斜程度。`e_gate` 的 stage 文件范围覆盖整个 route，
bound 剪枝无效；若窗口内某层只有一个 slot 有主，则该层只打开 1 个文件。必须先离线测量
owner 分布并做 go/no-go（§12.1 M0），再投入实现。

**范围与约束**：

- 不改动 compaction 语义（沿用 §11.8 的决定）。PMT 首期只提供信息与读路径加速；
  “用 PMT 驱动 partial queue 下沉”以配置开关形式给出，默认关。
- 只服务 **latest-sequence** 读：`read sequence >= PMT.build_seq` 时精确可用；显式旧快照
  回退既有全量 merge（§3.9、§6.6）。
- bottom 不建表（bottom 文件按 key 有序且互不重叠，已由 `FindBottomFile` 服务）。

---

## 1. 问题回顾与事实澄清

### 1.1 实测（BE 键序修正后，§11.9）

| 场景 | epoch seek | leveling seek |
|---|---|---|
| e_gate_1t（单表/单 route，drain 后 6 stage、0 bottom） | 315K | 452K |
| e_hash_64t（64 表 hash 散列，85 stage、111 bottom） | 347K | 692K |
| e_ord_64t（64 表集中 route 0，0 stage、94 bottom） | 1.33M | 654K |

一次 route-local bounded seek 在 e_gate 上要合并 **7 个 stage 文件 + 1 个 bottom 窗口
文件**（parity 库形态）；临时“跳过全部 stage 文件”（故意不正确）可达
**1,146,054 ops/s**，说明差距几乎全部来自 stage 代际合并。bound 预剪剪不掉它们：每个
stage 文件的 `[smallest, largest]` 覆盖整个 route 键空间（`sst_dump` 实测
`001282.sst` 首 key counter=0xBF、尾 key counter≈0x40D904）。

### 1.2 更正：handle 计数不是“每文件 1 个存活 key”

本文档同时更正 `docs/epoch_gaussdb_single_table_read_design.md` §11.8 的一处误读：诊断中的
`live=1` 曾被读作“每个 stage 文件只有 1 个 live key”。`LocatorDirectory` 的 handle 是
**(文件, route) 粒度**（Cuckoo 条目 `(fp16, aux16, handle8)`，handle 标识文件；
`kMaxHandles=256` 限制的是**每 route 的文件数**，不是 key 数）。`live=1` 只说明该文件对
该 route 有一条存活归属，**该文件的存活 key 数未知**。因此：

- “stage 全是死数据”这一结论**不成立**；真实 per-key 归属分布必须实测（§12.1 M0）。
- 可信证据是：跳过 stage 后 found 只降 ~1%（parity 库 2M×8 次 seek），但 found 只比较
  user key，stage 与 bottom 同时有该 key 时仍算 found，故 1% 只代表“stage 独有 key”，
  不代表 stale 比例。`e_gate` 的 100% `partial_dirty_fb` 正是单 route 4.17M 身份超过
  Cuckoo 容量后的降级表现。

### 1.3 为什么现有手段不够

- bound 剪枝：stage 文件范围全覆盖 → 剪不掉（§11.6 已证 bottom 不重叠，P4 只对 bottom 有效）。
- 惰性 bottom（P4b）：bottom 只打开窗口内 1 个文件，但 stage lane 仍 eager 合并。
- 零拷贝元数据：已拿到 ~2×，剩余主要是文件打开/块读。
- partial queue drain：会触及压缩器 FIFO/预约/locator retire 不变式，已决定不改。

---

## 2. REMIX 机制与映射

### 2.1 REMIX 要点（FAST'21）

- 一个 REMIX 是一组有序 run 的**全局有序视图索引**：`log2(#runs)` bit/key 的
  **Run Selectors** + **Sparse Index**（anchor key → segment）+ **Cursor Offsets**
  （每 segment 每 run 的读取位置）。
- 范围查询：二分 anchor 定位目标 key → 顺序遍历 selector；forward scan 先遇到最新版本，
  旧版本无需 key 比较即可跳过；seek 只触碰搜索路径上的 run。
- 增量维护：新增 run 时，旧 selectors/cursor offsets 可由既有 REMIX 推导，只有新 segment
  的 anchor key 需要访问数据（每 segment 至多一个 key）。

### 2.2 映射到 epoch

| REMIX | epoch PMT |
|---|---|
| 一组有序 run | 一个非 bottom 分区内的 FIFO 文件（slot），稳态 ≤ fanout |
| run selector | 该 key 在**本分区内**最新版本所在 slot |
| anchor / segment | 每 A 个去重 key 一个 anchor（user key 前缀），A=32 默认 |
| cursor offsets | 段级 per-slot owner 计数 + 可选首位置（v1 用 anchor 定位，v2 加 offset） |
| reserved bit（删除） | 可选 +1 bit/key 的 delete 位图；v1 直接读 owner 记录判定 type |
| 全局视图 | 沿 route 路径的 H 张 PMT 按“浅层新于深层”组合 + bottom |
| 增量维护 | flush/scatter/sink install 时用输出 key 流 + 旧 PMT 增量更新 |

**与 Cuckoo/定位器的分工**：Cuckoo 是 key→文件 的**点读**索引（受容量约束、可部分可信）；
PMT 是 key 有序的**范围**索引（每分区完整、可重建）。二者共享 (fp, aux) 身份语义与
side block 数据源；PMT 可作为 Cuckoo dirty/repair 的校验与兜底，v1 不合并两者。

**决定收益的关键差异**：纯 REMIX 主要省 CPU（无 min-heap/比较），数据块仍按 run 顺序读。
我们要省的是**陈旧数据的 I/O**，所以 PMT 的作用是：

1. **段级 owner 计数 → 不打开窗口内无主的 slot**（e_gate 若每层仅 1 个 slot 有主，则从
   7–8 个文件降到 ~H 个）；
2. **owner 集中 → 顺序读的浪费小**：被打开的 slot 在其 owner 区间内顺序读，其中被更高
   代际覆盖的记录会被 selector 过滤（CPU 便宜，I/O 已不可避免）；
3. **index-driven GC**（§7.3）：确认无快照需求后，只读 owner 记录重写，跳过 stale 记录
   的**读取**。

---

## 3. 语义与不变量

### 3.1 定义

对非 bottom 分区 `(L, p)`：

```
PMT(L,p) = {
  header:        {cf_id, level, partition, fanout, slot_count, slot_bits,
                  build_seq, key_count, anchor_stride, flags, CRC}
  slot_table:    slot_code(0..slot_count-1) -> file_number
  anchors:       每 A 个去重 key 一条 {key_prefix, selector_index}
  selectors:     key_count 条，每条 slot_bits（2 bits for fanout=4）
  segments:      每 A 个 key 一条 {per-slot owner_count[], 可选 per-slot first_offset}
}
D(L,p) = 该分区所有真实 SST 的 user key 去重集，按 user comparator 升序
owner(k) = 含 k 最新版本（本分区内）的文件对应的 slot_code
```

### 3.2 不变量

- **I1 FIFO 时序**：`PartitionFiles` 旧到新（`epoch_types.h` 注释、`AppendSst` 尾部追加、
  `RemoveOldestSsts` 消费前缀）；同分区内编号更大的文件更新。
- **I2 层级时序**：浅层数据恒新于深层（`EpochFileNewerThan`，`epoch_types.h:73-90`；
  scatter 只向下、sink 只从 leaf 到 bottom）。因此同一个 key 在多张 PMT 中出现时，
  **最浅层**的 selector 是全局最新。
- **I3 bottom 时序**：同 key 的 bottom 版本恒旧于任何 stage 版本（数据单向 stage→bottom），
  故 PMT 中出现的 key 无需询问 bottom；PMT 之外的 key 由 bottom 负责。
- **I4 range tombstone 独立**：PMT 只解决 point 归属；range tombstone 仍由
  `RouteRangeEvidence` + `EpochRangeFilteredIterator` 处理，语义不变。
- **I5 memtable/overlay 优先**：PMT 属于已发布的 Version；memtable/overlay 仍在
  merge 迭代器上层，天然覆盖 PMT。
- **I6 发布原子性**：PMT 与文件集、side block 在同一 `LogAndApply` 批次发布；
  快照 COW 不可变（§5、§10）。
- **I7 tombstone 作为 owner**：selector 指向含 point tombstone 的文件；读路径照常输出
  internal key，由 DBIter 完成删除语义（v1 不省这次读；delete 位图是 v2 优化）。
- **I8 selector 只保证分区内最新**：跨层由读路径组合，不由单表保证。
- **I9 快照**：PMT 定义在 `build_seq`；`read seq >= build_seq` 才精确。

### 3.3 边界情况

- 单文件/空分区：不建表（读路径按既有 eager/lazy 路径处理），`slot_count<=1` 时视为平凡表。
- `slot_count > 2^slot_bits`：重建表并提升 `slot_bits`；或 engine 侧对分区文件数限流
  （需改动调度，本期不做）。
- fanout 非 2 的幂：`slot_bits=ceil(log2(fanout))`，编码与 fanout 数值解耦。
- comparator 非 bytewise：anchor 前缀按 comparator 序截断；无法安全截断时 anchor 存完整
  key（front-coding 压缩），实现里以 `anchor_prefix_len` 声明。

---

## 4. 结构与编码

### 4.1 逻辑结构

```
 segment 0          segment 1                 segment s
+----------------+ +----------------+        +----------------+
| anchor k0      | | anchor kA      |  ...   | anchor k(sA)   |
| per-slot count | | per-slot count |        | per-slot count |
+----------------+ +----------------+        +----------------+
 selectors:  [s0 s0 s1 s2 s1 s0 ... ]   （每条 slot_bits，按 key 升序，与 anchors 对齐）
 slot_table: [code0=file 812, code1=file 815, code2=file 821, code3=RETIRED]
 header:     {level, partition, fanout, slot_count, slot_bits, build_seq, key_count, A, ...}
```

### 4.2 字段细节

- `key_count`：去重 key 总数；`segment_count = ceil(key_count / A)`。
- `anchors[i]`：段 i 的第一个 key 的 `anchor_prefix`（默认 min(16B, key)，GaussDB 前
  16B 已含 route+counter，可唯一）；`selector_index = i*A`。若两段 anchor 前缀相同且
  key 不同，标记 `prefix_ambiguous`，读路径对该段回退 legacy merge。
- `selectors`：位打包小端；`slot_bits = max(1, ceil(log2(max(2, slot_count))))`。
  fanout=4 且 slot≤4 → 2 bits/key；瞬时 slot≤8 → 3 bits/key（观察到的 7 文件形态）。
- `slot_table`：`code -> file_number`；被消费/删除的文件置 `RETIRED`（留洞），新输出分配
  空 code；洞占比过高（> 50%）或 code 用尽时重建。
- `segments[i].owner_count[code]`：段内 owner 为该 code 的 key 数（varint，f 个小值）。
  读路径用它决定是否打开 slot；全 0 的 slot 整段不打开。
- `segments[i].first_offset[code]`（可选）：该 slot 在段内第一条 owner 记录的位置
  （block_handle + 偏移，delta 编码）；v1 不写，v2 用于避免 anchor seek。
- 校验：header CRC + 整体 CRC；解码校验 segment 计数与 key_count 一致性。

### 4.3 空间估算（E=4.25M keys/route，f=4，H=4 层）

| 项 | 公式 | E=4.25M 单 route（含 4 层实例） |
|---|---|---|
| selectors | N_distinct × 2 bit | ~4.3 MB |
| anchors | N_distinct / 32 × (16B + 4B) | ~10.6 MB |
| segment meta | N_distinct / 32 × (f×1B + 4B) | ~2.7 MB |
| slot_table + header | 每分区 ~64B | 忽略 |
| 合计 | ~3.3 bit/key | ~17.6 MB/snapshot |

对比：数据 ~400MB、现有 route side block（5B/key 点证据）；PMT 每 snapshot 约 4%，且 COW
只复制变化分区。若用 8B anchor 前缀 + front-coding，可降到 ~8MB。

### 4.4 编码变体

- **delete 位图（v2，可选）**：+1 bit/key 标记 owner 记录是 point tombstone，读路径可直接
  输出删除标记而不读 owner 文件（需要能给出 seq；由 slot 的 [smallest_seqno,
  largest_seqno] 近似，若跨快照不可靠则回退）。
- **version mask（v2，可选）**：每 key f bit 记录哪些 slot 含该 key，用于旧快照下选择
  “≤S 的最新可见版本”；精确性要求 per-key seq，故 v2 只做保守加速，歧义即回退。
- **cursor offset（v2）**：段级 per-slot 首位置，便于长扫描直接 seek owner 文件。

---

## 5. 构建与维护

### 5.1 生成时机

PMT 与文件集在同一 install 批次更新：

- **flush**（`ApplyOneFlushDeltaLocked`，`epoch_engine.cc:1855-2297`）：输出追加到 stage0
  单一分区 `next->AppendSst(0, item.first, ref)`（`cc:2184`）。PMT(0,0) 以 delta 追加：
  输出 key 流（`BuildTableMulti`/`RouteSideBlockCollector` 已看到每 key 一条，
  `db/builder.cc:484-655`）中的每个 key 的 selector 指向新 slot。
- **scatter**（`ApplyTaskDelta`，`cc:6493-7014`）：`RemoveTreeInputs` 先移除被消费前缀
  （`cc:6708`、`RemoveOldestSsts` `epoch_partition_index.cc:310-334`），输出
  `AppendSst(leaf.first, leaf.second, output)`（`cc:6752`）。父分区 PMT 删除指向被消费
  slot 的条目（或置 `RETIRED`，见 §4.2），子分区 PMT 追加输出 slot。
- **sink**：leaf 文件被消费 → leaf PMT 删除对应条目；bottom 无表。
- **recovery**（`EpochEngine::Recover`，`cc:7138-7663`）：由 per-file side block 按
  Version 顺序重建（§5.4），或标 incomplete。

### 5.2 run-level delta（增量维护）

每个输出文件携带一个 **PMT delta side block**（新 kind，§5.4）：该文件按 key 升序的
anchor 列表（每 A 个 key 一个前缀，外加首尾 key），语义为“这些 key 的 owner 是我”。
分区 PMT = 旧 PMT + 新 slot（append-only）：

- 旧 key 的被覆盖：输出流与旧 PMT 都是 key 有序；merge 时输出 key 覆盖旧 selector。无需读
  旧数据文件（REMIX 增量：旧 selectors 重写为新 slot code；anchor 仅在新增段补齐）。
- 新 key：插入 selector 与 anchor。
- 删除文件：slot_table 置洞，selector 不变（指向洞的条目在按需查询时视为“无此表项”？不：
  指向被消费文件的 key 已随该文件被输出流覆盖（scatter 会重写其所有 key），故不会留下
  指向洞的 selector；sink 消费 leaf 文件时其 key 进入 bottom，leaf PMT 整表可删）。
- 洞/宽度控制：`slot_count` 超过 `2^slot_bits` 或洞 > 50% 时，做一次 O(key_count) 重建
  （借 `ParallelForRoutes` 后台化，`cc:6946-6948`）。

维护成本：每次 install O(输出去重 key 数 × log(表大小))，不含数据 I/O；这满足“归并表本身
就是 compaction 有效信息”的诉求，同时不给写路径加读放大。

### 5.3 materialize（避免频繁 O(N)）

- level0 分区（全局 1 个）在每次 flush 都 append delta；只有当 scatter 消费其文件时才
  重建整表（scatter 本就要重写全部数据）。
- 深层分区在 scatter/sink 消费整分区前缀时重建；未被消费的槽继续保留 delta 链。
- 查询时若 delta 链长度超阈值（如 8）或洞过多，触发后台 materialize。

### 5.4 持久化

方案 A（推荐，可重建、无 MANIFEST 放大）：

- 在现有 SST property `epoch.route_side.v1`（`table/epoch_slab/route_side_block.h:18-22`）
  之外新增 `epoch.partition_merge.v1`，内容为 **per-output-file 的 key-ordered anchor
  列表 + 该文件所属 (level, partition) + build seq**；由 `RouteSideBlockCollector` 的
  同类机制在 `BuildTableMulti` 时生成（`db/builder.cc:627-635`），经
  `MetadataPatch::side_blocks`（`epoch_engine.h:254-256`）随 install 发布。
- 恢复时 `Recover` 按 Version/FIFO 顺序装载各文件 delta，重建 PMT；缺失/损坏 →
  `pmt_incomplete=true` → 该 route 回退 legacy merge，永不错误读。
- side block CRC/order 校验复用 `EncodeRouteSideBlock`/`DecodeRouteSideBlock`
  （`route_side_block.cc:146-400`）的模式。

方案 B（后续，可选）：把 materialize 后的 PMT 作为 per-partition 持久记录写入
`derived_facts`（类似 `VersionEdit::SetRouteCapacity`，`db/version_edit.h:521-530`）。
注意 `ProcessManifestWrites` 的 facts 门禁（`db/version_set.cc:5196-5200`）必须扩展，
否则记录会被静默丢弃。

### 5.5 失败语义

- PMT 是**可重建缓存**：缺失/损坏/版本不識别 → fallback，不影响正确性。
- 构建失败不阻塞 install（decide by flag）；持久化 side block 解码失败按缺失处理并打点
  `pmt_decode_error` 指标。
- abort/rollback：PMT delta 与 `MetadataPatch` 同生命周期；`DiscardTask`/`DeleteAbandonedFiles`
  （`cc:2327-2352`、`cc:6402-6409`）释放，不会泄漏到已发布快照。

---

## 6. 读路径

### 6.1 触发门禁（在现有 route-local 条件上叠加）

现有条件（`db/db_impl/db_impl.cc:2096-2114`）：both bounds → 单 route、
`range_complete`、所有文件有 lane 元数据。新增：

1. route 路径上每个非 bottom 分区（level 0..H-1）都有 complete PMT；
2. `sequence >= min(build_seq of those PMTs)`（latest 读）；
3. PMT 解码校验通过且 `slot_count == PartitionFiles(...).size()`（与文件集一致）；
4. `read_options.ignore_range_deletions == false`（range tombstone 路径复用现状）。

任一不满足 → 走现有 eager/lazy 路径（P4/P4b），行为不变。

### 6.2 扫描算法

```
PMTScan(lower, upper):
  for level in 0..H-1:                       # 浅层优先
    pmt = read_view(route).pmt[level]        # 该 route 的祖先分区
    if pmt == null: return Fallback
    seg_lo = anchor_lower_bound(lower)       # 二分 anchors
    seg_hi = anchor_upper_bound(upper)
    for seg in seg_lo..seg_hi:
      open_slots = { code | seg.owner_count[code] > 0 }
      # 只打开有主 slot；每 slot 一个懒迭代器（复用 Version::AddLazyLevelIterator
      # 或单文件 table iterator），seek 到 max(seg.anchor, lower)
  # 层间 k 路归并（每层一个按 key 单调的 owner 流）+ bottom 懒迭代器 + memtables
  # 旧版本/跨层重复由 user key + seq 比较淘汰（浅层 seq 更高，自然胜出）
```

要点：

- **段内推进**：对当前 key，selector 指向的 slot 从自己的 cursor 顺序读下一条记录；
  若该 slot 在此段内 owner_count 很小、但 cursor 需跨过大量非本 slot 的记录，则这些记录
  会被读取（见 §6.4 稀疏优化）。
- **段间**：下一段的 anchors 允许对每个已打开 slot 重新 seek（或 v2 用 first_offset 续读）。
- **Seek/SeekForPrev**：`Seek(target)` 由 anchor 二分 + 段内 selector 扫描实现；
  `SeekForPrev` 反向同理。`Next/Prev` 沿 selector 数组步进，无需重 seek。
- **bounds**：窗口 end 由 upper bound 截断；PMT 不读出窗口的段。
- **range tombstone**：`EpochRangeFilteredIterator`（`db_impl.cc:2295-2304`）不动；
  tombstone 集合仍来自 `TombstoneSsts`/kept files。
- **输出 internal key**：owner 记录自带 seq/type；旧快照门禁已排除 seq 歧义。

### 6.3 打开文件数分析

- 现状：每 seek 打开 `Σ_levels |PartitionFiles(L, anc(L))| + bottom`；e_gate 实测 7+1。
- PMT：每层打开 `#(slot with owner in window)`，典型每层 1 个（最新代际覆盖窗口大多数 key），
  最坏每层 f 个（代际交替 owner）。
- 预期：e_gate/e_hash 从 ~8 → ~3–4；上界受跳过 stale 读取比例限制（§7.3）。

### 6.4 稀疏 owner 处理

段内某 slot 的 `owner_count` 很小但该 slot 的记录跨度很大时，顺序推进浪费 I/O。三级策略：

- `owner_count == 0`：不打开（主要收益）。
- `owner_count` 中等（如 ≥ A/8 或占段多数）：顺序推进（记录大多有用）。
- `owner_count` 很小（如 < 4）：**点查** owner 记录；key 来源为 anchor 段内已知的首 key +
  当前 selector 序号对应的 key —— 但 PMT 不存逐 key key 值，v1 无法直接点查，故 v1 对
  这种 slot 仍顺序推进，并在段元数据里打 `sparse` 标记用于统计；
  **v2** 引入 per-sparse-key escape 列表（key + 文件内偏移，delta 编码）实现定点读。

v1 的收益因此来自“有主 slot 数”的减少；v2 再吃掉稀疏 slot 的跨度 I/O。

### 6.5 与现有 lazy bottom/惰性迭代器的关系

- bottom 沿用 P4b 的 `Version::AddLazyLevelIterator`（`db/version_set.{h,cc}`）：窗口内只开
  1 个 bottom 文件。
- stage 侧的“每 slot 懒打开”可直接复用 `LevelIterator` 的 brief/文件子集构造，把 slot 的
  owner 段拼接为一个小文件子集（不相交时 lazy，否则 eager）。

### 6.6 快照与旧 sequence

- `sequence >= build_seq`：精确 owner。
- `sequence < build_seq`：回退现有全量 merge。可选 v2：用 version mask + 各 slot
  `[smallest_seqno, largest_seqno]` 做保守过滤（仅当能证明唯一可见版本时加速，否则回退）。

---

## 7. Compaction 集成

### 7.1 存活/垃圾统计

PMT 给出每分区每 slot：

- `owner_total[code]`：该文件拥有的 key 数（存活量）；
- `records[code]`：文件记录数（`num_entries`）；
- `stale_ratio = 1 - owner_total/records`；
- 段级分布：owner 是否集中（集中说明旧代际几乎全 stale，值得合并）。

这些统计可直接用于 `PickScatter`（`epoch_partition_index.cc:485-512`）与
`PickSink`（`cc:554-578`）的优先级排序：优先选择 stale_ratio 高、owner 集中、平均段
owner_count 低的分区。

### 7.2 partial queue 的下沉决策（开关，默认关）

§11.8 的根因是 `< fanout` 的 partial queue 永不 sink。有了 PMT：

- 当 leaf 分区 `Σ owner_total` 已经集中到 1 个 slot、或其 stale_ratio 超阈值（例如旧代际
  存活 <5%）时，下沉它的收益/成本比极高；
- 可保守地只做“**merge-only-owner**”的下沉：只读 owner 记录重建 leaf 输出（§7.3），
  再走既有 sink 路径写 bottom。
- 该行为属于 compaction 语义变化，按用户决定**不默认开启**，仅提供
  `epoch_partition_table_driven_sink` 开关与指标，后续单独评审。

### 7.3 index-driven GC（跳过 stale 读）

当 `oldest_snapshot_seq >= max(slot.largest_seqno)`（无快照需要旧版本）时：

- scatter/sink 可以直接依据 PMT 的 selector 读取**每个 key 的最新 owner 记录**，跳过
  非 owner 记录的读取与解析；
- 输出写回后，stale 记录物理消失，读放大随之下降；
- 需要保证：tombstone 需按删除语义保留到 bottom/最深可见层；range tombstone 另行处理；
- 这是 PMT 对 compaction 的深层价值，但依赖 snapshot watermark 与严格的正确性论证，
  排在 M4/M5。

### 7.4 与 Cuckoo/evidence 的关系

- PMT 不替代 `RouteProjection`（点读快路径）；PMT 的 per-route 存活统计可用于判断某 route
  的 Cuckoo 是否需要 rebuild（例如 `owner_total` 已落入底层 vs 仍驻留）。
- `RouteRangeEvidence` 继续独立维护；PMT 的 delete 位图（v2）可作为 evidence 的交叉校验。

---

## 8. 预算与开销

| 维度 | 估算 | 说明 |
|---|---|---|
| 空间 | ~3.3 bit/key × H 层实例 ≈ 17.6MB / 4.25M-key route | §4.3；COW 共享未变分区 |
| flush install | O(flush out keys) 位写 + slot append | 不读数据；`BuildTableMulti` 顺带生成 delta |
| scatter/sink install | O(输出 keys × log) + 被消费 slot 的洞标记 | materialize 时 O(分区 key 数)，后台可并行 |
| 读 CPU | 每 key 1 次 selector 读取（数组顺序访问，cache 友好）+ 现有比较 | 去掉 H×f 路 heap 的部分开销 |
| 读 I/O | 打开文件数 ≈ Σ 有主 slot；被打开 slot 的顺序跨度 I/O 仍在 | v1 主收益；v2 escape 再降 |
| 内存峰值 | 单分区 PMT ≤ ~5MB（4.25M key/32×20B + 2bit） | 构建时临时 anchors 需注意 |
| 恢复 | 装载各文件 delta，O(总 keys) 位写，无数据 I/O；可懒构建 | 与 `RebuildRouteSuites` 同层级成本 |

---

## 9. 正确性

### 9.1 论证

- **I1/I2 ⇒ 全局 owner 正确**：对任意 key k，取含 k 的最浅 level L*；PMT(L*) 的 selector
  是本分区内最新，且 I2 保证 L* 的记录新于更深层；bottom 由 I3 排除。故读路径输出的是
  全局最新版本。
- **selector 构造**：install 时输出流在分区内恒为最新（append 尾部 + build_seq 递增），
  旧 key 的 selector 被输出覆盖，新 key 插入；输出文件的所有 key 在输出流中按 key 有序，
  与旧 PMT 的 merge 保持单调。分区内旧文件之间的排序由 I1 保证，selector 只需指向最新
  文件，无需比较 seq。
- **快照**：门禁 `sequence >= build_seq`；更旧快照回退全量 merge（I9）。
- **tombstone**：owner 记录可能是 tombstone；DBIter 语义不变（I7）。
- **range tombstone**：由 evidence/wrapper 独立处理（I4）。
- **发布**：PMT 与文件在同一批次、同一 `next` 快照上更新；`Clone()` COW 不可变（I6）。

### 9.2 测试计划

- **差分主测**（必做）：在 `db/epoch/epoch_new_path_test.cc` 增
  `MergeTableRangeReadDifferential`：同一数据集上，随机区间分别走 PMT 路径与
  `ignore_range_deletions=false` 全量路径，比较完整结果（key/value/seq 序）；覆盖：
  flush-only、scatter 后、sink 后、reopen 后、单 slot/满 slot、跨 level 覆盖、
  point tombstone、range tombstone、空区间、边界相等、多 route（hash/ordered）、
  `num_tables=1/64`。
- **不变量单测**：selector 覆盖每个去重 key；anchor 二分与逐 key 扫描一致；
  `slot_count == PartitionFiles`；COW 后旧快照的 PMT 不变；洞/重建后查询一致。
- **故障注入**：PMT side block 解码失败 → 回退且指标 +1；install 失败/回滚不泄漏；
  `InjectSideBlockFailure`（`cc:3118-3120`）机制复用。
- **恢复**：`FlushAndReopen...`/`FlushedKeysStayFastAcrossScatterSinkAndReopen`
  （`:67`、`:213`）扩展为 reopen 后 PMT 可用且结果一致；损坏属性→回退。
- **压力**：`RecencyIsStageDepthFirstThenEpochNumber`（`route_projection_test.cc:825`）
  类测试扩展到 PMT 的 slot 时序；并发 install/snapshot 与 `RefreshReadViews` 三处
  发布点（`epoch_engine.cc:1368`、`1628`、`7650`）。
- **兼容**：旧 MANIFEST/SST（无 PMT 属性）打开 → incomplete → 全量路径，不报错。

---

## 10. 与现有实现的接线点

| 位置 | 改动 |
|---|---|
| `table/epoch_slab/partition_merge_table.{h,cc}`（新） | PMT 结构、编码/解码、merge、anchor 二分、位打包、DebugString |
| `table/epoch_slab/route_side_block.{h,cc}` | 新增 kind/section（若走 side block 方案 A），复用 CRC/顺序校验框架 |
| `db/epoch/epoch_partition_index.{h,cc}` | `EpochSnapshot` 增加 COW `partition_tables_`（与 `levels_` 平行）；`RemoveOldestSsts`/`AppendSst` 时同步；`RefreshReadViews` 填 `RouteReadView::pmt[level]` 与 `pmt_complete` |
| `db/epoch/epoch_engine.cc` | flush：`ApplyOneFlushDeltaLocked`（`cc:1855-2297`）生成/更新 PMT(0,0)；scatter/sink：`ApplyTaskDelta`（`cc:6493-7014`）更新父子分区；`ApplyOneCompactionDeltaLocked` facts 一致性检查（`cc:1296-1335`）扩展；`Recover`（`cc:7138-7663`）装载 delta |
| `db/epoch/epoch_engine.h` | `MetadataPatch`（`h:241-264`）增加 pmt delta 通道；metrics（`pmt_slots_opened`、`pmt_fallbacks`、`pmt_bytes` 等） |
| `db/db_impl/db_impl.cc` | route-local 分支（`~2088-2284`）按门禁选择 PMT 迭代器；保留现有路径为 fallback |
| `db/version_set.{h,cc}` | 无需新成员（PMT 挂在 `EpochSnapshot`）；若方案 B 则扩展 `ProcessManifestWrites` facts 门禁（`version_set.cc:5196-5200`） |
| `db/epoch/epoch_types.h` | slot/文件 recency 辅助（复用 `EpochFileNewerThan`，`types.h:73-90`） |
| `tools/db_bench_tool.cc` | 新增指标输出：每 seek 打开 slot 数、PMT 命中/回退、PMT 内存；基准脚本沿用 §11.9 |
| `db/epoch/epoch_new_path_test.cc` | 差分/不变量/恢复/故障测试（§9.2） |

---

## 11. 风险与备选

1. **收益依赖 owner 偏斜**：若每层窗口内多个 slot 有主，收益退化为“打开文件数仅从 Σ 全部
   降到 Σ 有主”，可能不显著。→ **M0 门槛前置**，不达标即停。
2. **维护复杂度**：slot 洞/宽度增长/COW/恢复一致性。→ 表作为可重建缓存；失败一律
   fallback；分阶段落地。
3. **内存**：极端 H×N 与 anchor 未压缩时偏大。→ anchor 前缀 + front-coding；
   只对 `PartitionFiles.size() >= 2` 的分区建表。
4. **快照读回退**：混合长事务快照场景可能频繁回退。→ 指标监控；v2 version mask。
5. **与 Cuckoo 功能重叠**：维护两套归属可能重复。→ 长期可让 PMT 的 per-route 视图
   成为定位器的 rebuild 输入；v1 保持解耦。
6. **写路径 install 延迟**：每 flush 的 PMT delta O(输出 keys)。→ 只追加、不 materialize；
   后台重建。
7. **备选方案**：
   - *sparse resident overlay*：只记录“最新版本在 stage 的 key 列表”（无顺序位图），
     实现小但无法逐层定位 owner，且依赖 Cuckoo 完整性；
   - *纯 compaction GC*：不做读路径表，仅在 compaction 时用“merge-only-owner”跳过 stale
     读——收益只在重写之后体现，且需要同样的归属信息（PMT 的前身）；
   - *partial-queue drain*：已否决（§11.8）。
   PMT 是唯一同时覆盖“读加速 + compaction 信息”且对现有架构侵入可控的方案。

---

## 12. 实施计划

### 12.1 M0：可行性测量（1–2 天，必须先做）

目标：在现有 DB 上离线测量真实 owner 分布，给出 go/no-go。

- 工具：`epoch_new_path_test` 新增 probe（或 `tools/` 小工具），输入现成 DB
  （如 `/tmp/opencode/gdb/parity/e_gate_1t`、`p3_be/*`），对每个非 bottom 分区：
  - 用 key-only 迭代器（stripped value）做 k 路 merge，得到 D(L,p) 与每 key 的 owner
    slot（按 PartitionFiles 旧→新覆盖）；
  - 按 64-key 段统计：`#slots with owner>0` 的直方图；每 slot 的 stale 记录占比；
  - 预测每 seek 打开文件数（窗口 = 100 keys，8 线程随机 seek 分布）。
- 输出：`segment_owner_slots_p50/p90`、`projected_open_files`、`stale_ratio_per_slot`。
- **Go 门槛**：≥60% 段 `#owner slots == 1` 且 ≥90% 段 `#owner slots <= 2`，且
  `projected_open_files <= 0.5 × 现状`。不达标 → 只保留 §7 的 compaction 统计路线，
  停止读路径实现。

### 12.2 M1：内存 PMT（单层，level0）

- 实现 `partition_merge_table.{h,cc}` 与单测；flush 生成/更新 PMT(0,0)；
  route-local 只对 level0 用 PMT（回退路径保留）。
- 验收：差分测试（level0 场景）+ 全量测试不回归。

### 12.3 M2：多层读路径 + 增量维护

- scatter/sink 的 PMT 更新；多层组合迭代器；指标 + 基准。
- 验收：e_gate/e_hash seek ≥ 2× 现状（目标接近 leveling）；差分全绿。

### 12.4 M3：持久化与恢复

- side block kind + `Recover` 装载；损坏回退；reopen 集成测试。
- 验收：reopen 后 PMT 命中且结果一致；恢复时间不显著增加。

### 12.5 M4：compaction 集成

- 统计指标（stale_ratio/owner 集中度）；`epoch_partition_table_driven_sink` 开关；
  index-driven GC 的 watermark 门禁与实现。
- 验收：开关关闭时行为与 §11.9 完全一致；开启后 partial queue 下沉的收益/写放大数据。

### 12.6 M5：优化（可选）

- sparse escape 点查、delete 位图、version mask（旧快照加速）、anchor 压缩。

---

## 13. 验收标准

- 正确性：§9.2 全部通过；release/debug/ASan 三套构建；`epoch_new_path_test` 78+、
  `route_projection_test` 30、`route_handle_index_test` 18 全绿。
- 性能（§11.9 同脚本同参数）：
  - e_gate/e_hash `seekrandom` ≥ 2× 现状，且不低于 leveling 的 80%；
  - e_ord 不回退（≥ 1.2M）；
  - `readrandom`/`multireadrandom` 不回退超过 5%；
  - Get fallback 计数不恶化。
- 资源：PMT 内存 ≤ 数据量 5%（单 route 4.25M keys 场景实测）；
  flush install 延迟增量 < 5%（p99）。
- 可运维：`pmt_bytes`、`pmt_fallbacks`、`pmt_slots_opened` 指标齐全；无表/损坏可观测。

---

## 14. 开放问题

1. 编码宽度：稳态每分区 slot ≤ fanout，但瞬时可达 2×fanout（观测 7 > 4）——
   接受 3 bits 声明宽度，还是引擎侧限流保证 2 bits？（限流要动调度，本期倾向接受 3 bits。）
2. 持久化形态：方案 A（per-file delta side block，可重建）vs 方案 B（per-partition
   MANIFEST facts，读取快但写放大）——建议 A，B 视 M3 实测再定。
3. 快照支持：是否投入 v2 version mask，还是长期回退全量？（参考生产快照频率。）
4. 与 Cuckoo 的合并节奏：PMT 是否直接承载点读归属（替代 locator），还是保持独立？
5. partial-queue 数据驱动下沉是否最终开启默认？需要单独评审写放大与语义不变式。
6. M0 若 owner 不偏斜，是否转向 `index-driven GC`（§7.3）作为主收益路径？




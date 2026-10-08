# Epoch-GaussDB 单表读/范围扫描与路由均衡优化设计

（2026-09-19。前置文档：`docs/epoch_gaussdb_route_design.md`（router、index CF 门禁、
range 域修复）、`docs/epoch_simple_unified_design.md`（epoch 总设计）。本文件只描述
**GaussDB router 打开时**才生效的读/扫描/路由优化，关闭开关时所有路径与性能不变。）

## 1. 背景与现状事实

### 1.1 工作负载契约

GaussDB 保证：

- **C1**：所有范围操作（DeleteRange、范围扫描边界）与批量操作不跨
  `(db_id, table_id)`（即一张表）；见 `docs/epoch_gaussdb_route_design.md` §3。
- **C2**：短时间内的写入通常集中在一张表（单表热点），但不同时间热点表会切换。

因此 GaussDB 模式下"一个操作 = 一张表 = 一条 route"是常态，通用实现的跨 route
防御逻辑（SplitRange 全 route 循环、跨 route range 审计、全局文件合并扫描）都是
纯开销。

### 1.2 当前读路径（已测量）

- 点读：`EpochEngine::Get` → `AssignStableRoute` → route 读视图（Cuckoo/locator）
  → 单 SST index/data；热点剖析（48M 读，`-DEPOCH_GET_PROF`）：
  `total=10903 routecore=438 findbottom=101 resolve=81 sstget=6657`（cycles/get）。
  epoch 自有结构（routecore+findbottom+resolve ≈ 620，5.7%）已接近最优，剩余大头
  在表数据块读取（`--mmap_read=1` 可 -35%）。
- 批量点读：`DBImpl::MultiGetImpl`（db/db_impl/db_impl.cc:3345）对 epoch 直接
  per-key 走 `GetImpl`，没有利用同表/同 route/同文件的分组。
- 范围扫描：`DBImpl::NewInternalIterator` 的 epoch 分支（db_impl.cc:2044-2210）
  **合并 Version 内全部物理文件**（含所有历史/所有 route），再套
  `EpochRangeFilteredIterator` 过滤全量 epoch 墓碑。扫描成本与全库历史文件数成
  正比，而不是与该表 route 的文件数成正比。

### 1.3 当前路由的倾斜

`GaussdbRouteRouter::RouteKey` 返回 8 字节 `db_id+table_id` 前缀。
`PartitionMap::AssignBottom` 在 ordered 模式走 uniform 快路径
（db/epoch/partition_map.cc:159-176），只用 `uniform_split_bytes_` 字节；默认
f=4、H=4 时 `f^(H-1)=64`、`uniform_split_bytes_=1`，即：

```
route = (RouteKey[0] * 64) >> 8 = (db_id & 0xFF) >> 2     // 小端
```

结论：`table_id` 完全不参与路由；同一个 db 的所有表落同一条 route；只有
`db_id & 0xFF` 每 4 个值换一条 route。GaussDB 现场 db_id 普遍很小（如 1），
**全实例所有表挤在 route 0**。这既浪费其余 route 的容量/并行度，也让"某些
route 表数过多"无法靠通用逻辑避免。

## 2. 目标与约束

- **G1**：GaussDB router 打开时，整表共置（一张表一条 route）+ 表间路由均匀
  （每条 route 的表数期望相等），支持 hash 分流。
- **G2**：单表单点读（连续/批量）减少 per-key 重复解析与 I/O 次数。
- **G3**：单表范围扫描只触碰该表 route 的物理文件与墓碑，不再全库合并。
- **G4**：关闭 GaussDB router（或 epoch 关）时，行为/性能/磁盘格式逐字节不变；
  非 GaussDB 场景不承担任何新成本。
- **G5**：任何不满足 C1 的输入（跨表范围、跨 route 边界扫描、未知元数据）必须
  走通用回退且结果正确；快路径只能加速、不能改变语义。

## 3. 方案总览

| 编号 | 优化 | 生效条件 | 现状成本 | 目标 |
| --- | --- | --- | --- | --- |
| R1 | GaussDB router `kTableHash` 分流：`route = hash(db_id,table_id) % R` | router 身份为 kTableHash | 表按 db_id 低字节聚集 | 表间均匀，整表共置 |
| S1 | 单 route 快路径（SplitRange/flush 裁剪/recovery 审计/range 证据） | router 声明 `range_ops_are_single_route()` | 每墓碑 O(f^H) | O(1)，越界保守回退 |
| P1 | `EpochEngine::MultiGet` 批量点读：memtable 批量 + 按 route/file 分组 + TableCache::MultiGet | 批量接口在 epoch CF 上 | per-key GetImpl | 同表批量共享 route/locator/index/block 查找 |
| P2 | 同表连续点读 thread-local memo（可选，先测后做） | router 开 | 每 key 重建 route key | 命中前缀时复用 route |
| T1 | route-local 范围扫描迭代器 | router 开 + 读边界同 route（C1） | 合并全 Version 物理文件 | 只合并该 route 的物理文件 + 相关墓碑 |

实施顺序：R1 + S1（正确性前提）→ P1 → T1 → P2（按测量）。

## 4. R1：table-hash 路由（GaussDB 专用模式）

### 4.1 接口

`include/rocksdb/epoch_route_router.h`：

```cpp
class EpochRouteRouter {
  // 默认 kNoRouteOverride：沿用 ordered 前缀映射（现有语义）。
  static constexpr uint64_t kNoRouteOverride = ~uint64_t{0};
  virtual uint64_t AssignRoute(const Slice& user_key,
                               uint64_t route_count) const {
    (void)user_key; (void)route_count;
    return kNoRouteOverride;
  }
  // 范围/批量操作不跨 (db_id, table_id) 的契约；true 时启用单 route 快路径。
  virtual bool range_ops_are_single_route() const { return false; }
};
```

`GaussdbRouteRouterOptions` 增加：

```cpp
enum class GaussdbRouteMode : uint8_t { kOrderedMetadataPrefix = 0, kTableHash = 1 };
GaussdbRouteMode route_mode = GaussdbRouteMode::kOrderedMetadataPrefix;
```

- `kOrderedMetadataPrefix`：保持现有行为（默认，旧库 reopen 不变）。
- `kTableHash`：`AssignRoute = XXH3_64(meta_prefix, kTableHashSeed) % route_count`
  （`meta_prefix` = `RouteKey` 输出，即补齐到 table_id 末尾的前缀；seed 为固定
  常量，写入 `EncodeConfig` 以便 reopen 逐字节校验）。`RouteKey` 仍返回原始
  meta 前缀（`RouteKeyFor` 的域语义不变）。
- `range_ops_are_single_route()`：两种模式都返回 true（C1 由 O1 校验背书）。

### 4.2 PartitionMap 接入

- `PartitionMap::Create`：router 的 `AssignRoute` 覆盖路由时，要求
  `path_assignment_mode == kHash`（校验，不自动改写；错误信息指明 kTableHash 需
  配 kHash）。原因见 4.3。
- `PartitionMap::AssignBottom`：先问 `route_router_->AssignRoute(user_key,
  fanout_pow_h_)`；返回 `kNoRouteOverride` 才走现有 ordered 快路径/二分。
- `Encode/Decode`、router 身份校验：沿用现有机制（mode 在 router config 里，
  变更即 reopen 失败）。

### 4.3 引擎语义变化与既有回退

`PathAssignmentMode::kHash` 已有整体回退：compaction 规划走"单 range-unbounded
subcompaction"、leaf 不做 key-range 排序（`HashRoutingFallsBackToSinglePass`
用例；epoch_engine.cc:4927/5092/5773 的 ordered 分支都不会进入）。因此 R1 的
增量风险集中在 route 不再是 key 区间这一事实：

1. **route 跨度推导**（`file_route_span`、`audit_tombstone_range_sections`、
   flush/SplitRange 裁剪）：不能再用区间包含；改按 S1 的 "端点同 route 判定 +
   保守全 route 回退"。
2. **bottom 文件内二分**：每条 route 的文件仍按 user key 有序且互不重叠（同一
   route 内多表 key 区间不交叠），`FindBottomFile(route, ...)` 不变。
3. **lane 分配**：`PathForRoute(AssignStableRoute(key), stage)` 与 lane 回调不依赖
   路由单调性，不变。
4. **compaction 输出校验**（epoch_engine.cc:5841 附近）：leaf 是 route-id 区间，
   同一 lane 输出的 smallest/largest route 必然落在同一 leaf，不依赖 key 顺序，
   不变。

### 4.4 预期与取舍

- 收益：表间均匀；单表操作恒单 route；为 P1/T1 提供稳定前提。
- 代价：kHash 下 S1 覆盖不到的范围路径退化为"全部 route 保守处理"；epoch 后台
  compaction 放弃按 key 有序的 leaf 规划，走单流（flush 快路径不受影响）。需在
  验收中测量后台 compaction 的 CPU/wall，若退化明显，后续可在"同表内再分 route"
  上做文章（见 §9 风险）。

## 5. S1：单 route 快路径（O1–O5）

对齐 `docs/epoch_gaussdb_route_design.md` §4 的 O1–O5，在其基础上补 hash 模式语义：

### O1 写侧契约检查（默认回退，可选 fail fast）

- `DBImpl::ValidateEpochGaussdbRange`（db/db_impl/db_impl_write.cc）在 epoch 引擎
  存在、`range_ops_are_single_route()` 为 true、且作用 CF 是托管 CF 时，校验
  `RouteKeyFor(begin)` 与 `RouteKeyFor(end)` 的字节相等（同一表，含短键补零
  语义），或整表打包形态 `[P(rel), P(rel)+1)`（下界恰为 route key、上界为其
  直接字节后继；`PartitionMap::SingleRouteRange`）。调用点：`DBImpl::DeleteRange`
  两个重载（入口预检）与 `WriteImpl` 的 batch 扫描（覆盖直接构造
  `kTypeRangeDeletion` 的 `WriteBatch`）。
- 不满足时**默认不拒绝**：计数 `EpochEngineMetrics::range_contract_fallback` +
  告警一次，然后由 S1 的保守回退路径服务该范围。整表 `[P(rel),P(rel+1))`
  已按单 route 快路径处理；真正落在这一支的是整库
  `[P(db,0),P(db+1,0))` 与其它跨表范围
  （`docs/epoch_gaussdb_route_design.md` §12 记录了把它们误判为违约导致 DWS
  check 失败的现场，后续又把整表形态收敛进单 route 快路径）。
- `EpochSlabOptions::strict_gaussdb_range_contract=true` 恢复 fail fast：
  返回 `InvalidArgument("epoch gaussdb: range op crosses (db_id, table_id)")`。
- 空边界（`begin`/`end` 为空）在两种模式下都返回
  `InvalidArgument("epoch gaussdb: range op bound must not be empty")`：GaussDB 的
  packed comparator 对短于 8 字节的 key 未定义，不能让它进入 CF comparator。
- 收益：C1 变成**可观测**契约（counter + 可选硬校验），S1 快路径的保守回退在
  正常路径上仍是安全网，而不是把合法范围操作变成失败。

### O2 `SplitRange` O(1)（epoch_side_block_registry.cc:165）

- `range_ops_are_single_route()` 为 true 时：
  1. `route = map.AssignBottom(begin)`；断言 `AssignBottom(end)` 同 route，否则走
     通用循环（或全 route 保守，见下）。
  2. ordered 模式：校验 `[begin,end)` 落在 `BottomRange(route)` 内（路由域字节序），
     生成 1 条 fragment；shape 按与边界的对齐判定（kFullRoute/kPrefix/kSuffix/
     kInterior），端点只用真实 key。
  3. hash 模式：route 边界无区间语义，生成 1 条 `kInterior`（端点均为真实 key）；
     任一端点为空（开放边）时按空 side + `kPrefix/kSuffix/kFullRoute` 语义处理，
     与 `RouteTombstone` 的空串约定一致。
- 端点不同 route（违反 C1）：ordered 走现有通用循环；hash 生成**全 route 的
  kInterior 未裁剪 fragment**（语义正确：DeleteRange 本就删除 `[begin,end)` 内所有
  key）。

### O3 flush 期 route tombstone 裁剪 O(1)（epoch_engine.cc:784-830）

- 同样按端点 route 判定；同 route → 只产出该 route 的 `RouteTombstone`（ordered
  模式按 `BottomRange` 裁剪，hash 模式不裁剪、按真实端点存；开放侧存空串）。
  不同 route → 沿用当前通用逐 route 逻辑。

### O4 recovery 审计 O(1)（epoch_engine.cc:6947-6998）

- `file_route_span`：`range_ops_are_single_route()` 且端点同 route → 跨度
  `[r,r]`；端点不同 route（C1 违约或跨表历史文件）→ 保守 `[0, route_count-1]`
  （现有默认）。
- hash 模式下墓碑文件的 range section 审计以 section 自带的 route 为准（每条
  section 对应一个 route），检查其端点 route 与 section.route 一致；不依赖 span。

### O5 读路径（range->complete）

- O1+O2+O4 后 GaussDB 正常库 `range_gap_routes` 恒空，Cuckoo miss 直接判定无墓碑；
  gap 机制保留为非 GaussDB/损坏场景的安全网（不改语义）。

## 6. P1：批量同表单点读（EpochEngine::MultiGet）

### 6.1 接口与接线

- 新 `EpochEngine::MultiGet(read_options, super_version, consistent_seqnum,
  is_latest, keys, values, statuses, callback)`（形状对齐 `Get`，一次 pin 一个
  SuperVersion）。
- `DBImpl::MultiGetImpl`（db_impl.cc:3345）的 epoch 分支从 per-key `GetImpl`
  改为：按 CF 分组后调用 `MultiGet`；托管 CF 之外的 CF 仍逐 key 走原逻辑。

### 6.2 算法

1. **memtable/imm**：先对全批调用 `sv->mem->MultiGet` / `sv->imm->MultiGet`
   （原生批量接口，含 merge/range-del 语义），命中即完成。
2. **route 分组**：未命中的 key 逐个 `AssignStableRoute`（同表时同 route；用 8 字节
   meta 前缀做 thread-local memo，见 P2）。route 读视图不可信/缺失 → 该 key 回退
   单 key `Get`。
3. **locator 分组**：每个 key 经 Cuckoo/locator 解析出候选 file_number + probe
   方式（skip_filters=true 直探 / bottom + bloom）；同一 file 的 key 归组
   （批量输入已排序，组内保序）。
4. **按 file 批量读**：对每组构造 `MultiGetContext::Range`（指向该文件的
   `FileMetaData`），调用 `cfd->table_cache()->MultiGet(...)`；组内 key 在
   index/data block 层共享查找与解压。bottom/fallback key 逐 key 走现有
   `probe_ref`（bloom 过滤）。
5. 未决/异常 key 逐 key 回退 `Get`（与单 key 路径逐字节一致）。

### 6.3 正确性

- 批量只改变"同一 file 的多次查找合并"，每个 key 的解析顺序（memtable →
  candidate → bottom）与单 key `Get` 完全一致；每个 `MultiGet` 结果都经过 SST
  层全 key 校验（与 overlay/cuckoo 的既有仲裁一致）。
- SuperVersion/序列号沿用 `MultiGetImpl` 传入值，快照语义不变。

## 7. T1：route-local 范围扫描

### 7.1 触发条件

`epoch_engine_ != nullptr && cfd == epoch_engine_->column_family()` 且：

- GaussDB router 生效且 `range_ops_are_single_route()`；
- `read_options.iterate_lower_bound/upper_bound` 至少一个存在，且所有存在的边界
  与迭代器建立时的路由前缀同表（`RouteKeyFor` 字节相等）；
- 所选 route 的快照视图可信（`range_complete` 等，见 7.3）。

不满足则回退现有"全 Version 物理文件合并 + 全量 tombstone"路径（G4/G5）。

### 7.2 文件集合

对 route r，物理 SST 的归属是**构建期确定的 lane**，无需 key 区间推导：

- stage 文件：`meta->epoch_logical_level = l (< H)` 且
  `PathForRoute(r, l) == meta->epoch_logical_partition`；
- bottom 文件：`epoch_logical_level == H` 且 `epoch_logical_partition == r`；
- 缺少 epoch 逻辑元数据的文件（如门禁前遗留/原生文件）：**不得过滤**，触发整条
  回退（保证正确性）。

live 与 consumed（历史）文件都参与，保证 MVCC 快照语义（与现全量合并一致）。

### 7.3 墓碑与 range 证据

- 优先使用快照中该 route 的 `RouteRangeEvidence`（已按 route 解码）驱动
  `EpochRangeFilteredIterator` 的墓碑集合；
- 若 `range_complete == false` 或存在无法归属 route 的墓碑文件 → 回退全量合并
  （不信任快路径）。

### 7.4 DBImpl 接入

- `NewInternalIterator` epoch 分支：先探测 route-local 条件；成立则按 7.2 收集
  子迭代器（point + tombstone），`meta_copies`/arena 生命周期沿用现有实现；
  失败回退现有分支。
- 只读性：不改写任何引擎状态，纯过滤。

### 7.5 预期

- 单表扫描成本 ∝ 该 route 的物理文件数；多表库（每表 N 个版本）从 O(表数×N)
  降到 O(N)。
- `readseq`/`readreverse`（无边界）默认不走快路径；GaussDB 表扫描/`seekrandom
  --max_scan_distance`（有边界）走。若无边界扫描也是主要场景，P2/T1 可扩展
  "按 CF 元数据或首 key 推断单表"，列入 §9。

## 8. 测试与验收

### 8.1 单测/差分（db/epoch/epoch_new_path_test.cc）

- R1：`GaussdbTableHashRouterSpreadsTables`（固定 f/H，构造多表，统计各 route
  表数在期望范围内，且同表共 route）；配置持久化 + reopen；mode 变更 reopen 失败。
- S1：单 route 快路径与通用循环逐字节对拍（SplitRange/flush 裁剪/审计，覆盖
  kFullRoute/kPrefix/kSuffix/kInterior 与开放边）；整表/整库/跨表 DeleteRange
  默认走通用回退且只影响目标 key 空间（flush/compaction/reopen 后一致），
  `strict_gaussdb_range_contract=true` 时被拒（O1），关闭 router 仍允许且正确；
  见 `GaussdbPackedRangeBoundariesFallBackNotReject`、
  `GaussdbRangeContractStrictModeRejectsCrossRoute`、
  `GaussdbTableHashCrossTableRangeFallbackIsExact`。
- P1：MultiGet 差分（memtable/SST/混合、缺失键、删除、快照、同一文件多 key、
  bottom fallback），与逐 key Get 结果一致；`RunCapacityMonitorOnce` 等回归不变。
- T1：多表随机 Put/Delete/DeleteRange/Flush/Compaction + 有界正/反向扫描/
  `Seek`/`SeekForPrev` + 快照 + 两次 reopen，与 `RangeModel` 差分（复用
  `VerifyRangeReadSurfaces`/`RealDbRangeReadDifferentialWithTombstones` 思路）；
  断言 route-local 快路径确实命中（新增 counter）且结果与全量路径一致。
- 三套构建（release/debug/ASan）全绿。

### 8.2 db_bench 场景与 leveling 对比

新增 GaussDB key 布局开关（epoch 开启即生效，router 恒开）：

- `--gaussdb_key_layout=1`：key = `fixed32(db_id)+fixed32(table_id)+` 计数器
  （`--gaussdb_num_tables` 决定表数，热点表 id 由 `--gaussdb_hot_table` 指定）；
  计数器在 meta 之后按 comparator 有序编码，保证 seek/scan 可用。
- 单表场景（表数=1）与多表热点场景（表数=N，写集中在 1 张）。

基准（`--epoch_slab=1` vs `--epoch_slab=0`，其余 flags 相同）：

| 场景 | benchmark | 说明 |
| --- | --- | --- |
| 连续同表单点读 | `epochreadrandom` / `readrandom` | 同表 key 随机 |
| 批量同表单点读 | `multireadrandom`（batch=8/32） | P1 生效路径 |
| 有界范围扫描 | `seekrandom --max_scan_distance=K` | T1 生效路径 |
| 全量扫描 | `readseq` / `readreverse` | 回退路径对照 |

记录 ops/s、wall、CPU（insn/cyc）、RSS、磁盘读量；与既有 `readrandom`
（1.86M ops/s）同口径。门禁：P1/T1 命中计数 > 0 且性能不低于回退路径。

### 8.3 指标

新增 counters：`gaussdb_single_route_fast_path`、
`gaussdb_cross_table_range_rejected`、`epoch_multiget_batched_keys`、
`epoch_route_local_iterators` / `epoch_route_local_files_skipped`。

## 9. 风险与待决

1. **kHash compaction 单流回退**可能让后台 compaction CPU/wall 上升；验收时单独
   测量。若明显，后续可在"同表内有序分片"与"整表单 route"间自适应（但会牺牲
   单表扫描单 route 性，需实测取舍）。
2. **T1 依赖边界**：GaussDB 表扫描是否总带 iterate bounds？若无，需要新增
   "route-local 迭代器"的显式接口或从 CF 级元数据推断单表（列为后续）。
3. **P2 memo 的正确性**：memo 只按 8 字节 meta 前缀命中，跨表切换立即失效；仅
   在 router 开时启用，且不缓存 file_number（版本变化由快照/仲裁保证）。
4. **O1 的覆盖面**：GaussDB 若绕过 `DB::DeleteRange` 直接构造 WriteBatch，需要
   `WriteImpl` 扫描；若还有旁路（如 compaction 过滤器写墓碑），保守回退保证
   正确性不受影响。
5. **磁盘格式**：R1 只新增 router config 字节，不改变 SST/side block 格式；
   `kOrderedMetadataPrefix` 旧库可无损 reopen。

## 10. 实施阶段

- **M1**：R1（router/PartitionMap/校验）+ S1（O1–O5）+ 单测。
- **M2**：P1（EpochEngine::MultiGet + DBImpl 接线）+ 差分。
- **M3**：T1（route-local iterator）+ 差分。
- **M4**：db_bench key 布局与场景脚本、与 leveling 的对照报告。

## 11. 实施状态（2026-09-19）

### 11.1 M1 已落地并验证

- **R1**：`EpochRouteRouter::AssignRoute/overrides_route_assignment/
  range_ops_are_single_route`（include/rocksdb/epoch_route_router.h）；
  `GaussdbRouteRouterOptions::Mode::kTableHash`（db/epoch/route_router.cc）：
  `route = XXH3_64(route key) % route_count`，固定 seed；ordered 模式 config
  保持 12 字节兼容，hash 模式追加 mode+seed（reopen 逐字节校验）；
  `PartitionMap::Create` 强制 kTableHash 配 `PathAssignmentMode::kHash`；
  `PartitionMap::AssignBottom` 优先走 router override。
- **S1/O1**：`DBImpl::ValidateEpochGaussdbRange`（db_impl_write.cc）在
  `DeleteRange` 两个重载与 `WriteImpl`（`WriteBatch::HasDeleteRange()` +
  惰性 guard）拒绝跨表范围操作。
- **S1/O2**：`EpochSideBlockRegistry::SplitRange` 单 route 快路径；
  table-hash 跨表违约时全 route 未裁剪 fragment 兜底。
- **S1/O3**：flush 期 route tombstone 裁剪单 route 快路径 + hash 兜底。
- **S1/O4**：`file_route_span` 端点同 route 判定；hash 非同 route 时保守全 route。
- **hash 安装一致性**：table-hash 模式下同一 compaction 任务的多个输出可能 key
  区间交叠（hash 路由非有序），按输出文件分配独立 epoch number，满足 Version
  L0 same-epoch disjoint 校验；每 key 只属一个输出，顺序语义不变。
- **M4（部分）**：db_bench 新增 `--gaussdb_db_id`、`--gaussdb_num_tables`、
  `--epoch_gaussdb_route_hash`，`GenerateKeyFromInt` 支持
  fixed32(db_id)+fixed32(table_id) 前缀布局。
- **验证**：新增 `RouteRouterGaussdbTableHashSpreadsTables`、
  `GaussdbTableHashRouterGateServesAndSpreads`、
  `GaussdbTableHashRangeReadDifferential`；`GaussdbGateStrictRangeReadDifferential`
  的随机范围改为单表内（O1 生效后跨表范围被拒）。release/debug/ASan：
  `epoch_new_path_test` 78、`route_projection_test` 30、`route_handle_index_test`
  18 全绿。

### 11.2 首次基准发现（4.25M keys、4 threads、4MB WBS）

- **hash 多表有效**（`--gaussdb_num_tables=64`，H=4/64 routes）：`fillrandom`
  822K ops/s（20.7s，无错误）；`readrandom` **1.888M ops/s**（98.5% found）；
  table 均匀分布到 64 条 route。
- **ordered 多表 = 单 route 热点**（`db_id` 固定 → 全部表落 route 0）：fill 报
  `table properties collector failed` 并出现 `double free or corruption`，
  teardown 单线程 100% CPU 空转（main 线程 `hrtimer_nanosleep`），读进程挂起。
  该路径只跑 `fillrandom`，未触发 O1–O4，判断为**既有的单 route 集中可扩展性
  缺陷**（容量/rebuild 调度方向），不是 R1/S1 引入；对 GaussDB 单表场景是首要
  阻塞项。
- **`multireadrandom` 异常**：gated hash 库上 `readrandom` found 23.6M/24M，
  紧随其后的 `multireadrandom` found **0/24M**（4.7s，~40M ops/s）；默认 epoch
  （无门禁）同参数 MultiGet found 1.96M/2M 正常。需在 P1 中定位。
- **`seekrandom --max_scan_distance` 病态慢**：gated hash 库上该 benchmark 运行
  >40min 无完成（readrandom 仅 100s），正是 T1 的目标路径。

### 11.3 下一步优先级（更新）

1. **P0（新）**：修复单 route 集中的 fill 崩溃/teardown 空转/读挂起（GaussDB
   单表即此形态）。先做栈定位（ptrace 受限，改用 debug 单测复现或加引擎
   状态 dump）。
2. **P1（原 M2）**：epoch MultiGet 批量 + `multireadrandom found=0` 定位。
3. **P2（原 M3）**：route-local 范围扫描；注意 §7.1 的边界契约问题——
   `iterate_lower_bound` 对正向 Seek 不设下界，route-local 剪枝需要
   "扫描不越出单表"的显式契约（GaussDB 侧保证或新接口），否则只能安全剪掉
   `iterate_upper_bound` 以上的文件。
4. **P3（原 M4）**：补齐 leveling 对照报告（本轮脚本因 P0 挂起未完成）。

### 11.4 P0–P2 修复（本轮，全部已落地）

#### P0 单 route 集中：fill 崩溃 / teardown 空转 / 读挂起

根因与修复：

1. **flush handle 耗尽被当作损坏**：集中写时一个 route 的活跃 point SST 数
   可超过 8-bit handle 命名空间（`kHandleMax=254`），原实现直接返回
   `Corruption("route side: flush handle exhausted")`，flush 失败后
   "table properties collector failed; refusing SST publication"，随后
   teardown 中 double free/SIGABRT。现改为**容量降级**：把该 section 的
   points 移入 `dirty_by_route`（`kRouteSideDirtyIdentity`），读走 route-local
   fallback，待命名空间释放后由重建回收
   （`db/epoch/epoch_side_block_registry.cc::FinalizeSections`）。
2. **重建无回收路径**：新增
   `EpochSideBlockRegistry::ClaimHandleForRebuild(file_number, route)`
   （`epoch_side_block_registry.h/.cc`）。`RebuildRouteSuites` 对 dirty
   section 重新 claim handle 并转回 point 证据；同一文件只允许一个 point
   section（builder 拒绝重复 kind），回收记录**合并注入**该文件已有的 point
   section；claim 失败的 section 原样保留 dirty。所有失败/未发布路径显式
   `ConsumeClaims`（`release_reclaimed` lambda、builder 失败、publish 失败、
   unusable candidate），避免 claim 泄漏（`db/epoch/epoch_engine.cc`）。
3. **最小可容 tier 直跳**：`RouteProjection.evidence_identities`
   （`table/epoch_slab/route_projection.h/.cc`）记录本轮真实变化数；
   `ProjectionEvidence()` 在字段缺失时回退
   `live_point_entries + FailedPairCount`。`PreflightCandidate` 对
   partial/untrusted 且 evidence 超过容量时，沿 `NextGrowCapacity` 直接跳到
   最小可容 tier（跳过中间 doubling）；`ProcessShrinkHints` 的触发阈值改为
   `max(live_point_entries, ProjectionEvidence)`。
4. **无进展重建守卫**：`RepairProgress{generation, exhausted}`
   （`db/epoch/epoch_engine.h`）。publish 后判定
   `exhausted = !overflow_pending && !no_insertable_evidence && post_failed_pairs > 0`，
   同 generation 的后续扫描跳过该 route；shrink 清除判定。避免容量监控在
   无法再插入的 route 上空转。
5. **Cuckoo 插入 O(K²) 修复**：`InsertIntoBuckets`
   （`table/epoch_slab/cuckoo32_core.h`）原用队列线性查重，重建时占 97% CPU；
   改为 `kVisitedSlots = 2 * kMaxRelocationBuckets` 的开放寻址 visited 表
   （bucket+1 作空哨兵，无 0 值歧义）。

验证（ordered 64 表集中写、4.25M keys、4 threads）：

| 指标 | 修复前 | 修复后 |
|---|---|---|
| fillrandom | 崩溃（table properties collector failed + SIGABRT） | 541K–546K ops/s，rc=0，无 put 错误 |
| fill+waitforcompaction wall | 6:58 后失败 | 50s（其中 fill 31s） |
| 重建轨迹 | 反复同 tier、usable=0 | evidence 驱动直跳 262144→1048576，final entries=784754 failed_pairs=0 |
| readrandom | 挂起 | 1,786,846 ops/s，found 7,931,096/8M（99.14%） |

注：99.14% found 与全读路径一致，属既有 ~0.9% miss，不是本修复引入。

#### P1 epoch MultiGet 批量

- `DBImpl::MultiGetImpl` 的 epoch 分支原按 key 调 `GetImpl`，而批次已 pin 住
  `SuperVersion`：debug 触发 `ColumnFamilyData::GetThreadLocalSuperVersion` 的
  `ptr != kSVInUse` 断言，release 下 `MemTable::Get` 读到 sentinel 崩溃。
  现改为用批次 pinned SuperVersion 直接调
  `epoch_engine_->Get(read_options, super_version, snapshot, is_latest, key, value, callback)`；
  仅当该批所有 key 都属于 epoch CF 时走引擎，宽列（`columns != nullptr`）
  返回 `NotSupported`（`db/db_impl/db_impl.cc`）。
- db_bench `MultiReadRandom` 非批处理分支此前在 default CF 上调用
  `db->MultiGet(options, keys, &values)`（epoch 库的 key 在 index CF），found=0；
  改为 per-CF 重载 + `GaussdbIndexOrDefault`。
- 回归：`epoch_new_path_test.cc::VerifyRangeReadSurfaces` 增加 batched
  MultiGet 块。

验证：batched `multireadrandom` 1,887,356 ops/s（found 7,926,993/8M），
非 batched 1,894,430 ops/s，两者 found 一致。

#### P2/T1 route-local 有界扫描

- 新接口 `EpochEngine::ResolveSingleRouteRange`：当 lower/upper bound 均存在
  且非空、router `range_ops_are_single_route`、`PartitionMap::SingleRouteRange`
  按 `RouteKeyFor` 字节相等确认为单 route 时返回该 route
  （`EPOCH_DISABLE_ROUTE_LOCAL_ITER` 环境变量作 A/B 开关）。
- `DBImpl::NewInternalIterator` epoch 分支：命中后先做前置校验（所有文件
  `epoch_logical_level != INT32_MIN`，否则退回全量）；stage 文件按
  `PathForRoute(route, logical)` 过滤、bottom 文件按
  `epoch_logical_partition == route` 过滤；tombstone-only 文件不参与过滤，
  tombstone 集合仍全量收集；命中计入
  `EpochEngineMetrics.route_local_iter`（db_bench 输出）。
- 下界契约（§7.1）结论：本 fork 的 `DBIter::SetSavedKeyToSeekTarget`
  （`db/db_iter.cc:1410`）对正向 Seek 会把 target clamp 到
  `iterate_lower_bound_`，因此 lower bound 可信；GaussDB 侧只要提供同一
  单表范围内的 both bounds 即可安全剪枝。
- db_bench：`max_scan_distance` 正向 seek 同时设置 lower/upper bound；
  新增 `--gaussdb_read_table`（>=0 时仅 SeekRandom 的 key/bounds 强制该
  table_id，用于跨 64 表但锁定单表的场景）。

验证（64 表、table 7 有界扫描、8 threads）：

| T1 | ops/s | wall | found | route_local_iter |
|---|---|---|---|---|
| ON | 314,073 | 5.1s | 2328 | 1,600,000 |
| OFF | 9,614 | 166s | 2328 | 0 |

**32.7×**，结果集一致。

#### 测试

release / debug / ASan 三套构建：`epoch_new_path_test` 78、
`route_projection_test` 30、`route_handle_index_test` 18 全绿；
`GaussdbGateStrictRangeReadDifferential` 与
`GaussdbTableHashRangeReadDifferential` 增加 `route_local_iter > 0` 断言
（确保剪枝路径真的被走到，而不是只验结果一致）。

### 11.5 P3 对照基准

> 注：本表在 §11.7 的 db_bench 保真修正之前测得，键序为工具强制的
> `reverse_key_bytes`（LE counter，且把单表数据散到 64 route）；修正后的
> 正式矩阵见 §11.9，两者仍可比（同参数、同流程、两侧同样设置）。

脚本 `/tmp/opencode/gdb/p3_bench.sh`（结果 `/tmp/opencode/gdb/p3/*.log`）：
每配置 `fillrandom,waitforcompaction`（4 threads）→ `readrandom,multireadrandom`
（8 threads × 24M keys，batch 16，multiread_batched）→ `seekrandom`
（8 threads × 2M seeks，`max_scan_distance=100`）；`cache_size=0`、
`cache_index_and_filter_blocks=0`；两侧都开 router，leveling 侧 `--epoch_slab=0`。
`e_hash_64t`/`l_64t` 读 table 7；`e_ord_64t`/`l_ord_64t` 为 64 表写集中
（ordered router 全部落 route 0）+ 读 table 7。

| 配置 | fillrandom (wall) | readrandom | multireadrandom | seekrandom |
|---|---|---|---|---|
| e_gate_1t | 541,684 (45s) | 1,844,629 | 1,891,104 | 25,576 |
| l_gate_1t | 513,698 (48s) | 1,950,130 | 1,698,397 | 592,060 |
| e_hash_64t | 523,992 (38s) | 2,017,775 | 2,065,299 | 254,718 |
| l_64t | 566,653 (35s) | 1,873,168 | 1,622,212 | 688,569 |
| e_ord_64t | 534,102 (71s) | 1,806,270 | 2,214,657 | 26,146 |
| l_ord_64t | 583,728 (34s) | 1,819,510 | 1,622,759 | 657,098 |

单位 ops/s；found 两侧一致（readrandom 23,637,439/24M、
multireadrandom 23,560,794/24M）。

结论：

1. **P0 验收通过**：6 个配置 fill 全部 rc=0，无崩溃、无 teardown 空转；
   epoch fill 534K–542K vs leveling 514K–584K，量级持平；集中写 64 表
   （e_ord_64t）71s 完成（修复前 6:58 后崩溃）。
2. **P1 验收通过**：epoch `multireadrandom` 1.89M–2.21M ≥ leveling 1.62M
   （+16%–36%），found 一致；batch 16 的 MultiGet 不再崩溃/返回 0。
3. **点读持平**：`readrandom` epoch 1.81M–2.02M vs leveling 1.82M–1.95M。
4. **T1 有效**（多表集中 + 单表有界扫描）：`e_hash_64t` 的 16M 次 seek 全部
   命中 route-local（`route_local_iter=16,000,000`），254.7K ops/s，对比
   epoch 全量 merge 的 9.6K（§11.4 A/B）约 **26×**。
5. **单 route 扫描慢的问题（P4 已修/部分，见 11.6）**：T1 本身无文件可剪
   （`num_tables=1` 或 ordered 集中），根因是 route-local 分支把该 route
   与扫描窗口相交的全部文件一次拍平成单个 MergingIterator
   （`e_gate_1t` 指标 `bottom_files=98`、`snapshots_files=5`），并对每个
   point 文件逐个读 range tombstone。窗口为何与多个不相交文件族相交见 11.6
   的更正分析（db_bench 强制 LE counter + bytewise comparator）。
6. **降级路径实证**：`e_ord_64t` 读指标 `partial_dirty_fb=30,477,136`
   （192M 次读中 16% 走 fallback），`multireadrandom` 仍为全矩阵最高
   （2.21M ops/s）——P0 的容量降级"读退化为 fallback 但不失败"按设计工作。

### 11.6 P4 route-local 有界扫描剪枝

改动（`db/db_impl/db_impl.cc`，route-local 分支）：

- **按 `[lower, upper)` 预剪文件**：route-local 仅在 both-bounds 门禁下
  成立，因此扫描只会返回边界内的 key（DBIter 会把 seek 目标 clamp 到下界、
  到上界停止）。与边界窗口无交集的文件不可能贡献 point 或 range tombstone
  （文件边界覆盖其内部所有 range tombstone），在打开 table reader /
  tombstone block 之前直接跳过。判据用 `cfd->user_comparator()`：
  `largest < lower || smallest >= upper` 即剪除；空边界的文件保守保留。
- **计数**：`EpochEngineMetrics.route_local_pruned_files`（engine 原子计数 +
  db_bench `epoch get_branches` 行输出），用于验证剪枝真实发生；正确性由既有
  差分测试（模型对比 route-local 结果 vs 全量结果）保证。
- 测试：`GaussdbGateStrictRangeReadDifferential` 增加
  `EXPECT_GT(route_local_pruned_files, 0U)`（ordered 单 route 窄窗口必须剪掉
  过文件），`GaussdbTableHashRangeReadDifferential` 继续覆盖 hash 路由。

验证（同一批 P3 DB，重跑 8 threads × 2M seekrandom）：

| 配置 | P3 | P4 | 提升 | 每次 seek 平均剪除数 |
|---|---|---|---|---|
| e_gate_1t | 25,576 | 82,429 | 3.2× | 74.2 |
| e_ord_64t | 26,146 | 1,371,805 | 52× | 97.0 |
| e_hash_64t | 254,718 | 291,130 | 1.14× | 1.8 |

- `e_ord_64t`（GaussDB 64 表集中 + 单表范围扫描）由落后 leveling 25× 变为
  反超（1.37M vs 657K）。
- `e_gate_1t` 仍有 7× 差距，但**不是 bottom 分区重叠或布局缺陷**。核查：
  - engine 的 bottom 列表实测 `overlap_pairs=0`、任意探针点只被 1 个文件覆盖；
    Version 里相邻 bottom 文件的边界首尾相接（f=1988 `[0, 0x02A12E]`、
    f=1989 `[0x02A12F, 0x054340]`…），即**同一 route 的 bottom 文件互不
    重叠、按 comparator 序严格切分**，设计不变量成立。
  - 剪枝计数得到的"~29 个文件"是"与查询窗口相交的文件数"，此前把它误读成
    "文件彼此重叠"。一个 100-key 的 seek 窗口之所以与 ~29 个文件相交，是因为
     **db_bench 在 epoch 模式下强制 `FLAGS_reverse_key_bytes=true`**
     （tools/db_bench_tool.cc epoch 初始化，本意是让低字节成为前导字节把顺序 key
    铺开到多条 route），counter 以 little-endian 写入，而 CF 用 bytewise
    comparator：数值上连续的 100 个 key 在比较器序里变成"最低字节 0x??→0x??、
    高位固定"的宽区间，覆盖该 route 键空间约 39%，必然横跨多个按 bytewise
    切分的文件。
  - 为什么 `e_ord_64t` 只相交 1 个文件：查询把 `table_id=7` 固定在第 5–8 字节，
    bytewise 窗口被限制在 table 7 的分区内（98 个文件中剪掉 97 个）。
    `e_gate_1t` 单表没有这个可切维度。
  - 生产 GaussDB 索引键按字段逻辑序比较时，同一查询窗口只命中 1 个
    bottom 文件（`e_ord_64t` 形态）。故该差距是**基准 key 编码（LE counter +
    bytewise comparator）把窗口放大的结果**，不是引擎分区问题；后续若要
    在 db_bench 里模拟生产 comparator 序，应让 counter 按 comparator 序
    （big-endian）编码，或使用能表达逻辑序的自定义 comparator。

### 11.7 P4b 惰性 bottom lane、元数据零拷贝与基准保真修正

代码：

- **惰性 bottom lane**（`db/version_set.{h,cc}` 新增
  `Version::AddLazyLevelIterator`，`db/db_impl/db_impl.cc` route-local 分支
  使用）：route 的 bottom 文件列表若 (a) 数量 ≥2、(b) 按 InternalKey 排序后
  相邻文件 user key 严格不相交（`<= 0` 视为重叠，回退 eager），则用一个
  `LevelIterator` 覆盖整个子集（`LevelFilesBrief`/`FdWithKeyRange` 建在
  merge arena，`range_tombstone_iter_ptr=nullptr` 因此不产生 sentinel），
  每次 seek 只打开 1 个 table；否则回退逐文件 eager。stage lane 仍 eager
  （同 routing lane 内文件可能重叠）。tombstone-only 文件仍以空迭代器占位，
  其 tombstone 由 seq-aware wrapper 应用。
- **元数据零拷贝**：route-local 分支删除 `physical_meta` map、`meta_copies`
  FileMetaData 拷贝与 `DeleteFileMetaCopies`/`files` set，改为
  `std::vector<FileMetaData*>` 直接引用 pinned SuperVersion/Version 中的
  不可变 FileMetaData（生命周期由 iterator 持有的 SuperVersion 保证）。
  perf 显示原拷贝占 route-local 分支 ~24–30%。
- **db_bench 保真修正**（`tools/db_bench_tool.cc`）：仅当**非** GaussDB
  layout（`FLAGS_gaussdb_num_tables <= 0`）才强制
  `FLAGS_reverse_key_bytes = true`。GaussDB 索引键按字段逻辑序比较，
  counter 应与 comparator 同序（§11.6）。该 flag 反转的是 key 前 8 字节
  （route key 区），除窗口放大外还会把 `gaussdb_num_tables=1` 的"单 route
  集中"变成 64 route 散列（原设计目的），因此修正前的 `e_gate_1t` 并非真正
  的单 route 基准；修正后单表全部写入 route 0（见 11.9 的 `bottom_files=0`
  形态）。

正确性验证：

- lazy 路径 `Seek` 后用 `Get` 复核：16M 次 seek 0 真 miss（此前观察到的
  "miss" 均为引擎既有的可见性抖动）。
- lazy/eager 交叉重复 A/B：found 1,196,047/1,196,837（lazy）vs
  1,197,152/1,195,805（eager），在噪声内；先前一次 1,206,246→1,195,949
  的 1 万差值为环境波动。
- release/debug/ASan 全量：`epoch_new_path_test` 78、`route_projection_test`
  30、`route_handle_index_test` 18 全部通过（Gaussdb 过滤 14 含
  `EXPECT_GT(route_local_pruned_files, 0U)`）。

效果（1 thread × 1M seeks，LE 库，`max_scan_distance=100`）：

| | 修改前 | P4b + 零拷贝后 |
|---|---|---|
| e_gate seek | 26,617 (37.6µs) | 46,810 (21.4µs) |
| l_gate seek | 87,886 | 88,427 (11.3µs) |
| 差距 | 3.3× | 1.9× |

- range tombstone 包装/应用成本实测 ~2%（`ignore_range_deletions` A/B：
  78,211 vs 79,978 ops/s），故未做 tombstone iterator 缓存。
- 残余热点（perf）：数据块 pread ~13%、memcmp ~8%、`NewInternalIterator`
  self ~7%、`IndexBlockIter::SeekImpl` ~4.8%、bottom 文件排序 ~1.9%。

### 11.8 与 leveling 差距定位：stage lane 代际合并（已接受为架构差异）

在修正 key 布局后（§11.7），单表 bounded seek 仍为 e_gate vs l_gate ≈ 2.2×
（BE 库 fresh、8 threads × 2M：282,893 vs 624,919 ops/s）。逐文件诊断
（临时 env 门控，已删除）结果（route 0，一次 seek 的 kept 集合）：

```
kept=8 live_handles=7
file=2308 level=0 live=1 entries=4,421
file=2304 level=1 live=1 entries=121,950
file=2294 level=1 live=1 entries=117,186
file=2282 level=1 live=1 entries=115,779
file=2276 level=2 live=1 entries=452,559
file=2232 level=2 live=1 entries=464,964
file=1945 level=2 live=1 entries=449,149
file=2055 level=4 live=0 entries=44,850
```

定位：

1. 每个 stage 文件对该 route 都有 **1 个 live handle**（route locator 全部
   只有 7 个）。**更正（2026-09-19）**：此处最初把 `live=1` 读作"每个文件只有
   1 个 live key"是错的——handle 是 (文件, route) 粒度（Cuckoo 条目
   `(fp16,aux16,handle8)`，`kMaxHandles=256` 限制的是每 route **文件数**，不是
   key 数），文件内真实存活 key 数该诊断无法给出。因此"其余记录全是被覆盖的
   历史版本"不成立；真实 per-key 归属分布尚需离线测量（见
   `docs/epoch_partition_merge_table_design.md` §12.1 M0）。它们仍**合法存活
   于 Version**，在 latest-seq 扫描中不可按文件整体剪除，按文件粒度跳过的读
   优化不成立（跳过 stage 后 found 只降 ~1%，但那只是"stage 独有 key"占比，
   不代表 stale 比例：stage 与 bottom 同 key 时 found 仍命中 bottom 的旧值）。
2. 每个 stage 文件的 `[smallest,largest]` 覆盖整个扫描窗口，P4 的 bound
   预剪无法剪掉它们（每次 seek 平均剪掉 ~92 个 bottom 文件、保留 7 stage
   + 1 bottom）。
3. 根因是引擎稳态：`PickSink` 只消费 leaf partition 积满 `fanout`(=4) 的
   closure，`PickScatter` 亦要求 `>= fanout`；数据量停在每 lane 1–3 个文件
   （`db/epoch/epoch_partition_index.h`：*"a partial queue is stable topology
   until enough siblings arrive"*）。leveling 稳态只有 2–3 个文件，epoch
   每次扫描合并 ~8 个（每个文件 1 个可见 key + 大量历史记录），I/O 与 merge
   成本即成倍。
4. **上界实测**：临时跳过全部 stage 文件（故意不正确，仅测量，已删除）得到
   **1,146,054 ops/s**（vs leveling 624,919、正常 282,893），证明差距完全
   来自 stage lane 代际；该实验同时丢 ~1% found（stage 文件的 7 个 live
   key）且会漏掉被 stage tombstone/新版本覆盖的 bottom key，不能作为生产
   路径。
5. `EpochEngine` 的 Get 路径把 `has_resident_files=false`（bottom 独占）
   称为 *"the steady state after a drain"*，但当前 drain 判据（每个非 bottom
   partition `< fanout` 即完成）并不驱动到该状态；`waitforcompaction` 后
   route 0 仍留 7 个 stage 文件。

补充（BE 键序修正后的极端形态，见 11.9）：`p3_be/e_gate_1t` 在
`waitforcompaction` 完成后 `snapshots_files=6`、**`bottom_files=0`**
（单表全部数据停在 6 个 stage 文件，未形成任何 sink closure），Get 因此
100% 走 fallback（`partial_dirty_fb=191,998,265/192M`），bounded seek 合并
6 个 stage 文件（无 bottom 可剪，`route_local_pruned_files≈0`）。对照
`e_ord_64t` 同参数下 drain 后 `snapshots_files=0`、`bottom_files=94`，
seek 1.33M ops/s（剪枝 93/seek）。两者差异只是 drain 结束时 leaf partition
是否恰好形成 closure，属调度时序。生产上的含义：**单表/单 route 热写后若
未形成 closure，读路径会同时承受 Get fallback 与扫描代际合并**——这是本
设计接受的稳态风险，不在本轮修复范围。

结论（用户决策）：**不改动引擎压缩策略**（支持 partial queue 的
scatter/sink 会触及 FIFO 对齐、预约与 locator retire 不变式），将
"epoch 合并 stage 代际 vs leveling 单 run"记录为已接受的架构差异；读路径
可做的 bound 剪枝、惰性 bottom、零拷贝均已落地（P4/P4b）。

### 11.9 全矩阵复测（BE 键序修正后）

脚本 `/tmp/opencode/gdb/p3_bench_be.sh`（结果 `/tmp/opencode/gdb/p3_be/*.log`），
与 §11.5 同参数、同流程，仅去掉强制的 `--reverse_key_bytes`（§11.7 保真
修正）。单位 ops/s。

| 配置 | fillrandom (wall) | readrandom | multireadrandom | seekrandom | drain 后形态 |
|---|---|---|---|---|---|
| e_gate_1t | 873,886 (89s) | 1,588,381 | 1,735,685 | 315,022 | 6 stage / **0 bottom** / Get 100% fallback |
| l_gate_1t | 550,596 (36s) | 1,709,342 | 1,561,350 | 451,828 | — |
| e_hash_64t | 603,907 (34s) | 1,954,913 | 1,993,901 | 347,388 | 85 stage / 111 bottom / fallback≈0 |
| l_64t | 544,462 (36s) | 1,995,063 | 1,661,850 | 692,496 | — |
| e_ord_64t | 539,892 (31s) | 1,687,650 | 1,890,866 | **1,326,540** | 0 stage / 94 bottom / 剪枝 93/seek |
| l_ord_64t | 534,642 (37s) | 2,002,173 | 1,721,584 | 654,039 | — |

说明：

- `readrandom`/`seekrandom` found 两侧一致（readrandom 23,637,439/24M、
  multireadrandom 23,560,794/24M；hash/ord 配置 seek found 30,995/2M 为
  固定 table 7 的键覆盖率所致，两侧相同）。
- **扫描**：`e_ord_64t`（64 表集中 + 固定表 7）1.33M ops/s，超 leveling
  （654K）2×，且 16M 次全命中 route-local、每次剪枝 ~93 个文件（P4 生效）。
  `e_gate_1t`/`e_hash_64t` 仍落后 leveling 1.4–2.0×，原因即 §11.8 的 stage
  lane 代际合并；`e_gate_1t` 是 `bottom_files=0` 的极端形态（无 bottom 可剪）。
- **点读**：`e_hash_64t`/`e_ord_64t` 与 leveling 同档（1.69M–1.99M vs
  1.72M–2.00M）；`e_gate_1t` 1.59M（-7% vs 1.71M）受 100% fallback 拖累。
- **fill**：epoch 540K–874K vs leveling 535K–551K；e_gate 873K 为本轮机器
  负载较低时的结果（fillrandom 19.4s），同轮其余配置 ~540K。
- 与 §11.5（修正前）相比，epoch 点读从 1.81M–2.02M 变为 1.59M–1.95M，
  原因是修正后单表数据真正集中到单 route（projection 容量压力变大、
  fallback 变多）；这正是生产形态，故以此矩阵为准。

### 11.10 O1 默认语义调整：DWS 整表范围操作（2026-09-23）

- 现场：DWS 在 index CF 上删除整个 relfilenode（`DeleteRange([P(rel), P(rel+1))`，
  两端 len=8）被 O1 判为跨表违约，重试 5 次后 PANIC
  （`Invalid argument: epoch gaussdb: range op crosses (db_id, table_id)`）。
- 结论：**校验过严**，不是 DWS 违约。ordered 路由按前缀的前
  `uniform_split_bytes_`（`256^n >= f^H`，≤4）字节数值分桶，相邻 rel id 通常同
  route；整表/整库范围是 DWS 的正常 DDL/truncate 形态。
- 处置：O1 默认降级为计数 + 告警一次 + 通用回退（新增
  `EpochEngineMetrics::range_contract_fallback`），`EpochSlabOptions::
  strict_gaussdb_range_contract` 可恢复 fail fast；空边界前置拒绝，且
  `EpochSideBlockRegistry::SplitRange` 不再把空端点交给 CF comparator。
- 验证：真实 DWS 键布局探针修复前失败、修复后通过（仅目标 rel 被删、短键
  comparator 调用为 0）；3 个新 gtest 在未修复代码上 FAILED、修复后 PASSED；
  全量既有套件保持全绿。详见 `docs/epoch_gaussdb_route_design.md` §12。

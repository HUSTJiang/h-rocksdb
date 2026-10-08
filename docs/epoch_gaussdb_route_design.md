# Epoch-GaussDB 路由与范围操作优化设计

（2026-09-15。GaussDB 相关内容集中在本文件；通用的自定义 route 分流器与自定义
comparator 见 `docs/epoch_simple_unified_design.md` §6。）

## 1. 背景

GaussDB 的 index key 前 8 字节是 `db_id`(4B) + `table_id`(4B)（fixed32，小端；
index-beta 的 index tuple comparator 对前 8 字节 memcmp、属性数值比较，见
`db/compaction/hash_compaction_integration_test.cc` 的 `KVPackLikeComparator`）。
epoch 默认路由只有 ordered 前缀 / hash 整键两种规则，无法表达"整表共置"。

为此内建 `NewGaussdbRouteRouter()`（db/table 偏移 0/4、宽度 4），`RouteKey` 返回
key 头到 table-id 字段末尾的原始字节前缀（默认前 8 字节，短键补零）。
`PartitionMap::Create` 在 `route_router` 为空时恒装该内建 router（无开关）；显式
配置自定义 router 时以显式配置为准。由此：

- 同一张表的所有 key 路由键相同 → 永远落在同一条 bottom route；
- ordered 模式按原始 8 字节前缀序分流；hash 模式哈希该元组 → 整表共置且表间哈希
  均匀；
- 路由身份（`Name()` + `EncodeConfig()`）随 partition map 持久化，换 router /
  改配置 reopen 一律 `InvalidArgument`。

自定义 comparator 与 `gaussdb_router` **相互独立**：任何不带 user timestamp 的
comparator 都可以直接使用（无论是否配置 router）。GaussDB 的 index tuple
comparator 即属此类。

## 2. GaussDB router 实现事实（已落地）

- 接口：`include/rocksdb/epoch_route_router.h`
  `EpochRouteRouter{Name(), EncodeConfig(), RouteKey(user_key, out),
  ValidateComparator()}`；`EpochSlabOptions::route_router`（默认 null = 恒装
  内建 GaussDB router；显式设置时以显式配置为准）。
- 路由键语义：`RouteKey` 必须是 user key 的**前缀字节**且字节序与 user comparator
  对前导字节的排序一致（route 边界会作为 user-key 边界参与
  `SstOverlapsLeafSpan`、ClippingIterator、leaf 连续性检查）。GaussDB router 只做
  "取哪段前缀"，不做字节序变换；需要数值序时把 id 以 big-endian 落盘即可。
- 接入点：`PartitionMap::ExtractPrefix`（`db/epoch/partition_map.cc`）——ordered
  模式的 `AssignBottom`/stage ranges 与 hash 模式的 stage 哈希输入统一走 route key；
  `ordered_prefix_bytes` 在有 router 时忽略。
- db_bench：router 恒开（无开关）；可选 `--epoch_gaussdb_route_hash=1` 切到表哈希
  模式（需配合 `--gaussdb_num_tables > 0`）。
- 验收：`epoch_new_path_test` 新增 3 例（`RouteRouterGaussdbKeyEncoding`、
  `RouteRouterGaussdbColocatesTables`、`RouteRouterGaussdbWithCustomComparator`），
  release/debug/ASan 全绿；canonical 与表哈希模式 wall 17.17/16.64s（噪声带内）。

## 3. 范围操作不变量

GaussDB 保证：**范围操作（DeleteRange、范围扫描边界）不跨不同的
(db_id, table_id)**。即每个范围墓碑完全落在同一张表内。

由整表共置可直接推出：

- **R1**：范围墓碑只覆盖同一张表 → 只落在一条 bottom route 的连续区间内。
- **R2**：该 route 在每一层的祖先 partition 唯一（`PartitionMap::PathForRoute`
  是确定性映射），因此墓碑在每个 stage 只落在一个 partition。
- **R3**：范围证据（route side range fragment）只需 1 条；跨 route 分裂、跨
  route gap 审计、跨 route 保守回退在 GaussDB 模式下都不需要。

当前实现把 R1–R3 当作"可能被打破"来防御（通用跨 route 逻辑 + `range_gap_routes`
回退），打开 `gaussdb_router` 后可以针对性收紧。

## 4. 优化方案（打开 `gaussdb_router` 时）

| 编号 | 优化点 | 现状成本 | GaussDB 模式 | 代码位置 | 正确性依据 |
| --- | --- | --- | --- | --- | --- |
| O1 | 写入侧契约检查 | 无校验，跨表 DeleteRange 走通用跨 route 逻辑 | 校验 begin/end 的 8 字节 meta 相同；默认**只计数并回退通用路径**，`strict_gaussdb_range_contract=true` 时拒绝 | `db/db_impl/db_impl_write.cc` `DBImpl::ValidateEpochGaussdbRange` | 把假设变成可观测契约；回退路径正确性见 §6 |
| O2 | `SplitRange` O(1) | 每个墓碑遍历全部 f^H 条 route（最大 32768） | `AssignBottom(begin)` 定位唯一 route，裁剪一次 | `db/epoch/epoch_side_block_registry.cc:156` | R1/R2 |
| O3 | flush 墓碑裁剪 O(1) | 每个 raw tombstone 逐 route 跨段裁剪 | 单 route 直接裁剪 | `db/epoch/epoch_engine.cc` `EpochFlushContext::Impl::BuildAndStage`（~587-618） | R1 |
| O4 | recovery 审计 O(1) | 按文件 key 跨度逐 route 检查 range section | 跨度恒为 1，单 route 审计；可选 strict 把缺失升级为 Corruption | `db/epoch/epoch_engine.cc` `file_route_span`/`audit_tombstone_range_sections`（~6151-6194） | R1/R3 |
| O5 | 读路径无 gap | gap route 在 Cuckoo miss 时走 native 墓碑感知回退 | gap 恒空 → `range->complete` 恒 true，miss 直接判定无墓碑 | `db/epoch/epoch_engine.cc` ~2205-2211 | O1+O2+O4 |

### O1 写入侧契约检查（默认回退，可选 fail fast）

- 位置：`DBImpl::ValidateEpochGaussdbRange`（`db/db_impl/db_impl_write.cc`），由
  `DBImpl::DeleteRange`（两个重载的入口预检）与 `DBImpl::WriteImpl` 的 batch
  扫描（`EpochGaussdbRangeGuard`，覆盖直接构造 `kTypeRangeDeletion` 的
  `WriteBatch`）共同调用；作用于非 epoch CF 时恒为 no-op。
- 校验内容：epoch 引擎存在、router 声明 `range_ops_are_single_route()` 时，要求
  `RouteKeyFor(begin)` 与 `RouteKeyFor(end)` 字节相等（同一 (db_id, table_id)，
  短键补零语义），即 §3 的 R1；**或**范围是打包的整表形态
  `[P(rel), P(rel)+1)`（`P` 恰为下界的 route key、上界为其直接字节后继，
  与 DWS `IndexMetaBinpacker::PackRange(RelFileNode)` 一致，2026-09-23 现场
  截断的 `...05DB`/`...05DC` 即此形态），此时整个 `[P, P+1)` 的 key 都带
  同一 route key，单 route 服务（`PartitionMap::SingleRouteRange`）。
- **默认（`EpochSlabOptions::strict_gaussdb_range_contract = false`）**：不满足时
  **不拒绝写入**，仅把 `EpochEngineMetrics::range_contract_fallback` 计数 +1，
  并对本 DB 实例告警一次（`ROCKS_LOG_WARN`），随后由引擎的通用跨 route 路径
  正确处理。理由是"跨 route key"本身就是合法 DWS 操作：
  - 整表删除 `[P(rel), P(rel+1))`：DWS `KVPack::PackRange(RelFileNode)` /
    `KVStore::TxnDeleteRange<KV_INDEX>`（DDL / truncate 路径）——上界是下界的
    直接字节后继，现已按单 route 快路径处理，不再计数；
  - 整库删除 `[P(db,0), P(db+1,0))`：`IndexMetaBinpacker::PackRange(Oid dbId)`
    ——上界只前进 db 字段，不是 8 字节前缀的直接后继，真正跨 route，仍走
    回退路径。
  其余端点 8 字节 meta 不同的范围同样回退；单 route 快路径自身也会复核
  route key 相等或整表形态（`PartitionMap::SingleRouteRange`），不满足即回退
  通用路径，结果正确（§6）。
  历史问题：O1 初版把这种合法范围当成违约一律 `InvalidArgument`，DWS 的
  check/truncate 测试因此报 `epoch gaussdb: range op crosses (db_id, table_id)`
  （2026-09-23 现场，见 §12）。
- **可选 strict（`strict_gaussdb_range_contract = true`）**：不满足时返回
  `InvalidArgument("epoch gaussdb: range op crosses (db_id, table_id)")`，用于
  希望把假设变成硬契约的部署/测试。被拒的写同样计数（保证可观测），且一次
  写只计一次（入口预检不计，由 batch 漏斗计）。
- 退化边界：`begin` 或 `end` 为空时**恒返回**
  `InvalidArgument("epoch gaussdb: range op bound must not be empty")`，与 strict
  开关无关。原因：`WriteBatch::DeleteRangeCF` 会用 CF comparator 排序范围端点，
  而 GaussDB 的 index tuple comparator 对短于 8 字节的 key 未定义（release 越界
  读、debug `abort()`）；空边界不可能对应本 CF 的真实 key（DWS 侧
  `TxnDeleteRange` 也预检零长度）。
- 收益：O2–O5 的单 route 假设变成**可观测**契约（`range_contract_fallback`），
  正常 DWS 范围操作不再被误拒，越界时确定地走正确路径而不是失败。

### O2 `SplitRange` O(1)（主要收益）

- 现状：`EpochSideBlockRegistry::SplitRange`
  （  `db/epoch/epoch_side_block_registry.cc:156`）对每个范围墓碑从 route 0 遍历到
  `BottomRangeCount()-1`，逐条做 before/after 判定与边界裁剪。调用链：
  `RouteSideBlockCollector::InternalAdd`
  （`table/epoch_slab/route_side_collector.cc:20`）← flush / compaction 的
  route side block 构建。
- 方案：`EpochRouteRouter` 增加能力位
  `virtual bool range_ops_are_single_route() const { return false; }`（GaussDB
  router 返回 true）。为 true 时：
  1. `route = map.AssignBottom(begin)`（uniform splits 下是 O(1) 快路径）；
  2. 断言 `begin >= BottomRange(route).smallest` 且
     `end <= BottomRange(route).largest_exclusive`（含开区间端点语义）；越界走
     防御性通用循环（或返回 `Corruption`，见 §6）；
  3. 只生成 1 条 `RouteSideRangeRecord`，`shape` 仍按与 route 边界的对齐判定
     （kFullRoute/kPrefix/kSuffix/kInterior）。
- 收益：每个墓碑 O(f^H) → O(1)；DeleteRange 密集 workload 的 side block 构建
  CPU 随 f^H 线性下降（默认 f=4、H=3 为 16 条 route；大 fanout 场景收益更大）。

### O3 flush 裁剪 O(1)

- 现状：`EpochFlushContext::Impl::BuildAndStage` 收集 memtable range tombstone
  后（`epoch_engine.cc` ~563-581），对每个 tombstone 计算 `first..last` route 并在
  该跨度上逐 route 裁剪（~587-618）。通用模式下跨度可很大。
- 方案：`range_ops_are_single_route()` 为 true 时，
  `route = AssignBottom(begin)`（或 end，二者同 route），直接对该 route 的
  `BottomRange` 裁剪一次，跳过跨度循环。
- 收益：O(跨度) → O(1)。

### O4 recovery 审计 O(1)

- 现状：`file_route_span`（`epoch_engine.cc:6151`）按文件 smallest/largest user key
  计算 route 跨度；`audit_tombstone_range_sections`（~6179）与
  `mark_file_routes_range_gap`（~6166）在该跨度上检查/标记 range section 缺失。
- 方案：GaussDB 模式下墓碑文件只含单表 key → 跨度恒为 1，审计自然退化为单
  route。可进一步引入 strict 模式（debug 断言 / 可配置）：墓碑文件缺 range
  section 时直接 `Corruption`，而不是发布 `range_gap`（release 默认保留回退作为
  安全网）。
- 收益：reopen 的 O(文件数 × 跨度) → O(文件数)；同时消除 `range_gap_routes`。

### O5 读路径：range 证据完整

- 现状：`range->complete=false` 的 route 在 Cuckoo miss 时必须走 native 墓碑
  感知回退（`epoch_engine.cc` ~2205-2211）。
- 方案：O1+O2+O4 保证 GaussDB 模式下 `range_gap_routes` 恒空 →
  `range->complete` 恒 true，Cuckoo miss 可直接判定"该 route 无墓碑"。
- 收益：消除 GaussDB 模式下理论上的读放大；gap 机制保留给非 GaussDB/损坏场景。

### O6 表级规划（后续可选）

同表共置 + 范围不跨表，使 compaction 窗口可按 (db_id, table_id) 对齐（不同表的
range 语义互不牵制），范围扫描也可在表边界剪枝。当前 bottom 已是 route 局部，
收益有限，列为后续项。

## 5. 接口与配置

- 新增 `EpochRouteRouter::range_ops_are_single_route()`（虚函数，默认 `false`；
  GaussDB router 返回 `true`）。不改变既有自定义 router 的语义。
- router 恒开、不新增开关；O1 校验与 O2–O5 快路径在内建/自定义 router 声明
  `range_ops_are_single_route()` 时启用。
- 未声明该能力的自定义 router 走原通用逻辑，行为与性能不变。

## 6. 正确性论证

- bottom route 是 key 空间的连续区间（`PartitionMap::BottomRange`）；范围不变量
  保证 `[begin, end)` 落在单 route 区间内。因此 `SplitRange` 的单 route 结果与
  通用循环逐字节一致：通用循环对其它 route 的 before/after 判定必然 `continue`，
  对本 route 的裁剪结果与直接裁剪相同（可用对拍测试验证）。
- 每个 stage 的 partition 是 route 的确定性祖先（`PathForRoute`），所以证据面只
  需 1 条 fragment；recovery 审计的跨度同样是 1。
- O1 使"不跨表"成为**可观测**契约（计数 `range_contract_fallback`，strict 模式下
  为受检硬契约）；越界时 O2/O3 的防御分支回到通用循环/全 route 兜底，保证即使
  GaussDB 侧违约（含整表、整库范围）也不会产生错误结果，只损失性能。
  整表单 route 场景回退后仍正确的原因见 §4 O2：通用循环对其它 route 的
  before/after 判定必然 `continue`，对本 route 的裁剪与直接裁剪一致。

## 7. 验证计划

- 单测：
  - `SplitRange` GaussDB 模式：fragment 数恒为 1、`route == AssignBottom(begin)`，
    并与通用模式结果逐字节对拍（覆盖 kFullRoute/kPrefix/kSuffix/kInterior）。
  - 跨表 / 整表 / 整库 `DeleteRange` 默认走通用回退且只影响目标 key 空间（含
    flush、compaction、reopen 后一致）；`strict_gaussdb_range_contract=true` 时
    被拒（`InvalidArgument`）；空边界两种模式下都被拒且不触发 CF comparator。
    实现见 `epoch_new_path_test` 的
    `GaussdbPackedRangeBoundariesFallBackNotReject`、
    `GaussdbRangeContractStrictModeRejectsCrossRoute`、
    `GaussdbTableHashCrossTableRangeFallbackIsExact`。
  - flush 多表墓碑裁剪与通用模式对拍。
- 集成：多表 `DeleteRange` + 多次 flush/compaction + reopen，内存与磁盘一致；
  大 f^H（如 f=4、H=6 → 1024 route）下 DeleteRange 密集场景。
- 指标：`EpochEngineMetrics::range_contract_fallback`（跨 route key 的范围操作
  次数，即单 route 快路径被跳过的次数）。
- 门禁：release/debug 三套 + ASan；perf：DeleteRange 密集 workload 的 wall/CPU
  对比（开关前后）。

## 8. index CF 门禁（已落地）

GaussDB 集成中 epoch 的额外行为只允许出现在名为 `index` 的列族上。当
`enable_epoch_system`/`enable_epoch_slab` 打开时（router 恒开）：

- 引擎托管**名为 `index` 的 CF**（无论它是不是 default CF）：只有该 CF 挂
  epoch flush hooks、走 epoch 点查/范围读、持久化与校验 epoch 配置；
- 其它所有 CF（含 default）保持纯原生 leveling：不挂 hooks、不校验/生成
  epoch 配置，flush/compaction/读全走原生路径；
- 库中没有 `index` CF 时**静默不启用**：打开成功、全库原生、MANIFEST 中不写入
  任何 epoch 配置；
- 单一总开关是"是否为 index CF 开启 epoch 路径"：不再有独立的 router 开关，
  引擎托管 CF 恒为 `index`。

### 8.1 选择与激活流程

- `DBImpl::FindEpochManagedColumnFamily()`：恒按名取 `index`（不存在返回
  nullptr，此时 epoch 静默不启用、全库原生）。
- `DBImpl::Recover` 阶段：找到托管 CF 就调用 `InitEpochEngine`，使引擎在 WAL
  replay 前就绪（恢复重放产生的 flush 仍走 epoch 控制）；找不到则跳过，保持原生。
- `DBImpl::Open` 在缺失 CF 创建循环与 SuperVersion 安装之后调用
  `MaybeInitEpochEngineAfterColumnFamilyCreation()`：若本次 Open 刚创建了
  `index` CF，则此时完成引擎创建、配置持久化与 `FinalizeRecovery`，本次打开即
  生效。
- 已有 DB 且 `index` CF 已存在但没有持久化配置（例如门禁引入前创建的库）：若该
  CF 为空，则在 Recover 时激活，并在 `LogAndApplyForRecovery` 之后生成并持久化
  配置；若已有 SST 文件则拒绝打开（`InvalidArgument`），避免把原生布局的数据
  交给 epoch 引擎解释。

### 8.2 配置持久化约束

- 新库创建（`NewDB`）**不写** default CF 的 epoch 配置（epoch 只属于 `index`
  CF，default CF 没有 `index` CF 时也不生成配置）。
- 首次为 `index` 生成配置时不能在 `Recover` 内写 MANIFEST：该阶段在
  `LogAndApplyForRecovery` 之前禁止使用 manifest writer（debug 断言
  `descriptor_log_ == nullptr`）。因此 Recover 内的激活只置
  `epoch_config_needs_persist_`，`DBImpl::Open` 在 `FinalizeRecovery` 之后调用
  `PersistEpochConfig` 落盘；延迟激活路径（CF 刚创建）在 `InitEpochEngine` 内
  直接持久化。
- 已持久化的配置在后续打开时逐字节校验（`ValidateEpochConfig`）；选项或 router
  身份变化导致打开失败，与既有语义一致。

### 8.3 其它路径的隔离

- `FinalizeRecovery` 生成的 edit 改用托管 CF 调 `LogAndApply`（此前固定用
  default CF）。
- 所有 epoch 使用点（点查、MultiGet、flush 上下文、后台 compaction 调度等）本就
  以 `cfd == epoch_engine_->column_family()` 判断，门禁接入后自动隔离，无需改动。
- 托管 CF 的 `disable_auto_compactions` 由门禁**强制为 true**（不再要求使用方
  配置、也不在 engine Recover 校验）：
  - 打开与 CF 创建时由 `DBImpl::MaybeForceEpochIndexCfTableOptions` 覆盖调用方
    取值（与非 block-based table 无关，先于任何 table factory 分支生效）；
  - 运行时 `DBImpl::SetOptions` 把托管 CF 的 `disable_auto_compactions=false`
    回写为 `true`（不报错），`DBImpl::EnableAutoCompactionBatched`（GaussDB
    启动路径 `KVStore::SetAutoCompaction(true)` 走
    `GaussdbTxnDB::EnableAutoCompactionBatched`）对托管 CF 直接跳过；
    两条路径都不会持久化冲突值。原生 compaction 调度本就有
    `SchedulePendingCompaction`/`PickCompactionFromQueue` 的托管 CF 排除，强制
    配置只是让不变量在配置层同样成立。
- `tools/db_bench_tool.cc` 的 `--epoch_slab` 打开 default + `index` 两个
  CF 并只压测 `index`，使基准仍覆盖 epoch 路由路径。

### 8.4 验证

- 用例（`db/epoch/epoch_new_path_test.cc`）：
  - `GaussdbGateWithoutIndexCfStaysNative`：无 `index` CF 时引擎为空、无 epoch
    配置，写入/重开均为原生；
  - `GaussdbGateEmptyIndexCfActivatesOnReopen`：先建库、后建空 `index` CF，重开
    时激活并持久化配置，再次重开校验；
  - `GaussdbGateNonEmptyIndexCfWithoutConfigFails`：带数据的 `index` CF 无配置时
    拒绝激活；
  - `GaussdbGateForcesAutoCompactionOff`：调用方在 `index` CF 上开启自动压缩时，
    打开/创建/运行时 `SetOptions`、`EnableAutoCompaction`（以及 GaussDB 启动的
    `EnableAutoCompactionBatched`）都被门禁强制回
    `disable_auto_compactions=true`，重开后仍成立；
  - `NativeDbWithoutIndexCfStaysNative`：无 `index` CF 时保持原生（always-on 后
    不再存在"缺配置即 Corruption"的拒绝路径）；
  - `GaussdbGateIndexCfCompactsAndReopens`：`index` CF 上完成 scatter/compaction
    安装后重开成功（回归引擎 edit 缺少 column family id 的 corruption）；
  - `RouteRouterGaussdbColocatesTables` / `RouteRouterGaussdbWithCustomComparator`：
    带 `index` CF 的完整读写、路由共置、重开校验，且配置只落在 `index` CF。
- 门禁：release/debug 两套全绿（`epoch_new_path_test` 89 用例、
  `route_projection_test` 30、`route_handle_index_test` 18、delta 侧
  `delta_cuid_collector_test` 6 / `global_delete_count_table_test` 11 /
  `gdct_txn_test` 79）。

### 8.5 db_bench verify 验证（已通过）

`tools/db_bench_tool.cc` 按 index-beta 的 index-CF aware 思路改造：

- `--epoch_slab` 时 `OpenDb` 打开 default + `index` 两个 CF，新增
  `SelectColumnFamily`/`NewBenchIterator`/`GaussdbIndexOrDefault`，让 fillrandom、
  readrandom、readseq/seekrandom、multiread、merge 等读写路径全部落在 `index` CF
  （此前 db_bench 的写入实际落在 default CF，基准没有压到 epoch 路径）；
- `--benchmarks=verify` 命中 gaussdb 分支 `VerifyGaussdbIndexFromDB`：校验引擎托管
  `index` CF、`index` CF 有 epoch 配置而 default CF 没有、default CF 无数据
  （只有 index CF 写入），再以 native 填充的同内容 truth DB 逐 key 点查 + 全量
  迭代比对，输出
  `verify gaussdb: epoch_engine=active cf=index default_cf_keys=0 ... PASS`；
  任一不满足即 `exit(1)`。

验证步骤（用 `filluniquerandom` 单线程确定性填充，保证两次填充逐字节一致；
`fillrandom` 多线程对同一 key 空间有放回覆盖，同一 key 最终 value 取决于提交
顺序，不能作为 truth）：

```bash
B=./db_bench
C="--num=200000 --threads=1 --key_size=72 --value_size=24 \
   --reverse_key_bytes=true --disable_wal=1 --compression_type=none \
   --target_file_size_base=4194304 --write_buffer_size=4194304 --seed=7 \
   --bloom_bits=10 --cache_index_and_filter_blocks=0 --cache_size=0"
$B --benchmarks=filluniquerandom,waitforcompaction $C \
   --db=/tmp/uq_truth                       # native truth（index CF，epoch 关）
$B --benchmarks=filluniquerandom,waitforcompaction $C --epoch_slab=1 \
   --db=/tmp/uq_main                        # epoch 主库（index CF + epoch）
$B --benchmarks=verify --use_existing_db=1 $C --epoch_slab=1 \
   --db=/tmp/uq_main --truth_db=/tmp/uq_truth
```

实测（`--num=200000` 与 `--num=1000000` 两轮）：
`epoch_engine=active cf=index default_cf_keys=0 index_keys=N checked=N PASS`；
native-native 对照同样 PASS，不同 seed/不同 key 集的负向对照按预期 FAIL
（含非空 index CF 无配置时拒绝激活的 `InvalidArgument`）。

### 8.6 验证中发现并修复的引擎 bug

epoch 引擎自建的 `VersionEdit`（compaction install、route capacity 提交）没有写
column family id。引擎此前只托管 default CF（id 0，可省略），门禁把它移到
`index`（id 1）后这些记录回放时被归到 default CF，重开报
`VersionBuilder: Cannot delete table file ... not in the LSM tree`。修复：

- `EpochEngine::FinalizeRecovery` 入口、`CompactionInstall` 的 edit、route
  capacity edit 一律 `SetColumnFamily(cfd_->GetID())`；
- 新增回归用例 `GaussdbGateIndexCfCompactsAndReopens`：移除修复行即复现
  corruption，修复后 release/debug/ASan 全绿。

## 9. 落地状态

- 已落地（2026-09-15）：GaussDB router（§2）、通用 route 分流器与自定义
  comparator（`docs/epoch_simple_unified_design.md` §6）、index CF 门禁
  （§8）。
- 门禁验证（2026-09-15）：release/debug/ASan 三套全绿（`epoch_new_path_test`
  71、`route_projection_test` 30、`route_handle_index_test` 17）；
  db_bench verify 通过（§8.5），并据此发现修复了引擎 edit 缺 CF id 的
  corruption（§8.6）。
- 同会话 canonical A/B（fillrandom+waitforcompaction，1M×8 线程，72B key/24B
  value，写路径已全部落在 `index` CF）：leveling 17.30s、default epoch
  （router 关）9.45/11.24s、gated epoch（router 开、index CF）11.13/11.10s；
  `readrandom`（8×20 万）：leveling 2.08M、default epoch 1.60M、gated 1.86M
  ops/s。门禁路径与 default epoch 同档，未劣化。
- 本设计待实现：O1–O5，改动文件：
  `include/rocksdb/epoch_route_router.h`（能力位）、`db/epoch/route_router.cc`
  （GaussDB 返回 true）、`db/epoch/epoch_side_block_registry.{h,cc}`（O2）、
  `db/epoch/epoch_engine.cc`（O3–O5）、`db/db_impl/db_impl_write.cc`（O1）、
  `db/epoch/epoch_new_path_test.cc`（用例）、`tools/db_bench_tool.cc`（如需
  DeleteRange 压测开关）。
- 已修复（2026-09-15，GaussDB 集成现场）：`index` CF（门禁生效）上带 range
  tombstone 的 flush/compaction 把合成路由边界交给了 GaussDB 的 packed
  comparator 而 `abort()`（三份 core bt 归因一致）。修复：`SplitRange` 改路由
  前缀域字节序，compaction 的裁剪/subcompaction 边界改用输入元数据推导的真实
  key，并加严格 comparator 回归用例（先红后绿）；详见 §10。三套测试全绿
  （`epoch_new_path_test` 72）且 db_bench verify 1M PASS。

## 10. GaussDB 集成运行期崩溃归因：合成路由边界进入 CF comparator（已修复）

> 2026-09-15 现场。三份 core bt（两份 `kManualFlush` 为同一 core 的不同截取，一份
> `kShutDown`）与两份 SQL out（列存 resize、`clsm_dml_basic`）指向同一处缺陷。
> 归因与修复均已落地，实现见 §10.6，验证见 §10.7。

### 10.1 现象与证据

三份 bt 的公共部分逐帧一致：

```
#2 ExceptionalCondition(conditionName="!(b.size() >= IndexMetaBinpacker::META_SIZE)",
                        errorType="FailedAssertion",
                        fileName="kvcomparator.cpp", lineNumber=65)   // assert.cpp:25
#3 KVPack::KeyComparator::Compare(...)              // kvcomparator.cpp:65
#4 EpochSideBlockRegistry::SplitRange(...)          // epoch_side_block_registry.cc:180
#5 RouteSideBlockCollector::InternalAdd(...)        // route_side_collector.cc:20
#6 NotifyCollectTableCollectorsOnAdd(...)           // meta_blocks.cc:186
#7 BlockBasedTableBuilder::Add(...)                 // block_based_table_builder.cc:1041
#8 BuildTable(...)                                  // builder.cc:280
#9 EpochEngine::BuildSstFromEntries(...)            // epoch_engine.cc:3554
#10/11 EpochFlushContext::Impl::BuildAndStage(...)  // epoch_engine.cc:710 / 497
#12 FlushJob::WriteLevel0Table(...)                 // flush_job.cc:907
#14 DBImpl::FlushMemTableToOutputFile(...)          // db_impl_compaction_flush.cc:286
```

差异只在 flush 原因与 tombstone sequence：

| bt | flush 原因 | sequence | 配套现场 |
| --- | --- | --- | --- |
| 1/2（同一 core 的不同截取，帧地址一致） | `kManualFlush` | 1 | 与 SQL out 现场同一次：`checkpoint`/`gs_lsm_stop_autocompaction` 后 datanode1/2 连接被 reset，随后 pooler 连接全部失败 |
| 3 | `kShutDown` | 36 | datanode 关闭收尾 flush |

SQL 侧表现（两份 out 同型）：datanode1/datanode2 在
`gs_lsm_stop_autocompaction`/`checkpoint` 附近被 reset，随后所有语句报
`pooler: failed to create 2 connections ... could not connect to server ...
port 48674/48678`。原因是 datanode 进程被 `abort()` 杀死（assert 构建），
不是 SQL 语义错误，也不是连接/配置问题。

### 10.2 触发条件

1. 门禁生效（§8）：epoch 托管名为 `index` 的 CF，该 CF 的 `user_comparator` 是
   GaussDB 的 `KVPack::KeyComparator`（packed index key，比较前对参数做结构前置
   校验）；
2. 该 CF 的 memtable 中存在 range tombstone（`kTypeRangeDeletion`）；GaussDB 的
   delete/DDL/resize 搬迁都会产生 DeleteRange；
3. 任何一次 flush（手动 `checkpoint`/`gs_lsm_stop_autocompaction`、shutdown 收尾、
   后台）都会在 SST 构建时调用
   `RouteSideBlockCollector::InternalAdd`（收集器由 `EpochEngine` 构造时
   `InstallTblPropCollectorFactory` 安装，epoch_engine.cc:829），对 range deletion
   调用 `SplitRange`（route_side_collector.cc:17-20）。

因此**与 auto_compaction 无关**：托管 CF 的后台 compaction 调度已被
`SchedulePendingCompaction` 跳过（db_impl_compaction_flush.cc:2827），三份栈也都
停在 flush 的 SST builder 里；`disable_auto_compactions` 的取值、后台 compaction
调度都不影响该路径。

### 10.3 缺陷：`SplitRange` 混用两个 key 域

`SplitRange`（epoch_side_block_registry.cc:156-214）在一次调用里同时使用两个域：

- 域 A（真实 CF key）：`begin = ikey.user_key`、`end =` range tombstone 的 value
  （DeleteRange 的 end key），来自 `InternalAdd`（route_side_collector.cc:11-20）；
- 域 B（合成路由边界）：`PartitionMap` 的 `KeyRange::smallest` /
  `largest_exclusive`，由 `EncodeBeBytes`（partition_map.cc:23-29）生成的 big-endian
  前缀串，**不是 CF key**。默认 `fanout=4`、`non_bottom_stages=4` 时
  `BottomRangeCount = 4^(4-1) = 64`，`uniform_split_bytes_ = 1`，即 1 字节。

`deps_.user_comparator`（= `cfd_->user_comparator()`，epoch_engine.cc:816）只对
域 A 合法。而第 180 行

```cpp
const bool after =
    kr.has_largest && cmp->Compare(begin, Slice(kr.largest_exclusive)) >= 0;
```

把域 B 的 `kr.largest_exclusive` 作为第二个参数（bt 帧里的 `b`）交给 packed
comparator。route 0 没有 `has_smallest`，第 178 行因此短路，第 180 行是本函数
第一次把合成串交给 CF comparator；GaussDB 的比较器要求参数是结构合法的 packed
key（帧中失败文本 `!(b.size() >= IndexMetaBinpacker::META_SIZE)`，即尺寸/格式前置
条件不满足），1 字节合成串必然失败 → `ExceptionalCondition` → `abort()`。这与 bt
的 `SplitRange:180` 以及在 `b` 上断言完全吻合。

`SplitRange` 内所有涉及合成边界的比较都有同样问题：178/180（before/after 判定）、
184/187（裁剪）、189/194/197（裁剪后比较与 at_left/at_right）。

**为什么此前不崩**：route 边界在 epoch 内部其它地方本来就按字节序使用——
`AssignBottom`（partition_map.cc）的 uniform 快路径与 fallback 都用字节序比较，
flush 的 tombstone 裁剪（epoch_engine.cc:599-613）用 `lo < kr.smallest` 的
`std::string` 比较；门禁前 epoch 托管 default CF，其 comparator 字节序兼容，合成串
不会触发结构断言。门禁把引擎移到 `index` CF 后，`SplitRange` 成为把合成边界交给
packed comparator 的路径，才开始 abort。

**契约缺口**：`epoch_route_router.h` 与本文件 §2 只约定「route-key 字节序须与
comparator 对前导字节的排序一致」，没有约定「comparator 可能拒绝结构外参数」；
`PathAllocator::ValidateComparator`（partition_map.cc:418-432）只检查 user
timestamp 并把其余校验委托给 router，因此运行期无法提前拦截该崩溃。

### 10.4 与其它问题的区分

- **不是 auto_compaction**：三条栈都在 flush（`FlushMemTableToOutputFile`），
  不是 `BackgroundCompaction`；托管 CF 的原生 compaction 调度本就关闭（§10.2）；
- 不是 §8.6 的 CF-id corruption：那个在 reopen 的 MANIFEST 回放时暴露，这里是
  flush 现场 abort；
- 不是数据损坏/OOM/网络问题：SQL 侧连接失败是 datanode `abort()` 的结果（进程死后
  端口不可连），不是原因。

### 10.5 同类缺陷清单（同一根因，未爆但会炸）

1. `EpochEngine::PreparePhysicalTask`（epoch_engine.cc:3963-3985）：leaf 排序与
   「相邻 leaf 连续」校验用 `ucmp->CompareWithoutTimestamp` 比较
   `KeyRange::smallest/largest_exclusive`（合成串），epoch compaction 走到多 leaf
   时同样会 abort。**已修复**（§10.6 实现 2：改字节序/串比较）；
2. 同处的 `subcompaction_boundaries.push_back(current.smallest)`
   （epoch_engine.cc:3984）把合成串当作 subcompaction 的真实 key 边界交给
   `CompactionJob`（下游以内部 comparator 比较），同样不合法。**已修复**
   （§10.6 实现 2：改用来自输入元数据的真实 key 分界）；
3. `EncodeRouteSideBlock`/`NormalizeRouteSideRanges`（route_side_block.cc:53-144、
   146-…）的排序与 `kInterior` 校验：**曾不安全，已修复**。落盘 fragment 端点
   必须是真实 key 或空串（open 侧），被裁剪到 route 边界时 shape 必须变
   kFullRoute/kPrefix/kSuffix；原实现只保证 `SplitRange` 满足该性质，而
   `EpochFlushContext::Impl` 的 per-route tombstone 裁剪把合成边界
   `kr.smallest`/`kr.largest_exclusive`（1 字节 route key）直接写进
   `RouteTombstone`，安装为 `kInterior` fragment 后在
   `NormalizeRouteSideRanges`(route_side_block.cc:64) 触发 comparator 违规
   （§10.6 实现 4 修复）；后续改动必须保持该性质；
4. 读路径 `RouteRangeEvidence::CoveringSequence`（route_projection.cc:103-114）用
   `ucmp` 比较 query key 与 fragment 端点，依赖第 3 条的真实端点性质；修复第 3
   条后安全；
5. `EpochFlushContext::Impl`（epoch_engine.cc:581-665）flush 期 route tombstone
   裁剪：**同一根因的第四处**，裁剪与开闭侧判定把 route 域端点（合成 key）当作
   真实 key 直接存入 `RouteTombstone`，**已修复**（§10.6 实现 4）。

### 10.6 修复实现（已落地）

原则：**路由边界只存在于路由前缀域，只允许字节序比较；任何情况下不得作为 key
传给 CF 的 user/internal comparator。** 修复只改比较域与边界来源，不改磁盘格式、
persisted config、fragment 编码。

**实现 1：`SplitRange` 路由域字节序**（`epoch_side_block_registry.cc`）

- `PartitionMap` 增加公共只读接口 `RouteKeyFor(Slice)`（转发 `ExtractPrefix`，
  router 生效时即 `RouteKey`；返回 thread-local scratch，调用方立即 `ToString`）；
- `SplitRange` 先取 `begin_route`/`end_route`，`before`/`after`、裁剪、
  `at_left`/`at_right` 全部用 `Slice::compare` 字节序对 `kr.smallest`/
  `largest_exclusive`；真实 key 的合法性校验 `Compare(begin, end)` 保留 user
  comparator；落盘 fragment 端点仍只用真实 begin/end（`kFullRoute` 不落端点）。

**实现 2：compaction 真实 key 边界**（`epoch_engine.{h,cc}`）

- `PreparePhysicalTask` 的 leaf 排序与「相邻 leaf 连续」校验改为字节序/串比较；
- 新增与 `ordered_leaves` 平行的每 leaf 边界元数据（由输入 `SstRef` 的真实 key
  边界推导，输入可跨 leaf，stage 文件天然如此）：
  - `leaf_lower_user_key[i]`：与 leaf i 相交的输入中最小的 smallest user key
    （真实 key，<= leaf i 的每个 key）；
  - `leaf_next_user_key[i]`：从 leaf i 之后开始的输入中最小的 smallest user key
    （真实 key，> leaf i 的每个 key）；
  - `leaf_incoming[i]`/`leaf_outgoing[i]`：是否有相交输入跨入/跨出 leaf i；
- `subcompaction_boundaries` 改为取 `leaf_next_user_key`（去重、用 user
  comparator 保证严格递增），合成串不再交给 `CompactionJob`；
- `RunLeafGroupBuild` 裁剪：下界 = 组内首个非空 leaf 的 `leaf_lower_user_key`，
  上界 = `leaf_next_user_key[last_leaf]`（exclusive）；route-free 的
  `single_leaf` 快路径仅在 `span_exact`（单 leaf、无 incoming/outgoing、非空）时
  启用，避免越界记录被写进 0 号 lane；非 exact 组回到路由分 lane，与本任务其它
  leaf 的点记录按 `kBuildTableDropLane` 丢弃（由该 leaf 自己的 lane job 写出），
  任务范围之外的记录仍按错误处理。

**实现 3：回归用例**（`epoch_new_path_test.cc`）

- `IndexTupleLikeComparator` 增加 `Violations()` 计数：任一操作数 < 8 字节
  （无 packed meta 前缀）即计数，仍回退字节序比较保证进程不 abort；
- 新增 `GaussdbGateStrictComparatorRangeDelete`：`fanout=4`、
  `non_bottom_stages=2`（4 个 1 字节 route）、router + 严格 comparator，写跨 route
  key、`DeleteRange` 后 Flush、`WaitForCompactionDrain`、reopen，断言违规为 0 且
  数据/删除语义正确。

**实现 4：flush 期 route tombstone 裁剪**（`epoch_engine.cc`、`epoch_types.h`）

- `EpochFlushContext::Impl` 的 `raw_tombs` → `route_tombs` 裁剪全部改到 route key
  域（`RouteKeyFor` + 字节序）：`route_not_reached`（`has_smallest &&
  end_route <= kr.smallest`）、`route_already_passed`（`has_largest &&
  start_route >= kr.largest_exclusive`）跳过，左开 = `raw.start.empty() ||
  (has_smallest && start_route <= kr.smallest)`，右开 = `raw.end.empty() ||
  (has_largest && end_route >= kr.largest_exclusive)`；被裁掉的边界不再写成合成
  key，open 侧存空串；
- `RouteTombstone` 语义（`epoch_types.h`）：空 start = 覆盖 route 下界（开左）、
  空 end = 覆盖 route 上界（开右），只存真实 CF key；
- 新增 `RouteTombstoneShape`（epoch_engine.cc 匿名命名空间）把开闭侧映射为
  `RouteSideRangeShape`（kFullRoute/kPrefix/kSuffix/kInterior）；两个安装点
  （epoch_engine.cc:1169、1193）统一使用，保证落盘 fragment 端点只含真实 key。

**实现 5：严格真实 DB 差分用例**（`epoch_new_path_test.cc`）

- `VerifyRangeReadSurfaces`：对给定模型做全量正/反向迭代、给定界扫描（前向双界、
  反向仅下界）、`Seek`/`SeekForPrev` 步进、全 key 点查、MultiGet，逐值与
  `RangeModel` 比对；
- `ApplyRandomRangeOps`：Put/Delete/DeleteRange/Flush 随机序列驱动模型与 DB 同步；
- `RealDbRangeReadDifferentialWithTombstones`：bytewise comparator，256 个 key、
  1500+1200 步随机含范围删除、冻结快照比对、两次 reopen 后复验；
- `GaussdbGateStrictRangeReadDifferential`：门禁 + router + 严格 comparator
  （操作数 <8 字节即计数违规），key 跨 route、tombstone 候选含 table-start，
  断言 `Violations() == 0` 且数据与模型一致。

**实现 6：ASan 泄漏修复**（`db_impl.cc` epoch 迭代器分支）

- `NewInternalIterator` 的 epoch 分支为调用 `TableCache::NewIterator` 在 **arena**
  里放置 `FileMetaData` 副本，其堆上持有的 InternalKey 永不释放：改为堆
  `std::vector<FileMetaData>`（`reserve` 后取址，不会重分配）挂在返回迭代器上，
  `RegisterCleanup(&DeleteFileMetaCopies)` 在迭代器销毁时回收；
- tombstone-only 文件原先构造完整 `BlockBasedTableIterator`（含堆 index iter）后
  立即丢弃、从不析构：改为直接使用 `NewEmptyInternalIterator`，不再创建表格
  迭代器（语义不变，这些文件本来就不产出点记录）。

**后续（未阻塞）**

- F3 契约/防线：`EpochRouteRouter` 契约明确「comparator 只需对真实 key 前导字节
  排序与 route key 字节序一致」；`ValidateComparator` 可增加能力位，让不接受结构
  外参数的 comparator 显式禁用相关优化而不是崩溃。
- F4：（可选）O2 单 route 快路径中的边界断言按同一字节序域实现。

兼容性：对 bytewise comparator 行为逐字节不变；旧库可直接 reopen（新字段均为
运行期计算，无持久化）；本修复不改变 §8.5 的 verify 结果。

### 10.7 验证结果（已执行）

- 复现用例先红后绿：把 `SplitRange` 临时改回 comparator 调用后，
  `GaussdbGateStrictComparatorRangeDelete` 在 flush 阶段记录到 3 次违规并失败；
  换回修复实现后通过。
- flush 投影缺陷先红后绿：修复前 `GaussdbGateStrictRangeReadDifferential` 记录
  到 **86121** 次 comparator 违规（`EncodeRouteSideBlock` 安装合成端点），修复后
  0；中途一版开闭侧判定错误导致过度删除，同样被该用例以模型不一致抓出并修正。
- 回归（2026-09-15，修复后）：`epoch_new_path_test` **74**（72 + 2 个新差分用例）、
  `route_projection_test` 30、`route_handle_index_test` 17，release/debug 全绿；
  **ASan 74/74 全绿且无泄漏**（修复前新用例 47.6MB/30.3 万次分配泄漏，见 §10.6
  实现 6）。
- db_bench 非墓碑 verify（§8.5 同参数，`filluniquerandom`，200k）：
  `epoch_engine=active cf=index default_cf_keys=0 index_keys=200000 checked=200000
  PASS`。
- db_bench 墓碑差分（真库，1M，`fillrandom` + `--writes_before_delete_range=5000`
  `--writes_per_range_tombstone=2000 --range_tombstone_width=100
  --max_num_range_tombstones=200`，truth 原生 129 次 range deletion、main epoch
  129 次；`--seed=7` 必须两边一致）：
  - `verify`: `epoch_engine=active cf=index default_cf_keys=0
    index_keys=455490 checked=455490 PASS`；
  - `readseq`/`readreverse` 各 455490 次（与存活 key 数一致）；
  - `readrandom --reads=200000` 命中 91302、`seekrandom --reads=200000` 命中
    91219，与 truth 库逐位相同；以上读操作后再 verify 仍 PASS（reopen 稳定）。
- 边界事实（排查记录）：epoch 库 reopen 时 recovery 会重排/回收物理文件
  （96→33 个 SST），数据与 verify 结果不变；`--disable_wal=1` 仅在“每次运行都写
  + 当次进程内 waitforcompaction”下使用，truth/main 必须同 flags、同 seed。
- GaussDB 侧待其构建包含本修复后回归：`clsm_dml_basic`、集群 resize、
  `gs_lsm_stop_autocompaction`、`checkpoint`、正常 shutdown 全跑通，无 core。

### 10.8 结论

三份 bt 指纹一致（`SplitRange:180` + `KVPack::KeyComparator::Compare` 结构断言），
归因相同：epoch 的合成路由边界进入了 CF comparator。与 auto_compaction 无关；
修复限定在 epoch 侧的比较域，不涉及数据格式。

该缺陷是 **epoch 侧的 key 域混用实现错误**，不构成对 epoch 在 GaussDB 上可用性或
KVPack comparator 的否定：comparator 只应在真实 CF key 上工作，route 边界本就不
应进入 comparator；epoch 对替换规则的要求仅为「comparator 对真实 key 的前导字节
排序与 route key 的字节序一致」（远弱于「接受任意字节串」）。`AssignBottom` 已按该
原则实现；`SplitRange`、`PreparePhysicalTask` 与 flush 期 route tombstone 裁剪
（`EpochFlushContext::Impl`）违反该原则的部分已在 §10.6 修复。修复后
GaussDB/comparator 侧无需任何改动。

## 11. 大规模回归：flush handle 命名空间耗尽修复（2026-09-16）

门禁配置（H=4/fanout=4，64 bottom routes）放大到 2400 万 key 时暴露了必崩缺陷：
8-bit handle 命名空间（`kHandleMax=254`）被 flush cohort 耗尽后，flush 侧
`ClaimHandleLocked` 失败被当作致命错误传播（`route side: flush handle claim
failed` → `table properties collector failed` → DB 背景错误，24M/4MB 在 ~9.9M ops
复现）。根因是 fill 期间 planner 永远优先 L0 scatter 闭包、bottom sink 饿死
（8M/4MB 计数：`flush_count=254`、`scatter=50`、`sink=0`）。

修复两部分（引擎级，不改变 key 域与数据格式；注：该缓解已在 `docs/epoch_simple_unified_design.md`
§9 落地后被结构性取代——handle 随文件死亡退休、压力调度与耗尽降级路径已删除，此处保留
作为当时的归因记录）：`PlanNextTask` 在
`HasHandlePressure`（live handle ≥ `kHandleMax - 62 = 192`）时优先后台 sink
回收 cohort；`EpochSideBlockRegistry::FinalizeSections` 在 flush claim 失败时
把点记录降级为 `kRouteSideDirtyIdentity`（与 compaction 输出一致，读回退 +
capacity monitor 重建恢复），不再中止构建、不再毒化 DB。完整归因、验证与
2400 万 key 读写对比（写总 wall 43.9 s vs 63.9 s、写 IO 7.12 GB vs 10.43 GB、
读 883,499 ops/s vs 594,894 ops/s）见
`docs/epoch_simple_unified_design.md` §5；退化路径的 2400 万全量 verify 通过，
§8.5 门禁 verify 结果不受影响（release/debug 74+30+17、ASan 74+30+17 全绿）。

## 12. O1 契约检查修复：DWS 整表/整库范围操作（2026-09-23）

- 现场：DWS 后端在 index CF 上执行整表删除时报
  `WARNING Delete range failed retries 0..4 times, ... error msg=Invalid argument:
  epoch gaussdb: range op crosses (db_id, table_id)`，5 次重试后 PANIC。
  请求本身合法：`start=0x80000006800005DB`、`end=0x80000006800005DC`
  （`[P(rel), P(rel+1))`，len 均为 8，即删除整个 relfilenode 5DB）。
- 根因：h-rocksdb 侧 O1 初版把"endpoints 的 route key 不是逐字节相同"一律当作
  违约 `InvalidArgument`。但 ordered 路由只用前缀的前 `uniform_split_bytes_`
  （`256^n >= f^H`，≤4）字节做**数值**分桶，相邻 rel id 通常落在同一条 route，
  整表/整库范围是 DWS 的正常操作，因此这是**校验过严**，不是调用方违约。
- 修复（rocksdb 侧，DWS 无需改动）：
  1. O1 默认降级为"计数 + 告警一次 + 通用回退"（`range_contract_fallback`）；
     `EpochSlabOptions::strict_gaussdb_range_contract=true` 可恢复 fail fast；
  2. 空边界在同一个函数内、comparator 之前拒绝（`range op bound must not be
     empty`），短路 GaussDB packed comparator 的短键未定义行为；
  3. `EpochSideBlockRegistry::SplitRange` 对空端点不再调用 CF comparator（按
     route key 域的开放边语义处理）；
  4. 用例与文档同步（见 §7）。
- 验证：
  - 真实 DWS 键布局探针（`[db_id][rel_id]` BE + KVPack 风格 comparator，含
    DESC/NULL/successor 位与 0xFF 尾巴、meta-only key，256 routes）：修复前
    `DeleteRange(P(relA),P(relB))` → `Invalid argument`、0 删除；修复后 → `OK`，
    仅目标 rel 被删，flush/compaction/reopen 后仍一致，comparator 短键调用
    `shortKeyCalls=0`。
  - 新增 3 个 gtest 在**未修复**代码上全部 FAILED（报同一
    `Invalid argument: epoch gaussdb: range op crosses (db_id, table_id)`），
    修复后全部 PASSED；`epoch_new_path_test` 全量、`route_projection_test`、
    `route_handle_index_test` 等既有用例保持全绿（release/debug/ASan）。

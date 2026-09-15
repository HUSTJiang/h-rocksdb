# Epoch-GaussDB 路由与范围操作优化设计

（2026-09-15。GaussDB 相关内容集中在本文件；通用的自定义 route 分流器与自定义
comparator 见 `docs/epoch_simple_unified_design.md` §7.5.9。）

## 1. 背景

GaussDB 的 index key 前 8 字节是 `db_id`(4B) + `table_id`(4B)（fixed32，小端；
index-beta 的 index tuple comparator 对前 8 字节 memcmp、属性数值比较，见
`db/compaction/hash_compaction_integration_test.cc` 的 `KVPackLikeComparator`）。
epoch 默认路由只有 ordered 前缀 / hash 整键两种规则，无法表达"整表共置"。

为此新增 `EpochSlabOptions::enable_gaussdb_route_router`：内建
`NewGaussdbRouteRouter()`（db/table 偏移 0/4、宽度 4），`RouteKey` 返回 key 头到
table-id 字段末尾的原始字节前缀（默认前 8 字节，短键补零）。由此：

- 同一张表的所有 key 路由键相同 → 永远落在同一条 bottom route；
- ordered 模式按原始 8 字节前缀序分流；hash 模式哈希该元组 → 整表共置且表间哈希
  均匀；
- 路由身份（`Name()` + `EncodeConfig()`）随 partition map 持久化，换 router /
  改配置 / 去掉开关 reopen 一律 `InvalidArgument`。

自定义 comparator 与 `gaussdb_router` **相互独立**：任何不带 user timestamp 的
comparator 都可以直接使用（无论是否配置 router）。GaussDB 的 index tuple
comparator 即属此类。

## 2. GaussDB router 实现事实（已落地）

- 接口：`include/rocksdb/epoch_route_router.h`
  `EpochRouteRouter{Name(), EncodeConfig(), RouteKey(user_key, out),
  ValidateComparator()}`；`EpochSlabOptions::route_router`（默认 null = 原前缀
  规则）与 `enable_gaussdb_route_router`（两者同时设置时以 `route_router` 为准）。
- 路由键语义：`RouteKey` 必须是 user key 的**前缀字节**且字节序与 user comparator
  对前导字节的排序一致（route 边界会作为 user-key 边界参与
  `SstOverlapsLeafSpan`、ClippingIterator、leaf 连续性检查）。GaussDB router 只做
  "取哪段前缀"，不做字节序变换；需要数值序时把 id 以 big-endian 落盘即可。
- 接入点：`PartitionMap::ExtractPrefix`（`db/epoch/partition_map.cc`）——ordered
  模式的 `AssignBottom`/stage ranges 与 hash 模式的 stage 哈希输入统一走 route key；
  `ordered_prefix_bytes` 在有 router 时忽略。
- db_bench：`--epoch_gaussdb_route=1`。
- 验收：`epoch_new_path_test` 新增 3 例（`RouteRouterGaussdbKeyEncoding`、
  `RouteRouterGaussdbColocatesTables`、`RouteRouterGaussdbWithCustomComparator`），
  release/debug/ASan 全绿；canonical + 该开关 wall 17.17/16.64s（噪声带内）。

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
| O1 | 写入侧不变量强制（fail fast） | 无校验，跨表 DeleteRange 走通用跨 route 逻辑 | 校验 begin/end 的 8 字节 meta 相同，否则拒绝 | `db/db_impl/db_impl_write.cc` `DBImpl::DeleteRange` | 把假设变成受检契约 |
| O2 | `SplitRange` O(1) | 每个墓碑遍历全部 f^H 条 route（最大 32768） | `AssignBottom(begin)` 定位唯一 route，裁剪一次 | `db/epoch/epoch_side_block_registry.cc:156` | R1/R2 |
| O3 | flush 墓碑裁剪 O(1) | 每个 raw tombstone 逐 route 跨段裁剪 | 单 route 直接裁剪 | `db/epoch/epoch_engine.cc` `EpochFlushContext::Impl::BuildAndStage`（~587-618） | R1 |
| O4 | recovery 审计 O(1) | 按文件 key 跨度逐 route 检查 range section | 跨度恒为 1，单 route 审计；可选 strict 把缺失升级为 Corruption | `db/epoch/epoch_engine.cc` `file_route_span`/`audit_tombstone_range_sections`（~6151-6194） | R1/R3 |
| O5 | 读路径无 gap | gap route 在 Cuckoo miss 时走 native 墓碑感知回退 | gap 恒空 → `range->complete` 恒 true，miss 直接判定无墓碑 | `db/epoch/epoch_engine.cc` ~2205-2211 | O1+O2+O4 |

### O1 写入侧不变量强制

- 在 `DBImpl::DeleteRange`（`db/db_impl/db_impl_write.cc:124`）中，当 epoch 引擎
  存在且 `gaussdb_router` 生效时校验：`begin`/`end` 均非空、`begin < end`，且
  `memcmp(begin.data(), end.data(), 8) == 0`；否则返回
  `InvalidArgument("epoch gaussdb: range op crosses (db_id, table_id)")`。
- 备选：GaussDB 若经 `WriteBatch` 直接构造 `kTypeRangeDeletion`，可在
  `DBImpl::WriteImpl` 对 batch 做同样校验（仅 GaussDB 模式，成本 O(batch)）；
  或文档约定 GaussDB 走 `DB::DeleteRange`。
- 收益：O2–O5 的单 route 假设由运行时校验背书；跨表范围操作在入口失败而不是
  静默走慢路径。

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
- 复用 `EpochSlabOptions::enable_gaussdb_route_router`，不新增开关；O1 校验与
  O2–O5 快路径仅在该 router 生效时启用。
- 关闭开关时所有路径走原通用逻辑，行为与性能不变。

## 6. 正确性论证

- bottom route 是 key 空间的连续区间（`PartitionMap::BottomRange`）；范围不变量
  保证 `[begin, end)` 落在单 route 区间内。因此 `SplitRange` 的单 route 结果与
  通用循环逐字节一致：通用循环对其它 route 的 before/after 判定必然 `continue`，
  对本 route 的裁剪结果与直接裁剪相同（可用对拍测试验证）。
- 每个 stage 的 partition 是 route 的确定性祖先（`PathForRoute`），所以证据面只
  需 1 条 fragment；recovery 审计的跨度同样是 1。
- O1 使"不跨表"成为受检契约；越界时 O2 的防御分支回到通用循环，保证即使
  GaussDB 侧违约也不会产生错误结果（只损失性能）。

## 7. 验证计划

- 单测：
  - `SplitRange` GaussDB 模式：fragment 数恒为 1、`route == AssignBottom(begin)`，
    并与通用模式结果逐字节对拍（覆盖 kFullRoute/kPrefix/kSuffix/kInterior）。
  - 跨表 `DeleteRange` 在 GaussDB 模式被拒（`InvalidArgument`）；关闭模式仍允许
    且行为不变。
  - flush 多表墓碑裁剪与通用模式对拍。
- 集成：多表 `DeleteRange` + 多次 flush/compaction + reopen，内存与磁盘一致；
  大 f^H（如 f=4、H=6 → 1024 route）下 DeleteRange 密集场景。
- 指标：新增 counters —— `gaussdb_route_scan_iterations`（通用循环迭代数）、
  `gaussdb_single_route_fast_path`、`gaussdb_cross_table_range_rejected`。
- 门禁：release/debug 三套 + ASan；perf：DeleteRange 密集 workload 的 wall/CPU
  对比（开关前后）。

## 8. index CF 门禁（已落地）

GaussDB 集成中 epoch 的额外行为只允许出现在名为 `index` 的列族上。当
`enable_gaussdb_route_router` 与 `enable_epoch_system`/`enable_epoch_slab` 同时
打开时：

- 引擎托管**名为 `index` 的 CF**（无论它是不是 default CF）：只有该 CF 挂
  epoch flush hooks、走 epoch 点查/范围读、持久化与校验 epoch 配置；
- 其它所有 CF（含 default）保持纯原生 leveling：不挂 hooks、不校验/生成
  epoch 配置，flush/compaction/读全走原生路径；
- 库中没有 `index` CF 时**静默不启用**：打开成功、全库原生、MANIFEST 中不写入
  任何 epoch 配置；
- 关闭 `enable_gaussdb_route_router`（epoch 仍开）时维持现状：引擎托管 default
  CF，所有 CF 行为与门禁引入前一致。

### 8.1 选择与激活流程

- `DBImpl::FindEpochManagedColumnFamily()`：router 开 → 按名取 `index`（不存在
  返回 nullptr）；router 关 → 取 default。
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

- 新库创建（`NewDB`）在 router 打开时**不写** default CF 的 epoch 配置。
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
- 托管 CF 必须设置 `disable_auto_compactions=true`（engine Recover 校验）；
  `index` CF 由使用方提供该选项。
- `tools/db_bench_tool.cc` 的 `--epoch_gaussdb_route` 打开 default + `index` 两个
  CF 并只压测 `index`，使基准仍覆盖 epoch 路由路径。

### 8.4 验证

- 用例（`db/epoch/epoch_new_path_test.cc`）：
  - `GaussdbGateWithoutIndexCfStaysNative`：无 `index` CF 时引擎为空、无 epoch
    配置，写入/重开均为原生；
  - `GaussdbGateEmptyIndexCfActivatesOnReopen`：先建库、后建空 `index` CF，重开
    时激活并持久化配置，再次重开校验；
  - `GaussdbGateNonEmptyIndexCfWithoutConfigFails`：带数据的 `index` CF 无配置时
    拒绝激活；
  - `EpochWithoutGaussdbGateManagesDefaultCf`：router 关闭时引擎仍托管 default；
  - `GaussdbGateIndexCfCompactsAndReopens`：`index` CF 上完成 scatter/compaction
    安装后重开成功（回归引擎 edit 缺少 column family id 的 corruption）；
  - `RouteRouterGaussdbColocatesTables` / `RouteRouterGaussdbWithCustomComparator`：
    带 `index` CF 的完整读写、路由共置、重开校验，且配置只落在 `index` CF。
- 门禁：release/debug/ASan 三套全绿（`epoch_new_path_test` 71 用例、
  `route_projection_test` 30、`route_handle_index_test` 17）。

### 8.5 db_bench verify 验证（已通过）

`tools/db_bench_tool.cc` 按 index-beta 的 index-CF aware 思路改造：

- `--epoch_gaussdb_route` 时 `OpenDb` 打开 default + `index` 两个 CF，新增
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
$B --benchmarks=filluniquerandom,waitforcompaction $C --epoch_gaussdb_route=1 \
   --db=/tmp/uq_truth                       # native truth（index CF，epoch 关）
$B --benchmarks=filluniquerandom,waitforcompaction $C --epoch_slab=1 \
   --epoch_gaussdb_route=1 --db=/tmp/uq_main # epoch 主库（门禁 + epoch）
$B --benchmarks=verify --use_existing_db=1 $C --epoch_slab=1 \
   --epoch_gaussdb_route=1 --db=/tmp/uq_main --truth_db=/tmp/uq_truth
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
  comparator（`docs/epoch_simple_unified_design.md` §7.5.9）、index CF 门禁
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

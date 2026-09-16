# Epoch-Slab 设计现状与原生版本管理改造方案

本文记录三件事：当前模型与边界约束、已落地工作的宏观结论、以及全量原生版本管理
（epoch delta 入 VersionEdit、删除 install gate）与 handle retire on file death 的设计与
落地状态。§8/§9 已实现并通过全部测试门禁；过渡机制（install gate、`published_` 原子
别名、`physical_relocate` 转发、handle 压力调度与耗尽降级）已删除。

## 1. 最终模型（现状）

物理真相只有 native Version 中的 live SST。内存 projection 是可丢弃的读加速缓存：

* 每 route 一个 Cuckoo，slot 为 `fingerprint16 + handle8`，常驻 3B/代表；
* 每 route 一个 handle locator（映射到非 bottom SST）；
* 每 route 的 range tombstone evidence；
* bucket dirty/trust 状态与 route capacity token。

compact identity 为 `fingerprint + aux`，每个 identity 只保留 FIFO/Version 顺序中的最新代表。
读路径命中代表 SST 后做 full-key 校验；失败进入 route-local native fallback。身份冲突只能增加
fallback，绝不能产生 clean miss 假阴性。点删除也是最新 point operation，必须进入代表流程；
范围墓碑独立按 route 切分、合并、校验。

## 2. 生命周期约束（边界约束）

### Flush

原生 flush iterator/build 流，每 key 只在构建 SST 时访问一次，顺带生成 side block、计算
route、分配/覆盖 handle，并在 projection 上做增量 newest-wins upsert；不查询旧 SST、不扫描
route。产物（SST、side block、metadata patch）就绪后原子安装；失败保留旧状态、删除未发布输出并重试。

Handle 唯一回收约束：候选 handle 仅当在已发布 locator 中不处于 `kFile` 时才可复用，由
`EpochSideBlockRegistry::ClaimHandleLocked` 强制。

### Scatter

普通 compaction job。输出 side block 为每个 route、每个输出文件记录一个**输出独占的 claimed
handle** `ho`；install 在 `LogAndApply` 串行段做 per-key 条件 remap：常驻 entry 的 handle ∈
被消费集合时才原位改写为 `ho`（不插入、不搬迁、不 dirty），随后 locator `Retire(consumed)` +
adopt `ho → 输出文件`。identity 代表不变、不重扫其它 SST。输出独占性是 fresh rebuild 一致性的
前提（两个 live 文件共用 handle 会造出 phantom）。handle 在文件死亡时退休，因此任一时刻激活
handle ≡ route 存活（带 point 证据）的 SST 数。

### Sink

普通 compaction job，输出 leaf 是 bottom。bottom 不写 point side block，进入 bottom 的代表
从非底层 Cuckoo/locator 退出。Sink 只处理本次真正进入 bottom 的 route 与实际消费文件对应的
handle：按 locator 的 `handle -> file` 事实做有限集合 retire/remove；禁止全表 sweep、逐 key
reverse lookup。

### Rebuild / Recovery / Resize

recovery、repair、grow、shrink 共用 `RebuildRouteSuites()` + `LiveSstSideBlocks` +
`FreshRouteProjectionBuilder`，仅 route 范围和目标容量不同。均按 FIFO 从 live non-bottom SST
side block 重建；候选 COW 构建、原子发布、带 generation/file-set guard，失败只释放 build
reservation。插入失败只标脏对应 candidate bucket pair；只有无可用 resident 表或证据整体不可用
才进入 fallback-only `Untrusted`。

## 3. 正确性闭环约束（边界约束）

* 所有 DB 测试使用全新目录，不迁移旧 DB；status/value 与 leveling reference 一致；
* flush 后代表立即可读；scatter 后 locator 只发生正确 remap；sink 后旧 handle 不再命中；
* 同 identity 的不同 full key 只能 candidate + fallback，不能 clean miss；
* Cuckoo 插入失败只污染对应 bucket pair；side block 缺失/损坏只影响对应 route；
* close/reopen 从 Version/live side block 重建等价 projection；bottom 不重新进入 Cuckoo；
* grow/shrink/repair 同一 rebuild builder，旧 projection 服务到候选完成；
* 失败/stale/容量不足/rollback 后旧文件、旧 projection、旧 token 保留并可重试；
* `Resident + BuildReservation + Retired` 在有限 Q 下守恒（基准 Q=0）；
* sink/scatter/flush 额外工作只随本次输入 SST/key/handle 增长。

## 4. 测试与基准门禁

**Debug/ASan 门禁**（`build-debug` / `build-asan`，SyncPoint 生效）：

```bash
make -j80 rocksdb route_handle_index_test route_projection_test epoch_new_path_test
./route_handle_index_test      # 17 项
./route_projection_test        # 30 项
./epoch_new_path_test          # 74 项 DB 级（含真库差分、gate 用例）
```

**Release db_bench 协议**：全新 DB、route 均匀分布、`fanout=4`、`target_file_size_base=4MiB`、
`bloom_bits=10`、`cache_index_and_filter_blocks=0`、`cache_size=0`；写入以
`fillrandom,waitforcompaction` 结束并 drain，读前重开一次清过期文件、再重启只跑读。
canonical = fill 8M / read 32M；性能对比以**同窗口交叉 A/B（同一 DB、同一时间窗）**为准，
fill 用 3 次 fresh-DB 中位数判定，写路径回退预算 3%（实测噪声约 ±1.4%）。
大规模口径：24M keys、H=4（64 bottom routes）、64MiB memtable（两引擎同 flags）、
读 `readrandom` 8 线程 × 24M、`cache_index_and_filter_blocks=1`、
`pin_l0_filter_and_index_blocks_in_cache=0`、`cache_size=DB 尺寸/8`。
每次记录：ops/s、延迟、CPU、flush/scatter/sink 次数与耗时、install 分段、
Cuckoo hit/miss/fallback、route capacity 账目、RSS、close/reopen 差分。

## 5. 性能现状（宏观结论）

**Leveling 冻结基线**（8 threads、cache=0、2026-09-14，与 Epoch 同参数）：fillrandom 8M =
440,129 ops/s / 18.18 s；readrandom 32M = 3,075,430 ops/s / 10.41 s（found 2,001,961）。

**Epoch canonical（8M，cache=0）**：

| 指标 | leveling | epoch |
| --- | --- | --- |
| fill-only ops/s（×3） | 425-460k | **706-780k（1.67×）** |
| canonical fill+wait wall（×3） | 22.9-23.6 s | **16.2-16.7 s** |
| flush.write.bytes | 848 MB | **890 MB（1.07× payload）** |
| flush build/commit、stale abort | — | **1.0、0** |
| install 累计 | — | **4.0-5.7 s**（apply 1.0-1.3 + logapply 0.6） |
| SLOW-WRITE（>0.5s） | 0 | **0** |
| readrandom A/B（32M） | 3.29M / 2.90-3.07M | 2.81-3.15M（同窗口 0 ~ +1.3%） |
| cache=1/8、pin_l0=true | 1.26M | **1.88-1.91M（+48%）** |
| cache=1/8、pin_l0=false | 770k | **1.28M（+66%）** |
| max RSS | 53-62 MB | 0.94-1.08 GB（扁平世代镜像，见 §6） |

**24M 规模（64MiB memtable，同 flags）**：

| 指标 | leveling | epoch |
| --- | --- | --- |
| fill 时间 / 速率 | 38.59 s / 621,971 | 38.30 s / 626,711 |
| fill+wait 总 wall | 63.90 s | **43.87 s** |
| 写 write_bytes | 10.43 GB | **7.12 GB** |
| DB live 尺寸 | 2.58 GB | 2.57 GB |
| readrandom 8×24M=192M | 594,894 ops/s | **883,499 ops/s（+48.5%）** |
| verify 全量 24M key | — | 逐位一致（`...Verified`） |

**读路径现状**：cache=0 时与 leveling 打平到略优（同窗口 0~+1.3%）；小 cache（各 DB 1/8）下领先
48-66%，原因是 epoch 的 handle/bottom 探测以 `level=0` 进入 TableReader、每 Get 的 index/filter
cache 查找更少。候选 full-key miss 约 2e-5（fingerprint 碰撞量级），无 stale handle。

**handle 命名空间事件（已被 §9 结构性消除）**：8-bit handle（`kHandleMax=254`）曾被 flush
cohort 模式耗尽（每 flush 每 route 占 1 个，仅 sink 回收）。§9 落地后 handle 随文件死亡退休，
激活数 ≡ 存活 point SST 数；`HasHandlePressure` 压力 sink 调度与 flush 耗尽降级 dirty 已删除，
claim 失败只剩 assert 兜底，24M/4MiB 场景不再触发。

## 6. 已落地优化（宏观）

* **W1a 扁平化（2026-09-14）**：`Cuckoo32Core` 从四级 `shared_ptr` 目录 + 192B chunk 改为单一
  扁平数组（已发布 `shared_ptr<const vector>`，writer 一次 `resize+memcpy` 生成私有副本）。
  每条路由一次 flush delta 的分配从 ~2.5k 次降到 1 次；fill 达 leveling 的 1.6-1.7×；
  代价是并发世代各持一份表镜像（RSS 上升，W1b chunk/slab 可细化）。
* **W3-flush（2026-09-14）**：`rebase_generation` 与普通 generation 分离，只在 namespace
  rebase/整表重建时 bump，消除 stale-generation 整份重写（build/commit 1.79-1.93 → 1.0，
  abort 85/102 → 0，写放大 1.9× → 1.07×）；F1 单次 POD 去重（`identities_unique`）、
  F2 批量 install。
* **浅树 scatter + 窗口批量 + 安装解耦（2026-09-14）**：`BuildTreeNode` 不再级联融合，
  `PickScatter` 一次消费多个 FIFO 对齐窗口（`fanout×4`）；install 拆到独立
  `InstallerLoop`，worker 数从 1 修复为 8。job 峰值并发 1 → 8，canonical wall
  31-34 s → 16.8-18.3 s（首次快于 leveling）。
* **叶级执行器（2026-09-15）**：compaction 物理执行改为“每叶一条 range 裁剪 iterator、零拷贝、
  专用 `epoch_compaction` 池（默认 8）”；墓碑收集移到 coordinator，单叶 job 走 selector 快路径。
  wall 16.2-16.7 s，leaf peak=8，`readseq` 与 leveling 一致。
* **读路径 Phase 1（2026-09-14）**：按桶探测、快照 `RouteReadView`、非底层命中跳 bloom、
  清热点自伤（prof/采样）、惰性 signature/stash。同窗口 A/B 从 -4.8% 到 0~+1.3%，
  instructions -3.2%、dTLB -12~-22%，写路径 +4.2%（后随 W1a/W3 反超）。
* **自定义 router / comparator（2026-09-15）**：`EpochRouteRouter`（自定义 route key 前缀 +
  身份持久化与校验）、任意 comparator 直用（仅禁 user timestamp）。详情见
  `docs/epoch_gaussdb_route_design.md`。
* **期间修复的既有缺陷**：`SplitRange` 开闭区间守卫写反（宽墓碑 reopen 丢 range evidence）、
  `FinishTask` 在锁外析构 `Compaction` 触发 `obsolete_files_` 并发写（间歇 SIGSEGV）、
  `SampledAddBatch` 持有已销毁引擎的计数器指针（ASan UAF）、epoch 自建 VersionEdit 未带 CF id
  （GaussDB index CF 重开失败）、epoch 读迭代器两处 ASan 泄漏（arena `FileMetaData` 副本、
  tombstone-only 表迭代器）。均带回归用例，三套件全绿无泄漏。

**遗留（暂缓）**：W1b chunk/slab（压 RSS）；W2 读路径进一步瘦身（read views 仍保留，见
`docs/epoch_publication_consistency.md`）。sink 内联删除、recovery/eviction/grow-shrink
批量化已由 §8/§9 的 native 路径简化。

**代码瘦身（2026-09-16）**：删除 KSE 时代遗留的 handle 预算校验器（`c_bank`/`c_rebase`、
`HandleBudgetAmax`/`ValidateHandleBudget`、`kHandleBits` 及其单测；8-bit 命名空间现由
claim 扫描 + retire-on-file-death 结构性保证，见 §9）；删除零引用的 API 与字段
（`Cuckoo32Core::InsertFailure`/`kChunkSlots`/`EstimatedBytes` 链、`RouteHandleIndex::Lookup`/
`StashEntries`、`slab_types` 的 `SlabTagMode`、`tag_array.h`、`RoutePointOperation`、
`RouteLocationPlane::retired`、projection builder 的 `cf_id_`、`RemoveTombstoneSsts`、
`PeekAdoption`/`HasOutstandingClaims`/registry `Counters`、`RouteStateStats`/`EstimateStats`/
`RouteApplyInfo`、`PartitionMap` 只读访问器与 `AssignForStage`/`ValidateAgainst`/`DebugString`
等、引擎死 TEST 钩子与 `DeleteAbandonedFlushOutputs`），以及只写不读的 24 个观测指标
（`routes_*`/`dirty_bucket_count`/`shrink_*`/`compaction_job_count`/`install_resolve_ns` 等）。
保留仍被单测覆盖的测试专用 API（如 `RouteHandleIndex::Apply`、`LocatorDirectory::ApplyRemap`）
以免损失正确性覆盖。release + debug(ASan) 三套件全绿。

## 7. 参照实现 index-beta 与目标系统（保留结论）

index-beta（`/tmp/index-beta`，hash LSM）写性能为 leveling 的 90%+，与 epoch 同为 Cuckoo 族：
状态是分区级扁平表并挂在 Version 上；delta 在 flush/compaction 的输出 pass 内联生成；
提交在 `LogAndApply` 内做分区级 clone + 批量 apply + 指针发布；没有 gate/read view/claim 等
第二套可见性。不可照搬的是精确命中语义与 handle 稳定性（epoch 必须保留）。

目标数据流（四条路径同构）：

```
输出/merge pass（唯一一次 per-key 遍历）→ RouteDelta（POD：route → {upserts, deletes, remaps}）
→ 挂该 job 的 VersionEdit → LogAndApply 内对 base Version 的 RouteStateMap 应用
→ 新 Version / SuperVersion ⇒ 读者无锁持有不可变状态
```

设计不变量：**I1 单遍**（delta 只在既有输出 pass 构建）；**I2 增量提交**（触达单元 clone
一次 + 批量 apply，未触零复制）；**I3 delta 是数据**（POD op 向量，对象图退出写路径）；
**I4 不可变共享**（读者无锁）；**I5 无 gate 无阻塞**（可见性唯一来源是 Version）；
**I6 扁平紧凑**（固定 chunk + slab，无 per-key 堆对象）。

## 8. 已落地：全面原生版本管理（epoch delta 入 VersionEdit，删除 install gate）

### 8.1 目标与非目标

**目标**
1. epoch 元数据（RouteState/Projection/locator/Cuckoo/FIFO/bottom/capacity token）的演进成为
   `VersionEdit` 的一部分，在 `VersionSet::ProcessManifestWrites` 内与 Version 构建同事务应用；
   删除 `EpochInstallGuard`、flush pre/post hook、`PublishSnapshotLocked` 及一切第二套可见性。
2. 读侧保持 `sv->epoch_snapshot` 一跳语义与命中率不变。
3. flush、compaction、rebuild 的 install 路径全部退化为“造 edit + `LogAndApply`”，预期显著变轻。

**非目标**：不改磁盘格式；不把索引放进 SST；不改 comparator/路由域。

### 8.2 根因：gate 为什么存在

`VersionSet::LogAndApply` 在写 Manifest 期间释放 db mutex（`db/version_set.cc:5192/5367`）。
epoch 的 install 是“gate 内读出 `current_snapshot()` → clone/mutate → `LogAndApply` → 返回后
`PublishSnapshotLocked`”：两个 install 并发时，后进者会基于**前者发布前**的快照构建并发布，
Version 里两条 edit 都在、epoch 元数据丢一半。gate 把这个读-改-写事务整段串起来。

index-beta 不需要 gate：`HashFilterDelta` 挂在 `VersionEdit`（`version_edit.h:747`），`Version`
构造时继承上一版状态（`version_set.cc:2929-2933`），delta 在 `LogAndApply` 内应用
（`:6151-6173`、`:6525`）——元数据随原生版本编辑走。epoch 读侧其实已有一半原生形态：
`SuperVersion::epoch_snapshot`（`column_family.h:220`）与 `Get` 取 `sv->epoch_snapshot`；
缺的只是把**演进**移进 `LogAndApply`。

### 8.3 设计

#### 8.3.1 数据模型：snapshot 成为 Version 的一等公民

* `class Version`（`version_set.h:824`）增加 `std::shared_ptr<const epoch::EpochSnapshot>`
  与访问器；生命周期随 Version 引用计数。
* `EpochSnapshot` 变为纯函数状态：只提供
  `static shared_ptr<const EpochSnapshot> Apply(const EpochSnapshot& base, const EpochDelta&, CapacityStage*)`；
  删除引擎全局发布路径。
* `ColumnFamilyData::epoch_snapshot_` 退化为 `current()->epoch_snapshot()` 视图；
  `SuperVersion::epoch_snapshot` 从 `version->epoch_snapshot()` 取。
* `Published_` 原子别名在 S5 删除：`current_snapshot()` 直接读 `cfd()->current()` 的
  Version 快照；后台规划/容量线程按 Version 引用计数契约读取（与既有 `cfd->current()`
  用法一致），不再有第二套可见性。

#### 8.3.2 VersionEdit 扩展与 delta 类型

`VersionEdit` 增加 `std::shared_ptr<epoch::EpochDelta> epoch_delta_`（形态同 index-beta）。

1. **FlushDelta**（现有 `FlushEpochDelta` 迁入）：输出 SstRefs + side sections +
   `newest_flush_sequence` + tombstone lane 片段 + `pending_output_guard`。
2. **CompactionDelta**：树前缀/叶子/bottom 拓扑 + 文件增删事实 + trust-loss 集合 +
   （§9）per-route `consumed_handles` + 输出 side sections。
3. **RebuildDelta**：route + 完整新 `RouteState` 镜像 + 新 capacity + token 预留。
4. **CapacityDelta**：沿用 `SetRouteCapacity` Manifest 记录；token 迁移走 delta 的 stage/commit。

所有 delta 必须**可无条件应用**（infallible）：格式/handle 范围/generation fence 等可失败校验
在封口期（worker/plan）完成，apply 只做 COW 演进。

#### 8.3.3 应用点：`ProcessManifestWrites` 的 pre-write hook（单点）

在 `builder->SaveTo(...)` **之前**、Manifest 写入之前，加一个按 CF 门控的
`EpochInstallHook`（实现落点 `version_set.cc` 的 `ProcessManifestWrites`；顺序修正来自实测：
放在 `SaveTo` 之后会让 hook 产出的文件事实进不了 Version）：

1. 以 `base = cfd->current()->epoch_snapshot()` 按 `batch_edits` 顺序计算
   `next = Apply(base, deltas)`，并同步产出 `derived_facts`（AddFile/DeleteFile/
   route-capacity 记录）；
2. `derived_facts` 经 `LogAndApplyHelper` 进入同一个 `BaseReferencedVersionBuilder` 并
   append 到 `batch_edits`，随后 `builder->SaveTo` 一次性封口——Version、Manifest 与
   snapshot 严格同源；
3. **可撤回校验**在此执行（如 rebuild 的 `generation` fence）：不满足返回 `Incomplete`，
   `cleanupFn` 回滚，此时尚未落盘；
4. 把 `next` 挂到对应 `versions[i]`；
5. 容量迁移用既有 stage/commit 两步：hook 只 stage，Manifest 成功后（`:5384` 段）commit，
   失败 drop（`EpochInstallRolledBack` 同时恢复 deferred reclaim 并触发 flush retry）。

于是 snapshot 演进与 Version 构建/安装同临界区、同顺序。hook 失败在落盘前返回，走现有
`cleanupFn` 回滚；落盘失败则 `versions` 删除、stage 丢弃、`manifest_write_cb` 清理输出与 claims。

#### 8.3.4 flush 改造

删除 `MemTableList` 的 pre/post hook 舞蹈与 gate 跨越（`memtable_list.cc:580-612`）：flush
只把 delta 挂在 edit 上传给 `LogAndApply`；失败清理（删输出、放 guard、释放 claims）挂到现有
`manifest_write_cb`。引擎侧 `FinalizeFlushBatchLocked`/`flush_batch_candidate_`/
`batch_transitions_`/`flush_cow_staging_`/`last_flush_batch_aborted_` 删除或缩为失败清理。
`newest_flush_sequence` 重试语义退役，顺序由 edit 链给出。

#### 8.3.5 compaction 改造

`InstallTaskBatch` 改为：构建 `VersionEdit`（文件增删 + `CompactionDelta`）→ `LogAndApply`；
成功 consume claims + finish，失败 discard（删输出）。删除 `PublishSnapshotLocked`、gate、
installer 内的投影 RMW。规划/物理执行/叶 job 池不变；reservation 仅用于规划独占。

#### 8.3.6 rebuild 改造

`BuildAndPublishRebuildJob` 改为构造“capacity edit + RebuildDelta”走普通 `LogAndApply`；
generation fence 在 hook 的撤回段处理（不满足则整条 rebuild 不提交，监控稍后重试）。
删除独立事务 + publish 舞蹈；eviction/grow/shrink 同路径。

#### 8.3.7 recovery

`RecoverEpochSnapshot` 构造的初始 snapshot 直接挂到该 CF 的第一个 Version
（`VersionSet::Recover` 路径），任何 edit 之前 `current_snapshot()` 即可用；capacity 记录沿用现状。

#### 8.3.8 读路径

不改：`Get` 依旧 `sv->epoch_snapshot`（`epoch_engine.cc:3185`）；Version 携带其 epoch 快照，
Snapshot/Iterator 天然固定配对。W2 的删除清单（`RefreshReadViews`/`EpochSnapshot::Clone`/
read views）随本改造完成。

#### 8.3.9 handle claims 与容量协调器

`EpochSideBlockRegistry` 保留为进程内 reservation（claim/taken/floor），不进 Version；
consume/release 移到提交成功后的清理段；live-check 读“当前 Version 的 snapshot”。
`CapacityCoordinator` 记账在 hook 的 commit 段更新；token 生命周期随 `RouteState` 进 Version。

### 8.4 正确性与并发论证

* **无丢更新**：所有 snapshot 演化都在持 `mu` 的同一段、基于 `cfd->current()`；Manifest
  解锁窗口内不会出现第二个演化者。
* **顺序**：batch 内按 `batch_edits` 顺序，跨 batch 由 Version 链保证。
* **失败原子性**：hook 落盘前可撤回/失败；落盘后 `AppendVersion` 与 snapshot 一起生效；
  Manifest 写失败则版本删除、stage 丢弃、回调清理。
* **崩溃一致**：delta 不落盘，reopen 仍以 live side block 全量重建；capacity 记录在 Manifest。

### 8.5 改动范围（文件级 + 规模）

| 模块 | 改动 | 规模 |
| --- | --- | --- |
| `db/version_edit.{h,cc}` | epoch delta 字段、encode/debug | +60 |
| `db/version_set.{h,cc}` | Version 挂 snapshot、pre-write hook、stage/commit | +300~450 |
| `db/column_family.{h,cc}` | snapshot 从 Version 取；SV 赋值 | ±60 |
| `db/epoch/epoch_engine.{h,cc}` | 纯函数 Apply、删 gate/pre/post、rebuild edit、recovery 挂载 | ±1500~2000 |
| `db/db_impl/db_impl_open.cc`、`db/memtable_list.{h,cc}` | 移除 hook 舞步，只挂 delta/清理 | ±150 |
| `db/epoch/*coordinator/capacity` | stage/commit 接入 | ±100 |
| 测试 | 丢更新红绿、multi-CF batch、atomic group、recovery、rebuild fence、全回归 | +500~900 |
| 文档 | 设计/迁移记录 | +300 |

约 2.8k~3.9k 行；1 名熟手 3~5 周（含验证）。

### 8.6 收益与代价

**时间（写路径）**
* 删除 gate 等待、flush pre/post 双段、compaction clone/validate/publish、rebuild 独立事务与
  publish；Manifest 可随原生机制 group commit。预期 flush/compaction/rebuild 的 install 全部
  显著变轻（重建尤其明显：不再需要“独立 review 事务 + 全量发布”）。
* per-key 的投影 apply 进入 `LogAndApply` 的串行段（flush 本来就在 gate 内做同样的事），
  与 index-beta 同构；读路径零变化。

**空间**
* 每个 live Version 持有 snapshot 指针，chunk 级 COW 共享；唯一权威反而减少悬挂候选
  （`flush_batch_candidate_` 等），总量相当或略降；版本留存导致的快照留存略增，必须加
  per-route prune（index-beta 的 prune 同型）。
* Manifest 大小不变；registry 保留。

**风险与缓解**
* 触碰 `version_set.cc` 核心：hook 严格按 CF 门控，无 epoch 时零开销；multi-CF 批、atomic
  group、CF add/drop、WAL edit、recovery、新 Manifest 全量回归。
* delta 必须 infallible：所有可失败校验前置到封口期 + hook 撤回段（落盘前）。

### 8.7 分阶段落地与验证

| 阶段 | 内容 | 验证 |
| --- | --- | --- |
| S1 | Version 挂 snapshot + hook + stage/commit（flush 仍走旧路径） | 全回归 + 性能不回退 |
| S2 | flush 切原生，删 flush pre/post 与 gate 使用 | 并发丢更新红绿（去 gate 必红）、ASan |
| S3 | compaction 切原生，删发布段 | 24M A/B（wall、write_bytes、read ops/s） |
| S4 | rebuild/eviction/grow-shrink 切原生 | rebuild 耗时、recovery 打开时间 |
| S5 | 删 `EpochInstallGuard`/`epoch_install_in_progress_`/`install_cv_`/`PublishSnapshotLocked`，文档收尾 | 全门禁 + 24M + 崩溃恢复 |

**落地状态（2026-09-16）**：S1-S5 全部完成。`Version::epoch_snapshot_` 是唯一权威；
`ProcessManifestWrites` 在 `builder->SaveTo` 之前调用 `EpochInstallHook::ApplyEpochDeltas`，
derived facts 经 `LogAndApplyHelper` 进入同一 Version，commit/rollback 挂在 Manifest 写成功/
失败路径；flush/compaction/route-reset/rebuild 四类 delta 全部走 hook；`EpochInstallGuard`、
`epoch_install_in_progress_`、`install_cv_`、`published_` 原子别名均已删除；recovery 在首个
SuperVersion 之前直接挂到 recovered Version。门禁：release/debug/ASan 74+30+17 全绿。

每阶段门禁：release/debug/ASan 全绿、GaussDB gate 差分、24M 写读 A/B、异常注入（hook 失败、
Manifest 写失败、重建竞态）。

## 9. 已落地：handle retire on file death（激活数 = 存活 SST 数）

### 9.1 现状与目标

现状 handle 是“flush cohort 身份”：每 flush 每 route 领 1 个，scatter 只把 locator 转发到
输出文件，**只有 sink 集体回收**，因此 live handle = 未 sink 的 cohort 数，与 route 存活 SST
数无关；8-bit 命名空间（254）在持续写入下必然耗尽（§5）。目标：handle 在文件死亡时退休，
任一时刻激活 handle ≡ route 存活（带 point 证据）的 SST 数；flush claim 永不失败。

### 9.2 设计（构建在 §8 原生版本管理之上）

在 `CompactionDelta` 中携带、并在 `LogAndApply` 内 apply：

1. **Worker 流式、随文件**：leaf worker 写输出文件 F 时，collector 照旧逐 key 写 side block
   （identity + 输出 handle `ho`），零额外遍历；task 携带 `consumed_handles[route]`（plan 期
   从源投影 locator 得到）与输出文件号。侧块就是 remap 载体。
2. **Apply（infallible、有界）**：克隆该 route 的 Cuckoo（COW）→ 对输出记录做有界候选桶探测，
   `resident ∈ consumed` 才原位改写为 `ho`（不插入、不搬迁、不 dirty；并发 flush 的更新版本
   handle ∉ consumed，自然跳过）→ locator `Retire(consumed)` + adopt `ho → F`、release refs。
3. **顺序正确性**：并发 flush 是另一条 edit，按 Version 顺序先后应用；后应用者按其记录覆盖，
   天然正确，不需要 fence/重试。
4. **sink 不变**：sink 输入 handle 此时恰是 Cuckoo 驻留 handle，现有
   `retire_entries` + `RemoveCompactHandles` + `Retire` 继续成立。
5. **recovery/rebuild 不改**：每个 live 文件每 route 恰有 1 个 handle，重建后不变量自动成立。

### 9.3 删除/简化清单（已执行）

* `HasHandlePressure` 压力 sink 调度、flush 耗尽降级 dirty 已删除，claim 失败保留
  `assert(false)` + Corruption 兜底；
* 文档 §2 的“scatter 保 handle、经 locator 间接映射”语义已更新为“handle 随文件死亡退休”；
* `physical_relocate` 纯转发路径已由 `RouteHandleIndex::RemapCompactHandles` + locator
  `Retire`/`ExtendAndRemap` 取代，`RelocateDescriptor` 已删除。

### 9.4 收益与代价

**收益**：激活 handle ≡ 存活 SST 数，254 上限结构性不可触；locator/refs 收缩；读路径零变化；
`flush claim` 不再可能失败，压力调度与降级路径删除。

**代价**：per-key remap 进入 `LogAndApply` 串行段，约 15ns/条；24M 三层压实约 72M 条 →
约 1.1s CPU 摊到各次 install；Cuckoo chunk 的 COW 改写内存抖动。均与 index-beta 的每-key
索引维护同量级（其单 key 成本更高：source filter 探测 + path KSE 计算 + route shard append）。

### 9.5 验证（落地后）

8M/4MiB、24M/4MiB 复现跑分（`flush_count` 期间 locator live 数 ≈ 存活 SST 数、
`RSB_CLAIM_EXHAUST` 与 dirty 降级不再出现）；24M 全量 verify（对同 seed leveling）；
release/debug/ASan 74+30+17；24M A/B 确认读不回退、写 wall/write_bytes 不回退。
新增单测 `HandleIndexTest.RemapCompactHandlesRewritesOnlyConsumedResidents` 覆盖条件改写、
跳过并发 re-home、空消费集合与非法 handle。

## 10. 迁移总表

| 项 | 状态 |
| --- | --- |
| W1a 扁平化 | 已落地（fill 1.6-1.7× leveling，RSS 代价） |
| W1b chunk/slab 细化 | 暂缓（压 RSS；在新协议稳定后再评估） |
| W2 发布协议/去 gate | **已落地**（§8 S1-S5；gate/published_ 已删） |
| W3 flush 内联/去 stale abort | **已落地**（flush 原生 + scatter/sink remap） |
| W4 后台机器版本化 | **已落地**（rebuild/eviction/grow-shrink 走 edit） |
| handle retire on file death | **已落地**（§9；压力调度/降级已删） |
| GaussDB 侧联调 | 见 `docs/epoch_gaussdb_route_design.md` |

## 11. 正确性问题记录（2026-09-16）

本节记录本轮正确性收口：三处已修复问题（批内视图 4 处、过渡期假阴性、并发 claim 生命周期）、
以及一项被否决的读路径“优化”。相关诊断代码保留，但全部由环境变量门控、默认零开销、惰性分配。

### 11.1 已修复：同一安装批次内的状态组合漏洞（4 处）

`EpochInstallHook` 在 `ProcessManifestWrites` 内按 `batch_edits` 顺序把多个 delta 叠加在
批次视图 `next` 上；凡是读取**提交 base** 而不是 `next` 的栅栏/校验，都会把同批次更早 edit
的效果丢掉（投影镜像与 Version 事实分叉）。四处均已改为
`view = *next_io != nullptr ? next_io->get() : base.get()`：

| 函数（`db/epoch/epoch_engine.cc`） | 症状 | 修复 |
| --- | --- | --- |
| `ApplyOneCompactionDeltaLocked:1064` | 同批 flush 已 bump generation、更早 task 已消耗 tree 前缀时，stale plan 仍按 base 通过校验并被应用 | `ValidateTaskAgainst(*task, *next)` + `ApplyTaskDelta(task, *next, next.get(), transitions)` |
| `ApplyOneRouteResetDeltaLocked:1293` | 同批更早的 flush/scatter 发布被 reset 用 base 镜像覆盖 | generation 栅栏与克隆基态改用 view |
| `ApplyOneRebuildDeltaLocked:1326` | 同批 flush 的记录只存在于未提交输出，rebuild 候选按 base 栅栏通过并替换镜像 | 同上 |
| `ApplyOneFlushDeltaLocked:1673` | 同批更早的 rebuild/reset bump `rebase_generation` 后，旧 locator 镜像上封存的 patch 仍被接受 | `base_route_epoch` 校验改用 view |

验证：release + debug(ASan) 三套件 74+18+30 全绿；24M 验收 fill 249,272 ops/s、read 全量
24,000,000 found；fill 速率与修复前同窗口 A/B 无差异。

### 11.2 已修复（更早）：三处读正确性根因

1. **purge 被 `pending_outputs_` lease 泄漏钉死**：flush/compaction 失败清理路径未把输出
   file number 归还 `pending_outputs_`，obsolete SST 永久不可删、DB 持续膨胀。修复：
   `ReleaseFileNumberFromPendingOutputs(guard->marker)`（`db/epoch/epoch_engine.cc:1613/1649`、
   任务完成 `:5670`）并让 `FinishTask` 触发 `DeleteObsoleteFiles`。
2. **bottom 合并的 seq-zero 破坏快照读**：`merges_bottom` 让新记录以 seq=0 重写，旧快照读
   会把后续写入误判为可见/可覆盖。修复：`db/builder.cc:566-579` 固定
   `preserve_time_min_seqno=0`；oracle 覆盖判定加 `covering > 0`。
3. **sink 同批 base/next 覆盖**：sink 决定 clear 时读提交 base 的 route 状态，覆盖同批次
   更早 edit 的发布。修复：`old_state = next->route_state(route)`
   （`db/epoch/epoch_engine.cc:5857/5984/6112`）。

### 11.3 已修复：罕见过渡期假阴性（sink 后进程内瞬时，重开自愈）

**现象**：全新库 fill（`filluniquerandom --threads=1`）后立即 `readrandom`（8 线程、后台
sink 仍在运行），10–50 s 内出现一个 `NotFound`；miss-only oracle 复核该 key 实际存在。
同进程内不恢复，重启后 recovery 重建投影即自愈；量级约 1/24M，只在 fill 后首读窗口出现。

**根因（已确认）**：bucket slot 只存 16-bit fingerprint，两条不同 identity 会合并到同一
slot；`RouteHandleIndex::ApplyCompact` 的 blind overwrite 会把后来者（flush/scatter 输出）
的 handle 写进该 slot，于是“活文件中最新记录”的 ownership 被绑定到后来者的文件。sink
的 `RemoveCompactHandles` 按「slot 的 packed handle ∈ retired」删除条目：被合并 slot 的
stored handle 属于被消费文件时条目被删，而与之共享 fingerprint 的 identity 的最新记录仍在
其它活文件中，`ProbeHandle` 变成 `kCleanMiss` → 权威 NotFound 假阴性。重开后无被消费文件，
recovery 从活文件重建，条目重新绑定到活文件 → 自愈。

**证据**：

- 未修复版（stage-1）recovery 的 fresh builder 诊断直接报出同一 handle 映射到两个活文件
  （`epoch handle exclusivity violation: route=16 handle=2 files=3149,3156`，13991 次），
  且该轮 read 仍出现 oracle MISS；修复后 `EPOCH_VERIFY_HANDLE_EXCLUSIVE=1` 全程 0 条。
- 假阴性 key 的 fingerprint 在底部输出中确有多个不同 identity（`fpscan`：fp 0x7ed7 在
  bottom 3366–3371 命中 `7ed77a15/7ed7a5e4/7ed7f734/7ed7fdd8`），即该 fp class 天然
  alias；`RemoveCompactHandles` 的 fp-only 匹配会在其中任一条目的文件被 sink 消费时删除
  共享 slot。
- 修复后同配方连续两轮 24M fill + 192M reads：`readrandom ... (24000000 of 24000000
  found)`，0 oracle MISS；`full_key_miss=1248`（alias 候选被 SST 全键校验拦下并走
  fallback），`untrusted_fb=0`、`partial_dirty_fb=0`。
- 吞吐 A/B（同一 fill 库、48M reads、交替顺序、`--statistics=1`）：unsealed（置零版）
  725,034 / 749,959 ops/s，其中一轮 `(5999999 of 6000000 found)`（当场复现 1 个假阴性）；
  sealed（修复版）774,081 / 740,207 ops/s，两轮均 `(6000000 of 6000000 found)`。读吞吐在
  噪声范围内且修复版不低，sink 后的 fallback 代价在该 I/O-bound 场景不可测。

**修复**（三处，均为正确性约束，未改任何 benchmark/运行参数）：

1. `RouteHandleIndex::RemoveCompactHandles`：bucket slot 命中 retired handle 时不再置零，
   改为写入 D-003 marker（tombstone）。marker 对整条 fp class 的 probe 返回 `kUntrusted`，
   走 route-local fallback：对被 re-home 的 identity（bottom 可服务）与被 alias 的活
   identity 都是正确语义；置零则把 alias 变成权威 clean miss。stash 条目携带完整 32-bit
   signature（精确 identity），仍直接删除。代价：被 seal 的 class 在后续 shrink rebuild
   （或重开）清掉 marker 前走 fallback（本复现 192M reads 中 fallback ~33%，
   `clean_miss=112.9M` 仍是快速路径；吞吐 629–630k ops/s，与 I/O-bound 上限一致）。
   engine 侧既有 `ShrinkHint`（`MarkerSlots()>0`）会随后重建该 route 并回收 marker。
2. **并发 claim 生命周期**（同一轮暴露的独立缺陷）：输出 handle 在 install hook /
   `EpochInstallCommitted` 即被 `ConsumeClaims`，而 locator 直到 `AppendVersion` 才可见；
   窗口内并发任务可再次 claim 同一 handle，使两个活文件共享 handle（stage-1 诊断实锤）。
   修复：claim 消费改为延迟一档，新增 `EpochInstallHook::EpochVersionsPublished()`（在
   `version_set.cc` 安装完全部新 Version 之后调用），`EpochEngine` 在其中
   `ConsumeDeferredClaims()`。回滚批次由 `DeleteAbandonedFiles`/`ReleaseFile` 兜底，重复
   消费是 no-op。
3. handle 命名空间耗尽降级：`EpochSideBlockRegistry::FinalizeSections` 不再复用
   `probe_witness`（会制造跨活文件共享 handle），改为保留 `kHandleNull`，该 section 以
   dirty/omitted 形式发布（读侧 fallback，语义不变）。

**保留的诊断（env 门控，生产默认零开销）**：`EPOCH_VERIFY_ORACLE`（miss 时 oracle 复核并
dump）、`EPOCH_VERIFY_ORACLE_ALL`、`EPOCH_VERIFY_HANDLE_EXCLUSIVE`（fresh builder 与
`ExtendAndRemap` 采用期 handle 排他性检查）、`EPOCH_TRACE_INSTALL`（install 级 route 操作
环形 trace，仅启用时分配）；`DebugMissDump`。后续清理只需删除这些门控块，不影响功能路径。

### 11.4 已否决：bottom 探测跳过 bloom 预过滤

曾观察到 bottom 探测上的 `bloom.filter.useful` 仅 1098/125M，遂把 auth-miss 的 bottom 探测
改为 `skip_filters=true`。**评审否决**：该做法等价于改运行参数，且对纯负读（absent key）是
净退化——filter 本可在不触 index/data block 的情况下裁决。已恢复 bottom
`probe_ref(*ref)`（保留 SST 既有 filter 行为）。基于该改动的收益数字不作数，读速率以移除
后的重建复测为准（本轮未重跑）。

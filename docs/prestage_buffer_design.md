# Epoch PreStage 缓冲层设计

## 1. 目标与边界

PreStage 是位于 memtable 与 Epoch stage 0 之间的可选缓冲层。它用最多 `fanout` 个未分区、标准大小的 SST 聚合出一次完整 scatter，从而避免为了填满 stage 0 的 `fanout` 个分区而把单个 memtable 扩大到 `fanout` 倍。

```text
Memtable
  -> PreStage：最多 f 个未分区 SST
  -> 完整 f-SST scatter
  -> stage 0 的 f 个 ordered-prefix 分区
  -> 现有 Epoch Compaction tree
```

目标：

- 通过独立开关启用；关闭时与当前 Epoch 实现完全一致；
- 开启后使用普通大小 memtable，每次 flush 产生一个标准 SST；
- 已发布到 PreStage 的 SST 数量永远不超过 `fanout`；
- PreStage 点查通常为一次 Cuckoo lookup 加一次 SST probe；
- Cuckoo 没有容量配额，可以增长，但不缩容；
- 能在下一次 flush 安装前预测并完成必要扩容；
- 如果当前 flush 已发生 Cuckoo 插入失败，通过 bucket bitset 保证正确 fallback，并强制在下一次 flush 安装前修复；
- scatter 和后续 flush 的物理建表可以并行，但发布顺序严格串行；
- 不新增 `.eslab` 或其他旁路持久化文件。

## 2. 配置

新增开关：

```cpp
bool enable_epoch_prestage_buffer = false;
uint64_t prestage_cuckoo_initial_capacity = 8388608;
```

关闭时：

- flush 直接按照前缀切分到 stage 0；
- 不创建 PreStage SST、Cuckoo、碰撞表、bitset 或调度状态；
- KSE、逻辑槽位、Manifest 和 Get 行为不变。

开启时：

- memtable 使用普通 `target_file_size` 量级；
- flush 输出一个未分区 SST；
- PreStage 达到 `fanout` 个 SST 后立即 seal 并触发完整 scatter；
- `fanout <= 16`，因为 PreStage locator 只有 4 bit；超出时 DB open 返回 `InvalidArgument`。

PreStage Cuckoo 不使用 route Cuckoo 的共享容量 `Q`，也没有独立容量上限。它只受实际内存分配是否成功约束。

默认初始容量 `C0=8388608 entries` 是容量档位的下限。该值是覆盖 `target_file_size_base=64 MiB`、平均每个 KV 共 100 B、`fanout=8` 完整窗口且不越过 80% 提前扩容水位的最小二次幂档位：

```text
KeysPerSst   = ceil(64 * 1024 * 1024 / 100) = 671089
WindowKeys   = ceil(8 * 64 * 1024 * 1024 / 100) = 5368710
RequiredC0   = ceil(WindowKeys / 0.80) = 6710888
C0           = NextPowerOfTwo(RequiredC0) = 8388608
```

这里按题设的平均 KV 字节直接估算；真实 SST 还包含 internal-key、block、index 和 filter 开销，因此实际可容纳 entry 通常少于该估值，容量余量只会更大。第一次 flush 已经完成 key 收集后、正式安装前，仍使用实际 unique-key delta 做容量预检：

```text
Cfirst = max(8388608,
             NextLegalCapacity(ceil(FirstFlushUniqueKeys / 0.80)))
```

若第一批无法安全装入 8388608，则直接以 `Cfirst` 构造首张可见表，不发布较小的中间表，也不把这次首次构造计作运行期扩容。后续容量按 `Cfirst, 2*Cfirst, ...` 或满足预测需求的更高合法档位增长。

按 4-slot bucket 和 90% Cuckoo 目标装载率，`C0=8388608` 的实际基础数组为：

```text
BucketCount     = ceil(8388608 / (4 * 0.90)) = 2330169
PhysicalSlots   = 2330169 * 4                 = 9320676
SlotPayload     = 9320676 * 4 B               = 37282704 B
DirtyBucketBits = ceil(2330169 / 8)           =   291272 B
CoreTotal       =                              37573976 B
                                                35.833 MiB
```

`CoreTotal` 已包含 32-bit slot array 和一位一个 bucket 的 dirty bitset，不包含 page directory、allocator 对齐、snapshot COW 的暂时共享页以及低概率 side collision directory。

## 3. 不可变发布视图

每个 SuperVersion 固定一个不可变 PreStage 视图：

```text
PreStageView {
  generation
  // Open/Sealed is an internal transition, not a separately published
  // or persisted state: a full window is scattered in the same atomic
  // finalize publication.
  file_count
  slot[16] -> SstRef

  cuckoo
  cuckoo_capacity
  cuckoo_generation
  trust_state
  dirty_bucket_bitset

  collision_directory
  range_tombstone_index
}
```

Cuckoo、slot table、trust state、dirty bitset、side collision directory 和 range tombstone index 必须在一次 publication 中共同切换，禁止读取不同代的组合。

同一 PreStage generation 内连续 flush 使用 bucket-page COW 或等价的结构共享。写端只复制被本批增量修改的 bucket page、碰撞目录 shard 和 tombstone-index node，不复制整张 Cuckoo。Get 只读取 SuperVersion 固定的指针，不获取 mutex。

旧读者继续 pin 旧 view 和旧 SST。新 view 可以复用同一逻辑 slot number，但不会修改旧 view；文件只在旧 SuperVersion 全部释放后回收，因此不存在 locator ABA。

## 4. Cuckoo 数据结构

### 4.1 与 route Cuckoo 的关系

当前 route Cuckoo `RouteLatestIndex` 也是 32-bit entry、4-slot 双桶 Cuckoo，但其布局和生命周期语义不同：

```text
RouteLatestIndex:   fingerprint16 + KSE16
PreStageLatestIndex: fingerprint28 + SST slot4
```

因此不能直接实例化或复用 `RouteLatestIndex` 类。该类目前把 `uint16_t` fingerprint、KSE 解码、alternate-bucket tag、route collision representative、sink delete 等语义写入了实现；强行复用会引入额外转换、错误的碰撞行为或破坏 KSE 约束。

实现时也不应复制并维护第二套 Cuckoo 算法。应先从 `RouteLatestIndex` 抽取不含业务语义的公共底层：

```text
Cuckoo32Core
  - uint32_t slot storage
  - 4-slot bucket / two-bucket probing
  - alternate-bucket calculation
  - relocation search
  - bounded stash
  - bucket-page structural-sharing COW
  - attributable failure bucket reporting
  - immutable snapshot publication

RouteLatestIndex
  - fingerprint16 + KSE16 traits
  - route KSE/collision/trust/sink semantics

PreStageLatestIndex
  - fingerprint28 + SST slot4 traits
  - PreStage collision directory
  - capacity growth/high watermark
  - dirty-bucket trust and generation-clear semantics
```

entry pack/unpack 和 fingerprint 宽度必须通过编译期 traits 或分别内联的 wrapper 实现，不能在 Get 热路径加入虚函数、动态分支或通用字段。公共 core 只处理一个不透明 `uint32_t` entry；两个 wrapper 各自负责解释其位布局。

抽取过程中必须保持 route Cuckoo 的现有持久化、KSE 和 Get 行为不变，并先通过现有 route-state、capacity/trust、差分和恢复测试。PreStage 的新测试必须独立验证 28+4 编码，不能用 route Cuckoo 的 16+16 测试替代。

### 4.2 主表布局

每个主表 entry 固定为 32 bit：

```text
bits [31:4] : 28-bit fingerprint
bits [3:0]  : PreStage SST slot
```

采用 4-slot bucket、双桶探测。主表只保存每个完整 key 在 PreStage 内最新 point record 所在的 SST slot，不保存旧版本列表。

同一个 key 在较新的 flush SST 中再次出现时，增量更新 locator。旧 SST 中的记录仍由 RocksDB sequence number 管理，但不额外占用 Cuckoo entry。

### 4.3 无配额、可增长、无缩容

“不限制容量”表示：

- 不设置 Cuckoo 硬上限；
- 不参与全局 route capacity budget `Q`；
- 不驱逐；
- 不因为软件配额拒绝扩容；
- 需要时构造更大表并原子替换。

Cuckoo 仍然是有限 bucket array，因此物理上必须允许增长。增长档位建议为：

```text
Cnext = max(2 * Ccurrent,
            NextLegalCapacity(ceil(PredictedWindowKeys / 0.90)))
```

容量只增不减。已经达到的最大档位记录为 `capacity_high_watermark`；scatter 清空 generation 后，新空表仍使用该档位，不回到初始容量。

扩容在锁外完成：从当前 view 的 canonical live-key image 构建一张完整新表和新 collision directory，确认所有 key 都可插入后，在 publication gate 内校验 source generation，随后一次切换。构建期间读者继续使用旧 view。

### 4.4 Side collision directory

28-bit fingerprint 不是 full-key identity。当前 PreStage 内具有相同 fingerprint 的不同完整 key必须进入 side collision directory：

```text
fingerprint -> [(full_key, latest_slot), ...]
```

另维护 collision fingerprint set：

- fingerprint 不在集合：直接使用 Cuckoo locator；
- fingerprint 在集合：在对应的小型 group 中按 full key 精确匹配；
- group 中没有该 key：PreStage point miss；
- 外部不存在 key 偶然命中一个非碰撞 fingerprint：可能探测错误 SST，但 full-key miss 后必须 fallback，不能返回错误值或假阴性。

碰撞目录和主表同代发布。scatter 清空 PreStage 时，两者均通过 O(1) view replacement 清空，不逐 key 删除。

## 5. Trust 状态与 bucket bitset

PreStage Cuckoo 使用三态信任模型：

```text
Available
PartiallyUntrusted
Untrusted
```

### 5.1 Available

- dirty bitset 为空；
- Cuckoo hit 可以定位候选 SST；
- Cuckoo miss 对“PreStage 内不存在该 point key”具有权威性；
- 该 miss 不能终止整个 DB Get，因为 key 仍可能存在于 stage 0 或更深层。

### 5.2 PartiallyUntrusted

当一次增量插入发生可归因失败时，必须标记：

- 新 key 的两个候选 bucket；
- 被 kick 丢失 victim 的两个候选 bucket；
- kick 链上任何无法证明仍保存完整 entry 的 bucket。

dirty bitset 与失败后的表一起原子发布。查询 key 的两个候选 bucket 都干净时仍可走快速路径；任一候选 bucket 为 dirty 时，跳过 Cuckoo 结论并从新到旧 fallback 当前 PreStage SST。

普通成功插入不能清除 dirty bit。只有一次完整扩容重建成功后，才能发布新的 `Available + clean bitset`。

### 5.3 Untrusted

出现以下任一情况时整表变为 Untrusted：

- 无法把丢失 entry 归因到确定 bucket；
- dirty bucket 比例达到 40%；
- Cuckoo 或 collision-directory 内部校验失败；
- 当前 view 无法证明主表覆盖完整 canonical live-key image。

Untrusted view 不使用 Cuckoo 做任何肯定或否定判断，所有 PreStage 点查按 SST 新到旧 fallback。

PreStage 不驱逐 Untrusted 表，因为它没有容量预算；旧表仅作为旧读者持有的快照。后台立即构造更大候选表，但发布仍受 generation 校验和 flush 安装屏障约束。

## 6. 扩容触发与“下一次 flush 前完成”

扩容有两类触发器。

### 6.1 预测扩容

每次 flush 完成 key 收集后，维护以下预测量：

```text
current_unique_keys
latest_flush_unique_delta
EWMA_flush_unique_delta
max_recent_flush_unique_delta
remaining_flush_slots
```

保守预测下一次增量：

```text
PredictedNextDelta = max(latest_flush_unique_delta,
                         EWMA_flush_unique_delta,
                         max_recent_flush_unique_delta)

PredictedAfterNext = current_unique_keys + PredictedNextDelta
```

满足任一条件立即启动扩容：

```text
PredictedAfterNext > 0.80 * Ccurrent
当前实际装载率 >= 0.80
预计下一批插入的最大 kick budget 风险超过阈值
```

80% 是提前增长水位，不是 Cuckoo 的最终目标装载率。预留 10% 以上余量用于哈希分布波动，使扩容通常在插入失败前完成。

预测任务异步运行；如果下一次 flush 已经完成 BuildTable，而扩容仍未发布，则该 flush 的正式安装必须等待扩容。不能为了避免等待而向旧表强行插入。

### 6.2 失败后强制扩容

如果当前 flush 的增量 apply 已发生插入失败：

1. 当前 flush 可以与 `PartiallyUntrusted/Untrusted` view 一起原子安装，dirty bucket 查询立即 fallback；
2. 同时发布 `growth_required=true` 和目标容量；
3. 立即启动基于完整 canonical live-key image 的扩容；
4. 后续 FlushJob 可以继续锁外 BuildTable；
5. 下一次 flush install 必须阻塞，直到扩容成功发布 `Available`；
6. 扩容成功后，下一次 flush 才能向新表应用增量并安装 SST。

硬性不变量：

```text
growth_required == true
  => no subsequent PreStage flush installation

下一次 flush installation
  => source view is Available
     && predicted capacity admits the whole delta
```

如果扩容因内存分配失败而无法完成，下一次 flush 保持 pending，immutable memtable 继续提供数据，后台返回明确错误或最终触发 RocksDB 标准 write stall；不得发布残缺 Cuckoo。

### 6.3 扩容期间的并发

一次只允许一个 growth job。新的预测只提高其目标容量，不启动重复构建。候选完成时：

- source generation 和 canonical sequence 未变化：直接发布；
- 仅发生允许的增量变化：在候选上 catch-up 后再发布；
- catch-up 超出候选容量或出现插入失败：丢弃候选，并以更大档位重建；
- PreStage 已被 scatter 清空：旧候选丢弃，新空 generation 直接采用不低于目标的 capacity high watermark。

## 7. Get 接入

查询顺序固定为：

```text
mutable memtable
-> immutable memtable
-> PreStage
-> route Cuckoo/KSE direct locator
-> route-local fallback / bottom
```

PreStage Get 状态机：

```text
Available / PartiallyUntrusted clean buckets:
  Cuckoo miss
    -> 跳过所有 PreStage point SST
    -> 继续现有 Epoch Get

  Cuckoo hit 或 collision-directory exact hit
    -> slot -> one SstRef
    -> LookupFile(one SST)
    -> terminal value/deletion 则结束
    -> full-key miss 则 PreStage fallback

PartiallyUntrusted dirty buckets / Untrusted:
  -> 不采用 Cuckoo 结论
  -> PreStage SST 从新到旧 fallback
```

PreStage fallback 最多检查 `fanout` 个已发布 SST。普通 SST miss 继续；value、point deletion 或可见 range deletion terminal；I/O error 原样返回。

Get 不获取 capacity/growth mutex，不等待扩容，不读取正在构造的候选表。所有状态均来自同一 immutable PreStageView。

## 8. 范围墓碑

范围墓碑不能逐 key 写入 Cuckoo。PreStageView 必须携带同代 `RangeTombstoneIndex`，记录边界、sequence number 和来源 slot。

Get 必须在同一 snapshot sequence 下合并：

- memtable/immutable memtable 的结果；
- PreStage range tombstone watermark；
- 后续 Epoch route tombstone watermark；
- point candidate sequence。

如果 tombstone index 可以直接裁决，只探测必要 SST；不能直接裁决时进入 PreStage fallback。不能因为 Cuckoo point miss 而跳过覆盖该 key 的 PreStage range tombstone。

scatter 时，范围墓碑和 point records 一起交给 `CompactionJob/CompactionIterator`，随后进入现有 stage 0 route tombstone 语义。

## 9. Flush 接入

### 9.1 正常安装

当 view 为 `Open`、未满载且 `growth_required=false`：

1. FlushJob 在锁外构建一个普通 SST；
2. 同时收集 point-key 最新增量、完整 key hash、range tombstone metadata 和准确 unique-delta；
3. 根据实际 delta 执行容量预检；需要扩容时先完成扩容，不向容量不足的旧表 apply；
4. 在 DB mutex + Epoch publication gate 内校验 view generation 和可用 slot；
5. 只对受影响的 Cuckoo bucket page、collision shard、slot 和 tombstone node做 COW；
6. 一个 VersionEdit/Manifest transaction 安装 SST 和 PreStage delta；
7. 一次发布 Version、EpochSnapshot、PreStageView 和 SuperVersion；
8. 发布成功后才移除对应 immutable memtable。

若增量 apply 仍发生低概率插入失败，则按第 5、6 节发布 dirty bitset 和强制扩容状态，不能静默丢 entry。

### 9.2 满载封存

安装第 `fanout` 个 SST 后，在同一次 publication 中把 view 切换为 `Sealed`，并立即唤醒最高优先级 PreStage scatter。

Sealed view 禁止继续安装 flush，也禁止为新文件分配 slot。

## 10. 满载期间 flush 与 scatter 并行

允许：

```text
sealed PreStage scatter CompactionJob
  <并行>
后续 flush BuildTable
```

后续 flush 输出进入按 immutable memtable 顺序排列的 `PendingFlushOutput` 队列：

- 文件已构建，但未进入 Version；
- 不属于 PreStage，不占 slot，不更新 Cuckoo；
- 对 Get 不可见；
- immutable memtable 继续承担读可见性；
- 等待过程不持有 DB mutex、publication gate 或 scatter reservation。

严格禁止 pending flush 在 sealed scatter 之前正式安装。

## 11. PreStage scatter

唯一合法输入是 sealed generation 中完整的 `fanout` 个 SST：

```text
f 个未分区 SST
  -> 一次 merge stream
  -> 按 ordered-prefix boundary 分发
  -> stage 0 的 f 个叶子
  -> 每个叶子一个物理 SST或逻辑空槽
```

不允许 partial pick、提前消费部分 slot或先落临时 stage 0 文件。若 stage 0 输出继续形成现有 Epoch closure，应直接扩展递归 Compaction tree，并按最终叶子一次输出。

空叶子必须发布逻辑槽位，保持 KSE/epoch 相对位置不变。PreStage 自身不使用 KSE；只有输出正式进入 stage 0 时才生成对应 route KSE 增量。

scatter 锁外运行，安装前校验：

- source generation 仍为同一 sealed view；
- `fanout` 个输入 file number 和 slot 顺序未变化；
- 输入没有被其他任务 reservation；
- stage 0/递归树目标仍可提交。

失败或过期时丢弃输出并重新计划，不允许把输出 rebase 到另一 generation。

## 12. 原子安装顺序

发布顺序必须是：

1. 删除 sealed PreStage 的 `fanout` 个 SST；
2. 安装 stage 0 或递归 Compaction tree 的最终物理 SST/逻辑槽位；
3. 更新 route Cuckoo/KSE、range tombstone 和 locator delta；
4. 将 PreStage Cuckoo、dirty bitset、collision directory、slot table 和 tombstone index O(1) 替换为空 view；
5. 新空 view 使用 `capacity_high_watermark`，不缩容；
6. 一次发布 Version/EpochSnapshot/PreStageView/SuperVersion；
7. 按 memtable 顺序安装 pending flush；
8. pending 安装再次达到 `fanout` 时立即 seal，剩余 pending 输出等待下一轮。

始终满足：

```text
PublishedPreStageSstCount <= fanout
```

磁盘上可以存在未提交的 FlushJob 输出，但它不属于 DB Version。崩溃后按 RocksDB orphan-file 规则清理，数据由 WAL/immutable recovery 保证。

## 13. Manifest 与恢复

不持久化 Cuckoo bucket array，也不创建 `.eslab`。Manifest snapshot/delta保存重建所需的 canonical 信息：

- PreStage generation、当前 slot 列表（其长度隐含 file_count；Sealed 不作为
  独立状态持久化）；
- slot 到 SstRef 的映射；
- 每个 slot 的 point-key 最新信息；
- range tombstone metadata；
- capacity high watermark；
- scatter 对旧 view 的删除和新空 view 的建立。

恢复时：

1. 回放已正式安装的 PreStage SST 和 canonical key delta；
2. 使用不低于 capacity high watermark 且足以容纳全部 live key 的容量重建 Cuckoo；
3. 同时重建 collision directory 和 clean dirty bitset；
4. 完整构造成功后才发布 Available view；
5. 未完成的 pending flush 文件不在 Manifest 中，作为 orphan 清理并从 WAL 恢复。

恢复可以选择比历史 high watermark 更大的容量，但禁止选择更小容量。

## 14. 调度与停顿

优先级从高到低：

```text
1. blocking growth：已有插入失败或下一 flush 正在等待
2. sealed PreStage scatter
3. predictive growth
4. 普通 Epoch scatter/sink
```

如果 sealed view 已经开始 scatter，而同时需要 growth：

- scatter 能正常完成时，不重建即将被清空的旧表；
- 只提升 capacity high watermark，使下一空 generation 直接使用新档位；
- scatter 失败并继续保留旧 view 时，dirty bucket fallback 仍保证正确性。

`WaitForCompact` 必须等待：

- blocking/predictive growth 收敛；
- sealed scatter 和递归 Compaction 收敛；
- pending flush 按序完成安装；
- 不存在 `growth_required`，且不存在待执行的满窗口 scatter 事务（满窗口
  不会以独立 Sealed view 对读者可见）。

无法分配扩容内存时，不能跳过屏障。系统保留旧 view 和 immutable memtable，报告后台错误并按 RocksDB 标准机制产生 write stall。

## 15. 指标

读路径指标应采样或 thread-local 聚合，避免共享原子成为热点：

```text
prestage_get_hit
prestage_get_miss
prestage_direct_sst_probe
prestage_false_candidate_fallback
prestage_partial_dirty_fallback
prestage_untrusted_fallback
prestage_fallback_sst_probes
prestage_collision_groups/keys

prestage_cuckoo_entries/capacity/load_factor
prestage_dirty_buckets/dirty_ratio
prestage_predictive_growth_started/succeeded
prestage_blocking_growth_started/succeeded/failed
prestage_growth_wait_micros

prestage_visible_sst_count
prestage_seal_count
prestage_scatter_count
prestage_pending_flush_outputs
prestage_flush_install_wait_micros
```

## 16. 正确性验收

必须独立覆盖：

- 开关关闭时当前行为不变；
- 开启后可见 PreStage SST 永远不超过 `fanout`；
- 相同 key 跨多个 SST 更新、point delete、range delete 和 snapshot read均返回最新可见版本；
- 28-bit fingerprint 冲突由 side directory 精确区分；
- 外部 fingerprint 假阳性只触发 fallback，不产生错误值或假阴性；
- 可归因插入失败正确标记所有相关 dirty bucket；
- clean bucket 仍走快速路径，dirty bucket 强制 fallback；
- dirty ratio 达到 40% 后整表 Untrusted；
- 插入失败后下一次 flush install 必须等到扩容完成；
- 预测容量不足时扩容在下一次 flush install 前完成；
- 扩容后 dirty bitset 清空、全部 canonical key 可命中且容量不缩小；
- scatter 清空 Cuckoo、bitset 和 collision directory，不逐 key 删除；
- scatter 与 flush BuildTable 强制交错时，正式安装顺序不反转；
- stage 0 空输出生成逻辑槽位，KSE 不错位；
- Manifest rollover、reopen、WAL recovery 和故障注入下无半发布状态；
- 与标准 RocksDB DB、iterator 和 snapshot oracle 做多 seed 差分。

## 17. 性能验收

统一使用 Release 构建，对比：

```text
A. PreStage off + fanout 倍 memtable
B. PreStage on  + 普通大小 memtable
```

至少报告：

- fillrandom 吞吐、峰值 memtable 内存和 flush stall；
- scatter 输入/输出字节、写放大和 `WaitForCompact` 时间；
- 8M keys、8 x 4M readrandom 的 cold/warm 吞吐；
- 平均 SST probe、Cuckoo hit/miss、dirty fallback 和假阳性 fallback；
- 预测扩容成功率、blocking growth 次数和等待时间；
- Cuckoo capacity high watermark 与实际峰值 entries；
- reopen 时 Cuckoo/collision directory 重建耗时。

验收目标是在明显降低 memtable 峰值内存的同时，使正常 flush 不发生同步扩容；插入失败后的不可信窗口不产生错误结果；稳态读写吞吐达到当前 Epoch 方案同级水准。

---

## 18. 实现说明（index-refactored 分支）

本节记录本仓库中该设计的落地实现与有意取舍（deviations）。

### 18.1 代码布局

```text
table/epoch_slab/cuckoo32_core.h      公共 32-bit Cuckoo 核心（自 RouteLatestIndex 抽取）
table/epoch_slab/route_latest_index.* fingerprint16+KSE16 wrapper（行为不变，route 测试全绿）
table/epoch_slab/prestage_latest_index.*  fingerprint28+slot4 wrapper + side collision directory
db/epoch/prestage_buffer.*            PrestageView（不可变发布视图）+ PrestageBuffer（写端）
db/epoch/epoch_engine.*               flush/finalize/Get/Recover 接入
db/epoch/epoch_manifest_records.*     kPrestageDelta 记录（slot add / key→slot / reset / high watermark）
include/rocksdb/epoch_slab_options.h  enable_epoch_prestage_buffer / prestage_cuckoo_initial_capacity
```

`Cuckoo32Core` 以 `Traits::HintOf(entry)` 模板参数区分两种 entry 编码的
alternate-bucket 反射输入；slot 存储、4-slot 双桶、重定位、bounded stash、
chunk 级 COW 发布、可归因失败上报全部由核心承载，两个 wrapper 各自解释位布局，
Get 热路径无虚函数/动态分支。`RouteLatestIndex` 外部 API 与行为保持不变。

### 18.2 发布与 scatter 串行化取舍

Seal 与 scatter 在**同一个 finalize 事务**内原子完成（§12 的安装顺序）：
本次 flush 使发布 slot 数到达 `fanout` 时，finalize 先安装 scatter 的
stage-0 输出（KSE/route delta/分区文件），随后 O(1) 重置 PreStage 视图，
再在新的空 generation 中安装后续 flush。因此：

- `Sealed` 状态永远不会作为独立代次持久化，Manifest 中不存在半发布状态；
- `PublishedPreStageSstCount <= fanout` 是逐次发布的不变量；
- scatter 的物理建表在 BuildAndStage（锁外）预构建，并在 finalize 内校验
  source generation 与 consumed 文件列表；校验失败或视图过期时在 gate 内
  重建（罕见路径），不允许 rebase 到另一 generation；
- §10 的“scatter 与后续 flush 物理建表并行”退化为 gate 内串行安装
  （等待语义与 §6.1 一致），并行建表作为后续优化项。

### 18.3 扩容执行模型

预测扩容与失败后强制扩容均在 finalize 的 writer gate 内同步完成：
预测容量不足时先扩容再 apply；可归因插入失败时原子发布 dirty bitset 视图
并立即基于 canonical live-key image 重建（成功则直接发布
`Available + clean bitset`，失败则整个 flush batch 中止重试，不发布残缺
Cuckoo）。这满足 §6 的硬性不变量“下一次 flush installation 前必须完成修复”，
代价是扩容时间计入该次 flush 的安装延迟。

### 18.4 范围墓碑

`RangeTombstoneIndex` 由既有 route tombstone log 承担：flush 的范围墓碑
照常进入 route 状态与 tombstone-only SST（同一发布事务），Get 在 PreStage
探测前先以 route tombstone watermark 参与 `GetState` 终态裁决，因此
Cuckoo point miss 不会跳过覆盖该 key 的 PreStage 时代墓碑。

### 18.5 Manifest 与恢复

- `kPrestageDelta` 记录承载 slot 增加（SstRef）、key→slot 增量、reset 与
  capacity high watermark；`BuildManifestSnapshot` 将其折叠为一条全量记录；
- 恢复时按 record_seq 顺序回放，重建 slot 表、canonical key image，并以
  `max(high_watermark, ceil(live/0.9))` 的最小合法档位重建 Cuckoo 后发布
  Available view；全新构建失败则发布 Untrusted（读路径全量 fallback）；
- 未进入 Version 的被 scatter 消费的 flush 输出按 orphan 清理（§12）；
- prestage 开关本身不持久化；Manifest 中存在 PreStage 记录而开关关闭时
  open 返回 `InvalidArgument`，`fanout > 16` 同样拒绝。

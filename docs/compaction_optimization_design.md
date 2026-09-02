# Epoch Compaction 优化方案

## 1. 目标与边界

本文定义当前 Epoch Compaction 的性能优化目标。方案保留现有 EpochSnapshot、逻辑槽位、KSE、RocksDB `CompactionJob` 和 writer publication gate；不引入另一套 LSM、Manifest 或持久化协议。

目标按优先级排列：

1. 一个 coordinator 串行决定任务和安装，多个物理 `CompactionJob` 在无冲突时并行执行；
2. scatter 和 sink 在满足条件时都直接 trivial move，完全跳过归并和 SST 重写；
3. 普通 Compaction 只处理实际受影响的 partition、route 和 bottom overlap；
4. 任何优化都不能改变 KSE、logical slot、range tombstone 或 SuperVersion 一致性语义。

不在本文范围内：新的调度算法、磁盘二级缓存、改变 fanout/epoch 编码、放宽底层 range 有序约束。

---

## 2. 当前瓶颈

当前 `RunOneCompaction()` 持有全局 executor，从 pick 到 Job 完成再到 install 都是单线程：

```text
pick -> plan -> Prepare -> Run -> install -> next pick
```

即使两个任务的输入 SST、逻辑 partition 和 bottom route 完全独立，也无法并行。

当前 `ExecuteCompactionTree()` 对所有物理输入统一创建 `CompactionJob`。因此以下场景也会重写 SST：

```text
一个 H-1 SST
bottom 无 overlap
无跨界 range tombstone
```

此外，普通任务仍可能为未改变的 route/partition 复制或编码无关元数据。优化重点是减少物理工作和 publication delta，而不是扩大锁范围。

---

## 3. 总体架构

```text
EpochCompactionCoordinator (单一)
  ├─ Pick/Plan
  ├─ 冲突检查与 reservation
  ├─ trivial-move 直接任务
  ├─ 提交物理 Job 到 worker pool
  └─ 串行 install queue

Compaction workers (多个)
  ├─ CompactionJob::Prepare
  ├─ CompactionJob::Run
  ├─ SST merge/output
  └─ 输出 metadata
```

### 3.1 coordinator 的职责

coordinator 是唯一能够从 EpochSnapshot 选择新任务的实体，负责：

- 读取一个不可变 plan snapshot；
- 构造 scatter tree 或 sink plan；
- 判断 trivial move；
- reservation 物理输入和逻辑输入位置；
- 保证任务之间没有输入/输出/route 冲突；
- 将物理任务提交给 worker；
- 接收完成结果并串行进入 install；
- 失败时释放 reservation 并重新规划。

coordinator 不执行 SST 读取、merge 或输出写入。

### 3.2 worker 数量

默认 worker 数建议为：

```text
min(max_background_compactions, CPU cores / 2)
```

并设置上限，避免 Compaction 与 foreground Get/Put 争抢全部 CPU 和 I/O。worker 数是运行时参数，不改变 Epoch 语义。

### 3.3 两种锁的边界

调度锁只保护：

```text
task queue、reservation、active task bookkeeping
```

writer gate/DB mutex 只保护：

```text
最新 snapshot 校验、最小 metadata delta、LogAndApply、SuperVersion publication
```

物理 CompactionJob 全部在锁外运行。Get 不获取任何一把锁。

---

## 4. reservation 与并行安全

每个任务必须携带以下 reservation：

```text
PhysicalInputs:
  输入 file number 集合

LogicalInputs:
  (level, partition, oldest slot count/range)

BottomInputs:
  受影响 route 的 bottom overlap file 集合

RouteMutation:
  需要删除 Cuckoo key 或推进 sink shift 的 route 集合
```

两个任务只有在以下条件同时满足时才允许并行：

- `PhysicalInputs` 不相交；
- `LogicalInputs` 不消费同一 partition 的重叠 oldest prefix；
- `BottomInputs` 不相交；
- `RouteMutation` 不相交，除非 coordinator 能证明两个 mutation 可交换且 install 顺序有确定的增量语义；
- 一个任务不依赖另一个任务尚未发布的输出。

reservation 只在任务生命周期内有效。任务失败、过期或安装完成后立即释放。

仅检查 file number 不足以保证安全：两个不同物理 SST 可能竞争同一个 logical FIFO 或 sink shift。

---

## 5. 任务生命周期

```text
S0 = plan snapshot

coordinator:
  1. 从 S0 pick/plan
  2. 判断 trivial move 或物理 Job
  3. 原子取得 reservation
  4. 记录 source generation/record_seq
  5. launch

worker:
  6. 锁外执行 trivial move metadata preparation 或 CompactionJob
  7. 生成 immutable result

coordinator install:
  8. 获取 DB mutex + writer gate
  9. 读取最新 committed snapshot S1
 10. 校验 reservation、输入 oldest prefix、bottom overlap、generation
 11. 基于 S1 构造最小 COW delta
 12. LogAndApply + Manifest delta
 13. 安装 Version/EpochSnapshot/SuperVersion 一次
 14. 释放 reservation
```

如果第 10 步失败，结果不能 rebase：

```text
Incomplete -> 丢弃物理输出 -> 释放 reservation -> 重新 plan
```

这样并行不会破坏当前 publication 一致性模型。

---

## 6. Scatter 优化

### 6.1 递归 tree 保留

递归 Compaction tree 仍然用于一次规划多个逻辑叶子：

```text
root closure
  -> child partition closure
  -> final leaf
```

中间节点只表示逻辑路由，不产生临时 SST。最终叶子按 ordered range 交给一个 `CompactionJob`，每个叶子最多生成一个输出 SST。

### 6.2 Scatter trivial move

普通 scatter 的输入通常需要重新按 child partition 分发，因此不能把任意输入直接移动到 child。以下情况可以直接 trivial move：

```text
1. 输入恰为一个物理 SST；
2. 该 SST 的 user-key range 完全落在一个目标 child partition；
3. 不需要拆分到其他 child；
4. 没有会跨越目标边界的 range tombstone；
5. 输入和目标 child 均未被其他任务 reservation；
6. KSE 位置变换与逻辑槽位变换已由 planner 证明等价。
```

此时不打开 SST、不运行 Job、不写新文件，只做：

```text
删除父 partition 的 oldest slot
在目标 child partition 追加同一 SstRef
写最小 partition/occupancy locator delta
```

如果一个父 SST 覆盖多个 child，或者需要拆分，仍使用 `CompactionJob`。

### 6.3 Scatter 输出优化

- 预先按最终 leaf range 设置 subcompaction boundaries；
- 一个 leaf 只允许一个 output file；
- 空 leaf 只追加 logical empty slot，不创建空 SST；
- 不为 scatter 更新 Cuckoo/KSE；
- Manifest 只编码被删除的输入槽位和被添加的叶子槽位。

---

## 7. Sink 优化

### 7.1 Sink trivial move 条件

H-1 到 bottom 的 sink 在以下条件下可以直接移动：

```text
1. 本次只消费一个 H-1 物理 SST；
2. bottom route 没有 key-range overlap SST；
3. H-1 SST 的 user-key range 完全属于该 bottom route；
4. SST 中没有需要影响其他 bottom range 的 range tombstone；
5. 不需要与 bottom point history 归并；
6. 输入没有被其他 Compaction reservation；
7. 当前 route 的 Cuckoo 删除集合可从 Manifest/Job metadata 精确获得；
8. sink shift/bias 的增量可在当前 KSE 规则下直接计算。
```

直接移动的物理动作：

```text
不读取 SST 内容
不创建 CompactionJob
不写新 SST
不分配 output file number
```

逻辑动作：

```text
H-1 oldest slot -> bottom route entry
删除已沉底 key 的 Cuckoo entry
推进 sink shift/bias
追加最小 Manifest route/partition delta
```

### 7.2 Range tombstone 的限制

“没有重叠 point SST”不是充分条件。以下任一情况都必须走普通 sink merge：

- range tombstone 跨越 bottom 文件边界；
- tombstone sequence 可能覆盖 bottom 中其他 SST 的 point；
- 无法从 route metadata 判断 tombstone 的完整影响范围；
- bottom 中存在同 key 的历史版本，需要 CompactionIterator 做可见性合并。

### 7.3 Sink merge

不满足 trivial move 时：

```text
H-1 输入 + bottom overlap 输入
  -> 一个 CompactionJob
  -> 一个或多个 bottom leaf output
```

`processed_user_keys` 只用于 install 阶段的条件删除：重新读取最新 route state，只有当前 locator 仍指向本次消费位置时才删除 Cuckoo entry。并发 flush 写入的新版本必须保留。

---

## 8. 多 Job 并行模型

### 8.1 发起多个 Job

coordinator 在一次调度轮中可以连续发起多个独立任务：

```text
reserve A -> launch Job A
reserve B -> launch Job B
reserve C -> launch trivial move C
```

A、B 的物理 merge 可以并行；C 不占用 worker，只等待 coordinator install。

### 8.2 完成和安装

物理结果完成顺序不决定逻辑提交顺序。coordinator 按可安装顺序处理结果，每次安装都重新校验最新 snapshot。

建议优先安装：

1. 只修改 metadata 的 trivial move；
2. 已完成且不需要等待其他任务的普通 Job；
3. 依赖更深层结果的任务。

如果一个较早 plan 被后续安装改变，不能强制 rebase；直接让该 Job 失败并重试通常比增加复杂合并逻辑更便宜。

### 8.3 任务背压

限制以下任一条件即可停止继续发起任务：

- active physical Jobs 达到 worker 上限；
- pending output file 数达到阈值；
- reserved input/route 数达到阈值；
- compaction write bandwidth 或 CPU 达到配置上限；
- publication queue 堆积超过阈值。

背压只影响新任务发起，不改变已发布数据的正确性。

---

## 9. 局部 COW 与 publication

### 9.1 Compaction 安装只复制受影响结构

新 snapshot 使用结构共享 COW：

```text
levels directory       -> 共享
被修改 level directory -> 复制
被修改 partition list  -> 复制
未修改 partition       -> 共享

bottom route chunks     -> 共享
受影响 route chunk     -> 复制

route state chunks      -> 共享
受影响 route chunk      -> 复制

tombstone directory     -> 无更新时共享
                          有追加时复制
```

普通 Compaction 不得复制完整 route/bottom/levels 数组，也不得重建整个 Cuckoo。

### 9.2 一次提交

每个 install 仍然只有：

```text
一次 Manifest append
一次 VersionSet::LogAndApply
一次 EpochSnapshot publication
一次 SuperVersion 安装
```

多个物理 Job 可以并行，但不能各自绕过 coordinator 直接写 Manifest 或发布 snapshot。

---

## 10. 失败、崩溃和恢复

### 10.1 Job 失败

- 释放物理和逻辑 reservation；
- 删除/回收未安装输出；
- 不改变 committed EpochSnapshot；
- coordinator 重新 pick。

### 10.2 安装失败

- candidate 永远不可见；
- 不恢复旧全局 snapshot；
- 若 Manifest 未提交，物理 Job 结果废弃；
- 若 Manifest 已提交，必须能由 Manifest replay 唯一恢复；
- reservation 在确认结果后释放。

### 10.3 进程崩溃

恢复只回放已提交 Manifest：

```text
VersionEdit + Epoch delta
  -> 重建 partition/bottom/route state
  -> 校验非零 locator 文件存在
  -> 发布初始 SuperVersion
```

未安装的 output 不得出现在 EpochSnapshot，按 RocksDB pending-output/obsolete-file 机制处理。

---

## 11. 低复杂度的附加优化

### 11.1 任务级 trivial move 批处理

同一 install 批次中，若多个 route 的 trivial move 互不冲突，可以合并为一个 publication：

```text
多个 route metadata delta
  -> 一个 COW snapshot
  -> 一个 Manifest append
  -> 一个 LogAndApply
```

### 11.2 增量 processed-key 去重

sink 只保留本次任务的有序去重 user key，避免重复哈希、重复 KSE lookup 和重复删除。

### 11.3 预计算叶子边界

Compaction tree plan 阶段缓存最终 leaf 的 range 和 partition，worker 不重复计算 route/range 映射。

### 11.4 直接复用 file metadata

trivial move 直接复用原 `SstRef`/file number；普通 Job 只从 `FileMetaData` 构造必要字段，不复制无关 table properties。

### 11.5 合并 publication 唤醒

多个完成任务只触发一次 coordinator wakeup；flush 完成也只设置一个 compaction requested 标志，避免条件变量频繁抖动。

### 11.6 快速 no-op

以下情况不得启动物理 Job：

- tree 只有 logical empty input 且没有 bottom overlap；
- sink 输入全部是 logical empty slot 且无 bottom overlap；
- 计划最终没有物理输出且只需 occupancy/shift 更新。

这种任务只执行 metadata-only install。

### 11.7 reservation 失败快速退出

不能取得 reservation 时不创建 Job、不分配 output file、不打开输入 SST；等待当前任务完成后再重试。

---

## 12. 指标

至少记录：

```text
coordinator:
  plan_count
  reservation_success/failure
  active_jobs
  install_queue_depth
  stale_plan_retry

physical:
  compaction_job_count
  input_sst_count/bytes
  output_sst_count/bytes
  job_run_time
  trivial_move_count
  trivial_move_bytes
  metadata_only_count

parallelism:
  worker_utilization
  jobs_in_flight
  overlap_rejection_count
  output_backpressure_time

publication:
  install_time
  manifest_bytes
  snapshot_cow_levels
  snapshot_cow_partitions
  bottom_chunks_copied
  route_chunks_copied
  tombstone_list_copied
```

重点观察：

```text
physical bytes rewritten / logical bytes moved
trivial move ratio
平均 active Job 数
stale plan 重试率
publication 时间占 Compaction 总时间比例
```

---

## 13. 测试与验收

### 13.1 正确性

- scatter 单 SST 完整落入一个 child 时 trivial move，结果与普通 Job 一致；
- scatter 跨 child 时禁止 trivial move；
- sink 单 SST、无 bottom overlap 时 trivial move；
- sink 存在 point overlap 时走 merge；
- sink 存在跨界 range tombstone 时走 merge；
- logical empty scatter/sink 不创建物理输出；
- 并发 flush 在 sink Job 运行期间写入的新版本不被删除；
- stale plan 安装被拒绝并重试；
- 任意任务失败不回滚其他已提交任务；
- reopen 后与运行中结果一致。

### 13.2 并行

构造至少四个互不重叠 route/partition：

```text
单 worker 与多 worker 的最终 key/value 完全一致
多个 Job 同时处于 Run 状态
同输入 reservation 被拒绝
同 logical FIFO reservation 被拒绝
不同 route sink 可并行
```

### 13.3 COW

- 未修改 level/partition/bottom chunk/route chunk 的 identity 在新旧 snapshot 间相同；
- 受影响结构 identity 不同；
- tombstone 无更新时 list identity 相同；
- tombstone 追加时旧 snapshot 内容不变；
- 并发读者在旧 snapshot 上读取不受新 install 影响。

### 13.4 性能

在 release 构建、相同 table/index/filter 配置下比较：

- 单 worker 与多 worker compaction 吞吐；
- trivial move 开启/关闭；
- readrandom、readwhilewriting；
- flush latency、write stall、后台 CPU/I/O；
- `waitforcompaction` drain 时间。

目标不是无限增加 worker，而是：

```text
在不增加错误率和 stale retry 风暴的前提下，
提高物理 Job 并行度，减少 SST 重写，
使后台吞吐和稳定读性能达到 RocksDB leveling 同级别。
```

---

## 14. 实施顺序

1. 先实现并测试 scatter/sink trivial move，保持单 coordinator；
2. 将 `compaction_exec_mu_` 的保护范围收缩到 pick/reservation；
3. 增加固定大小 worker pool 和任务完成队列；
4. 加入 logical FIFO、bottom overlap、route mutation reservation；
5. 将完成任务统一接入现有 writer gate install；
6. 验证局部 COW identity 和旧 snapshot 不变；
7. 开启多 worker，并逐步增加并行度；
8. 最后进行完整 workload 和 leveling 对比。

任何阶段都不得通过扩大 fallback、跳过输入校验或放宽 range tombstone 条件来换取性能数字。

---

## 15. 最终形态

最终系统应表现为：

```text
一个 coordinator 维护唯一逻辑顺序
多个 worker 并行执行互不冲突的物理 CompactionJob
满足条件的 scatter/sink 直接 trivial move
所有 install 都基于最新 snapshot 做最小局部 COW
Manifest、Version、EpochSnapshot、SuperVersion 一次一致发布
```

因此，Compaction 的主要成本从“重复扫描、重复重写和全局串行等待”收敛为：

```text
必要的 SST merge
+ 必要的 bottom overlap 处理
+ 受影响元数据的局部 COW
+ 一次一致性 publication
```

在上述不变量和测试全部满足后，才可将多 worker 与 trivial move 作为生产默认优化打开。

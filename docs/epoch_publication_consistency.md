# Epoch 元数据发布一致性问题：来源、复现、修复与验收

## 1. 文档目的

本文记录当前 Epoch Compaction 实现中已经确定的并发正确性问题，并给出完整的修复边界和验收标准。

问题的本质不是 Cuckoo 漏 key，也不是 CompactionJob 丢失了 point entry，而是：

> RocksDB Version 的物理 SST 状态与 EpochSnapshot 中的 Cuckoo、KSE、逻辑槽位和物理 locator 没有作为同一个提交事务发布。

在 flush 与 sink 并发时，一个较早构造的 flush 候选快照可能在 sink 完成之后才发布，从而覆盖 sink 已经发布的新状态。最终读路径会使用旧 KSE/locator 定位已经被删除的 SST，而 RocksDB Version 中只保留 sink 生成的新 SST。

本文将以下内容作为同一个问题处理：

1. 问题来源与代码边界；
2. 确定性复现及证据；
3. 竞态发生的完整时序；
4. 现有 post-commit rebase 为什么无效；
5. writer-only 安装事务的修复方案；
6. flush 批量提交、Compaction、Manifest 和 SuperVersion 的一致性延伸；
7. 性能友好的完整 Get 状态机；
8. 分层正确性验收和最终系统不变量。

本文只描述 Manifest-only 方案。`.eslab` 已经退出设计，不得重新引入 `.eslab` 文件、配置、恢复路径、测试或兼容逻辑。

---

## 2. 当前架构背景

### 2.1 两套必须一致的状态

一次 flush、scatter 或 sink 同时改变两类状态。

第一类是 RocksDB 原生物理状态：

- Version 中的 SST add/delete；
- TableCache 可访问的文件；
- SuperVersion 固定的 memtable、immutable memtable 和 Version；
- Manifest 中的 VersionEdit。

第二类是 Epoch 查询状态：

- 每个 partition 的物理 SST FIFO；
- logical empty slot；
- route Cuckoo 中的 `key -> KSE`；
- `KSE -> KeyLocation -> SST` 的 locator；
- bottom route 的有序、互不重叠 SST 索引；
- route tombstone；
- sink shift、record sequence 和其他恢复所需增量。

这两类状态不能分别按照不同的并发顺序发布。任何一个读视图都必须看到同一次提交产生的 Version 和 EpochSnapshot。

### 2.2 当前发布路径

flush 当前大致执行：

```text
BuildAndStage
    -> PublishAndAttachToEdit
        -> load published_
        -> Clone()
        -> 应用 flush 输出和 route delta
        -> 编码 Manifest record
        -> 保存 pending_snapshot_
    -> TryInstallMemtableFlushResults
        -> LogAndApply
    -> CommitManifestPublication
        -> atomic_store(published_, pending_snapshot_)
```

Compaction 当前大致执行：

```text
规划 Compaction tree
    -> CompactionJob::Prepare/Run
    -> 在 DB mutex 下重新校验输入
    -> Clone 当前 EpochSnapshot
    -> 应用 scatter/sink 增量
    -> LogAndApply
    -> atomic_store(published_, next)
    -> InstallSuperVersionAndScheduleWork
```

单独看每条路径都像是“Version 先安装，EpochSnapshot 后发布”，但两条路径之间没有覆盖整个事务的共同串行化边界。

---

## 3. 已复现的问题

### 3.1 复现 workload

并发插入压力测试可以稳定暴露该问题：

```bash
./build/tools/epoch_insert_stress \
  100000 8 /tmp/epoch_insert_stress_repro
```

建议在修复前后均补充更大规模验证：

```bash
./build/tools/epoch_insert_stress \
  200000 8 /tmp/epoch_insert_stress_repro_200k
```

复现需要保留以下诊断信息：

- 失败 key 和 route；
- 每层对应 partition 的逻辑槽位与物理文件号；
- bottom 文件范围；
- Cuckoo 的 found/trusted/KSE；
- KSE locator 的 level/partition/position/file number；
- Version 中当前实际存在的文件；
- scatter/sink 的输入输出文件号；
- sink 收集和删除的 key 数；
- sink shift 前后值。

### 3.2 失败样例

已经观测到的失败状态为：

```text
key   = key0000000000012b35...
route = 6

level 0 / partition 1: empty
level 1 / partition 6: file 20
bottom route 6: empty

Cuckoo:
  found   = 1
  trusted = 1
  kse     = 0
  shift   = 0

locator:
  level     = 1
  partition = 6
  position  = 0
  file      = 20

Get:
  LookupFile(file 20) -> NotFound
```

物理 Compaction 历史为：

```text
JOB 6: files 19,17,14,11 -> file 20, 100000 keys
JOB 7: file 20           -> file 21, 100000 keys
```

最终目录中只有 file 21，file 20 已经被 sink 消费并替换。

sink 诊断同时证明 key 收集和删除计算已经完成：

```text
epoch sink: routes=1 processed_keys=100000
epoch sink route=6 deletes=100000 shift=4
```

但最终发布的 Epoch 状态仍然表现为：

```text
route 6 Cuckoo 仍包含全部 key
sink_shift = 0
partition locator 仍指向 file 20
bottom 为空
```

### 3.3 由证据可以排除的方向

本次失败不能归因于以下问题：

- `CompactionIterator` 把非空输入错误压成空输出：file 21 已生成且包含预期处理规模；
- sink 没有遍历到 route 6：日志明确显示处理了 route 6；
- sink 没有找到需要删除的 key：`deletes=100000`；
- sink shift 没计算：日志中的 shift 为 4；
- Cuckoo 表天然漏 key：失败时 Cuckoo 明确返回 found；
- bottom range lookup 选择了错误 SST：失败快照中的 bottom 为空，错误定位发生在非底层 file 20。

因此，根因位于候选状态的最终安装和发布顺序。

---

## 4. 根因分析

### 4.1 典型 lost-update 时序

设初始已发布状态为 `S0`。

```text
Flush F                                Sink C
-------                                ------
读取 S0
基于 S0 构造 flush candidate SF
进入 Manifest/Version 安装
期间 LogAndApply 可释放 DB mutex
                                       读取更新后的可见状态
                                       CompactionJob 生成 file 21
                                       删除 file 20
                                       删除 route 6 Cuckoo keys
                                       sink_shift += 4
                                       发布 SC
重新获得执行机会
读取/判断 current
发布 SF 或基于过期 current 的 rebase
```

最终得到：

```text
RocksDB Version = sink 后的物理状态（只有 file 21）
EpochSnapshot   = flush 的旧逻辑状态（仍指向 file 20）
```

这是典型的 read-modify-write lost update。`published_` 的单次 load/store 是原子的，不代表“load -> Clone -> rebase -> store”整个事务是原子的。

### 4.2 为什么 post-commit rebase 不能修复

当前 `CommitManifestPublication()` 会在发现 `current != published_previous_` 时尝试 rebase。但它仍然存在窗口：

```text
flush commit: load current = S1
sink commit:  store current = S2
flush commit: store rebased(S1) = S3
```

比较指针只能发现“读取之前已经发生的更新”，不能阻止“读取之后、写入之前发生的更新”。

更严重的是，KSE 和 route delta 已经在 Manifest 写入前编码。如果 VersionEdit 已持久化旧 KSE，随后只在内存中用新 epoch 重新计算 KSE，会产生：

```text
运行时内存状态 != 重启后 Manifest 回放状态
```

因此 rebase 必须发生在最终 Manifest record 编码之前，不能发生在 `LogAndApply` 成功之后。

### 4.3 当前 abort 也可能覆盖新状态

当前 abort 保存 `published_previous_`，失败时重新写回它。这只有在候选已经提前公开、且没有其他发布者时才可能安全。

候选既然应当保持私有，abort 正确语义只能是：

```text
丢弃 candidate 和 transient delta
```

它绝不能执行：

```text
atomic_store(published_, published_previous_)
```

否则 abort 本身也可能覆盖已经成功发布的 sink 或其他 flush。

### 4.4 RocksDB 并发 flush 的批量提交语义

`TryInstallMemtableFlushResults()` 不是“当前 FlushJob 的 edit 必然由当前线程立即提交”。它允许：

1. 某个 flush 先完成，但更老的 memtable 尚未完成，因此暂不写 Manifest；
2. 发现 `commit_in_progress_` 后直接返回 OK，由另一个线程完成提交；
3. 一个提交线程按 memtable 顺序批量提交多个已完成 flush 的 edit。

所以不能把 EpochSnapshot 生命周期绑定到某个 FlushJob 的函数返回。

错误模型是：

```text
FlushJob 成功返回 -> 发布这个 FlushJob 的 EpochSnapshot
```

正确模型是：

```text
某一批 VersionEdit 实际按顺序写入 Manifest 并安装
    -> 按完全相同的顺序应用对应 Epoch delta
    -> 发布该批次合并后的唯一 EpochSnapshot
```

### 4.5 Version 与 EpochSnapshot 是两个独立读源

当前 Get 已经持有 `SuperVersion* sv`，但 EpochSnapshot 又从全局 `published_` 单独加载。

这允许读线程组合：

- 旧 SuperVersion + 新 EpochSnapshot；
- 新 SuperVersion + 旧 EpochSnapshot。

即使彻底解决 writer lost update，这个读取组合仍然缺少严格的一致性保证。EpochSnapshot 应当成为 SuperVersion 的一部分，使一次 SuperVersion pin 同时固定物理和逻辑视图。

---

## 5. 修复目标与核心不变量

### 5.1 提交原子性

每次 flush/scatter/sink 的以下内容必须属于一个提交事务：

```text
Version SST add/delete
logical slot add/delete
partition FIFO 增量
route Cuckoo 增量
KSE 与 locator
bottom range index
route tombstone
sink shift
Manifest delta
SuperVersion 中的 EpochSnapshot
```

不能只保证每个字段自身线程安全，必须保证它们按照同一提交顺序一起可见。

### 5.2 两个最终不变量

物理一致性：

```text
已发布 EpochSnapshot 引用的每个非零 SST，
必须存在于同一个 SuperVersion 的 Version 中。
```

恢复一致性：

```text
Manifest 中每个 route delta 的 KSE 和 locator，
必须等于该 delta 在实际 Version 提交顺序下计算出的结果。
```

还必须满足：

- logical zero slot 可以参与 KSE 数学位置，但不得触发物理文件访问；
- scatter 不修改 key 的 KSE/Cuckoo，只修改相应逻辑槽位和 locator 增量；
- flush 为新 key/新版本写入当前准确 KSE；
- sink 只删除当前 KSE 仍指向被消费槽位的 key；
- 新 flush 已覆盖的同名 key 不得被并发 sink 误删；
- bottom SST 按 key range 有序且互不重叠；
- authoritative miss 在 bottom 无候选或唯一候选 miss 后必须终止。

---

## 6. 修复方案

### 6.1 增加 writer-only Epoch 安装门

为每个 EpochEngine 增加一个只约束最终安装阶段的 writer gate：

```text
epoch_install_in_progress
epoch_install_cv
```

该状态由 DB mutex 保护。进入逻辑为：

```text
BeginEpochInstallLocked():
  assert DB mutex held
  while epoch_install_in_progress:
    wait epoch_install_cv       // 等待期间释放 DB mutex
  epoch_install_in_progress = true
```

退出逻辑为：

```text
EndEpochInstallLocked():
  assert DB mutex held
  epoch_install_in_progress = false
  signal/broadcast epoch_install_cv
```

必须通过 RAII guard 保证所有错误出口都会清除 gate。

### 6.2 为什么不能直接跨 LogAndApply 持有普通 mutex

`LogAndApply()` 可能临时释放 DB mutex。若线程 A 持有独立 publication mutex 并等待重新获得 DB mutex，同时线程 B 已持有 DB mutex并等待 publication mutex，将产生锁顺序死锁：

```text
A: holds publication mutex -> waits DB mutex
B: holds DB mutex          -> waits publication mutex
```

因此等待 Epoch writer gate 的线程必须通过条件变量释放 DB mutex。也可以把 Epoch 安装直接整合进 VersionSet Manifest writer queue，但不能使用上述双锁模型。

### 6.3 锁内和锁外边界

锁外执行昂贵工作：

- flush SST 构建；
- Compaction tree 规划的只读部分；
- CompactionJob::Prepare/Run；
- point/range tombstone 归并；
- leaf boundary 输出；
- processed key 收集。

writer gate 内只执行：

- 加载最新 committed EpochSnapshot；
- 校验 Compaction 物理输入；
- 把本次最小增量应用到最新状态；
- 计算最终 KSE、locator 和 record sequence；
- 编码本次 Manifest delta；
- `LogAndApply`；
- 生成并安装新 SuperVersion；
- 发布一次新的 committed EpochSnapshot；
- 更新 backpressure 和唤醒状态。

读线程不获取该 gate，也不读取 `epoch_install_in_progress`。

### 6.4 flush 改为提交时 finalize

`BuildAndStage()` 不再产生可发布快照，只产生不可变 `FlushEpochDelta`：

```text
FlushEpochDelta:
  output SST refs grouped by partition
  optional tombstone SST ref
  affected routes
  inserted full keys/hash material
  route tombstones
  physical file additions
```

此阶段不得固定最终 KSE，因为其他更老的 flush 或 Compaction 可能先提交。

`FlushEpochDelta` 应作为进程内附件绑定到对应 memtable edit。它不需要成为公共 VersionEdit 编码字段，也不进入普通 RocksDB Manifest 格式；最终生成的 EpochManifestRecord 才进入 Manifest。

当 `MemTableList` 收集实际要提交的 `edit_list` 后：

1. 进入 Epoch writer gate；
2. 读取最新 committed EpochSnapshot；
3. 严格按 memtable 从旧到新的提交顺序遍历 flush delta；
4. 对每个 route 计算该时刻准确的 `EAdj/KSE`；
5. 增量更新 Cuckoo、route tombstone、partition FIFO 和 locator；
6. 将完全相同的增量编码进相应 VersionEdit；
7. 一次 `LogAndApply(edit_list)`；
8. 成功后发布整个批次的最终快照一次；
9. 失败时丢弃候选，不修改 committed EpochSnapshot。

这样可以正确处理：

- 新 flush 比旧 flush 更早完成 SST 构建；
- `commit_in_progress_` 导致当前线程不负责实际提交；
- 一个线程批量提交多个 flush；
- flush 与 sink/scatter 在 SST 构建期间并行。

### 6.5 Compaction 最终安装

CompactionJob 完成物理输出后才进入 writer gate。

scatter 安装时：

1. 校验 tree root 和递归 child 的被消费槽位仍与规划时一致；
2. 校验所有非零输入 file number 仍存在且仍处于预期位置；
3. 删除被消费的物理/逻辑槽位；
4. 对每个最终 leaf 追加一个物理输出或 logical empty slot；
5. 只更新受影响的 partition FIFO/locator/occupancy；
6. 不更新 route Cuckoo 和 key KSE。

sink 安装时：

1. 校验 bottom overlap 集合仍然一致；
2. 将输出直接安装到有序 bottom range index；
3. 对 processed key 去重；
4. 使用最新 committed snapshot 重新查询 key 当前 KSE；
5. 仅当当前 locator 仍被本次 tree 消费时删除该 Cuckoo entry；
6. 保留在 CompactionJob 运行期间由新 flush 写入的更新版本；
7. 以增量更新 sink shift；
8. 将物理 edit 与 route delta 写入同一个 Manifest transaction。

如果物理输入或 bottom overlap 已变化，不能把旧物理结果强行 rebase 到新树。应返回 `Incomplete`，清理未安装输出并重新规划。

### 6.6 删除 post-commit rebase 和回滚发布

完成新事务后应删除：

- `published_previous_`；
- `pending_snapshot_` 的跨提交发布模型；
- `CommitManifestPublication()` 中的 post-commit rebase；
- `AbortManifestPublication()` 对旧全局指针的恢复写入。

新的 abort 只销毁未公开候选。已经成功写入 Manifest 却无法构造或发布 EpochSnapshot 必须被视为严重后台错误，因为按新流程所有可能失败的构造工作都应在 Manifest 写入前完成。

### 6.7 record sequence

`record_seq` 必须在 writer gate 内、按真实提交顺序分配。不能依赖提前 `fetch_add` 得到的序号代表提交顺序。

每个安装批次应满足：

```text
VersionEdit 顺序
== EpochManifestRecord 顺序
== EpochSnapshot 应用顺序
== record_seq 顺序
```

---

## 7. SuperVersion 一致性方案

### 7.1 将 EpochSnapshot 固定到 SuperVersion

推荐在 SuperVersion 中增加对应的不可变 EpochSnapshot 引用：

```text
SuperVersion:
  mem
  imm
  current Version
  epoch_snapshot
```

安装成功后，在 DB mutex 下构造包含同一 Version 和同一 EpochSnapshot 的新 SuperVersion，并通过 RocksDB 已有 SuperVersion 发布机制一次切换。

Get 已经持有 `SuperVersion*`，因此直接读取：

```text
snap = sv->epoch_snapshot
```

不再在 Get 中单独执行 `atomic_load(&published_)`。

### 7.2 性能与生命周期收益

该方案同时解决：

- 旧 Version 与新 EpochSnapshot 混用；
- 新 Version 与旧 EpochSnapshot 混用；
- Get 每次额外 atomic shared_ptr load/refcount 操作；
- EpochSnapshot 引用的 SST 生命周期与 Version 生命周期不一致。

读路径仍然无业务 mutex；在 SuperVersion 已被当前线程 pin 后，对 EpochSnapshot、route state、Cuckoo 和 locator 的访问全部是不可变内存读取。

`EpochEngine::published_` 可以保留为仅供 writer/scheduler 获取最新 committed 状态的指针，但普通 Get 不应再读取它。

---

## 8. 性能友好的完整 Get 状态机

修复发布竞态不能通过扩大普通 fallback 范围掩盖。读路径必须在正确性完备的同时保持 route-local 和最少 SST 探测。

### 8.1 前置路径

Get 首先依次检查：

```text
mutable memtable
-> immutable memtable
-> EpochSnapshot
```

非 latest snapshot、ReadCallback 或明确不支持的语义可以进入 RocksDB 标准路径。普通 latest Get 不得无条件进入全 L0 oracle。

### 8.2 trusted Cuckoo hit

```text
(route, key)
  -> 一次 Cuckoo lookup
  -> KSE
  -> LocateKse(route, KSE)
  -> 一个物理 SST
  -> 一次 LookupFile
```

以下结果可以直接 terminal：

- 找到最新 value；
- point deletion；
- 被更新的 range tombstone 覆盖。

以下情况进入 route-only fallback：

- tag/full-key collision 不能确定代表 key；
- locator 指向 logical empty slot；
- locator/file metadata 不可信；
- direct SST 中没有 full key，说明发生碰撞或状态被判定为不可信。

fallback 是异常正确性路径，不能成为正常 hit 的预计算候选列表。

### 8.3 trusted authoritative miss

可信、无 collision 标记的 Cuckoo miss 表示该 route 的所有非底层物理 SST 中没有该 key。

此时路径为：

```text
Cuckoo authoritative miss
  -> 跳过全部非底层 SST
  -> 在有序 bottom range index 中二分
  -> 0 或 1 个 bottom SST
  -> 至多一次 LookupFile
  -> terminal
```

bottom 无范围候选时直接 NotFound。唯一 bottom SST 返回 NotFound 时也直接 NotFound，不允许扫描其他 route 或回到非底层。

### 8.4 untrusted/collision fallback

当 Cuckoo 不可信或发生不可消歧的碰撞时：

```text
for level in non-bottom levels, 从浅到深：
  partition = PathPartition(route, level)
  只读取这个 partition
  SST 按 newest -> oldest 探测
  logical empty slot 直接跳过
  terminal 后立即停止

最后：
  bottom range 二分
  至多探测一个 bottom SST
```

这里的“从浅到深”对应新版本优先；每个 partition 内部必须按新到旧遍历。

必须统一处理 `LookupFile` 的非终止 miss：它应继续检查该 route 的下一个候选，而不是把第一个 SST 的 NotFound 当作整个 Get 的结果。

### 8.5 bottom helper

当前多处分支各自线性扫描 bottom ranges。应收敛为一个只返回单值的 helper：

```text
FindBottomFile(route, user_key) -> SstRef* or nullptr
```

实现要求：

- 0 个候选：O(1) 返回空；
- 1 或 2 个候选：直接比较；
- 更多候选：对 smallest/largest user-key range 二分；
- 校验/安装阶段保证 ranges 有序且互不重叠；
- Get 不构造临时 vector。

### 8.6 range tombstone

route state 中的 range tombstone 先更新 `max_covering_tombstone_seq`，之后 direct/fallback SST lookup 统一通过 GetState 判断 value、point deletion 和 range deletion 的可见性。

发布事务必须保证 route tombstone 与对应 tombstone SST/VersionEdit 同批安装，否则同样可能出现旧 tombstone 状态和新 Version 混用。

---

## 9. Manifest-only 恢复与 rollover

### 9.1 持久化模型

持久化只使用 Manifest：

```text
Manifest compressed route snapshot
+ snapshot 之后的 flush/scatter/sink delta
```

不允许：

- `.eslab` checkpoint；
- `.eslab` route file；
- `.eslab` 删除/损坏后的特殊恢复；
- 从二级缓存恢复可信状态；
- 旧 `.eslab` 格式兼容。

### 9.2 rollover

Manifest rollover 写入一份 canonical compressed snapshot，至少包含：

- 当前配置；
- 每个 partition 的有序物理/逻辑 FIFO；
- bottom/tombstone SST 状态；
- 每个 route 最新 key-to-KSE 状态；
- route tombstone；
- absolute sink shift；
- 恢复定位所需的 locator 状态。

rollover 成功后，内存 replay history 替换为该快照，再追加新 delta。这样恢复复杂度为：

```text
O(一个压缩快照 + rollover 后新增 delta)
```

### 9.3 恢复发布

恢复完成后应先构造完整 EpochSnapshot，再与恢复出的 Version 一起安装到初始 SuperVersion。DB 对外开放之前必须验证：

- 所有非零 locator 文件都存在于 Version；
- logical zero slot 不引用文件；
- bottom ranges 有序且互不重叠；
- KSE window 和 sink shift 合法；
- Cuckoo trust 状态明确；
- record sequence 单调。

---

## 10. 不应采用的修复方式

### 10.1 扩大 fallback

用 FullL0OracleGet 或全局 SST 扫描掩盖 stale locator 会恢复部分表面正确性，但会：

- 隐藏物理/逻辑状态分裂；
- 破坏 authoritative miss；
- 让普通 hit 退化为多 SST 探测；
- 无法修复 Manifest 重启后的状态差异。

因此只能修快速路径的数据源，不能用更慢的全局 fallback 代替事务修复。

### 10.2 只给 atomic_store 加锁

锁住最后一次 store 无法保护：

- candidate 基于哪个快照构造；
- KSE 在何时计算；
- Manifest delta 在何时编码；
- VersionEdit 以什么顺序提交。

事务边界必须从最终 current snapshot load 一直覆盖到 Version/SuperVersion 发布。

### 10.3 Manifest 成功后再 rebase

这会让运行时状态与 Manifest 回放状态不一致。任何可能改变 KSE、locator 或 route delta 的 rebase 必须发生在 Manifest 写入前。

### 10.4 强制串行执行全部 SST 构建

不需要把 flush builder 或 CompactionJob 放进 writer gate。这样虽然容易获得正确性，却会不必要地消灭后台并行能力。只需要串行化最终安装事务。

### 10.5 重新引入 `.eslab`

`.eslab` 不能解决同一进程内的发布顺序竞态，反而增加第二份持久化真相和恢复一致性问题。该问题应在 Version/Manifest/EpochSnapshot 的单事务安装层解决。

---

## 11. 实施顺序

建议按以下顺序修改，避免在不完整事务模型上继续叠加补丁。

### 阶段 A：建立确定性并发测试

1. 为 flush candidate finalize 前后增加 sync point；
2. 为 Compaction `LogAndApply` 前后增加 sync point；
3. 强制构造“flush candidate 已建立，sink 先发布，flush 后恢复”的旧竞态；
4. 测试必须在旧代码稳定失败，在新代码稳定通过；
5. 增加 abort 与另一个成功发布交错的测试；
6. 增加 concurrent flush batch/`commit_in_progress_` 测试。

### 阶段 B：重构 flush delta 生命周期

1. `BuildAndStage()` 只生成 immutable delta；
2. delta 绑定到 memtable edit；
3. 移除 FlushJob 级 pending/previous snapshot；
4. 在真实 edit-list commit 顺序中 finalize KSE 和 records；
5. 成功后批量发布一次。

### 阶段 C：统一 Compaction 安装事务

1. 增加 writer gate 和 RAII guard；
2. CompactionJob 保持锁外运行；
3. gate 内验证物理输入；
4. sink 对最新 route state 条件删除；
5. 一次 VersionEdit + 一次 EpochSnapshot 发布。

### 阶段 D：SuperVersion 绑定

1. SuperVersion 持有 EpochSnapshot；
2. flush/Compaction/recovery 安装一致的 Version/Epoch pair；
3. Get 删除独立 `published_` atomic load；
4. 验证旧 SuperVersion 生命周期内引用文件不会提前失效。

### 阶段 E：收敛 Get 状态机

1. 提取 bottom 单值二分 helper；
2. logical zero slot 明确跳过；
3. 统一非终止 NotFound 行为；
4. 普通 latest Get 禁止全 L0 oracle；
5. 保留 route-only fallback；
6. 验证 hit 和 authoritative miss 的 SST probe 数。

### 阶段 F：删除诊断和旧逻辑

正确性压力测试全部通过后：

- 删除临时 sink key-count 日志；
- 删除失败 key 的强制打印；
- 删除 post-commit rebase；
- 删除 stale rollback store；
- 删除不再使用的 pending snapshot 字段；
- 保留低成本统计计数器和必要 corruption 日志。

---

## 12. 验收计划

在正确性全部完成前不进行性能结论测试。构建统一使用 Release 和 `-j72`。

### 12.1 定向单元测试

必须通过：

```text
epoch_unit_driver
epoch_kse_test
route_state_manager_test
```

重点断言：

- logical slot 推演；
- KSE 在 scatter 前后不变；
- sink shift 正确；
- flush 覆盖版本不会被 sink 删除；
- collision/untrusted 状态不会产生假阴性；
- bottom authoritative miss terminal；
- range tombstone 可见性。

### 12.2 并发插入压力

```bash
./build/tools/epoch_insert_stress \
  100000 8 /tmp/epoch_insert_stress_fixed

./build/tools/epoch_insert_stress \
  200000 8 /tmp/epoch_insert_stress_fixed_200k
```

要求：

- 0 wrong value；
- 0 false NotFound；
- 0 stale locator；
- waitforcompaction 正常完成；
- 非底层任意 partition 的 `physical SST + logical slot < fanout`；
- 重启前后 found/value 完全一致。

### 12.3 强制 Manifest rollover 差分

覆盖：

- H=2；
- H=3；
- H=4；
- forced rollover；
- reopen；
- oracle differential；
- scatter 输出为空；
- 递归 Compaction tree；
- sink leaf；
- range tombstone。

当前已取得的基线结果为：

```text
H=2: 142,713 checks, 10 scatter, 12 sink
H=3: 176,798 checks, 13 scatter, 16 sink
H=4: 611,157 checks, 44 scatter, 64 sink
```

这些结果需要在发布事务重构后重新执行，旧通过结果不能替代新代码回归。

### 12.4 early sink + rollover

覆盖倒数第二层主动 sink：

- 每次选择任意个 H-1 槽位；
- logical slot 与物理 SST 混合输入；
- sink 期间并发 flush 同 route 新版本；
- bottom overlap merge；
- Manifest rollover 和 reopen。

已有基线为：

```text
176,942 checks, 48 background sinks
```

同样必须在修复后重新验证。

### 12.5 发布失败与崩溃边界

必须注入：

- CompactionJob 成功但 LogAndApply 失败；
- flush SST 成功但 Manifest 失败；
- Manifest writer 排队；
- concurrent flush batch 中部分 edit 等待；
- shutdown 发生在 writer gate 等待期间；
- rollover 与普通 delta 并发；
- 安装成功后、SuperVersion 切换前的故障点。

失败时必须满足：

- 未提交候选对读线程不可见；
- 不恢复写入任何旧全局快照；
- 已提交 Manifest 可以唯一恢复；
- 未安装输出由 RocksDB pending-output/obsolete-file 机制回收。

### 12.6 Get 分支完备性

逐项统计并验证：

```text
trusted hit
authoritative miss
collision fallback
untrusted fallback
logical-slot fallback
direct-hit nonterminal fallback
bottom candidate found
bottom candidate absent
range tombstone terminal
```

普通 latest Get 的探测约束：

| 状态 | 非底层探测 | bottom 探测 | 允许全局扫描 |
| --- | ---: | ---: | --- |
| trusted hit | 1 | 0，或 locator 指向 bottom 时 1 | 否 |
| authoritative miss | 0 | 0 或 1 | 否 |
| untrusted/collision | route path，新到旧 | 0 或 1 | 否 |
| logical/direct nonterminal | route path，新到旧 | 0 或 1 | 否 |

所有 fallback 只能访问当前 key 唯一 route 对应的 partition。

### 12.7 性能验收

只有上述正确性测试全部通过后，才进行 Release 性能测试。

性能验收包括：

- 自定义 route-uniform fill；
- 8M keys；
- 写入后 waitforcompaction；
- 8 线程，每线程 4M readrandom；
- 与相同 index/filter 常驻、data block cache 配置的 leveling 对比；
- 报告 cold-open、first read、warm repeated read；
- 只报告纯 read 阶段 ops/sec；
- 统计 hit、authoritative miss、unknown/untrusted、fallback 比例；
- 在统一深层计数位置统计每次 Get 的真实 SST probe 数。

最终性能目标是达到 leveling 同级别水准，并通过更少的 SST 探测体现 Epoch 方案的价值。实现上应尽可能避免：

- 普通 Get 的 mutex；
- Get 的额外 shared_ptr atomic load；
- 候选 vector 预构造；
- bottom 线性扫描；
- flush/scatter/sink 的全量 route 重建；
- 全局元数据复制；
- 重复 Manifest 序列化；
- 与 RocksDB Manifest writer 已有串行化重叠的长时间锁。

---

## 13. 完成定义

只有同时满足以下条件，才能报告该问题已经完全修复：

1. flush、scatter、sink 和 Manifest rollover 使用同一提交顺序；
2. flush 的 KSE 在真实 Manifest 提交批次中 finalize；
3. 不再存在 post-commit rebase 和旧快照回滚覆盖；
4. Version 与 EpochSnapshot 通过同一 SuperVersion 固定；
5. trusted hit 只探测一个 SST；
6. authoritative miss 只探测至多一个 bottom SST并 terminal；
7. untrusted/collision 只进行 route-local fallback；
8. logical zero slot 不产生物理 LookupFile；
9. 并发 flush + sink 定向测试稳定通过；
10. H=2/H=3/H=4、rollover、reopen、early sink 和 range tombstone 差分全部通过；
11. 不生成、读取或兼容任何 `.eslab`；
12. Release 性能达到与 leveling 同级别的验收目标。

在此之前，即使单线程测试、普通 reopen 或部分差分测试通过，也只能说明相应局部路径正确，不能宣称整个 Epoch 发布链路已经完成正确性验证。

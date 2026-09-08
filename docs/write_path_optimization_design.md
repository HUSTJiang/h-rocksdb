# Epoch 写路径优化方案（基于当前实测）

> 本文只记录**当前代码实际观测到**的现象、瓶颈，以及据此推导的分析与优化方案。
> 已实现并验证、或已证伪/不考虑/丢弃的内容一律不保留。所有数字来自 release
> 构建的 `db_bench` 实测（本仓库工作树，含 W1-W4 微优化与锁外 apply 改动）。

## 1. 负载与基线

负载：`--num=4000000 --key_size=72 --value_size=24 --write_buffer_size=4194304
--target_file_size_base=4194304 --max_write_buffer_number=2 --reverse_key_bytes=true
--cache_size=0 --bloom_bits=10 --compression_type=none --seed=12345 --threads=4`，
release `db_bench`（`make -j80 DEBUG_LEVEL=0 db_bench`）。

| 配置 | fill wall | 备注 |
|---|---|---|
| leveling（默认） | 17.2s | 对照基线 |
| epoch 基线 | 38.8s | 锁外 apply 之前 |
| epoch 当前（锁外 apply 后） | 37.1s | 已实现，已验证正确 |

读路径（`EpochEngine::Get`）零改动，1.4x 读优势保持不变。

## 2. 当前实测：瓶颈定位

`perf record -F400 -g`（release，1M keys fill）：

- **单 flush 线程是绝对瓶颈**：`BackgroundFlush` 占 61% 总 CPU，其中
  `FinalizeFlushBatchLocked → ApplyOneFlushDeltaLocked` 占 ~35%（其下
  `ApplyHandleFlushForRouteLocked/ApplyFlush` ~18%、`InstallPrestageScatterLocked`
  ~19%）。
- **CPU 利用率仅 1.19/4**：前台写线程几乎全在 sleep（等 memtable 槽位），真正
  干活的是 1 个 `rocksdb:high` flush 线程。
- **加 flush 线程无效**：`--num_high_pri_threads=8` 仍 37.3s。因为
  `max_write_buffer_number=2` 时最多只有 1-2 个可 flush 的 memtable，无并发空间。
- **背压不是原因**：加诊断实测 `backpressure_count=0`、
  `final_max_route_slots=31`，远低于 `kKsePressureStall=49152`。epoch 的
  `MaybeUpdateBackpressureLocked` 从未触发停写。

**根因一句话**：`max_write_buffer_number=2` 下，前台写速被"单个串行 flush 线程的
完成时间"约束；epoch 的 flush 完成时间 = SST build + **writer gate 串行化的逐 key
index apply**，而 leveling 的 flush 只有 SST build（无 index 重建）。

### 已实现并验证的改进（锁外 apply）

- `FinalizeFlushBatchLocked` / `InstallTaskBatch`：在保持 writer gate 持锁的前提
  下，释放 `db_->mutex_` 跑 O(n) apply/encode，再在锁内做 record_seq/encode/提交。
- `AdmitRebuildJob` 补上 writer gate：使**所有 publisher 都被 gate 串行化**，保证
  `published_`/`cfd_->current()` 在解锁窗口内稳定（`current` 不过期）——这是锁外
  apply 的正确性前提。
- `ApplyOneFlushDeltaLocked` 的 `AssertHeld` 改为 gate 串行化语义。

正确性：`epoch_publication_test`(7) + `epoch_compaction_optimization_test`(16) +
`epoch_prestage_test`(8) = 31 项全部通过。

**结论：锁外 apply 只解决锁争用，不解决单线程 flush 吞吐，因此仅带来 ~4% 收益
（38.8→37.1s）。** 剩余瓶颈是 gate 串行化的 apply 本身。

## 3. 优化方案（按收益/风险排序）

### 方案 A：并行 route apply（L-A）—— 必须先解死锁

单 flush 内 route 数 = `fanout^non_bottom_stages` = 16。`ApplyFlush` 已被确认是
per-route 纯函数（读 `old_state`，产出独立 `next_state`；共享的只有
`CapacityCoordinator::mu_` 叶子锁和只读 `env_`）。把
`ApplyHandleFlushForRouteLocked` 拆成"并行 compute（ApplyFlush）+ 串行 commit
（SetRouteState/records/rebase）"。``

**当前阻塞：死锁**（已实现并行池并触发，随后回退）。锁序环：

```
gate 持有者(flush) --等待--> apply 池
apply 池线程 --需要 capacity_mu_--> (ApplyFlush → TryReserveBuild)
容量监控 --持 capacity_mu_ 等待--> gate
```

**解法（推荐 A1）**：并行段**预预留**所有 route 的 capacity token——在 gate 内、
锁内先把本批 route 的 `TryReserveBuild` 做完，并行 `ApplyFlush` 便不再碰
`capacity_mu_`，把 capacity 争用彻底移出并行段。备选：A2 让容量监控不持
`capacity_mu_` 跨 gate 等待（调整锁序）。

**预期收益**：apply 占 flush 线程 ~38% 耗时；route=16，并行度 W=4~8 时 apply 降到
~1/4~1/8。预计 wall **37s → 24~28s**。（达不到 20s：SST build ~23% 仍在串行路径。）

### 方案 B：SST build 与 apply 流水线重叠（配合 A，逼近 20s）

当前 flush 线程**先 build SST、再 apply**，串行。让 apply 不再在 flush 完成路径上
同步等待，而是由后台发布线程承接（文档 P1 的"异步发布管线"），使 apply 与下一
flush 的 SST build 重叠。

**预期收益**：叠加方案 A 后，flush 串行 critical path ≈ SST build + 少量提交段，
**预计 20~23s**，逼近 leveling。

### 方案 C：减少 apply 的逐 key 工作量（次要）

- **C1 身份化 manifest（P2）**：`key_updates`/`inserts` 存 16B 身份而非 76B 全 key，
  apply/encode/fsync/内存缩 ~5x；需 wire format +1 与 replay 双路径，**高风险**。
- **C2 单遍迭代（P3）**：flush build SST 时按 route 分流直接产出有序 key 流，省
  一次重分区+排序。

**预期收益**：C1 单独使 MANIFEST 714MB→~100MB、encode 1.1s→0.2s、open 加速、RSS
大降；对 wall 的贡献取决于是否叠加 A/B（身份化省的是字节量，不是串行结构）。

### 方案 D（非写路径优化，仅供对比）

调大 `max_write_buffer_number` 或提前触发 flush 能直接缓解前台空等，但改动基线
参数，非写路径本身。

## 4. 建议路线

1. 先做 **A1**（并行 route apply + 预预留 capacity）：投入中等、风险可控、收益最大
   （37→24~28s）。
2. 再做 **B**（异步发布，apply 移出 flush 完成路径）：叠加后到 ~20s。
3. C1/C2（P2/P3）作为后续，主要收益在空间/内存/encode，而非串行结构。

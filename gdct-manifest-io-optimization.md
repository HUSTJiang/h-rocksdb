# GDCT MANIFEST IO 优化说明

本文说明 `gdct_simulation_bench` 中观察到的 MANIFEST 大小和写 IO 次数问题、当前已经完成的 L0 partition 优化，以及后续最可行的 GDCT MANIFEST IO 优化方案。

重点结论：

1. L0 partition 模式的主要问题是 MANIFEST 变大，不是写 IO 次数变多。
2. GDCT / GDCT only 模式的主要问题是 `GDCTBarrierAdd` 每个 committed barrier 同步写一次 MANIFEST。
3. GDCT 的首选优化是同步 group commit：多个 barrier 合并成一个 `VersionEdit` 后写一次 MANIFEST，但每个事务仍必须等该批 `LogAndApply()` 成功后才能返回 commit。
4. 不能简单异步延后 barrier 持久化；GDCT fast path 已经 suppress 物理 tombstone，commit 返回前 barrier 不 durable 会带来 crash 后旧数据复活风险。

## 1. 当前测试现象

基准数据来自 `manifest_results/*.log`。

| mode | manifest_write_io_count | manifest_total_bytes | flush_count | compaction_count | gdct_committed_barriers | partition_count | directory_snapshot_bytes |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| vanilla | 9983 | 1048291 | 4646 | 1333 | 0 | 0 | 0 |
| partition | 9596 | 3464893 | 4595 | 910 | 0 | 31 | 1111 |
| gdct_only | 67302 | 3306403 | 1459 | 406 | 61440 | 0 | 0 |
| gdct | 67408 | 4135235 | 1459 | 206 | 61440 | 31 | 1111 |

从数据可以直接看出：

1. `partition` 的 MANIFEST 写 IO 次数没有增加，`9596` 甚至略低于 `vanilla` 的 `9983`。
2. `partition` 的 MANIFEST 大小增加到约 `3.46MB`，原因是分区目录 snapshot 被反复写入 flush / compaction 的 `VersionEdit`。
3. `gdct_only` 和 `gdct` 的 MANIFEST 写 IO 次数约 `67k`，与 `gdct_committed_barriers=61440` 基本一一对应。
4. GDCT 的 IO 次数问题主要来自 barrier add 的持久化频率，而不是 flush / compaction 本身。

## 2. 已完成的 L0 partition MANIFEST 大小优化

### 2.1 原因

原实现中，只要启用 partitioned flush，flush 产生 L0 文件时会把完整 Delta L0 partition directory snapshot 写入 `VersionEdit`：

- `db/flush_job.cc`

L0 -> L0 compaction 安装结果时也会写完整 snapshot：

- `db/compaction/compaction_job.cc`

在当前测试中，目录最终 snapshot 约 `1111` 字节，但 flush / compaction 有几千次。如果每次都携带同一份或几乎同一份 snapshot，MANIFEST 会明显膨胀。

分区目录的 correctness 关键是分区边界、`partition_id`、`generation` 和 `split_count`。`observed_tableids` 主要影响后续是否继续 split；crash 后丢失一部分观察集合不会破坏已有 SST 元数据和读路径 correctness，最坏只是影响后续 split 触发时机。

### 2.2 优化方法

只在分区目录 `split_count` 相比当前 VersionStorageInfo 中已持久化 snapshot 发生变化时，才把完整 snapshot 写入 `VersionEdit`。

已经新增的核心逻辑：

- `db/delta_l0.h`
  - `DeltaL0PartitionDirectory::TryDecodeSnapshotSplitCount()`
  - `DeltaL0PartitionDirectory::NeedsSnapshotPersist()`

flush 路径改动：

- `db/flush_job.cc`
  - 在 `FlushJob::WriteLevel0Table()` 中，读取当前 version 的 `DeltaL0PartitionSnapshot`。
  - 只有 `directory->NeedsSnapshotPersist(persisted_snapshot)` 为 true 时才调用 `SetDeltaL0PartitionSnapshot(directory->EncodeSnapshot())`。

compaction 路径改动：

- `db/compaction/compaction_job.cc`
  - 在 L0 -> L0 compaction 安装结果时，读取 input version 的已持久化 snapshot。
  - 只有 `split_count` 变化时才写新的 snapshot。

MANIFEST rewrite 路径保持不变：

- `db/version_set.cc`
  - `VersionSet::WriteSnapshot()` 中仍然写当前完整 partition snapshot。
  - 这是合理的，因为 manifest rewrite 是生成新的完整描述，不是普通增量 edit。

### 2.3 预期效果

对 partition-only 场景，MANIFEST size 应接近：

```text
原普通 VersionEdit 大小 + split 发生次数 * partition_snapshot_size
```

而不是：

```text
原普通 VersionEdit 大小 + (flush_count + L0->L0_compaction_count) * partition_snapshot_size
```

以当前结果粗略估计，`partition` 中 `split_count=30`、`directory_snapshot_bytes=1111`，优化后 snapshot 部分应从数 MB 级重复写入降到几十 KB 级别。

## 3. GDCT MANIFEST IO 次数问题

### 3.1 当前写路径

GDCT barrier commit 的关键路径在：

- `delta/hotspot_manager.cc`
  - `HotspotManager::OnCUCommit()`

当前流程：

1. 从 `pending_merges_` 中取出当前 xid 的 pending records。
2. 构造一个 `VersionEdit`。
3. 对 pending 中每条 record 调用 `edit.AddGDCTBarrier(...)`。
4. 调用 `DBImpl::ApplyGDCTManifestEdit(delta_cfd, &edit)`。
5. 成功后发布到内存 `delete_table_`。
6. 从 `pending_merges_` 删除该 xid。

实际 MANIFEST 写发生在：

- `db/db_impl/db_impl.cc`
  - `DBImpl::ApplyGDCTManifestEdit()`
  - 内部调用 `versions_->LogAndApply(...)`

`VersionEdit` 本身已经支持一个 edit 内编码多条 barrier：

- `db/version_edit.cc`
  - `VersionEdit::EncodeTo()` 中遍历 `gdct_barrier_adds_` 并逐条写 `kGDCTBarrierAdd`。

因此不需要改变 MANIFEST record 格式，就可以把多个事务的 barrier 合并到同一个 `VersionEdit`。

### 3.2 为什么不能简单异步

GDCT delete fast path 的语义是：

```text
大量物理 tombstone delete 被 suppress，取而代之的是 CUID 级 committed barrier。
```

因此，barrier 是 crash recovery 后恢复逻辑删除语义的事实来源。如果事务 commit 已经返回，而 barrier 还没有写入 MANIFEST，则 crash 后可能出现：

1. 物理 tombstone 没有落到 SST / WAL。
2. committed barrier 也没有落到 MANIFEST。
3. reopen 后旧 Delta 数据重新可见。

所以 barrier add 可以 batch，但不能在 commit 返回后才异步持久化。正确做法是同步 group commit：多个事务共享一次 MANIFEST 写，但所有事务都等这次写成功后再返回。

## 4. 推荐方案：GDCTBarrierAdd 同步 group commit

### 4.1 目标

把当前：

```text
1 个 committed barrier -> 1 次 ApplyGDCTManifestEdit -> 1 次 MANIFEST write IO
```

改为：

```text
N 个 committed barrier -> 1 个合并 VersionEdit -> 1 次 ApplyGDCTManifestEdit -> 1 次 MANIFEST write IO
```

事务 commit 仍保持同步 durable：

```text
OnCUCommit() 返回 OK 之前，对应 barrier 必须已经成功写入 MANIFEST。
```

### 4.2 基本流程

新增一个 HotspotManager 内部的 group commit 队列。

`OnCUCommit()` 改为：

1. 从 `pending_merges_` 复制当前 xid 的 pending records。
2. 构造本事务的 barrier add 请求，包含：
   - `xid`
   - `publish_csn`
   - `pending records`
   - `Status result`
   - `done` 标记
   - per-request condition variable 或共享 condition variable
3. 把请求放入 `gdct_manifest_commit_queue_`。
4. 如果当前线程成为 leader，则 drain 队列并执行一次合并写。
5. follower 等待 leader 完成。
6. 每个请求只有在其所属 batch `LogAndApply()` 成功后，才发布内存 barrier、删除 pending xid 并返回 OK。

leader drain 队列时：

1. 按阈值取出最多 `max_records` 条 barrier 或最多 `max_requests` 个事务。
2. 构造一个 `VersionEdit merged_edit`。
3. 对 batch 内所有 pending records 调用 `merged_edit.AddGDCTBarrier(...)`。
4. 调用一次 `db_impl->ApplyGDCTManifestEdit(delta_cfd, &merged_edit)`。
5. 把同一个 `Status` 写回 batch 内所有 request。
6. 唤醒所有等待线程。

### 4.3 批处理触发条件

建议新增明确的 DeltaOptions，而不是复用当前 `gdct_flush_threshold_records` / `gdct_flush_interval_us`。原因是现有名字更像 state/journal flush，且默认 `gdct_flush_interval_us=30000000`，不适合作为前台 commit 等待窗口。

建议新增：

```cpp
uint32_t gdct_manifest_group_commit_records = 32;
uint64_t gdct_manifest_group_commit_wait_us = 200;
```

语义：

1. `gdct_manifest_group_commit_records`：leader 最多合并多少条 barrier add record。
2. `gdct_manifest_group_commit_wait_us`：leader 为等待更多并发 commit 可额外等待的最大时间。
3. 如果设置为 `0`，则不主动 sleep，只 drain 当前已经排队的请求；这种模式仍可利用并发线程自然形成的队列。

默认值建议保守：

```text
records = 32
wait_us = 0 或 100
```

先避免给 commit p99 引入明显等待，再通过 bench 调整。

### 4.4 预期收益

当前 `gdct_only`：

```text
manifest_write_io_count = 67302
gdct_committed_barriers = 61440
```

粗略拆分：

```text
非 barrier 基础 MANIFEST IO ~= 67302 - 61440 = 5862
```

如果平均每批合并 `B` 条 barrier，则预期：

```text
manifest_write_io_count ~= 5862 + ceil(61440 / B)
```

示例：

| 平均 batch size | 预估 manifest_write_io_count |
| ---: | ---: |
| 8 | 13542 |
| 16 | 9702 |
| 32 | 7782 |
| 64 | 6822 |

这类优化主要降低 IO 次数、mutex/LogAndApply 调用次数和 sync 频率。MANIFEST 总字节数不会按同样比例下降，因为 barrier record 本身仍然要持久化；不过每个 edit 的固定开销会减少，大小会有小幅下降。

## 5. 具体改动位置

### 5.1 `include/rocksdb/options.h`

在 `DeltaOptions` 中新增 group commit 配置：

```cpp
uint32_t gdct_manifest_group_commit_records = 32;
uint64_t gdct_manifest_group_commit_wait_us = 100;
```

同时更新：

- `DeltaOptions::operator==`
- `options/cf_options.cc` 中的 option metadata
- 如有 options dump / parse 测试，也要补充对应字段

### 5.2 `delta/hotspot_manager.h`

新增内部请求结构，建议只在 `HotspotManager` private 区域使用：

```cpp
struct GDCTManifestCommitRequest {
  Xid xid;
  uint64_t publish_csn;
  std::vector<PendingMergeRecord> pending;
  Status status;
  bool done = false;
};
```

新增队列和同步对象：

```cpp
mutable std::mutex gdct_manifest_commit_mutex_;
std::condition_variable gdct_manifest_commit_cv_;
std::deque<std::shared_ptr<GDCTManifestCommitRequest>>
    gdct_manifest_commit_queue_;
bool gdct_manifest_commit_in_progress_ = false;
```

新增 helper：

```cpp
Status PersistBarrierAddsGroupCommit(
    DBImpl* db_impl, ColumnFamilyData* delta_cfd,
    Xid xid, uint64_t publish_csn,
    std::vector<PendingMergeRecord> pending);

Status RunBarrierAddManifestGroupCommit(
    DBImpl* db_impl, ColumnFamilyData* delta_cfd);
```

新增 runtime stats：

```cpp
std::atomic<uint64_t> gdct_manifest_barrier_add_batches_{0};
std::atomic<uint64_t> gdct_manifest_barrier_add_records_{0};
std::atomic<uint64_t> gdct_manifest_barrier_add_waiters_{0};
```

`GDCTRuntimeStats` 同步增加这些字段，便于 bench 观察 batch size。

### 5.3 `delta/hotspot_manager.cc`

改动 `HotspotManager::OnCUCommit()`：

现状：

```cpp
VersionEdit edit;
for (const auto& rec : pending) {
  edit.AddGDCTBarrier(...);
}
Status s = db_impl->ApplyGDCTManifestEdit(delta_cfd, &edit);
```

改为：

```cpp
Status s = PersistBarrierAddsGroupCommit(
    db_impl, delta_cfd, xid, publish_csn, std::move(pending));
```

`PersistBarrierAddsGroupCommit()` 返回 OK 后再执行现有内存 publish 和 `pending_merges_.erase(xid)` 逻辑。失败时保持现有语义：记录错误并返回，不发布内存 barrier，不删除 pending xid。

leader 执行逻辑伪代码：

```cpp
Status HotspotManager::RunBarrierAddManifestGroupCommit(
    DBImpl* db_impl, ColumnFamilyData* delta_cfd) {
  std::vector<std::shared_ptr<GDCTManifestCommitRequest>> batch;
  {
    std::unique_lock<std::mutex> lock(gdct_manifest_commit_mutex_);

    if (delta_options_.gdct_manifest_group_commit_wait_us > 0 &&
        gdct_manifest_commit_queue_.size() < target_records) {
      gdct_manifest_commit_cv_.wait_for(
          lock,
          std::chrono::microseconds(
              delta_options_.gdct_manifest_group_commit_wait_us));
    }

    DrainQueueLocked(&batch);
  }

  VersionEdit edit;
  for (const auto& req : batch) {
    for (const auto& rec : req->pending) {
      edit.AddGDCTBarrier(rec.gdct_key.cuid, rec.scan_min_csn,
                          req->publish_csn, rec.publish_lsn);
    }
  }

  Status s = db_impl->ApplyGDCTManifestEdit(delta_cfd, &edit);

  {
    std::lock_guard<std::mutex> lock(gdct_manifest_commit_mutex_);
    for (auto& req : batch) {
      req->status = s;
      req->done = true;
    }
    gdct_manifest_commit_in_progress_ = false;
  }
  gdct_manifest_commit_cv_.notify_all();
  return s;
}
```

实际实现需要注意：

1. 不要在持有 `gdct_manifest_commit_mutex_` 时调用 `ApplyGDCTManifestEdit()`，避免阻塞所有 enqueue。
2. leader 完成一个 batch 后，如果队列里还有请求，可以继续 drain 下一批，或释放 leader 角色让后续线程接手。
3. follower 只等待自己的 request `done == true`。
4. `pending_merges_mutex_` 与 group commit mutex 不要交叉持有，避免锁顺序风险。

### 5.4 `db/db_impl/db_impl.cc`

第一阶段不需要改 `DBImpl::ApplyGDCTManifestEdit()`。

理由：

1. 它已经接收一个 `VersionEdit*`。
2. `VersionEdit` 已经支持多条 `GDCTBarrierAdd`。
3. group commit 后只是调用次数减少，每次 edit 内 records 增多。

后续如果需要进一步降低锁开销，可以考虑新增 batch 专用接口，但不建议第一阶段做。

### 5.5 `db/version_edit.{h,cc}`

第一阶段不需要改格式。

当前已有：

- `VersionEdit::AddGDCTBarrier(...)`
- `VersionEdit::GetGDCTBarrierAdds()`
- `VersionEdit::EncodeTo()` 多条 barrier add 编码
- decode 端支持多条 `kGDCTBarrierAdd`

保持格式不变可以避免 manifest 兼容性风险。

### 5.6 `tools/gdct_simulation_bench.cc`

建议补充输出以下字段：

```text
gdct_manifest_barrier_add_batches
gdct_manifest_barrier_add_records
gdct_manifest_barrier_add_avg_batch_size
```

已有字段继续保留：

```text
manifest_write_io_count
manifest_write_io_bytes
manifest_total_bytes
gdct_committed_barriers
```

这样可以直接验证：

```text
gdct_manifest_barrier_add_records == gdct_committed_barriers
manifest_write_io_count 是否随 avg_batch_size 下降
```

### 5.7 测试文件

建议补充或扩展：

- `delta/gdct_txn_test.cc`
  - 多个事务并发 commit 后，所有 barrier 都可见。
  - 注入 manifest write failure，事务返回错误且不发布内存 barrier。
  - batch 中多个 xid，其中一个 xid 多个 CUID，确认全部持久化。
  - reopen 后 barrier 仍恢复。

如果当前测试框架不方便做真实并发，可以先加一个测试 hook，让多个请求排队后由一个 leader drain。

## 6. 正确性约束

### 6.1 Durability

每个事务的 `OnCUCommit()` 必须在其 barrier 所在 batch `ApplyGDCTManifestEdit()` 成功后才返回 OK。

失败处理：

1. 不调用 `delete_table_.PublishCommittedRecord(...)`。
2. 不增加 `gdct_committed_barriers_`。
3. 不 erase `pending_merges_[xid]`。
4. 返回错误，让上层 commit 感知失败。

这与当前单事务单 edit 的语义保持一致。

### 6.2 Visibility

内存 publish 仍发生在 MANIFEST durable 之后。

当前代码中：

```cpp
ApplyGDCTManifestEdit() OK -> PublishCommittedRecord() -> erase pending
```

group commit 后也必须保持这个顺序。

### 6.3 Ordering

每条 barrier record 都带有：

```text
cuid
scan_min_csn
publish_csn
publish_lsn
```

因此 MANIFEST 中同一个 batch 内 record 的物理顺序不应作为 correctness 前提。读路径和 compaction 路径应继续基于 record 自身字段判断。

### 6.4 Locking

推荐锁顺序：

1. `pending_merges_mutex_` 只用于复制 / 删除 xid pending。
2. `gdct_manifest_commit_mutex_` 只用于 group commit queue。
3. `DBImpl::mutex_` 只在 `ApplyGDCTManifestEdit()` 内部获取。

不要同时持有 `pending_merges_mutex_` 和 `gdct_manifest_commit_mutex_` 调用 DB 层接口。

## 7. 不建议第一阶段做的方案

### 7.1 纯异步 barrier persist

不建议。原因是 commit 返回后 crash 可能丢 barrier，导致旧数据复活。

### 7.2 先 batch erase / file_ref delta

不建议作为第一阶段重点。当前 IO 次数暴涨与 `gdct_committed_barriers=61440` 一致，主要来自 barrier add。`GDCTBarrierErase` 和 `GDCTFileRefDelta` 可以后续独立优化。

### 7.3 改 MANIFEST record 格式

不建议第一阶段做。当前 `VersionEdit` 已能容纳多条 barrier add，不改格式可以降低兼容性和 recovery 风险。

### 7.4 直接改为 WAL / XLOG 持久化

这是长期更彻底的方案，但改动面更大：

1. 需要定义 barrier record 在 WAL / XLOG 中的格式。
2. 需要保证 checkpoint / WAL 删除后仍有长期 state snapshot。
3. 需要补齐 recovery 顺序和 replay 语义。

第一阶段应先用 MANIFEST group commit 解决 IO 次数问题。

## 8. 长期方案：GDCT state snapshot + compact

Group commit 主要降低 MANIFEST IO 次数。MANIFEST 总大小仍会随 barrier record 数量增长。

长期还需要实现 GDCT state snapshot / compact：

1. 定期把当前 live GDCT state 写成 compact snapshot。
2. MANIFEST 或独立 GDCT state 文件中只保留最新 snapshot 之后的增量。
3. prune 后产生的 barrier erase 可以批量写。
4. manifest rewrite 时只写 live barriers，不保留已经 erase 的历史 record。

当前 `include/rocksdb/options.h` 里已有类似字段：

```cpp
gdct_log_compact_size
gdct_flush_threshold_records
gdct_flush_interval_us
gdct_compact_interval_us
```

但从当前 IO 现象看，第一优先级仍是 barrier add group commit。

## 9. 验证计划

### 9.1 构建

后续构建使用并行参数：

```bash
cmake --build build --target gdct_simulation_bench -j72
cmake --build build-debug --target gdct_simulation_bench -j72
```

### 9.2 单测

建议至少跑：

```bash
ctest --test-dir build-debug -R gdct_txn_test
```

如有独立 target：

```bash
cmake --build build-debug --target gdct_txn_test -j72
```

### 9.3 Bench 对比

使用同一 workload 对比以下字段：

```text
manifest_write_io_count
manifest_write_io_bytes
manifest_total_bytes
gdct_committed_barriers
gdct_manifest_barrier_add_batches
gdct_manifest_barrier_add_records
gdct_manifest_barrier_add_avg_batch_size
merge_txn_p50_us / p95_us / p99_us
mode_wall_seconds
data_errors
```

判断标准：

1. `data_errors == 0`。
2. `gdct_manifest_barrier_add_records == gdct_committed_barriers`。
3. `manifest_write_io_count` 相比优化前显著下降。
4. `merge_txn_p99_us` 没有因等待窗口明显恶化。
5. reopen / recovery 后 GDCT 可见性测试通过。

## 10. 推荐实施顺序

1. 保留已完成的 L0 partition snapshot 去重优化。
2. 新增 GDCT barrier add group commit options 和 runtime stats。
3. 在 `HotspotManager::OnCUCommit()` 接入同步 group commit。
4. 扩展 `gdct_simulation_bench` 输出 batch 统计。
5. 跑 `gdct_txn_test` 和小规模 bench。
6. 跑与 `manifest_results/` 同配置的大规模 bench，确认 `manifest_write_io_count` 下降。
7. 再评估是否需要做 GDCT state snapshot / compact 来控制 MANIFEST 总大小。

## 11. 第二阶段补充：GDCT barrier batch 编码

第一阶段 group commit 降低的是 `LogAndApply()` / MANIFEST write 次数，但原始 `VersionEdit` 仍然对每条 barrier 写一个独立 `kGDCTBarrierAdd` 或 `kGDCTBarrierErase` record。batch 越大，这部分 tag 和 length-prefix 的重复开销越明显。

第二阶段新增批量编码：

- `db/version_edit.h`
  - `kGDCTBarrierAddBatch`
  - `kGDCTBarrierEraseBatch`
- `db/version_edit.cc`
  - 多条 add barrier 编码为一个 `kGDCTBarrierAddBatch`
  - 多条 erase barrier 编码为一个 `kGDCTBarrierEraseBatch`
  - 单条 barrier 保持旧的 `kGDCTBarrierAdd` / `kGDCTBarrierErase` 编码，避免小 edit 无谓变大
- `db/version_edit_test.cc`
  - 覆盖 batch add/erase decode
  - 覆盖截断 batch payload 的 corruption 检测

这个改动主要降低 MANIFEST 总字节数。它不改变 durability：`OnCUCommit()` 仍然等对应 batch 的 `ApplyGDCTManifestEdit()` 成功后才返回。

MANIFEST IO 次数仍主要由 group commit 的有效 batch size 决定。当前 release bench 默认把 `gdct_manifest_group_commit_wait_us` 提高到 `50000`，是为了在 `gdct_simulation_bench` 的稀疏 barrier 到达模式下形成更大的 batch。这个值会直接增加 merge commit 延迟，后续完整 bench 需要同时观察：

- `manifest_write_io_count`
- `gdct_manifest_barrier_add_avg_batch_size`
- `merge_txn_p50_us / p95_us / p99_us`
- `mode_wall_seconds`

如果延迟不可接受，可通过环境变量降低等待窗口：

```bash
GDCT_MANIFEST_GROUP_COMMIT_WAIT_US=5000 tools/run_gdct_simulation_release.sh
```

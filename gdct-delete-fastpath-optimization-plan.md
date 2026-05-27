# GDCT Merge Delete Fast Path 优化计划

本文用于指导后续代码实现，目标是在**不改变上层顺序 Delete 请求**的前提下，优化 GDCT + 分区模式对 Delta merge delete 的处理，让总 wall time 也能明显下降。

## 1. 背景与问题

当前 `tools/gdct_simulation_bench.cc` 中，Delta merge 的背景负载会先扫描一个 CUID 下可见的 row，然后对扫描结果逐行调用：

```cpp
txn->Delete(ctx->delta_cf, key);
```

这个行为符合上层语义，后续实现不能要求上层改成 range delete、barrier API 或减少 Delete 请求数量。

当前 GDCT 的 delete suppress 发生得比较晚：

1. 上层逐行调用 `Transaction::Delete()`。
2. `GaussdbTxn::Delete()` 进入 `TransactionBaseImpl::Delete()`。
3. `TransactionBaseImpl::Delete()` 先做 `TryLock()`，再把普通 delete 写入 transaction batch。
4. commit 时 WriteBatch 进入 WAL / sequence / batch replay 流程。
5. 到 `db/write_batch.cc` 的 memtable 插入阶段才调用 `HotspotManager::InterceptDelete()`。
6. intercept 成功后 suppress 物理 tombstone，不写入 memtable。

这能显著减少 flush/compaction 和 SST tombstone，但无法减少前台逐行 Delete 的 WriteBatch、WAL、commit 遍历、key 解析和加锁成本。

在 `a_test_tmp/bench_runs/short_20260525_192721` 中：

| 指标 | vanilla | gdct + partition | 说明 |
|---|---:|---:|---|
| `mode_wall_seconds` | 5730.5s | 5250.6s | 只快 8.37% |
| `merge_delete_rows` | 3.84B | 3.84B | 上层 Delete 数量完全未减少 |
| `wal_bytes` | 229.6GB | 229.6GB | delete 仍大量进入 WAL/write path |
| `merge_prescan_p50_us` | 424ms | 88ms | scan 已明显变快 |
| `merge_txn_p50_us` | 3188ms | 3156ms | 整个 merge txn 几乎没变快 |
| `compact_read_bytes` | 1056GB | 444GB | 后台 compaction 明显减少 |
| `compact_write_bytes` | 1032GB | 443GB | 后台 compaction 明显减少 |

结论：当前主要瓶颈已经从 scan/compaction 转移到前台逐行 Delete 写路径。

## 2. Delta 表背景约束

本设计必须严格服从 `transfer.md` 中的 Delta 表背景：

1. Delta 表是实时写入的行存缓存表，key 形态为 `dbid_tableid_cuid_row_id_event_seq`，value 为 `row_val`。
2. 一个 CUID 约 6W 行，一个 RocksDB 实例下可能有上万张 table，一个 SST 里可能混合大量 tableid。
3. 一个 CUID 会经历一次 insert merge 和多次 update merge。
4. **一次 delta merge 对应一个 GaussdbTxn，做完就提交。** 不能把一个 CUID 的完整生命周期理解为一个 txn，也不能把多个 update merge 合并成一个 txn 内的多轮 merge。
5. 同一个 CUID 的多次 update merge 是多个 txn 产生的多条 committed barrier，不能压成一条“最新 barrier”。
6. delta merge 期间可能有并发 update。RocksDB seq 进入顺序和事务 commit CSN 顺序不一定一致，可见性以 CSN 为准。
7. 用户 delete 会转换成一条新的 Delta 记录进入 RocksDB，它不是 delta merge 下发的物理 tombstone delete。fast path 必须只作用于 delta merge 的顺序 Delete，不能拦截用户 delete 记录。
8. 普通点查是重要路径，优先级高于 full scan。fast path 不能让点查可见性依赖全表扫描或大内存结构。
9. GDCT 是 delete 历史和可见性/回收判断结构，不承担文件范围元数据。
10. GDCT 持久化事实来源应是 MANIFEST / VersionEdit，而不是只依赖 WAL；WAL 可能 checkpoint 删除，不能作为长期全局索引。

## 3. 目标

在不改变上层行为的前提下，实现 RocksDB 内部 fast path：

1. 上层仍可逐行调用 `txn->Delete(delta_cf, row_key)`。
2. GDCT merge txn 中的这些 Delete 仍返回 OK，并保持必要的事务语义。
3. RocksDB 内部不再把每个 Delete 都追加为普通 tombstone record。
4. 在一次 delta merge txn 内按 CUID 去重，只保留少量 pending GDCT barrier 信息。
5. commit 时为每个 CUID 写入少量持久化 barrier record，获取可靠的 `publish_lsn` 和 `publish_csn`。
6. 读路径和 compaction 路径继续基于 `scan_min_csn`、`publish_csn`、`publish_lsn` 做版本判断。

核心目标不是“不写任何记录”，而是：

```text
N 条上层 Delete 请求 -> RocksDB 内部折叠成 1 条 CUID 级 GDCT barrier record
```

这里的“一条”指一次 delta merge txn 对某个 CUID 产生的逻辑 barrier。一个 CUID 后续再次 update merge 时，会由新的 txn 产生新的 barrier。

## 4. 非目标

1. 不要求上层改变 API 或请求形态。
2. 不引入 DeleteRange 作为上层替代方案。
3. 不牺牲 GDCT 的版本判断正确性。
4. 不在第一阶段改变普通 RocksDB / 非 GDCT / 非 delta CF 的 Delete 行为。
5. 不在第一阶段改变隔离级别和冲突检测语义，除非后续有单独验证。

## 5. 正确性约束

### 5.1 不能简单跳过 WriteBatch

如果仅仅跳过普通 Delete 写入，而没有替代记录，会丢失 `publish_lsn`。这样 GDCT 无法区分：

1. merge barrier 之前的旧版本，应被隐藏或后续物理清理。
2. merge scan 之后并发写入的新版本，不能被隐藏。

因此 fast path 必须产生一条有 RocksDB sequence 的持久化 barrier record。

### 5.2 barrier 必须具备的信息

当前代码中 GDCT barrier 的关键字段是：

1. `cuid`：barrier 作用范围。
2. `scan_min_csn`：merge scan 开始时的可见边界。
3. `publish_csn`：merge txn commit CSN。
4. `publish_lsn`：barrier 在 RocksDB sequence/WAL 顺序中的位置。

其中 `publish_lsn` 应来自 commit 写路径中实际分配到的 sequence，而不是纯内存计数。

注意：用于获得 sequence 的 marker / internal record 不能成为 GDCT 的唯一持久化来源。commit 成功返回前，committed barrier 必须通过 MANIFEST / VersionEdit durable；WAL 中的 marker 只能作为排序和分配 sequence 的手段。

### 5.3 事务语义

第一阶段建议保守处理：

1. 每个上层 Delete 仍然走必要的 key validation 和 lock 逻辑。
2. 只跳过普通 tombstone 进入 transaction WriteBatch。
3. savepoint/rollback/abort 必须清理事务内 pending GDCT barrier。
4. 同一个 delta merge txn 内，同一 CUID 的多次 Delete 只产生一个 pending barrier。
5. 同一个 CUID 的多次 update merge 由不同 txn 产生多条 committed barrier，不能在 shared GDCT 中覆盖成一条。

这样可以先减少 WriteBatch/WAL/commit replay 的大头成本，同时降低事务语义回归风险。

## 6. 设计方案

### 6.1 GDCT merge txn 判定

只在以下条件全部满足时启用 fast path：

1. 当前事务类型为 `GaussdbTxn`。
2. column family 是 delta CF。
3. delta CF 开启 `enable_gdct`。
4. 当前事务已经调用 `SetCsnForValidation()`，即 `validation_csn_ != kInvalidCsn`。
5. 当前事务已经设置有效的 merge scan barrier，例如 `merge_scan_min_csn_ != 0`。
6. key 能被解析为 Delta key，并能提取 CUID。

如果任一条件不满足，走现有 Delete 路径。

这里不引入 txn 内 merge round/epoch 作为主设计前提，因为 `transfer.md` 明确“一次 delta merge 对应一个 txn”。如果未来上层真的允许一个 GaussdbTxn 内对同一 CUID 连续执行多次独立 merge scan，则必须给 `SetDeltaMergeScanBarrier()` 增加 epoch，并把 pending barrier 的唯一键扩展为 `(CUID, epoch)`；否则只按 CUID 去重会丢失轮次边界。

### 6.2 Delete fast path 位置

优先在 `utilities/transactions/gaussdb/gaussdb_txn.cc` 的 `GaussdbTxn::Delete()` 中实现。

理由：

1. 这里能看到 `validation_csn_` 和 `merge_scan_min_csn_`。
2. 能在进入 `TransactionBaseImpl::Delete()` 之前截断普通 tombstone 写入。
3. 只影响 GaussDB txn 下的 GDCT merge，不影响其他事务实现。

伪代码：

```cpp
Status GaussdbTxn::Delete(ColumnFamilyHandle* cf, const Slice& key,
                          bool assume_tracked) {
  return HandleWrite([&]() {
    if (ShouldUseGDCTDeleteFastPath(cf, key)) {
      Status s = TryLock(cf, key, false, true, !assume_tracked, assume_tracked);
      if (!s.ok()) return s;
      return RecordGDCTPendingDeleteFastPath(cf, key);
    }
    return TransactionBaseImpl::Delete(cf, key, assume_tracked);
  });
}
```

`SliceParts` 版本可以先保守走原路径，或先合成 key 后复用 fast path。第一阶段建议只处理 `Slice` 版本，因为当前 bench 走的是 `Slice`。

### 6.3 事务内 pending barrier 结构

在 `GaussdbTxn` 内新增 pending 结构，记录本 txn 通过 fast path 折叠的 CUID：

```cpp
struct PendingGDCTBarrier {
  GDCTKey key;
  uint64_t scan_min_csn;
};

std::vector<PendingGDCTBarrier> pending_gdct_barriers_;
```

第一阶段可以用 vector 线性去重，因为一次 delta merge txn 通常只处理一个 CUID。后续如果出现多 CUID merge txn，再改成 `unordered_map<GDCTKey, PendingGDCTBarrier>`。

记录逻辑：

1. 从 key 解析 `GDCTKey`。
2. 若 txn 内已有相同 `GDCTKey`，更新 `scan_min_csn`。
3. 否则追加一条 pending barrier。
4. 不追加普通 tombstone 到 `GetBatchForWrite()`。

### 6.4 同一 CUID 多次 update merge

同一个 CUID 后续会多次触发 update merge，但按照 `transfer.md`，这些 merge 是多个 GaussdbTxn，而不是一个 txn 内多轮。

因此 shared GDCT 必须保留多条 committed barrier：

```text
(cuid=100, scan_min_csn=10, publish_csn=50, publish_lsn=1000)
(cuid=100, scan_min_csn=80, publish_csn=120, publish_lsn=1800)
```

读路径逐条 barrier 判断：

```text
reader_snapshot_csn > publish_csn
row_csn < scan_min_csn
```

compaction 路径逐条 barrier 判断：

```text
oldest_sequence_number > publish_lsn
row_csn < scan_min_csn
```

不能把同一 CUID 的多条 committed barrier 合并成一条“最新 barrier”，因为旧 snapshot 可能仍处在两次 merge 的 publish_csn 之间，依赖早期 barrier 的可见性语义。

### 6.5 commit 阶段写 barrier marker

fast path 不能让 WriteBatch 为空就直接 commit 完成。commit 阶段必须为 pending barrier 写入内部 marker，使其拿到 sequence。

可选方案：

#### 方案 A：复用当前 delete intercept 机制，写每个 CUID 一条 marker delete

实现方式：

1. commit 前把 pending CUID 转换为每 CUID 一个 marker key。
2. marker key 写入 WriteBatch。
3. 仍走现有 `WriteImpl()`、TLS、`HotspotManager::InterceptDelete()`。
4. marker delete 被 suppress，不落 memtable tombstone。
5. `UpdatePendingMergePublishLSN()` 使用 marker record 的 sequence。
6. `OnCUCommit()` 必须把 `(cuid, scan_min_csn, publish_csn, publish_lsn)` 写入 MANIFEST / VersionEdit，作为 recovery 的事实来源。

优点：

1. 复用当前 TLS/intercept/OnCUCommit 链路。
2. 改动小，适合第一阶段验证性能收益。

风险：

1. marker key 必须是合法 Delta key，且不能与真实 row 语义冲突。
2. 如果 marker key 落入用户可见 keyspace，要确保永远被 suppress。
3. 仍有少量 WriteBatch/WAL 记录，但从数十亿条降到数万条。
4. 不能依赖 WAL marker 做长期恢复；commit 成功必须以 MANIFEST barrier durable 为准。

#### 方案 B：新增内部 GDCT barrier record 类型

实现方式：

1. 给 WriteBatch 增加内部 record type，例如 `kTypeGDCTBarrier`。
2. record payload 包含 CUID 和 `scan_min_csn`。
3. write path replay 该 record 时调用 `HotspotManager`，不插入 memtable。
4. 通过该 record 的 sequence 作为 `publish_lsn`。

优点：

1. 语义最干净，不需要 fake delete。
2. replay/recovery 时可以明确区分 barrier record。

风险：

1. 涉及 WriteBatch 编码、解码、replay、兼容性和测试，改动更大。
2. 需要明确旧版本读到新 record 的行为。

建议路线：先做方案 A 验证收益，再根据结果决定是否演进到方案 B。

### 6.6 HotspotManager 接口调整

当前 `HotspotManager::InterceptDelete()` 每条 delete 都会：

1. 解析 key。
2. 加 `pending_merges_mutex_`。
3. 查找当前 xid 下是否已有 CUID。
4. 设置 TLS `intercepted_delete`。

fast path 后，大量逐行 Delete 不再到达这里。只在 commit marker 阶段调用一次或少量几次。

可以新增更直接的接口：

```cpp
Status HotspotManager::StagePendingMerge(Xid xid,
                                         const GDCTKey& key,
                                         uint64_t scan_min_csn);
```

第一阶段如果复用 marker delete，则该接口不是必须。但为了减少 fake delete 前的重复解析，可以让 `GaussdbTxn::Delete()` fast path 直接把 pending barrier 放在 txn 内，commit 阶段再交给 `HotspotManager`。

### 6.7 rollback / savepoint

需要覆盖这些路径：

1. `Rollback()`：清理 `pending_gdct_barriers_`。
2. `Clear()`：清理 `pending_gdct_barriers_`。
3. `ClearSnapshot()`：保留当前已有逻辑重置 `merge_scan_min_csn_`，同时确认 pending barrier 不被误保留。
4. `SetSavePoint()` / `RollbackToSavePoint()`：如果 fast path 会在 savepoint 后记录 pending CUID，需要保存 pending vector size 并回滚。

第一阶段可以先限制 bench 路径不使用 savepoint，但代码实现要么正确支持，要么显式加测试覆盖后再合入。

## 7. 分阶段实施计划

### 阶段 0：增加观测指标

目的：先量化逐行 Delete 成本，避免优化后解释不清。

建议新增统计：

1. `logical_merge_delete_rows`：上层逻辑 delete 数量，即 scan 返回的 row 数。
2. `physical_merge_delete_records`：实际进入普通 tombstone WriteBatch 的 delete 数量。
3. `gdct_fastpath_delete_rows`：被 fast path 折叠的上层 Delete 数量。
4. `gdct_barrier_marker_records`：实际写入的 barrier marker 数量。
5. `gdct_delete_fastpath_cuids`：fast path 记录的 CUID 数量。
6. `gdct_committed_barriers`：成功发布到 shared GDCT / MANIFEST 的 barrier 数量。

bench 输出中保留旧的 `merge_delete_rows`，但文档和日志中明确它是逻辑删除数量。

### 阶段 1：bench 内验证 marker 思路

目的：最小代价确认“逐行 delete 写路径”确实是总 wall time 瓶颈。

可以先在 `gdct_simulation_bench.cc` 中加一个仅用于实验的开关：

```text
--gdct_merge_delete_mode=normal|marker
```

在 `marker` 模式下：

1. 上层 scan 逻辑不变。
2. `logical_merge_delete_rows += scan.keys_to_delete.size()`。
3. 对 GDCT 模式只写一个 marker delete。
4. vanilla / partition / gdct_only 默认仍可走 normal，用于对比。

注意：这会改变 bench 对 RocksDB API 的调用形态，只用于确认上限，不作为最终方案。

### 阶段 2：GaussdbTxn::Delete fast path

目的：在不改变上层调用形态的前提下实现真实优化。

主要修改文件：

1. `utilities/transactions/gaussdb/gaussdb_txn.h`
2. `utilities/transactions/gaussdb/gaussdb_txn.cc`
3. `delta/hotspot_manager.{h,cc}`
4. 必要时修改 `db/write_batch.cc` 或 commit path 以支持 marker record。

实现内容：

1. 增加 `ShouldUseGDCTDeleteFastPath()`。
2. 增加 txn 内 pending CUID 记录。
3. `GaussdbTxn::Delete(Slice)` 中，在满足条件时：
   - 先保守执行 `TryLock()`。
   - 记录 pending CUID。
   - 增加 fast path 统计。
   - 返回 OK。
4. commit 时为 pending CUID 写 marker/barrier record。
5. marker record 拿到 sequence 后更新 `publish_lsn`。
6. `OnCUCommit()` 持久化并发布 barrier。

### 阶段 3：减少锁和 key 级事务开销

阶段 2 仍然可能保留每个 Delete 的 `TryLock()`，因此前台上层请求仍有逐行 lock 成本。

如果阶段 2 后 wall time 仍不理想，再评估：

1. CUID/range 级锁替代逐 row lock。
2. 对同一个 CUID 的后续 Delete 命中 txn pending 后跳过重复 TryLock。
3. 只对每个 CUID 的首个/边界 key 做冲突校验。

这一阶段风险较高，必须单独证明不破坏 GaussDB txn 隔离语义。

### 阶段 4：正式内部 barrier record

如果 marker delete 方案证明收益明显，再考虑引入正式 `GDCT_BARRIER` 内部 record：

1. 设计 WriteBatch tag 和编码格式。
2. 增加 replay/recovery 支持。
3. 增加 forward/backward compatibility 处理。
4. 替换 marker delete。

## 8. 测试计划

### 8.1 单元测试

在 `delta/gdct_txn_test.cc` 增加或扩展：

1. 上层连续 Delete 多个 row，仅产生一个 committed barrier。
2. fast path 后 reader 看不到旧版本。
3. fast path 后并发写入的新版本仍可见。
4. rollback 后 pending barrier 不发布。
5. commit 失败后 pending barrier 不发布。
6. reopen 后 barrier 可恢复。
7. compaction 只在 `publish_lsn` fence 满足后物理删除旧版本。
8. 非 GDCT txn / 非 delta CF / 未设置 merge barrier 时 Delete 仍产生普通 tombstone。
9. 同一 CUID 两次 update merge 产生两条 committed barrier，不能互相覆盖。
10. 用户 delete 转换成的 Delta 记录不走 fast path，仍按普通 Put/record 语义参与 MVCC。

### 8.2 事务语义测试

覆盖：

1. `SetSavePoint()` + fast path Delete + `RollbackToSavePoint()`。
2. 同一事务多个 CUID的防御性测试。严格按当前 Delta 背景，一次 delta merge txn 通常只处理一个 CUID；该测试只用于防止内部结构未来扩展时回归。
3. 同一 CUID 重复 Delete。
4. 与普通 Put/Update 混合。
5. active reader 阻塞 barrier prune。

### 8.3 benchmark 验证

使用 `tools/run_gdct_simulation_release.sh` 当前大规模参数：

```text
--table_count=512
--cuid_count=10240
--rows_per_cuid=60000
--update_percent=25
--update_merge_rounds=5
--writer_threads=32
--max_background_jobs=8
--max_subcompactions=8
```

至少比较：

1. vanilla
2. gdct_only
3. gdct + partition

重点指标：

1. `mode_wall_seconds`
2. `writer_seconds`
3. `wal_bytes`
4. `flush_write_bytes`
5. `compact_read_bytes`
6. `compact_write_bytes`
7. `merge_txn_p50/p95/p99`
8. `merge_prescan_p50/p95/p99`
9. 新增的 fast path delete/barrier 统计

预期：

1. `wal_bytes` 在 GDCT 模式下降明显。
2. `merge_txn_p50/p95/p99` 明显下降。
3. `mode_wall_seconds` 相比当前 gdct + partition 再下降。
4. `data_errors == 0`。

## 9. 风险与回滚策略

### 9.1 风险

1. `publish_lsn` 生成不正确，导致读隐藏或 compaction drop 错误。
2. rollback/savepoint 清理不完整，导致未提交 barrier 泄漏。
3. 跳过普通 WriteBatch 后，事务冲突检测语义发生变化。
4. marker key 方案污染用户 keyspace。
5. recovery/reopen 后 barrier 状态不一致。

### 9.2 降低风险措施

1. 第一阶段保留逐行 `TryLock()`。
2. fast path 只在严格 GDCT merge txn 条件下启用。
3. 增加配置开关，当前实现按压测需求默认打开；需要回退旧路径时显式关闭：

```text
delta_options.enable_gdct_delete_fast_path
```

4. benchmark 脚本中增加开关对比 fast path on/off。
5. 出现异常时可回退到当前逐行 delete intercept 路径。

## 10. 验收标准

功能验收：

1. Release 和 Debug 构建通过。
2. GDCT 相关单测通过。
3. 新增 fast path 单测通过。
4. `ctest -R 'GDCT|Delta|Gaussdb'` 无新增确定性失败。
5. `gdct_simulation_bench` 四种模式均能完成，`data_errors == 0`。

性能验收：

1. GDCT + partition 的 `mode_wall_seconds` 相比当前实现明显下降。
2. `wal_bytes` 在 GDCT + partition 下不再接近 vanilla。
3. `merge_txn_p50/p95/p99` 明显下降。
4. `flush_write_bytes`、`compact_read_bytes`、`compact_write_bytes` 保持当前 GDCT 收益，不发生回退。
5. 新增统计显示：逻辑 Delete 数量仍与上层请求一致，但实际 barrier marker 数量接近 delta merge txn 数量。

## 11. 推荐优先级

建议优先顺序：

1. 增加统计，明确当前逐行 Delete 成本。
2. 做 bench-only marker 实验，确认性能上限。
3. 实现 `GaussdbTxn::Delete()` 层 fast path，保留逐行 lock。
4. 补齐 rollback/savepoint/recovery 测试。
5. 根据收益决定是否继续做 CUID/range 级锁优化。
6. 最后再考虑正式内部 `GDCT_BARRIER` record，替换 marker delete。

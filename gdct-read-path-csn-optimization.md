# GDCT 读路径与 CSN 查询优化

本文档记录已经完成的 GDCT 读路径优化，以及后续可以继续推进的 CSN 查询开销优化方案。所有设计都必须遵守 `transfer.md` 中定义的 delta 表版本语义。

## 版本语义约束

GDCT 读可见性必须保持如下规则：

```text
1. 先由原生 RocksDB/GaussDB MVCC 判断某个物理 row version 是否对 reader snapshot 可见。
2. 对已经通过原生 MVCC 判断的 row，GDCT 只能在以下条件同时满足时隐藏它：
   reader_snapshot_csn > barrier.publish_csn
   且 row_csn < barrier.scan_min_csn
```

关键约束：

- `publish_lsn` 不参与读可见性判断，只用于 compaction / 物理回收。
- 严格不等号是语义要求：
  - `reader_snapshot_csn == publish_csn` 时，不能看到该 barrier 的效果。
  - `row_csn == scan_min_csn` 时，不能被该 barrier 隐藏。
- 同一个 CUID 可以有多个 committed barrier。读路径必须保留所有已经对 reader 发布的 barrier 效果。

## 当前已经完成的优化

### 问题

优化前，`DBIter` 每看到一个通过原生 MVCC 的内部版本，都会进入如下流程：

```text
ExtractGDCTKey(key)
GlobalDeleteCountTable::MayHideForReader()
LookupRowCsn(put_seq)
GlobalDeleteCountTable::ShouldHideForRead()
```

这会导致 range scan 在同一个 CUID 内连续扫描时，仍然反复进行 key 解析、shared lock、hash lookup 和 barrier vector 遍历。

### 已实现方案

读路径现在会先为某个 `(reader_snapshot_csn, cuid)` 构造一个紧凑 summary：

```cpp
GDCTReadBarrierSummary {
  hide_before_csn = max(scan_min_csn for barriers where
                        reader_snapshot_csn > publish_csn)
}
```

之后最终判断变成：

```cpp
summary.MayHide() && row_csn < summary.hide_before_csn
```

这个判断与逐个检查所有 visible barrier 等价：如果任意一个已经发布给 reader 的 barrier 会隐藏该 row，则该 row 的 CSN 一定小于这个 barrier 的 `scan_min_csn`，也就一定小于所有 visible barrier 中最大的 `scan_min_csn`。

此外，`DBIter` 会缓存当前 `(reader_snapshot_csn, cuid)` 对应的 summary。连续扫描同一个 CUID 时，可以复用 summary，避免每个 key 都重新访问 GDCT table。

### 代码位置

- `delta/global_delete_count_table.h`
  - `GDCTReadBarrierSummary`
  - `GlobalDeleteCountTable::GetReadBarrierSummary()`
- `delta/global_delete_count_table.cc`
  - 使用 `reader_snapshot_csn > publish_csn` 构造 read barrier summary。
- `delta/hotspot_manager.cc`
  - `HotspotManager::ShouldHideForRead(summary, put_seq)`。
- `db/db_iter.cc`
  - `DBIter::IsDeltaVisible()` 中的 CUID 级 summary cache。
- `delta/gdct_txn_test.cc`
  - `ReadBarrierSummaryPreservesReadSemantics`。

### 测试效果

同一组 workload：

```text
table_count=256
cuid_count=2560
rows_per_cuid=6000
scan_threads=32
scans_per_cuid=50
scan_range_rows=100
```

`gdct_only`：

| 指标 | 优化前 | 优化后 | 变化 |
| --- | ---: | ---: | ---: |
| scan_seconds | 140.8 | 121.9 | -13.4% |
| scan_p50_us | 473.7 | 408.6 | -13.7% |
| scan_p95_us | 4289.1 | 3693.3 | -13.9% |
| scan_p99_us | 8249.5 | 7258.8 | -12.0% |

`gdct`：

| 指标 | 优化前 | 优化后 | 变化 |
| --- | ---: | ---: | ---: |
| mode_wall_seconds | 174.2 | 171.6 | -1.5% |
| scan_seconds | 142.9 | 126.0 | -11.8% |
| scan_p50_us | 509.0 | 428.0 | -15.9% |
| scan_p95_us | 4206.1 | 3793.1 | -9.8% |
| scan_p99_us | 8017.2 | 7484.3 | -6.6% |

该优化明显降低了 scan 延迟，但没有显著降低 `gdct_lookup_row_csn_calls`，这是符合预期的。它减少的是重复访问 GDCT table 的成本，并没有消除 `put_seq -> row_csn` 的查询需求。

## 当前剩余瓶颈

热点路径仍然是：

```text
HotspotManager::LookupRowCsn(put_seq)
  -> GaussdbTxnDB::GetCommitSeqeunceNumber(put_seq)
  -> CSNLOGCtlData::CSNLogGetCommitSeqNo(put_seq, csn)
```

当前观测到的计数大致为：

```text
gdct_read_slow_path_checks ~= 16.6M
gdct_compaction_visibility_checks ~= 78.7M
gdct_lookup_row_csn_calls ~= 95M
```

因此，后续真正有价值的方向是降低 CSN 查询本身的成本，或者在语义安全的前提下减少需要进入 CSNLog 的次数。

## 后续安全优化方向

### 1. 拆分 CSN lookup 统计

在继续改行为之前，先拆分当前聚合统计：

```text
gdct_read_lookup_row_csn_calls
gdct_read_lookup_row_csn_failures
gdct_compaction_lookup_row_csn_calls
gdct_compaction_lookup_row_csn_failures
```

这样可以明确后续优化到底改善了用户读、merge prescan，还是后台 compaction。

### 2. Per-Iterator 小型 LSN->CSN cache

可以在 `DBIter` 内增加一个小型 direct-mapped 或 LRU cache：

```text
key:   put_seq
value: decoded row_csn
```

这是语义安全的，因为它只缓存当前 iterator 生命周期内 `LookupRowCsn()` 的结果。它可能帮助 iterator reseek、merge handling 或某些重复访问同一 internal sequence 的路径。

预期效果：

- 实现风险低。
- 如果每个 internal version 只被访问一次，命中率可能有限。
- 适合作为第一阶段，顺便记录真实 hit rate。

### 3. 按 CSNLog page 进行 batch lookup

`CSNLOGCtlData::CSNLogGetCommitSeqNo()` 当前一次只查一个 LSN。CSNLog 本身按 page 存储大量 LSN entry，因此 scan 和 compaction 可以从 batch API 中受益：

```cpp
Status CSNLogGetCommitSeqNos(const uint64_t* lsns,
                             size_t count,
                             CommitSequenceNumber* csns);
```

实现思路：

- 对一批有序 LSN 按 CSNLog page 分组。
- 同一个 page 只进入一次 `SimpleLruReadPage_ReadOnly()`。
- 在持有该 page 的读锁期间解码该 page 上的所有 entry。

这是语义安全的，因为每个返回的 CSN 与单次查询 API 完全一致，只是减少了进入 CSNLog page 路径的次数。

优先落点：

- GDCT compaction 路径，因为 compaction 天然按 internal key 顺序处理大量版本。
- merge all-version scan 路径，如果该路径可以先收集一小批 LSN 再判断可见性。

### 4. Commit-range 热缓存

很多事务会为一组 RocksDB sequence 发布同一个 CSN。可以增加运行期缓存：

```text
[seq_start, seq_end] -> committed_csn
```

查询流程：

```text
if range_cache.find(put_seq) hit:
  return cached committed_csn
else:
  read CSNLog
  optionally populate cache
```

正确性要求：

- cache 不能成为 durable truth，CSNLog 仍然是唯一权威来源。
- 不能把 in-progress / committing CSN 当作 committed CSN 返回。
- 必须与 CSNLog truncate / recovery 生命周期配合，防止返回失效状态。
- 必须保留 aborted / frozen / in-progress 等状态语义。

预期效果：

- 如果大 write batch 或事务连续 sequence range 很常见，收益可能较高。
- 当每个 row version 都有不同 sequence，但相邻 sequence 共享同一个 commit CSN 时，它比 per-iterator cache 更有价值。

### 5. Compaction barrier summary

compaction 路径目前仍然存在 pre-check 后二次查 GDCT table 的结构：

```text
MayDropForCompaction()
LookupRowCsn()
ShouldDropDuringCompaction()
```

可以增加与 read summary 类似的 compaction summary：

```text
hide_before_csn = max(scan_min_csn for barriers where
                      oldest_sequence_number > publish_lsn)
```

之后 compaction 可以直接判断：

```text
row_csn < hide_before_csn
```

这可以减少 compaction 中重复 GDCT table lock / lookup / barrier 遍历。它本身不会减少 CSN lookup 次数，因此最好和 batch CSN lookup 或 commit-range cache 配合。

## 高风险 / 暂缓方案

### 读路径基于 LSN 的 fast negative

不要在没有严格证明的情况下，直接基于 `publish_lsn` 增加读路径 fast path。虽然用 `put_seq` / `publish_lsn` 跳过部分 CSN 查询看起来很有吸引力，但 `transfer.md` 已经明确规定读可见性由 CSN 决定：

```text
reader_snapshot_csn > publish_csn
row_csn < scan_min_csn
```

任何 LSN 级读路径 shortcut 都必须证明：当 RocksDB sequence 顺序和事务 commit CSN 顺序不一致时，不会错误隐藏或者错误暴露 row。考虑这类优化前，必须扩展 LSN/CSN 顺序不一致、late commit 保护等测试。

## 建议实现顺序

1. 拆分 read / compaction 的 CSN lookup counter。
2. 增加 per-iterator LSN->CSN cache，并记录 hit rate。
3. 增加 `CSNLogGetCommitSeqNos()` batch API，优先用于 compaction。
4. 如果 batch lookup 后 CPU / lock 开销仍高，再考虑 commit-range hot cache。
5. 增加 compaction barrier summary，减少后台清理路径重复访问 GDCT table。

前三步都不改变版本语义。commit-range cache 只要保持非权威缓存定位，并严格处理失效、truncate、recovery 和状态检查，也可以保持语义安全。

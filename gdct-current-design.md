# GDCT 当前实现设计说明

本文描述的是当前代码里的 GDCT 实现，而不是早期方案草图或目标态设想。内容基于当前主线代码，重点覆盖以下模块：

- `delta/global_delete_count_table.{h,cc}`
- `delta/hotspot_manager.{h,cc}`
- `delta/delta_cuid_collector.{h,cc}`
- `utilities/transactions/gaussdb/gaussdb_txn.{h,cc}`
- `utilities/transactions/gaussdb/gaussdb_txn_db.cc`
- `utilities/transactions/gaussdb/utils/all_versions_iterator_impl.{h,cc}`
- `db/db_impl/db_impl.cc`
- `db/db_iter.cc`
- `db/compaction/compaction_iterator.cc`
- `db/flush_job.cc`
- `db/compaction/compaction_job.cc`

本文只写“现在代码实际怎么做”。凡是仍然存在的保守点、约束或缺口，也一并写明。

## 1. 目标与边界

当前 GDCT 的职责很收敛：

1. 记录 delta merge 已经逻辑覆盖过的旧 Delta 数据范围。
2. 在读路径上基于 merge barrier 隐藏旧版本，而不是依赖海量单点 tombstone。
3. 在 compaction 路径上判断哪些旧版本可以被物理丢弃。
4. 跟踪与某个 `(dbid, tableid, cuid)` 相关的 SST file_ref，用于 barrier 生命周期管理。
5. 通过独立的 state/journal 持久化 barrier 元数据。

当前实现**不**承担这些职责：

1. 不维护文件范围级别的精确 seq range 元数据。
2. 不替代 Delta 表本身的 MVCC/CSN 可见性判定。
3. 不把普通 scan 自动提升为 GDCT barrier 来源。
4. 不保证 file_ref 已经精确到“只阻塞某一条 barrier 的旧版本文件”。当前 file_ref 仍然是按 cuid 维度保守跟踪。

## 2. 模块分工

### 2.1 GlobalDeleteCountTable

`GlobalDeleteCountTable` 是核心内存结构，负责：

1. 保存每个 `GDCTKey` 的 committed barriers。
2. 保存每个 `GDCTKey` 当前仍被哪些 SST 引用。
3. 提供读隐藏、compaction drop、prune 的纯判定逻辑。

### 2.2 HotspotManager

`HotspotManager` 是 GDCT 的运行期编排层，负责：

1. delete 拦截。
2. `pending_merges_` 管理。
3. commit/rollback 生命周期衔接。
4. journal/state 持久化与恢复。
5. SST file_ref 的接线。
6. reader watermark 和后台 prune 调度。
7. 读路径/compaction 路径需要的 `row_csn` 查询。

### 2.3 GaussdbTxn / GaussdbTxnDB

事务层负责：

1. 在 merge scan 之后把 barrier 信息放进 txn。
2. 在真正 flush/write delete batch 时通过 TLS 把 barrier 传给 `HotspotManager::InterceptDelete()`。
3. 在 commit 成功后调用 `OnCUCommit()` 发布 committed barrier。
4. 在事务内读路径通过 `ReadCallback` 暴露 pending barrier，保证 self-read 语义。

### 2.4 DeltaCUIDCollector

`DeltaCUIDCollector` 在 SST 构建时把该文件里出现过的 `(dbid, tableid, cuid)` 集合写入 user properties，供 flush/compaction 完成后恢复 file_ref。

## 3. 核心数据结构

### 3.1 GDCTKey

```cpp
struct GDCTKey {
  uint64_t dbid;
  uint64_t tableid;
  uint64_t cuid;
};
```

这是 GDCT 的主键粒度。当前所有 barrier、file_ref、journal 操作都挂在这个三元组上。

### 3.2 GDCTBarrier

```cpp
struct GDCTBarrier {
  SequenceNumber scan_max_lsn;
  uint64_t scan_max_csn;
  uint64_t publish_csn;
};
```

三元组语义如下：

1. `scan_max_lsn`：这次 delta merge scan 实际返回给上层 merge 的可见 row 中，最大的 RocksDB internal sequence。
2. `scan_max_csn`：这次 delta merge scan 实际返回的可见 row 中，最大的 commit CSN。
3. `publish_csn`：这次 merge txn 自身的 commit CSN，也就是“merge 结果对外可见”的时间点。

当前实现允许一个 CUID 同时保留多条 committed barrier。代码不会把旧 barrier 直接覆盖成一条“最新 barrier”。

### 3.3 GDCTFileRef

```cpp
struct GDCTFileRef {
  uint64_t file_id;
};
```

当前 file_ref 只有 `file_id`，没有 seq range、没有 barrier_id，也没有“这个文件里到底阻塞哪条 barrier”的精确信息。

这意味着 GC 是**保守**的：只要某个 cuid 还有文件引用，整条 entry 的 barrier 都会被保留。

### 3.4 GDCTEntry

```cpp
struct GDCTEntry {
  std::vector<GDCTBarrier> committed_barriers;
  std::vector<GDCTFileRef> file_refs;
  int32_t ref_count;
};
```

当前 entry 语义：

1. `committed_barriers`：按发布顺序追加保存，当前代码注释说明预期按 `publish_csn` 升序。
2. `file_refs`：当前仍包含该 cuid 数据的 SST 文件集合。
3. `ref_count`：`file_refs.size()` 的镜像缓存。

entry 被删掉的条件也很直接：`committed_barriers` 为空且 `file_refs` 为空。

### 3.5 PendingMergeRecord

```cpp
struct PendingMergeRecord {
  GDCTKey gdct_key;
  SequenceNumber scan_max_lsn;
  uint64_t scan_max_csn;
};
```

这是事务内、提交前的暂存结构，放在：

```cpp
std::unordered_map<Xid, std::vector<PendingMergeRecord>> pending_merges_;
```

也就是 `xid -> 多个 cuid 的 pending merge 记录`。

当前实现允许一个事务里并存多个 cuid 的 merge；如果同一个 cuid 在同一 xid 下被多次拦截 delete，则会把 `scan_max_lsn` 和 `scan_max_csn` 更新成最大值。

### 3.6 GDCTInterceptContext

```cpp
struct GDCTInterceptContext {
  Xid xid;
  SequenceNumber scan_max_lsn;
  uint64_t scan_max_csn;
  bool valid;
};
```

线程本地 TLS 上下文，由事务写路径在调用 `WriteImpl()` 前设置，供 `InterceptDelete()` 使用。

## 4. Barrier 的完整生成与发布流程

当前 barrier 流程可以拆成四个阶段。

### 4.1 阶段 A：merge scan 统计真实 barrier

merge scan 走的是：

```cpp
GaussdbTxnDB::GetAllVersionsForDelta(read_options, column_family)
```

这条路径当前强制要求 `ReadOptions.xmin` 已设置；如果 `xmin == kInvalidXid`，直接报错并返回 `nullptr`。

实际统计发生在 `AllVersionsIteratorForDelta::FindValid()`：

1. 遍历内部 key。
2. 查询每条版本的 CSN。
3. 跳过 aborted 版本。
4. delete 记录只更新“最近 delete 的 CSN 状态”，不作为返回 row。
5. 对每一条最终返回的非 delete row：
   - 更新 `max_visible_lsn_`
   - 仅当该 row 对应的是 committed 且非 Frozen/Inprogress/Committing CSN 时，更新 `max_visible_csn_`

因此，当前代码里的 barrier 来源不是“最大 LSN 对应行的 CSN”，而是两个独立累计值：

```text
scan_max_lsn = 所有返回 row 的最大 seq
scan_max_csn = 所有返回 row 的最大 committed csn
```

上层在 scan 结束后应显式调用：

```cpp
txn->SetCsnForValidation(snapshot_csn);
txn->SetDeltaMergeScanBarrier(max_lsn, max_csn);
```

这里有两个当前实现细节：

1. `SetCsnForValidation()` 现在只设置 `validation_csn_`，不会像早期版本那样顺带 flush 当前 batch。
2. `SetDeltaMergeScanBarrier()` 只是把 `merge_scan_seq_barrier_` 和 `merge_scan_max_csn_` 写入 txn 成员，不做任何校验。

### 4.2 阶段 B：delete 下发时做 tombstone suppress

真正拦截 delete 的时机不是 scan 结束，而是 delete batch 进入 RocksDB 写路径时。

`GaussdbTxnDB::WriteInternal()` 中，如果：

1. `txn != nullptr`
2. `txn->validation_csn_ != kInvalidCsn`

则会在调用 `DBImpl::WriteImpl()` 前设置 TLS：

```cpp
ctx.xid = txn->xid_;
ctx.scan_max_lsn = txn->merge_scan_seq_barrier_;
ctx.scan_max_csn = txn->merge_scan_max_csn_;
ctx.valid = true;
```

写入结束后再把 `ctx.valid` 清回 `false`。

随后 `WriteBatch` 执行 delete 时，会在 `db/write_batch.cc` 中尝试调用：

```cpp
hotspot_mgr->InterceptDelete(key)
```

如果：

1. 当前是 Delta CF。
2. TLS 上下文有效。
3. key 能解析出 `(dbid, tableid, cuid)`。

那么 `InterceptDelete()` 会：

1. 把这次 delete 对应的 `GDCTKey` 加入 `pending_merges_[xid]`。
2. 若同一 xid 里已经有该 cuid 记录，则把 `scan_max_lsn` / `scan_max_csn` 更新成更大值。
3. 返回 `Status::OK()`。

上层 `WriteBatch` 收到 `OK()` 后，会**抑制物理 tombstone 写入**，也就是这条 delete 不再进入 memtable/table file。

如果 `InterceptDelete()` 返回 `NotSupported`，则 delete 按普通 RocksDB tombstone 继续写入。

### 4.3 阶段 C：事务内 pending barrier 的读可见性

在事务提交之前，GDCT shared table 里还没有 committed barrier，但当前 merge txn 自己已经不应该再读回被自己扫描并准备删除的旧版本。

这个语义不是靠 shared GDCT，而是靠 `ReadCallback` 里的 pending barrier：

```cpp
callback.SetPendingDeltaBarrier(merge_scan_seq_barrier_);
```

当前 `GaussdbTxn::Get()`、`MultiGet()`、iterator 构造时都会把这个 `pending_delta_barrier_` 放进回调里。

读路径上，point get 和 iterator 都先判断：

```text
如果本 txn 存在 pending_delta_barrier，且 version_seq <= pending_delta_barrier
=> 该版本对本 txn 隐藏
```

注意这里当前只看 `seq <= barrier_seq`，**不看 `scan_max_csn`，也不看 `publish_csn`**。这是一个纯 txn-local 的“self-read 屏蔽”规则。

### 4.4 阶段 D：commit 发布 committed barrier

当前有两条 commit 路径会调用 `OnCUCommit()`：

1. `CommitWithoutPrepareInternalWithCsn()`
2. prepared commit 成功写入后的 `CommitInternal(csn)` 路径

触发条件都是：

```cpp
validation_csn_ != kInvalidCsn
```

`OnCUCommit(xid, publish_csn)` 会：

1. 从 `pending_merges_` 里取出该 xid 的全部 `PendingMergeRecord`。
2. 对每条记录先构造 `kMergeCommit` journal record。
3. 调 `PersistBarrier()` 追加 journal 并 sync。
4. journal 成功后，才调用 `delete_table_.PublishCommittedRecord(...)` 在内存里发布 barrier。
5. 如果至少发布成功了一条 barrier，则触发 prune dirty，并调度 state snapshot。

回滚路径 `OnCURollback(xid)` 只做一件事：把该 xid 的 pending 记录清掉。

## 5. 读路径隐藏逻辑

当前读隐藏分成两层：

1. txn-local pending barrier
2. committed GDCT barrier

### 5.1 Point Get

`DBImpl::GetImpl()` 在已经查到值之后，会对 Delta CF 额外做一次 GDCT 检查：

1. 先检查 `callback->HasDeltaPendingBarrier()`。
2. 如果 `lookup_seq <= pending_barrier`，直接把本次读取改成 `NotFound()`。
3. 否则调用 `hotspot_manager_->ShouldHideForRead(key, lookup_seq, snapshot_csn)`。
4. 如果返回 true，同样把结果清空并改成 `NotFound()`。

也就是说，point get 不是在底层 iterator 提前裁剪，而是在命中值之后做“二次隐藏”。

### 5.2 Iterator / Scan

`DBIter::IsDeltaVisible()` 逻辑与 point get 一致：

1. 先用 txn-local pending barrier 做 `sequence <= pending_barrier` 的屏蔽。
2. 再调用 `HotspotManager::ShouldHideForRead()`。

### 5.3 HotspotManager 里的 committed barrier 判定

`HotspotManager::ShouldHideForRead()` 先做 `GDCTKey` 解析，然后分两段：

#### 快路径

先调用：

```cpp
delete_table_.MayHideForReader(gdct_key, put_seq, reader_snap_csn)
```

只检查 3 个条件：

```text
reader_snap_csn > publish_csn
reader_snap_csn > scan_max_csn
put_seq <= scan_max_lsn
```

若三者都不满足，则无需查 CSNLog，直接返回“不可隐藏”。

#### 慢路径

快路径命中后，再通过 `LookupRowCsn(put_seq)` 去查这条 row 自己的 commit CSN。

`LookupRowCsn()` 的当前行为：

1. 调 `gaussdb_txn_db_->GetCommitSeqeunceNumber(put_seq, csn)`。
2. 若查不到、或得到 aborted/inprogress/committing，则返回 `0`，表示不能用于 GDCT 隐藏。
3. Frozen 记录被映射成 `row_csn = 1`。
4. 普通 committed 记录返回真实 `GetCSN(csn)`。

最终隐藏条件在 `GlobalDeleteCountTable::ShouldHideForRead()` 中是：

```text
reader_snap_csn > barrier.publish_csn
reader_snap_csn > barrier.scan_max_csn
put_seq <= barrier.scan_max_lsn
row_csn <= barrier.scan_max_csn
```

四个条件全部满足，才隐藏该 row。

### 5.4 语义解释

这四个条件分别解决不同问题：

1. `reader_snap_csn > publish_csn`
   说明 merge 生成的新结果已经对这个 reader 可见。
2. `reader_snap_csn > scan_max_csn`
   说明被 merge 扫描吃掉的旧输入，对这个 reader 已经全部属于“快照之前”。
3. `put_seq <= scan_max_lsn`
   说明这条物理版本不晚于本次 merge scan 看到的 LSN 上界。
4. `row_csn <= scan_max_csn`
   防止出现“物理 seq 虽然早，但 commit CSN 更晚、实际没被这次 merge 覆盖”的版本被误隐藏。

这也是当前实现里同时保留 `scan_max_lsn` 和 `scan_max_csn` 的根本原因。

## 6. Compaction Drop 逻辑

GDCT 的 compaction drop 与读隐藏几乎同构，只是把“当前 reader 的 snapshot”换成“系统中最老活跃 reader 的 snapshot”。

### 6.1 调用点

`CompactionIterator::ShouldDropForGDCTCompaction()` 会在 compaction 过程中尝试调用：

```cpp
hotspot_manager_->ShouldDropDuringCompaction(
    ikey_.user_key,
    ikey_.sequence,
    hotspot_manager_->GetOldestActiveReaderSnapCsn())
```

当前只对以下数据类型启用这条逻辑：

1. `kTypeValue`
2. `kTypeBlobIndex`
3. `kTypeWideColumnEntity`

delete 标记本身不走这条 drop 逻辑。

### 6.2 判定流程

和读路径一样，先快路径，再查 CSNLog。

最终 drop 条件在 `GlobalDeleteCountTable::ShouldDropDuringCompaction()` 中：

```text
oldest_active_reader_snap_csn > barrier.publish_csn
oldest_active_reader_snap_csn > barrier.scan_max_csn
put_seq <= barrier.scan_max_lsn
row_csn <= barrier.scan_max_csn
```

只有这四个条件都成立，才允许物理删除。

### 6.3 当前 reader watermark 语义

`HotspotManager` 内部维护：

```cpp
std::atomic<uint64_t> oldest_active_reader_snap_csn_{UINT64_MAX};
```

当前实现含义：

1. 初值是 `UINT64_MAX`，代表系统尚未提供可靠的最老活跃 reader watermark。
2. 在该值仍为 `UINT64_MAX` 之前，prune 不会启动。
3. watermark 更新通过 `UpdateOldestActiveReaderSnapCsn()` 进入；当值发生变化且有可能放宽回收条件时，会标记 prune dirty。

## 7. file_ref 跟踪与 SST 生命周期

### 7.1 SST 上如何记录 cuid 集合

`DeltaCUIDCollector` 在 SST 构建时，对每条 Delta key 解析出：

```text
(dbid, tableid, cuid)
```

并把整个集合序列化到 user properties：

```text
key = "gdct_cuids"
value = [count:uint32][dbid:uint32][tableid:uint32][cuid:uint64]...
```

这个集合是按“文件里出现过哪些 cuid”记录的，不区分该文件里是旧版本还是新版本，也不记录 seq 范围。

### 7.2 Flush 完成后的接线

`FlushJob::InstallGDCTOutputFileRefs()` 在 flush edit 已安装之后，对每个输出文件调用：

```cpp
hm->ApplyNewSSTToGDCT(file_number, cuid_blob)
```

`ApplyNewSSTToGDCT()` 会：

1. 反序列化 `gdct_cuids`。
2. 对每个 `GDCTKey` 调 `delete_table_.ApplyFlushChange(key, file_ref)`。
3. 追加 `kFileRefAdd` journal record 并 sync。
4. 视 journal 压力决定是否触发 snapshot rotate。

### 7.3 Compaction 完成后的接线

`CompactionJob::Install()` 在 compaction edit 安装成功之后做两件事：

1. 先把所有输出 SST 的 cuid_blob 注册到 GDCT：`ApplyNewSSTToGDCT()`。
2. 再把所有输入 SST 的 cuid_blob 从 GDCT 解除引用：`RemoveSSTFromGDCT()`。

这保证了 file_ref 生命周期是“先加新文件，再减老文件”。

### 7.4 RemoveSSTFromGDCT 的效果

`RemoveSSTFromGDCT()` 会：

1. 反序列化输入文件的 cuid 集合。
2. 对每个 `GDCTKey` 调 `delete_table_.UntrackFiles(key, {file_id})`。
3. 追加 `kFileRefDel` journal record。
4. 标记 prune dirty。

### 7.5 当前 file_ref 语义的保守性

当前 file_ref 是 “这个 SST 是否含有该 cuid 的任何数据”，而不是：

1. 该文件是否含有 `seq <= scan_max_lsn` 的旧版本。
2. 该文件到底阻塞哪一条 barrier。

因此，当前 GC 条件比理论最优更保守：

1. 只要该 cuid 还有任何 file_ref，prune 就不会删除这条 entry 里的 barrier。
2. 即使剩下的文件里只包含 merge 之后的新版本，也仍然会阻塞旧 barrier 的回收。

这会增加 GDCT entry 的驻留时间，但不会破坏正确性。

## 8. Barrier GC / Prune 逻辑

### 8.1 调度入口

`HotspotManager::MarkPruneDirty()` 会：

1. 递增 `prune_requested_epoch_`
2. 如果已经注册了 `schedule_delta_work_callback_`，就请求 DB 后台 delta work

主线里 `DBImpl::BackgroundDeltaWork()` 最终调用：

```cpp
hotspot_manager_->PruneObsoleteBarriersIfNeeded();
```

### 8.2 何时允许进入 prune

`HasPendingGDCTFlush()` 为 true 才会调度 prune。当前需要同时满足：

1. `live_file_refs_ready_ == true`
2. `oldest_active_reader_snap_csn_ != UINT64_MAX`
3. `prune_completed_epoch_ < prune_requested_epoch_`

也就是说，在 live file_ref 尚未恢复完成之前、或 reader watermark 尚未建立之前，后台 prune 不会运行。

### 8.3 prune 时的额外保护：memtable 序号下界

`PruneObsoleteBarriersIfNeeded()` 会先从 Delta CF 的 `SuperVersion` 里取：

```cpp
min_unflushed_seq = GetEarliestMemTableSequenceNumber(...)
```

然后调用：

```cpp
delete_table_.PruneObsoleteRecords(oldest_snap_csn, min_unflushed_seq)
```

### 8.4 真正删除 barrier 的条件

`GlobalDeleteCountTable::PruneObsoleteRecords()` 当前只在：

```text
entry.file_refs.empty()
```

时才会尝试 prune 该 entry 的 barrier。

在这个前提下，某条 barrier 可被删除的条件是：

```text
oldest_active_reader_snap_csn > barrier.publish_csn
oldest_active_reader_snap_csn > barrier.scan_max_csn
min_unflushed_seq > barrier.scan_max_lsn
```

满足后会：

1. 生成 `kBarrierErase` journal records。
2. 从 `committed_barriers` 里删除对应 barrier。
3. 若 entry 变空，则直接 erase 整个 entry。

### 8.5 这套 GC 现在的真实语义

当前 barrier 要真正消失，至少需要三层条件同时满足：

1. 没有 reader 还可能依赖它。
2. memtable 里也不再可能存在 `scan_max_lsn` 及更早的未落盘旧版本。
3. 该 cuid 当前已经没有任何 live SST file_ref。

这比“理论上只删特定 barrier 被阻塞的旧文件”要保守，但符合当前实现。

## 9. 持久化与恢复

当前文档中的独立 `state + journal` 方案已经废弃，不再作为后续实现依据。

GDCT 的正式持久化主方案已经切换为：

- 使用 `MANIFEST / VersionEdit / LogAndApply()` 作为唯一 durable 边界；
- committed barrier / barrier erase / file_ref delta 都以 `VersionEdit` record 形式进入 MANIFEST；
- recovery 以 MANIFEST replay 为正式事实来源；
- 独立的 `gdct.current / gdct.state.<N> / gdct.journal.<N>` 不再属于目标设计。

后续代码级设计拆解与实现顺序请以 `transfer.md` 中的 MANIFEST 设计部分为准。

## 10. 生命周期总览

把一条 barrier 的生命周期按当前代码串起来，可以简化成：

```text
merge scan 完成
  -> txn.SetCsnForValidation(snapshot_csn)
  -> txn.SetDeltaMergeScanBarrier(max_lsn, max_csn)
  -> delete flush 时 TLS 生效
  -> InterceptDelete 记录 pending_merges_[xid]
  -> 物理 tombstone 被 suppress
  -> 事务内读路径靠 pending barrier 屏蔽旧数据
  -> commit 成功后 OnCUCommit
  -> journal(kMergeCommit) durable
  -> committed_barrier 发布到 GlobalDeleteCountTable
  -> 后续读路径按 committed barrier 隐藏旧数据
  -> compaction 满足条件后开始物理 drop 旧版本
  -> file_ref 随 flush/compaction 生命周期增减
  -> 当 reader、水位、memtable、file_ref 条件都满足时 prune barrier
  -> entry 无 barrier 且无 file_ref 后被删除
```

## 11. 当前实现的保守点与缺口

这部分不是未来设想，而是现在代码里已经存在、回顾设计时必须带着看的现实约束。

### 11.1 file_ref 粒度偏粗

当前 `GDCTFileRef` 只有 `file_id`。因此无法精确表达：

1. 哪个文件只含 post-barrier 新版本。
2. 哪个文件只阻塞某一条旧 barrier。

结果就是 GC 会保守。

### 11.2 pending barrier 只按 seq 屏蔽 self-read

当前事务内 pending barrier 不看 `scan_max_csn`，只按：

```text
seq <= pending_delta_barrier
```

做隐藏。这是一个简单直接的 txn-local 规则。

### 11.3 SetDeltaMergeScanBarrier 没有内部校验

当前代码不检查：

1. `max_lsn` 是否为 0
2. `max_csn` 是否和 scan 返回数据一致
3. 调用者是否真的来自 `GetAllVersionsForDelta`

这依赖上层调用契约。

### 11.4 barrier 持久化失败不会自动让 txn fail

这是当前实现里最需要单独记住的行为差异：代码已经尽量先 persist 再 publish，但还没有把 persist 失败升级成事务失败。

### 11.5 state snapshot 不保存 file_ref

state 只保存 barriers；file_ref 主要靠 journal 增量和 live SST 扫描恢复。

## 12. 当前测试特例

`tools/gdct_simulation_bench.cc` 里，`mode == "gdct"` 时会主动：

```cpp
hotspot_mgr->SetScheduleDeltaWorkCallback({});
```

原因是这个 benchmark harness 当前**没有完整建模 live file_ref 生命周期**，如果继续让主线后台 prune 正常运行，可能会过早删掉 committed barriers。

因此需要明确区分：

1. 主线实现里，prune 依赖真实 file_ref + reader watermark + memtable 下界。
2. benchmark harness 为了 correctness 验证，临时关闭了这条后台调度。

这不是主线产品语义，而是测试环境中的局部 workaround。

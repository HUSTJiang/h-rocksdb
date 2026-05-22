这个文档可以一直更新，防止因为上下文过长导致遗忘已经完成的工作进展/新的设计或信息更新

TODO：检查 flush/compaction 失败之后的处理逻辑

- 2026-05-20：当前代码实现版 GDCT 设计说明已整理到 `gdct-current-design.md`，后续回顾完整设计优先看该文档；`transfer.md` 继续保留进展、风险和临时约束。

## 记忆 / 约束
- 当前分支不再依赖热点阈值、SAC 阈值、buffer、scan-as-compaction、L0Compaction 旧体系。
- GDCT 的职责是 delete 历史 + 可见性/回收判断，不承担文件范围元数据。
- DBImpl 运行期 delta 配置从 ImmutableOptions 获取。
- transfer.md 里的早期热点索引表 / scan-as-compaction 内容应当视为背景资料，不应直接作为当前实现目标照搬。
- `oldest_active_reader_snap_csn_` 当前默认值已经改为 `UINT64_MAX`；阻塞 reader watermark 语义已经重新打开测试，且按 Gaussdb 严格 CSN 快照语义处理：`snapshot_csn == barrier_csn` 仍视为看不到该 barrier 覆盖的提交。

## delta 表的项目背景与特征

当前用于同时提供高效实时写入与实时查询的方案为主键模型（Primary Key Model, PK模型）。在此模型下，数据表使用主键(Primary Key, PK)作为逻辑组织方式。主键模型保证了在一张数据表中，每个主键唯一对应一行记录，而不会出现由多行拥有同样的主键。
Delta表主要缓存实时写入数据的行存表，
key 格式为 dbid_tableid_cuid_row_id_event_seq，value为row_val。
为了支持主键表的高效入库请求，所有新数据写入以行的方式的提交，并首先被写入Delta表。Index表维护主键到数据位置的映射，Delta表中插入的每条数据，都需要在Index插入索引项。每条索引项中包含：主键（PK）、逻辑数据位置（cu-id+row-id,指向Delta表或CU）。当Delta中的新入库数据积攒到一定数据集，触发Delta-Merge操作，将属于同一cu-id的新入库数据行批量读出，并以列存格式组织为新的CU。新CU的元数据插入到CUDesc表中。

对于delta表，一个rocksdb下存在一万张表（tableid），一个SST文件下可能存在1000个tableid的数据。
一个 cuid 的完整生命周期大概是：
进行入库操作，即为 put 很多数据，之后触发 insert merge，之后会一直存在 update 操作（点查+写入）、普通的 scan 操作、用户的 delete 操作转换成的一条新的 rocksdb 记录等等，在这个过程中又会触发多次 update merge 操作，直到这个 cuid 的所有数据都被删除。
一个 cuid 大概有 6W 行数据。
对于一个cuid，它的delta merge机制为：
（1）Insert Merge（只出现一次）：表现为对一个 key-range 的顺序put，之后当这个 cuid 的数据积攒达标，触发Delta Merge机制，进行 scan_all_version 对同一 key-range 进行顺序 scan (scan_all_ver)，之后进行顺序delete，加入所有同一 key-range 的记录的 tombstone
（2）Update Merge（多次）：delta 表对一个 cuid 还会存在很多的 update 操作，update 具体操作为点查 Get + Put，key 值dbid_tableid_cuid_row_id_event_seq 不变。当 update 达到一定数量（存在很多情况会触发 update merge）之后会触发 update merge，也是扫描当前 cuid 的所有可见数据，然后提交对应的 delete，只修改 row_val。
对同一个 cuid 的 insert merge 存在一次，update merge 存在多次，另外不能假定一次 insert/update merge 的 delete 操作之后就没有新的 update 进入。
而且 delta merge 期间（比如说对各个 key 的单点 delete 过程中）也会存在并发的 update 操作。这些操作的可见性由 csn（事务提交的顺序）决定，先到 rocksdb 的不一定先提交，这些操作都在一个 gaussdbTxn 里面。
另外 delta 表也存在点查操作（update 操作引发），并且它的优先级需要放到 full scan 之前。

GaussdbTxn 不会包括一个 cuid 的所有操作，一次 delta merge 操作就对应一个 txn，做完就提交。
所以说一个 GaussdbTxn 里面还会有一个 cuid 的什么其他的操作，比如用户记录（怎么组织的），在什么时候会提交？

用户在 insert 之后会存在 Delete ，这个 delete 操作会转换为一条数据（type=delete）进入到 rocksdb，直到这个 cuid 的数据全部被删除，一个 cuid 可以视作没有生命周期。
Delta merge 发送的 delete 会与这些用户的 delete 转换成的一条记录并发，在 rocksdb 内部获得交织的 seq，它们的可见性还是以 CSN 为准。Delta merge 会删除这次 scan 读取到的这个 cuid 可见的所有数据
对于 delta merge 的 这次 scan 扫描到的数据 ，这些数据最大的 LSN 作为这个 scan 的 barrier
在可见性还需要查询这个 max_lsn 对应的 CSN，用查询快照的 CSN 和 【max_lsn 对应的 CSN】做对比（但是存在 max_lsn 查询到的 CSN 更小的问题？）
不能写入到 WAL 因为 WAL 也会进行 checkpoint 删除，需要考虑怎么进行持久化（因为相当于一个全局索引）
AllVersion 的快照 / MVCC 的快照有什么区别？

（1）之前假设 delta merge 只会发生一次，并伴随一次全版本 scan 和 delete，之后对这个 cuid 就不会存在任何操作了。事实是还存在多次的 update merge，并且 update 和 delta merge 执行顺序不确定。所以现在的全局删除计数表的设计存在问题，但它不写入 tombstone 的设计仍然很有价值，需要保留，但需要修改代码进行场景适配
（2）之前假设存在热点 cuid，但现在说是不存在一个热点，并且原生 rocksdb 的 compaction 的性能也不差。而且一个rocksdb下存在一万张表（tableid），一个SST文件下可能存在1000个tableid的数据（这部分），然后就是说现在的热点索引表、scanascompaction 的效果不会好，先不考虑。
（3）之前假设delta表不存在点查，但现在说存在很多点查，而且优先级比full scan还要高，那现在的L0单层结构就会比较差。
（4）机器上可用的内存十分少，不能假设内存足够用，需要设计双层缓存（内存+EVS）机制来缓存在内存上的东西，比如GDCT。

### delta 表的事务相关与其他说明
在 rocksdb 基础上嵌套了一层 gaussdb，相关代码在 gaussdb 文件夹下。
一个 cuid 不能再理解为从头到尾只属于一个 GaussdbTxn，同一个 cuid 下的 key 在 RocksDB 里可能同时存在多批物理版本，这些版本可能来自多个不同 txn；delta merge 也可能在不同 txn 中多次发生，不能假定最后统一拿到一个 commit_csn。
delta merge 的逻辑删除边界必须来自 `GetAllVersionsForDelta` 实际返回给 merge 的 visible rows：一方面记录这些 rows 的最大 RocksDB internal sequence / LSN，另一方面独立统计这些 rows 的最大 commit CSN。不能用“最大 LSN 对应 row 的 CSN”替代“所有返回 rows 的最大 CSN”。

DeltaTable 代码实现
https://github.com/IceciderEX/Rocksdb-delta
cmake -DCMAKE_BUILD_TYPE=Debug/Release/RelWithDebInfo -DUSE_RTTI=ON ..
cmake -DCMAKE_BUILD_TYPE=Debug -DUSE_RTTI=ON ..
make -j$(nproc)【VSCode task】
https://github.com/IceciderEX/Rocksdb-delta/compare/e77ba4bc95a3ad06fa87a14d7b6d9fc64f4fd0eb...e708c9cc3da31eb8d29868839620b16959f9fad1

## 方案设计
### 当前实现目标
当前代码主线只保留 GDCT 和必要的生命周期接线，不再依赖热点阈值、SAC、buffer、scan-as-compaction、L0Compaction 这些旧设计。
要求：不在 delta 文件夹下修改的代码都需要加上 // for delta HUST 标记
当前阶段优先完成语义、生命周期、GC 与原生接线改造；MANIFEST / VersionEdit 持久化作为下一步需要详细设计并完成的方案，暂不在本阶段实现。

### 设计一：GDCT
GDCT 仍然是核心元数据结构。这一轮方案中，GDCT 的语义定义为：基于 scan 开始时刻的 `scan_min_csn` 与 merge 发布点 `publish_csn/publish_lsn` 做逻辑删除窗口控制。目标是以 cuid 为粒度消除 delta merge 产生的大量单点 delete tombstone，同时保证 delete 并发场景下宁可多读也不能少读。

#### 新的核心语义

```text
scan_min_csn = 本次 scan merge 开始前获取到的最新已提交 CSN
publish_csn  = 本次 merge txn commit CSN
publish_lsn  = 本次 merge txn 中所有被 GDCT 拦截 delete 的最大 LSN

对读路径：
1. 先按原生 MVCC 判断该 row 对 reader_snapshot_csn 是否可见
2. 再按 GDCT 判断：
   reader_snapshot_csn > publish_csn
   且 row_csn < scan_min_csn
=> 该 row 属于本次 merge 之前的旧输入，并且本次 scanmerge 可见，被 GDCT 隐藏

对 compaction drop：
oldest_sequence_number > publish_lsn
=> 这条 GDCT 逻辑删除已经越过 RocksDB 物理回收水位，可清理其覆盖的旧版本
```

说明：

- `scan_min_csn` 是 scan merge 开始前的时间边界，表示这次 merge 只允许覆盖 `row_csn < scan_min_csn` 的旧记录。
- `publish_csn` 是 merge 结果对 reader 生效的时间边界。GDCT 只有在 `reader_snapshot_csn > publish_csn` 时才允许介入。
- `publish_lsn` 是这次 merge 的逻辑 delete 在 RocksDB 中真正“发布出去”的物理边界，定义为该 merge txn 里所有被拦截 delete 的最大 LSN。
- 读时不再使用 RocksDB lsn 参与可见性比较；GDCT 在原生快照可见性之上，仅再看 `publish_csn` 和 `scan_min_csn`。

#### 数据结构

目标结构改为：

```text
GDCTKey {
  cuid:              uint64
}

GDCTBarrier {
  scan_min_csn:      uint64   // scan merge 开始前的最新已提交 CSN
  publish_csn:       uint64   // merge txn commit CSN
  publish_lsn:       uint64   // 该 merge txn 中被拦截 delete 的最大 lsn
}

GDCTEntry (GDCTKey={cuid}) {
  committed_barriers: small vector<GDCTBarrier>
  file_refs:          vector<GDCTFileRef>
  ref_count:          int32_t
}

GDCTFileRef {
  file_id:            uint64
}

PendingMergeRecord {
  gdct_key:           GDCTKey
  scan_min_csn:       uint64
  publish_lsn:        uint64   // 在 WriteImpl 完成后回填为本批被拦截 delete 的最大 lsn
}
```

约束保持不变，但语义要更新：

- GDCT 这一轮按 `cuid` 作为唯一主键维护逻辑删除历史；不再把 `dbid/tableid` 放进 key。
- committed barrier 仍不能压成单条“全局最新 barrier”。同一个 CUID 会多次 merge，旧 snapshot 可能仍依赖更早的 barrier。
- pending barrier 仍然只放 txn-local 结构，不进入 shared `GDCTEntry`。
- mergeTxn 保证在完成 merge 并发送 delete 后立即 commit，不会在未提交阶段再次读取同一批数据，因此不再需要 txn-local pending self-read barrier。
- `scan_min_csn` 表示“本次 merge 能安全覆盖的最晚旧行边界之前”，因此判断时必须使用严格不等号：`row_csn < scan_min_csn`。
- 对 delete 行尤其要保守：只要 `row_csn >= scan_min_csn`，即便这条 delete 在 scan merge 结束前已经提交，也绝不能被当前 barrier 遮住。

#### Barrier 采集与发布机制

**Phase 1 - scan merge 开始前采集 `scan_min_csn`**

1. 上层在启动某个 CUID 的 scan merge 之前，先读取当前系统“最新已提交 CSN”，记为 `scan_min_csn`。
   这一步直接调用上层已有的 `GetLatestCommittedCsn()` 能力即可，语义上不再依赖 delta scan 返回集合去反推边界。
2. 然后再执行 `GetAllVersionsForDelta(read_options, delta_cf)` 扫描该 CUID 范围。
3. `GetAllVersionsForDelta` 这条路径本身仍然负责给 merge 提供实际可见版本。
4. merge scan 结束后，上层把 `scan_min_csn` 回填给本次 merge txn，例如 `txn->SetDeltaMergeScanBarrier(scan_min_csn)` 之类的新接口。
5. 普通 scan 不得设置这个 barrier 上下文；只有 merge scan 专用路径能推进 GDCT。

**Phase 2 - 拦截单点 Delete，建立 pending merge**

- merge scan 完成后，上层继续下发大量 `Delete(key)`。
- `GaussdbTxn::FlushWriteBatchToDBInternal()` 在进入 `WriteImpl` 前，通过 TLS `GDCTInterceptContext` 把当前 txn 的 `xid + scan_min_csn` 传下去。
- `MemTableInserter::DeleteCF` 调到 `HotspotManager::InterceptDelete()` 时，如果识别到是 Delta CUID 删除，则 suppress 物理 tombstone，不写 MemTable。
- `InterceptDelete()` 提取 `GDCTKey{cuid}`，把这次 merge 的 `scan_min_csn` 写入 `pending_merges_[xid][gdct_key]`。
- `WriteImpl` 返回后，再把这批被拦截 delete 对应的 sequence 上界回填到 pending record，作为 `publish_lsn`。
  对实现来说，`publish_lsn` 就是这次 merge txn 中所有被拦截 delete 的最大 LSN。由于一个 mergeTxn 只服务于一个 CUID 的 delta merge，因此不需要再按 CUID 进一步细分 `publish_lsn` 的记录粒度。
- 之所以仍在 `InterceptDelete()` 时才写 pending，而不是 scan 结束时立刻写 shared GDCT，是因为只有 delete 真正进入 `WriteImpl` 并被 suppress，才能确认这次 merge 已实际开始承担逻辑删除语义。

**Phase 3 - commit 发布 / rollback 清理**

- 在 commit callback 中调用 `OnCUCommit(xid, publish_csn, publish_lsn)`。
- 从 `pending_merges_[xid]` 取出该 txn 下所有 `gdct_key + scan_min_csn`。
- 持久化并发布 committed barrier：`(gdct_key, scan_min_csn, publish_csn, publish_lsn)`。
- 若事务 rollback，则清理该 txn 的 pending barrier。

这里 `publish_csn` 和 `publish_lsn` 各自负责不同语义：

- `publish_csn`：决定 merge 结果何时对 reader 可见。
- `publish_lsn`：决定这次逻辑删除何时可以按 RocksDB 的 oldest-seq 规则开始物理回收；它取的是这次 merge txn 中被拦截 delete 的最大 LSN。

#### 读可见性判断

新的 shared GDCT 读过滤逻辑应该简化为三个判断：

```cpp
判断读取是否隐藏的逻辑：
1. 该 row 先按原生 MVCC 对 reader_snapshot_csn 可见
2. if (reader_snapshot_csn <= barrier.publish_csn) continue;
3. if (row_csn >= barrier.scan_min_csn) continue;
4. return true;
return false;
```

等价地说：

- 第一层判断：`reader_snapshot_csn` 对这条 row 是否真的可见。这是原生 MVCC 的职责，不属于 GDCT。
- 第二层判断：`reader_snapshot_csn > publish_csn`。如果 merge 结果还没对这个 reader 发布，GDCT 不能提前生效。
- 第三层判断：`row_csn < scan_min_csn`。只有这类“scan 开始前已经稳定提交”的旧行，才允许被这次 merge 覆盖。

#### Compaction Drop 判断

这一轮方案里，compaction 物理删除要回到更贴近 RocksDB 原生 tombstone 的模型：

```cpp
for (barrier in entry.committed_barriers) {
  if (oldest_sequence_number <= barrier.publish_lsn) continue;
  return true;
}
return false;
```

解释：

- 原生 RocksDB tombstone 的根本回收依据是：tombstone 自己的 lsn 已经小于系统最老还需要保留的 sequence。
- GDCT 只是把“大量单点 tombstone”折叠成“一个逻辑 barrier”，因此物理回收时也应该遵循同样的基准：`publish_lsn < GetOldestSequenceNumber()`。
- 对于一条被该 barrier 覆盖的旧 row，只要它满足 `row_csn < scan_min_csn`，那么它的物理删除条件与该 barrier 在 compaction 视角下的删除时机是一致的：都要求 `publish_lsn < oldest_sequence_number`。但这只能说明“这些旧 row 在被 compaction 遇到时都可以被删”，不能证明“这些旧 row 已经从所有 SST 中消失”。

#### 持久化设计调整

现有基于 `hot_shared_/gdct.state + gdct.journal` 的方案，在原子性、可重入性和 crash 恢复一致性上仍然不够严谨。这轮方案把主方向改为：

**将 GDCT 做成 MANIFEST / VersionEdit 中的一类新元数据，而不是独立文件。**

核心原则：

1. committed GDCT 的唯一事实来源必须是 MANIFEST durable 后的 `VersionEdit`。
2. 内存中的 `GlobalDeleteCountTable` 只是 MANIFEST 状态的运行时镜像，不再单独作为持久化事实来源。
3. 任何 barrier add / barrier erase / file_ref delta，都必须和对应的版本变更一起写入 `LogAndApply()`。
4. recovery 只信任 MANIFEST replay 出来的 GDCT 状态，不再依赖平行的 state/journal 做最终一致性判断。
5. MANIFEST rollover 时必须把当前仍然 live 的 committed barriers 作为 checkpoint 写入新 MANIFEST；不能依赖旧 MANIFEST 中的历史 add/erase 增量继续存在。
6. `file_ref` 的最终恢复来源是当前 VersionSet 中 live SST 的 `gdct_cuids` property；MANIFEST 中的 file_ref delta 负责运行期一致性和增量 durable，但 recovery 必须用 live SST sweep 重新校准。

#### 设计目标

目标是同时满足：

- **强原子性**
  - 要么“版本变更 + GDCT 元数据”一起 durable 并一起对内存可见；
  - 要么两者都不生效。
  - 对无法天然纳入 VersionSet atomic group 的 commit marker 路径，若 commit marker 已 durable 而 GDCT manifest 写入失败，必须进入 fatal / background error，而不是继续正常服务。
- **可重入 / 幂等恢复**
  - 同一个 MANIFEST 多次 replay，必须得到相同的 GDCT 状态；
  - crash 后重复恢复不能重复插入或重复删除 barrier。
- **MANIFEST rollover 安全**
  - 新 MANIFEST 必须包含当前 GDCT barrier checkpoint；
  - 切换 MANIFEST 后，即便旧 MANIFEST 被删除，也不能丢失仍然 live 的 barrier。
- **数据一致性**
  - 不能出现“merge 结果已经安装但 GDCT barrier 丢失”；
  - 也不能出现“GDCT barrier 已生效但对应版本元数据没有 durable”。

#### MANIFEST 中需要新增的记录类型

建议在 `VersionEdit` 中增加三类 GDCT record：

1. `GDCTBarrierAdd`
   - 字段：
     - `column_family_id`
     - `cuid`
     - `scan_min_csn`
     - `publish_csn`
     - `publish_lsn`
   - 语义：
     - 表示一个 committed barrier 被 durable 写入 MANIFEST。
     - 该 record 既可以来自一次 merge commit，也可以来自新 MANIFEST 创建时对当前 live barriers 的 checkpoint。
   - identity：
     - `(column_family_id, cuid, scan_min_csn, publish_csn, publish_lsn)`

2. `GDCTBarrierErase`
   - 字段：
     - `column_family_id`
     - `cuid`
     - `scan_min_csn`
     - `publish_csn`
     - `publish_lsn`
   - 语义：
     - 表示一个先前 committed barrier 被 GC 删除。
   - identity：
     - 与 `GDCTBarrierAdd` 使用同一组字段精确匹配。

3. `GDCTFileRefDelta`
   - 字段：
     - `column_family_id`
     - `file_id`
     - `op` (`add` / `del`)
     - `cuid_list`
   - 语义：
     - `add` 表示某个 SST 成功安装进 VersionSet，开始为这些 CUID 提供物理承载；
     - `del` 表示某个 obsolete SST 真实删除完成，对应 `file_ref -1` durable。

说明：

- `GDCTKey` 仍然只按 `cuid` 建模；
- `column_family_id` 作为 `VersionEdit` 归属字段保留，用于恢复时精确路由到 delta CF；
- `GDCTFileRefDelta` 中 `cuid_list` 可以直接复用当前 `gdct_cuids` 的序列化内容或其 decode 结果；
- 不建议把全量 GDCT snapshot 周期性写进 MANIFEST；但是 **新 MANIFEST 创建时必须写入当前 live barrier checkpoint**，这与周期性镜像不同，是 MANIFEST rollover 的正确性要求。
- 新 MANIFEST checkpoint 不要求写入 file_ref 全量快照；file_ref 在 recovery 后通过 live SST property sweep 重建。

#### `VersionEdit` 层的改造要求

需要在 `VersionEdit` 中加入：

- 新 tag 定义：
  - `kGDCTBarrierAdd`
  - `kGDCTBarrierErase`
  - `kGDCTFileRefDelta`
- 对应的内存成员：
  - `std::vector<GDCTBarrierManifestRecord> gdct_barrier_adds_`
  - `std::vector<GDCTBarrierManifestRecord> gdct_barrier_erases_`
  - `std::vector<GDCTFileRefManifestRecord> gdct_file_ref_deltas_`
- 对应的接口：
  - `AddGDCTBarrier(...)`
  - `EraseGDCTBarrier(...)`
  - `AddGDCTFileRefDelta(...)`
  - `GetGDCTBarrierAdds()`
  - `GetGDCTBarrierErases()`
  - `GetGDCTFileRefDeltas()`

编码要求：

- 走 `VersionEdit::EncodeTo / DecodeFrom` 的统一格式；
- 每条 GDCT record 都使用 length-delimited / varint 风格编码，便于未来扩展；
- `DebugString / DebugJSON` 必须输出 GDCT 内容，便于 dump manifest 和恢复排障。

#### 原子性边界

最关键的约束是：

**GDCT barrier 的 durable 点，必须和这次版本变更的 durable 点绑定到同一次 `VersionSet::LogAndApply()`。**

对 flush、compaction、barrier erase、file_ref del 这类本身就有 VersionSet 元数据变更或 metadata edit 的路径，也就是说：

- 不能再走“事务 commit 成功 -> 额外写 gdct journal -> 再发内存 barrier”这种两阶段旁路；
- 必须改成：
  - 生成包含 GDCT record 的 `VersionEdit`
  - `LogAndApply()` 写 MANIFEST record
  - `SyncManifest()`
  - 如有 manifest rotate，再切 `CURRENT`
  - 只有这一步成功后，才允许发布/安装对应的内存 GDCT 状态

这样 crash 时只会出现两种合法状态：

1. MANIFEST 里没有该 GDCT record
   - recovery 后没有 barrier / file_ref delta
   - 运行时也不应看到它

2. MANIFEST 里已经有该 GDCT record
   - recovery replay 后恢复出 barrier / file_ref delta
   - 运行时也应具备相同状态

不会再出现“版本变更已 durable 但 GDCT 丢失”或反向分叉。

但 merge txn commit 有一个额外问题：Gaussdb commit 本身主要写 WAL/CSN commit marker，不天然对应 RocksDB VersionSet 版本变更。因此 barrier add 不能简单地放在“commit WAL 已经 durable 之后再补写一条 MANIFEST”的普通后置步骤里。

这里必须二选一：

1. 把 `GDCTBarrierAdd` 纳入 commit 最终发布的同一原子提交协议中，保证 commit marker durable 与 barrier durable 之间没有可恢复的分叉窗口；
2. 如果当前工程无法做到真正同原子提交，那么一旦 commit marker 已经 durable、但 `GDCTBarrierAdd` 写 MANIFEST 失败，必须把 DB 置为不可继续正常服务的 fatal / background error 状态，不能把它当作普通事务 commit 失败并尝试回滚。

原因是：被 GDCT intercept 的 delete tombstone 已经被 suppress。如果 commit 已经对外成立而 barrier 没有 durable，crash 后旧数据会复活。这类状态不能靠返回一个普通 `Status` 修复。

#### 写路径如何挂接到 `LogAndApply()`

当前运行期仍保留三阶段语义：

1. `scan merge` 开始前拿 `scan_min_csn`
2. `InterceptDelete()` 收集 pending merge，`WriteImpl` 返回后回填 `publish_lsn`
3. commit 时把 pending barrier 转成 committed barrier

但第 3 步的 durable 方式要改：

- `HotspotManager` 不再自己写 `gdct.journal`
- 它只负责为某个 `xid` 产出待提交的 `GDCTBarrierAdd` 列表
- 由上层 commit 路径把这些 GDCT records 挂到 commit 的最终发布协议中；如果该路径没有天然 `VersionEdit`，则需要显式定义 metadata `LogAndApply()` 与 commit marker 的失败处理边界

推荐接口：

- `CollectPendingGDCTManifestEdits(xid, publish_csn, VersionEdit* edit)`
  - 从 `pending_merges_[xid]` 读出 `(cuid, scan_min_csn, publish_lsn)`
  - 结合本次 commit 的 `publish_csn`
  - 调 `edit->AddGDCTBarrier(...)`

- `OnGDCTManifestCommitSuccess(xid, publish_csn)`
  - 在 `LogAndApply()` 成功返回后：
    - 将这些 barrier 发布到内存 `GlobalDeleteCountTable`
    - 从 `pending_merges_` 中移除

- `OnGDCTManifestCommitAbort(xid)`
  - 在事务 rollback 或 commit marker 尚未 durable 前的 `LogAndApply()` 失败时：
    - 不发布 barrier
    - 清理或保留 pending 供上层显式回滚

- `OnGDCTManifestCommitFatal(xid, Status s)`
  - 在 commit marker 已 durable、但 GDCT MANIFEST 写入失败时：
    - 不得静默清理 pending
    - 不得继续以“事务已提交但 GDCT 不生效”的状态服务
    - 必须触发 DB 级错误处理，等待人工恢复或后续实现可证明正确的补偿流程

关键点：

- `publish_lsn` 必须在 `WriteImpl` 成功后就稳定下来；
- `publish_csn` 一旦 commit 分配成功，在重试场景下也必须复用同一值；
- 在 MANIFEST durable 之前，pending barrier 绝不能进入 shared committed table。

#### flush / compaction / obsolete 删除与 file_ref delta 的绑定

`file_ref` 的 durable 也要挂入 MANIFEST。

1. flush 输出文件
   - 当 flush 结果安装成功进入 VersionSet 时，
   - 将该 SST 的 `gdct_cuids` 作为 `GDCTFileRefDelta(add)` 写入和这次 flush 相同的 `VersionEdit`

2. compaction 输出文件
   - 当 compaction 输出 SST 安装成功进入 VersionSet 时，
   - 对输出文件写 `GDCTFileRefDelta(add)`

3. obsolete 文件真实删除
   - 不能在 compaction 输入文件退出最新 Version 时就写 `del`
   - 只有在 obsolete SST 真实删掉之后，才生成 `GDCTFileRefDelta(del)`
   - 这一步如果要走 MANIFEST，需要定义一条后台 metadata-apply 路径，把 `del` 写入新 `VersionEdit`
   - 如果 `del` 的 metadata `LogAndApply()` 失败，运行期不能先扣减内存 file_ref；应保留重试任务或等待 recovery 的 live SST sweep 重新校准

这里有一个实现取舍：

- `file_ref add` 很自然地属于 flush/compaction 的 `LogAndApply()`
- `file_ref del` 发生在文件实际删除阶段，不在原始 compaction `LogAndApply()` 之内

因此 `file_ref del` 需要一条独立但仍然是 `VersionSet::LogAndApply()` 的后台 metadata 写入路径。

注意：`file_ref del` 的失败不会影响读正确性，但会影响 barrier GC 进度。如果 SST 已经物理删除、但 `del` record 没有 durable，下一次 recovery 必须通过 live SST sweep 清掉这类 stale file_ref，否则 barrier 可能被永久阻塞。

#### barrier GC 的 durable 方式

barrier prune 不能只删内存，否则 crash 后 recovery replay 还会把旧 barrier 再恢复出来。

因此 prune 流程必须变成：

1. 运行期扫描出符合条件的 barrier：
   - `file_refs.empty()`
   - `min_unflushed_seq > publish_lsn`
2. 为这些 barrier 生成 `GDCTBarrierErase`
3. 把 erase records 作为新的 `VersionEdit` 写入 `LogAndApply()`
4. 只有在 MANIFEST durable 成功后，才从内存 `GlobalDeleteCountTable` 删除对应 barrier

也就是说，barrier GC 自己也要遵守：

- durable first
- memory publish/erase second

#### MANIFEST rollover / checkpoint

只把 GDCT 建模成 append-only 增量 record 还不够。RocksDB 会在 MANIFEST 过大或 descriptor log 不存在时创建新 MANIFEST，新 MANIFEST 写的是当前 VersionSet 状态快照，而不是复制旧 MANIFEST 中的所有历史增量。

因此新 MANIFEST 创建时必须额外写入 GDCT checkpoint：

1. 对每个 live delta CF，枚举当前仍然 committed 且未被 GC 的 barriers。
2. 把这些 barriers 作为 `GDCTBarrierAdd` records 写入新 MANIFEST。
3. 不需要把已经 GC 的 barrier erase 历史写入新 MANIFEST，因为 checkpoint 只表示当前 live 状态。
4. 不需要把 file_ref 全量写入新 MANIFEST；recovery 后通过当前 live SST 的 `gdct_cuids` property 重建 file_ref。

实现上可以在 `VersionSet::WriteCurrentStateToManifest()` 里追加 `WriteCurrentGDCTStateToManifest()`：

- 该逻辑必须和当前 VersionSet snapshot 使用同一个新 MANIFEST writer；
- 写入失败必须导致新 MANIFEST 创建失败；
- checkpoint 写入后，旧 MANIFEST 是否还存在都不影响 GDCT barrier 恢复。

这不是周期性 GDCT snapshot，也不是恢复独立 `state/journal`。它只是 MANIFEST rollover 时必须写入的当前状态 checkpoint，语义类似当前 Delta L0 partition directory snapshot。

#### Recovery / replay 的要求

恢复时，`VersionEditHandler` 必须识别新的 GDCT records。

推荐行为：

- `GDCTBarrierAdd`
  - replay 到 GDCT manifest state，随后装载到运行期 GDCT：
    - `PublishCommittedRecord(cuid, scan_min_csn, publish_csn, publish_lsn)`

- `GDCTBarrierErase`
  - replay 到 GDCT manifest state，随后装载到运行期 GDCT：
    - `EraseCommittedBarrier(cuid, scan_min_csn, publish_csn, publish_lsn)`

- `GDCTFileRefDelta(add)`
  - 对每个 `cuid`：
    - `ApplyFlushChange(key, file_ref)`

- `GDCTFileRefDelta(del)`
  - 对每个 `cuid`：
    - `UntrackFiles(key, {file_id})`

恢复幂等要求：

- 同一条 `GDCTBarrierAdd` 多次 replay，不能导致重复 barrier
- 同一条 `GDCTBarrierErase` 多次 replay，不能导致状态不一致
- `file_ref add/del` 多次 replay，结果必须收敛到同一集合

因此需要保证：

- `barrier identity` 精确匹配
- `file_ref` 使用 set / 去重语义维护
- replay 顺序严格按 MANIFEST 顺序执行

恢复流程需要分成两层：

1. **barrier 恢复**
   - 只信任 MANIFEST replay。
   - replay 的结果应先落在 VersionSet / ColumnFamilyData 可持有的 GDCT manifest state，或者等价的 replay buffer 中。
   - `HotspotManager` 初始化后再从这份 manifest state 构建运行期 `GlobalDeleteCountTable` 镜像。
   - 不能因为 `HotspotManager` 尚未初始化就跳过 GDCT records；否则 DB open 阶段 MANIFEST replay 会丢状态。

2. **file_ref 恢复**
   - MANIFEST replay 中的 `GDCTFileRefDelta` 可以先按顺序应用。
   - 但 recovery 完成前必须以当前 live SST 集合为准重新校准 file_ref：扫描 delta CF live SST 的 `gdct_cuids` user property，清空并重建 `file_refs`。
   - 这个 live-file sweep 是正式恢复步骤，不是调试兜底。
   - live-file sweep 只能修正 file_ref，不能合成、删除或修改 barriers。

legacy SST 的保守规则：

- 如果存在 live delta SST 缺少 `gdct_cuids` property，或者 property decode 失败，则不能把它视作“不包含任何 CUID”。
- 在无法证明所有 live delta SST 都可被解析之前，应设置 `live_file_refs_ready=false` 或等价的阻塞标记，禁止 barrier GC。
- 这会牺牲 GC 进度，但能避免 barrier 被提前 erase 后旧版本复活。

#### Atomic group 的要求

如果一次上层提交会生成多个 `VersionEdit`，则 GDCT records 必须与其所属版本变更处于同一个 atomic group 中。

要求：

- barrier add 不能拆到 group 外
- 与同一 merge 结果相关的 file metadata / version metadata / GDCT metadata 必须一起作为一个原子组 durable

这样 recovery 时：

- 要么整组都可见
- 要么整组都不可见

不会出现部分版本变更可见、GDCT 不可见的分叉状态。

#### 失败语义

必须明确区分两类失败：

1. `WriteImpl` 前后 / pending 阶段失败
   - 只影响 pending barrier
   - 不应产生 committed GDCT

2. `LogAndApply()` 阶段失败
   - barrier add / erase / file_ref delta 都不得发布到内存 committed 状态
   - 如果失败发生在 commit marker durable 之前，事务 commit 可以视为失败并走 abort / retry
   - 如果失败发生在 commit marker durable 之后，不能再把事务当作可回滚失败处理，必须进入 DB 级 fatal / background error，避免继续服务时出现“事务已提交但 GDCT 不 durable”的分叉状态
   - barrier erase / file_ref del 的失败不影响已提交事务的读语义，但必须阻止对应内存 erase/del，并保留重试或等待 recovery live-file sweep 修正

换句话说：

- **committed GDCT = MANIFEST durable GDCT**
- 任何未写入 MANIFEST 的 GDCT 状态都只能是 pending / transient，不得参与 shared committed visibility

#### 当前结论

MANIFEST 持久化是 GDCT 的最终主方案，原因是：

- 它能把 GDCT durable 点和 VersionSet durable 点绑定到同一个 `LogAndApply()`；
- 能天然继承 RocksDB MANIFEST 的 crash recovery 语义；
- 能为 barrier add / erase / file_ref delta 提供统一的一致性边界；
- 能避免当前独立 journal/state 模式下的“事务成功但 GDCT durable 失败”这类中间态。

这部分作为下一步需要详细实现的主设计，当前阶段先完成方案冻结，再进入代码落地。

#### 代码级设计拆解

这一部分直接对应后续代码修改范围，目标是在不改变 GDCT 运行期语义的前提下，把持久化事实来源从独立 `state/journal` 切换到 MANIFEST。

##### 第一组：`VersionEdit` 扩展

文件：

- `db/version_edit.h`
- `db/version_edit.cc`

需要完成：

1. 新增 GDCT manifest record 数据结构
   - `GDCTBarrierManifestRecord`
   - `GDCTFileRefManifestRecord`

2. 新增 tag
   - `kGDCTBarrierAdd`
   - `kGDCTBarrierErase`
   - `kGDCTFileRefDelta`

3. 新增 `VersionEdit` 成员
   - `gdct_barrier_adds_`
   - `gdct_barrier_erases_`
   - `gdct_file_ref_deltas_`

4. 新增接口
   - `AddGDCTBarrier(...)`
   - `EraseGDCTBarrier(...)`
   - `AddGDCTFileRefDelta(...)`
   - `GetGDCTBarrierAdds()`
   - `GetGDCTBarrierErases()`
   - `GetGDCTFileRefDeltas()`

5. 完成编码 / 解码
   - `EncodeTo()`
   - `DecodeFrom()`
   - `DebugString()`
   - `DebugJSON()`

删除清单：

- 当前 `VersionEdit` 不需要再为 GDCT 保留任何独立 state/journal 兼容编码描述；
- 所有 GDCT 持久化元数据都应统一建模成 `VersionEdit` record。

##### 第二组：MANIFEST replay

文件：

- `db/version_edit_handler.h`
- `db/version_edit_handler.cc`
- `db/version_set.h`
- `db/version_set.cc`
- `db/column_family.h`
- `db/column_family.cc`

需要完成：

1. 在 `VersionEditHandler::ApplyVersionEdit()` / `OnNonCfOperation()` 路径里识别 GDCT records
2. 将 replay 结果应用到 VersionSet / ColumnFamilyData 持有的 GDCT manifest state，而不是直接依赖 HotspotManager 已经初始化：
   - barrier add -> `PublishCommittedRecord`
   - barrier erase -> `EraseCommittedBarrier`
   - file_ref add -> `ApplyFlushChange`
   - file_ref del -> `UntrackFiles`

3. 确保 replay 幂等：
   - 相同 barrier 不能重复插入
   - 相同 erase 不能造成状态漂移
   - file_ref add/del 要自然去重
4. HotspotManager 初始化后，从 replay 完成的 GDCT manifest state 构建运行期镜像；不能在 MANIFEST replay 阶段因为 HotspotManager 为空而跳过 GDCT records

删除清单：

- 恢复时不再把 `gdct.state / gdct.journal / gdct.current` 作为正式事实来源；
- `RecoverGDCT()` 这条平行恢复链在 MANIFEST replay 生效后应整体删除。

##### 第三组：MANIFEST rollover checkpoint

文件：

- `db/version_set.cc`
- `db/version_set.h`
- `delta/hotspot_manager.h`
- `delta/hotspot_manager.cc`
- `delta/global_delete_count_table.h`
- `delta/global_delete_count_table.cc`

需要完成：

1. 在新 MANIFEST 创建路径中写入当前 GDCT barrier checkpoint
   - 建议在 `VersionSet::WriteCurrentStateToManifest()` 中增加 `WriteCurrentGDCTStateToManifest()`
   - 对每个 live delta CF 写出当前 committed barriers
   - checkpoint 使用 `GDCTBarrierAdd` record，不需要新增独立 snapshot 文件

2. 提供枚举当前 live barriers 的接口
   - 可以从 VersionSet / ColumnFamilyData 的 GDCT manifest state 枚举
   - 或从 HotspotManager 的运行期镜像枚举，但必须保证 DB open / recovery 阶段也可用

3. 新 MANIFEST checkpoint 不写 file_ref 全量状态
   - recovery 后通过 live SST property sweep 重建 file_ref
   - 如果 live SST property 不完整，则阻塞 barrier GC

4. 如果 GDCT checkpoint 写入失败
   - 新 MANIFEST 创建失败
   - 不能切 `CURRENT`
   - 不能继续认为 descriptor log rollover 成功

##### 第四组：HotspotManager 的持久化职责收缩

文件：

- `delta/hotspot_manager.h`
- `delta/hotspot_manager.cc`

需要完成：

1. 保留运行期职责：
   - `InterceptDelete()`
   - `UpdatePendingMergePublishLSN()`
   - `ShouldHideForRead()`
   - `ShouldDropDuringCompaction()`
   - `ApplyNewSSTToGDCT()` / `RemoveSSTFromGDCT()` 的运行期内存更新
   - `PruneObsoleteBarriersIfNeeded()` 的运行期扫描

2. 删除独立持久化职责：
   - `PersistBarrier()`
   - `InitPersistence()`
   - `StartSnapshotWorker()`
   - `StopSnapshotWorker()`
   - `SnapshotWorkerMain()`
   - `ScheduleStateSnapshot()`
   - `MaybeScheduleStateSnapshot()`
   - `RotateStateSnapshot()`
   - `AppendJournalRecord()`
   - `AppendJournalRecords()`
   - `SyncJournal()`
   - `RecoverGDCT()`
   - `RecoverFromCurrentStateAndJournal()`
   - `RecoverJournalFile()`
   - `WriteStateSnapshot()`
   - `WriteCurrentSequence()`
   - `ReopenJournalWriter()`
   - `ShouldRotateStateSnapshot()`

3. 改成 manifest-oriented 接口
   - `CollectPendingGDCTManifestEdits(xid, publish_csn, VersionEdit*)`
   - `ApplyGDCTManifestCommitSuccess(...)`
   - `ApplyGDCTManifestEraseSuccess(...)`
   - `LoadGDCTManifestState(...)` 或等价接口，用于从 VersionSet / ColumnFamilyData 的 replay state 初始化运行期镜像
   - `RebuildLiveFileRefsFromSSTProperties(...)`，作为 recovery 正式步骤重建 file_ref
   - `ExportCommittedBarriersForManifestCheckpoint(...)`，供新 MANIFEST 创建时写 barrier checkpoint

删除清单：

- `journal_writer_`
- `journal_sequence_`
- `journal_record_count_`
- `journal_bytes_`
- `snapshot_worker_`
- `snapshot_mutex_`
- `snapshot_cv_`
- `snapshot_requested_`
- `snapshot_worker_shutdown_`
- `last_snapshot_micros_`
- 所有 `gdct.current / gdct.state.* / gdct.journal.*` 路径与 magic 常量

##### 第五组：merge commit 接线

文件：

- `utilities/transactions/gaussdb/gaussdb_txn.cc`
- `utilities/transactions/gaussdb/gaussdb_txn_db.cc`
- 以及实际触发 `VersionSet::LogAndApply()` 的 commit 路径

需要完成：

1. 在 commit 最终发布协议中挂入 pending barriers
   - 如果该路径有对应 `VersionEdit`，把 `GDCTBarrierAdd` 挂进去
   - 如果该路径没有天然 `VersionEdit`，必须定义 metadata `LogAndApply()` 与 commit marker 的严格失败边界
2. 确保同一次事务的版本变更和 GDCT barrier 位于同一 atomic group；如果无法做到，与 commit marker durable 之间不能留下可恢复的静默分叉窗口
3. 只有 `LogAndApply()` 成功后，才把 barrier 发布到 shared committed GDCT
4. 若 `LogAndApply()` 失败：
   - commit marker 尚未 durable：barrier 不发布，pending 走 abort / retry 路径
   - commit marker 已 durable：不能当普通事务失败处理，必须进入 DB 级 fatal / background error，防止 suppress tombstone 后没有 durable barrier

删除清单：

- `OnCUCommit()` 内部直接写 journal 再发内存 barrier 的旧逻辑

##### 第六组：flush / compaction / obsolete delete 的 file_ref durable

文件：

- `db/flush_job.cc`
- `db/compaction/compaction_job.cc`
- `db/db_impl/db_impl_files.cc`
- `db/db_impl/db_impl.cc`
- `db/db_impl/db_impl_compaction_flush.cc`

需要完成：

1. flush 输出文件安装成功时：
   - 把 `GDCTFileRefDelta(add)` 挂到 flush 对应的 `VersionEdit`

2. compaction 输出文件安装成功时：
   - 把 `GDCTFileRefDelta(add)` 挂到 compaction 对应的 `VersionEdit`

3. obsolete 文件真实删除后：
   - 生成 `GDCTFileRefDelta(del)`
   - 走一条新的 metadata `LogAndApply()` 路径 durable
   - durable 失败时不能先从内存扣减，必须保留重试任务或等待 recovery live-file sweep 修正

4. 运行期仍保持：
   - `file_ref +1` 在输出文件安装后进入内存
   - `file_ref -1` 在真实删除成功且 del record durable 成功后进入内存

删除清单：

- `ApplyNewSSTToGDCT()` / `RemoveSSTFromGDCT()` 内部直接追加 journal 的逻辑

##### 第七组：barrier GC durable

文件：

- `delta/hotspot_manager.cc`
- `delta/global_delete_count_table.cc`

需要完成：

1. 运行期扫描出可删 barrier
   - `file_refs.empty()`
   - `min_unflushed_seq > publish_lsn`

2. 把这些 barrier 生成为 `GDCTBarrierErase`
3. 调新的 metadata `LogAndApply()` durable
4. 仅在 durable 成功后从内存删除 barrier

删除清单：

- 当前 prune 后直接写 journal 的逻辑

##### 第八组：恢复与兜底策略

文件：

- `delta/hotspot_manager.cc`
- `db/version_edit_handler.cc`

需要完成：

1. recovery 默认只用 MANIFEST replay 恢复 barrier 历史
2. replay 结果必须先进入 VersionSet / ColumnFamilyData 可持有的 GDCT manifest state，HotspotManager 创建后再加载为运行期镜像
3. `RecoverLiveFileRefs()` 或等价 live SST sweep 必须升级为正式恢复步骤：
   - 扫描当前 live delta SST 的 `gdct_cuids` property
   - 清空并重建所有 file_ref
   - 只修正 file_ref，不修改 barrier add/erase 历史
4. 如果发现 live delta SST 缺少 `gdct_cuids` property 或 decode 失败：
   - 标记 file_ref 恢复不完整
   - 禁止 barrier GC
   - 等待迁移 / compaction 重写 / 人工确认后再打开 GC

最终删除清单：

- `gdct.current`
- `gdct.state.<N>`
- `gdct.journal.<N>`
- 依赖这些文件的全部恢复、轮转、后台快照线程代码

##### 实施顺序

推荐实现顺序：

1. `VersionEdit` / `VersionEditHandler` 扩展，并让 replay 结果进入 VersionSet / ColumnFamilyData 可持有的 GDCT manifest state
2. 实现新 MANIFEST 创建时的 GDCT barrier checkpoint，保证 MANIFEST rollover 不丢状态
3. barrier add 挂接 commit 的最终发布协议，并明确 commit marker durable 后 MANIFEST 失败的 fatal 语义
4. file_ref add 挂接 flush / compaction 的 `LogAndApply()`
5. barrier erase 挂接 metadata `LogAndApply()`
6. file_ref del 挂接 obsolete delete 后的 metadata `LogAndApply()`，并实现失败重试或 recovery sweep 兜底
7. recovery 全量切到 MANIFEST barrier replay + live SST file_ref sweep
8. 删除 legacy `state + journal` 代码

#### GDCT 的生命周期与 SST 引用计数

file_ref 这一层在当前轮仍然保留，职责收敛为：

- 跟踪哪些 SST 仍然含有该 CUID 的数据；
- 给 barrier 生命周期提供一个保守的“还不能删 entry”信号。

这里必须强调：

- `publish_lsn < oldest_sequence_number` 只能说明“如果 compaction 现在遇到这条旧记录，就已经可以把它 drop 掉”。
- 但它不能说明“所有被该 barrier 覆盖的旧记录都已经从所有 SST 中物理消失”。
- 如果不维护 `file_ref`，并且仅凭 `publish_lsn` 提前删除 barrier/entry，那么仍然留在某些旧 SST 里的旧版本后续可能重新被 reader 读到，产生数据复活。
- 因此当前轮不能直接删除 `file_ref`，也不能完全不维护它；它虽然不再参与读可见性和 compaction drop 判断本身，但仍然是 barrier GC 的保守正确性依赖。
- barrier GC 仍需要与 `file_ref` 配合：先让 compaction 按 `publish_lsn + scan_min_csn` 逐步删除旧 row；只有当这些旧数据承载所在的 SST 也已经被完全消耗、对应 `file_ref` 清空后，才允许删除 barrier 元数据本身。

关于 `file_ref` 的减法时机，需要采用更保守的定义：

- `file_ref +1` 可以在 flush / compaction 输出文件安装成功时进行，因为新 SST 一旦进入 VersionSet，就已经可能被后续读路径使用。
- `file_ref -1` 不能简单地在 compaction 安装成功、输入文件退出当前 Version 时立即进行。
- 原因是：即便一个输入 SST 已经不在最新 Version 中，它仍可能被旧的 SuperVersion / iterator / snapshot 间接持有，在真正进入 obsolete file 删除阶段之前，仍然可能被访问。
- 因此更保守且正确的语义应当是：只有当该 SST 进入 RocksDB 的 obsolete-file 删除阶段、确认不再被任何旧 Version / iterator 使用时，才允许执行对应的 `file_ref -1`。
- 在没有 reader-watermark 语义的前提下，这个“延迟到实际 obsolete file 删除时再减”的规则，是 `file_ref` 能够继续承担 barrier GC 保守正确性信号的关键。

需要特别修正的一点：

- 项目中不存在可靠的 `oldest_active_reader_snap_csn` 语义，因此 barrier GC 不能建立在“最老活跃 reader CSN”之上。
- 当前代码中凡是依赖 reader watermark 的旧接口、旧参数，都应视为过时残留，最终都需要删除。
- 在没有 reader-watermark 语义的前提下，barrier GC 必须走保守路线，不能为了早删 barrier 引入一个并不存在的逻辑时间水位。

#### 当前 barrier GC 的最终保守规则

当前轮 barrier GC 的保守目标是：**宁可晚删 barrier，也不能因为 barrier 提前删除导致旧版本复活。**

对某个 committed barrier，只有在下面条件都满足时，才允许把 barrier metadata 从 GDCT 中 prune 掉：

1. `file_refs.empty()`
   - 表示与该 CUID 相关、且仍可能承载旧版本数据的 SST，已经全部走到了真正的 obsolete file 删除阶段并完成 `file_ref -1`。
   - 只要还有任何一个 `file_ref` 存在，就不能删除 barrier。

2. `min_unflushed_seq > publish_lsn`
   - 表示 delta CF 当前 mutable / immutable memtable 中，已经不存在 sequence 小于等于该 barrier `publish_lsn` 的未落盘数据。
   - 也就是说，内存态里不会再有依赖这个 barrier 生命周期的数据。

这两个条件都满足后，当前轮就可以安全地删除 barrier metadata，而不再依赖 reader watermark。

#### `GetOldestSequenceNumber()` 的语义与它在 GC 中的作用

`GetOldestSequenceNumber()` 的语义需要和 reader CSN 明确区分：

- 它不是 reader snapshot CSN，也不是某种“最老活跃 reader 的逻辑时间”。
- 在当前 GaussDB 封装下，它是通过“最老活跃事务的 XID -> 最老仍需保留的 LSN”映射得到的物理 sequence 水位。
- 这个值描述的是：**系统中还有没有事务可能需要看到某个更老的 RocksDB sequence。**

因此，`GetOldestSequenceNumber()` 适合用于 **row 的 compaction drop 判断**：

- 若 `oldest_sequence_number > publish_lsn`，说明这次 merge 对应的逻辑 delete 已经越过物理可回收水位；
- 对满足 `row_csn < scan_min_csn` 的旧 row，未来 compaction 在遇到它时就可以安全 drop。

但是，`GetOldestSequenceNumber()` **不能单独决定 barrier metadata 何时删除**，原因是：

- 它只能说明“这些旧 row 如果现在被 compaction 遇到，就可以删除”；
- 不能说明“这些旧 row 已经从所有 SST 中消失”；
- 也不能替代 `file_ref` 去证明某个老 SST 已经不再被旧 Version / iterator 使用。

所以当前轮设计中：

- `GetOldestSequenceNumber()` 负责 **row 级 compaction drop 的物理水位判断**；
- `file_ref + min_unflushed_seq` 负责 **barrier metadata 的保守 GC 判断**。

如果后续希望在 barrier GC 中把 `GetOldestSequenceNumber()` 作为额外条件，也只能把它当成一个更保守的附加条件，例如要求 `oldest_sequence_number > publish_lsn` 后才尝试 prune；但这不是 barrier GC 正确性的核心依赖。

因此当前轮的生命周期目标改为：

- 读路径隐藏语义由 `scan_min_csn + publish_csn` 决定；
- compaction 物理删除的根水位由 `publish_lsn + oldest_sequence_number` 决定；
- barrier metadata GC 由 `file_ref 清空 + min_unflushed_seq > publish_lsn` 决定；
- file_ref 作为 barrier GC 的关键保守信号保留，不能删除。

一些修改要求：
（1）禁止 delta 表的 compaction 退化成 trivial move + 禁止设置 bottomost zero seq


### 设计二：GDCT 的分层缓存
【base版本】引入基于 LRU 淘汰的双层缓存架构。LRU 内存缓存 + EVS
1. L1 内存层 (Hot Layer):
  - 使用高性能的并发 LRU Cache (例如 Sharded LRU)。
  - 仅保留最近最常访问的（如最新入库、频繁查询、刚刚执行过 Delete）的 CUid 的 GDCT 记录。
  - 内存占用可以设定硬性上限
2. L2 持久化层 (Cold Layer on EVS):
  - 利用另一个轻量级的本地 KV 引擎，全量 GDCT 数据落盘存储在 EVS 
3. 淘汰与换页逻辑 (Page Out / Page In):
  - Delete 写入： 直接写入 L1 (并标记为 Dirty)，后台异步刷入 L2，或者同步双写保证持久性。
  - 读取 Miss： 当 Read 或 Compaction 需要查询某个 cuid 的状态但在 L1 没找到时，向 L2 发起查询，获取后加载到 L1，并可能挤出其他冷元数据。
  - 优化 Compaction 的 IO 惩罚： Compaction 是一次性扫过大量 Key。如果每一个冷门 Key 都触发 L1 miss 并去 L2 查盘，会极大拖慢 Compaction 速度。优化： 在 Compaction 准备阶段，通过即将合并的 SST 文件的元数据，prefetch 涉及的 cuid 的 GDCT 信息到 L1 中

### 设计三：Delta L0 分区（DeltaL0Partition）

#### 背景与动机

Delta 表一个 RocksDB 实例下存在约一万张表（tableid），一个 SST 文件中可能混合 1000 个 tableid 的数据。原生 RocksDB L0 层的所有文件在 Get/Scan 时都需要逐一检查，导致点查和范围扫描性能随 L0 文件数增长而线性退化。

分区机制的目标是：在 flush 阶段按 tableid 范围将 memtable 数据拆分到多个 SST 文件，使得读路径可以根据目标 tableid 跳过不相关的 L0 文件，减少无效 I/O。

#### Delta Binary Key 格式

```text
dbid[4B] relid[4B] cuid[8B] offset[4B] udseq[8B]  = 28 字节，大端序
```

分区逻辑使用 `relid`（即 tableid）作为分区键。

#### 核心数据结构

```text
DeltaL0Partition {
  partition_id:       uint64    // 分区唯一标识
  generation:         uint64    // 拆分代数，每次 split 递增
  tableid_begin:      uint64    // 分区覆盖的 tableid 下界（含）
  tableid_end:        uint64    // 分区覆盖的 tableid 上界（含）
  observed_tableids:  set<uint64>  // 已观察到的 tableid 集合
}

DeltaL0PartitionDirectory {
  partitions_:        vector<DeltaL0Partition>  // 按 tableid_end 递增排列
  next_partition_id_: uint64
  split_count_:       uint64
}

DeltaL0FileMeta (嵌入 FileMetaData) {
  valid:                bool
  tableid_min:          uint64
  tableid_max:          uint64
  partition_id:         uint64
  partition_generation: uint64
}
```

#### 分区目录管理

- 初始状态为单一分区覆盖整个 tableid 空间 `[0, UINT64_MAX]`。
- 每次 flush 时，通过 `Observe(tableid)` 记录访问到的 tableid。
- 当某个分区的 `observed_tableids.size() > kTargetTablesPerPartition * kSplitFactor`（即 > 64）且 `>= kMinTablesToSplit`（16）时，按中位数拆分为左右两个子分区。
- 最多允许 256 个分区（`kMaxPartitionCount`）。
- 支持 `EncodeSnapshot()` / `RestoreFromSnapshot()` 持久化，以及 `RestoreFromL0Files()` 从现有 L0 文件元信息兜底恢复。

#### Flush 分区输出

实现为 `DeltaPartitionedFlushIterator`，包装原始 memtable iterator：

1. `SeekToFirst()` 定位到第一条 key，根据 tableid 查找所属 partition。
2. `Next()` 在当前 partition 范围内推进；遇到跨 partition 的 key 时 `Valid()` 变为 false。
3. 外层 flush 循环为每个 partition 段调用 `BuildTable` 生成独立 SST。
4. 每个输出 SST 的 `FileMetaData::delta_l0_meta` 记录 `partition_id` 和 `partition_generation`。
5. `HasPendingData()` 判断是否还有后续 partition 需要处理。

触发条件：Delta CF + 存在 partition directory + 无 range deletion 时走分区路径；否则走普通单文件 flush。

#### 读路径剪枝

- **Get 路径**：根据目标 key 的 tableid，调用 `DeltaL0FileMayContainTableId(file_meta, tableid)` 跳过 `tableid_min > tableid || tableid_max < tableid` 的 L0 文件。
- **Scan 路径**：根据 scan 范围的 tableid_min/tableid_max，调用 `DeltaL0FileMayOverlapTableIdRange()` 跳过不重叠的文件。
- 对缺少有效 `delta_l0_meta` 的旧文件采取保守策略，不剪枝。
- 剪枝效果通过 `DeltaL0ReadPruneCounters` 原子计数器观测。

#### 与 GDCT 的协同

分区机制与 GDCT 共享 key 解析逻辑（`TryParseDeltaBinaryKeyPrefix`）。分区只影响 flush 输出粒度和读路径文件选择，不改变 GDCT 的逻辑删除语义。每个分区输出的 SST 仍然通过 `DeltaCUIDCollector` 收集 cuid 信息并注册到 GDCT file_refs。

# Delta CU 生命周期性能实现设计

更新日期：2026-10-31。

本文记录当前源码已实现的 Delta CU 写入、消费、内存回收、SST 和 compaction 路径。性能指标以实际处理和写入的 key、consume offset、data block、文件字节及后台工作量为主；固定 memtable 容量与现有运行参数保持不变。

## 1. 正确性边界

Delta 快路径只使用实际观测到的 CU、offset、event、internal sequence、consume span、CSN、oldest-LSN 和 SST 文件边界。事务边界、WAL 持久化、sequence/CSN 分配、snapshot 可见性、prepare/abort、恢复及错误传播仍由原有事务和 RocksDB 生命周期管理。

Delta memtable、flush、MemPurge 和 compaction 均保留精确用户 key 历史。CU 范围只用于文件 overlap 证明，不能代替 event、offset 或事务状态。任何需要回收的 Value 都必须被更晚的精确 consume span 覆盖，且事务状态与所有相关 snapshot 允许回收。

## 2. Delta memtable

`DeltaCuMemTableFactory` 以 16B CU 前缀定位 CU，以 32-bit offset 窗口组织普通 data key。小集合使用 inline entries；较大或复杂的集合使用按 offset page 组织的数据结构。原始 key/value 只存一份。

Delete 进入 CU consume index，按 CU、event、sequence 和 offset 保存。相同 sequence 的连续 offset 合并为 span，存在空洞或 sequence/event 变化时保留独立区间。`CuBatchContext` 在一个 WriteBatch 内复用当前 CU writer、页、inline 计数、consume root 和 pending span；发布仍使用原子 root 与原事务边界。

RAM consume index 支持单 key 历史、latest consume sequence、exact coverage 和有序 span 枚举。普通 Get、Iterator 和 AllVersions 仍按真实 sequence 与事务状态合并 data 与 consume 历史。

## 3. Flush 与 SST

Delta direct-consume flush 将 data stream 与 consume spans 分别写入 SST data blocks 和 paged consume blocks。consume page 保存 CU/event/offset/sequence 范围、page fence、逻辑条目数和 coverage hint；SST reader 使用 CU block group、data anchor、consume page fence 和有界 page cursor 定位。

Flush-local `DeltaMemtableReclaimFilter` 接收本次 flush 的 consume spans。对每个 28B Delta key，它按精确 CU/event/offset 匹配，只移除 sequence 更旧且终态已提交的 `kTypeValue`。原生 snapshot、CSN 稳定状态、merge operand 和 key 类型均参与准入判断。被移除的 Value 在 CompactionIterator 进入版本处理前过滤；consume spans 仍完整写入 SST，因此逻辑删除历史、footer boundary 和 WAL/sequence 均保持一致。

`DeltaCuRepTest.FlushReclaimsCoveredValuesBeforeSstMaterialization` 在同一 mutable memtable 写入 512 个 Put 后逐 key Delete。测试确认 512 个 Value 在版本处理前过滤，输出 SST 的 data block 数为 0，`num_entries == num_deletions == 512`，Get、checksum 和 reopen 均正确。

## 4. Compaction 与版本历史

Delta compaction 对 exact consume page 使用 CU/event/offset/sequence span、stable terminal CSN、pinned oldest-LSN snapshot、active range tombstone 和 comparator 证明。满足完整 coverage 时，CompactionIterator 在页首安装一次 span seek，跳过对应旧 point versions；builder 将原 consume span 完整写入输出 SST，并保持正确的 key boundary。

`AllVersionsIteratorForDelta` 根据真实有序 internal-key 历史解析 CSN、排除 aborted 版本，并将每个 Put 关联到真实后继的非-aborted Delete。iterator-local version span 和最近 Delete 状态复用只限于当前 iterator；消费 sequence 不直接替代 xmin/xmax。

Delta SST data/consume merging iterator 在同 CU、同 page fence、前向连续访问时复用现有 CU 范围、data anchor 和 consume-page cursor。`CompactionMergingIterator` 与普通 merging iterator 根据 consume source 的 inclusive sequence 上界停止不必要的 source 查询。

## 5. oldest-LSN 驱动的 RAM 回收

Delta cleanup 发布后，oldest-LSN、native snapshot、reader lease 和 memtable ID 生命周期决定可回收范围。`MaybeReclaimDeltaMemory` 通过 Delta reclaim flush 请求触发 MemPurge；在较早 immutable memtable 已被选中、SST overlap 证明成立且无范围墓碑时，CompactionIterator 在内存重建期间删除已经不可见的版本和 deletion marker，新 memtable 只接收仍需保留的记录。

MemPurge 对输入 point-key 范围检查已有 SST 文件边界；bytewise Delta key 可进一步按实际存在的 16B CU 前缀检查。确认相关 CU 没有旧 SST 数据后，`SetNoOlderDataForReclaim` 允许 CompactionIterator 按 snapshot 与事务状态移除不再需要的删除标记和旧版本。发现旧 SST overlap 时，cleanup 通过正常 flush 发布 consume coverage，后续 compaction 按相同生命周期事实回收旧文件内容。

既有生命周期测试覆盖 native snapshot、prepared/abort、savepoint、checkpoint/reopen、reader lease、WAL 恢复和并发 cleanup。

## 6. 验收结果

- `DeltaLifecycleTest.*`：55/55 既有用例。
- `delta_cu_rep_test`：47/47。
- `merger_test`：8/8。
- WritePrepared compaction 过滤：39/39。
- 60,000 行 Delta path benchmark：`data_errors=0`。
- `git diff --check`：通过。

`FlushReclaimsCoveredValuesBeforeSstMaterialization` 直接检查过滤数量和 SST properties。固定 6000 万行四对 candidate/control 总用时均值为 147.266/158.129s，主阶段为 144.550/155.847s，进程 CPU 为 400.99/391.54s，均 `data_errors=0`。该负载中 Put 与 Delete 通常处于不同 memtable 输入集合，不能据此推算 flush-local filter 的覆盖命中数。

## 7. Memtable 优化方案：flush 前按 exact consume span 剔除旧 Value

当前实现使用 Delta memtable 中的精确 consume span，在 SST materialization 前过滤本次 flush 输入中已被更晚 Delete 覆盖的普通 data key。优化不改变 memtable 大小、事务/WAL 边界或后台参数。

处理顺序：

1. 仅对具备 authoritative consume spans 的 Delta direct-consume flush 建立本次 `BuildTable()` 专用过滤器。
2. 按 CU、event、offset 和 sequence 匹配旧 `kTypeValue`；原生 snapshot、stable terminal CSN 和旧记录状态均允许回收时，在 CompactionIterator 的版本处理前跳过该值。
3. consume spans、deletion 逻辑计数和 footer boundary 仍完整写入 SST，保证读取、snapshot 与恢复语义；被覆盖 Value 不进入 data blocks 或后续 compaction 输入。

这条路径减少同一 flush 输入集合中进入 SST data stream 的 key 数。512 行 Put→Delete 测试确认 512 个 data key 均未 materialize，consume deletion span 仍覆盖 512 个 offset。

## Delta 开关

`DBOptions::enable_delta_cf_acceleration` 为 Delta CF 的总开关，默认 `true`。开启时启用 Delta 生命周期、flush/compaction 和事务批次相关优化；关闭时使用普通 SkipList 和普通生命周期。`DBOptions::delta_cf_use_cu_memtable` 默认 `true`，仅在总开关开启时生效，为 `false` 时使用 SkipList。CU memtable 要求 Bytewise comparator 和固定 28 字节 Delta key。

SST 本地/远端分层依赖显式配置的分层文件系统；没有启用分层时，Delta SST 使用原文件系统。数据库运行及重启必须使用相同的总开关配置，不提供两种模式之间的迁移或兼容保证。

# Index / CUDesc 高频路径优化设计

日期：2026-11-01。源码基线：`9c832cad572022a7e603cb910dd8bfc702349021`。

状态：按用户后续要求收敛并扩展为 **cudesc bytewise 专属的读、写、范围优化**，实现与验收已完成。已确认 cudesc 使用 BytewiseComparator，不能带入 index 的 KVPack 字段/排序假设。本轮正确性及恢复通过后保留全部优化，不再因收益不明显撤回；性能成本仍完整报告。此前第 11 节是上一轮的历史结论，不代表本轮最终实现，最新实现及结果见第 12 节和[本轮验收报告](cudesc_bytewise_acceleration_results_20261101.md)。

## 1. 目标、范围与取舍

目标是降低 GaussDB 通过现有接口访问 index、cudesc 事务 CF 的端到端成本，重点覆盖批量入库中的唯一性检查、普通点读、写入事务缓冲及事务状态更新。只能修改本 RocksDB 仓库；`../gaussdb-read-reference/access` 仅用于确认调用契约，不能修改。

性能优先，但不能改变结果、事务可见性、唯一性、持久化或错误语义。优先删除已确认的重复工作，其次复用本仓库已有的优化实现。每项独立实现、归因和撤回，不为组合方案增加新框架。

`tpcc_lsm_upper_workload.txt` 只作为参考样本。方案不依赖订单号递增、主键无冲突、固定批量、固定列数或固定 SQL 比例；也不要求上层改为 MultiGet、增加批量接口或改变调用顺序。

本轮选定四组方案：

| 顺序 | 方案 | 主要覆盖 | 预期消除的工作 | 实现难度 |
|---|---|---|---|---|
| A0 | 全版本 Seek 下界复用原生 LookupKey | index/cudesc 唯一性检查 | 临时 string 拼接与短键堆分配 | 很低 |
| A1 | cudesc 全版本构造复用轻量实现 | 新增 cudesc 的唯一性检查 | 无效 oldest-LSN 获取、DB mutex 获取 SuperVersion、子项扩容 | 低 |
| A2 | cudesc 全版本遍历与有界 Seek 复用已有实现 | 唯一性检查、历史版本、短范围 | 重复 key 复制和比较、可证明无结果的文件打开 | 低至中，分项落地 |
| B | cudesc 点读复用 WBWI 轻量查找 | Get，已有 MultiGet 调用 | 空批查找、iterator 堆分配、批内折返查找和重复 entry 解码 | 低 |
| C | GaussDB 小写批次计数去分配 | index/cudesc 引发的缓冲写入 | 小批次的 map/set 节点分配 | 低 |
| D | 稀疏 sequence spans 直接按 CSNLOG 页更新 | prepare、commit、rollback | sequence 数组展开、扩容和再次遍历 | 中，限一个页游标算法 |

A0、A1、B、C 为第一批实施项；A2 拆开验证；D 为独立第二批。这里的价值排序来自调用结构，不是已取得的性能结论。若 D 的实际展开成本很小，停止实施，不升级为新的事务状态系统。

## 2. 从上层调用看成本如何被放大

### 2.1 批量入库不等于一次 RocksDB 批量写

直接列存路径中，`CStoreInsert::BatchInsertCommon` 先形成 CU，保存 CU/CUDesc，再调用 `InsertIdxForBulkload`。索引经过 `InsertIdxTableIfNeed`、`InsertNonConflictIdxes`，最终在 `InsertNotPsortIdx` 中逐行调用 `index_insert`，进入 `clsminsert`。

Delta 路径中，`HtapInsert::InsertBatch4Opt` 调用 `InsertMultiOprToHstoreOpt4LSM`。后者连续执行多次 `TxnPut`，只在最后一条显式要求将缓冲写入 DB；事务缓冲阈值仍可能导致中间写入。索引在外部维护，后续 Delta merge 再形成 CU、写 cudesc 和清理 Delta。因此，不能把所有入库请求都解释成先写完整列存 CU，也不能把 SQL 批次大小当成 RocksDB WriteBatch 大小。

关键调用如下：

```text
唯一索引项（每条）
  clsminsert -> LSMInsertCommon -> TxnPutIfUnique
    LockForPK
    GetAllVersionsForDelta -> 构造内部迭代器 -> SeekToFirst
    CheckUniqueKey；遇到未结束事务则解锁、等待、重新查询
    PutUnlock -> FlushWriteBufferToDB
    解锁

新增 cudesc（每个有效列的 CUDesc，以及虚拟列等描述记录）
  SaveCUDesc / SaveVCCUDesc -> InsertVCUCudesc
    ClsmCudescInsert(checkUnique=true) -> 同一套 TxnPutIfUnique

普通 cudesc 点读
  CUDescKVScan / ClsmCudescGet -> KVStoreScan -> KVStore::TxnGet
    GaussdbTxn::Get -> WBWI 查找 -> DBImpl::GetImpl

事务缓冲写入
  FlushWriteBufferToDB -> FlushWriteBatchToDBInternal
    实际批次重复 key 计数 -> 事务标记 -> WriteImpl
    原有日志、CSNLOG、memtable、sequence 发布 -> 批次重置
```

`FlushWriteBufferToDB` 不是 SST flush，也不是事务提交，不代表每次都进行独立 fsync。同 bucket 的 index、Delta、cudesc 复用同一个 RocksDB Transaction，所以一次缓冲写入还可能写出此前积累的其他 CF 数据。不能把它强行改成单 CF 写入，也不能假设每次只有一个 Put。

忽略重试时，N 行、U 个需检查唯一性的索引会产生约 `N × U` 次索引唯一性查询。新增 CUDesc 的工作量更接近 CU 数乘有效列数，再加虚拟列等记录。两者共享“全版本检查 + 写入”的固定成本，但数据量和放大因素不同。生产表的行宽、列数、版本深度和索引数量必须分别测量。

### 2.2 数据特征应如何参与设计

| CF | 已确认的特征 | 可采用的优化 | 不能据此推断的结论 |
|---|---|---|---|
| index | 关系元信息前缀 + KVPack 索引列；value 首部为 TID，可能带恢复信息；使用上层 Comparator | 已完成字节相等证明的复用、轻量构造、实际查询上下界裁剪 | payload 总能按 memcmp 排序；value 总是固定短长度；查询总是完整 key |
| cudesc | 逻辑 key 为关系元信息 + colid + cuid；value 为序列化描述元组；同 key 可覆盖更新 | 复用点读实现、同 key 历史遍历减少复制、有界列/CU 范围定位 | 所有版本只有一条；value 很小；CUID 可绕过唯一性检查；删除位图可以无条件合并 |

参考接入层只显式为 index 安装 `KeyComparator`，cudesc 在所见默认路径使用默认比较器；实施必须以实际 CF 的 Comparator 为准。缺失的编码头文件不能作为固定 key 长度、字段偏移或 CUID 位布局的依据。

唯一性检查要返回原有全版本入口选择的第一条有效 `VersionEntry` 及 xmin/xmax，不能用普通快照 Get 或“最新 Put 存在”替代。其范围由上层编码器传入，不能把 successor 上界简单解释成 key 的字节加一。

### 2.3 源码依据

| 事实 | 主要源码与入口 |
|---|---|
| 列存批次形成 CU 后逐行维护索引 | [cstore_insert.cpp](../../gaussdb-read-reference/access/cstore/cstore_insert.cpp)：`BatchInsertCommon`；[cstore_insert_func.cpp](../../gaussdb-read-reference/access/cstore/cstore_insert_func.cpp)：`InsertIdxTableIfNeed`；[cstore_insert_delta.cpp](../../gaussdb-read-reference/access/cstore/cstore_insert_delta.cpp)：`InsertNotPsortIdx` |
| Delta 多条 Put 与末条缓冲写入 | [cstore_htap_am.cpp](../../gaussdb-read-reference/access/cstore/cstore_htap_am.cpp)：`InsertBatch4Opt`；[clsmdelta.cpp](../../gaussdb-read-reference/access/clsm/clsmdelta.cpp)：`InsertMultiOprToHstoreOpt4LSM` |
| index 逐条编码、唯一性检查 | [clsm.cpp](../../gaussdb-read-reference/access/clsm/clsm.cpp)：`clsminsert`、`LSMInsertCommon` |
| cudesc 新增与覆盖 | [clsmcudesc.cpp](../../gaussdb-read-reference/access/clsm/clsmcudesc.cpp)：`ClsmCudescInsert`；[cstore_am.cpp](../../gaussdb-read-reference/access/cstore/cstore_am.cpp)：`SaveCUDesc`、`InsertVCUCudesc` |
| 主键锁、查询、立即写入及等待重查 | [kv_handle.cpp](../../gaussdb-read-reference/access/kvstore/kv_handle.cpp)：`TxnPutIfUnique`、`CheckUniqueKey` |
| 事务对象按 DB 复用；写入与缓冲写入分离 | 同上：`InitAndGetTransaction`；[kv_store.cpp](../../gaussdb-read-reference/access/kvstore/kv_store.cpp)：`TxnPut`、`TxnFlushBufferToDB` |
| CF Comparator 与 key 比较 | [kv_dbmgr.cpp](../../gaussdb-read-reference/access/kvstore/kv_dbmgr.cpp)：`GetColumnFamilies`；[kvcomparator.cpp](../../gaussdb-read-reference/access/rocksdb/kvpack/kvcomparator.cpp)：`KeyComparator::Compare` |

参考树不是完整可构建的 GaussDB；上述证据证明调用结构，不能代替真实集成运行结果。

## 3. 已有优化与本轮增量

当前 index 已有 SST 点读块目录、DATA 点读延迟重建、WBWI 点读优化、全版本构造优化、部分有界 Seek 优化和全部 L0 文件不重叠时的串接。这些均不是本轮新增方案。

cudesc 的事务 Get 仍走通用 WBWI 查找，`GetAllVersionsForDelta` 仍选择 `AllVersionsIteratorForDelta`；多处构造和有界定位优化仍限定 CF 名称 `index`。两类 CF 的全版本 Seek 还共同存在临时 string 构造。本轮增量是删除这类临时工作、选择性复用已有实现，并减少小批次写入与事务状态更新的中间工作。

主要引擎源码：

- [全版本遍历](../utilities/transactions/gaussdb/utils/all_versions_iterator_impl.cc)、[全版本类定义](../utilities/transactions/gaussdb/utils/all_versions_iterator_impl.h)。
- [事务 Get / MultiGet / 缓冲写入](../utilities/transactions/gaussdb/gaussdb_txn.cc)、[全版本入口与 CSNLOG 更新](../utilities/transactions/gaussdb/gaussdb_txn_db.cc)。
- [内部迭代器构造](../db/db_impl/db_impl.cc)、[LevelIterator 与文件选择](../db/version_set.cc)。
- [WBWI 点读](../utilities/write_batch_with_index/write_batch_with_index.cc)、[批内最新记录定位](../utilities/write_batch_with_index/write_batch_with_index_internal.cc)。

不通过全局替换 `name == "index"` 扩展功能；不同优化在各自入口独立准入，避免同时带入 index 专用缓存、SST 目录、L0 或 Delta 生命周期策略。

## 4. A：降低 index/cudesc 唯一性检查及短范围成本

### 4.1 A0：全版本 Seek 的查询 key 使用已有栈内缓冲

当前 `AllVersionsIteratorImplBase::SeekToFirst` 每次创建临时 `InternalKey`，调用 `SetMinPossibleForUserKey`，通过 string 拼接 user key 和 internal trailer，然后调用内部 Seek。超过 string 短字符串容量时发生堆分配；该对象在 Seek 返回后立即销毁。

对 index/cudesc 且存在下界的路径，改用现有 [LookupKey](../db/lookup_key.h)：

```cpp
LookupKey seek_key(*iterate_lower_bound_, kMaxSequenceNumber);
iter_->Seek(seek_key.internal_key());
```

[两种编码实现](../db/dbformat.cc) 均写入原 user key 和 `PackSequenceAndType(kMaxSequenceNumber, kValueTypeForSeek)`，因此传给 Seek 的 internal key 应逐字节相同。LookupKey 的 length prefix 只用于 memtable_key；本项必须取 internal_key，不能把 length prefix 传进内部 iterator。

LookupKey 已有 200B 对象内缓冲；当前无额外 timestamp 时，`user_key.size() + 13 <= 200` 不分配堆内存，更长的 key 使用已有 heap 回退。这个阈值来自现有通用实现，不是对业务 key 长度的假定。它对常见短索引 key 和 cudesc key 有机会消除一次或多次临时 string 分配；对长 key 不宣称同样收益。

不新增自制 key buffer、不增大全局 LookupKey 缓冲，也不为每个 iterator 增加长期存储。栈对象只在本次 Seek 内存活，与原临时 InternalKey 的生命周期要求相同。传入的下界若已经包含 user timestamp，直接保留其原字节，不再传入额外 timestamp 追加一次；无下界继续原 SeekToFirst，非目标 CF 保持原路径。

必须用空/短 key、string SSO 附近长度、187/188B user key、长 key、含 timestamp 和真实 KVPack successor 边界逐字节比较两种编码，并做 iterator 结果差分。测量整个唯一性调用和长 key 回退，确认新增栈空间、varint 长度编码没有抵消收益。此项改动最小，独立优先实施，不将小型分配收益描述成整个入库倍增。

### 4.2 A1：构造阶段复用已有轻量实现

改动位置：`GaussdbTxnDB::GetAllVersionsForDelta`、全版本实现、`DBImpl::NewInternalIterator`。

1. 为 cudesc 选择现有轻量全版本策略。优先在现有实现上复用构造和遍历逻辑，不复制第二套版本算法，不增加新的公开接口。
2. 省去当前 cudesc 全版本构造中的 `GetOldestSequenceNumber()`。当前 `oldest_lsn_` 仅在该构造分支获取/断言及析构重置，不参与版本选择；实施前再次核对全仓用途。其他事务保护和 CSNLOG truncate 边界不变。
3. 获取 SuperVersion 时，沿用 index 已有的 `GetReferencedSuperVersion()` 和原有 cleanup，不再单独获取 DB mutex 后 Ref。逐项检查失败、CF drop、旧 Version 回收和线程退出路径。
4. 复用合并子迭代器容量提示。cudesc 当前 L0 仍按逐文件构造，因此容量应为 mutable + immutable 数量 + L0 文件数 + 非空 L1+ 层数；不能套用 index 已串接 L0 的计数。只对确实需要扩容的规模 reserve。

成本模型：减少每次查询的构造成本，不新增逐 key 常驻元数据，不读取 SST，不改变写路径。容量提示是可单独去掉的细项；小规模构造不得为预留空间反而增加分配。

### 4.3 A2a：同 key 历史遍历减少复制和重复比较

当前通用全版本路径保存删除 key 时使用 `ToString()` 再赋值；index 已使用 string 容量复用，并在当前 FindValid 内复用下界检查产生的精确字节相等证明。

将这部分已存在的策略扩展到 cudesc：

- 对确实需要保存的 user key，用 iterator 自有 string 的 `assign(data, size)`，复用容量。
- 当前版本和上次保存的删除 key 均被已有检查证明与完整下界字节相同时，省去重复 Comparator 调用和重复复制。
- 短前缀、多 key 范围、长度不等或证明不完整时，继续执行原 Comparator 和保存逻辑。不能新增一次全 key memcmp 后再声称省掉比较。

证明只在同一次 FindValid 调用内有效，不能跨可变 bound 的 Seek/Next 保存。每个版本仍查询真实事务状态，删除与 Put 的关联、aborted 过滤和 xmin/xmax 选择完全不变；返回 value 和 key 的生命周期不变。

### 4.4 A2b：有上界的首次 Seek 复用现有文件间隙裁剪

`LevelIterator::Seek` 已在 index 用户路径检查候选文件的完整 smallest 边界是否达到查询上界，从而避免打开必然无结果的文件。将同一检查开放给 cudesc 用户迭代器；只在时间戳、方向和边界条件符合已有证明时使用。

适用范围是原本由 LevelIterator 管理的 L1+ 文件；cudesc 的 L0 不在本项中重新分组。完整文件边界必须包含范围墓碑覆盖语义，不能只用点记录边界。

每次 Seek 使用当次 bound，保留清空旧 file iterator、范围墓碑 iterator、sentinel 等状态的原有处理。扩大上界、反向查找、同 key 跨文件版本及 range-only SST 仍能恢复原行为。不触发点读目录构建，不新增文件目录。

价值来自少做文件工作，而非排序 key 的业务规律。全命中扫描也要验证，不能只测文件间隙。

## 5. B：cudesc 点读复用 WBWI 轻量实现

改动位置：`GaussdbTxn::Get/MultiGet`、WBWI 现有点读入口与内部实现。维持公开 Get/MultiGet 签名与上层调用方式。

现有 index 点读优化是批内查找优化，不要求 key 具有 index 业务编码：

1. 实际 WriteBatch 为空时，跳过 WBWI 查找。
2. 非空时在栈上创建 WBWI iterator，避免每次堆分配；MultiGet 只在已经调用该接口时复用一个查找对象。
3. 通过 `SeekForPrev` 定位批内最新更新，避免从首版本向后折返；保存已解码的 WriteEntry，减少重复解码。
4. 批内找不到或需要完成 Merge 时，继续调用原 DB Get 和合并逻辑。

将该实现用中性内部命名供 index/cudesc 复用，保留现有公开/内部兼容包装；不得因此开放 index 的 SST 块目录、强制缓存或 DATA 格式变更。不要新增带一串特性位的 CF 策略框架。

正确性条件：

- 保留 timestamp 参数检查、真实 CF Comparator、批内更新顺序、Delete/SingleDelete/Merge 和错误状态。
- `DisableIndexing()` 不等于实际 WriteBatch 为空，也不证明没有混合 indexed/unindexed 写入；不能据此跳过已有查找语义。测试两类写入混用及 savepoint 回退。
- 保留 Get 的 snapshot CSN、xmin、oldest-xid 校验、command sequence、读己写和 callback.valid/TryAgain 处理。
- 不缓存上次 Get 结果，不跨调用复用 read callback、快照或 SuperVersion；不改变 PinnableSlice pin、自有内存及 Reset 行为。
- 对带 timestamp 等未由现有轻量实现充分覆盖的配置，默认沿用原路径，完成专门差分验证后再准入。

收益限定：这是减少进入 DB 前的固定 CPU 成本，不会消除 cache miss 或存储 I/O。需分别报告热缓存与冷缓存；若 CPU 占比很低，不继续添加新结构。

## 6. C：GaussDB 小写批次的 sub-batch 计数去分配

### 6.1 为什么选择此处

`GaussdbTxn::FlushWriteBatchToDBInternal` 通过实际 WriteBatch 计算重复 key 和 sub-batch 数，随后才分配 sequence、写入事务标记。这保证关闭 WBWI indexing 后仍正确，必须保留。

当前 [SubBatchCounter](../utilities/transactions/write_prepared_txn_db.h) 使用 `map<CF, set<Slice>>`。唯一性路径经常立即写出缓冲，小批次也需分配 CF 和 key 树节点。优化对象是这个固定成本，不是减少唯一性检查或缓冲写入次数。

### 6.2 设计

仅在 GaussDB 的计数调用点接入小批次实现，保持其他 write policy 使用现有计数器。内部复用现有 handler/重复处理规则，不复制 WriteBatch 格式解析器。

- 初始用固定容量 4 的 `(CF id, key Slice)` 数组保存当前 sub-batch 的 key，按 CF 的真实 Comparator 判断相等。
- 不同 CF 中字节相同的 key 不重复；同 CF 中 Comparator 相等的不同字节 key 属于重复。
- 发现重复时，sub-batch 数加一，清空所有 CF 的当前集合，再登记当前记录，与原算法一致。
- 遇到第 5 个不同 key 时，一次性将内联项转交原树结构并处理当前项。之后本次计数始终使用原结构，避免反复切换。
- 继续 `batch->Iterate()` 完整解析；容量是局部实现常量，不新增用户参数。key Slice 只借用本次不变 WriteBatch 的字节。

在 GaussDB 另一个实际使用相同计数规则的 `WriteInternal(batch_cnt == 0)` 入口也复用同一实现；已有 batch_cnt 的调用不重新计数。

实现应保持一个轻量适配层；若为迁移内联项必须复制通用计数算法、引入虚拟策略层或维护写时计数缓存，则缩小为单条/极小批次适配，不继续扩大设计。

### 6.3 不变量与成本

新旧计数必须逐批一致，WriteBatch 内容、sequence/sub-batch 划分、marker、回放和原有错误状态相同。不能只看 `Count()==1` 直接跳过解析，不能使用上层行数或 WBWI 的 SubBatchCnt 替代真实计数。

大批次只承担最初至多 4 项的比较和一次迁移，之后回到原算法；必须测量这个成本。确认结构分配下降且大批次无可重复退化后保留。不要进一步升级为全批 hash 表或写入期间维护的重复 key 索引。

## 7. D：稀疏 span 直接按页更新 CSNLOG

### 7.1 当前开销

`SetSequenceSpanStatus` 对单段连续 sequence 已使用 Range API；多段时仍将所有 sequence 展开成 vector，再由 CSNLOG 按页更新。并发事务交错写入容易留下稀疏 spans，但展开量和收益必须实测。

复用位置：[CSNLOG 页更新](../utilities/transactions/csnlog/csnlog.cc)、[事务 span 更新](../utilities/transactions/gaussdb/gaussdb_txn_db.cc)。

### 7.2 设计

增加只接收内部有序 span 视图的更新入口，用 `span iterator + 当前 span 内偏移` 游标取代完整 sequence vector：

1. 预检有序性、非重叠、非零长度、sequence 上界和加法溢出；trailing span 按原契约位于已有 spans 之后。不符合约束时在修改前报错，不能产生部分非法更新。
2. 保留已有空集合和单连续段快路径。
3. 对稀疏输入按 CSNLOG 页边界切片；同一页内的多个 span 片段在一次原有页锁持有期间完成。
4. 每个实际 sequence 仍调用原 `CSNLogSetCSN`，沿用状态转换检查、页读取、dirty 标记及错误返回；不更新 span 空洞。
5. `ExtendCSNLOG` 仍在更新前覆盖实际最大 sequence；所有页更新成功后，才沿用原逻辑登记 published terminal spans。

不把每个 span 分别调用 Range API，因为这可能对同一页反复加锁。也不以 span 首尾的大区间代替稀疏集合，更不使用 memset 绕过逐槽状态检查。

复杂度仍为 O(实际 sequence 数 + span 数 + 页数)，额外游标空间 O(1)，保留原有按页失败/恢复行为，不承诺跨页原子更新。该方案减少中间表示，不减少必须完成的 CSNLOG 状态写入。

## 8. 正确性边界与明确排除项

以下行为保持现有契约：

- 上层主键锁仍覆盖查询到缓冲写入；不得提前返回 FlushWriteBufferToDB，也不得把记录延迟到释放主键锁之后。
- 每次全版本入口及等待后的重查获取新的读视图；xmin/xmax、首有效版本、最近有效删除关联、同事务写入和 command 边界不变。
- WAL/XLOG、MANIFEST、sequence/CSN 分配及发布、prepare/commit/rollback、checkpoint 和恢复协议不变。原生写组已经存在，不将已有 group commit 作为新增方案。
- 不改变 key/value 编码，不推断字段固定字节长度，不将 custom Comparator 替换为 bytewise，不压缩或丢弃必须保留的历史。
- 不假定只存在当前 TPC-C 表的索引类型；非唯一索引、混合 CF、较大 value 和不同事务隔离均作为保护场景。

本轮明确不做：

| 排除项 | 理由 |
|---|---|
| 接入层批量化、复用 KVHandle/编码器、改变 SQL 或新增批量 API | 超出只改 RocksDB 的边界 |
| 全批预检唯一性后统一写入、延迟原有缓冲写入 | 涉及锁与其他事务观察顺序，正确性和实现成本过高 |
| 部分重叠 L0 分组、新的惰性 iterator 代理 | 文件/范围墓碑/sentinel 生命周期改动较大，本轮先利用现成路径 |
| cudesc 专用 memtable、SST、bitmap MergeOperator | 增加格式和版本维护，当前无足够收益证据 |
| 新的逐 key 路由表、唯一性结果缓存、跨查询快照缓存 | 写时维护、失效和恢复复杂 |
| 为普通扫描新增 terminal span 缓存或扩展共享缓存 | 现有低 sequence 快路径和终态目录可能已覆盖；新增查询可能带来 mutex/扫描成本，暂不实施 |
| 复制 index 块目录、强制扩大 cudesc cache、改变 Bloom/hash 格式 | 可能把成本转移到内存和后台，本轮没有必要 |
| 调整 memtable 大小、后台并发或削弱持久化以获得成绩 | 无法证明是本设计的算法收益 |

同样不把现有 index 加速重新实现一遍。若纯 RocksDB 边界内剩余收益有限，应按实测说明，不引入高复杂度架构来填充优化清单。

## 9. 验证：以真实入口和结果为单位

### 9.1 基线与测量方式

实现前冻结源码、二进制、构建参数、OPTIONS 和测试数据。A/B 使用同一数据副本、内存预算、持久化设置和后台参数；先独立比较细项，再比较组合。已有 benchmark 能覆盖的入口优先复用，只补缺失的 cudesc 角色和分项，不重建 SQL 模拟框架。

单次唯一性调用使用上层同样的 `GetAllVersionsForDelta -> SeekToFirst -> Valid/Entry/status -> 析构`；组合入库按现有顺序调用 PutUnlock 和 FlushWriteBufferToDB，事务最终正常提交。工具需具备真实的 XID/CSN/oldest-xmin 保护，不能用普通 DB Get 冒充唯一性路径。

生产锁函数和 GaussDB XLOG 运行时无法在不完整参考树中直接运行时，明确将结果标为“现有接口序列的 RocksDB 端成本”；锁等待、SQL 执行和完整 GaussDB 吞吐仍需部署环境验证，不能把引擎差值直接宣称为 SQL 提升。

### 9.2 最小正确性集合

| 方案 | 必须验证 |
|---|---|
| A | Seek 查询 key 字节完全相同，覆盖 SSO 和 LookupKey 栈缓冲阈值及长 key/timestamp；与原实现差分比较完整有序 VersionEntry、key/value、xmin/xmax 类型和值及 status；多版本 Put/Delete/重建；aborted/committing/prepared；同 key 跨文件；全版本与普通扫描；旧视图及 CF drop；范围墓碑、可变 bound、反向及错误路径 |
| B | 空/非空批次、indexed/unindexed 混合；同 key 多次 Put/Delete/SingleDelete/Merge；同事务读己写、command 边界、savepoint；Comparator 异字节相等；timestamp 回退；PinnableSlice 生命周期及 callback/TryAgain |
| C | 新旧计数随机差分；0/1/4/5/大批次；第 5 条恰好重复；跨 CF 同字节 key；Comparator 相等；Put/Delete/Merge 交错；LogData/marker 和非法批次；最终 sequence 分配与原实现一致 |
| D | 单段/稀疏/跨页/同页多洞/trailing span；空集合和溢出；原实现与新实现逐 sequence 状态一致，空洞不变；prepare/commit/abort；中间页 I/O 失败；checkpoint/reopen 和恢复 |

组合回归覆盖长事务、原生快照、事务隔离、savepoint、prepare 后崩溃、提交/回滚日志恢复、并发 flush/compaction，以及非目标 CF。实际执行的正确性范围、恢复检查及限制见第 11 节和完整验收报告；D 未实施，未声称完成其候选差分测试。

### 9.3 性能样本与指标

不进行所有维度的笛卡尔积。先用能区分机制的少量样本，再补解释异常所需的场景：

- 唯一性：不存在、已提交冲突、历史删除后可插入、运行中事务；分别测构造、Seek/版本处理、析构及整个调用。
- 点读：index/cudesc；空和非空事务缓冲；命中/未命中；热缓存和 I/O 主导场景；小 value 与较大描述 value。
- 插入：每次显式缓冲写入、阈值批次、大批次、混合 CF；输入乱序和重复 key；多个 key 域与不同并发度。
- 范围：有界短扫、长扫、正反向、文件间隙和全命中；浅/深历史；L0 少量和积压状态。
- 事务收尾：连续 span 与交错稀疏 span、小事务与长事务；单独测提交 CPU 和临时内存。

重点指标为：ns/调用、CPU/调用、分配次数/字节、TableCache::NewIterator/实际文件访问数、Comparator 和 CSNLOG 访问次数、CSNLOG 页锁次数、实际写入记录/日志字节、事务延迟及吞吐。分项计数仅在相同测量配置下启用，不在生产热路径永久增加逐调用原子计数。

端到端同时报告前台完成时间、最终 flush/drain、后台读写与 CPU、峰值内存和结果校验。参考 SQL 的影响行数以实际结果计，不能用语句里 IN 项数代替。

### 9.4 保留标准

正确性必须全部通过；性能收益必须超出重复运行噪声，并能由减少的实际工作解释。若只有微基准改善而真实调用链无改善，按无明确端到端收益记录，不把它列为主要成果。

候选若在主要保护场景出现可重复退化，应先缩小准入范围或撤回该细项。不能以“收益太小所以需要再加缓存/目录/新格式”扩大本轮复杂度，也不能只保留最好一轮、忽略后台成本或用更大的内存掩盖回退。第一批收益成立后再推进第二批。

## 10. 实施与交付顺序

1. A0：index/cudesc 的全版本 Seek 改用已有 LookupKey；先证明编码完全等价，再确认临时分配下降。
2. A1：cudesc 全版本构造；分别归因 oldest-LSN、省 DB mutex 和 reserve，保留有收益部分。
3. B：复用现有 WBWI 点读实现；单 Get 先验收，已有 MultiGet 入口作为同实现的补充，不要求上层改调用。
4. C：小批次计数内联与原树结构回退；优先确保所有批次的 sequence 划分一致。
5. A2a、A2b：分别实现 key 保存/相等证明复用和现成文件间隙裁剪，避免将不同收益混在一个开关中。
6. D：确认稀疏展开在真实入口有可见成本后实施页游标更新；无显著成本则停止。

本轮已按上述细项独立实施、验收和取舍，没有新增生产 option。每项实现以独立 patch 保留供审阅，未达保留标准的生产改动已恢复原样；实际结果如下。


## 11. 上一轮实施验收记录（历史，当前实现见第 12 节）

用户补充的规模要求为 **6000 万输入行级别**，而非把所有 CF 都机械设为 6000 万个 key。正式数据为 6000 万条 index 记录；模型每 CU 1024 行、64 列描述和一个虚拟列描述，共 3,808,610 条 cudesc 记录。CU 划分只决定本次固定输入，不是引擎准入条件。cudesc 使用测试专用的关系/列/CU 顺序编码和 BytewiseComparator；index 沿用现有 KVPack 语义模型。两者均不冒充缺失的 GaussDB 编码实现。

正式原始记录位于 `bench_logs/index-cudesc-60m-20261101/`；较小规模的工具调试、被规模断言拦截的 419 万 index 样本，以及规模需求变更时中断的 A0 尝试位于 `bench_logs/index-cudesc-20261101/`，不用于正式验收结论。

### 11.1 基线资格与冻结

| 项目 | index | cudesc |
|---|---:|---:|
| 输入行对应的记录数 | 60,000,000 | 3,808,610 |
| 固定目标 CF 块缓存 | 67,108,864 B | 67,108,864 B |
| 建库后 SST | 666,563,614 B | 1,945,609,044 B |
| 建库 flush 次数 | 114 | 34 |
| 建库 compaction 次数 | 34 | 14 |
| 建库 compaction 输入字节 | 2,138,201,393 | 5,330,219,227 |

运行参数固定：4 个前台线程，64 MiB memtable、最多 2 个 write buffer，4 个后台 job，2 个 subcompaction，LZ4HC，原生 WAL 开启；GaussDB XLOG 运行时不可用，沿用原工具的 native-WAL 模式。不同候选不改变缓存、持久化或后台参数。OPTIONS、CMakeCache、源码归档及 patch、可执行文件及共享库 SHA256、数据文件 SHA256 manifest 均已保留。

`index_iterator_bench --mode=acceptance` 复用真实 TransactionDB(GAUSSDB)、xmin 保护、GetAllVersionsForDelta、PutUnlock、FlushWriteBufferToDB、Prepare/CommitWithCsn、Get/MultiGet 和 Iterator。测试包含已提交唯一性冲突、新键唯一性插入、空/非空缓冲点读、批内重复版本、短范围、显式逐条缓冲写入、混合 CF 大批次、最终 flush/drain、完整正向值/数量校验、30 万条反向遍历和 reopen 后全版本查询。

这里的 cold/repeat 是块缓存的首次/重复访问；复制数据后操作系统页缓存可能仍热，不能据此声称真实冷盘 I/O 提升。主指标同时保留前台加 drain、含校验和 reopen 的进程总耗时、总 CPU、峰值 RSS、OS I/O、Prepare/Commit CPU、flush/compaction CPU 与输入输出字节。校验本身的时间单列，不从进程总成本中隐藏。

正式基线两类 CF 各运行三次。每一轮均通过完整值/数量校验和 reopen 校验；小规模定向场景另验证 checkpoint、WAL 崩溃、prepared 恢复、回滚及旧视图。Debug 定向测试和全部 63 项 WBWI 测试通过。新增差分覆盖完整 VersionEntry 字段、活动/prepare/abort 历史、长短键与 timestamp 编码字节、比较器异字节相等、indexed/unindexed 混用、savepoint、CF drop 和范围墓碑/可变上界/反向访问。

### 11.2 候选结果

各候选先通过相关 Debug 正确性测试与接口恢复检查，再按同配置、同一冻结物理数据分别运行 index/cudesc 三轮完整对照。共 48 个正式大规模 case（首次基线、六候选、邻近原引擎控制各 6 个）；所有重复值和分项均保留。下表是两类独立 case 同编号求和后取中位数的变化，不代表混合 SQL 吞吐；负值表示成本下降。

| 项目 | 前台＋drain | 完整进程耗时 | 总 CPU | 最终决定 |
|---|---:|---:|---:|---|
| A0 | +1.26% | +1.17% | +0.41% | 撤回；临时分配减少未形成完整流程收益 |
| A1 | -0.49% | +1.08% | +0.70% | 撤回；构造节省不足以形成明确收益 |
| B | -2.15% | -1.08% | -1.53% | 撤回；邻近原引擎控制和分项归因不支持稳定收益 |
| C | -0.71% | +0.49% | +0.55% | 撤回；4000 组计数差分通过，分配改善未形成端到端收益 |
| A2a | -2.34% | +0.35% | -0.81% | 撤回；目标唯一性入口收益不明确，整体进程未改善 |
| A2b | -1.40% | -0.37% | -0.90% | 撤回；定向 gap-prune 分支命中，但总体差值未超出可解释噪声 |
| D | — | — | — | 不实施；原流程 Prepare＋Commit 仅占总 CPU 约 0.1700%，vector 展开更少 |

B 相对邻近原引擎控制，cudesc 前台＋drain 仅 -0.65% 且区间重叠，缓冲 Get/MultiGet/批内命中分别 +11.13%/+10.09%/+16.58%；未将不相关的扫描、drain 波动计作 WBWI 收益。各项完整时间范围、分项前台/事务收尾/后台成本和限制见[上一轮完整验收报告](../bench_logs/index-cudesc-60m-20261101/previous-delivery/docs/index_cudesc_hot_path_optimization_results_20261101.md)。

### 11.3 最终交付与验证

最终生产源码与原始 HEAD 相同；重建 benchmark 与共享库均与冻结基线 SHA256 完全一致，保留的算法性能收益为 **0%**。没有组合候选需要再测，原始基线及邻近原引擎控制构成最终原实现的性能记录。最终回归通过 6 项定向测试及全部 63 项 WBWI 测试；冻结数据的持久副本逐文件 SHA256 验证通过。

保留 `tools/index_iterator_bench.cc` 的大规模模型与正确性扩展、`db/db_basic_test.cc` 的语义差分/边界测试，以及运行、汇总和逐项验收脚本。每项撤回实现的 `production.patch`/`worktree.patch`、构建参数、二进制 hash 和原始日志均位于 `bench_logs/index-cudesc-60m-20261101/`；冻结数据和二进制也在此目录本地保留。

[原始日志归档](../bench_logs/index-cudesc-60m-20261101-raw-logs.tar.gz)包含全部正式、较小规模、被拒绝及中断的原始运行记录，不选择性删除不利结果；大数据文件及 ELF 二进制未重复打包。模型边界、重放命令及审阅方法详见完整验收报告。


## 12. 后续要求：cudesc bytewise 专属优化

用户明确要求：cudesc 复用 index 现有加速，但必须尊重 bytewise key 特征；进一步实施专属读、写及范围优化，并在正确性/恢复验收通过后全部保留，无论性能收益是否明显。此要求取代本轮的性能撤回门槛；不扩大缓存参数、不改格式或事务/持久化语义。

接入层 `kv_dbmgr.cpp:113` 只对 KV_INDEX 设置 KeyComparator。cudesc 的逻辑键由 dbid、relid、colid、cuid 组成，上层用 CudescBinpacker 生成完整 lower/upper key。参考树没有该编码器的完整头文件，因此本实现不硬编码字段宽度、偏移、CUID 增量或列数；实际 bytewise 字节和真实 Comparator 才是排序依据。测试编码只用于模型。

1. 复用现有全版本轻量构造/历史遍历、ReferencedSuperVersion、实际迭代器子项预留、WBWI Get/MultiGet 和文件间隙裁剪。保留已有类/入口，不加中性包装或新 option。timestamp cudesc 的 WBWI 沿用原路径。
2. 仅对内建 BytewiseComparator 的 cudesc 开放现有 SST 点读定位目录。保留 cudesc 原缓存对象、容量、类型及 metadata placement；全部新增目录占用计入 table-reader memory 和进程 RSS。驻留目录按实际公共字节前缀组织候选码，不使用 KVPack 解析；仍用完整原比较器边界校验候选，不能证明时原生 Seek。范围访问复用已有目录，不主动为纯扫描构建。
3. bytewise cudesc 复用已有“全部 L0 文件用户键完全不重叠”的串接。保留完整文件边界（含范围墓碑），用户键跨文件或出现重叠就恢复原合并迭代器；不做部分 L0 分组。
4. 单 CF、bytewise 单调批次的真实 WriteBatch 计数：重复键只可能相邻，按相邻重复数得到原 sub-batch 数，避免逐键 map/set 分配。使用原 parser 和 marker 行为；遇到方向变化、混合 CF 或自定义 Comparator 则完整重跑原计数器。sequence 预留、WAL marker 和 CSNLOG 发布保持原顺序。

沿用上一轮冻结的 6000 万 index / 3,808,610 cudesc 物理数据及原验收可执行文件，只替换 RocksDB 共享库。新原引擎控制、复用、SST/范围、最终写入组合各按两 CF 三轮完整流程测量，所有编译/单测在计时前完成，不与性能运行重叠。原始记录位于 `bench_logs/cudesc-bytewise-20261101/`。本轮不保留额外 benchmark 或运行脚本到正式源码，使用历史归档中的已冻结工具。


### 12.1 最终结果

本轮全部实现保留。SST/范围阶段通过 32 项相关测试及全部 63 项 WBWI 测试；最终组合通过 9 项定向测试及全部 63 项 WBWI 测试，包含 4000 组计数差分、8192-key 批次与真实未建索引事务提交/重开恢复。原引擎首尾控制、复用、SST/范围、最终组合共 30 个正式大规模 case 全部通过全量结果及恢复校验。

相对末尾原引擎控制，最终 cudesc 前台＋drain 名义变化 +0.30%，含校验/reopen 的完整进程 -3.64%，总 CPU -2.57%，峰值 RSS +11.10%。完整进程含未改变的校验扫描，不能据此断言稳定的算法收益；目录和分配器的实际内存成本没有隐藏。按用户明确要求，收益不明显仍保留，不再执行上一轮的性能撤回规则。

[本轮验收报告](cudesc_bytewise_acceleration_results_20261101.md)提供全部分项、后台/事务收尾和重复范围；[本轮原始日志](../bench_logs/cudesc-bytewise-20261101-raw-logs.tar.gz)保留命令、测试、性能、patch、构建配置和失败调试记录。正式工具源码已恢复，未保留额外通用 benchmark 或脚本改动。实际生产改动仅为上述 cudesc 及共享实现，不涉及 A0、通用 C 方案或 D。

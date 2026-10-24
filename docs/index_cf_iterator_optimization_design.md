# 面向 GaussDB 实际负载的 index CF 迭代器优化与模拟验收方案

本文限定 `index` CF 的迭代器构造与定位，包含设计约束及本轮实现、验收记录。具体保留项和测量边界见第 14 节。

依据是 `/home/cky/gaussdb-read-reference/` 内的 GaussDB 源码摘录、用户提供的完整负载 `tpcc_lsm_upper_workload.txt`，以及当前 RocksDB 实现。源码摘录缺少 `clsm_gettuple_internal`、`KVStoreScan`、`MultiDBCursor` 的完整实现，本文明确区分已确认的调用链与模拟接入点，不将 SQL 等值条件直接等同于 RocksDB Get。

## 1. 目标和边界

主要目标是降低以下成本，而不是提高一个脱离事务语义的裸 `Iterator::Seek` 数字：

1. 每条新增主键唯一性校验的“创建全版本迭代器 → Seek → 返回首个有效版本 → 析构”。
2. UPDATE/DELETE 找行、主键前缀扫描和订单明细范围访问的“创建事务迭代器 → Seek → Next/Prev”。
3. 在原生 flush/compaction、事务提交和恢复并发发生时，保持上述入口的安全生命周期。

约束：

- 生产优化只作用于名字为 `index` 的 CF；不是根据 Comparator 名称判断 CF，不改变 Delta/default/cudesc 的路径。
- 不修改 Put/Delete/WriteImpl、逐行写批发布、主键锁、事务状态、快照、CSN 判断、WAL、MANIFEST、SST 格式或后台调度。
- 不创建第二套目录、版本表、结果缓存、线程池、迭代器池、独立 GC 或发布机制。
- 不新增每 key 常驻内存；不为迭代器构建/扩容现有点读目录，不额外读取 INDEX/DATA，不提前预热，不主动 pin 更多 TableReader/INDEX。
- 新状态只借用已有 CF/INDEX/Version，或放入当前迭代器已有 Arena/栈；随原引用清理。对公共对象不得扩大所有 CF 或 DATA block 的布局。
- 不为减少构造成本而延长迭代器、事务或旧 Version 的存活时间。不能跨锁重试复用旧读视图。
- Get 和后台输入迭代器维持现有算法、构建条件、缓存 charge 与预取策略；普通长扫描不增加每条 Next 的优化检查。

“所有输入、所有硬件上理论上零回退”不能由源码设计证明：即使一个门禁分支、原生 TLS 慢路径或者新增候选检查也有成本。本文以不增加维护、I/O 和保护路径的工作为结构约束；可变收益项单独验收，不能把“保持语义”当作“保证更快”。如果其成本无法通过适用条件限制或实测消除，就不进入最终实现。

## 2. 先由真实职责归并入口

| GaussDB 中 index CF 的职责 | 当前上层路径 | RocksDB 实际入口 | 本轮处理 |
| --- | --- | --- | --- |
| INSERT/COPY 建立主键，含新订单等新增行 | `LSMInsertCommon → TxnPutIfUnique`，非唯一分支为 `TxnPut` | 先全版本校验，再 `GaussdbTxn::PutUnlock → FlushWriteBufferToDB → WriteImpl` | 优化校验，不改变写批发布 |
| 主键唯一性、UPSERT 冲突及冲突行位置 | `KVHandle::TxnPutIfUnique → CheckUniqueKey` | `GaussdbTxnDB::GetAllVersionsForDelta → AllVersionsIteratorForDelta` | 首要目标 |
| 其他精确冲突查询 | `FoundConflictedClsm → TxnGetForUpdate` | 所贴实现调用 `GaussdbTxn::Get`，不是引擎 GetForUpdate | 保持现有 Get，不重复优化 |
| 主键范围/前缀、UPDATE/DELETE 找行 | CLSM `kvScan → OpenTxnCursor → MultiDBCursor` | 事务扫描接入点为 `GaussdbTxn::GetIterator → GaussdbTxnDB::NewIterator(..., txn) → NewIteratorImpl` | 第二目标；中间缺失实现不作额外假设 |
| 删除主键、主键变更清理旧项 | `clsmdelete → KVIndex::TxnDelete` | `GaussdbTxn::Delete → WriteImpl` | 不改删除本身，优化前面的找行 |
| 历史与未提交版本、回滚/重启 | 上述读取及事务提交/回滚 | ReadCallback、CSNLOG、Prepare/Commit/Rollback、恢复 | 语义原封不动 |
| index memtable/SST 整理 | 自动 flush/compaction | `FlushJob/BuildTable`、`CompactionJob/CompactionIterator` | 无新增维护，无新目录构建 |

history 表未声明主键，不为它虚构主键唯一性检查。SQL 的非主键字段 UPDATE 不按一次 Delete+Put 主键计算；是否重写定位 value 需要完整上层实现，本模拟把它作为明确标注的独立变体。

## 3. 两条必须忠实保留的调用链

### 3.1 唯一性检查是有界全版本查找，不是普通 Get

```text
LSMInsertCommon(checkUnique == UNIQUE_CHECK_YES)
  → KVHandle::TxnPutIfUnique
    → InitAllversionReadOpt(lower, upper)
       xmin=GetOldestXmin, prefix_same_as_start=true, auto_prefix_mode=true
    → LockForPK
    → GaussdbTxnDB::GetAllVersionsForDelta(index)
      → AllVersionsIteratorForDelta
        → AllVersionsIteratorImplBase
          → NewInternalIterator
            → memtable/immutable iterators + Version::AddIterators
            → L0 SST iterators + L1+ 原生 LevelIterator
    → RegisterAllversionIterator
    → SeekToFirst（有 lower_bound 时实际为内部键 Seek）
    → FindValid：跳过 aborted，处理删除，计算 xmin/xmax
    → CheckUniqueKey：冲突、等待事务、已删除或可插入
    → 析构迭代器
    → 必要时解锁、等待，再重新检查
    → 无冲突：TxnPut(..., needFlush=true)
       → PutUnlock → FlushWriteBufferToDB → WriteImpl
    → 释放主键锁
```

`CheckUniqueKey` 消费首个有效 VersionEntry，没有预先物化所有版本。首个有效项之前可能存在多个墓碑、aborted 或未提交版本。只测一个普通 Get 无法代表这条链。

`needFlush=true` 表示将事务缓冲写批发布到引擎，不是刷 SST；主键锁释放前的发布有并发唯一性意义。模拟不得为了跑快改成“事务结束时一次提交所有主键”。

### 3.2 普通事务扫描保留 callback 和自己的读视图

```text
KVStore::OpenTxnCursor → MultiDBCursor（上层实现摘录不完整）
  → GaussdbTxn::GetIterator(index)
    → snapshot_csn/xmin 验证
    → GaussdbTxnDB::NewIterator(options, index, txn)
      → IteratorState + GaussdbTxnReadCallback
      → DBImpl::NewIteratorImpl
        → ArenaWrappedDBIter/DBIter
        → NewInternalIterator
    → 注册事务清理
  → Seek → Next/Prev → 返回行位置
```

这里不引入 Delta 专用 WBWI 迭代包装，不改变 index CF 当前读己之写与写批发布方式。原生 snapshot、GaussDB snapshot_csn/xmin、callback、range tombstone 和错误传播都保留。

## 4. 方案一：删除全版本构造中的重复取配置

优先级最高，先独立落地与验收。

当前 `AllVersionsIteratorImplBase` 只为得到 Comparator，却调用 `db_impl->GetOptions(cfh).comparator`，取得完整 Options。改为使用已有 `ColumnFamilyHandle::GetComparator()`，保留取得的同一个用户 Comparator、timestamp size 和原比较语义。

只在 index CF 路径使用。CF handle 的有效期要求与原 API 相同，底层数据仍由当前迭代器的 SuperVersion 引用保护；不缓存跨 CF、跨调用或跨 reopen 的裸指针。

收益来自少做配置对象构造/复制及相关同步，不增加任何新数据结构。普通 Get、写入、后台、长扫描 Next/Prev 不受影响。验收要证明删除了完整 GetOptions 调用，而不是只换函数名。

## 5. 方案二：全版本入口复用原生 SuperVersion 获取机制

当前公开 `NewInternalIterator` 入口在 DB mutex 下执行 `GetSuperVersion()->Ref()`；`NewIteratorImpl` 已使用 `ColumnFamilyData::GetReferencedSuperVersion`。

index CF 的全版本入口复用后者：

```text
同一个 CF 的原生 thread-local SuperVersion
  → GetReferencedSuperVersion
  → 交给原 NewInternalIterator 树构造
  → 原 SuperVersionHandle 清理
```

不再增加独立版本缓存。原方法自身负责 TLS 失效、版本号检查、慢路径获取及引用转换；返回给迭代器的是独立持有的引用，不能把暂借的 TLS 指针直接存进迭代器。

要求：

- 不移动普通 NewIteratorImpl 的“先引用 SuperVersion、后确定 snapshot”顺序。
- 不缓存 oldest_lsn、snapshot_csn、CSN 或唯一性结果；锁等待后重试仍重新构造读视图。
- 成功、错误、空结果、CF drop、线程退出、并发 flush/compaction 均按原清理规则释放。
- 不增加后台安装/失效动作；只使用已有 TLS 机制。其慢路径和短线程首次访问要单独验收，不能只报 TLS 热命中成绩。

这项对每条唯一性校验都可能有作用，包括从未发生 Get、尚无点读目录的入库阶段；普通 NewIteratorImpl 已有该机制，不重复改造。

## 6. 方案三：有界 index 迭代只借用已经发布的原生块目录

在前两项之后独立实施。目标是改善全版本校验和短范围 Seek 的 SST 内定位，不能把首次构建成本转移到入库。

### 6.1 接入方式

当前 `BinarySearchIndexReader::NewIterator` 只在有 GetContext 等条件下把目录交给 IndexBlockIter。新增一个明确的内部使用条件：index CF、前台用户迭代器、存在有效上下界、binary INDEX、原目录支持的 timestamp/global-sequence/编码条件成立。

借用当前已经取得的 INDEX 对象上的已发布目录，让现有 `IndexBlockIter::SeekImpl/PositionPointEntry` 完成定位；不新增 TableReader/IndexReader 虚拟层、完整范围索引或 DATA 目录，不直接把普通迭代器改成 Get。

目录指针必须由原 INDEX handle/ResidentIndexBlock 的生命周期保护。借用位置尽量复用已有 IndexBlockIter 字段；没有可靠 owner 引用时不借用。

### 6.2 严格不构建

- 只 acquire 读取已发布目录；为空就直接初始化原生迭代器。
- 不调用 `BuildComparatorPointIndexOnce`，不调用会隐式构建的 `GetPointBlock` 包装。
- 不读取第二次 INDEX，不扫描 DATA，不提高缓存 charge，不延长 INDEX 保留期。
- 不修改已有 Get 首次构建或 block-cache 装载时的既定构建规则。
- TableReader resident 且从未被点读访问的文件，入库校验不会因此建目录；该场景只获得方案一、二的收益。

这意味着不能把 warm-directory 成绩当作入库必得收益。首次打开、reopen、缓存淘汰后的目录缺失都必须保留为单独场景。

### 6.3 保持普通迭代语义

- 目录只帮助找到起始 INDEX ordinal，DATA 使用原 `DataBlockIter::Seek`，不能换成只适用于 Get 的匹配/延迟重建 shortcut。
- 同一用户键的多版本跨 DATA block 时仍继续读取；Next/Prev、方向切换、上下界改变仍走原迭代器。
- 原始 8B metadata/suffix 只提出候选，完整 Comparator 和 internal sequence/type 继续验证边界；不依 Comparator 名称判断 KVPack 编码。
- 保留原目录不适用和损坏处理；不得用增加原生 fallback 次数掩盖收益。若常见 index 校验 key 导致频繁候选失败，该细项不合入。
- 不改变 Bloom、自动预取、no-IO/async、PrepareValue、first-key 延迟物化和状态传播。
- 长顺序扫描无逐条目录检查；无界迭代、compaction 输入和其他 CF 不进入新增借用逻辑。

目录查找仍有候选验证成本，不能声称所有分布下更快。验收须覆盖 metadata 内摘要高度重复、短 key 和缓存缺失；若无法限制额外失败尝试成本，则只保留方案一、二。

## 7. 本轮不实施的扩展

以下内容不进入实现清单，避免将本轮变成另一套扫描系统：

- 不在构造时永久按 ReadOptions 边界裁掉文件。普通迭代器允许 reseek 时改变上界，range tombstone 和错误语义也不能靠用户 key 首尾草率跳过。
- 不另建 L0/主键路由表；L1+ 继续用已有惰性 LevelIterator，不把全版本查找错误改成 Get 的“高层命中即停止”。
- 不增加每 SST Bloom 探测。当前配置 `Noop + whole_key_filtering=false` 的 prefix 是完整 key；SQL 主键查找表示为区间时，不能用任意单 key Bloom 阴性排除整个区间。
- 不新建 CSN cache，不缓存 in-progress/committing/unknown，不跨锁等待复用事务状态；此轮也不修改 FindValid 的判定顺序。
- 不池化迭代器、Arena、快照或跨事务复用 Version，不删主键锁，不取消 needFlush，不修改提交/回滚。
- 不借此调整 cache 大小/类型、filter/index 驻留、SST/write buffer/restart 参数；不复活缩略键、旧分桶或 restart 目录。

## 8. 仅 index CF 的模拟器与数据模型

### 8.1 工具边界

新增 C++ 工具 `tools/index_iterator_bench.cc`，复用现有 GaussdbTxnDB、NativeKVPackComparator 语义模型和测试事务回调。

性能 DB 只创建必要的空 default CF 与有业务数据的 `index` CF，不创建 Delta CF、不启 GDCT/L0 分区，不写 CU 或模拟 OBS。CF 隔离另外在正确性用例中检查，不混进性能成绩。

该工具模拟 index 职责，不声称复刻 SQL 执行器、分布式事务、GaussDB wire 格式、ICU 或 CU I/O；full_merge 无直接 index 事件时不虚构它的索引工作。

### 8.2 固定基础配置

- 准备 40M 个最新存活 key，64 个不同的完整 8B `(dbid, relfilenode/index-id)` metadata；同表/同 warehouse 内保持主键局部性，不用随机 hash 打散所有复合字段。
- 72B key、24B value；value 编码可校验的 CUID/offset/版本或事务标记，不写 Delta 行正文。
- 模拟真实 KVPack Comparator 的 metadata-first、tag/payload 排序；主负载使用整数复合主键的 bytewise 编码，另以 DESC/NULL/比较相等但字节不同等模型做正确性覆盖。不是把实际 KVPack payload 一律当裸字节比较。
- 64MiB write buffer、2 个 write buffer、64MiB SST、4KiB DATA；其他选项沿用冻结的当前配置并导出完整 OPTIONS。
- 主配置固定 HyperClock 4GiB、filter/index 常驻 TableReader、现有加速开启、max_open_files=-1；Bloom 为有效的 `bloomfilter:10:false + rocksdb.Noop + whole_key_filtering=false`，核对新建 SST properties。native 用户给定的压缩、后台并发等选项不得悄悄替换。
- 主比较用同配置、同点读加速版本，仅有这三项迭代优化的有/无差异。不能用不同 cache 配置或关闭点读加速来计算迭代器收益。
- 8 线程用于经典可比口径；16 客户端仅用于下述上层脚本映射。两种口径独立标注，不相互代替，不默认展开多维组合测试。

64 个 metadata 在八类有主键表/index 角色间分配，并记录映射；history 不分配虚构主键。100 warehouse、10 district、商品 100000 的参数沿用脚本。模型中 40M 数据量与原始 CSV 的确切行数无等同关系。

复合主键包含表对应字段，例如 stock `(w,i)`、orders `(w,d,c,o)`、order_line `(w,d,o,line)`。固定填充不能破坏字段顺序。主键查找边界由同一个测试 packer 生成完整下界和合法上界，不通用地对任意原始 bytes 做 `+1`；相邻 metadata、摘要碰撞和跨 block 边界必须有确定性样本。

## 9. 模拟职责对应的工作负载

### W0：构造/首结果分解

分别计时全版本和普通事务路径的构造、首次 Seek/首有效项、短遍历、析构；端到端计时仍保留。每次结果检查 key/value/status，不能只计有效迭代器个数。

场景包含：不存在新主键、一个已提交 Put、已提交 Delete 覆盖 Put、aborted/未提交插入、未提交删除、同事务事件、多版本跨 block/SST、前缀合法但没有命中。使用真实 GaussdbTxn 的提交/回滚与 CSN 状态；不能用普通 DB Put 伪装事务版本。

无冲突主场景按真实上层只调用 `SeekToFirst + Entry`，另设全版本 Next 遍历用于历史语义验证，不能把强制遍历所有版本当唯一性主负载。

### W1：入库中的唯一性检查与发布

执行完整的“按主键加锁 → 全版本检查 → 无冲突 PutUnlock → FlushWriteBufferToDB → 解锁”，事务在批末 Prepare/CommitWithCsn。模拟主键锁可用测试工具内固定锁分片；不当作生产优化，也不新增引擎锁表。冲突等待必须解锁、等待事务结束、再用新迭代器重查，不能持锁睡眠。

主场景使用互不重复的新订单主键，符合实际生成器的高位新 o_id；独立正确性/热点变体覆盖冲突与回滚重试，不人为给主负载加入高冲突率。分别报告校验耗时、写批发布耗时、提交耗时及整个入库吞吐。

另设纯 PutUnlock+同样发布节奏的保护负载，不执行唯一性迭代，用于证明写路径没有被修改。不能删去 needFlush、切换 WriteOptions 或合并写批来制造优化收益。

### W2：并发混合写入的 index 投影

按用户生成器，每客户端 100 批、共 16 客户端；每批固定 warehouse/district，事务包含：

| SQL 行为 | 数量/批 | 仅 index CF 中模拟的行为 |
| --- | ---: | --- |
| order_line INSERT | 500 | 500 次唯一性检查和主键写入/发布 |
| stock 非主键 UPDATE | 300 | 主键 IN 找行，读取定位 value；不凭空删除/新增主键 |
| orders UPSERT | 200 | 新主键无冲突检查和插入；单独变体才模拟冲突分支 |
| new_order INSERT | 200 | 唯一性检查和插入/发布 |

因此每批是 900 个新索引 key，加 300 次 stock 找行；默认共新增 1.44M key。stock 的完整主键 IN 分别模拟逐 key Get 与有界迭代两种明确入口，分别报告；实际 SQL 未确认入口时不挑更有利的一种冒充生产。

不模拟 stock 行内容写入 index；若需要行位置 value 重写，作为独立标注变体，不能混入主场景。原脚本的“1000 行/批”未计 new_order，工具以实际动作数统计。

### W3：并发 DELETE/UPDATE 的 index 投影

复用 W2 真实生成的 key 和位置种子，每批：

- order_line 的 500 个完整主键：模拟 IN 找行后逐 key `GaussdbTxn::Delete`；Get 入口和迭代入口分开计分，删除语义相同。
- orders 请求 300 个 o_id，但缺少主键中间的 c_id：按 `(w,d)` 合法范围扫描并筛选 o_id，保留真实的额外扫描工作；通常只有前阶段插入的 200 个匹配，记录 examined/returned 比例。不能伪造为 300 次完整主键 Get。
- new_order 的 200 个完整主键：定位并 Delete。
- 批末按原事务路径提交。正常每批 700 个索引 Delete；非主键 orders 更新只模拟定位，不额外删除主键。

提交后的三次 hstore_full_merge 属于 CU/Delta 路径，不映射为 index CompactRange/额外扫描；在 index-only 模拟中明确省略，不把成绩称为整个 SQL 删除阶段耗时。只有 index 的真实并发 flush/compaction 继续自然发生。

### W4：查询和通用扫描

- 完整主键 Get：作为必须保持的保护负载，不将迭代器成绩代替它。
- 完整主键有界事务迭代：创建 → Seek → 首项 → 析构，检验同类查询走迭代入口时的成本。
- 一个订单的 order_line 范围：主样本 5—15 行，另覆盖写生成器的 500 行订单，读取所有结果。
- Stock-Level 的 index 投影：district 定位、近 20 个订单的 order_line 范围、后续 stock 定位；不执行 join/聚合/CU 读，不将其称为完整 SQL。
- 无界正向/反向长扫描、反复换向、单迭代器重复 Seek、改变上界后 reseek，作为非目标性能和语义保护。
- 固定查询集重复访问与随机主键访问分别报告。不能用已准备好的 reusable Iterator 替代实际每次创建/析构的主场景。

## 10. 文件、目录和事务状态覆盖

每个选择执行的工作负载均记录开始/结束的 L0/L1+ 文件数、版本数、memtable 大小、后台任务和 cache 用量。两端从同一 checkpoint 的独立副本开始，不共享正在写入的 DB；不通过额外 CompactRange 调整某一端布局。

三个目录状态必须分开：

1. **未建目录**：自然入库/首次打开且没有额外 Get；必须没有因迭代器新增的构建或 I/O。
2. **已有目录**：双方执行相同、单独计费的预热，确认相同 INDEX 已发布目录，再测借用收益。
3. **生命周期变化**：reopen、原生 compaction 新文件、TableReader/cache 淘汰后继续查询；不能增加构建或保留策略。

文件状态包括自然 drain 后的稳定读、原生写入/flush/compaction 重叠的持续负载；仅为正确性构造 L0 高重叠、range tombstone-only 文件、边界 sentinel 和多版本跨文件，不用暂停后台制造正式主成绩。

事务正确性采用确定性屏障控制：未提交冲突、提交后重查、回滚后重查、保存点回滚、删除事务回滚、历史读、两阶段 prepared 恢复。线程中的提交 CSN/回调状态由现有测试机制正确发布，不能让工具自己绕过可见性。

## 11. 验收、归因及不回退要求

先完成生产代码和工具，再统一编译、集中正确性、独立性能；执行次数按用户当次要求，不默认扩大轮数或矩阵。

对照是当前冻结实现与迭代候选，现有点读加速和所有参数一致。实现细项可用测试专用开关逐项归因，不增加生产 DB 配置或逐 key 开关。

正确性至少比较：

- 全版本首项及全遍历的 key/value/xmin/xmax/SequenceType/status，冲突分类与等待重查结果。
- 普通事务扫描完整结果、顺序和快照可见性；比较相等但 bytes 不同、短边界、跨 metadata、内部 sequence/global sequence。
- Next/Prev、range tombstone、async/no-IO、first-key 延迟读取、INDEX 编码形式、损坏/错误传播。
- 旧迭代器与新 Version 并存、线程退出、目录构建/释放竞争、CF drop/reopen；其他 CF 不进入新增路径。

性能与成本证据：

| 指标 | 要回答的问题 |
| --- | --- |
| W1/W2 新增 key/s、W3 成功 Delete/s、端到端批/s | 是否真的改善入库/删除的 index 成本，而不是裸 Seek |
| 构造/首结果/短遍历/析构耗时及 p50/p95/p99 | 收益在哪一段，是否增加尾延迟 |
| 实际提交批数、冲突/回滚数、读取/删除条数 | 是否做了相同数量和语义的工作 |
| GetOptions 次数、SV 热/慢路径与 mutex 等待 | 方案一、二是否删除了目标工作，慢路径是否变差 |
| 子迭代器数、INDEX/DATA cache 读取、目录借用/构建/候选失败 | 是否只复用已有能力，没有新建目录或扩大 fallback |
| allocations、比较次数、CPU cycles/操作 | 是否只转移了成本 |
| Put/Delete 的写批次数、WAL 字节与提交次数 | 发布节奏未被更改 |
| 原生 flush/compaction 的输入输出字节、CPU、耗时，整段 drain | 后台没有承担新增工作 |
| 原有 Get、长扫描的 CPU/操作与吞吐 | 点读和非目标扫描没有回退 |

保护负载包括纯 Put/Delete、自然 flush/compaction/drain、原 Get、长扫描和恢复。经典 Get 校验采用 40M keys、8 线程，每线程次数按执行要求；本设计不自动追加 320M Get 或多轮性能测试。

轻量计数放在测试/采样构建或 PerfContext 中，正式吞吐不额外开启逐操作时间统计。完整保存源代码标识、二进制/构建参数、命令、OPTIONS、seed、fixture manifest、结果校验摘要及原始日志。

不能以提高缓存、提前构建目录、遗漏失败事务、减少扫描结果、放宽事务边界或扣除新增构建时间换成绩。保护负载出现超出测量噪声的可重复退化，则移除造成退化的细项，而不是宣称理论上安全。

## 12. 实施清单和完成标准

1. 方案一：index 全版本构造直接取得已有 Comparator；独立差分验证。
2. 方案二：index 全版本入口复用原生 referenced SuperVersion；核对每条成功/错误/析构路径的引用与发布时序。
3. 方案三：有界用户迭代只借用已发布 INDEX 目录；不触发构建、不修改 Get/后台、不新增逐 key 元数据。
4. 新建上述 C++ 模拟工具及事务/文件/Comparator 正确性用例，按真实入口输出分项和端到端数据。
5. 完成一次集中验收后，只保留有明确收益且保护负载不回退的细项，记录未建目录场景的实际收益边界。

最终系统继续使用同一套 RocksDB 迭代器、SuperVersion、TableReader、INDEX、事务与文件回收机制。入库主要依靠构造冗余消除获得机会；已预热的有界 Seek 再复用现有目录，不把点读目录变成一套新的写入维护设施。

## 13. 补充候选：优先省掉无效工作，而不只加快目录二分

以下是在进一步核对现有代码后增加的候选。均只考虑 index CF 用户迭代器；仍执行第 1、11 节的成本约束和验收，不据此承诺所有输入零 CPU 回退。前三节的目录借用仍不允许主动构建。

### 13.1 在 L1+ 首次 Seek 时提前判断查询已落在文件间隙

当前 `LevelIterator::Seek` 通过 `FindFile` 找到第一个 `largest >= target` 的文件，然后直接 `InitFileIterator`。`SkipEmptyFileForward` 在向下一文件推进时已经检查 next-file smallest 与 upper bound，但首次定位不具有相同的提前终止步骤。

对新主键校验，可能发生：

```text
前文件最大 key < 查询下界 < 查询上界 <= 候选文件最小 key
```

该 level 没有候选结果，却仍可能进入 TableCache、打开/引用 reader、建立 INDEX 迭代器并 Seek。此时可在首次实际 Seek 内，用当前 upper bound 和原 FileMetaData 的完整覆盖边界判断该 level 已结束，避免打开这个文件。

要求：

- 仅前向、有上界、index CF 用户迭代；每次 Seek 读取当次上界，不能在构造时永久删掉文件或截断 LevelFilesBrief。
- 使用原 Comparator 和包含 range tombstone 覆盖语义的可靠文件边界。不能仅以点 key 最小值排除可能覆盖查询的范围墓碑，无法证明时不裁剪。
- 清理旧 file iterator、tombstone iterator、sentinel 和 out-of-bound 状态；之后扩大上界或反向 Seek 仍能恢复。
- 正好等于上界、同一 user key 多 sequence 跨文件、global sequence、range-only 文件均做差分测试。
- 不给 Get、后台或每条 Next 增加检查；已有同文件 reseek 优化继续优先使用。

收益来自省掉整次文件/子迭代器工作，不依赖点读目录。主负载中有多少 file-gap 命中必须测量，不能把新 o_id 一律当成所有层都在尾部之外。

模拟补充：在同 metadata 下构造可证的文件间隙、查询上界恰好落在下一文件之前及相等边界；同时用全范围命中场景检测多做比较的成本。记录避免的 TableCache::NewIterator/文件打开数，而不只报告 Seek 次数。

### 13.2 消除全版本构造/状态中的无效字段和读取

当前 `AllVersionsIteratorImplBase::oldest_lsn_` 在构造时取得并断言，析构时重置，当前实现未用于 FindValid 的可见性判定。`last_valid_key_` 当前仅 clear/赋值，实际同 key 比较使用 `last_valid_user_key_`。

index 路径可消除这些无效读取/赋值；不删除 GaussDB 原来的 oldest-lsn 计算、事务保护或其他使用者，不以“字段未使用”为理由删除普通事务迭代器的 snapshot/callback 输入。变更前重新全仓核实用途，其他 CF 行为保持不变。

这属于确定的重复工作消除，但单项成本可能很小，不把它描述成主要吞吐来源。

### 13.3 复用 FindValid 已完成的精确字节匹配，减少墓碑重复比较与复制

当前 FindValid 已对每个版本做 lower-bound 字节前缀检查；如果当前 user key 长度恰好等于 lower-bound 长度且检查通过，就已经证明它与下界 bytes 完全相同。上一条保存的删除 key 若也具有相同证明，两者相等不需要再执行完整 KVPack Compare。

实现必须只复用已经发生的检查，不为所有不同 key 额外插入一次 memcmp；短前缀、多 key 范围、长度不同或缺失证明时保留原 Comparator。字节不同但 Comparator 相等的 key 不能通过此证明推断为不相等。

`KeepLastValidKey` 目前通过 `user_key.ToString()` 产生临时字符串再赋值。改为复用 iterator 自有 string 的容量；连续墓碑属于已证明相同 user key 时只更新删除状态，不重复复制 user key。跨 key 时仍保存拥有内存的副本，不能借用会被 Next 覆盖的 DATA scratch。

不缓存 CSN，不跳过任何 aborted/committing 检查，不合并不同删除的 xmin/xmax，不修改首有效版本的选择。

模拟补充：同一个完整 index key 上有 1/8/64 个内部版本、连续墓碑、aborted 删除和提交删除交错；分别统计 Comparator 调用、key 复制与分配，以及输出 VersionEntry。普通单 Put 的主负载必须没有新增逐版本 hash/比较工作。

### 13.4 用当前 Version 的现成数量为合并子迭代器预留空间

`MergingIterator::children_` 是 vector，逐个 AddIterator 可能多次扩容。同一次构造已经持有 SuperVersion，可从现成计数得到 memtable、live immutable、L0 文件和非空 L1+ level 的数量，不需扫描 SST 或新增计数器。

只对 index 用户迭代构造传递容量提示，沿用原 MergeIteratorBuilder/MergingIterator；不是第二套合并器。需要同时核对 point/range 子数组的索引与 sentinel 绑定，不能因 reserve 使指针失效。容量以实际构造规模为准，不按所有文件数为 L1+ 预留，不遍历所有 key，也不新增全局常驻容量。

如果常见构造只有少量子项、预留增加了内存或 CPU，则不纳入最终实现。无需给通用 Next/Seek 添加新分支。

### 13.5 准确传递已经物化 value 的状态

`LevelIterator::NextAndGetResult` 当前用 `!allow_unprepared_value_` 作为保守结果，代码注释明确指出它可能额外触发一次 PrepareValue。可在 index 用户路径复用下层已经返回的 IterateResult/物化事实，省掉重复 PrepareValue 调用。

必须区分真实 DATA value 已物化、INDEX first-key 延迟读取、range sentinel 和文件切换；不能为了标记 prepared 提前读取 DATA。不增加每条记录的新探测；若无法直接取得原生结果，此项不做。主收益是长/短范围访问的小型冗余消除，不是新 key 唯一性校验的首要优化。

### 13.6 修订后的实施优先级

1. 方案一、二与 13.2：构造冗余与锁获取路径，覆盖冷目录入库。
2. 13.1：验证新主键有界查询能省掉的文件工作，以及全命中情况下比较成本；通过才启用。
3. 方案三：复用现有目录，严格分开冷目录和热目录结果。
4. 13.3、13.4：针对删除历史与每次构造的分配成本，各自独立归因。
5. 13.5：已有结果状态传递的补充清理。

不新增 L0 路由、通用懒加载代理或唯一性结果缓存。需要改 GaussDB 主键锁/发布协议、或者需要复制一套原生迭代器才能做到的扩展，不进入本轮。

## 14. 本轮实现与验收记录

冻结对照为 `62401d0e766d131a451a4cb461ded05682662106`，独立 worktree 为 `/home/cky/h-rocksdb-iterator-baseline-20261025`。此前仅有本文这一份未跟踪修改，已保存原文。生产代码不提交；对照只接入同一份模拟器和构建目标，不接入候选生产修改。

当前已实现方案一、二、三以及 13.1—13.4。13.3 的字节相等证明只在同一次 FindValid 内复用，不跨 Next/Seek 保留；因此不会在调用者修改 bound 后使用失效证明。13.4 只预留原合并器的 children vector，不新增独立索引。

13.5 经接口核对不实施：跨文件 SeekToFirst 后原生接口不直接提供当前 value_prepared；为了少一次保守 PrepareValue 而引入新的虚拟查询、通用状态字段或提前读取 DATA，不符合该项“直接复用原生结果，否则不做”的条件。

新工具为 `tools/index_iterator_bench.cc`，配置、计数及各阶段 JSON 输出进入原始日志。40M 初始分布明确为 warehouse 100、district 1000、customer 3M、item 100K、stock 10M、orders 3M、new_order 900K，其余为每订单 10 行的 order_line；这是可复现的 index 投影数据集，不声称等于附件缺失的 CSV 生成器。8 个角色各 8 个 metadata，共 64 个域。

Locations 使用 C++ mt19937 固定 seed 复现相同的 w/d 分布和写删对应关系，不声称与 Python Random 输出逐位一致。stock 找行采用固定的连续 300 个 item 窗口；该局部性与上层随机窗口并不完全相同，不将其成绩解释成整个 SQL UPDATE 性能。工具分别登记正在运行的 XID 与活跃快照 xmin，新快照取运行 XID 的下界，已有快照一直保护自己的 xmin；oldest-xid 通过事务开始/结束时更新的原子标量提供，避免在每次点读中扫描工具的事务槽位。缺失 c_id 的 orders 扫描与非主键更新仅模拟定位，full_merge 不虚构 index 操作。

集中正确性共通过 128 项引擎测试：13 项 index/原有点读、67 项事务及隔离、15 项恢复、6 项 block、23 项 table、4 项配置。新增用例检查目录只借用不构建、非 index CF 隔离、全版本与控制 CF 差分、回滚与历史、并发 flush/compaction、比较相等但字节不同、CF drop 后旧视图、文件间隙与可变上界、范围墓碑和旧快照。工具另在 Debug、Release、INDEX 进缓存和冻结基线四种构建/配置下通过实际并发插删、xmin 交接、checkpoint/reopen、WAL 崩溃和 prepared 恢复验证。

原生 checkpoint 不包含 GaussDB 的 CSNLOG/two_phase，工具在静止状态关闭源库后另行复制这些事务目录，避免用缺失事务状态的副本测试。前两次未完成的性能基线分别发现工具的 Noop partial-prefix ReadOptions 和快照 xmin 保护错误，已修复并补回归；其原始日志保留但排除出有效比较，冻结 40M 数据没有重建。正式点读为 8 线程合计 40M 次，额外相同的 40M 次预热单独计费，不冒充每线程 40M 次。

有效的一轮为 `baseline-v3.log` / `candidate-v3.log`。冷目录全版本定位 166,837 → 538,228 次/s，普通事务迭代定位 705,131 → 898,010 次/s；全版本构造均值 5250 → 2633ns。混合入库实际新增 key/s 为 60,168 → 103,077；点读 1,694,238 → 1,724,635 次/s。新增、删除、提交、检查结果与 checksum 相同，最新行数 40.32M。原轮所有分项及 CPU 成本见日志目录的 `comparison.md`。

混合入库、删除及最终 drain 总时间 67.130 → 67.595 秒，基本持平，不能将入库阶段的 +71.3% 当作含后台端到端收益。候选自然 drain 后 L0=0、冻结 L0=2，因此热定位与长扫描收益包含文件布局差异；冷目录定位从完全相同的文件布局开始，更适合判断构造优化。双方不为了对齐输出布局额外 CompactRange。

原轮立即接入库的删除阶段下降 16.3%，短时纯写/清理删除也有下降，故只复核这些异常项：工具新增 `prepare_delete`/`delete_guard`，将同一静止入库后 checkpoint 克隆给双方，删除 1.12M key 并各执行 1M 纯 Put/Delete。删除阶段差异缩小至约 1.3%，后台接近；无 CPU 绑定时纯 Put 仍有下降，于是再通过 `pure_guard` 从同一原始新副本直接纯写，双方统一 `taskset -c 0-15` 且逆序运行。Put 569,566 → 560,347 次/s（−1.6%），Delete 571,601 → 557,303 次/s（−2.5%），没有复现此前幅度的下降。保留这些小幅负差异，不把有限轮数的验证描述成所有环境绝对零回退。

最终保留方案一、二、三及 13.1—13.4；13.5 按上述接口条件不实施。没有新生产 option、逐 key 元数据、目录维护或写后台逻辑。日志统一位于 `bench_logs/index-iterator-20261025/`，包含命令、构建、测试 XML、原始性能、OPTIONS、冻结 fixture 标识、源码及二进制 hash；`summary.md` 记录归因限制与异常复核。编译、正确性及性能分开运行，修复后只补必要验收，没有提交代码。

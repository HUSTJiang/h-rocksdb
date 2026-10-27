# Delta 内存生命周期与通用事务路径优化设计

日期：2026-10-27。状态：源码约束下的设计稿，未实现、未编译、未测试。本轮仅在 h-rocksdb 写设计文档，gaussdb-read-reference 只读；没有网络访问或真实 OBS 请求。

本文是当前统一方案，优先级为：**减少 Delta 对 OBS 的使用 → 减少本地落盘 → 提高内存周转并减少内存占用与复制 → 降低 CPU 工作量**。此前的 [引擎优化候选](delta_cudesc_engine_optimization_design_20261027.md) 和 [本地分层方案](delta_local_first_storage_design_20261027.md) 保留作背景；其阶段顺序以本文为准。

## 1. 结论与边界

主方案是把 Delta 从“整张 memtable 统一分配、统一释放”改为“**按关系/CU 的多个小段分配、按读取视图保留、按事务事实回收**”，让上层已经完成 merge 的数据尽快归还可复用页池。正常希望一批数据完成：

```text
access 小批写入
    → 事务缓冲按既有边界发布
    → CU 分段内存中写入、读取
    → access 已有 merge 生成最终 CU / CUDesc
    → access 对精确 Delta key 写事务 Delete
    → 提交与可见性发布完成，旧视图不再需要
    → 回收该段 payload，页面复用于下一批
```

这条路径中的 Delta payload 可以不生成 SST。但这是一条有前提的路径，不能承诺所有 CU 永远只在 RAM：当前 CU 尚未封闭、SQL/merge 事务未结束、旧视图保留、checkpoint 到来、内存预算耗尽都可能阻止它。需要保留的数据先落本地，只有本地容量预算确实不足时才选择存活数据进 OBS。最终列存 CU、外部 TOAST、PG XLOG、MANIFEST/其他 CF 的远端活动分别核算，不能用“Delta SST 不上传”宣称整套系统零 OBS。

实现范围仅 RocksDB。access 的序列化、CU 分配、merge 调度、SQL 提交、唯一性检查调用时点不变。基础方案使用普通精确 Put/Delete，不依赖 GDCT，也不引入新的上层 merge 完成通知。

## 2. 已核对的源码事实

| 事实 | 源码依据 | 对方案的约束 |
| --- | --- | --- |
| 大批插入有直接形成 CU 的分支，并非所有 COPY 都进入 Delta | [批插入分流](/home/cky/gaussdb-read-reference/access/cstore/cudescstreaming/cstore_insert_cudesc_streaming.inl:64)、[普通批插入](/home/cky/gaussdb-read-reference/access/cstore/cstore_insert.cpp:623) | 先区分真实 Delta 到达量，不能以 SQL 总行数代替 |
| 当前插入 CU 按关系/bucket 共享，受行数与字节限制 | [GetV3OptNextCU](/home/cky/gaussdb-read-reference/access/cstore/cstore_htap_buffer_insert.cpp:752) | 当前 CU 工作集按流计数，不按客户端重复相乘 |
| 候选 CU 要满足 `secs > 2` 且已非当前 CU；LSM 下单次选择一个插入 CU | [选择候选](/home/cky/gaussdb-read-reference/access/cstore/cstore_htap_buffer_automerge.cpp:154) | RocksDB 无法提前满足该条件；单次选一个不等于每秒一个 |
| 插入/更新仍在进行可能导致整 CU 本次 merge 被跳过并重新入队 | [扫描判定](/home/cky/gaussdb-read-reference/access/cstore/cstore_htap_am_opt.cpp:1026)、[merge/requeue](/home/cky/gaussdb-read-reference/access/cstore/cstore_htap_buffer_automerge.cpp:394) | 不能只为当前事务直接写入的那几行预算内存 |
| merge 清理写精确 Delta key 的 Delete，逻辑 TID 通常延续 | [HtapMergeCleanCU](/home/cky/gaussdb-read-reference/access/cstore/cstore_htap_buffer_automerge.cpp:624) | 可以从下层既有写入识别回收候选；不能猜整个 CU 已完成 |
| 同 bucket 的多个 CF 共享顶层事务；事务已 DisableIndexing | [事务复用](/home/cky/gaussdb-read-reference/access/kvstore/kv_handle.cpp:141)、[BeginTransaction](/home/cky/gaussdb-read-reference/access/kvstore/kv_store.cpp:637) | 不拆 CF 提交，不把“关闭 WBWI indexing”当作新增优化 |
| 唯一性写入会显式发布事务缓冲 | [TxnPutIfUnique](/home/cky/gaussdb-read-reference/access/kvstore/kv_handle.cpp:300) | 不能跨这些时点延迟发布以凑大批 |
| 普通 entry 连续编码，由 memtable allocator 分配；Delete 追加而非释放 Put | [Add](/home/cky/h-rocksdb/db/memtable.cc:967)、[Ref/Unref](/home/cky/h-rocksdb/db/memtable.h:126) | 只压缩 Delete 或延后 flush 不能实现 payload 快速回收 |
| 普通 immutable iterator 构造遍历全部 memtable | [AddIterators](/home/cky/h-rocksdb/db/memtable_list.cc:214) | CU 剪枝要早于子 iterator 构造才能减少固定成本 |
| checkpoint 主动 flush 传入 CF | [Checkpoint](/home/cky/h-rocksdb/utilities/transactions/gaussdb/gaussdb_txn_db.cc:821) | 尚需保留的记录要具有正常 checkpoint 覆盖，不能仅留 RAM 后报成功 |
| access 只向下传入 redo 的局部副本 | [SingleDBCheckpoint](/home/cky/gaussdb-read-reference/access/kvstore/kv_checkpointer.cpp:136) | 不能假定下层降低返回 redo 就能延缓上层 PG checkpoint |
| CSNLOG 最小保留序号扫描 memtable、immutable 和各层文件 | [全局序号](/home/cky/h-rocksdb/utilities/transactions/gaussdb/db_impl_gaussdb.cc:131) | 新的内存段必须参加最小序号统计与状态保留 |
| 旧版本回收有 PG xmin 对应的下层边界 | [SnapshotChecker](/home/cky/h-rocksdb/utilities/transactions/gaussdb/gaussdb_txn_snapshot_checker.cc:18)、[GetOldestSequenceNumber](/home/cky/h-rocksdb/utilities/transactions/gaussdb/gaussdb_txn_db.cc:905) | 不另造“Delete 提交即安全”的规则 |

附件没有提供 ENABLE_DELTA 定义、全部类型头文件、完整 COPY 执行器和实际部署配置；缺失内容影响具体容量和路径比例，不改变已观察到的接口约束。

## 3. 从 access 推导工作集，不让用户提供一个任意驻留时间

完整推导见 [1 亿行容量估算的 0.5 节](ingest_capacity_estimate_100m_20261027.md#05-从实际代码主动推导同时保留量)。按源码注释的 60000 行容量，单表 100 个活跃 bucket 的当前 CU 插入位置容量约 600 万，三张表各 100 个 bucket 约 1800 万。它们不包含已封闭 CU 积压与多版本。多客户端共享这些分配槽，不再乘客户端数。

附件默认 16 客户端、各 100 事务、100 仓库键：整轮 order_line 80 万、orders UPSERT 32 万、new_order 32 万个候选。若有效分流多且尚未时间推进，每流可能只有几千行，许多已提交数据仍停在当前 CU。这是不能只按活跃事务的 19200 个操作目标估算的直接例子。100 仓库键不是 100 个实际 bucket，不能把条件算例写成部署事实。

用不相交集合描述内存中的必要保留记录：

1. 当前插入 CU 中尚需保存的记录。
2. 已封闭但因进行中插入/更新而本次不能 merge 的 CU 记录。
3. 其他排队、正在扫描/构造、消费事务未结束的记录。
4. 已消费但旧读取视图仍可能需要的历史记录。

第五项另计“逻辑上已经可回收，但因 arena、引用或整理延迟还没归还的空间”。优化主要消掉第五项，并减少第二至第四项在下层产生的额外成本；不能用下层缓存策略凭空消掉上层必须保留的记录。

长期稳态可用 `Delta 到达字节率 × 平均实际保留时间` 做交叉核算，但保留时间由上述阶段决定，填充、排队和事务执行可能重叠，不能把一组猜测的延迟简单相加。峰值要同时覆盖长事务、队列长尾与旧视图，不能只用稳态均值。

## 4. 内存结构：CU 目录、小段与可复用页池

### 4.1 分配与索引

按 `(dbid, relid, CUID)` 定位一个 CU 目录项，一个 CU 可有多个 generation/小段。每段包含连续 payload 页、小型有序的 offset/eventseq/internal-version 索引、序号范围与引用状态。全局目录按真实 comparator 维护可迭代顺序；局部索引始终支持有序查找，不等到 freeze 才突然补上全部排序工作。

当前 [28 B Delta key](/home/cky/h-rocksdb/delta/delta_key.h:18) 可提供分组信息。初期继续提供 MemTableRep 需要的标准 entry 编码，避免同时重做所有 Get/Iterator 解码器；已证明的顺序追加可以走低比较成本路径，乱序、同 key 重写和并发写仍进入正确的有序索引。共享前缀的进一步编码是后续候选，不能在第一阶段假定免费兼容普通 entry 指针协议。

段大小按内存预算和复制成本选择，不要求“一段恰好一个 CU”。payload、局部索引节点与返回的标准 entry 要一同遵守段所有权；只把 value 放到页池、索引节点仍全部放进不能独立回收的长寿命 arena，会残留相同问题。小 CU 可共享分配页时，必须保留逐组所有权与可拆分回收能力，否则重新形成“一个存活小 CU 钉住大 arena”。为降低管理成本，可以同寿命分组，但不能据相邻 CUID 假定寿命一定相同。

**内存段封闭仅表示该分配段不再写入，不表示 GaussDB 的 CU 已不再使用。** 同 CU 后续到达的写入、更新和回放记录创建/加入新的段；目录覆盖这些段，不能拒绝晚到写入或提前宣布 merge 完成。

### 4.2 读取生命周期与所有权

段的 payload 由段/页池拥有；目录、读取视图与实际返回的 Slice 分别持有正确引用。Get、PinnableSlice、普通/反向/范围/all-version iterator、flush 和回放不得保存已经回收的 entry 指针。

仅对“iterator 当前访问的段”加 pin 不充分：iterator 后续还可能访问尚未到达的段。读取视图要通过目录版本或等价 lease 保留其范围内仍可能需要的记录；有界 CU 扫描只需持有所需候选，无界长扫描可能保留很大范围，这是实际约束。不能承诺分段后所有旧 iterator 都不再阻挡回收。

物理引用归零和 MVCC 不再需要是两个独立条件。旧版本不能靠没人正在解引用就删除；反过来，版本语义已允许清理，也要等既有指针生命周期结束才能复用页。

### 4.3 页池与预算

归还的页先进入有界复用池，下一批复用，减少每行分配和频繁申请/归还大块内存的 CPU。池的空闲容量也计入全局预算，设高水位后归还系统；“可复用”不等于 RSS 已降低。

预算涵盖多个 bucket DB：有效 payload、局部索引、历史版本、被 pin 页、空闲池、事务缓冲、GC/扫描 scratch 与必要缓存。不采用“每 CF 配得下，所以进程一定配得下”的估算。分片锁可以降低竞争，但不先引入复杂跨 NUMA 迁移策略。

## 5. 消费后的安全回收

### 5.1 回收依据是已收到的精确写入与事务状态

access 已发出的普通事务 Delete 是候选入口。回收至少满足：删除及相关写入的事务状态已确定、相应可见性发布已完成、PG/下层 snapshot checker 允许、native snapshot 和事务/未提交缓冲/派生读取视图不再需要旧记录、所有实际指针引用均已释放。unknown、in-progress、committing、prepared 的情况保守保留。

事务提交的 pre-release callback 执行中不能立即释放 payload；它可能早于整个写入的最终发布。清理任务在可以证明发布完成之后生效，不在 CSNLOG/DB 全局锁内逐行做回收。

### 5.2 三种情形

| 情形 | 候选处理 |
| --- | --- |
| Put 与其后有效 Delete 都只在内存，且能证明没有更低层需要被遮蔽的旧版本 | 达到所有安全边界后，可一起省去 payload 和这对冗余记录，整段空时归还页面 |
| Put 已经在本地/远端 SST 或更早段中 | 可以回收不再需要的 RAM payload，但必须保留有正确序号/事务语义的遮蔽信息，直至旧层同 key 也能安全清理，防止旧值重新可见 |
| 段里仍混有存活记录或旧视图 | 保留所需版本；在回收收益足够高时，仅把存活记录复制到新的 RAM 段，或因预算/checkpoint 落本地 |

初期最有价值的快路径是第一种，所有权及覆盖范围由段目录/写入来源账本证明；不能对每条 Delete 都跨全部 SST 查询以换取一个昂贵的“是否 RAM-only”答案。覆盖证据不足就按第二种处理，保留正常 Delete。绝不使用“Put 数等于 Delete 数”作为整 CU 安全删除证据。

事务结束、读取 lease 释放和安全边界推进可把相关段加入候选队列；每段去重，按收益/年龄做有界维护。避免每条 Put 都扫描全库或全部 snapshot。对部分存活段设置最低回收收益，控制反复复制，度量复制字节而非只度量释放字节。

### 5.3 不把现有 MemPurge 当作完整答案

[MemPurge 入口](/home/cky/h-rocksdb/db/flush_job.cc:383) 受写满 flush、开关/决策器和非 atomic flush 等条件限制；[其主体](/home/cky/h-rocksdb/db/flush_job.cc:500) 从所选 immutable 输入重建新 memtable。如果旧 Put 在输入中、Delete 仍在未选中的 mutable 中，它并不能自动把两者抵消；旧 arena 的既有引用仍然存在。

可以复用它的 CompactionIterator/snapshot 语义，但需要跨段可见的精确版本覆盖和独立所有权。只启用 experimental_mempurge_threshold 或把 write buffer 放大，不足以实现本方案。

## 6. 内存压力与本地/OBS 兜底

内存压力下先回收已证明无用的段，再选择回收收益高的部分存活段做有界 RAM 整理；仍超预算则写本地存活 run/SST。优先保留短期内可能被消费的工作集属于启发式策略，不是“保留 N 秒就一定 merge 完”的保证。

RocksDB 没有收到上层当前 CU 状态的完整接口，不能凭最后一次写入时间或 CUID 跳变证明 CU 已封闭。推测只影响缓存/落盘优先级，不影响可见性或回收判定。

必须留出有界的推进预算：Delete/控制元数据、CUDesc 写入、commit/rollback/checkpoint 和 GC scratch 仍需分配空间。如果先把所有写入一起阻塞，merge 的 Delete 与提交可能也无法推进，恰好阻止内存回收。按 CF/操作及已有事务状态管理预算，不依赖新增的“上层 merge 线程”标志，也不能给某类请求无限豁免。

单个很大的事务可能还要继续 Put 才能到达 COMMIT；有限 RAM 下不能让它只等待自己提交后释放空间。此时允许本地落盘是正常推进路径。针对这种约束，单纯扩大内存等待时间不是完整设计。

本地预算也不足时，先整理已无用记录，再选择仍需保留的输出写 OBS，不因到达固定 L2/L3 就强制上传。较冷的旧视图历史、长期未消费数据通常比即将回收的短期工作集更适合作为候选，但不能承诺下层精确预测未来 merge 时点。

## 7. checkpoint 与版本/日志边界

### 7.1 必须纠正的假设

`GaussdbTxnDB::Checkpoint` 会 checkpoint CSNLOG、flush 多 CF、处理两阶段事务并发布 manifest。access 的 SingleDBCheckpoint 把 worker 的 redo 拷贝到局部变量再调用；下层修改该局部值并没有在所示代码中回传 PG checkpoint 决策。因此不能只在 RocksDB 中“保留更老日志、返回更老 redo”，就声称所有 Delta 都可以跳过 checkpoint flush。

现有 [flush 选择输入](/home/cky/h-rocksdb/db/flush_job.cc:301) 还会推进 VersionEdit 的 LogNumber。不能假装没有输出就等价完成 flush，也不能因为某个 CU 已回收就越过其他未覆盖 CU 的日志范围。

### 7.2 本方案的处理

保留既有 checkpoint 契约。在边界前先做有界安全回收；仍必须保留的记录与版本通过正常本地 SST/checkpoint 输出覆盖，处理普通事务、未提交/prepare 状态和既有错误传播。无需等待所有 CU merge 完，也不把 checkpoint 变成全库无限 GC。

真正“整周期只在 RAM”的 CU，是在强制覆盖边界之前已经安全退休的 CU；checkpoint 到来时仍存活的数据会落本地。并发新写入按既有 flush/日志边界处理，不需要停住全部入库等待未来 merge。

分段改造必须维护保守的最小存活序号，并接入 `ComputeGlobalNonZeroSmallestSequenceNumber`、CSNLOG 截断、未提交/prepare 跟踪以及 flush 的完整前缀覆盖关系。释放 payload 本身不授权修改 LastPublishedSequence、NextLogNumber 或上层 redo。状态记录何时能删要继续服从既有覆盖协议。

## 8. 通用事务路径：优先降低大对象与逐条状态工作

### 8.1 保持批次语义，内部用 sequence 范围

[CommitPreReleaseCallback](/home/cky/h-rocksdb/utilities/transactions/gaussdb/callback.cc:59) 把保存的 sequence 范围展开成 vector；[AddWritten](/home/cky/h-rocksdb/utilities/transactions/gaussdb/gaussdb_txn_db.cc:494) 也创建 vector/iota。[CSNLogSetCommitSeqNo](/home/cky/h-rocksdb/utilities/transactions/csnlog/csnlog.cc:56) **已经按页分组**，所以新增点不是重复实现分页，而是保留现有范围表示直到分页写入，避免先逐项展开再分组的内存写入与分配。

范围只涵盖真实已分配给该事务/子批的序号，不合并夹着其他事务的空洞；sequence 数量也不等于 SQL 行数。初期不改 WAL 格式与 savepoint 的逻辑映射，处理写入、prepare、commit 和 abort 的相同状态覆盖。现有原子发布和等待规则不变。

### 8.2 稳定状态缓存与短期页提示

[all-version 扫描](/home/cky/h-rocksdb/utilities/transactions/gaussdb/utils/all_versions_iterator_impl.cc:133) 为条目查询 CSN。对 terminal committed/aborted 状态设置有界的 iterator 局部缓存，或复用短期状态页定位，减少重复锁与解析。全局缓存需要考虑序号身份/DB 生命周期和 CSNLOG 截断，不以裸页地址长期命中。

不永久缓存进行中/committing/unknown，不把“对 snapshot A 可见”当作对 B 可见。all-version/唯一性入口还需要实际 xmin/xmax/CSN 等状态，不能只返回一个 cached-visible 布尔值替代。

### 8.3 事务与 iterator scratch 的有界复用

[FlushWriteBufferToDBInternal](/home/cky/h-rocksdb/utilities/transactions/gaussdb/gaussdb_txn.cc:463) 在发布后清空并重新初始化 batch；[InitWriteBatch](/home/cky/h-rocksdb/utilities/transactions/transaction_base.h:285) 调用 Clear；[WBWI Clear](/home/cky/h-rocksdb/utilities/write_batch_with_index/write_batch_with_index.cc:174) 会重建索引内部结构。即使 access 已 DisableIndexing，也需检查剩余容器/arena 的固定重置成本。

候选为事务内复用序列数组、编码 scratch、轻量目录/iterator 构造内存，并限制超大事务结束后的保留容量。所有借用原 batch 内存的视图、active iterator、savepoint 与事务内读写语义继续有效；不跨读取视图复用旧 snapshot/bounds/callback。

已存在 WriteImpl 和 manifest 的组提交机制。优先消除组内重复工作，不能另加一层凑批延时后声称免费增益。`std::function`/小对象调用微调排在上述分配、复制、状态展开和扫描成本之后。

## 9. 加快 access 已有 merge：更早剪枝、更少逐条解释

有明确关系/CU 边界时，先从内存段目录、文件 key 范围/摘要选出候选，再创建子 iterator。现有 all-version upper bound 已下推，改进目标是避免先构造全部子 iterator 再 Seek 空范围。

现有 [DeltaCUIDCollector](/home/cky/h-rocksdb/delta/delta_cuid_collector.cc:12) 是序号/GC 摘要，不是完整 CU→文件→块目录。初期使用足以证明不相交的内存段/CU 范围与文件边界，保守处理重叠 L0；只有确有收益时再增加块级目录。历史文件、目录缺失、无法识别的 key/bounds 都走普通路径。

读取过程中复用已解析的 CU 前缀与稳定事务事实，在现有逐条 API 下有界预取，不冻结未来会变化的事务状态。事务内 WriteBatch overlay 继续参与 Delta iterator；native iterator、反向扫描、all-version、查询未指定 CU 范围的情况均保留语义。

CUDesc 先使用不可变 SST 位置/原始记录缓存和独立小预算，继续执行请求可见性检查。普通 Get、all-version 唯一性检查和范围入口都要覆盖；不缓存一个无视事务视图的“最新 CUDesc”。Index 不随 Delta merge 一同删除，其写入和唯一性路径通过通用事务优化受益。

## 10. 本地输出的接入细节

数据放置的基础接口见 [本地存储方案](delta_local_first_storage_design_20261027.md)。在 RocksDB 内同时持有原传入 FS 与本地 FS，并使创建、读取、验证、删除、枚举和版本发布的位置一致；不全局替换 access 保存的 Env，也不依赖改 cf_paths 自动绕过 OBS writer。

另一个必须处理的入口是 [KvStoreEventListener::OnCompactionCompleted](/home/cky/gaussdb-read-reference/access/kvstore/kv_event_listener.cpp:35)：它将 compaction 退休输入转成 OBS 的延迟删除记录。仅把 SST 写本地而原样调用它，仍可能产生不必要的 OBS 请求。

需要在 RocksDB 内为已识别的 GaussDB 接入路径提供文件生命周期适配：本地维护的退休文件由本地生命周期管理；传给该外部延迟删除逻辑的文件集合仅含真正的远端退休对象。通用统计、错误与其他监听者的完整事件保留，不通过无条件屏蔽全部 listener 来绕过。具体识别与事件分发是实现前的接口审查项，不能假定仅凭现有公开类型即可随意过滤所有 listener。

独立进程的 secondary/CVW 必须能按自身文件可达范围读取。介质可靠不等于独立节点共享同一本地目录；在没有本地共享/复制可达性的部署中，不能宣称普通本地文件已经透明满足所有读者。只改变 RocksDB 时，这是一项部署适用条件，需要限定本地驻留范围或提供下层可用的文件发布方式，不能靠跳过 reader 解决。

## 11. 选择次序与被排除的捷径

| 顺序 | 设计包 | 直接目标 |
| --- | --- | --- |
| 1 | 普通精确 Delete 驱动的段生命周期、独立页所有权、MVCC/指针双重回收边界、全局预算与推进预留 | 让可消费 CU 真正归还内存，减少后续落盘与复制 |
| 2 | 本地 flush/checkpoint 与文件生命周期路由，完整序号/状态覆盖 | RAM 留不住时保持推进并减少 Delta 远端输出 |
| 3 | CU 候选剪枝、连续扫描、稳定状态复用 | 缩短下层扫描与清理部分的保留时间 |
| 4 | 通用事务范围状态 API、scratch 复用及批内重复工作消除 | 降低三个 CF 共有的分配、内存写和 CPU |
| 5 | CUDesc 不可变定位缓存、必要时 Delta 紧凑内存/SST 编码 | 进一步降低元数据和长驻留成本 |

顺序说明语义依赖与收益方向，不表示当前已证明 CPU 热点排序。段生命周期与本地输出是同一方案的相互兜底部分，不能只上线无限保留 RAM 的前半段。具体实现时仍应分小步形成可审查变更；本轮不实施或运行验收。

不选以下捷径：只放大 memtable；只优化 GDCT Delete 容器；固定 L0/L1 本地后自动深层上传；按照 CU ID/固定 TTL 丢记录；把 SQL COMMIT 或 CommandCounterIncrement 当作 merge 事务已全局安全结束；通过省略 checkpoint flush 或忽略错误减少延迟；以每秒写入速率的猜测代替源码工作集。

## 12. 源码层面的设计复核

| 场景 | 设计必须如何处理 | 当前审查结论 |
| --- | --- | --- |
| 多客户端同 bucket | 共享 CU 目录、并发有序索引、独立记录版本 | 容量不再错误乘客户端数 |
| 同 CU 晚到/乱序写 | 可新增 generation，活跃索引始终可查 | 内存 seal 不冒充上层 CU 封闭 |
| Put/Delete 均在 RAM | 证明覆盖、终态发布、安全边界与 pin 后一起省去 | 不需要 GDCT 或 access 新 API |
| 旧 SST 中存在同 key | 保留有效遮蔽信息直至下层一起安全淘汰 | 防止清理 RAM 后旧值重新出现 |
| 长事务/prepare/rollback/savepoint | 现有事务语义保留，不能安全回收时允许本地输出 | 不靠全局阻塞等自己提交 |
| 长 snapshot/iterator | MVCC 与读取 lease 独立保留 | 分段不承诺消除所有长读 pin |
| checkpoint | 必要存活版本本地覆盖，保留全局前缀与 CSNLOG 边界 | 排除“只退 redo 就能永不 flush”假设 |
| RAM 接近上限 | 预留 Delete/CUDesc/commit/维护空间，必要时本地输出 | 避免生产者阻塞消费与回收的闭环 |
| 本地 compaction | 本地回收与远端延迟删除事件分别正确路由 | 排除“payload 本地便自动没有 OBS 请求”假设 |
| 索引唯一性/读己之写 | 保留显式 buffer 发布与 WB overlay | 不拆分上层事务与可见性边界 |
| 未识别格式/旧文件 | 普通结构与保守候选路径 | 不能按相似名称套用 Delta key 布局 |

本次复核纠正了三项容易产生错误方案的假设：活跃事务行数不是全部保留量；追加 Delete 不释放 arena payload；只修改返回 redo 或文件路径不能分别保证 RAM checkpoint 和零 OBS 事件。

将来获准实现后，需要观察的核心量是：按 CU 数及字节分别计算的全 RAM 生命周期比例、Delta payload 的 OBS 字节/请求、本地落盘字节、已逻辑删除但未释放字节、视图 pin 字节、页池空闲字节、每输入字节的复制量、merge 各阶段保留时间，以及全路径 CPU/行。指标定义于此，不表示已运行采样或测试。

没有上层运行环境时，源码不能给出持续入库速率、真实有效 bucket 数、ENABLE_DELTA 实际分流比例或旧视图时长，因此也不能据此保证超越本地原生列存。这些不确定项影响收益量级；方案中的事务与回收约束仍必须成立。

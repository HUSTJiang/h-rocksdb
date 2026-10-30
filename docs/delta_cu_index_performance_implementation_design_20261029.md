# Delta CF CU 索引与批量消费性能设计（重写版）

更新日期：2026-10-30。本文件描述当前唯一保留的实现方案、实现边界、验证结果和性能验收结果。实现只修改 RocksDB 内部，不修改 GaussDB access 层，不访问网络或真实 OBS，不改变原事务、WAL、CSN、snapshot、prepare/recovery 和错误语义。

## 1. 目标与结论

Delta 的 key 已经包含 `dbid/relid/cuid/offset/event`。方案利用这组稳定边界，把高频的逐 key 查找、逐 key 删除历史和重复墓碑展开，收敛为 CU、offset 页和 event/sequence 消费 span，同时复用原 MemTable、Version、SST、AllVersions 和 Compaction 流程。

当前保留的目标是：

- 普通 COPY 写入按 CU 复用目录、页和批次上下文，直接定位 offset；
- 精确消费按 event/sequence 聚合为 span 或 bitmap，避免为连续消费保留逐行删除树；
- RAM、SST 和 compaction 使用同一套精确消费事实，不把提示当成事务权威；
- 消费页、同 SST 数据块范围和原 block cache 只按需建立，并在不满足证明条件时回退原路径；
- 所有额外状态服从原生命周期和有界预算，不建立永久 per-key owner、第二份主索引或后台全量维护。

本轮 6000 万行验收显示，当前 CU 候选总用时 124.745 秒，干净原生基线总用时 280.830 秒，候选吞吐约为原生的 2.25 倍；主要收益来自消费 span 直通 flush/compaction 和 CU memtable 写入路径，而不是普通全量扫描本身。

## 2. 真实调用边界与固定负载

GaussDB 的生产路径以 `TxnPut` 连续写入，一个批次最后一条记录触发显式 flush；merge 在 COPY 提交后按 CU 使用 AllVersions 范围读取，保存精确 key，再通过 `TxnDelete` 消费。当前模拟负载只复现这组 RocksDB 调用边界，不模拟 PG 执行器和其他业务 CF。

固定验收负载为 60,000,000 行：每 CU 60,000 行，每个 COPY 4 个 CU，4 writer、4 merger，200B value，`protection=8`，`DisableIndexing + SetSnapshot`，每提交 32 个 CU 做一次 checkpoint。每行执行 `PutUnlock`；批次末尾执行一次 `FlushWriteBufferToDB`；merge 使用 `readahead_size=0`、`prefix_same_as_start=true`、`auto_prefix_mode=true` 的 AllVersions CU 范围扫描，并逐原 key 删除。所有实现使用相同的操作数量、提交顺序、flush 边界、并发配置和计时终点。

计时从负载开始前开始，到 writer/merger/checkpoint 完成、最终 checkpoint、强制 bottommost compaction、逻辑结果检查和 `PauseBackgroundWork` 完成后结束。计时期间不运行内存采样、磁盘枚举或空间统计；性能只看总用时和吞吐。

## 3. 方案结构

```mermaid
flowchart LR
  API["TxnPut / TxnDelete / 原发布"] --> MEM["Delta CU MemTable"]
  MEM --> CU["有序 CU 目录"]
  CU --> PAGE["稀疏 offset 页"]
  CU --> CONSUME["event/sequence 消费索引"]
  MEM -->|direct consume 条件满足| FLUSH["SST 数据区 + 消费区"]
  FLUSH --> SST["消费页 / CU block anchor"]
  SST --> READ["AllVersions / Get / Iterator"]
  CONSUME --> READ
  READ --> DEL["精确 TxnDelete"]
  DEL --> CONSUME
```

### 3.1 CU 与 offset 内存索引

`DeltaCuMemTableFactory` 显式选择 CU memtable。每个内存代维护一个按 16B CU 前缀排序的目录；CU 内使用 256-offset 窗口和路径压缩 Patricia 目录，只为实际窗口分配节点。窗口内优先使用位置页，复杂或稀疏记录再进入有序 overflow。

记录只保留一份 native entry 和 payload：前 4 条数据可使用 inline 表示；小页从按需 slab 开始，容量不足时扩展或转 overflow；不复制 value、不创建逐行 owner、不预扫 WriteBatch。WriteBatch 内同一 CU 复用 writer、页和保护/序号上下文，切换 CU 或批次结束时一次性收尾。

### 3.2 精确消费索引

每个 CU 的消费事实按 `(event, sequence)` 分组。连续 offset 使用 span，稀疏或高密度空洞范围使用有序 span 集合或 bitmap；相邻批次可在同一私有段中延长，安装时只提交聚合结果。消费索引同时提供精确 history、latest consume sequence 和 coverage proof；proof 只在 source generation、publish sequence、CU、event、sequence 和 offset 范围全部匹配时有效。

消费索引是逻辑消费事实，不替代 CSN、snapshot、XID 或原 internal sequence。无法证明时必须沿原逐 key 判断路径执行。

### 3.3 Flush、SST 与读取

对无范围墓碑、无 paranoid file hash 且满足 direct-consume 条件的 Delta memtable 集合，flush 直接使用 data iterator，并把消费 span 写入独立消费区。消费区按页编码，保留 page fence、entry 数和可选 CoverageHint；普通 data block 仍使用原格式、压缩、checksum、Bloom 和 index。

同一 SST 内，消费页范围和数据块 group 可按 CU 建立有界锚点。命中同一文件、cache-resident 且目标严格落在锚点首末 key 内时，reader 可直接打开 data block；否则回到原 index Seek。跨文件统一 source plan、跨文件生命周期协调和冷 miss 额外请求不属于本方案。

AllVersions 在顺序迭代中复用当前精确消费 span；对满足条件的 Put 直接得到最大消费 sequence/xmax，避免对同一 CU/event 重复查找。CSN、abort、snapshot、prepare 和范围墓碑仍按原逻辑处理。

### 3.4 生命周期与预算

保留当前实现中的本地 SST lifecycle 和实际字节预算；状态随原 memtable、Version、SST reader 生命周期保护，缓存不 pin 旧 Version。热点 CU 源缓存只在实际命中时建立，与现有 block cache 共同计费，不按 DB、bucket 或全库预留固定对象。

## 4. 明确移出的设计

以下内容已从方案中删除，不再作为后续实现目标：

- 普通 iterator 的整 CU barrier 和按 CU 跳过全部普通 iterator；
- 整文件退休、物理文件生命周期裁剪和以完整消费证明直接触发物理回收；
- 大文件级消费页根、跨文件统一消费页根和跨文件源计划；
- 统一 offset 消费单元、真实节点主动回收、固定 stride 页和强制定步长编码；
- 跨页预取、跨文件全局 owning 表、永久 per-key owner/refcount 和第二份事务索引。

这些设计需要跨源完整性证明、读者状态维护或额外失效协调；当前负载的收益不足以抵消结构、空间和正确性成本。页级 CoverageHint、AllVersions span hint、同 SST block anchor 和普通回退路径继续保留。

## 5. 实现闭包

| 模块 | 状态 | 当前行为 |
| --- | --- | --- |
| CU/offset 主索引 | 已完成 | `memtable/delta_cu_rep.cc` 提供 CU 目录、窗口页、overflow、inline entry 和原 comparator 判重 |
| 批次复用与发布 | 已完成 | WriteBatch decoder、MemTableInserter 和 CU batch context 复用 writer/page，保持原 sequence、保护、错误和发布边界 |
| RAM 消费索引 | 已完成 | `memtable/delta_cu_consume_index.*` 提供 span、bitmap、精确历史、latest sequence 和 coverage proof |
| SST 消费格式 | 已完成 | `table/block_based/delta_cu_consume.*` 提供消费页、范围查找、点历史查找和 checksum/cache 读取 |
| Flush/compaction 直通 | 已完成（准入条件） | 满足 direct-consume 条件时写消费 span；范围墓碑、paranoid hash 等不适用情况回退原展开路径 |
| AllVersions 直达 | 已完成 | RAM/SST 消费 span hint 可直接选择最大消费 sequence/xmax，证明失效时回退原 CSN/逐 key 逻辑 |
| CU block 定位 | 已完成（同 SST） | 复用原 block reader、index、cache 和 key fence；仅 cache-resident 且边界明确时跳过重复 index Seek |
| 生命周期预算 | 已完成 | 本地 SST lifecycle、共享 cache charge 和 reader lease 遵循原 Version/reader 生命周期 |
| 跨文件统一消费计划 | 已移出 | 使用原文件枚举和 source 路由 |
| 整文件退休与大文件消费根 | 已移出 | 不实现、不作为验收项 |

主要源码入口为 `memtable/delta_cu_rep.cc`、`memtable/delta_cu_consume_index.*`、`table/block_based/delta_cu_consume.*`、`db/flush_job.cc`、`db/builder.cc`、`table/block_based/block_based_table_builder.cc` 和 GaussDB AllVersions 实现。

## 6. 正确性验证

基础正确性闭包已完成，覆盖 CU 目录和消费单元、RAM/SST 历史、flush/compaction、snapshot、savepoint、prepare/commit/abort、WAL replay、checkpoint/reopen、跨文件与 tiered 路由，以及部分消费、消费后新写、旧读 xmax、范围墓碑和恢复路径。

验证汇总：Delta CU 45 项、Delta lifecycle/tiered 95 项、db_basic 241 项、db_flush 59 项、db_memtable 4 项、WriteBatch 24 项均通过；非性能 CTest 实际运行 1035 项，其中 1033 项通过。剩余 2 项为既有环境基线差异：`DBTest.PurgeInfoLogs` 和 `DBTest.CreationTimeOfOldestFile`。`c_test` 已通过。性能测试不纳入上述正确性计数。

## 7. 性能验收

三种实现使用同一 60M 负载、相同线程/批次/事务/flush/checkpoint/compaction 终点；自动 compaction 保持默认开启。

| 实现 | 构建与配置 | 总用时 | 吞吐 | 结果 |
| --- | --- | ---: | ---: | --- |
| 当前候选 | 当前改造树，`DeltaCuMemTableFactory` | **124.745 s** | **480,983 行/s** | `data_errors=0` |
| GDCT 对照 | `port/delta`，真实 GDCT flags，SkipList | **245.116 s** | **244,782 行/s** | `data_errors=0` |
| 原生基线 | 干净 `4ef9bb2068e516d59f7524a9f37d4f7b6f9c9ad3`，零源码改动 | **280.830 s** | **213,652 行/s** | `data_errors=0` |

当前候选相对原生基线总用时下降 55.6%，吞吐约为 2.25 倍；相对 GDCT 总用时下降 49.1%。阶段数据表明：

- 写入、merge 主阶段为 122.53 s，原生为 162.51 s，CU memtable 的直接定位、批次复用和消费索引安装带来约 24.6% 改善；
- 最终排空、checkpoint、强制 compaction 和逻辑校验为 2.22 s，原生为 118.32 s，消费 span 直通和消费区格式避免了逐条删除记录的最终展开与清理；
- 当前候选的 AllVersions 扫描 CPU 并未单独变快，因此端到端收益主要来自写入表示和消费/compaction 路径，而不是把全量扫描复杂度虚构为 O(1)。

原生基线的名称按用户指定定义为上述干净提交；此前当前改造树切换 SkipList 的结果不再作为原生基线。GDCT 对照使用独立临时适配器链接 `port/delta` Release 构建，适配器未写入主仓库；三者日志仅作为验收凭证集中保存在 `bench_logs/delta-cu-acceptance-20261030-current-load-60m/`。

## 8. 后续边界

当前实现可继续做局部成本优化，但必须保持以下约束：不关闭自动 compaction，不通过调大 memtable 或其他参数对测试过拟合，不恢复已移出的整文件退休、大文件消费根或普通 iterator barrier，不为每 key 增加 owner 或旁路索引。任何新优化必须先说明其减少的真实工作、额外空间和失效边界，并在大型模块级变更后再运行正确性验证；性能验证只使用固定负载和固定配置。

## 9. 后续优化方案与执行计划

当前候选的最终排空阶段已经从原生基线的 118.32 秒降至 2.22 秒，后续重点转向 122.53 秒的写入与 merge 主路径。优化必须优先复用现有 CU、页、消费 span、SST 消费页和 block anchor，目标是减少真实操作、重复判断和同步成本，不进行跨层重构。

### 9.1 第一优先级：消除 merge 扫描瓶颈

当前候选的 merge 扫描 CPU 约 80.2B ns，略高于原生的 76.2B ns，是当前最明确的剩余瓶颈。计划如下：

1. 在 `AllVersionsIteratorForDelta` 中保留已经验证的 CU/event/sequence span 游标，使同一消费 span 内的连续 Put 直接复用最大消费 sequence 和 xmax；只有跨 span、跨来源或版本条件变化时才重新查询。
2. 将当前 span hint、RAM consume index 和 SST consume page 的命中判断合并为一次有序游标推进，避免同一行重复解析 28B key、重复提取 CU/event/offset 和重复构造 Slice。
3. 对连续短页增加页内 ordinal 游标和边界缓存；页内顺序推进时不重新查 Patricia 根、map/vector 或全局 generation。页边界、event 变化、snapshot 变化和证明失效时回退现有精确路径。
4. 对消费页 `RangeSet` 的 prefix envelope、bitmap 和 span list 使用单次定位结果，避免先做范围查找再做重复成员判断。不能以 hint 替代 CSN、abort、snapshot 或 internal sequence 校验。

这些改动只增强现有 reader 和 hint 能力，不建立第二份消费事实，也不改变 AllVersions 的返回顺序和错误传播。

### 9.2 第二优先级：降低逐 key Delete 安装成本

当前删除 CPU 约 51.1B ns，主要成本来自生产调用仍逐 key 执行 `TxnDelete`。计划在已有消费索引上增加事务局部的轻量上下文：

- 连续删除使用同一 CU writer、同一 event/sequence 组和同一私有 span，避免每个 key 重新定位 CU、获取根和加锁；
- 对连续 offset 只更新 span 的末端和校验，批次结束、CU 切换、event/sequence 变化或错误时一次安装；
- 对稀疏删除沿用已有 span list/bitmap，自适应选择不能证明连续时的原精确路径；
- 保留每个 `TxnDelete` 的顺序、重复 internal key、保护校验、错误和回滚语义，不把事务删除改成 `DeleteRange` 或隐式批量提交。

该优化只减少索引安装常数，不改变上层调用次数和事务可见性。

### 9.3 第三优先级：降低 CU 写入常数和冗余操作

CU memtable 写入已经比原生快约 24%，后续只做局部写法优化：

- 在现有 `EncodeEntry`/batch context 中一次解码固定 28B key，并复用 CU、window、page、event 和 offset 结果；
- 合并重复的 length-prefixed Slice 构造、`memcpy`、atomic load 和页边界检查；
- 对同一 WriteBatch 的连续 CU 记录继续复用 writer/page，不新增预扫描或第二次排序；
- 将常用的 16 位位置页、前 4 条 inline entry 和连续 slab 路径整理为无分支或少分支快路径，复杂页仍走现有 overflow；
- 仅在 codec、key 长度和 comparator 条件已经确定时启用固定布局快路径，异常 key 立即回退原实现。

不复制 value、不引入每行对象、不把保护验证移到安装之后，也不通过改变 memtable、SST 或 compaction 参数获取收益。

### 9.4 第四优先级：减少 pipeline 同步和无效唤醒

当前三个阶段 CPU 之和与进程 CPU 之间仍有明显差额，应检查已有 writer/merger pipeline 的条件变量和 flush ticket：

- 合并重复的状态通知，避免每个 CU 同时唤醒无关 writer/merger；
- 让已满足条件的线程在一次锁持有期间完成状态读取和下一步预约，减少反复加锁/解锁；
- 检查 commit、flush、checkpoint 的串行点是否存在无效等待或重复状态发布；
- 只优化实现中的同步常数，不放宽提交顺序、消费可见性、checkpoint 边界和固定负载调度。

该项必须以代码路径和锁等待证据为依据，不能通过改变 writer/merger 数量、checkpoint 周期或负载顺序制造收益。

### 9.5 允许的局部索引增强

在确认现有命中率不足后，可以增加以下小范围能力：

- CU 页根保存已经验证的 event/sequence/offset 边界和下一页游标；
- SST 消费页保存实际 page group 的首末 CU 和快速分区位置；
- 同 SST block group anchor 记录一次已验证的真实 data block handle，并在文件身份或边界变化时失效；
- 为 span hint、页范围和 block anchor 增加关闭状态下的命中/回退计数器。

新增字段必须按实际字节计费，不能按每 key、每 bucket 或每个空 offset 窗口预分配。冷 miss 不得比原路径多一次必需 I/O；证明不完整时必须回退原权威索引。

### 9.6 诊断、实施顺序与验收

先加入默认关闭的低开销计数器，确认 span hint、消费页、block anchor 和 fallback 的实际命中情况；然后按“merge 游标 → Delete 批量安装 → WriteBatch 常数 → 同步开销”的顺序实施，每次只完成一个大型模块级改动。完成模块后运行一次相应正确性闭包；修改几十行或单一局部函数不运行完整正确性测试。

所有性能比较继续使用固定 60M 负载、固定参数、默认自动 compaction 和统一计时终点。不得调整 memtable 大小、关闭自动 compaction、增加只对测试有效的参数或混用旧阶段成绩。每个模块的验收至少记录总用时、吞吐、data_errors 和阶段 CPU；若总用时没有改善或新增 fallback 成本，保留代码前必须撤销该方向。

## 10. 写入与 merge 专项设计

写入和 merge 共享同一份 CU/event/offset 事实，但使用不同的短期执行状态：写入侧追求批内直接安装和低锁开销，merge 侧追求一次计划、连续推进和最少版本查询。新增状态必须是事务、WriteBatch、CU 或单一 source 范围内的有界对象，不建立全局旁路索引。

### 10.1 写入侧：CU 写入游标和批内安装

在现有 `Cu` 上增加只读/写入热字段，字段只保存最近一次已经验证的状态；在现有 `CuBatchContext` 中复用一个 `WriteCursor`，保存 `cu_state`、`page`、`window`、`event`、`previous_sequence` 和 `pending_consume_span`。cursor 只存在于批次或事务局部，不能成为每行对象。

连续 key 的快路径按以下顺序执行：

1. 在 `EncodeEntry` 入口一次解码固定 28B key，得到 CU、offset、event、sequence/type；后续安装和保护判断复用解码结果。
2. 如果 CU、offset window、event 和记录模式与 cursor 相同，直接推进当前页或延长当前消费 span，不再次查 CU Patricia 根、不再次构造长度前缀 Slice。
3. 只有 CU、window、event/sequence、页容量或 Put/Delete 模式变化时，才关闭 cursor 并重新定位。
4. Put 继续保存唯一 native entry/payload；Delete 只把连续范围追加到事务局部 span，批次、CU 或 event 切换时一次性安装到 `DeltaCuConsumeIndex`。

每个 Delete 仍立即完成 key 合法性、保护字节、重复 internal key 和事务顺序检查；延迟的只是消费索引节点安装，不能延迟 WAL、锁冲突或可见性判断。Put→Delete、Delete→Put、非连续 offset、savepoint、rollback 或错误发生时，先封存当前 span，再沿原逐条语义执行。

### 10.2 写入侧：消费累加器的索引增强

在现有 `DeltaCuConsumeIndex` 之上增加 CU 内部的 `EventRunDirectory`，不引入第二份事实：

- 第一层按 event/sequence 排序，保存 group 的 offset 首尾和 run 起点；
- 超过一个页的 group 才保存页边界和 prefix-max-last，直接跳到可能命中的页；
- 连续删除使用一个可变 `SpanBuilder`，稀疏删除沿用 span list，密集空洞才升级 bitmap；
- 每个 group 保存 `source_generation` 和 `publish_sequence`，CoverageProof 只引用这两个值，不拥有 Version 或文件。

连续 Delete 的安装目标为摊销 O(1)，稀疏 Delete 为 O(log q)，同一 event 的历史查询为 O(log groups + 命中 run 数)。摘要必须能从 authoritative runs 重建；摘要失效时回退现有索引，不允许通过摘要直接物理回收。

### 10.3 merge 侧：一次构建 CuMergePlan

当前 merge 已按 CU 创建 AllVersions 范围，但仍可能逐行重复做 source、消费历史和 CSN 判断。新增事务/迭代器局部的 `CuMergePlan`，保存 CU 前缀、snapshot/xmin/csn 边界、source generation、publish fence、ordered source cursors、consume group cursor、active span、next span 和缓存的 CSN decision。

计划构建阶段只做一次：

1. 使用 CU 前缀和原 Version/SuperVersion 找到必要的 RAM memtable、SST 文件和消费页范围；不枚举不可能包含该 CU 的 source。
2. 对每个 source 取得第一个有效页、块或 consume group，建立有序 cursor；同一 source 内不重复执行相同的 index Seek。
3. 将当前 CU 的 event/sequence groups 与 source cursor 按原 internal comparator 合并，形成一个有序推进器；原 AllVersions 的 CSN、abort、snapshot 和 prepare 检查仍是最终权威。

计划执行阶段按 CU 内 offset 顺序推进：

- `active span` 覆盖的连续 Put 直接复用消费 sequence 和已验证的 CSN 结果，跨越 span 时才切换 group 或查询下一段；
- 消费 Delete 不再展开成逐行逻辑关系，只有存在洞、范围墓碑、来源条件变化或精确证明失败时才走原逐 key 判断；
- 连续 source page 使用 page ordinal 和 data-block cursor，避免每次 `Next` 重新查 Patricia 根、page partition 或 SST index；
- merge 输出的精确删除 key 直接进入事务局部 delete accumulator，保持原 `TxnDelete` 顺序和错误语义，提交时复用写入侧 span 安装逻辑。

`CuMergePlan` 只在单个 CU merge 生命周期内有效。snapshot、source generation、iterator reseek 或并发发布边界变化时丢弃计划，从 authoritative Version 和 consume index 重新定位。

### 10.4 merge 侧：版本判断缓存

对同一 `(sequence, publish fence)` 缓存原 CSN 查询结果和 abort 状态；缓存只在当前 `CuMergePlan` 生命周期内有效。连续记录共享 sequence 时不重复查询；sequence、snapshot、prepare 状态或 source generation 改变时立即失效。

消费 span 使用两级判断：先用 CU/event/offset 范围作候选，再用 sequence、CSN 和原 internal key 完成精确确认。Bloom、CU 前缀或首尾 offset 不能替代成员证明。

### 10.5 写入与 merge 的边界协调

writer 只在 CU writer lock 下修改 RAM index，merge 只读取当前 SuperVersion 允许的 immutable source。flush 将 pending span 转为 SST consume page 后，以新的 source generation 发布；reader 发现 generation 不匹配时放弃 hint/plan，重新从 authoritative Version 和 consume index 定位。delete accumulator 在事务结束、savepoint、错误或 CU/event 切换处封口，避免未完成 span 暴露给其他 reader。

这保留原发布和生命周期规则，也避免引入全局锁、跨文件 owning 或后台重建线程。

### 10.6 复杂度与预期收益

| 路径 | 当前主要成本 | 目标实现 | 预期降低的工作 |
| --- | --- | --- | --- |
| 连续 Put | 每行重复 key 解码、CU/page 定位和页状态检查 | `WriteCursor` 热页直写 | 减少 Patricia、Slice、atomic 和分配常数 |
| 连续 Delete | 每行消费根查找、加锁和 span 安装 | `SpanBuilder` + 事务局部累加器 | 连续删除安装收敛为 O(1) 摊销 |
| CU merge | 每行重复消费历史和 CSN 判断 | `CuMergePlan` + active span | 连续 span 内一次定位、一次版本判断 |
| SST CU 扫描 | 每次边界推进重复 page/index Seek | page ordinal + block cursor | 减少同 source 的重复索引访问 |
| 稀疏/复杂记录 | 为快路径付出全局元数据成本 | group/page 局部目录 | 只为实际复杂 CU 增加索引 |

预期收益首先以 merge CPU、Delete CPU 和进程 CPU 下降为准；如果只增加索引命中而总用时不降，或 fallback/失效成本上升，则撤销该增强。该设计不改变上层 API 调用数量，也不把整个负载简化为只处理消费 span。

### 10.7 分阶段实施

1. **写入 cursor 与 Delete span accumulator**：复用现有 `CuBatchContext` 和 `DeltaCuConsumeIndex`，先覆盖连续 key、连续 Delete、CU/event 切换和错误封口。
2. **CuMergePlan 与 active span cursor**：先只优化 RAM source，再接入同 SST consume page 和 data-block cursor；generation/snapshot 不匹配时回退原路径。
3. **版本判断和页定位缓存**：加入事务/plan 局部 CSN decision、page ordinal 和 group prefix-max-last，确认不跨生命周期缓存。
4. **同步常数优化**：上述路径稳定后再合并重复通知、锁获取和 flush ticket 状态发布，不改变固定并发调度。

每一阶段只做一个大型模块级改动；阶段完成后运行相应正确性闭包，再使用固定 60M 负载验收总用时、吞吐、阶段 CPU、`data_errors` 和 fallback 计数。不得调整 memtable 大小、关闭自动 compaction、改变 writer/merger 数量或引入只对该负载有效的分支。

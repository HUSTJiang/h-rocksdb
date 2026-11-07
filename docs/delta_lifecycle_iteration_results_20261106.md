# Delta 生命周期优化：实现与验证记录

基线为冻结 stage4 `f4a2ed6`。按用户最新要求，性能验收只比较当前候选与该冻结基线。此文记录当前工作区的候选实现，不表示设计文档中的全部方案已经完成。

## 当前实现

1. **合并 merge 清理维护请求。** 清理事务提交只发布候选边界，既有周期维护负责合并相邻 CU 的请求，减少逐提交触发旧代 flush。显式 flush、容量 flush、checkpoint 和原有快照判定保持有效；没有启用当前禁用的 Delta MemPurge。
2. **细化有界 SST 根目录。** DATA block group 的 fence 从 CU 前缀扩展到完整 Delta user key，改善同一大 CU 内完整 key 的候选块定位。最多 64 个根组，额外 fence 空间最多 1,536 字节；读取旧版目录时扩展上下界。目录仍是定位提示，不能据此省略可见性检查或断言记录不存在。
3. **修复 consume SST 回收停滞。** 未处于底层、包含删除且越过保留边界的 Delta SST，也可以进入原有 overlap compaction 调度。沿用文件已处理边界避免在边界未推进时重复整理；最终删除仍走既有快照及 compaction 语义。
4. **缓存 Delta 回收扫描边界。** 旧快照前沿每次推进不再重扫所有 SST。Version 安装时计算最早可能变成候选的 `max(largest_seqno, bottommost_reclaim_snapshot)`；只有前沿越过它才重新扫描。新 Version 仍完整计算候选，不改变快照边界或淘汰规则。
5. **去掉 Delta 写入的共享热原子。** CU 查找从 rep 级共享 `last_cu_` 原子改成按唯一 rep ID 校验的线程本地单项缓存；仅用于零值判断的记录计数改成 sticky presence 标志，并按线程缓存首次置位状态。正常写入不再逐条执行共享原子加法；不增加 memtable 字段或改变行级发布时点。
6. **缩短 CU inline 前缀探测。** CU 的前四个小记录保持原排序链；线程本地缓存已确认的链尾与 inline 计数，后续有序写入大于链尾时一次比较即可证明不重复，乱序键和重复键仍走原链遍历。没有增加 CU 字段或 memtable 元数据。
7. **降低 history 过滤扫描的模拟器解释成本。** 保留每条 DELETE 的 CU 前缀游标、Delta 补丁读取和逐行谓词判断；基表仅投影 SQL 用到的四列，编译谓词常量，并利用按行递增的扫描顺序归并补丁。命中行才解码完整行。该项只改变测试模拟器的 CPU 工作，不改变 RocksDB 调用数量或 SQL 结果。
8. **将 flush 删除覆盖查询改成单调游标。** 旧实现对每条 DATA 逐个扫描该 CU/event 下的全部 consume span，删除历史增长时可达到 `O(data × history)`。直接 consume 路径已经验证 span 的原生 key 范围有序且不重叠；新实现保留 `CanElide` 的 identity 序，同时建立一个 `size_t` 顺序索引，让 Bytewise DATA 流与 consume 范围做单向归并，扫描成本为 `O(data + consume)`，另加同一 key 的重复版本。额外工作空间是每个安全 span 一个索引项，不进入 memtable；非 Bytewise comparator 沿用原 identity 查找。事务状态、快照过滤及保留规则不变。
9. **跳过必定失败的 DATA/consume 重复探测。** Delta memtable 插入 DATA 时先比较待写 sequence 与该 CU consume 索引中已安装的最大 sequence。若 DATA sequence 更新，则不可能存在同 sequence 的 consume，直接跳过 skip-list 查找；可能命中的情况仍执行原精确查找。仅省去负向路径的索引定位，不改变同 sequence 重复键检查。
10. **复杂 Page 的首值走直达路径。** 分配阶段已经在 CU writer 锁下确认目标 slot 为空且没有 overflow；将该结论放入现有 `Install::slot` 保留位。安装阶段由此直接发布 slab 引用和占用位，不再读取 Page 复杂状态、slot 位置或 overflow bitmap。非直达路径仍做原精确重复检查。
11. **CU 直连其有序读状态。** 在 `Cu` 增加一个 writer-owned `ReadCu*` 反向链接；首次插入时建立，之后 `IndexEntry` 和读索引压缩直接取得状态，不再为每次写入在 `read_cus_` skip-list 中 Seek。读迭代仍通过 `read_cus_` 有序目录遍历。额外空间为每个 CU 一个指针，不按记录增加字段。
12. **consume 序号范围双向短路。** 为每个 CU consume 索引跟踪已安装的最小序号；DATA 序号低于此界时，与现有最大序号界配合直接判定无匹配，跳过精确 skip-list 查找。乱序安装仍由实际最小/最大边界覆盖，区间内部继续走精确检查。

第二项目前覆盖完整 key 的定位，不覆盖 access 的短前缀 Seek。尚未实现完整的分页联合目录、CU 边界切文件和外部段目录；不能将这些设计当作本轮已有收益。

## 负载与对照方法

新增生成器从只读的 `gaussdb-read-reference/test` 导入原有负载生成代码，使用 16 客户端。保留原始逐语句提交顺序、热点 warehouse、主键与前缀访问、无主键 history 过滤扫描及生成器中的时间戳不匹配删除。模拟器执行真实 RocksDB 事务、全版本遍历、物理 consume、落盘和重启，并用逻辑变更记录校验结果。

Delta 前缀游标按 access 使用 `prefix_same_as_start`、`auto_prefix_mode` 和前向 Seek；Index 前缀游标使用自动前缀模式。所有对照使用相同模拟器代码，包括固定命令 xmin 保留边界的修正。正式对比使用一个共享 HyperClock 对象，所有 CF/bucket 复用；总容量 6 GiB 用于保持原测试总预算不变，不再按 CF 分配 1/4/1 GiB。真实 access 仍负责动态计算容量与 SetCapacity，本次未修改该策略。memtable 容量不变。每次完整性能运行自然完成，不使用强制截断计时；排空工作包含在完整用时内。

这是存储层模拟，不包含真实 SQL 优化器、执行器、列编码和 GaussDB XLOG 实现。Stock-Level 使用明确的索引嵌套循环计划，同时与独立的 DISTINCT 结果校验比较；不能将其用时直接等同于真实 SQL 用时。

## 正确性结果

- 较早代码版的全量 Debug CTest：11,974 项通过，58 项原有 disabled，耗时 1,006.10 秒。
- 较早代码版的 ASAN/LSAN 专项 CTest：1,492 项通过，11 项原有 disabled，耗时 341.64 秒。
- 最终工作区 Delta 定向回归：74 项通过；Delta 定向 ASAN/LSAN：74 项通过。另有非底层回收快照边界用例 1 项通过。
- 使用 access 前缀选项的 ASAN 16 客户端全过程：通过，落盘后和重启后均校验 786 条变更记录。
- consume 回收停滞用例在 ASAN 下重复 5 次通过；新增非底层候选边界、重复调度抑制及快照回归通过。
- 最新 CU inline 尾节点快路径通过两个相关 Delta 定向用例；history 投影模拟器通过小型端到端负载，覆盖基表命中、Delta 新行命中、日期规范化及不匹配条件，并通过 drain/reopen 后的变更行校验，记录在 `history-projection-smoke/run-final-optimized.log`。
- flush 覆盖游标的交错事件回归与原有“覆盖值在 SST 物化前回收”回归通过；两个事务生命周期用例也通过，覆盖保留 snapshot 与 affine consume/elision。交错回归确认 128 条 DATA 对应 128 次命中，游标只前进 127 个 span。此项未重跑全量 CTest、ASAN/LSAN 或完整 Release 对照。
- consume sequence 上界 guard 的单元断言通过；与上述 flush 回归及两个 snapshot/affine 生命周期用例在当前代码下一起通过。尚未跑全量 CTest、ASAN/LSAN 或完整 Release 对照。
- 复杂 Page 直达安装与 CU→ReadCu 反向链接迭代后，`ComplexPageKeepsUnusedSlotsInDirectStorage`、`ConcurrentWritersAndReader`、`ReadCompactionAmortizesTinyBatchesAndPublishedSeeks`、`ReadIndexDoesNotChargeWriteBufferManager` 和 fresh consume 回归共 5 项定向 Debug 测试通过。该组覆盖写读并发、读索引压缩与 WBM 计费；本轮未重跑完整 Release 负载或 ASAN/LSAN。
- consume 序号范围短路新增下界后，`LatestHistoryStopsAtSequenceLowerBound`、`FreshBatchConsumeSkipsImpossibleDataDuplicateProbe` 和 `ConcurrentWritersAndReader` 共 3 项定向 Debug 测试通过。其后完整 Release 运行测量的是该下界改动之前的二进制。
- 当前代码版完整运行 `delta_cu_rep_test` 的 88 项通过（15.4 秒），`version_set_test` 的 190 项通过（22.4 秒），`delta_cu_rep_test` ASAN/LSAN 的 88 项通过（35.5 秒，无 sanitizer 报告）。本轮全量 Debug CTest 在宿主机 load average 约 9.56 时执行约 4 分钟，完成 49/12,041 项且未见失败，随后主动停止；因此当前代码版的全量 CTest 与全量 ASAN/LSAN 尚未完成。

全量 CTest/ASAN 与 74 项 Delta ASAN 结果来自前一轮完整验证；本轮 inline 尾节点代码通过两项相关 Delta 定向 Debug 用例，未重跑 ASAN。日志位于 `bench_logs/delta-lifecycle-16client-20261106/`。

## 性能结果

第一版 2 warehouse、每客户端 100 批次矩阵不作为验收：当时查询被放在插入、删除之后各跑一次，偏离 reference 的阶段顺序。该轮触发了远超规模目标的长运行，日志保留在 `performance-shared-cache/`，不纳入当前基线对比。

模拟器已修正为“导入 → merge → insert → delete → 查询一次 → drain → 校验重开”。参考配置 `ITERATIONS=3`，所以查询重复三次。先用 2 warehouse/20 批次调序，随后将基础数据扩至 16 warehouse、每客户端 30 批次，使冻结基线的完整流程约 267 秒。共享缓存为单个 6 GiB HyperClock 对象； memtable 容量没有调大。

16 warehouse/30 批次做了三组成对运行，结果分别保存在 `performance-16w-b30-shared-cache/`、`performance-16w-b30-repeat-shared-cache/` 和 `performance-16w-b30-repeat2-shared-cache/`。三次的 stage4 完整负载用时为 267.49、201.16、207.10 秒；候选为 209.87、205.14、205.58 秒。候选平均快 8.2%，但中位数只快 0.7%；首轮 stage4 的 insert/delete 比另两轮慢约 25–50 秒，拉大了均值差距。候选三轮 insert 为 32.18、32.18、32.20 秒，delete 为 56.06、55.90、55.75 秒；后两轮 stage4 分别为 32.21/55.66 秒和 32.25/55.73 秒。由完整用时看，当前证据支持候选不回退、稳定轮次大致持平；首轮的大幅收益不能视作稳定提升。

候选的 base merge/drain 三轮分别为 30.78、28.45、27.60 秒；stage4 为 32.19、26.48、30.01 秒。candidate 的首轮和第三轮较快，平均改善约 2.1%；需结合 drain 阶段的运行波动看待。三组都通过 after-drain 与 reopen 校验；每次最终 changed-row oracle 校验 11,239 条变更。

一次 16 warehouse/70 批次基线运行在删除阶段达到目标规模预估后被停止；partial log 仅用于选定30批次，不用于验收。之后不再运行原生对照。

最终再用 16 warehouse、16 clients、每客户端 order_batch=55 做单组成对校验，冻结基线和最终 TLS presence 缓存候选均自然完成完整流程，耗时约 278 秒，接近目标 300 秒。结果位于 `performance-16w-b55-shared-cache/`。总容量仍为一个共享 6 GiB HyperClock cache；该对照不运行原生。

| 阶段 | 冻结 stage4 秒 | 最终候选秒 |
|---|---:|---:|
| CSV 准备 | 32.658 | 31.832 |
| base import | 21.097 | 20.814 |
| primary key 构建 | 25.506 | 27.339 |
| 初始 drain | 16.710 | 16.611 |
| base merge/drain | 28.374 | 29.024 |
| insert | 59.034 | 58.301 |
| delete/update | 101.178 | 100.142 |
| 点查与 Stock-Level 查询 | 0.473 | 0.476 |
| 完整 pipeline | 277.799 | 277.886 |
| 含 drain 和重开校验 | 278.470 | 278.940 |

最终候选 DML 两阶段合计快 1.77 秒（约 1.1%），完整 pipeline 慢 0.09 秒，含校验总用时慢 0.47 秒；差值低于单轮波动，不能据此声称整体提速。两次都在 drain 与重开后校验 20,380 条变更记录通过。当前证据表明新增热路径改动没有造成可见的大幅退化，但总体收益仍未达到明确、稳定的性能提升；最耗时的 delete/update 仍约 100 秒，后续应优先查找它的事务/逐行写入成本。

随后对 history 过滤路径做了投影和谓词预编译，避免每条 SQL 对扫描到的基表行都反复构造 JSON DOM、映射表并解析数值。它改变了模拟器 CPU 成本，因此上表的 b55 用时只适用于该项之前的模拟器版本；本轮未重跑完整基线/候选性能对照。下一次成组性能对照需要用同一版模拟器重新构建冻结 stage4 与候选。

随后将 flush 的 consume 覆盖查找改为单调游标，以消除旧实现针对每个 DATA 重扫整段 event 删除历史的二次扫描风险。定向用例验证了游标推进次数与 span 数线性相关；本轮没有测量完整负载收益，也没有把复杂度改善等同于已测得的端到端提速。下一次完整对照应在冻结基线与当前候选上使用同一模拟器版本。

又为 Delta memtable DATA 插入增加 consume sequence 负向短路，使 sequence 晚于所有已安装删除历史时不再进入 skip-list。它只移除不能命中的索引查找。端到端 Release 收益仍待同配置候选/冻结基线对照。

之后用当前模拟器源码同时重建冻结基线和 Release 候选，重新校准到完整流程约 300 秒：16 clients、16 warehouses、`order_batch=85`、`cu_rows=60000`，全部 CF 共用一个 6 GiB HyperClock cache。冻结基线静态库来自 `f4a2ed6de49737b9a7eae5b881698513612c59e4`，没有运行原生 RocksDB。完整流程均自然结束，drain 和 reopen 后的 31,163 条变更校验通过，两个进程退出码为 0。逐阶段数据、运行命令、二进制哈希和资源用量在 `bench_logs/delta-lifecycle-16client-20261106/performance-16w-b85-reclaim-index-20261107/`。

| 阶段 | 冻结 stage4 秒 | 当前候选秒 |
|---|---:|---:|
| CSV 准备 | 26.063 | 26.429 |
| base import | 21.644 | 20.286 |
| primary key 构建 | 26.660 | 26.375 |
| 初始 durable drain | 16.380 | 15.598 |
| base merge/drain | 29.247 | 27.816 |
| insert | 91.566 | 90.994 |
| delete/update | 90.400 | 90.257 |
| 点查、前缀查与 Stock-Level | 0.471 | 0.480 |
| 完整 pipeline | 296.768 | 292.867 |
| 含 drain 和 reopen 校验 | 297.904 | 293.758 |

这组成对 Release 运行中，候选完整用时少 4.146 秒（1.39%），DML 两阶段合计只少 0.715 秒（0.39%）；主要差异来自导入与 merge/drain 阶段。查询阶段略慢 0.009 秒。该结果表明端到端没有明显回退并有小幅改善，但单次配对不能将波动排除，也说明 insert/delete 热路径仍是主要优化空间。上一轮 b55 仅用于规模校准，不作为本次验收数据。

**后续写路径迭代**：多操作批次里的 `fresh` 删除条件已经证明当前 consume 序号晚于该 CU 已安装边界，且本批此前没有 DATA，因此不可能与 DATA 的完整内部键重复。原路径虽已利用该条件跳过 `PeekPage`，`InsertKey` 仍会查 inline DATA 和 page DATA。现在将这项证明编码到现有安装标志，直接跳过这两个负向探测；consume 与 consume 的重复仍由 `DeltaCuConsumeIndex` 精确检查。定向用例同时检查探测次数为零、删除后点查不可见；它与 flush 物化和交错覆盖游标回归共 3 项通过。上面的首组成对 Release 数字早于这一项改动；当前代码结果见后文。

**后续页内组织迭代**：一个 offset 出现多版本时，共享 overflow skiplist 会使整页后续新 offset 也分配 skiplist 节点，即使那些 offset 只有一个值。现在为复杂页惰性分配 256-slot overflow bitmap；空槽的首个短值仍进入 slab 直达槽，已有额外版本的槽和超大值继续使用 skiplist。每个 Page 固定只增加一个 bitmap 指针，32-byte 位图只在页变复杂时分配；每槽的 overflow 位只在首次进入 skiplist 时置位，后续版本避免重复的原子 RMW。覆盖密集/稀疏目录、排序/方向切换、复杂页混合直达与溢出、精确重复、多线程读写的 6 个 Delta 定向用例，以及 snapshot、consume SST 和 flush/reopen 的 3 个集成用例通过。当前代码已进入下文 Release 候选；全量 CTest 与 ASAN/LSAN 仍待执行。

**已撤回的路由缓存试验**：为每线程增加 8 槽 CU/window→Page 缓存后，单候选 Release 流程为 335.711 秒；复用的冻结基线为 297.904 秒，慢 12.69%，delete/update 130.951 秒而基线为 90.400 秒。两次 drain/reopen 均通过。单次运行不能把回退归因到单一改动，但多槽缓存没有显示出收益，因此已从当前代码撤回；共享 `last_page` 路径恢复。overflow bitmap 保留，并将位标记改成只在首次置位时执行 RMW。当前代码还未重新做 Release 对照，该耗时结果不代表当前代码。

**撤回路由缓存后的当前候选**：在同一 b85 profile、共享 6 GiB HyperClock 配置下，只新跑当前候选，并复用前文同配置的冻结基线结果，避免重复跑基线。候选使用 16 clients/16 warehouses、`order_batch=85`；模拟器源码、CSV、查询重复、bucket 数和 CU rows 均一致。候选完整流程 293.603 秒，基线 297.904 秒，快 4.301 秒（1.44%）；候选 insert/delete 两阶段合计快 2.275 秒（1.25%）。当前两次运行的 after-drain 与 reopen 校验均通过，变更行数均为 31,163。完整阶段和命令、哈希见 `bench_logs/delta-lifecycle-16client-20261106/performance-16w-b85-final-candidate2-20261107/summary.json`。这是单次候选运行对既有基线的比较，不能据此声称已排除运行间波动。

| 阶段 | 冻结 stage4 秒 | 当前候选秒 |
|---|---:|---:|
| CSV 准备 | 26.063 | 25.364 |
| base import | 21.644 | 20.916 |
| primary key 构建 | 26.660 | 26.591 |
| 初始 durable drain | 16.380 | 16.773 |
| base merge/drain | 29.247 | 28.884 |
| insert | 91.566 | 90.831 |
| delete/update | 90.400 | 88.860 |
| 点查、前缀查与 Stock-Level | 0.471 | 0.469 |
| 完整 pipeline | 296.768 | 292.453 |
| 含 drain 和 reopen 校验 | 297.904 | 293.603 |

首次用 1/4/1 GiB 独立 CF cache 的计时已停止并作废。正式矩阵所有 CF/bucket 共享同一个 6 GiB HyperClock 对象；测试矩阵中该总容量固定以保证三组同配置。真实 access 的动态容量计算与 `SetCapacity` 策略不变。

之后把复杂 Page 首值安装改为直接发布，省去 Page 复杂状态、slot 位置和 overflow bitmap 的重读；再给 CU 加 writer-owned `ReadCu*` 直连，移除每个新键触发的读状态 skip-list Seek。当前 Release 二进制在同一 b85 profile 下单独运行一次，复用冻结基线结果。配置仍为 16 clients/16 warehouses、`order_batch=85`、单个共享 6 GiB HyperClock；drain/reopen 后 31,163 条变更均校验通过。逐阶段数据与二进制哈希记录在 `bench_logs/delta-lifecycle-16client-20261106/performance-16w-b85-current-candidate3-20261107/summary.json`。

| 阶段 | 冻结 stage4 秒 | 最新候选秒 |
|---|---:|---:|
| CSV 准备 | 26.063 | 32.982 |
| base import | 21.644 | 20.617 |
| primary key 构建 | 26.660 | 25.778 |
| 初始 durable drain | 16.380 | 16.450 |
| base merge/drain | 29.247 | 29.123 |
| insert | 91.566 | 92.322 |
| delete/update | 90.400 | 90.404 |
| 点查、前缀查与 Stock-Level | 0.471 | 0.469 |
| 完整 pipeline | 296.768 | 302.180 |
| 含 drain 和 reopen 校验 | 297.904 | 303.043 |

相较冻结基线，本次完整用时慢 5.139 秒（1.72%）；insert 与 delete/update 合计慢 0.760 秒（0.42%）。其中 CSV 准备比前一候选计时多 7.618 秒，而 DML 差异仅约 3 秒，单次运行不足以把它归因到两项代码变化。当前结果不支持声称有新增端到端收益，也不足以判定确定性回退；两项改动按减少热路径操作及已有定向正确性覆盖暂时保留。随后加入 consume 最小序号界；本轮不再重复跑同一矩阵。

### 2026-11-07：CU 文件边界评估与写入热路径迭代

先前实现并验证过“达到目标文件大小后优先在下一个 CU 边界切 Delta SST”。同配置候选4的完整流程为 432.083 秒，冻结基线为 297.904 秒；insert 为 153.580 秒对 91.566 秒，delete/update 为 151.424 秒对 90.400 秒。候选4 的 9 次 compaction 共输出约 1,477.4 MiB、25 个文件，基线同为 9 次、约 1,477.0 MiB、24 个文件；compaction 耗时合计分别约 51.25 秒和 49.84 秒。CU 边界切分只多一个输出文件，没有足以解释 DML 差异的变化，因此已经撤回该代码及专用测试。该次完整负载结果保留在 `bench_logs/delta-lifecycle-16client-20261106/performance-16w-b85-candidate4-20261107/summary.json`。

候选4 的进程 CPU 时间比前次同配置候选只多约 24 秒，但墙钟多约 138 秒，CPU 占用率从 143% 降到 103%；当前数据不能把回退归因到单个代码改动，也不能当作性能改善。后续按可证明的热路径成本继续迭代：

1. 将 batch 内 DATA 的序号水位放在已有 `CuBatchContext::span.sequence` 中复用；`pending` 时它仍是准确的 consume span 序号，span flush 后才充当批次水位。CU 持久水位只在 `EndBatchContext` 更新一次，仍用不变的原批次上界判断 fresh consume。没有扩大 WriteBatch 的 96-byte scratch，也不增加每行状态。
2. Page slot 和 overflow bitmap 的写入由同一 CU writer 串行保护。将占用位的原子 RMW 改为原子 load/store，并保留 release 发布给无锁读者；slot 位置用 relaxed 写，由后续占用位 release/acquire 建立发布关系。
3. `ReadState::tail_nonempty` 是每代单调置位字段；改为每代首条 tail 记录发布一次，以 writer-owned `count` 判断是否首次写入。
4. 撤掉未产生可见文件布局收益的 CU 边界偏好，保留 RocksDB 原有大小和 overlap 切分。

候选4之后，Delta 定向 Debug 和 ASAN/LSAN 各 5 项通过，覆盖 fresh/重复 sequence 探测、复杂页直达槽、并发读写和读索引压缩；完整 Delta Debug 共 89 项通过。那时尚未对最新写路径调整跑 Release；当前工作区的全量 CTest/ASAN/LSAN 也未完成。下方 candidate5 是随后对这些写路径调整所做的单次 Release 对照。

随后合并上述批次水位和原子发布优化，再对当前 Release 候选只运行一次同配置全过程；基线沿用 `performance-16w-b85-reclaim-index-20261107`。配置、CSV、查询次数与候选4一致，候选自然完成约 300 秒，drain/reopen 校验通过，变更记录 31,163 条。运行与二进制哈希保存在 `bench_logs/delta-lifecycle-16client-20261106/performance-16w-b85-candidate5-20261107/summary.json`。

| 阶段 | 冻结 stage4 秒 | 当前候选秒 |
|---|---:|---:|
| CSV 准备 | 26.063 | 33.316 |
| base import | 21.644 | 20.322 |
| primary key 构建 | 26.660 | 24.945 |
| 初始 durable drain | 16.380 | 16.465 |
| base merge/drain | 29.247 | 28.771 |
| insert | 91.566 | 90.576 |
| delete/update | 90.400 | 89.093 |
| 点查、前缀查与 Stock-Level | 0.471 | 0.479 |
| 完整 pipeline | 296.768 | 297.622 |
| 含 drain 和 reopen 校验 | 297.904 | 298.515 |

DML 合计快 2.296 秒（1.26%），但全流程慢 0.611 秒（0.21%），主要被 CSV 准备阶段多出的 7.252 秒抵消；本次不能报告为端到端性能提升。candidate5 CPU 占用率为 143%，而 candidate4 为 103%，candidate4 的异常墙钟回退与宿主调度/等待变化相符，但仍没有采样 profile 可作因果定论。该轮用于确认写路径调整没有造成可复现的整体退化；当前主要开销仍在每行有序读索引安装和事务写入路径，后续迭代应先减少这些热路径工作，再择机做一次候选对照。

### 2026-11-07 后续：point Get 直达 CU 读状态

`MemTableRep::Get` 已知目标 user key 的 16-byte CU 前缀。原路径仍在 `read_cus_` skip-list 上 Seek 一次；现在先用已有 CU 目录/TLS 单项命中找到 `Cu`，再 acquire-load 其 `ReadCu*` 反向链接，以单 CU 模式复用同一个 `ReadState`、hazard pin 和版本回调。单 CU 游标到达边界即停止，避免越过目标 CU；`Cu::read` 首次发布使用 release/acquire，读者不会观察未初始化的 `ReadCu`。普通范围迭代仍按有序 CU 目录跨 CU 前进，快路由不改 sequence/snapshot 过滤。

`ExactRamGetMergesOnlyRequestedKeyHistory`、并发读写、读索引重建与 hazard 生命周期、access 风格 snapshot/flush/reopen 共 6 项 Debug 和 ASAN/LSAN 定向用例通过；Release 模拟器目标也已重建成功。此改动发生在 candidate5 Release 测量之后；尚无该版的完整负载用时，不能把它报告为已量化收益。它主要适用于同一客户端连续读取同一 CU 的点查，冷 cache miss 仍需要一次 CU 目录查找。

### 2026-11-07：减少读索引写入分配与顺序插入开销

`ReadCu` 之前在第一次 consume 时单独创建一个 `Arena` 保存临时编码区复制出来的删除键。`Arena` 自带 2 KiB inline block，因此稀疏 consume 会按每个 CU 至少保留约 2 KiB。现在改用 rep 已有的线程安全 `read_arena_` 保存这些稳定副本；该 arena 与所有 `ReadCu` 同寿命，仍在 memtable 外，原始 scratch 退出后键字节继续有效。每个 consume 的复制字节数不变，但不再为每个 CU 构造 arena 对象和内嵌块。

读索引 tail 的 batch 写者本来已有最后一次插入的各层 splice。新增 `InsertWithHintIfLast`：当 hint 的底层节点确为链尾、键严格大于尾键、所需每一层也确实到达尾部时，直接逐层链接；层高变化、乱序键、重复键及失效 hint 都回退到原 hint 插入路径。该快路由只供 Delta 的单写者 tail 使用；不改变 skiplist key、版本排序或读者发布屏障。TPC-C 基础导入和新增行按 CU/offset 递增时可走追加路径，更新旧行仍由原路径处理。

CU 定位和 consume 元信息查询原本各只有一个 TLS 槽。现在改成 16 槽小型 direct-map，槽位由 rep 身份与 16-byte CU 前缀混合得到，避免线程在 bucket/CU 间交替时每次都覆盖同一个指针；rep ID 仍在解引用前校验，避免线程缓存跨 rep 复用旧地址。`FindCu` 首次创建改为直接调用 `cus_` 已支持的 `InsertConcurrently`，删除不同 CU 共用的创建锁；相同 CU 并发创建时，只有败者重新 Seek 已发布的胜者。候选 `Cu` 初始化后才发布，真实数据页和索引仍由原 CU writer 锁保护。

本次 Debug 增量编译成功。`InlineSkipTest` 的顺序、多 hint、随机多 hint、混合有 hint/无 hint 4 项，以及 Delta 的目录排序、溢出/反向迭代、并发读写、60,000 条 consume 稳定键、读节点压缩与 reader pin、并发 consume/snapshot 6 项均通过。随后对本段新增的并发 CU 创建和多槽缓存变更，重新运行了目录排序、并发读写、rep 身份复用与并发 consume/snapshot 5 项，均通过。这个批次包含 consume arena 复用、hint 尾部追加、CU 缓存扩展、并发 CU 创建及 point Get 直达，之后由 candidate6 统一计时。

### 2026-11-07：candidate6 对照冻结 stage4

沿用冻结 stage4 `f4a2ed6` 的 b85 完整负载与 `performance-16w-b85-reclaim-index-20261107` 基线；16 clients、16 warehouses、`order_batch=85`、`cu_rows=60000`、单 bucket、所有 CF/bucket 共享一个 6 GiB HyperClock cache。候选自然完成，after-drain 和 reopen 均校验通过，变更行数 31,163。逐阶段数据和二进制 SHA256 记录在 `bench_logs/delta-lifecycle-16client-20261106/performance-16w-b85-candidate6-20261107/summary.json`。

| 阶段 | 冻结 stage4 秒 | candidate6 秒 |
|---|---:|---:|
| CSV 准备 | 26.063 | 26.327 |
| base import | 21.644 | 20.197 |
| primary key 构建 | 26.660 | 26.412 |
| 初始 durable drain | 16.380 | 16.814 |
| base merge/drain | 29.247 | 29.225 |
| insert | 91.566 | 91.065 |
| delete/update | 90.400 | 89.425 |
| 点查、前缀查与 Stock-Level | 0.471 | 0.475 |
| 完整 pipeline | 296.768 | 293.720 |
| 含 drain 和 reopen 校验 | 297.904 | 294.837 |

candidate6 完整用时快 3.067 秒（1.03%）；insert 快 0.500 秒，delete/update 快 0.975 秒，base import 快 1.447 秒。最大 RSS 从基线 7,498,464 KiB 降至 7,433,716 KiB（约少 63 MiB，仅诊断项）。这是一组单次对照，改进幅度不大，不能当成稳定大幅收益。

candidate6 前后的源码审查也核对了 `6c858f2` 提到的三项移除内容：Index/CUDesc 有界 all-version iterator 延迟构造、iterator child 容量预留及 append-seek hint 已在当前 `f4a2ed6` 工作树内重新具备；延迟构造由固定 `ReadOptions` 与捕获的 SuperVersion 生命周期保护，边界每次 Seek 重检，append hint 不满足时回退普通 Seek，child 预留仅影响预分配。`6c758f9` 的 proactive 小 Delta delete-SST compaction 当前仍未启用；此前用户已要求回退这项。它会提前增加 compaction 写入，当前 16-client 流程中 DML 与 CSV 阶段占主导，也没有证据显示提前合并能抵消额外写放大，因此这轮不恢复。

### 2026-11-07：CU 前缀 Seek 缓存评估后撤回

曾尝试给普通 MemTable iterator 增加 16 槽 TLS `ReadCu` 节点缓存，让重复 CU 前缀 Seek 跳过 `read_cus_` skip-list 查找。定向 Debug 用例覆盖前缀/缺失 Seek、point Get、并发写、snapshot/flush/reopen 和 rep 重建；通用 skip-list 直达节点 API 也通过了顺序验证。

candidate7 含该缓存，完整流程 297.746 秒，冻结 stage4 为 297.904 秒，candidate6 为 294.837 秒。点查/前缀/Stock-Level 阶段合计 0.488 秒，慢于冻结基线 0.471 秒和 candidate6 的 0.475 秒，未显示收益。candidate7 的其他阶段有数秒波动，单轮不足以归因；但当前负载没有理由保留额外 TLS 缓存与 skip-list 节点直达 API，因此已撤回。candidate7 分阶段与哈希记录在 `bench_logs/delta-lifecycle-16client-20261106/performance-16w-b85-candidate7-20261107/summary.json`。

### 2026-11-07：加速多读者下的外部读索引回收

`ReclaimReadStates` 原来对每个退休 `ReadState` 线性扫描全部 hazard 指针，复杂度为 O(retired × pinned)。保留小集合下的线性路径；当 pinned 和 retired 都超过 8 项时，先排序并去重 hazard 指针，再对每个退休状态二分查找，复杂度变为 O(pinned log pinned + retired log pinned)。指针只用于身份比较，回收条件与 hazard 发布/复查协议不变；这条路径主要缩短长扫描持续期间积累多代索引时的清理工作，并帮助尽早释放 memtable 外读索引节点。

新增 `ManyPinnedReadGenerationsReclaimAfterReadersExit`：固定 9 个读者分别 pin 9 代索引，确认读者仍在时节点未回收；释放读者后触发维护，确认退休节点全部可回收。该优化只改变多代、多读者的集合匹配算法，不触及 b85 的前台写入路径；不为它再跑 300 秒负载。最后一次完整 Release 对照仍以 candidate6 为代表，candidate7 作为该次迭代的读路径淘汰证据。

### 2026-11-07：最终验证

- 当前代码完整 Debug 构建通过；全量 CTest 为 11,985 项通过、58 项仓库标记 disabled，没有失败，用时 990.70 秒。日志：`bench_logs/delta-lifecycle-16client-20261106/validation-final-20261107/debug-build.log`、`debug-ctest.log`。
- 当前代码 ASAN 构建通过。启用 `ASAN_OPTIONS=detect_leaks=1:halt_on_error=1` 后，完整 `delta_cu_rep_test` 90 项通过，skip-list 插入 hint 回归 4 项通过，无 ASAN/LSAN 报告。ASAN 构建日志：`asan-build.log`。全仓 ASAN CTest 注册了与 Debug 同规模的 12,043 项；为避免重复执行已经通过的全仓 Debug 检查和长 FaultInjection 测试，只保留上述 Delta/skip-list 定向 sanitizer 集合。`asan-ctest.log` 是启动后停止的重复全量尝试，不作为通过结果。
- 最终 Release 配置下 `gaussdb_tpcc_storage_simulator` 目标重建成功；只出现既有 `DBRelMetaEntry` 参数遮蔽成员的 `-Wshadow` 警告。
- candidate6 对照冻结 stage4 的完整用时快 3.067 秒（1.03%）。最终代码相对该被测版本仅增加多读者下读索引退休集合的匹配算法，b85 测量未触发这条路径；candidate7 的前缀 Seek 缓存已撤回。没有为这两个不影响该负载热路径的收敛改动重复运行约 300 秒负载。

### 2026-11-07：批量写状态与 consume 页覆盖扫描

`CuBatchContext` 在持有 CU writer 期间缓存当前可写 `ReadState*`。同一 batch 的读状态不会被替换：索引压缩和代际发布只在 `EndBatchContext`、仍持有 writer 时发生。这样每个记录不再经 `Cu::read` 再取一次 `ReadCu::writing`，batch 的事务序号、读者代际、hazard 发布与可见性时点不变。

Direct consume SST merge 原来对每条 DATA key 在已缓冲 consume 页数组中执行一次二分查找。页和 DATA 流按 Bytewise key 有序时，现在用单调游标前进，每页至多跨过一次，复杂度由 O(DATA × log 页数) 降为 O(DATA + 页数)；若输入 key 逆序则从该 key 重新二分定位。每条 DATA 仍只检查其可能重叠的当前/相邻页，提示仅在 CU、offset 区间重叠且 event 不同的页上失效。另一个预先分离 DATA/consume 的 flush 路径继续在确认存在 DATA 时关闭 coverage hint；关闭操作同时清理已缓冲页，避免旧提示残留。consume 内容、事务状态、快照判断及输出边界没有变化。

验证结果：Delta Debug 和启用 `detect_leaks=1:halt_on_error=1` 的 Delta ASAN/LSAN 各 92 项通过；6 个覆盖联合 flush、consume merge、旧快照和 all-version 的生命周期用例通过；Release simulator 构建通过。最新代码未重跑全仓 CTest；此前全仓 Debug 11,985 项通过的结果属于本轮这些局部改动之前，不能替代最新版本的局部回归。

随后使用 candidate9 Release 二进制对比冻结 stage4 `f4a2ed6`，仍为 16 clients/16 warehouses、`order_batch=85`、`cu_rows=60000`、单个共享 6 GiB HyperClock。运行自然结束，drain 和 reopen 后均校验 31,163 条变更记录。完整用时 295.381 秒，对比基线 297.904 秒快 2.523 秒（0.85%）；pipeline 为 294.224 秒，对比 296.768 秒快 2.545 秒（0.86%）。阶段如下：

| 阶段 | 冻结 stage4 秒 | candidate9 秒 |
|---|---:|---:|
| CSV 准备 | 26.063 | 26.617 |
| base import | 21.644 | 21.296 |
| primary key 构建 | 26.660 | 26.339 |
| 初始 durable drain | 16.380 | 15.968 |
| base merge/drain | 29.247 | 28.232 |
| insert | 91.566 | 91.257 |
| delete/update | 90.400 | 89.579 |
| 点查与前缀查 | 0.439 | 0.442 |
| Stock-Level | 0.033 | 0.033 |
| 最终 durable drain | 1.213 | 1.190 |

candidate9 的 insert 与 delete/update 合计快 1.129 秒（0.62%），base merge/drain 快 1.015 秒；查询合计基本持平。单轮结果支持当前组合相对冻结基线有小幅收益，但不足以把收益精确归因到某个单项，也不表示大幅退化风险已完全量化。命令、二进制哈希、阶段数据和完整校验输出位于 `bench_logs/delta-lifecycle-16client-20261106/performance-16w-b85-candidate9-20261107/`。

### 2026-11-07：DATA 与 consume 流分离的首轮结果（candidate11，拒绝）

尝试从 `ReadState` tail 移除每条 DATA 的重复 skip-list 节点，改为读取时合并原生 DATA 游标和 consume 游标。这个方向减少了每行写入的一份分配，但首版合并游标仍用全局 DATA Seek，并在常规推进时重复查找 CU 代数。该版针对读游标建立后并发插入 DATA 的既有回归增加每 CU 发布代数：独立写逐条发布，WriteBatch 在持有 CU writer 的 EndBatchContext 发布一次；并发可见性回归通过。

一次完整 Release 对照发现明显退化，因此 candidate11 不保留为性能候选：总用时 423.279 秒，对比冻结 stage4 297.904 秒慢 125.375 秒（42.09%）。insert 为 149.907 秒（基线 91.566 秒），delete/update 为 148.710 秒（基线 90.400 秒）；查询阶段基本持平。drain 和 reopen 均通过并校验 31,163 条变更。单次运行不能把回退精确归因到某个操作，但代码路径审查发现 point Get 在 CU 已知时仍重复走全局 DATA 目录，常规迭代又对每行做了过多代际查询，这两项有明确的额外工作。

后续收敛为：point Get 复用已找到的 CU，在单 CU Page 内 Seek；带 consume 的点查关闭通用扫描的并发代数跟踪，因为 LookupKey 的 snapshot 已固定且批次序号在 EndBatchContext 后才发布；常规扫描缓存当前 CU 指针，每步只 acquire 一次代数，只有代数变化或反向推进才重定位两条流。针对 Get、方向切换、consume 快照、并发 writer 和 flush/reopen 的 7 项 Debug 与 ASAN/LSAN 定向用例通过。candidate12 正在按同一冻结配置复测；在它结束前不声称该收敛版恢复了性能。

candidate11 的完整阶段数据、二进制哈希及 drain/reopen 输出：`bench_logs/delta-lifecycle-16client-20261106/performance-16w-b85-candidate11-20261107/summary.json`。

### 2026-11-07：CU 内点查与低开销代数跟踪（candidate12）

candidate12 在 CU 已定位后直接对其 `Page` 做 DATA Seek，绕过第二次全局 CU 目录 Seek；点查的 consume stream 仍按原 snapshot/sequence 过滤，但不再做通用 mutable-scan 代数重检。常规迭代缓存当前 `Cu*`，稳定前进每步只 acquire 一次 CU 代数，在变化或方向反转时才对两条流重新定位。批次内代数仍仅在 `EndBatchContext` 发布一次。

候选自然完成，配置仍为 16 clients/warehouses、`order_batch=85`、`cu_rows=60000`、单 bucket、共享 6 GiB HyperClock；drain 和 reopen 均校验 31,163 条变更。完整用时 297.517 秒，对比冻结 stage4 297.904 秒快 0.387 秒（0.13%）；pipeline 快 0.461 秒（0.16%）。insert 为 91.470 秒（基线 91.566 秒），delete/update 为 89.304 秒（基线 90.400 秒），查询阶段相当。单轮差值很小，视为回到基线附近，不宣称显著吞吐提升；收益主要是删除 DATA 的重复 per-key ReadState 节点和恢复点查路径成本。candidate11 的 42.09% 回退已被这次 CU 内寻址收敛。

| 阶段 | 冻结 stage4 秒 | candidate12 秒 |
|---|---:|---:|
| CSV 准备 | 26.063 | 27.039 |
| base import | 21.644 | 21.843 |
| primary key 构建 | 26.660 | 26.100 |
| 初始 durable drain | 16.380 | 17.275 |
| base merge/drain | 29.247 | 29.474 |
| insert | 91.566 | 91.470 |
| delete/update | 90.400 | 89.304 |
| 点查与前缀查 | 0.439 | 0.447 |
| Stock-Level | 0.033 | 0.033 |
| 最终 durable drain | 1.213 | 1.202 |
| 完整 pipeline | 296.768 | 296.308 |
| 含 drain 和 reopen 校验 | 297.904 | 297.517 |

完整数据与校验日志：`bench_logs/delta-lifecycle-16client-20261106/performance-16w-b85-candidate12-20261107/summary.json`。该版之后没有再改代码；完整 CTest 和最新全量 Delta ASAN/LSAN 仍待最终检查。

### 2026-11-07：consume 读索引改为紧凑有序叶块（candidate13）

顺序到达的 consume 不再逐条分配 `RefList` skip-list 节点。每 64 个 key 放进一个有序叶块，目录为每块保留一个 skip-list 节点；乱序 key 仍进入原 skip-list 回退流。迭代器对 packed base、叶块流、乱序回退流做有序归并，Seek 在目录中定位叶块后最多二分 64 项。读状态代际淘汰时，叶块和目录都随该代 Arena 回收；持久的 consume key 字节仍在 rep 生命周期 Arena，以保证 key pin 与读者安全。此实现额外内存约为每条有序 consume 一个指针，而避免了每项 skip-list 节点及其链接数组。

新增回归覆盖多个叶块、插入到已有尾部之前的乱序 key、之后恢复追加，以及正向/反向遍历和逐项 Seek。Delta Debug 与 `ASAN_OPTIONS=detect_leaks=1:halt_on_error=1` 各 94 项通过。candidate12 之后的全量 Debug CTest 也已完成：11,988 项通过、58 项仓库标记 disabled，总耗时 991.75 秒；两项长 FaultInjection 各耗时约 970 秒。该全量运行对应 candidate12，candidate13/14 的 Delta 全套和 sanitizer 定向回归覆盖了后续读索引改动。

candidate13 的一次完整 Release 对照为 293.777 秒，对比冻结基线 297.904 秒快 4.127 秒（1.39%）；pipeline 快 4.246 秒。insert 为 90.841 秒，delete/update 为 88.914 秒，对比基线分别快 0.724 秒和 1.486 秒。drain/reopen 校验 31,163 条变更通过。对应 summary：`bench_logs/delta-lifecycle-16client-20261106/performance-16w-b85-candidate13-20261107/summary.json`。该次计时发生在叶块仍从 rep Arena 分配时；之后已将叶块改到 `ReadState` Arena，使叶块内存能随 hazard 安全回收。这个只改变索引叶的分配归属，candidate13 用时不应视为最终代码的精确复测。

### 2026-11-07：提高首轮整理阈值的试验（candidate14，撤回阈值）

曾把最小整理量从 4K 提到 16K，以减少低基数 CU 的早期 base 复制。更大尾部对正确性没有影响，但端到端单轮没有显示收益：candidate14 总用时 300.557 秒，比冻结基线慢 2.653 秒（0.89%）；delete/update 为 91.154 秒。前处理 drain 和 insert 也高于基线，所以这一轮不能单独归因阈值导致退化；不过在没有收益证据且会增大单 CU 尾部内存的情况下，已把阈值恢复到 4K。candidate14 summary：`bench_logs/delta-lifecycle-16client-20261106/performance-16w-b85-candidate14-20261107/summary.json`。这一轮使用 16K 阈值的 Delta Debug/ASAN 各 94 项通过；恢复 4K 后的当前代码与 candidate13 定向测试版本一致，Delta Debug/ASAN 各 94 项通过。

当前收敛版本保留 64 项叶块与 4K 首轮整理阈值，不保留 16K 阈值试验。candidate13 和 candidate14 单次全流程差值受阶段波动影响，不足以证明稳定的 1.39% 提升；现有证据支持主要 DML 阶段没有明显退化、读索引节点数和代际内存下降。后续仍应继续从 `DeltaCuConsumeIndex` 的逐条分组/查找成本入手，并在工作收敛后再做一次全量 CTest 与同配置性能验收。

### 2026-11-07：consume 索引紧凑 run 与分组查找复用

内存索引的 `Group` 已保存 event、sequence 和 affine 类型，但每个内部 run 又重复保存这三项。内部改为 `RunSpan`，只保留 offset 边界和两个校验和端点；导出到既有 `Span` 快照时再从所属 group 还原键字段。64 位构建下内部 run 从 48 字节减到 24 字节，单 run 内联分组和多 run 分组的 span 数组都少占一半；校验保护启用时仍保留端点校验值，bitmap 仍只用于无校验和的常量分组，其选择阈值按新的 `RunSpan` 大小计算。持久编码、快照顺序、重复检测与恢复格式均未改变。

bitmap 分组扩展 offset 范围时，旧逻辑每次边界变化都新分配 bitmap，并逐 offset 读取搬移旧值；现在 bitmap 带有居中 base 和几何扩大的 word 容量，落在预留范围内的扩边不再分配，容量不足时扩容并一次搬移已有位。扩容次数因此从每次边界变化降为 O(log width)，累计搬移量为 O(width)。长于 4 个 offset 的连续 span 也按 word mask 检查冲突并置位，短 span 保持逐点快路径。`BeginSpanLocked` 在常量/affine 历史并存时复用前面的常量分组查找结果，不再为了计算 span fence 重复 Seek；全局最小 sequence 和两种分组各自的高水位仍用于跳过确定不可能命中的查询。affine 冲突检查和原有 fence 规则保持不变。

checksum 保护关闭 bitmap 时，稀疏 group 超过 4 个 run 后改用二分查找插入点；少量 run 仍走线性直扫，保持小 group 的低常数开销。这样逆序/乱序 run 插入的定位从 O(runs) 降为 O(log runs)，后续尾部移动仍只在实际插入位置执行。

每个 worker 的 consume key 稳定副本块从 512 字节扩大到 2 KiB。这些块属于 memtable 外的共享 `ConcurrentArena`；由于 512 字节请求走其共享分配锁路径，扩大块将锁请求频率降至约四分之一，代价是每个活跃 worker 最多多保留约 1.5 KiB 尾部空间。

验证：紧凑表示落地后，Delta ASAN/LSAN 全套 94 项通过，无 sanitizer 或泄漏报告。之后的查找复用、bitmap 按 word 扩边、长 span mask、稀疏 run 二分插入和 2 KiB 稳定副本块均完成增量构建；新增 bitmap 左扩展跨 word、长 span 重叠检查、稀疏逆序插入，以及 affine 跨类型重复、批次 span fence、reader pin 和 WBM 计费等 10 项定向 ASAN/LSAN 回归通过。该代码尚未进行新的 Release 全流程计时；等这一轮优化收敛后只做一次同配置候选对照。

### 2026-11-07：候选 16–18 的同配置负载结果

16 clients、16 warehouses、`order_batch=85`、`cu_rows=60000`、共享 6 GiB HyperClock 配置下，candidate16 全流程 307.169 秒（冻结基线 297.904 秒）；candidate17 为 296.708 秒（快 1.196 秒，0.40%）；candidate18 为 328.078 秒（慢 30.174 秒）。candidate18 与 candidate17 的进程 CPU 时间都约 437 秒，但 CPU 利用率由 146% 降至 132%，墙钟差值主要与运行期间可用 CPU 供给下降相符，因此不能把单轮结果直接归因为代码回退。candidate17 drain/reopen 校验的 31,163 条变更通过；candidate18 也完成相同校验。阶段明细、命令与哈希分别保存在各 candidate 的 `summary.json`。

candidate17 是这三轮中唯一小幅快于冻结基线的结果，提升仍接近测量波动范围。当前紧凑 run 与查找复用尚未纳入以上计时，因此不据此宣称新改动的吞吐收益；后续以收敛版本的一次 Release 对照判断整体变化。

### 2026-11-07：consume 组查找缓存（candidate15，撤回）

尝试缓存 `FindGroup` 最近一次命中/未命中，期望 `BeginSpanLocked` 与随后 flush 同一 span 时复用结果。Delta Debug/ASAN 各 94 项通过，但完整 Release 用时 305.081 秒，比冻结基线慢 7.177 秒（2.41%）；delete/update 为 91.764 秒。代码审查发现顺序删除常把点 span 转成 affine span，查询时的常量 key 与 flush 时的 affine key 不同，因此热点不能命中缓存，每次 `FindGroup` 反而多付一次 key 比较。已撤回此缓存，不保留该优化，也不通过追加重复测量尝试挽救。

candidate15 对应 summary：`bench_logs/delta-lifecycle-16client-20261106/performance-16w-b85-candidate15-20261107/summary.json`。当前工作区回到无缓存路径、64 项叶块和 4K 整理阈值；最终 Release simulator 已重建，SHA256 为 `bcce8c0b6b85c3f0b4a031ddb29250dd6c3c0eb92831ff0351b4911108b49ee8`。当前代码的 Delta Debug 与 ASAN/LSAN 各 94 项通过，日志为 `validation-candidate13-debug-delta.log` 与 `validation-candidate13-asan-delta.log`。全量 CTest 最新通过版本仍是 candidate12。当前无缓存、4K 阈值与状态 Arena 组合还没有自己的完整性能运行；candidate13 的 293.777 秒是相同读索引结构但叶块分配仍在 rep Arena 的结果，candidate14 的 300.557 秒则使用状态 Arena和已撤回的 16K 阈值。为避免重复近 300 秒测量，此差异留作收敛验收时一次性测量。

### 2026-11-07：candidate19 与结构优化的起点

紧凑 run、bitmap word 操作及几何扩容、稀疏 run 二分定位、分组查找复用和 2 KiB 稳定键分配块统一做了一次 Release 完整负载。candidate19 为 298.448 秒，冻结基线 297.904 秒，慢 0.544 秒（0.18%），视为基本持平。insert 为 91.889 秒、delete/update 为 92.308 秒，基线分别为 91.566 秒、90.400 秒；当前没有大幅吞吐改善的证据。drain/reopen 均验证 31,163 条变更。阶段数据及哈希见 `performance-16w-b85-candidate19-20261107/summary.json`。后续结构改动没有纳入这次计时。

### 2026-11-07：有序叶块成为主索引，目录改用追加数组

本轮集中消除顺序 consume 的索引重建。此前即使所有 key 已在有序叶块中，仍会在 4K、8K、16K 等规模重写为 packed base；现在保留这些有序叶块，只在新增乱序节点数达到 `max(4096, base 条数 + 有序叶块条数)` 时整理三条流。若乱序节点数为 U，每次整理的总条数不超过 2U；复制工作可以由本次确实产生的乱序节点摊销。顺序流不再产生 packed 重写、旧代退休和对应 hazard 扫描。

顺序叶块的首键本来严格递增，因此将叶块 skip-list 目录替换为追加指针数组。数组几何扩容，Seek 二分叶首键后再二分叶内最多 64 项；目录构建累计 O(叶数)，目录定位为确定的 O(log 叶数)，跨叶按数组下标推进。每个叶块不再分配目录 key/node，也不再维护 skip-list 链接。旧数组与叶块同属读索引代 Arena，读者 pin 的 `ReadState` 覆盖所有旧根；增长只复制目录指针，原 key/value 字节始终稳定。纯叶块代的正反向扫描直接在叶内推进，首次乱序发布会使该模式重新定位并进入归并，避免遗漏插入到当前位置之后的 key。

这些索引结构都位于 memtable/WBM 预算之外；没有扩大 memtable 容量，也没有外移 payload。代价是纯顺序代保留叶头和几何扩容留下的旧目录数组，略高于最终 packed vector 的指针空间，但省去了顺序流整体复制及退休的临时峰值。没有增加持久化格式或新的读者回收协议。SST 联合目录尚未完成，不能把本轮内存索引变化描述为已有 SST 组织收益。

Page occupied 位图的 writer 缓存试验已撤回：在 x86_64 上它只是用另一组普通字段读写替换 relaxed atomic load，并额外增加分支和 Page 字段，不值得保留。当前仍是 CU writer 串行下的 relaxed load 与逐条 release store。

本轮增量 ASAN 构建成功，启用 `detect_leaks=1:halt_on_error=1` 后完整 Delta 99 项全部通过，用时 31.82 秒，无 ASAN/LSAN 报告。新增用例覆盖活跃游标跨三次目录根扩容、顺序叶内追加后转入乱序合并，以及正反方向的中间 key 发布；原有代际回收测试改用真正的乱序输入继续触发整理，保留 reader pin、旧指针释放前复查和多代回收验证；32K 单条批次测试确认纯顺序流零次 packed 重写且并发 Seek 可见。日志：`bench_logs/delta-lifecycle-16client-20261106/validation-ordered-directory-20261107.log`。Release simulator 构建成功。当前结构尚未进行新的 Release 性能计时；全量 CTest 最近通过版本仍是 candidate12。

### 2026-11-07：SST consume 页分离 builder 树与 reader 数组

此前 `DeltaCuConsume::DecodeFrom` 为每个 CU/event 创建一个 `std::map` 节点，已解码页整个 cache 驻留期继续保留树。现在解码直接构造一个连续有序 group 数组；常规有序编码的 group 构建为 O(G)，点查按数组二分，范围迭代沿连续 group 前进。每个 group 原有 range 和 prefix-max 数组继续保留，逻辑 consume 不展开。builder 的插入结构仍为树，维持乱序/交错 event 下的写入复杂度；写侧和读侧迭代器在构造时选择实例，逐项扫描不增加存储类型分支。

此改造取消了 reader 的每 group 树节点分配和约 32 字节链接开销，额外只有每个页对象一个数组容器；目录容量按编码的实际 group 数一次保留。共享 cache 的 charge 已按数组及其 range/prefix 容量计算。旧编码仍能解码；非常规乱序 group 输入在解码时排序，重复身份拒绝。编码往返结果、affine/bitmap/sequence、GlobalSeqno、可见性和 page fence 语义不变；没有新增磁盘格式，也没有在首次 SQL 查询时建立整个 CU 目录。

本轮完整 Delta ASAN/LSAN 为 101 项通过，用时 29.165 秒，无 sanitizer 报告。新增用例覆盖 512 个稀疏 event 的查找/迭代及编码往返、原编码乱序 group、分隔的重复 group、失败解码保留旧内容；原有 snapshot、缓存生命周期、flush/compaction/reopen 用例全数通过。日志：`bench_logs/delta-lifecycle-16client-20261106/validation-flat-consume-directory-20261107.log`。该结构尚无新的 Release 完整负载用时，不宣称端到端提速。设计中的持久化联合目录及更完整的段级回收仍待实施和验收；本轮改进覆盖缓存页的读取索引布局。

### 2026-11-07：统一结构改造，尚未编译验收

按最新要求停止 candidate20 的中途性能运行，部分结果作废，取消记录位于对应目录 `CANCELLED.txt`。此后先集中完成设计 A/B/D：持久化双通道有界多级目录替换 sampled DATA group/运行时 SourcePlan；外部段摘要按实际 payload 分配与安装的 consume span 累计，由后台按字节候选和静止尾部合并维护；编码不再复制整页到第二棵分组树。文件切分按设计 C 保留原生策略。没有修改 access、缓存容量或 memtable 容量。当前源码不受此前 101 项 sanitizer 结果覆盖，后续统一记录新验证结果。


#### 首版结构与代价

新目录在建表时记录每个真实 DATA block 和 consume page 的完整 internal-key fence 与 handle，两个通道各以 128 为扇出分层，合在一个 v1 根属性。小通道直接驻留叶根；大通道只驻留有界根，非根节点与 consume facts 按需进入原有共享 HyperClock。源数据、consume span 及其事务身份不为对齐目录而展开。旧 sampled DATA group 和运行时 SourcePlan 已删除；旧 SST 的 consume flat root 继续可读，DATA 使用原生 INDEX。

定位的额外工作为每层二分及一个目录节点读取，深度随块/页数对数增长；没有首次 Get/Seek 的全文件或全 CU 构建。完整 key 严格落在一个 DATA block 的 user-key fence 内才直达，边界多版本继续原生定位；前缀/范围游标的 DATA 加速只查询缓存中的目录，冷目录不阻塞原生 async DATA 定位。直接块读取的异步轮询必须清空上次 TryAgain 状态；回归已覆盖 deferred、inline-complete、NotSupported 和真实 IOError。

外部段节点按 4096 offsets 分配，编译期保证每个节点不超过 64 字节，另有每 CU 外部链头与最近节点、一个 CU 内发布指针及 allocator 开销。只累计 DATA 实际申请的 slab/payload 字节和安装的 consume 观察数，不复制 payload，不给每行加 owner，不增大 memtable 容量。段计数可能重复或滞后，仅作收益候选；普通 flush 继续用原有精确覆盖、CSN、snapshot 和文件 overlap 证明决定去留，Arena 仍整代释放。周期任务先检查阻塞边界，再合并同 CU/段摘要；候选字节至少 64 KiB 且占 payload 四分之一时可在写入期间维护，小尾部连续两次输入不变时推进。显式 flush/checkpoint 不受收益门槛限制。

consume 编码使用轻量 range 引用描述数组替代整页复制的第二棵分组树；普通 group 直接编码原 ranges，只有新合并的 affine run 使用临时内容。同身份 run 在输出前局部归并，不改变现有 facts 编码或删除身份。

#### 统一验证记录（已完成）

- Release 模拟器、ASAN Delta rep 和全仓 199 个 CTest executable 均已成功构建。默认 Debug `all` 另含 benchmark，其已有 LZ4 include 路径问题使该入口失败；本轮未改编译选项，完整正确性目标通过单独构建核验。
- 完整 Delta ASAN/LSAN：104/104，通过，27.940 秒。日志 `validation-joint-lifecycle-asan-final.log`。
- 事务/flush/recovery ASAN/LSAN：112 项完整运行，104 通过，8 项原先要求首次 sweep 立即完成小尾部回收的时序断言失败。将人工维护驱动改为两次静止观察，保留原有读取、精确删除、持久化和内存释放断言后，8/8 复跑通过（9.760 秒），无 sanitizer 报告。日志 `validation-joint-transactions-asan.log`、`validation-joint-quiet-sweeps-asan.log`。这两组覆盖 216 个不同用例，不将失败前运行记作全绿。
- 负载生成器 3/3，通过；candidate20 已取消，不纳入性能比较。
- 全量 CTest 注册 12,057 项，其中仓库已有 58 项 disabled，启用 11,999 项。初跑 880.98 秒，11,986 项通过，5 项旧静止尾部时序断言失败；另 8 项在测试 executable 重链窗口内无法启动（permission denied，执行安排问题）。固定 executable 后 CTest `--rerun-failed` 13/13 通过（3.38 秒），完整矩阵已关闭全部失败。两项长 FaultInjection 分别 858.94/859.79 秒，均通过。原始日志 `validation-joint-lifecycle-ctest.log`，复跑日志 `validation-joint-lifecycle-ctest-rerun.log`，对应 JUnit 保留两轮实际状态，不把初跑记作一次全绿。
- 当前 Release 完整负载使用 candidate21，沿用冻结基线 16 clients、16 warehouses、order_batch=85、cu_rows=60000、1 bucket、单个共享 6 GiB HyperClock；三个 CF 复用该对象。Release 已完成，结果如下。


#### candidate21：同配置完整负载结果

| 阶段 | 冻结 f4a2ed6（秒） | candidate21（秒） | 用时变化 |
|---|---:|---:|---:|
| 模型准备 | 26.063099 | 33.039236 | +26.77% |
| 基础导入 | 21.644438 | 21.964920 | +1.48% |
| 导入后主键构建 | 26.659971 | 26.501355 | -0.59% |
| 基础 merge/drain | 29.246815 | 20.892904 | -28.56% |
| 并发 insert | 91.565696 | 90.457211 | -1.21% |
| 并发 delete/update | 90.400142 | 89.318805 | -1.20% |
| 点查/前缀查询 | 0.438730 | 0.429699 | -2.06% |
| Stock-Level 存储模拟 | 0.032703 | 0.033489 | +2.40% |
| **完整负载** | **297.904141** | **294.299808** | **-1.21%** |

完整负载缩短 3.604 秒（1.21%），实际进程墙钟 295.71 秒，自然完成，未用硬超时。两个阶段的 durable drain 分别为 9.065 / 1.337 秒，基线为 16.380 / 1.213 秒；部分阶段计时嵌套，不将它们再次相加。drain 后与 reopen 后均校验 31,163 条变更，均 PASS。完整计时包含最终 drain 和 reopen，没有把回收工作移出窗口。

这只是按要求进行的一轮候选对冻结基线比较。主要可观察收益在基础 merge/drain（约 28.6%）；insert/delete 阶段各约 1.2% 改善，完整负载只有约 1.2% 改善，不能声称稳定的大幅吞吐提高。Stock-Level 多约 0.8 毫秒，没有证据表明该极短阶段存在稳定退化；也不将存储模拟等同真实 GaussDB SQL join。

峰值 RSS 从 7,498,464 KiB 到 7,395,360 KiB，减少 103,104 KiB（约 100.7 MiB，1.38%）；`time -v` 的文件系统输出从 17,285,680 到 15,885,000（诊断计数，非单独 SST 字节），减少约 8.1%。新增目录元数据和缓存占用没有在本轮单独拆分，不能把该总输出差直接归因于目录；也不能把小幅 RSS 差认作大幅内存收益。

剩余耗时主要仍为并发 insert/delete 合计约 180 秒。模型准备本轮 33.04 秒、基线 26.06 秒，这部分增长抵消了相当多的 merge/drain 收益；它不属于 Delta 数据结构本身，仍保留在总用时中，不通过排除它放大结论。后续若继续优化，应针对 DML 的存储访问与 DATA 分配/版本维护分析，而非继续叠加读时目录或调大容量。

完整结果、执行命令、binary SHA-256、源码 manifest、patch 和进程资源计数在 `bench_logs/delta-lifecycle-16client-20261106/performance-16w-b85-candidate21-20261107/`。与冻结基线使用相同 profile，单个 6 GiB 共享 HyperClock、相同 memtable 配置。工作区保留实现与测试，未提交或推送。

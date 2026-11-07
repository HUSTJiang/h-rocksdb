# RocksDB 负载模拟说明书、规模建议与迭代目标

本说明对应 `tools/gaussdb_read_chain_bench.cc`，通用入口为 `gaussdb_storage_bench`，兼容入口为 `gaussdb_read_chain_bench`。两个可执行文件使用同一份代码。当前已编译，尚未执行这些负载；本文的规模、强度、预算均为建议，不是实测结论。末尾 `/goal` 仅供后续激活，本轮不创建或启动目标。

## 1. 测量目的与统一条件

测量单个 RocksDB 实例在 8 个并发工作线程下，完成参考负载所对应的连续存储操作的能力。查询按整条调用链计数，写入按真实语句形态或模拟批次计数，不把一个 SQL 查询拆成若干独立 Get 后混报 QPS。

默认各 CF 共用一个 6 GiB HyperClock，Delta write buffer 为 256 MiB，其他 CF 为 64 MiB。禁止靠扩大 memtable、改变缓存归属或减少实际操作来制造优化收益。允许存储结构本身增加必要的辅助内存和 LSM 空间，但应记录代价。

当前只接受 `--threads=8`，没有已实现的 1/4/16 线程矩阵。所有线程访问同一个 DB，不等同于 8 个 bucket 或多 DN。

以普通 DB/Snapshot 的查询及 DB/WriteBatch 的混合写删作为隔离存储结构开销的微基准；`ingest` 单独保留组件自身 TransactionDB/GAUSSDB API，用来覆盖入库实际刷写和提交路径。两种 API 层次的成绩分别解释，同一负载的前后比较必须保持 API 不变。

## 2. 已实现的负载

| 参数 | 一次工作单位及调用链 | 主要观察点 |
| --- | --- | --- |
| `index_point` | 一条查询：Index Get → TID → Delta 行前缀迭代 → CUDesc Get | 索引定位、Delta 历史放大、元数据读取 |
| `index_scan` | 一条查询：Index Seek/Next → 每个命中行的 Delta/CUDesc 读链 | 游标准备、每行成本、CUDesc 查询内复用 |
| `stock_level` | 两次 district 读链 → 一次 order_line 有界扫描 → 每行 stock 完整点查链 | 单条复杂查询内连续小读的累积开销 |
| `ingest` | Delta 批量写入与提交 → 按 CU merge → 读取合并后的 CUDesc/剩余 Delta → 唯一性检查 → Index 写入 | Delta 入库到消费的生命周期及索引构建 |
| `concurrent_write` | 一轮按参考比例组合批量插入、stock/warehouse/district/customer 更新、orders UPSERT、history 插入 | 并发读改写、批次边界、历史增长 |
| `delete` | 一轮 order_line/new_order 范围删除、history 删除及伴随更新 | 定位、删除事件追加、Index Delete、更新读链 |

`index_point` 覆盖 Q1–Q5、Q10–Q14；`index_scan` 覆盖 Q6–Q9、Q15。类内均匀随机选择模板和合法键，可用 `q1`～`q15` 单独定位。默认 `index_point,index_scan` 按先后顺序分别测试，不混合统计。`point` 是另外提供的 15 模板混合诊断入口。

`concurrent_write` 以 `order_batch=N` 为一轮：order_line 插入 10N 行、stock 更新 10N 行、orders UPSERT N 行、new_order 插入 N 行、warehouse/district/customer 分别更新 N/4、N/4、N/2 行、history 插入 N 行，共 24N 次逻辑行变更。默认 N=4，因此一轮 96 次。标量 UPDATE 和 orders UPSERT 各自写入，不合并成一笔巨型批次；orders 使用新键分支。history 没有主键索引。

`delete` 也按 24N 次逻辑行变更组织，但包含删除与更新。SQL 删除写 Delta 删除事件，不能等同于物理删除 Delta event；merge 的历史消费才调用原生 Transaction::Delete。

## 3. 入库与 merge 的精确边界

默认 `--merge_every_rows=60000 --merge_tail=1`：每个逻辑 CU 满 60000 行、且入库事务提交后，执行一次同步 merge；表尾不足阈值也合并。参数同时决定逻辑 CU 行数，**不调整 memtable**。不同 CU 可以被不同线程并行 merge，它不是全局累计行数计数器。

入库保留以下原生组件 API：

1. 每行 `PutUnlock(Delta)`，每个入库批次末尾 `FlushWriteBufferToDB`。
2. 事务 `Prepare/CommitWithCsn`；merge 只消费已经提交的数据。
3. merge 扫描 Delta，写各列/虚拟列 CUDesc，逐键消费 Delta，再提交。
4. 建主键读取源数据，每键执行 `GetAllVersionsForDelta/RegisterAllversionIterator/SeekToFirst` 唯一性检查，然后 `PutUnlock(Index)/FlushWriteBufferToDB`。

已 merge 的 CU 在建索引时读取 CUDesc，由合成 base 行提供索引字段；未合并尾部继续扫描 Delta。CU ID/TID 保持不变。完整列文件生成、落盘、解压均排除，CUDesc 是合成描述符。最老 XID 由活动工作线程事务维护，不固定钉住所有历史。

`--merge_tail=0` 用来观察保留尾 Delta 的情况。`--merge_every_rows=0` 只用于拆分诊断，不是主验收配置。开启 merge 后按 CU 切分 COPY 事务，关闭后按 worker/table 提交；两者的用时差还包含事务边界变化，不能全部归因于 merge 算法。

merge 当前是有意简化的同步操作模板，不复刻 autovacuum 队列、时间/字节阈值、多版本长事务或真实后台并发调度。RocksDB 的 SST flush/compaction 仍正常运行，不能把这两种“merge”混为一谈。

## 4. 可以回答与不能回答的问题

| 可以回答 | 当前不能据此证明 |
| --- | --- |
| 同配置下某个代码修改是否减少完整读写链的用时 | 真实 SQL 的绝对耗时或 TPS |
| Index、Delta、CUDesc 操作放大和吞吐变化 | 优化器选择了哪种 JOIN/扫描计划 |
| 给定 CU 阈值下同步 merge 的组件内开销 | 真实后台 merge 的完成时机与调度收益 |
| 在保留操作形态下 memtable/SST/index 的性能差异 | 完整 GaussDB CSN、提交/回滚、恢复协议正确性 |

主要简化必须保留在报告中：

- 合成编码没有真实字段长度、可压缩性、TOAST 和所有 KVPack 类型细节；128 字节默认 Delta value 不是实测行宽。
- 普通查询模板使用 DB/Snapshot，固定执行 Delta 读取和 CUDesc 获取，只有查询内元数据复用；尚未完整模拟 Delta 已含所需列、覆盖索引和上层跨查询缓存引起的条件访问。
- Stock-Level 是指定的索引嵌套循环形态，不是 EXPLAIN 已验证的物理计划；不按真实客户端固定 ID 反复命中，参数会随机变化。
- 混合写删使用普通 DB/WriteBatch，不能将其成绩当成包含 TransactionDB/CSN 的事务成绩。history 删除用 CUDesc 枚举与合成命中 TID 代替外部列谓词执行。
- 多 bucket、多 DN、SQL 锁等待、网络、外部 XLOG/journal 和列文件 IO 不在模型内。上层缓存虽然被排除，它造成的 RocksDB 请求减少也没有完整复刻。
- 新键均匀分布、固定线程归属减少了同一行冲突；未模拟 UPSERT 冲突更新、热点行锁竞争、rollback 和 crash replay。

这些差异不妨碍固定模型的 A/B 存储基准，但不能将“较接近调用形态”写成“真实 SQL 完整重放”。后续提高逼真度时应同时更新冻结基线，不能让模型变化冒充代码收益。

## 5. 负载强度和数据总量建议

当前没有测量过吞吐。先使用以下起始配置，再按一次简短校准调整总量，使常用性能验证全过程约 300 秒完成；通过规模控制时长，不设置 290/300 秒硬超时。准备时间也要记录，不用“计时区间较短”掩盖漫长的单次验证。约 300 秒的预算针对日常性能验证，不强行套用于完整 CTest/ASAN 等正确性检查。

### 数据规模

W/D/C/I/O/L 分别对应 warehouses/districts/customers/items/orders/lines。九张表的逻辑行数是：

`R = W + WD + 2WDC + I + WI + 2WDO + WDOL`

不包括 history 的索引行数为 `R-WDC`。Delta 历史条目数、删除 tombstone 和 SST 物理版本另计，不能把 R 当作实际 RocksDB entry 数。

| 档位 | W / D / C / I / O / L | 普通 fixture/入库行数 | Index 行数 | 默认尾合并后的 CU/merge 数 | 用途 |
| --- | --- | ---: | ---: | ---: | --- |
| 冒烟 | 8 / 2 / 200 / 2000 / 100 / 10 | 43,624 | 40,424 | 9 | 运行正确性、参数和边界；不用于宣称性能收益 |
| 主验收起点 | 8 / 10 / 3000 / 10000 / 1000 / 10 | 1,530,088 | 1,290,088 | 31 | 8 并发、固定基线的日常比较 |
| 扩展压力 | 8 / 10 / 3000 / 50000 / 3000 / 10 | 3,810,088 | 3,570,088 | 66 | 默认负载太短、没有稳定触发 flush/compaction 时使用 |

CU 数按每表 `ceil(rows/60000)` 相加，线程并发不再乘 8。

**删除 fixture 的规模不同。** 未显式传 lines 时，删除模式自动设置 `lines=10*order_batch`。默认 order_batch=4，即 L=40：上述三档删除准备数据分别为 91,624、3,930,088、11,010,088 行。不能复用普通 L=10 的数量估计删除准备时间。不要直接把 order_batch 从 4 拉到 reference 的 200：此时 L=2000，默认其他维度下 order_line 会达到 1.6 亿行。

### 并发、批次与运行总量

| 项目 | 建议起点 | 说明 |
| --- | --- | --- |
| 并发 | 固定 8 | 当前实现的强度；不添加虚构线程参数 |
| Delta 写批次 | batch_rows=256 | 128/1024 可作为单独敏感性诊断，不能在候选侧单独调大 |
| 混合轮大小 | order_batch=4 | 24N 行变更/轮，保留参考比例；20/200 会改变语句大小和删除数据规模 |
| 缓存 | 一份 6 GiB HyperClock | 先固定，排查 CPU/结构瓶颈；默认数据很可能可驻留，不能宣称磁盘压力已覆盖 |
| 默认历史 | delta_percent=25, events=3, consume_percent=50 | 读 fixture 的配置；ingest 每行初始 event=1，不沿用这套预造历史 |
| 历史压力诊断 | events=16，其余先不变 | 用于检查 Delta 历史增长复杂度，不替代主验收配置 |
| merge | 60000，merge_tail=1 | 默认完整生命周期；30000/120000 仅做单独敏感性诊断 |
| WAL | wal=1, sync=0 | 主配置；wal=0 和 sync=1 的结果独立标记，不能混比 |

建议冒烟阶段：两类查询各 `--reads=8000`；混合写和删除各 `--operations=16`；入库跑完整冒烟数据集。此阶段仅检查断言、状态、命中数和源/目标数据，不能从少量延迟样本判断优劣。

建议初次性能校准：index_point/index_scan 各 30 秒，Stock-Level 可选 15 秒；混合写和删除各 30 秒；入库跑完整主验收起点。读预热设为每线程 1000 条查询，样本间隔先保持 64；Stock-Level 可设 sample=8，入库可设 sample=1 以捕获 CU 结束时的 merge。所有采样参数在基线和候选之间保持一致。

之后优先采用**冻结总工作量**验收：读使用 `--reads=N`，混合/删除使用 `--operations=N`，入库使用固定维度。用校准得到的全局速率乘目标时长，换成总查询数/总轮数，不再额外乘并发数。冻结后以完成同样工作量的墙钟时间比较，避免快的候选在定时测试中产生更多历史、使 A/B 数据状态不可比。

混合和删除一轮默认 96 次逻辑变更；例如 operations=4000 代表总共 384,000 次逻辑变更，8 线程均分 4000 轮。默认删除 fixture 最多有 20,000 轮互不重复的目标，不能请求超过该容量后仍按指定次数计算吞吐。若报告 exhausted_workers，必须按实际完成量解释，或另增数据量校准后重新冻结。

若全套流程超出约 300 秒，先减少主工作量或维度；若太短、只测到极少量内存写，适度放大数据。默认 6 GiB 缓存加合成可压缩数据不保证产生磁盘读压力，扩展档也不是“必然大于缓存”；只有实际工作集和 IO 证据支持时才归类为容量/IO 测试。进程重开仅清空新进程块缓存，不等于 OS 页缓存或磁盘冷启动。

## 6. 使用和结果解释

构建目标：`gaussdb_storage_bench`。参数与调用核对详见 [现有基准说明](gaussdb_read_chain_bench.md)。以下是将来可执行的例子，本轮不执行：

```sh
# 先准备一个独立、只供读测试使用的新目录。
build-stage4-lifecycle-release/gaussdb_storage_bench \
  --db=/tmp/storage-read-main --mode=prepare

# 点查、扫描单独测量；Stock-Level 可另行指定。
build-stage4-lifecycle-release/gaussdb_storage_bench \
  --db=/tmp/storage-read-main --mode=read \
  --benchmarks=index_point --seconds=30 --warmup=1000

build-stage4-lifecycle-release/gaussdb_storage_bench \
  --db=/tmp/storage-read-main --mode=read \
  --benchmarks=index_scan --seconds=30 --warmup=1000

# 每次写负载都使用新目录；ingest 默认已经开启 merge。
build-stage4-lifecycle-release/gaussdb_storage_bench \
  --db=/tmp/storage-ingest-main --mode=write --benchmarks=ingest

build-stage4-lifecycle-release/gaussdb_storage_bench \
  --db=/tmp/storage-mixed-main --mode=write \
  --benchmarks=concurrent_write --operations=4000

build-stage4-lifecycle-release/gaussdb_storage_bench \
  --db=/tmp/storage-delete-main --mode=write \
  --benchmarks=delete --operations=4000
```

prepare 和写模式要求目录不存在，不会自动清理已有目录。读目录 manifest 的维度/历史参数必须匹配；写目录不能直接作为读 fixture。ingest 是有限规模，`seconds` 不限制其数据量，也不接受 operations 截断导入。

性能报告至少保留这些内容：

- **主要成绩**：相同工作量的前台完成用时、吞吐；不得将不同工作单位的 QPS 直接比较或把两阶段入库行数相加称为去重入库行数。
- **末尾写债**：post_measurement_flush_seconds 单列。ingest 的 combined_foreground_seconds 包含同步 merge，但不含末尾 flush；flush 结束也不代表所有 compaction 完成。前台更快但 flush 更慢时，不能直接宣称完整入库完成时间减少。
- **辅助解释**：整条查询/整轮操作的采样 P50/P95/P99；各 CF Get/Seek/Next/Put/Delete、唯一性迭代次数、merge 次数、merged_rows、index_rows_from_CU。merge_worker_seconds 是线程累计用时，不是总墙钟时间。
- **资源代价**：峰值 RSS、memtable 字节数、SST 空间，以及必要时的 CPU/IO 诊断。部分指标需要后续由外部监测或单独诊断采集，当前输出并不全部提供。
- **可复现条件**：完整源码状态（包含当前未提交改动的快照/哈希）、Release 构建配置、命令、数据参数、机器/磁盘、API 层次、缓存、WAL、采样与预热。单独记录 HEAD 不足以冻结当前脏工作区。

当前只内置命中/事件/范围检查和计时后的末次写入抽样，不是全面正确性证明。第一次正式比较前必须运行冒烟，修复模型自身的问题；若改变工作负载语义、统计单位或数据生成规则，基线和候选都必须使用修正后的同一版本。

迭代时先根据操作放大与一次必要的 profiling 找主瓶颈，优先做 Delta memtable/SST/index 的结构改进。每项实现完成后先检查相关正确性，再跑受影响负载；最终统一跑主验收集合。只有失败、噪声或新风险才追加复测，不为获得好看的数字反复挑选结果。

## 7. 拟议 /goal（未激活）

/goal 以现有 8 并发纯 RocksDB 负载为基础，先完成小规模运行正确性核对和一次规模校准，冻结包含当前未提交修改的源码、数据生成规则、API 层次与配置，将常用单次性能验收全过程控制在约 300 秒，不使用硬超时。分别以完整 Index 点查链、Index 扫描链、默认含 merge/CUDesc/Delta 消费的入库、并发混合写入、删除作为固定总工作量的验收负载；Stock-Level、历史深度与不同 merge 阈值只作必要的定向诊断。明确记录模型与真实 SQL 的边界，修复会歪曲 RocksDB 调用数量或数据状态的模拟缺陷，基线和候选始终使用同一负载版本；不重跑原生 main，比较当前冻结基线与候选。

在满足事务可见性、命令快照、提交/回滚及恢复基本正确性的条件下，持续依据负载结果和必要的 CPU/操作放大分析，优先迭代 Delta CF memtable、SST 组织、索引及回收结构，兼顾 Index 点查和扫描；性能优先，避免为过度防御和无依据兼容增加热路径开销。不修改 access，不通过扩大 memtable、改变共享缓存策略、关闭默认 merge、减少工作量或弱化检查获得收益；允许有依据的辅助内存与 LSM 空间增长并报告代价。每轮完成具体改进后做针对性正确性回归和受影响负载对比，阶段收尾完成必要的完整正确性 CTest 与 ASAN/LSAN；性能以固定工作量完成用时为主，连同末尾 flush、延迟、操作次数、RSS/空间代价报告收益和剩余瓶颈，避免无新信息的反复测试。只保留收益有证据且正确性通过的修改。

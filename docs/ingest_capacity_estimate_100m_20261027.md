# 1 亿行入库：Delta、Index、CUDesc 容量估算

日期：2026-10-27。这是带明确参数的容量算例，没有运行 1 亿行基准，也没有测得实际 RAM/SST 大小。单位 GiB/MiB 按 1024 进制换算。只考虑一份数据，不乘副本数；总行数为各 bucket/表的总和。

本轮结论：不能用“活跃事务数 × 每事务行数”估算全部不能回收的 Delta。正常插入路径还至少要考虑各表/bucket 共享的当前 CU；按 60000 行容量，单表 100 个活跃 bucket 可留下最多约 600 万个插入位置，三个表为约 1800 万个。merge 排队、进行中的插入/更新及旧读取视图另外增加保留量。它们没有源码给出的固定全局上限。以下 0.5 节给出不依赖用户补充参数的源码算例；这不是实际 bucket 数或实测峰值。

## 0. 根据 access 和随附负载修正实际建模依据

此前的 256 B、两个索引、64 列、20 万行/秒和 60 s 是通用算例，不是参考负载的实际参数。后续模拟优先采用本节的源码模型。

### 0.1 批量 COPY 有直接 CU 分支

[BatchInsertBulkRowsForNonPartialInner](/home/cky/gaussdb-read-reference/access/cstore/cudescstreaming/cstore_insert_cudesc_streaming.inl:64) 按 ENABLE_DELTA 判断进入 Delta 或普通批插入；普通 [BatchInsertCommon](/home/cky/gaussdb-read-reference/access/cstore/cstore_insert.cpp:623) 直接 FormCU、SaveAll，并维护索引。

[deltarow_threshold 的说明](/home/cky/gaussdb-read-reference/access/common/reloption_list.cpp:426) 明确是“小于阈值进 Delta，否则进普通表”；[StoreBufferForValues 的注释](/home/cky/gaussdb-read-reference/access/cstore/cstore_insert.cpp:1966) 给出默认批容量 60000 行，并列出内存与文件缓冲触发条件。

因此 1 亿行 SQL 导入不能直接算成 1 亿条 Delta。以一个缓冲、60000 行满批、没有中途提前 flush 的简化大批导入为例：1666 个满批和 40000 行尾批。若满批按正常阈值选择直接 CU，则满批不形成同等行数的 Delta；尾批是否进入 Delta 仍取决于阈值。多 bucket、分区、并发和提前 flush 会产生更多独立尾批，不能把这个算例的 40000 当成全库上限。

附件缺少 ENABLE_DELTA 宏的定义和 COPY 执行器，因此这里确认可见分流与其普通批插入实现，不宣称已确定每一种 COPY 的实际分支与运行时阈值。

### 0.2 随附并发负载的确定数量

[负载默认值](/home/cky/gaussdb-read-reference/tpcc_lsm_upper_workload.txt:337)：16 个客户端，每客户端 100 个事务批次。生成器在一次 BEGIN/COMMIT 中实际发出：

- order_line INSERT 500 条候选行。
- stock UPDATE 300 条目标行。
- orders UPSERT 200 条候选行。
- new_order INSERT 200 条候选行。

共 1200 个行操作目标/事务；生成器摘要只把前三项相加，漏计 new_order 的 200 条。见 [生成器](/home/cky/gaussdb-read-reference/tpcc_lsm_upper_workload.txt:1084) 至其 COMMIT。

16 个客户端各执行一个事务时，最多约 19200 个行操作目标处于这些活跃事务内。整轮计划 144 万条插入/UPSERT 候选、48 万条 UPDATE 目标，共 192 万行操作目标。实际影响行数、事务是否成功，以及每次 SQL 修改生成几条 Delta 记录仍需执行/计数，不能把目标数作为实测结果。

03_load_data.sql 是逐表的 COPY；数据生成程序 gen_data.py 和 CSV 未附在参考目录，无法从该脚本推出基础数据在九张表中的精确行数分布。

### 0.3 merge 阻塞与保留边界

[HtapGetInsertMergeRelList](/home/cky/gaussdb-read-reference/access/cstore/cstore_htap_buffer_automerge.cpp:173) 要求入队超过 2 秒，并且 CU 已不是当前写入 CU。LSM 开启时一次该函数调用选取一个插入 CU 后结束；这不是“一秒只能处理一个 CU”的吞吐结论，也不构成队列长度上限。

[GetV3OptNextCU](/home/cky/gaussdb-read-reference/access/cstore/cstore_htap_buffer_insert.cpp:752) 按行数与字节预算分配当前 CU，空间不足时推进并将旧 CU 入队；[JudgeCuidIsNotCurrentUse](/home/cky/gaussdb-read-reference/access/cstore/cstore_htap_buffer_insert.cpp:1105) 识别当前写入 CU。

[ScanMergeCUNormal](/home/cky/gaussdb-read-reference/access/cstore/cstore_htap_am_opt.cpp:1026) 遇到进行中的插入/更新会设置 m_existsInprogressInsert 并停止本次扫描；[HtapMergeOneInsertCU](/home/cky/gaussdb-read-reference/access/cstore/cstore_htap_buffer_automerge.cpp:394) 跳过该 CU 并重新加入候选。因此一个未提交增量记录可能使同 CU 的其他已提交 Delta 暂时不能被 merge 消费。

正确的保留模型应按不相交的状态集合计数：

```text
不能回收的 Delta 记录 = 当前写入 CU 中的实际增量记录
                       + 已封闭但被未提交操作阻塞的 CU 中的实际增量记录
                       + 排队/正在处理/消费事务未提交的增量记录
                       + merge 后仍受旧 snapshot/iterator 约束的旧版本
```

这里统计实际 Delta 记录，不把更新所针对的整个已形成 CU 的所有基表行都计入 Delta。插入型 CU 的行位置容量约束也不能限制同位置反复更新产生的版本条数。

源码没有给上述排队和旧版本集合设置一个固定的全局行数上限。前面提到的 19200 只是活跃 SQL 行操作目标，不是 Delta 峰值上限。若 merge 落后或事务/旧 snapshot 长时间保留，保留记录可以累积到全量。

模拟器应直接维护这些状态集合，在提交、CU 推进、入队、merge 和旧视图释放时更新计数，测得峰值；不再预设“Delta 平均驻留 60 秒”。

精确的队列条件是整数秒字段 `secs > 2`，不是一个精确的 2 s 定时器；调度还会增加等待。进行中的记录导致重新入队，也会重新设置 addTime。这些条件规定了不能提前消费的阶段，没有规定最长等待时间。

### 0.4 参考 DDL 的实际列数和索引数

| 表 | 用户列数 | 声明的主键索引数 | 主键列数 |
| --- | --- | --- | --- |
| warehouse | 9 | 1 | 1 |
| district | 11 | 1 | 2 |
| customer | 21 | 1 | 3 |
| history | 8 | 0 | 0 |
| item | 5 | 1 | 1 |
| stock | 17 | 1 | 2 |
| orders | 8 | 1 | 4 |
| new_order | 3 | 1 | 3 |
| order_line | 10 | 1 | 4 |

这些计数由参考文件 CREATE TABLE 段逐表提取；脚本也注明未创建单独二级索引。应按实际表行数加权计算 Index 和 CUDesc，而不采用前面的“所有行两个索引、64 列”作为默认负载。

### 0.5 从实际代码主动推导同时保留量

#### 当前 CU：按表/bucket 计数，不能按客户端计数

`GetV3OptNextCU` 在同一关系的共享分配表里选择 `entryArr[nodeIdx]`，各客户端共同填充该 bucket 的当前插入 CU。令有效写入分流数 B 为“实际有增量写入的表/bucket 对数”，每个 CU 行位置容量 R 暂取源码注释中的 60000：

```text
当前 CU 中的插入位置数 ≤ Σ(各表/bucket 的 R)
单表同一 R 时 ≤ B × 60000
```

字节阈值 `BULKLOAD_MAX_MEMSIZE/2` 或提前推进可能让 CU 更早封闭，降低当前 CU 的位置数，但会把数据转入待 merge 集合，不等于立即回收。该上限不包括旧 CU、同位置多次更新/多版本、删除操作元组或内存中仍未释放的无效记录。一次满行批次还有独立 `nextWholeCUID` 分配分支，不能把全部直接 CU 数据算进当前 Delta CU。

下表只估当前插入 CU 的容量边界，不附加一个没有依据的“平均驻留 60 秒”。Delta value 为 256 B 仍只是行宽算例，每个 Delta user key 为 28 B：

| 实际写入流 | 当前 CU 插入位置容量合计 | 对应 key+value 原始量 |
| --- | --- | --- |
| 单表、1 个活跃 bucket | 6 万 | 16.25 MiB |
| 单表、16 个活跃 bucket | 96 万 | 0.254 GiB |
| 单表、100 个活跃 bucket | 600 万 | 1.587 GiB |
| 三个表、各 100 个活跃 bucket | 1800 万 | 4.761 GiB |

这是容量边界，不代表每一时刻都填满。均匀连续写入、各流填充相位充分分散时，“平均半满”可作为次级近似，但不是源码保证，不能据此把峰值预算减半。

#### 附件负载：144 万条插入/UPSERT 候选可能大量还没离开当前 CU

[默认配置](/home/cky/gaussdb-read-reference/tpcc_lsm_upper_workload.txt:337) 是 16 客户端、每客户端 100 事务、100 个仓库键。生成器每事务选一个 w_id，其 order_line、orders、new_order 都按各自仓库列散列分布。

| 表 | 整轮插入/UPSERT 候选数 | 若均匀分散到 100 个不同有效 bucket，每 bucket 的平均数 |
| --- | --- | --- |
| order_line | 80 万 | 8000 |
| orders | 32 万 | 3200 |
| new_order | 32 万 | 3200 |
| 合计 | 144 万 | 三张表独立分配 CU，不能合并成同一 CU |

100 个仓库值不等于 100 个实际 bucket：哈希碰撞、bucket 数与节点分布会改变有效分流数。这里无需假定实际值，可以直接推导：当分流较多、记录确实走 Delta、字节阈值未先触发且时间推进尚未发生时，这些每流几千行的小批数据完全可能一直处于当前 CU；提交 SQL 事务本身不会把当前 CU 自动变成可 merge CU。144 万条候选的 key+value 算例是约 **390.0 MiB**，而不是只按同时活跃事务里的 1.92 万个操作目标预算。

这不是对随机生成结果的实测；orders 也可能走冲突更新，stock 的 48 万次 UPDATE 目标还会增加 Delta 操作记录。不能把 144 万或 192 万操作目标直接当作精确物理记录数。相反，这说明该负载在小数据阶段就可能出现“事务已经提交很多，但当前 CU 中的 Delta 尚不能 merge”的保留形态。

#### 推到 1 亿行时的判断

- **大批 COPY 的满批直接 CU 路径**：已直接形成 CU 的行不占同等规模的 Delta；保留量主要来自确实进入 Delta 的小批/尾批、并发修改及旧版本，不能用全量 1 亿行估 Delta 常态。
- **单表小批增量、100 个活跃 bucket**：先按最多约 **600 万个当前 CU 插入位置**建立结构性工作集，再加已封闭 CU 积压与版本保留；V=256 B 时，这一项约 **1.59 GiB 原始数据**。
- **三个表小批增量、各 100 个活跃 bucket**：对应项可到 **1800 万个位置、4.76 GiB 原始数据**。这是按附件三张插入表结构扩展到大规模持续写入的条件算例，不是宣称基础 1 亿行一定按该比例分布。
- **大事务使全部 1 亿条记录进入 Delta、merge 一直被事务阻塞**：可以同时保留全量，V=256 B 时约 **26.45 GiB 原始数据**。这依赖实际 Delta 分流，不能套到所有 COPY。
- **持续更新及旧视图**：SQL 有效行数为 1 亿不能限制物理历史记录数；若不限制这些状态的寿命，记录数量甚至可以超过 1 亿。

因此我采用的估算方法是：用表/bucket 当前 CU 容量确定无法忽略的结构项，用真实事务和 merge 状态另加积压项，而不把任意驻留秒数当成既定事实。

#### 逻辑可回收不等于 RAM 已释放

上层 merge 生成最终 CU/CUDesc 后，对精确 Delta key 写事务 Delete；消费事务尚未提交、旧 snapshot/事务视图或 iterator 仍需旧记录时，不能立即物理回收。即使这些条件都满足，普通 RocksDB memtable 的 Delete 也只是追加记录，原 Put 的 arena 空间通常仍要等所属 memtable 及引用释放。见 [memtable 编码与分配](/home/cky/h-rocksdb/db/memtable.cc:967) 和 [immutable iterator 引用来源](/home/cky/h-rocksdb/db/memtable_list.cc:214)。

V=256 B 时，普通 memtable 单条编码在 284 B 的 key+value 外还有 8 B internal sequence/type、1 B key 长度和 2 B value 长度，即至少 295 B，再加配置的 memtable 校验字节、索引节点、对齐及 arena 空洞。WriteOptions 的 `protection_bytes_per_key=8` 不能直接当作 memtable 校验配置；后者由 `memtable_protection_bytes_per_key` 决定。WriteBatch、Delete、缓存和未释放旧 arena 另计。因此 4.76 GiB 不能当作 1800 万条记录的实际 RAM 上限。

对应的内存周转方案见 [Delta CF 索引与全流程性能优化实施设计](delta_cu_index_performance_implementation_design_20261029.md)。本轮只做源码推导和设计，不运行模拟或测试。

## 1. 三类容量的增长方式

- Delta 峰值由未提交、等待 merge，以及 merge 后仍受旧读取视图约束的增量记录组成。更新/删除和多版本另有开销。
- Index 基本随累计有效行数、索引个数和索引键宽增长，merge 后通常继续存在。
- CUDesc 主要随 CU 数、列数和描述版本增长；删除位图与 CU 行数相关。

下文的原始量主要统计用户 key/value。它不等于实际内存，也不等于压缩后 SST。

## 2. Delta

本仓库的 Delta user key 是 28 字节，见 [delta_key.h](/home/cky/h-rocksdb/delta/delta_key.h:18)。令平均序列化 Delta value 长度为 V，平均原始记录为 28+V 字节。V 包含 Delta 操作元组的序列化开销，不能直接用 SQL 字段长度代替；外部 TOAST 数据单列。

假设 1 亿条增量行记录同时存活：

| V | key+value 总量 |
| --- | --- |
| 100 B | 11.92 GiB |
| 256 B | 26.45 GiB |
| 512 B | 50.29 GiB |
| 1024 B | 97.98 GiB |

假设 V=256 B、到达速率为 20 万行/秒，且事务可及时提交、merge 与安全回收能持续追上，则按平均驻留时间估算的原始工作集为：

| 平均驻留时间 | 同时驻留行数 | key+value 总量 |
| --- | --- | --- |
| 10 s | 200 万 | 0.53 GiB |
| 30 s | 600 万 | 1.59 GiB |
| 60 s | 1200 万 | 3.17 GiB |
| 300 s | 6000 万 | 15.87 GiB |

这是稳态平均估算，不是峰值保证。峰值还受并发事务大小、merge 积压和旧 snapshot 的长尾约束。若单个 COPY 事务写完 1 亿行才提交，不能假定这些尚未提交的行都被后台 merge 提前消费；该情况下应按全量未消费的量级规划。

## 3. Index

令第 i 个索引的平均已编码 user key 长度为 Ki，TID value 暂按 8 B，忽略可选恢复数据，则原始量为：

```text
Index 原始总量 ≈ 1 亿 × Σ(Ki + 8)
```

参考 [LSMInsertCommon](/home/cky/gaussdb-read-reference/access/clsm/clsm.cpp:38) 使用 TID 首部并可附加恢复数据。8 B 是此算例的 TID 假设，真实布局与恢复字段需实测。

| 平均编码 key | 单个索引 key+value | 两个相同宽度索引 |
| --- | --- | --- |
| 24 B | 2.98 GiB | 5.96 GiB |
| 48 B | 5.22 GiB | 10.43 GiB |
| 96 B | 9.69 GiB | 19.37 GiB |

例如每条 internal key 另含 8 B，则每个覆盖 1 亿行的索引再增加约 0.75 GiB 的未压缩记录字节；块编码、前缀压缩和 SST 压缩会改变实际落盘量。memtable 节点、分配和缓存占用也需单列。

## 4. CUDesc

先假设单一大表、CU 平均行数 R、列数 C，组数 G=ceil(1亿/R)。多表/多 bucket/分区时应逐个求 ceil 后求和，未填满的小 CU 会增加组数。

这个算例假设：每普通列描述 user key 32 B、value 512 B；每 CU 另有一个虚拟列描述，固定 key/value 开销共 160 B，加每行 1 bit 的未压缩删除位图。不是对生产 wire format 的测量，未包含其他 rowgroup/特殊描述和多版本。

```text
CUDesc 原始量 ≈ G × [C × 544 + 160] + 1亿 / 8
```

| 平均 CU 行数 | 32 列 | 64 列 | 100 列 |
| --- | --- | --- | --- |
| 6 万 | 39.85 MiB | 67.52 MiB | 98.66 MiB |
| 1 万 | 179.46 MiB | 345.48 MiB | 532.25 MiB |
| 1000 | 1.65 GiB | 3.27 GiB | 5.09 GiB |

这说明 CUDesc 的体积对平均 CU 填充程度非常敏感。宽 min/max、变长字段、其他特殊描述或频繁更新会改变估算。

## 5. 一个统一算例

假设：Delta value 256 B、两个平均编码 key 48 B 的索引、64 列、平均每 CU 6 万行。

| 项目 | 事务及时提交，驻留 60 s、20 万行/s | 1 亿条 Delta 同时未消费 |
| --- | --- | --- |
| Delta key+value | 3.17 GiB | 26.45 GiB |
| 两个 Index key+value | 10.43 GiB | 10.43 GiB |
| 最终 CUDesc key+value/位图 | 约 0.066 GiB | 约 0.066 GiB |
| 规划量相加 | 约 13.67 GiB | 约 36.95 GiB |

这些分项相加用于容量预算；全量 Delta 未消费时，最终 CUDesc 尚未全部形成，不能把右列理解为每个分项峰值一定同时出现。

## 6. RAM 与落盘峰值需要另外计算

原始量之外还包括：internal-key 元数据、memtable 节点与 arena、WriteBatch、GDCT、活跃版本、块缓存、WAL、MANIFEST，以及 compaction 同时保留输入和输出的空间。SST 压缩则可能降低落盘字节。不能对所有对象统一乘一个“准确放大倍数”。

参考配置的 Delta 单个写 buffer 为 256 MiB、最多 2 个，是每个 bucket DB 的 CF 设置。多个 bucket 的名义写缓冲预算叠加；它既不等于整个数据库的 Delta 总大小，也不等于进程真实峰值内存。见 [参考默认配置](/home/cky/gaussdb-read-reference/access/rocksdb/dbmgr/kv_conf_types.cpp:76)。

未来获准模拟时应输出实际编码 key/value 字节、各 CF memtable/缓存与 SST 字节、WAL 字节和本地空间峰值，并分别考察大事务积压与可持续 merge 两种情形。本轮已经按源码主动推导 CU 分配容量与附件事务规模，见 0.5 节；未把运行时未知的分流比例、行宽、有效 bucket 数及保留时间假装成确定值，也没有运行模拟或测试。

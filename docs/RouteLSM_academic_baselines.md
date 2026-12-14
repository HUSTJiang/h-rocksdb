# RouteLSM 与全局过滤器的可比性核查

核查日期为 2026 年 12 月 12 日。在论文原文、作者主页和本次查到的公开仓库中，尚未定位可验证的 Chucky 或 GRF 作者整机实现。这个结论只覆盖下述来源。完整值 db_bench 和 YCSB 主图继续保留已有的实测系统。本轮另做一项独立的静态目录实验，回答同等局部空间下的误选问题。

## 作者实现核查

| 论文 | 可核查的来源 | 对齐难点 |
|---|---|---|
| Dayan、Twitto，[Chucky，SIGMOD 2021](https://doi.org/10.1145/3448016.3457273) | [原文第 3、4 节](https://nivdayan.github.io/chucky.pdf#page=4)说明每个物理版本保留指纹和位置，按来源组合编码。[实验第 5 节](https://nivdayan.github.io/chucky.pdf#page=11)使用作者自建的 Dostoevsky 系列引擎。[作者发表列表](https://www.nivdayan.net/publications)提供论文与报告。本次读取作者 GitHub 目录和相关文件，[FilterLibrary 的 CuckooFilter.java](https://github.com/nivdayan/FilterLibrary/blob/7c937da1b0d84a3a17fed6be8c35367b0af330ae/filters/CuckooFilter.java)是普通成员过滤器。 | 作者的普通布谷鸟过滤器不提供压缩来源、归并时的位置维护及完整 DB 接口。系统计时需验证文件替换、并发刷新、删除、可见性和恢复。 |
| Wang 等，[GRF，SIGMOD 2024](https://doi.org/10.1145/3654944) | [原文第 4 节](https://people.iiis.tsinghua.edu.cn/~huanchen/publications/grf-sigmod24.pdf#page=8)用末层键构造 CDF，在有序指纹上记录形状信息。[第 5 节](https://people.iiis.tsinghua.edu.cn/~huanchen/publications/grf-sigmod24.pdf#page=15)要求插入时可知未来的 run-ID 轨迹，并给出分区归并下的推广。[第一作者主页](https://hengrui1230.github.io/)和[合作者主页](https://people.iiis.tsinghua.edu.cn/~huanchen/index.html)收录该文。[第一作者名下的 Proteus](https://github.com/Hengrui1230/Proteus/tree/7580c5b8d184afd19f3fdaf10f782344bdf552f5)对应另一篇 SIGMOD 2022 论文。 | 本文三文件精度实验没有末层键供训练。将全部上层键拿来训练会改变模型和未来键分布。RouteLSM 部分归并也不能直接假定满足形状编码的调度约束，需在独立整机协议中核对。 |

还检查了 [Hengrui1230](https://github.com/Hengrui1230?tab=repositories) 与 [nivdayan](https://github.com/nivdayan?tab=repositories) 的公开项目和候选项目的默认分支目录，按 GRF、Chucky、LSM-tree 和 RocksDB 等关键词交叉检索。仓库可见性会变动。第三方代码未重分发。GRF 论文[第 6.1 节](https://people.iiis.tsinghua.edu.cn/~huanchen/publications/grf-sigmod24.pdf#page=16)本身也描述了作者自做的 Chucky 对照，不能据此确认两种原始引擎的代码可获得。

## 可重放的等预算机制对照

在三份等大上层文件上，独立实现四槽布谷鸟目录，借鉴 Chucky 的来源排序和组合编码。四槽只可能出现 15 种三来源多重组合，因此每桶可以用 4 位保存四个来源。另做每槽用 2 位存来源的控制。该实现使用环上反射映射、固定指纹长度和有序溢出数组，没有实现原论文面向任意层级的编码优化，也没有接入完整 Get。

对照仅限保留的局部目录及文件表，预算 488,000 字节。实测 RouteLSM 生产投影的分配量为 487,840–487,856 字节。[独立测得](../paper/experiments/research/arena.csv)分配器对象和共享控制块共 104 字节，整份计入后为 487,944–487,960 字节。布谷鸟目录计入文件表、解码表、溢出预留和页尾空闲共 487,424 字节。两者均不计临时构建内存、共享哈希上下文、磁盘元数据、分配器外部记账和进程其他内存。每组三文件各有 10 万条记录，遍历全部不同键，并对文件键域交集内的 65,536 个缺失键执行查询。下表为三组新增种子 43001、43013 和 43037 的中位数。

| 物理版本分布 | 结构 | 首文件正确率 | 缺失键误选率 |
|---|---|---:|---:|
| 30 万不同键 | 生产投影，22 位类 | 97.65% | 6.84% |
| 同上 | 独立布谷鸟目录，10 位指纹、逐槽来源 | 99.76% | 0.72% |
| 同上 | 独立布谷鸟目录，11 位指纹、组合编码 | 99.88% | 0.38% |
| 同上 | 独立布谷鸟目录，9 位指纹、组合编码 | 99.51% | 1.46% |
| 20 万不同键，5 万键各有三版本 | 生产投影，22 位类 | 98.51% | 4.60% |
| 同上 | 独立布谷鸟目录，10 或 11 位指纹 | 容量不足 | 容量不足 |
| 同上 | 独立布谷鸟目录，8 位指纹、逐槽来源 | 99.40% | 1.93% |
| 同上 | 独立布谷鸟目录，9 位指纹、组合编码 | 99.69% | 0.99% |

在原图 2 的三组种子上，先核对生产投影与 M2-MOTIVATION-002 的全部成员、负样本摘要、首文件命中和误选计数。首轮 48 位桶在重复版本下耗尽 512 项预留，因此追加 40 位桶，将预留增至 10,240 项，再用上述三组新种子复核两种格式。多版本布局含 1 万条最新点墓碑。三组新输入在本实现的固定桶映射、插入顺序和置换上限下需要 9,017–9,388 个溢出项。这个数量与具体插入实现直接相关，不能解释为 Chucky 的容量界限。

**论文应明确静态精度的代价。** 在这个局部预算下，独立组合编码目录给出更高的首文件正确率，也更少误选缺失键。RouteLSM 需要用条件更新、发布和回退语义说明工程价值。只有静态结果无法推断完整请求吞吐、维护 CPU 或写放大。下一项可比实验应在同一批次文件替换中检查每次提交的成员、版本和删除，计量构建峰值与并发旧视图持有成本。

[英文协议与运行命令](../paper/experiments/research/README.md) · [逐项数据](../paper/experiments/research/census.csv) · [原 SST 计数](../paper/experiments/research/m2.csv) · [核验脚本](../paper/experiments/research/check.py)

## 四引擎比较中的写入确认与读取器开销

以下路径相对于冻结源码 `build/route-paper-worktree/` 和 Disco 作者提交 `a2c6e0f`。复核使用的 [RocksDB 适配器](../paper/experiments/point/rocks_adapter.cc) 与 [构建步骤](../paper/experiments/peers/build.py) 确认了重启间隔。对照重编译的 RouteLSM 静态库 SHA-256 以 `39f50d2d85c99704` 开头，混合客户端以 `b6b7a95281cb4653` 开头，两者均与原批次一致。作者库以 `e4bb266c62e8d67f` 开头，[构建记录](../paper/experiments/peers/mixed/evidence.json)可回查。对四引擎点查和单字段 B/A 所留存的上游与 RouteLSM 共 48 份 OPTIONS 文件逐份核对了 WAL、mmap、直接 I/O、流水写和内存表过滤设置。

### 异步 WAL 的确认时刻

[两种 RocksDB 适配器](../paper/experiments/point/rocks_adapter.cc)使用默认 WriteOptions，开启 WAL、sync=false，所有抽查库 manual_wal_flush=false。`db/db_impl/db_impl_write.cc` 第 1488、1502–1516 行合并写入组并提交日志记录。`db/log_writer.cc` 第 167–170 行与 `file/writable_file_writer.cc` 第 323–349 行在日志记录结束时把用户态缓冲交给操作系统。多个更新可以共用一个记录，提交到操作系统仍不等于落盘。

两种作者配置的 [xdb.c 第 136–201 行](https://github.com/SheldonZhong/disco/blob/a2c6e0fa6c1c2ab12c590a5dceef98265d3006b6/xdb.c#L136-L201)使用 256 KiB 用户态 WAL 缓冲，普通更新可在缓冲提交前返回。缓冲区大小由 [lib.h 第 101–102 行](https://github.com/SheldonZhong/disco/blob/a2c6e0fa6c1c2ab12c590a5dceef98265d3006b6/lib.h#L101-L102) 和 [xdb.c](https://github.com/SheldonZhong/disco/blob/a2c6e0fa6c1c2ab12c590a5dceef98265d3006b6/xdb.c#L18-L21) 确定。热键覆盖时它还会按[新旧记录大小之差](https://github.com/SheldonZhong/disco/blob/a2c6e0fa6c1c2ab12c590a5dceef98265d3006b6/xdb.c#L1030-L1049)更新内存表计量。同为 4 MiB 内存表并不保证相同的刷盘频率。因此主图比较各引擎异步 WAL 下的客户端吞吐和计入最终排空后的速率，不能宣称逐事务崩溃持久性相同。任何放宽确认语义的调参都需要单列。

### 单字段 B 的前台差距

从[逐窗口延迟](../paper/experiments/four_engine_latency.csv)和[B/A 时钟](../paper/experiments/peers/mixed/windows.csv)复算，RouteLSM 和 DiscoDB 的读 P50/P99 为 2/5 与 1/3 µs，更新 P50/P99 为 8/22 与 2/6 µs。前台耗时中位数分别为 2.636 和 1.405 秒，最终排空为 0.024 和 0.240 秒，差距在排空前就已出现。更新包含应用校验器锁内的完整 Put，读包含前后版本检查和返回值校验。不能仅据分位数估算引擎内部 CPU。

冻结代码 `db/epoch/epoch_engine.cc` 第 2208–2225 行先查活跃和不可变内存表，`db/memtable.cc` 第 1299–1355 行表明空表直接返回，非空表在没有内存过滤器时会访问底层表结构。原配置 memtable_whole_key_filtering=false 且 memtable_prefix_bloom_size_ratio=0。可在两端同样开启全键内存过滤器，配对测试 0.01 和 0.02 的比率，并计量内存表访问、过滤器拒绝率及内存峰值。它针对有活跃更新的负载，不能用来解释已排空的只读测试。该判断是待验证的机制假设。

### db_bench 命中的帧复制

实际配置为 allow_mmap_reads=true、use_direct_reads=false、无压缩。`env/fs_posix.cc` 第 239–252 行创建只读映射，`env/io_posix.cc` 第 1028–1042 行返回映射内的指针，`file/random_access_file_reader.cc` 第 213–226 行将该指针传给读取器。`table/epoch_slab/read_table.cc` 第 445–459 行在结果指针与调用者缓冲不同的情况下复制整帧。第 1180–1221 行在校验后查找完整键和可见序号，并把值复制到用户可持有的存储。第 1324–1331 行缓存本次查询已做的过滤器判定，不能把两个调用点相加当作两次计算。

独立的[小型预检及正式协议](../paper/experiments/borrow/README.md)只在默认 POSIX 文件系统且读取器仍由版本固定时借用未压缩映射帧，保持 CRC、完整键、序号、回调和自有返回值。元数据、迭代器、通用读取器和非映射访问保留原处理。小库预检共读取 171,987 个数据帧、720,978,601 字节，基准全部走复制，候选全部走借用，两者验证相同数量的 CRC。另在 mmap 开关两档校验快照、更新、删除以及关闭和重开后保留值，关闭 mmap 后借用次数为零。该实验独立于论文四引擎主图。


**四库配对结果。** [正式窗口](../paper/experiments/borrow/pairs.csv)在四个新种子对上交替先后次序，两个读取器逐库使用相同的 SST 和请求流。控制组静态库与冻结库、可执行文件与主图完整值 db_bench 的 RouteLSM 二进制逐字节一致。每个窗口预热 100 万条后读取 1,600 万次，缺失目标 10%，每次命中校验全部 80 字节。借用与复制的吞吐比中位数 0.987，范围 0.971–1.014，四组中仅一组提高。P99 比值中位数 1.014，范围 0.996–1.026。

[独立计数版](../paper/experiments/borrow/audit.csv)在每库计时后重放，每端每库 100 万次预热和 80 万次请求。四库合计每端 6,880,586 个映射点查数据帧均请求 CRC 校验。候选借用 6,850,652 帧（99.56%），共 28,641,088,698 字节，其余 29,934 帧仍复制。此计数包含通用点查和最新值路径上调用者提供缓冲区的帧，不能直接换算为正式窗口中的内存流量或设备 IO。跨关闭保留值和故意破坏一字节后的 CRC 拒绝检查在[八种构建与访问方式组合](../paper/experiments/borrow/tests.json)中均通过。该修改减少了绝大部分映射帧复制，未显示稳定的吞吐收益，保留原实现。

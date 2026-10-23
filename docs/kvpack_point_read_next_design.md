# KVPack 点读进一步加速：当前热点与后续方案

日期：2026-10-23。增强代码、Debug/Release 编译、92 项正确性测试及本轮验收已经完成。40M 点读为 2.424M ops/s；入库/后台的同核反向复测各项回退均小于 5%。点读和范围性能按用户后续指令标记完成，不再追加复测。具体口径、首轮失败记录及最终对照见第 7 节。

实现采用 48B 的 resident DATA block 条目，first-key 存在时另加 16B/条目，替换原主数组；cache 模式继续用原条目布局。radix 和 metadata 路由只在点读触发的 resident 目录构建中生成。DATA 点读采用 32 段请求内 scratch，在正向匹配成功后物化真实 internal key；缺失和不适用记录保留原生定位。Bloom hash 仅在输入就是当前 Get 的完整 key 且 reader 支持原生 64-bit hash 时复用。

本轮门槛为：HyperClock 5GiB、filter/index 常驻、64 前缀、40M keys、8 线程各 40M 点读；加速开启不得低于先前 2.121M ops/s。入库、聚合 flush、compaction、drain 后整体入库、范围扫描及范围删除相对本轮冻结的原候选回退均不得超过 5%。编译、正确性与性能分阶段执行。冻结引擎与候选使用同一版基准工具；后台统计只在双方相同开启的维护负载中收集，不进入点读成绩。

## 1. 为什么当前收益有限

八组合结果中，固定 cache 类型和 filter/index 位置，只切换加速开关：

| 固定条件 | 开加速 / 关加速 | 吞吐提升 |
|---|---:|---:|
| HyperClock，TableReader 常驻 | 2.121M / 2.007M | 5.7% |
| HyperClock，block cache | 1.538M / 1.497M | 2.7% |
| LRU，TableReader 常驻 | 1.741M / 1.569M | 11.0% |
| LRU，block cache | 0.697M / 0.693M | 0.7% |

此前 3.06 倍的两端配置差异包含 cache 策略和原生元数据位置，不能归因于新增目录。

本次直接对最新 Release 二进制进行了两段 CPU 采样：同一 40M、64 metadata、5 GiB HyperClock、filter/index 常驻数据库，分别开/关加速；每次 40M warmup 后，在正式点读段采集 12 秒、199 Hz 的用户态 cycles 和 DWARF 调用栈。两次均无丢样，读值校验通过。采样负载不替代八组合正式性能结果。

| 当前开加速路径 | 用户态采样周期占比 |
|---|---:|
| INDEX Seek，含子调用 | 17.90% |
| INDEX Seek 自身 | 12.65% |
| DATA SeekForGetImpl，含子调用 | 29.41% |
| 其中 DATA SeekForGetWithMatch，含子调用 | 11.37% |
| DATA 读取/iterator 建立，含子调用 | 14.93% |
| Bloom 筛选，含子调用 | 11.66% |
| memcpy/memmove 自身，绝大部分来自 DATA Seek | 9.73% |

含子调用的占比存在包含关系，不能直接相加。Release 的部分调用栈不能完整展开，采样占比用于定位热点，不是精确函数计时。关加速时 INDEX Seek 含子调用占 24.91%，自身占 17.03%。占比变化也不能直接当成绝对耗时变化。

代码原因：

1. 当前加速替换的是 INDEX 查找的一部分。`IndexBlockIter::SeekImpl` 仍做候选数组二分，并用真实 Comparator 验证候选及其前驱。它保留了完整的两侧边界证明。
2. 多 metadata 分段将大数组分成小数组，但段表二分加段内二分仍约为 `log2(P)+log2(B/P)` 次比较，并未变成直接定位。32B 项还会产生多次跨 cache line 访问。
3. 构建时已经解码并验证了 BlockHandle，当前目录没有保存它；查询仍经过原生 INDEX iterator 和 value 解码。
4. DATA 原生 hash 定位到 restart group，而不是最终记录。组内仍逐条解析、重建 key 并比较；hash 冲突还会走原生二分。采样中二分路径的周期占比不是 hash 碰撞率。
5. Bloom、文件候选、DATA block cache、事务可见性和结果复制都未被目录消除。

真实参考 `KeyComparator` 明确返回 `CanKeysWithDifferentByteContentsBeEqual()==false`，与本次基准模型的设置一致；不能把收益有限归因于“KVPack 导致原生 DATA hash 一律关闭”。参考实现也明确先按前 8B metadata 字节序比较，然后进入 payload 的真实语义比较。

## 2. 首要方案：直接定位 DATA block 的块级目录

目录仍由本 SST 的原生 INDEX 派生，每个 DATA block 一项，不增加逐用户 key 表。

### 2.1 metadata 精确路由与小型 radix 范围表

先匹配完整 8B metadata，再用当前原始 suffix 编码的变化位定位一个小范围，最后在范围内查找候选。metadata 精确匹配可以采用小型开放寻址表；缺失 metadata 必须保留原有相邻 separator 和跨域 block 规则，不能直接判文件不含该 key。

radix 表只索引已经验证单调的候选数组。它存储每个桶的精确首尾位置；查询得到的候选必须与当前完整数组 lower_bound 一致，仍做原 Comparator 两侧验证。它不把 suffix 当成 KVPack 的通用排序编码。

桶数按段大小选择，整个 INDEX 的桶数总和不超过 `B/4`。每个边界 4B，主体预算约不超过 1B/DATA block；对象和段尾边界另计。均匀分布时将常见段内搜索缩至几个到十几个候选；偏斜分布的桶可能更大，不宣称无条件 O(1)。短段独立采用小数组，不因一个短段停用整个大文件的分段加速。

### 2.2 保存本来已解码的 BlockHandle

构建目录的现有 separator 解码已经执行 `IndexValue::DecodeFrom`。在同一次解码中保存 DATA offset/size，以及存在时的 first-key 引用，查询直接返回 `BlockHandle` 和继续读取所需的 INDEX ordinal。

普通一次命中的点读不再为了获得 handle 而建立完整 INDEX iterator、重解 entry/value。需要跨 block、merge 或 callback 继续时，以 ordinal 恢复原迭代流程。first-key 检查、完整 internal key、global sequence、snapshot 和损坏处理保持原语义。

条目以 48B 为常见布局、64B 为包含附加字段的预算上限。该布局替换现有 24/32B 条目，不能同时常驻两份主数组。

## 3. 主要 CPU 方案：DATA 点读延迟重建 key

只改点读专用的 Seek，不改范围 iterator 的 Next/Prev 或 compaction 输入扫描。

复用原生 DATA hash 及其 restart group，不增加第二次 key hash、不增加持久化 hash 表，也不把 restart interval 改成 1。非冲突时复用 hash 定位的组；冲突时仍由原生二分确定 restart，再在已确定的组内复用延迟重建逻辑。它不改变 hash 冲突的处理或 native restart 的排序证明。

在适用的 hash group 内，解析每条 entry 的 header，维护其与目标 user key 的已知公共前缀长度；跳过的记录不立即拼出完整 key。若当前键是 `previous[0:shared] + suffix`：

- `shared` 超过此前与目标的公共前缀长度时，已知不等的字节仍被保留；
- 否则，只需从 `shared` 开始比较新 suffix，并更新公共前缀长度。

这证明的是字节相等关系，不推断 KVPack payload 的排序。适用门禁沿用原生 hash 的字节判等契约；对允许异字节相等的 Comparator 保持原有 DATA 算法，块级目录仍可工作。

命中候选后才物化完整 key。sequence/type 来自真实 entry，不能从查询 key 伪造；shared 跨入 internal trailer 时必须通过请求内的片段描述恢复真实字节。片段状态采用固定上限的栈 scratch，超过适用门槛的 restart interval 保持原点读实现，不能增加逐次 heap 分配。缺失、边界和需要继续迭代时，必须恢复原生等价的 iterator 状态，不能用 fingerprint 或原始字节不等代替可见性/不存在证明。

SaveValue、事务 callback、删除、范围墓碑、merge、历史版本与跨 block 读取继续执行原有逻辑。工程收益主要来自减少跳过记录的 key 复制，以及沿用字节判等契约时减少重复的 payload Comparator 调用。

## 4. 次要冗余消除

同一次 Get 可复用相同 Noop/whole-key Bloom 请求的 hash，避免每个候选 SST 重算；仅对明确支持预计算 hash 的原生 filter reader 接入。不同 filter 格式、seed、prefix extractor 仍必须区分。这不省掉 Bloom 的探测访存，也不能把整个 Bloom 周期占比当作可消除收益。

本轮不优先增加全局逐 key 路由表。当前 952,763 个 DATA block 的普通直接 block-id 值就需要约 20bit，再加 hash/版本维护会改变空间和后台成本；复杂压缩结构需要另行论证，不能用 16bit 指纹充当精确身份或可见性证明。

## 5. 总额外内存预算

16bit/key 指新增加速元数据合计，包含当前已有目录，不包括原生已有 INDEX/filter/DATA cache。

本次 `N=40,000,000`，`B=952,763`。增强前开关目录带来的 TableReader 增量为 30,499,352B，约 6.10bit/key。增强后本轮同库开关差值为 46,241,856B，约 9.248bit/key，包含整个可选目录而非只计算本轮新增字段。

| 项目 | 理论主体开销 |
|---|---:|
| 48B 替代条目 | 9.15bit/key |
| 64B 替代条目上限 | 12.20bit/key |
| radix 主体约至多 1B/block | 0.19bit/key |
| DATA 延迟重建 | 0 常驻 bit/key |
| Get 请求预计算 | 0 常驻 bit/key |

因此 64B 布局加 radix 的主体约 12.4bit/key，余量留给段表、对象、对齐和分配器。它不是“现有 6.1bit 加上 12.4bit”。

40M 最新存活 key 对应总额外预算 80,000,000B。额外内存核算应统一计入 reader、cache、分配容量及旧 reader 保留，不能把多个文件各自的比率当成总体结果。本轮实现核算分配容量，验收以同一静态 SST 集合的 TableReader 开关差值核对总额；没有新增逐逻辑 key 的全局额度计数或分配前额度预留。持续删除、历史版本放大或旧 Version 长期保留下，仅按物理 block 数不能证明对最新存活 key 的任意时刻硬比例；若要求这种硬比例，需要可信的逻辑存活数，不能拿 RocksDB 估计 key 数冒充精确计数。本轮 9.248bit/key 是指定 40M 数据集的结果，不是上述任意状态的保证。

## 6. 生命周期、非点读成本及验证

首轮块目录增强面向已经测得最快、也是默认的原生 INDEX 常驻 TableReader 模式，只在合格点读触发的现有目录构建中生成。Put、Delete、DeleteRange、WAL、MANIFEST 与 Version 发布不增加逐 key 维护；目录仅消费本 INDEX 的原始条目。范围扫描和 compaction 输入扫描不触发增强构建。新 SST 独立拥有自己的派生内容，旧内容按原文件/INDEX 引用回收，重启从原生 INDEX 重建。

原生 INDEX 放进 block cache 的模式保留现有目录及 charge，本方案不向其发布前构建过程追加大条目和 radix。原因是该入口也可能由后台 INDEX 装载触发，追加工作就有真实后台成本。该配置继续按原有位置运行，不会被暗中改为常驻；DATA 点读和请求内的冗余消除仍可应用。

DATA 算法只使用请求 scratch，构建/写入与后台根本不生成逐 key 新索引，扫描继续用原实现。所有增强仅限 index CF。

先完成块目录，再完成 DATA 点读延迟重建；分别以开关差分确认正确性与实际收益。正确性必须覆盖 64/更多 metadata、不同方向、短段、偏斜/相同 suffix、短 key、KVPack RAW/BPCHAR 等价语义、hash 冲突、同 key 多版本、跨 block、global sequence、callback、墓碑、snapshot、并发压实和恢复。

非点读的零退化是验收条件，而不是从“顺便写几个字段”推导出来的保证。入库、flush、后台 drain/compaction、范围扫描和重启分别核验，特别保留首次构建及 cache 重建的成本。若某项增强的收益被这些成本抵消，应删除该部分实现。

作为工程目标而非预测：若将当前约 18% 的 INDEX 路径成本减半、约 29% 的 DATA Seek 成本减少三分之一，总 CPU 理论减少约 19%，对应约 23% 的吞吐提升。实际结果必须实现后测量，不能据此承诺翻倍。

采样原始记录：`bench_logs/point-acceleration-analysis-20261023/`；八组合记录：`bench_logs/point-cache-config-compare-20261023/`。

## 7. 本轮实现验收

记录目录：`bench_logs/point-enhancement-20261023/`，完整摘要见该目录 `summary.md`，结构化结果见 `manifest.json`；各阶段保留 `.command`、原始 `.log` 和正确性 `.xml`。已有工作区修改被保留，未提交。冻结引擎、原始工具和源码快照在 `frozen/`。

Debug/Release 编译分阶段完成，随后 92 项正确性测试全部通过，再执行性能测量。覆盖目录精确边界及 ordinal 继续读取、64/更多 metadata、不同排序/偏斜/短键、真实 internal trailer、多版本/merge/删除/范围墓碑、事务 callback、snapshot、异字节等价 Comparator、timestamp、并发构建/压实、失败 flush/WAL/重启及 index/Delta/default CF 隔离。测试使用 KVPack 参考语义模型，未宣称已完成真实 GaussDB 运行时集成。

点读：HyperClock 5GiB、原生 filter/index 常驻 TableReader，同一 40M/64 前缀 SST，72B key/24B value，DATA 4KiB，SST/write buffer 64MiB，Bloom 10；8 线程共 40M warmup 后共读 320M 次。开加速 2,423,711 ops/s，关加速 1,899,202 ops/s，提升 27.62%；相对历史加速锚点 2,121,031 ops/s 提升 14.27%。两组读值校验错误均为 0。

入库/后台使用相同工具、相同参数、相同统计开关，对照冻结的原候选加速引擎。Put 是单写线程并发后台，8 线程口径用于点读。首轮自然入库出现 11.7% Put 回退，伴随压实读字节增加 9.4%、写字节增加 11.7%；该失败没有删除或混入最终通过结果。没有修改生产代码，随后只针对入库/后台按相反顺序、同 NUMA 节点的 8 个物理核复测，双方实际压实字节基本一致：

| 项目 | 冻结原候选 | 增强版 | 吞吐变化 |
|---|---:|---:|---:|
| Put | 287,711 ops/s | 280,967 ops/s | -2.34% |
| Put + 最终 flush + drain | 194,450 ops/s | 191,018 ops/s | -1.77% |
| 聚合 flush，实际写字节/累计时间 | 14.114 MB/s | 13.879 MB/s | -1.67% |
| 聚合 compaction，读写字节/累计时间 | 27.470 MB/s | 27.358 MB/s | -0.41% |
| 独立 compaction，相同输入 SST | 550,923 key/s | 548,948 key/s | -0.36% |

MB 为十进制。聚合 compaction 按 CPU 时间计算为 -0.66%；最终 flush 耗时缩短 2.47%，尾部 drain 吞吐变化 -0.57%。所有入库/后台最终对照都满足 5% 边界，双方 pending/running/flushing 归零。此结论针对已保存的负载和复测条件，不把首轮波动表述成不存在。

范围扫描原对照为 6.803M / 6.913M key/s（冻结/增强，+1.62%）。4096 次范围删除的短时前台样本超限，含 flush/drain 为 -4.34%；原始结果保留。用户随后明确只继续核验入库/后台，并将范围与点读标记完成，因此未增加范围或点读测量。

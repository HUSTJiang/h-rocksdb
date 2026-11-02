> 当前状态：已撤回候选 15（默认 LZ4HC level 3）和候选 16（无压缩层级）。
> 当前代码保留调用方完整压缩配置；模拟器恢复全层 LZ4HC、默认压缩级别。
> 当前提交保留候选 1–14，集中回归已通过；性能测量已按用户要求停止。以下保留各批次历史记录。

# CF 入库端到端优化记录

日期：2026-11-02；起点：`77dabde`；范围：仅 delta、index、cudesc CF 操作。

当前保留候选 1–14，撤回候选 15/16，完成集中正确性回归。性能测量已按用户要求
停止，未重跑原生。此前公共 CSNLOG 试验已移出当前工作树，其约 167 秒的一轮
结果不能归入 CF-only 候选。后续各节保留实现与测量过程中的历史记录。

## 原有优化幅度不足的原因

既有 2000 万行单 worker、单 bucket、单大事务负载，原生按三个 CF 各 1 GiB
LRU、index/filter metadata 入缓存定义，各组已有 3 轮数据：

| 既有测量中位数 | 原生 | 当前起点 |
| --- | ---: | ---: |
| 入库含 Prepare/Commit | 427.60 s | 391.35 s |
| 行/s | 46772 | 51105 |
| 最后一行 staged 进度 | 195.73 s | 160.64 s |
| 末次进度至提交完成 | 228.05 s | 230.72 s |
| 总墙钟（含打开、关闭） | 434.50 s | 397.85 s |

来源：`bench_logs/gaussdb-bulk-simulator-20261102/native-lru1g-current-perf/`。
原吞吐增益 9.26%，写入阶段耗时已降低约 18%，但当前约 59% 时间在写入结束后。
共同事务状态处理和同步形成端到端增益的上限。本轮不改这部分公共机制。

CF 路径仍有大量高频固定成本：2000 万行对应 2000 万次 index 全版本唯一性
检查、逐键 batch 应用；Delta 只有约 334 次 batch 应用。单独继续扩展查询侧
索引、cudesc 读加速或 block cache，不能有效消除这些调用成本。纯 Delta 入库
没有 cudesc 写入，相关收益必须在含成列/merge 的负载中评价。

## 本批已实现的八项改动

| 改动 | 源码依据与预期作用 | 边界 |
| --- | --- | --- |
| 1. 单条 index batch 计数不建树 | 每行 flush 原来进入 `SubBatchCounter`，构造 CF map/set 节点；现在完整解析单记录后直接得到 1 | 仅加速开启的目标 CF；不信任 header count 跳过解析 |
| 2. Delta/index 有序批次线性计数 | 原树集合对 60000 条递增 Delta key 逐项分配和比较；现在按真实 CF comparator 比较相邻 key | 同一 CF、无 timestamp；重复键仍增加序列子批次，转向/混 CF 回退完整计数；cudesc 保留 Bytewise 条件 |
| 3. 空 WBWI 索引复用 | access 禁用事务索引，但每次发布后仍销毁/重建 Arena 和 skiplist head | 仅识别出的目标 CF 有序批次调用新复用入口；实际存在索引节点仍完整重建；原 Clear 入口不变 |
| 4. 迭代器清理对象使用已有 arena | 每次唯一性检查原来额外 new/delete 一个 SuperVersionHandle | 仅 index/cudesc 全版本加速路径；引用释放、后台 purge 协议不变 |
| 5. 版本 span 缓存按有效数量初始化/扫描 | 短生命周期 iterator 原来清空 8 个 span；即使没有条目，lookup/remember 仍扫描所有槽 | 只读已初始化条目；满后仍按原有 8 槽环覆盖；终态缓存语义不变 |
| 6. Noop 前缀/整键 Bloom 重复写合并 | access 对 index 同时配置 Noop 前缀和 whole-key Bloom；同一个过滤器原来两次写相同位 | 仅三个加速 CF；只有 Transform 返回同一字节区间才复用，串行/并发均处理；过滤位集合不变 |
| 7. 短 seek key 使用现有栈内缓冲 | 每次全版本 SeekToFirst 原来构造 std::string InternalKey | 改用 IterKey，保留完全相同的 max-sequence/seek-type trailer；长 key 仍自动扩容 |
| 8. 短 memtable seek target 用栈编码 | 同一个唯一性检查进入 memtable 时，原来又分配 std::string 来添加 varint 长度 | 仅三个加速 CF；最多 59 字节 internal key 用 64B 栈缓冲，长 key 仍走原编码路径 |

主要涉及 `gaussdb_txn_db.cc`、`gaussdb_txn.cc`、`write_batch_with_index.cc`、
`all_versions_iterator_impl.*`、`db_impl.cc`、`memtable.cc`、`column_family.cc`。
通用 helper 的新增入口由 CF 调用点选择，其他调用仍使用原入口/默认行为。
没有改变 access 的逐键唯一性等待、重查、needFlush、命令快照、WAL 或提交协议。

## 已发现但暂不实施的项

- access 的唯一性检查设置 `auto_prefix_mode=true`。MemTableIterator 当前在该
  模式下不使用 prefix Bloom，可能仍有较多 skiplist 查找。虽然同时设置
  `prefix_same_as_start`，但 access 的 KVPack comparator 对大小写不敏感字段可让
  不同字节串比较相等，而 index 使用 Noop prefix；不能据此关闭 auto-prefix 的
  安全回退，否则可能漏掉唯一性冲突。需要显式证明当前键类型字节规范化后再做优化。
- 构造迭代器时直接按 lower/upper 跳过 SST：全版本迭代器允许调用者修改 bound
  后 reseek，固定裁剪会遗漏之后扩大的范围。暂不引入重建/缓存失效框架。
- access 的压缩配置没有显式设置 level。改变 LZ4HC level 会影响 SST 大小，只有在
  保留显式 level、限定加速目标 CF 并记录 SST 字节变化后才适合评估。
- access 的 `KVConfManager::SetCompressionPerLevel()` 先尝试把 L0/L1 设为无压缩，
  随后无条件又把该层设回 `compression`，所以实际三个目标 CF 的每层配置都是
  LZ4HC。修复这个 access 配置意图可能比单纯降 level 带来更大的 flush CPU 收益，
  但会改变 L0/L1 SST 大小。候选 16 仅在加速目标 CF、完整逐层配置全为默认 LZ4HC、
  且 level 未显式设置时恢复该意图；其他压缩策略不动。
- 不用批尾 index flush 替换逐键发布，不改事务状态同步，不扩大缓存掩盖瓶颈，
  不引入新索引结构或无锁机制。

## 统一验收与测量

整批 Release/Debug 已构建成功。统一正确性验收通过：4 项 CF 对照/恢复测试、
1 项 memtable 测试（含串行/并发、编码边界与 Bloom）、4 项 WBWI 复用/保存点测试、
16 项恢复/发布/checkpoint 测试、15 场景模拟入库矩阵，以及 Release 完整生命周期冒烟。
原始记录：`bench_logs/gaussdb-ingest-e2e-20261102/cf-batch1/`。

本次统一验收覆盖：子批次计数与原 counter 对照（升/降序、重复、乱序、
混 CF、自定义 comparator、损坏 batch）；空/非空 WBWI 清理和保存点；三个 CF
完整生命周期、恢复和并发；版本 span 环覆盖与 reseek；Bloom 命中和 miss。

候选 1 只测了一轮 current 模式：前台耗时 357.65 s，对比既有 current 三轮中位数
391.35 s 观察到下降 8.61%；含关闭总耗时 363.95 s，对比 397.85 s 下降 8.52%；
staged 阶段下降 17.87%，commit tail 只下降 2.17%。峰值 RSS 从 1,457,916 KiB
升到 1,579,304 KiB（+8.33%），因此这轮收益伴随内存峰值增加。单轮结果只作观察，
不代表统计置信结论。明细和 profile 在
`bench_logs/gaussdb-ingest-e2e-20261102/cf-batch1/results.md`。

## 后续优化候选正在累积，尚未验收

候选 1 的同一轮 profile 显示，目标 CF flush 的 LZ4HC 路径约 13.56% cycles
在压缩主体，另有约 2.54% 在每 block 的完整 stream reset 和状态清零；逐键唯一
检查里的 `MemTableIterator::Seek` 约 9.10%（skiplist 定位约 8.67%）。但
`auto_prefix_mode` 下 memtable 不做 prefix Bloom，而且 AllVersionsIterator 仍接受
lower-bound 的字节前缀匹配。index 的 Noop prefix 与自定义 comparator 也不能证明通用
exact-key 语义，因此暂不为 Bloom miss 跳过查找或裁剪 SST iterator。

候选 2 累积了三项改动：

| 改动 | 目标 | 边界 |
| --- | --- | --- |
| 9. 复用 LZ4HC stream | index/delta/cudesc 的 table-builder 每 worker 持有 stream；1.9.0+ 每 block 使用 fast reset，再按原逻辑装载字典 | 其他 CF 和独立 CompressionContext 保持原路径；每 worker 独占状态，不跨 block 保留压缩字典 |
| 10. 复用未压缩 block buffer | 非并行目标 CF builder 在连续 block 间保留输出缓冲，避免每块 reserve 新字符串 | 字典采样缓冲仍按原路径独立持有；其他 CF 不变 |
| 11. 跳过无效 table collector 回调 | 目标 CF 没有用户 collector 且 comparator 无 timestamp 时，唯一内置 block-based collector 的逐键/逐 block 回调均为空操作 | collector 工厂非空、timestamp 存在或非目标 CF 时保留原回调；Finish 仍保留，照常写 table properties |

候选 2 已完成 Release/Debug 构建和统一正确性验收：DBBasic 4 项、MemTable 1 项、
WBWI 4 项、properties collector 2 项、lifecycle/recovery 16 项、模拟器 15 场景；
另有 200 万行自然 flush/compaction、prepared restart、XLOG redo 与 redo-reopen
全量校验通过。记录在 `bench_logs/gaussdb-ingest-e2e-20261102/cf-batch2/`。

候选 2 只跑了一轮 current 性能（未跑原生）。前台 375.11 s、含关闭 381.93 s，
分别比旧 current 中位数 391.35/397.85 s 低 4.15%/4.00%，但比候选 1 单轮的
357.65/363.95 s 慢 4.88%/4.94%。staged 为 146.28 s，比候选 1 的 131.93 s 慢
10.87%；commit tail 228.84 s，比候选 1 的 225.72 s 慢 1.38%。峰值 RSS
1,598,644 KiB，比候选 1 高 1.22%，比起点中位数高 9.67%。flush/compaction
仍为 25/19，XLOG bytes 不变，SST bytes 只差 0.001%。本批单轮结果没有重现候选 1
的改善；按要求不复跑。详情及原始数据在 `cf-batch2/result.json` 和
`cf-batch2/current-20m.time`。

候选 2 profile 中 `PutIfUnique` 仍约 59.70% cycles，`MemTableIterator::Seek`
约 9.30%；table-builder Add 从候选 1 的 21.81% 降到 18.95%，完整
`LZ4_resetStreamHC` 不再出现在 0.3% 以上符号表，压缩主体仍约 15.49%。这说明
builder 改动触及真实成本，但未改动的逐键唯一读/写与提交路径仍主导端到端时间；
单轮 wall time 受运行时 CPU/IO 波动影响，不据此断言代码本身回退。

当前新一批加入候选 12–16，尚未验收：

| 改动 | 目标 | 边界 |
| --- | --- | --- |
| 12. 单条事务 Put 绕过通用 batch handler 遍历 | 完整匹配 `BeginUnprepareXID + Put + EndPrepareXID` 时直接调用对应 marker handler 和 `MemTableInserter::PutCF`；资格查询通过 CF set，不再额外修改 `ColumnFamilyMemTables` 的当前 CF | 仅正常、支持 write-before-prepare 的 count=1 封套；恢复、其他布局和多记录回退。`TryAgain` 交回原 Iterate 重试；损坏的 EndPrepare 在执行 Put 后返回错误，保持原副作用顺序；WriteGroup 和 Writer 两个入口都覆盖 |
| 13. 单 Put 子批计数快路径 | 每条 index Put 在插入前还会走 `CountSubBatches`（profile 约 2.57% inclusive、0.75% self）；对 `Noop + Put` 直接解码 CF/key，并复用现有单调批次资格条件 | 仅加速 CF comparator/加速开关满足现有 `CfOrderedBatchCounter` 条件的目标 CF；保留 `ordered_cf` 标志与 SyncPoint，其他布局回退原实现 |
| 14. 受保护单 Put WAL 校验快路径 | access 对每个 WriteOptions 设置 `protection_bytes_per_key=8`；profile 中 `WriteBatch::VerifyChecksum` 约 1.27% inclusive。对 `BeginUnprepareXID + Put` 直接校验唯一 Put checksum，减少通用 decoder 的 marker 处理 | 仅 `Count=1` 且保护条目数为 1；按原校验边界把尾 marker 留给后续 Iterate；其他布局完整回退 |
| 15. 加速目标 CF 的默认 LZ4HC level | profile 中 LZ4HC 主体仍约占 15.5% cycles；LZ4HC upstream 说明 level 3–9 用速度换压缩比、默认是 9（[header](https://github.com/lz4/lz4/blob/dev/lib/lz4hc.h)）。access 为三类 CF 配置的 `compression_per_level` 都是 LZ4HC；加速启用时，把默认 level 设为 3，降低压缩工作量 | 仅当全局压缩是 LZ4HC、bottommost 类型为默认或 LZ4HC，且 per-level 为空或全部为 LZ4HC 时调整 `compression_opts` 默认 sentinel；保留显式 level、混合策略、bottommost 字段和非目标 CF。若 bottommost options 未独立启用，它会沿用 `compression_opts.level`；需记录 SST 字节 |
| 16. 恢复目标 CF 的 L0/L1 无压缩入库策略 | access 的 `SetCompressionPerLevel()` 有条件设无压缩后立即又覆盖成 LZ4HC；RocksDB flush 直接使用 `compression_per_level[0]`，所以这让每次 flush 都跑 HC。对加速目标 CF 的全 HC 默认逐层向量设 L0/L1 为无压缩 | 仅完整 `num_levels` 向量全是 LZ4HC 且 level 仍默认时应用；保留显式 level、混合/不完整逐层向量、非目标 CF 和 bottommost 字段。L0 flush 明确不压缩；L0/L1 compaction 可能由 bottommost 策略覆盖，需检查 SST 字节、flush 与 compaction 时间 |

候选 12–14 已按实际事务批次改为窄路径解析，没有调用通用 WriteBatch decoder。实际单条
flush 批次由 `GaussdbTxn::FlushWriteBatchToDBInternal` 传入
`MarkEndPrepare(..., unprepared_batch=true)`，并由 `GAUSSDB` write policy 开启
write-before-prepare，因此 marker 是 `BeginUnprepareXID`。profile 中
`WriteBatchInternal::Iterate` 总体为 10.21% inclusive、0.86% self，
`InsertInto(WriteGroup)` 为 9.58% inclusive；这些是包含多个调用路径的聚合值，不能当作
候选 12 的预期收益。当前候选仅跳过目标单 Put 的通用 tag dispatch 与一个 marker decode，
实际收益仍需整批测量。候选 13 针对插入前的 `Noop + Put` 计数批次，避免通用计数 handler
回调；候选 14 针对 WAL 写入前的保护校验，只校验唯一受保护 Put，并保留原校验器停止在
保护条目计数处的边界。未匹配布局继续原路径。

同时修正了模拟器的 table filter 配置：access 的 index/delta/cudesc 默认
`whole_key_filtering=false`，模拟器之前继承了 RocksDB 默认的 `true`。现在显式设为
false 并校验该值；index 的 Noop prefix 仍产生整键 prefix filter，memtable 的整键过滤
设置仍单独保留。候选 1/2 的历史性能组是在旧模拟器设置下测得，不能代表这项 access
配置；后续只按要求测 current，不重跑原生，也不把新旧设置混称为相同基线。

`MemTableIterator::Seek` 约 9.30%，skiplist 定位约 9.04%。曾评估让 index
AllVersions 对显式 `prefix_same_as_start` 关闭 auto-prefix；但 access comparator
对特定字符串字段允许不同字节串比较相等，Noop prefix 不能证明安全，故未保留实现。
候选 12–16 尚未编译或验收。候选 15 填补 access 未显式配置的普通 LZ4HC 默认
level；候选 16 只修正三目标 CF 的默认全 HC 向量所导致的 L0/L1 压缩，保留 bottommost
字段。统一验收需比较各 CF SST 字节，并拆出 flush/compaction CPU 与 wall time，确认
吞吐收益是否值得 L0/L1 空间增加。下一轮继续积累目标 CF 热路径优化，再统一验收并测
一次 current，不跑原生。


## 候选 12–16 整批测量与空间原因核对

Debug/Release 构建通过；DBBasic 7 项、MemTable 1 项、WBWI 2 项、WriteBatch
24 项、current-only 模拟器 15 场景及 Release 双 bucket 生命周期冒烟通过。
仅跑一轮 2000 万行 current，未跑原生。记录在 `cf-batch3/`。
前台 336.015 s、总时长 342.567 s，较候选 2 单轮分别下降 10.42%/10.31%；
staged 115.567 s（下降 20.99%），提交尾段 220.448 s（下降 3.67%）。
整批包含压缩策略和模拟器 whole_key_filtering 配置修正，未做逐项消融，不能精确分摊收益。
profile 中压缩主体占比约从 15.49% 降到 3.86%，通用 WriteBatchInternal::Iterate
inclusive 从 10.21% 降到 4.02%，CountSubBatches 从 2.57% 降到 1.66%，
VerifyChecksum 从 1.27% 降到 0.94%；占比的分母随整批改动变化。

live SST 总量从 567398716 B 增至 1792366311 B（+215.89%）。MANIFEST 核对：
index 从 267548369 B 到 328654586 B；delta 从 299850347 B 到 1463711725 B；
cudesc 无写入。Delta 贡献约 95% 的新增空间。

候选 16 原描述“只影响物理 L0/L1”不准确：模拟器及 access 使用动态层级，
compression_per_level[1] 对应动态 base level，实际可以是 L3/L4。
当前 Delta 的 6 个 live SST 中，3 个是约 438 MB 的 NoCompression 文件，另 3 个是
约 49.45 MB 的 LZ4HC 文件。日志确认 #702183317 和 #3570679392 分别直接移动到
L4/L3，未重写压缩；第三个未压缩文件仍在 L0。故膨胀的主要原因是候选 16 的
无压缩策略及直接文件移动，不应归因为 LZ4HC level 3 压缩比骤降，也不是保留旧文件的
统计假象。候选 16 不适合按当前策略作为默认优化保留，需撤回或收紧后与后续优化整批评估。


## 压缩策略恢复

按用户要求，删除 `TuneAcceleratedCfCompression` 及其 sanitizer 调用，完整撤回候选
15/16，保留候选 12–14 的单 Put 写入/计数/校验快路径及此前已验收优化。
模拟器对三个 CF 均断言全层 LZ4HC 和默认级别；压缩策略回归测试覆盖加速开关、
显式级别、混合逐层策略与 bottommost 字段不被覆盖。
恢复配置不会自动重写历史实验产生的未压缩 SST；历史 benchmark 目录保留为记录，
新库和后续重写 SST 按恢复后的压缩配置生成。本次不重新跑性能或原生。

恢复后定向验证通过：Debug/Release 重新构建成功，
`DBBasicTest.AcceleratedCfPreservesCompressionPolicy` 通过；257 行 Release 完整
生命周期校验通过（flush/compaction、prepared restart、XLOG redo、redo reopen）。
核对日志中的目标 CF table creation：index 2、delta 4、cudesc 2，均为 LZ4HC。
记录：`cf-batch3/compression-restored-lifecycle.log`。未重新测量 2000 万行性能或空间。


## 撤回 15/16 后的首轮 current 性能测量

按用户要求，恢复压缩后的当前工作树重新测量一轮 current（2000 万行、1 worker、
1 bucket、batch/CU 60000、ingest-only），未跑原生。Release 增量构建确认通过，
运行 RESULT PASS，perf cycles:u 49 Hz 无丢样。原始数据与源码快照位于
`bench_logs/gaussdb-ingest-e2e-20261102/cf-batch4-compressed/`。

前台 348.850823 s、含关闭总耗时 355.389713 s、staged 121.577867 s、提交尾段
227.272956 s；前台 57331.10 行/s，峰值 RSS 1564312 KiB。
相对候选 1–11 历史单轮，前台/总耗时下降 7.00%/6.95%，staged 下降 16.88%，
提交尾段仅下降 0.68%。相对候选 1–16，前台慢 3.82%，总耗时慢 3.74%。
所有对比为单轮观察；候选 1–11 尚使用 whole_key_filtering=true，当前按 access
修正为 false，所以不能把历史差值全部归因于候选 12–14。

live SST 总量 545798481 B，较候选 1–11 的 567398716 B 下降 3.81%，较候选 1–16
的 1792366311 B 下降 69.55%。MANIFEST 核对：index 267548188 B、delta 278250293 B、
cudesc 0 B；25 个 live SST 的 table creation 日志均报告 LZ4HC。flush/compaction
25/19，XLOG bytes 为 4980027154，与候选 1–11 一致。空间膨胀已在此次同规模测量中消除。

profile：压缩恢复为约 15.84% inclusive；PutIfUnique 60.13%，MemTableIterator::Seek
11.34%，WriteBatchInternal::Iterate 3.71%，CountSubBatches 1.41%，VerifyChecksum 0.65%。
三项 batch 快路径仍生效，压缩 CPU 恢复后，主要剩余热点仍为逐键唯一性查询与提交尾段。


## 当前候选 1–14 集中回归完成

78 项定向测试、15 场景 current-only 模拟器矩阵、68214 个单 Put 封套校验对照案例，
以及 Release 200 万行完整生命周期校验全部通过，未发现新增正确性回归。
代码与二进制哈希均与此前恢复全压缩的版本一致。记录位于 `cf-final14-validation/`。
历史已知的 Delta 精确前缀反向 helper 差异仍被模拟器记录，非本次修改引入。
按用户要求停止后续性能测量，第 3 轮已终止，不完整数据不纳入统计，不再补跑。

追加 current 第 2 轮在停止请求前已完成：前台 366.480168 s、总耗时 373.081413 s、
staged 141.901785 s、提交尾段 224.578383 s，live SST 545799245 B，
峰值 RSS 1562876 KiB；XLOG bytes 与 flush/compaction 计数和首轮相同。
首轮与第 2 轮存在耗时波动，不据此宣称固定 7% 的稳定增益；第 3 轮被终止，
不生成三轮统计。记录在 `cf-final14-validation/run-2/result.json`。

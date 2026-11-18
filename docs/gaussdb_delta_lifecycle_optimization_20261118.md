# GaussDB Delta / Index / CUDesc 生命周期优化与验证

日期：2026-11-18
范围：当前提交候选中的 Delta CU 生命周期和消费路径、Index/CUDesc 读路径及共享 RocksDB flush/compaction/version 管理改动。本文是本工作区相关设计、实现、性能对照和验证结果的唯一汇总。此前分散的本轮方案、迭代和结果文档已合并到本文。

## 结论

当前候选在本次 Delta-only TPC-C 入库模拟中比固定 GDCT build 快约 3.89 倍，P99 低约 87.4%，CPU/行低约 56.2%；但 Delta 累计 SST Append 是 GDCT 的约 2.08 倍。当前结果说明 CU 组织与本地生命周期路径的执行吞吐更高，不说明写放大更低。GDCT 通过不把删除事实写成普通 Delta SST deletion 记录，仍显著减轻了持久化写入。

本次完整正确性测试累计覆盖全部 12,070 个启用用例并通过；另有 58 个仓库标记为 Disabled 的用例未运行。首轮全量运行发现一个测试将 DATA-only SST 误认作 consume SST，按消费目录实际条目筛选后，该项单独重跑通过。该修正只调整回归测试的文件选择条件，没有改变生产代码。

## 上层调用特征与瓶颈

GaussDB 的 Delta 数据由事务写入并按 CU/offset/event 编址；后台 merge 根据 CU 读取多版本记录，按精确消费范围删除已吸收的数据。Index 保存主键到 CTID/CU 位置的映射，唯一性检查需要走 AllVersions 和事务快照；CUDesc 按列与 CU 查询元数据，依赖快照可见性。三类 CF 的查询都与 RocksDB 的 memtable、Version/SST 路由和块读取相连。

CU 生命周期带来两种不同优化机会：在仍可安全修改的内存阶段，精确消费可以让 DATA payload 退出后回收内存；在持久化阶段，删除事实仍须覆盖已落盘的 DATA，且受事务终态、快照、读者 lease、WAL 和恢复边界约束。若消费事实仍以普通 Delete 流经 LSM，会产生 SST deletion 和后续 compaction 成本。Index/CUDesc 的收益点主要是减少点查路径的重复路由、解码与候选文件/块扫描，不能代替事务可见性检查。

## 实现概述

本次代码围绕以下结构实现：

- Delta CU memtable 增加可回收 payload 页及退役 extent 管理；精确消费索引辅助定位可回收 DATA。内存页采用独立所有权和读者 lease，安全退役后再释放与复用空间，并将实际分配计入 memtable/WBM 统计。
- Delta flush/compaction 维护 DATA 与 consume 的精确语义、CU 边界和持久化版本元数据；对整 CU 输出保留完整边界，不在尚不能准确描述独立版本范围时按目标大小拆开同 CU 数据。
- SST 与 Version 元数据携带消费/文件角色和 CU 范围信息，读路径据此跳过无关文件、块或数据区域；失配或无证明时保留原生 RocksDB 读取路径。
- Index 与 CUDesc 的访问增强复用 SST 层级/块元数据进行路由和精确定位，最终仍由原有事务快照与可见性逻辑判定结果。
- 共享 flush、compaction、checkpoint、repair、import、reopen 和 VersionEdit 路径同步传播新元数据，避免只在正常写入路径上维护状态。

安全边界：事务/CSN/xmin 判定、提交顺序、WAL、snapshot 语义、prepare/abort、恢复与校验仍由原生事务和 RocksDB 生命周期约束。未知状态、快照保护、未覆盖事件、reader lease 存活或跨版本证明不足时，不回收对应 payload 或持久化消费范围。此前已清理的无效 MemPurge 专属 Delta 路径及自动阈值覆盖没有恢复；通用 MemPurge 功能仍可由其他 CF 显式使用。

## Delta-only GDCT 对照

测试入口为临时 Delta-only harness；Index/CUDesc 构建、读写和唯一性检查均被排除。保留 Delta DATA Put、stock Delta 历史扫描、CU AllVersions merge、精确 consume Delete、默认 WAL、后台 drain、checkpoint/close/reopen 及最终数据校验。它是存储引擎上层调用模拟，不是完整 SQL 服务测试。

两边使用相同的 16 客户端 trace，每客户端 1,800 批、每批 1,200 行，共 28,800 笔事务和 34,560,000 行；256 MiB memtable、3 个 write buffers、2 个 buffer merge 阈值，默认 WAL。当前版链接 `build-stage4-lifecycle-release/librocksdb.a`；GDCT 链接固定源码 `1368eb859c29e3007d04090baca8da4d9500ae0e` 构建的 `/tmp/opencode/bench-gdct-release/librocksdb.a`。GDCT 旧共享库与头文件 ABI 不匹配，启动前崩溃；最终数据使用匹配 commit 的静态库完成。两边各运行一次。

| 指标 | 当前版 | GDCT |
| --- | ---: | ---: |
| Delta 写入阶段吞吐 | 415,499 行/s | 106,827 行/s |
| 写入阶段耗时 | 83.177 s | 323.513 s |
| 含 merge drain 和 close 吞吐 | 397,051 行/s | 102,968 行/s |
| 事务 P99 | 81.052 ms | 640.873 ms |
| CPU | 22,321 ns/行 | 50,970 ns/行 |
| Delta 累计 SST Append | 10,479,113,759 B | 5,029,004,139 B |
| WAL Append | 6,005,566,307 B | 5,244,465,825 B |
| 最终 Delta live SST | 127,796,182 B | 268,414,210 B |
| Delta flush deletion entries | 34,379,100 | 0 |

当前版入库吞吐为 GDCT 的 3.889 倍（含排空 3.856 倍）；当前版 P99 低 87.35%，CPU/行低 56.21%。当前版累计 Delta SST 写入多 108.37%。最终 live SST 更小不抵消累计写入差异。GDCT 的零 flush deletion entries 与更低累计 SST 写入符合“消费不作为普通 SST tombstone 反复流转”的设计收益。

该结果为单轮，不提供统计显著性；后台 merge 由工作负载时序触发，GDCT 侧发生 8,351 次 stock merge，当前版 1,889 次，因而总吞吐差距还受调度和维护次数影响。结果不能将差距单独归因于某个锁、索引或 memtable 结构，也不能外推为端到端 GaussDB SQL 性能。用户要求约一分钟运行，但实际运行分别为 83 秒和 324 秒；未进行额外重复轮次。

原始证据和可复核源码位于 `bench_logs/delta-only-gdct-20261118/`，trace 配置及生成脚本说明在该目录的 manifest 和 `trace-config.txt`。此前运行产生的临时完整 trace 位于 `/tmp/delta-only-20261118/trace`。两边结果均为 `durable_final=1`、`data_errors=0`，退出码 0；reopen 后 payload/消费集合校验、存活键数量校验和 `VerifyChecksum` 通过。

## 正确性与验证范围

本次 Delta-only benchmark 验证了指定数据集下的写入、merge/consume、checkpoint、close/reopen 和 checksum 闭环。此前本工作区记录过 Delta CU 组件并发、reader lease、部分消费、快照、事务状态、mutable/immutable flush 与 reopen 等定向回归，以及 version edit 和 compaction picker 回归；那些定向结果不替代本次当前源码的完整测试套件。

完整测试执行于 `build-stage4-lifecycle-release`，命令为 `cmake --build build-stage4-lifecycle-release -j72` 和 `ctest --test-dir build-stage4-lifecycle-release -j72 --output-on-failure`。首轮 CTest 用时 997.67 秒，12,069/12,070 启用项通过；失败项 `DeltaCuRepTest.ConsumeSstHasNoDuplicateDataDeletesAndPreservesSnapshots` 原先在第一个带目录属性的 DATA SST 上断言消费记录数量，未区分空消费目录。测试现在只对 `consumption.NumEntries() > 0` 的文件核对 512 条消费记录、512 条删除及零个普通 DATA block。重建 `delta_cu_rep_test` 后定向用例通过，并以 `ctest --test-dir build-stage4-lifecycle-release --rerun-failed -j72 --output-on-failure` 重跑该唯一失败项通过。因此累计全量覆盖为 12,070/12,070 启用项通过，58 项 Disabled 未运行。

大型持久化目录回归验证 DATA 与 consume 作为独立 SST 时仍可解码目录，并在保留快照下正确读取 132 个采样键。目录 seek 锚点是 cache-only 可选路径；目录节点未缓存时保留原生索引 seek。底层 `SeekFromDataBlockAnchor` 的缓存命中、边界与回退行为由 `BlockBasedTableReader` 定向单元测试覆盖。

本次修复没有变更生产代码，只有回归测试筛选条件与大型目录测试的文件布局断言发生变化，因此不会改变运行时性能路径。现有候选的性能结果仍以本页 Delta-only GDCT 配对数据为准；该单轮结果显示吞吐/P99/CPU 改善，同时 Delta 累计 SST 写入高于 GDCT，不能据此宣称写放大下降。

## 原始性能证据摘要

Delta-only 当前版：`ingest_seconds=83.177056962`，`seconds=87.041608866`，`rows_per_s=397051.484`，`ingest_rows_per_s=415499.192`，`cpu_ns_per_row=22321.206`，`delta_sst_append=10479113759`，`wal_append=6005566307`，`durable_final=1`，`data_errors=0`。

Delta-only GDCT：`ingest_seconds=323.512845873`，`seconds=335.639019897`，`rows_per_s=102967.766`，`ingest_rows_per_s=106827.288`，`cpu_ns_per_row=50970.064`，`delta_sst_append=5029004139`，`wal_append=5244465825`，`durable_final=1`，`data_errors=0`。

完整正确性测试：启用项 12,070/12,070 通过（全量首轮加唯一失败项修正后的 CTest 重跑）；Disabled 58 项未运行。`git diff --check` 通过。

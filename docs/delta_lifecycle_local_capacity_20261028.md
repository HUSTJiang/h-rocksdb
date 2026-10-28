# Delta 本地生命周期、实际容量与主动回收

日期：2026-10-28。基线为 stage4 的 `2a5c414`，开始时工作树干净；此前 SST 分层、Index/事务改动已经在基线提交中。本轮不提交、不修改 gaussdb-read-reference/access、不访问网络或真实 OBS。本轮实现及必要验收已完成；默认关闭，按 CF 显式启用。

## 目标与配置

目标是 Delta 在 RAM 完成尽可能多的生命周期；需要落盘时所有 LSM 层优先使用本地，OBS 仅承担容量兜底。没有按 L0/L1 与更深层强行迁移，没有后台复制所有本地 SST，也没有改上层 merge 调度或事务边界。

启用 DB 的 `enable_sst_tiering=true`，在名为 `delta` 的 CF 上设置 `enable_delta_local_lifecycle=true`。通过已有 options 字符串透传即可配置，不要求改 access。CF 的 `sst_local_storage_budget` 是本地 SST 字节阈值，支持 SetOptions；0 为不设阈值。默认行为不启用此模式，仍沿用原存储端。

按用户最终要求，准入只检查**已登记的本地文件实际总大小是否低于阈值**：低于时允许本地新建，达到/超过时新输出直接走原端。没有新 SST 大小估算、空间预留、整份 SST 缓存在 RAM 或先落本地再上传。串行时可越过一份 SST；并发时已经开工的多份输出均可能越过，不能声称并发也只越过一份。不因此全局串行化输出或阻塞提交。

计数覆盖同一路由域所有已登记路径/CF 的本地 SST、拉回别名、完成的预取副本、旧版本/reader 仍保留的退休副本，删除成功才扣减。全局准入用原子计数的常数时间读取，维护发生在文件注册/迁移/删除，不扫描历史文件或探测后端。目录级统计只用于诊断。未完成输出的最终大小尚不可知，因此不预占；故障期间未确认完成的副本不会被当成可用读源。

冷重开验收还修正了目录尾部斜杠造成的 journal/manifest 双重登记：`/db/` 与 `/db` 现在使用同一目录键。只规范目录尾部分隔符，不解析符号链接或改变介质读路径。

阈值是 RocksDB 主管 SST 的统计口径，不是整个操作系统磁盘配额：PG XLOG、最终 CU/外部 TOAST、access 自己维护的缓存及其他进程文件不在这个路由域内。其容量余量需从部署的磁盘总预算扣除。

## 对照接入层的生命周期

- `access/clsm/clsmdelta.cpp:121` 的批写逐条 Put，最后一条显式发布；唯一索引也会驱动同 DB 事务缓冲逐条发布。保留原语义，不能在 RocksDB 内推迟这些发布来凑批。
- `access/cstore/cstore_htap_buffer_automerge.cpp:624` 的清理逐条发出精确 Delta key Delete，不能由 CU 编号或删除数量猜整 CU 已消费。
- `access/kvstore/kv_store.cpp:378` 传入原 OBS Env。本地输出通过已有分层 FS 路由；路径、读接口和上层 access 均不改。
- `access/kvstore/kv_store.cpp:781` 名为 TxnGetForUpdate 的这条接入实际调用事务 Get；仍额外验证原生 GetForUpdate 的冲突检查，不能以此名称推导底层一定走原生锁定读取。
- native checkpoint 仍正常落盘覆盖必要数据。RAM 整理不冒充 checkpoint，不能靠降低 redo 或不写 SST 直接宣称持久边界已完成。

## 空间组织与回收

1. 显式模式至少提供 3 个写缓冲、至少合并 2 个 immutable，允许普通 Put 与 merge 的 Delete 在 RAM 相遇；用户显式 arena 大小保留，未指定时使用 64 KiB 块，避免少量残留记录占着默认大块。
2. 使用原生 MemPurge/CompactionIterator，不引入独立的 Delta 可见性引擎。cleanup CommitWithCsn 完成发布以后才发出主动整理提示；未提交、prepare、旧 PG xmin/native snapshot 仍由既有检查器保护。
3. 回收提示按 CF/事务计数，不逐条 Delete 扫全库。安全边界没有推进时不反复复制同一份历史；有写入停顿时不让维护等待自身完成事务。
4. 所有更老 memtable 都包含在本次输入，且输入完整 point-key 范围与 pinned Version 的 SST 边界不重叠时，允许使用原生 obsolete-delete 规则同时省去安全 Delete 与它遮蔽的 payload。范围含 SST/range tombstone 的完整边界，timestamp 与 ingest-behind 不走此证明。
5. 有重叠 SST 时，不把必要墓碑长期留在 RAM：正常输出墓碑，删除属性 collector 触发原生 MVCC-aware compaction，让旧 SST payload 真正释放。没有按比率直接丢记录。
6. TransactionDB 的包装器原先会在未配置历史预算时自动保留 `max_write_buffer_number × write_buffer_size` 的 flushed/mempurged history。这会造成当前视图很小而旧 payload 仍占空间。Delta 显式模式取消这份**自动**历史副本；用户显式历史预算仍保留。活跃快照/iterator 引用保持原来的所有权，冲突检查可按原生路径读 SST。
7. 底层原有“整个 Version 上次回收边界”会漏掉并发 compaction 后来安装的旧视图输出。Delta 模式改为 SST 自身的运行时回收边界：只对含 Delete、且安全边界推进过该文件实际处理边界的 bottommost 文件继续整理。任务输出记录实际 pinned PG/native snapshot 边界，不拿安装时的新边界冒充已经处理；避免漏回收，也避免同边界反复重写。此标记不修改 MANIFEST 格式，重开后最多重新评估一次。
8. 一秒一次的原生周期任务仅对启用模式的 DB 做有界检查，观察 PG xmin/native snapshot 边界推进并继续回收；因此停止入库后仍能推进。不新增后台线程，不由查询逐块检查介质。关闭 GaussdbTxnDB 先注销任务，再结束引用该事务对象的后台工作。

## 比旧 GDCT 更积极之处

只读对照 `mix-lvl:delta/gdct_delete_memtable.*` 与 `mix-lvl:db/flush_job.cc`。旧实现压缩 Delete 及其跨代索引；其 MemPurgeDecider 对包含 GDCT Delete 的输入直接返回 false。本文这条路径还主动回收普通 payload arena、允许无需 SST 的 Put/Delete 整周期退出、取消自动 history 副本，并能在无后续写入时继续退休旧数据。不声称所有负载下占用或吞吐都优于旧分支，旧 GDCT 运行时未移植到 stage4。

## 安全边界不必等桶填满

默认 XID→LSN 映射按 10000 个 sequence 向上取整，末桶未填满会延迟回收。显式 Delta 模式用 256 序号桶，保存该桶实际登记到的序号端点，继续用桶内 max-XID 与 PG oldest xmin 证明安全前缀；不凭时间回收。实际端点转换为严格 `<` 判定的已发布边界，不能越过 LastSequence。

一个桶在安全前缀已经推进后又加入更晚事务，不撤销此前已证明安全的前缀。模型检查覆盖交错写入、未结束事务、单桶扩展与 idle tail；无效 xmin 仍保持保守。不把这一优化当成旧现场 flush 永久停顿的根因结论。

## 验收中发现的独立旧缺陷

准备事务恢复测试发现：GaussdbTxnWritePreReleaseCallback 保存了 first_prepare_batch 标志，却没有与终态释放相对应的 WAL 保留登记。修复前：prepare_log=4，但 checkpoint 后 min_log_keep=14，重开找不到 prepared 事务。现按 KeepEarliestWalLog/KeepEarliestPrepareLog 分别在首批/prepare 发布前登记，提交或回滚仍走原有释放；禁用 WAL 时不登记不存在的 log 0。DoNotKeepLog 保持状态文件契约，不增加 WAL 保留。该缺陷在基线源码中已经存在，不能归因本轮分层或 OBS。

重复并发验收还命中基线 `GaussdbTxnSnapshotChecker::GetKeyState` 的错误状态分支：把带 XID 的合法 in-progress 状态与恢复后缺失的零 CSN 混在一起。GDB 捕获 `sequence=2783`、`job_snapshot=1`、`csn=2305843009214193991 = 2^61 + 500039`，普通 checkpoint 的 BuildTable 直接触发断言。现只对真正零 CSN 应用原有恢复策略；带 XID 的在途记录保持 Unknown，不能因距离边界超过 100000 就当成 aborted。确定性用例在事务发布后、prepare 前执行 flush，再提交并验证 payload。这是 GaussDB 接入检查器缺陷，不是上游 RocksDB 通用缺陷，也不是 OBS 归因证据。不能由本地断言或回收尾项证明此前现场永久停顿已经定因。回溯保存在 `concurrent-csn-state-gdb-2.log`。

补齐保留后，恢复出来的 prepared 事务会按既有门禁拒绝新 BeginTransaction；测试必须先决定恢复事务的 commit/abort，再开始普通读事务。曾因测试忽略门禁而出现空指针，调试回溯保存在日志目录；这不是生产读路径崩溃的证据。

## 验收与性能记录

原始命令/日志目录：`build-stage4/logs/delta-lifecycle-20261028`。使用两个本地命名空间模拟介质；CSNLOG 使用同一测试根内的原生 POSIX 文件，不连接 OBS。

最终验收结果：

- `final-correctness-2.log`：66 项通过，包含 48 项介质/容量/路由验收、2 项边界模型检查、16 项 GaussDB 事务/回收/恢复验收。统计总 memtable（含 immutable/history），覆盖旧 PG/native snapshot、iterator pin、未提交/prepare/回滚/savepoint、3 种日志保留策略、SST 墓碑覆盖、idle 磁盘回收、原生冲突检查和禁用 WAL。
- `final-concurrent-repeat-2.log`：三写线程持续发布 Delta+Index，每 CU 维护 CUDesc；消费者扫描并删除已提交的 128 行 CU，checkpoint 并发执行。连续 10 次通过，每次消费 24 CU/3072 行，容量兜底同时产生本地/原端输出，最后不追加 checkpoint 即回收到零 Delta SST，再 checkpoint/重开验证没有复活、Index 仍可读。
- `native-compaction-final-1.log`：76 项原生 compaction iterator 回归通过；`native-periodic-final-1.log`：3 项原生周期任务回归通过。修正了老测试 SnapshotChecker mock 缺少 GetKeyState 适配的问题；修正前用基线生产 compactor 也复现相同测试失败，证据在 `baseline-compaction-fixture.log` 与 `baseline-compaction-evidence.json`。
- RAM 整周期用例：512 行 payload 的总 Delta memtable 从 329768 字节降到 2048 字节，无任何 SST 输出；旧快照阻挡时保留数据，释放后 idle sweep 从 301104 字节降到 2048 字节（最终验收这一轮）。活动 iterator 的退休 payload 按既有引用结束后释放。

失败的探索日志没有覆盖或删除。冷启动双登记、磁盘尾项漏回收、在途 CSN 错误断言以及 prepared WAL 漏保留均有失败日志和修复后的针对性验收；不能把早期失败日志误读为最终版本状态。

性能负载每轮 2048 行、共 8 轮，逐行 Delta+Index Put 并发布，11 条 CUDesc 维护；随后范围扫描消费，其中每 4 轮保留一个 CU 模拟待 merge 数据，每两轮正常 checkpoint，最后整理。原端/本地大预算/小容量兜底使用相同输入和事务边界。时间仅代表本机本地模拟，不是完整 PG SQL、真实 OBS 或原生列存的吞吐承诺。


最终 Release 对照结果（每模式 3 次、交错执行次序，取各指标中位数）：

| 指标 | 原路径 | Delta 本地优先 | 64 KiB 本地阈值兜底 |
| --- | ---: | ---: | ---: |
| 吞吐（行/秒） | 26723 | 28389 | 29360 |
| 进程 CPU（ns/行） | 10571 | 8997 | 8936 |
| Delta 总 memtable 采样峰值（字节） | 10622152 | 1181840 | 1181840 |
| 所有 CF memtable 采样峰值（字节） | 13534016 | 4093880 | 4093704 |
| 本地 Delta SST 累计写入（字节） | 0 | 4445365 | 1111072 |
| 原端 Delta SST 累计写入（字节） | 14716031 | 0 | 3334293 |
| 已登记本地 SST 峰值（字节） | 0 | 4445365 | 1111072 |
| 最终必要本地存活量（字节） | 0 | 2223221 | 0 |

本地优先模式吞吐提高 6.2%，CPU/行减少 14.9%，Delta 总 memtable 峰值减少 88.9%，所有 CF memtable 峰值减少 69.8%，Delta SST 累计写入减少 69.8%。小容量兜底的原端 Delta 写入减少 77.3%。最终本地余量来自刻意保留的两个待 merge CU，不是已消费 CU 的回收尾项。64 KiB 阈值被单个实际 SST 越过符合软准入契约；在途文件不估算，因此“已登记峰值”不能冒充包含未完成输出的物理磁盘硬上限。

同模式输入、行宽、事务/发布边界、checkpoint 频率、压缩设置相同；原路径关闭生命周期模式，本地模式的不同配置即本文受测优化组合。峰值是操作后采样，已登记本地峰值由生命周期原子计数记录；不包含 block cache、CSNLOG、WAL、TOAST 或完整进程 RSS。三个 CF 是真实 GaussDB 事务接口的模拟调用，key 是固定宽度符号编码/字节序比较，未装入真实 SQL 解释执行、PG tuple 编解码及其专用比较器。两个介质均为本地目录；时间差不能外推为真实 OBS 或超越原生列存的保证。最终结果以 `release-performance-2.log` / `release-performance-summary-2.json` 为准，较早的调试/Release 结果只作迭代记录。

## 配置与复现

```cpp
DBOptions db_options;
db_options.enable_sst_tiering = true;
ColumnFamilyOptions delta_options;
delta_options.enable_delta_local_lifecycle = true;
delta_options.sst_local_storage_budget = 64ULL << 30;  // 示例：64 GiB 软阈值
// 通过原有 CF options 字符串配置也可：
// enable_delta_local_lifecycle=true;sst_local_storage_budget=68719476736
// 在线仅调整容量：
db->SetOptions(delta_cf, {{"sst_local_storage_budget", "68719476736"}});
```

生命周期模式需要在 GaussDB Open 的 Delta CF descriptor 中启用，以初始化回收任务与保留边界；它不是动态 SetOptions 开关。没有修改 access 的配置入口，也没有声称现有 SQL GUC 已自动暴露这些新参数。显式文件放置接口继续生效，预算只作用于带预算的本地准入；主动 push/pull 不被改写成新放置策略。查询仍使用既有一次路由、直接 backend reader，无额外按块检查或错误后探测另一介质。

可执行复现入口为日志目录下 `reproduce.sh`；最终验收每步的 cwd、完整 argv、退出码、耗时与日志名在 `final-commands.jsonl`。构建记录在 `build-final-acceptance-1.log`、`build-inprogress-fix-1.log`、`build-inprogress-test-2.log`、`build-final-release-1.log`、`build-final-release-2.log`；源码/本地参考文件 SHA-256 记录在 `source-manifest.json`。所有记录均在 h-rocksdb 下；未写入 gaussdb-read-reference，未提交。

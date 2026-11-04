# default 表级备份恢复：运行期验证

> 第 1—5 节保留 default-only 阶段的历史说明与测试结果。当前
> `feature/table-backup` 还包含 CUDesc/Delta 全列族备份和 visitor 事务回写恢复；
> 2026-11-05 的上游迁移分析、有效构建命令及验证结果见第 6 节。

范围：只导出和恢复 default/CUDesc。delta 仍可作为模拟业务负载运行，但 delta/index 不属于备份目标。方案见 [总体介绍](table_backup_restore_overview.md)。

## 1. 构建与自动测试

```bash
cmake --build build-debug --target table_backup_test table_backup_fault_test table_backup_crash_test gdct_txn_test gdct_simulation_bench gdct_simulation_backup_coordinator_test -j4
build-debug/table_backup_test
build-debug/table_backup_fault_test
build-debug/table_backup_crash_test
build-debug/gdct_txn_test
build-debug/gdct_simulation_backup_coordinator_test
bash tools/gdct_backup_smoke_test.sh build-debug/gdct_simulation_bench
# 新简化入口的重点回归（完整 gdct_txn_test 已包含这些用例）
build-debug/gdct_txn_test --gtest_filter='*SimpleBackup*'
```

中断测试需要 Debug + POSIX；跳过不算通过。测试使用独立临时目录。冒烟脚本保留数据库、备份包和日志，方便诊断；不删除已有用户数据库。

若受限环境中的 ccache 临时目录不可写，可以用 `CCACHE_DISABLE=1 cmake --build ...` 编译，无需修改系统缓存目录或仓库构建配置。

## 2. 手工演示

使用一个尚不存在的源库目录。示例中的路径必须换成自己本次运行的独立路径：

```bash
build-debug/gdct_simulation_bench \
  --mode=gdct --vanilla_workload_cf=delta \
  --workload_model=table_active --table_assignment=contiguous \
  --table_id_base=41 --table_count=3 --active_table_count=3 \
  --writer_threads_per_table=1 --cuid_count=48 --rows_per_cuid=512 \
  --update_rows_per_merge=64 --late_writer_rows_per_merge=8 \
  --update_merge_rounds=2 --scan_threads=0 --value_size=64 \
  --db_root=/tmp/default-backup-demo-unique \
  --backup_mode=upstream --backup_tables=all \
  --backup_after_ms=300 --restore_tables=42 --destroy_after=false
```

- `backup_mode=local/upstream` 选择本地保守或模拟上层保障；默认为 off。
- 不需要指定列族，备份/恢复默认且只能是 default。为兼容脚本可以显式传 `backup_cf=default/restore_cf=default`；delta、index、both 或空值均报错。
- 启用备份后默认构造合法的 16 字节 CUDesc 模拟数据；显式 `backup_cudesc=false` 会拒绝。关闭备份不改变原有模拟负载行为。
- `backup_tables` 为已配置物理表 ID 列表或 all。all 从固定配置枚举，也包含空表，不代表已接入生产 Catalog。
- `restore_tables` 为本次备份中的子集或 all；未传时恢复本次备份的全部表。
- `backup_after_ms` 配合 jitter 在业务运行期间发起请求；也可改用业务开始后才创建的 `backup_trigger_file`。不能与 delay/jitter 同时指定。
- 原有 28 字节键的 default 历史工作负载不是 CUDesc 格式，因此演示继续使用 delta 业务并在同一事务中维护模拟 CUDesc。

## 3. 如何判定成功

`backup_requested/backup_triggered/backup_verified` 均为 true，且 `data_errors=0`。测试对所选恢复表逐项比较 key/value，扫描整个目标 default 以检查没有额外表，再关闭并重开目标库后再次比较。

空表/全空备份也必须执行元数据发布和恢复验证，不能以没有 SST 为由跳过。运行期请求必须落在业务窗口内，错过窗口会报错，不在业务结束后补取快照冒充运行期备份。

文件清单由引擎的 `TableBackupResult.files` 返回，是相对 `backup_dir` 的 `BACKUP_META + SST` 路径。SST 个数由 `file_count` 单独统计，空包也有元数据。

## 4. 覆盖与局限

- 自动冒烟覆盖两种保护模式、指定表/全表、再次选择恢复、空表、业务中手动触发、扫描线程、小写缓冲、内存不足后的释放、非法参数和已有路径保护。
- I/O 错误测试在指定备份文件注入失败，不会真正占满磁盘。
- 中断测试检查发布前后的包、安装前后及文件准备检查点的重开行为。default 恢复是单 CF，不再宣称验证跨 CF 恢复原子性。
- 事务单测检查 default 的快照边界、未决版本拒绝、CSNLog 保留、提交等待和失败后资源释放。
- 新简化 `Backup()` 入口单独检查：传入 C 后、导出前发生的新提交不改变旧视图；新请求取得新 snapshot；导出期间另一个线程能够完成事务提交及同步 flush；全表 Map 清单和跨数据库同 table_id 的子集恢复；空包、非法输入、旧 xmin 不降级，以及 SST/元数据/根目录同步失败后的历史释放。
- 简化 `Restore()` 重载检查空目标、活动 snapshot 拒绝、非空目标拒绝、子集恢复和结果清空。新临时库必须配置兼容的 comparator、merge operator 和 table factory。
- 原模拟负载冒烟仍使用低层 provider，以覆盖两种保护模式；不把这些测试宣称为真实 Roach SQL/C 注册入口测试。简化入口由上述独立单测覆盖。
- 参考数据与导出共用可见性实现，因此不是独立 MVCC 正确性证明。
- 上层协议为模拟，后台 GDCT 调度不完整；未验证真实上层 GC、CU 文件、事务文件和 XLOG 配套恢复。
- 仍只恢复到离线、default 物理空白的目标。没有在线覆盖、非空 CF 恢复、任务管理、自动续传或 PITR 完成保证。

## 5. 本轮实测

2026-10-19，包含简化调用入口的 default-only 代码在 Debug 构建下验证：

| 测试 | 结果 |
| --- | --- |
| `table_backup_test` | 30/30 |
| `table_backup_fault_test` | 8/8 |
| `table_backup_crash_test` | 8/8，无跳过 |
| `gdct_txn_test` | 100/100，含简化备份入口及正常 delta/GDCT 回归 |
| `gdct_simulation_backup_coordinator_test` | 6/6 |
| `gdct_backup_smoke_test.sh` | 59/59 |

合计 152 项单测和 59 项运行期冒烟全部通过。在上轮 144 项单测的基础上，新增 7 项简化备份入口测试和 1 项简化恢复入口测试；原用例中同时补充非 GaussDB 事务引擎的拒绝检查。没有移除原范围、更新删除、校验和、进程中断或其他列族不受影响的覆盖。

7 项 `SimpleBackup` 用例另连续重复 5 轮，35 次执行均通过，包含备份中并发提交/flush 及三种 I/O 失败场景。

本次单测日志保存在 `/tmp/table-backup-adapter.UEagn8/`，冒烟产物在 `/tmp/gdct-backup-smoke.ksTnyh`；均为本机临时诊断文件，不随代码分发。未执行真实 GaussDB/Roach 的端到端恢复验证。

## 6. 2026-11-05：迁移 main 上游同步提交

将 `main` 的 `cc9ccf62f7aa8070a1073ec1ced4947273875894` 迁移到
`feature/table-backup` 的 `3d1bdb8` 基线。分支已经包含部分早期修复，
此次保留这些修复，并补入 secondary、CSNLog、两阶段恢复及 Manifest 关系元数据更新。

### 合并处理与影响

- **读回调存在实质冲突。** 上游新增的 `is_secondary` 与本分支的
  `reject_unresolved` 原本占用同一参数位置。合并后将它们保留为两个独立参数，
  显式传递 secondary 状态及备份检查模式。`CheckedBackupIterator` 和错误传播保留，
  本地保守备份遇到未提交/已 prepare 的未决版本仍返回 Busy，不能静默漏导。
- **备份快照保持原语义。** 普通事务读取使用最新物理 sequence 加 command sequence；
  `NewBackupIterator` 继续使用本次事务固定的 RocksDB snapshot S 和传入的 CSN C。
  全列族备份的 CUDesc/Delta 共用同一个 read view，未切换到 secondary 的普通迭代器。
  上层仍须保证取得 S 前 C 内事务已完整发布，并保留历史与对象身份。
- **CSNLog 保留机制未被覆盖。** `PinForTableBackup`、`TruncateCSNLOG` 的 pin 检查、
  本地事务发布门控和失败清理均保留。新增 truncate LSN 恢复用于启动阶段；
  secondary 缓存重置 API 不在当前备份恢复调用链中，不替代历史保留协议。
- **备份包与恢复接口保持兼容。** `table_backup.cc`、公开备份头文件及
  `material/` 中的集成代码未被此次迁移修改。当前 CUDesc/Delta 包仍逐条校验并通过
  visitor 交给目标事务写回；旧 default-only 路径仍检查空目标并导入 sequence-zero SST。
  两阶段恢复更新作用于数据库恢复，不会将逻辑备份包变成 XLOG/CSNLog 的物理恢复基线。
- **新增 Manifest 元数据有边界。** `user_key_has_db_rel_meta` 默认关闭；启用后在
  flush/compaction 中记录键前 8 字节的 dbOid/relfileNode。它不改变导出的 KV 或
  `BACKUP_META` 格式。旧的外部 SST 导入路径不主动生成 `db_rel_metas`，因此不能据此
  假定刚恢复的文件已有完整的有损恢复关系索引；这不影响正常 KV 读取。
- CMake 的 `-Wno-error=overloaded-virtual` 随提交迁移；同时在 `src.mk` 补入
  `gaussdb_db_rel_meta.cc`，使 Make 源文件列表包含新增的链接依赖。

### 本次验证

先显式配置当前分支，避免复用切换分支前的测试二进制：

```bash
cmake -S . -B build-debug -DCMAKE_BUILD_TYPE=Debug -DWITH_TESTS=ON -DWITH_ALL_TESTS=ON
CCACHE_DISABLE=1 cmake --build build-debug --target table_backup_test table_backup_fault_test table_backup_crash_test gaussdb_table_backup_test table_backup_simulation_coordinator_test version_edit_test --parallel 16
bash tools/table_backup_smoke_test.sh build-debug
build-debug/version_edit_test

cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
CCACHE_DISABLE=1 cmake --build build --target rocksdb-shared ldb --parallel 16
```

| 验证项 | 结果 |
| --- | --- |
| Debug 动态库及上述测试目标 | 编译通过，`FAIL_ON_WARNINGS=ON` |
| `table_backup_test` | 43/43 |
| `table_backup_fault_test` | 8/8 |
| `table_backup_crash_test` | 8/8，无跳过 |
| `gaussdb_table_backup_test` | 54/54 |
| `table_backup_simulation_coordinator_test` | 6/6 |
| `version_edit_test` | 21/21 |
| 简化 API、固定快照、command sequence 重点回归 | 9 项 × 5 轮全部通过 |
| Release 动态库及 `ldb` | 编译通过，`FAIL_ON_WARNINGS=ON` |

合计 140 项单测通过，另有 45 次重复执行通过。测试覆盖 CUDesc/Delta 共同读视图、
可见性、范围筛选、事务 visitor 回写、空目标导入、故障清理及进程中断重开。
据此未发现此次迁移导致现有备份恢复行为回退。此次验证使用 CMake，未完整验证 Make
构建，也未执行生产 GaussDB/Roach 集成、真实 GTM 两阶段恢复或 secondary 下载刷新链路；
测试通过不代表这些外部链路已完成端到端验证。

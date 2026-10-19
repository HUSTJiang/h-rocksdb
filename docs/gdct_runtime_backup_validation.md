# default 表级备份恢复：运行期验证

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

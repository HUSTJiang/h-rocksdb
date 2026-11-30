# default 列族的表级备份与恢复

在持有源实例句柄的进程内调用 `TableBackupEngine`，可将 default（CUDesc）中指定物理表在同一快照下的可见键值导出为独立 SST，再从备份包中恢复全部或部分表。接口声明见 [table_backup.h](../include/rocksdb/utilities/table_backup.h)。

## 备份

1. 调用 `Backup(transaction_db, request, context, &result)`。在 `DefaultTableBackupRequest` 中填写按实例隔离的 `backup_root`、本次 `backup_id` 和物理表清单 `tables`。清单中的 `(db_id, table_id)` 对应实际键前缀。全表备份也须显式列出全部表，包括空表。
2. 上层传入 `snapshot_csn` 和 `xmin`，确保快照所需事务已完整发布，并在本次调用期间保留历史版本、维持表身份稳定。引擎在请求到达后取得新的 RocksDB snapshot，按表前缀读取 memtable 和磁盘 SST 中可见的键值。源实例在这些条件下可继续处理业务写入。
3. 引擎按表写出备份 SST，将快照边界、表范围、文件相对路径及校验信息写入 `BACKUP_META`。文件同步后，引擎将 `<backup_root>/<backup_id>.inprogress` 重命名为 `<backup_root>/<backup_id>`，并同步根目录。

调用方在 `Status::OK()` 后按 `result.backup_dir` 和 `result.files` 传输整个备份包，保留文件相对路径。空表也有元数据记录。发布失败时以返回状态为准，暂存目录不可用于恢复。

## 恢复

设置 `TableRestoreOptions.backup_dir` 指向已下载的备份包。`tables` 填源物理表 ID 表示恢复子集，留空表示恢复包中全部表。引擎在交付所选数据前校验元数据、列族配置及对应 SST。

- **直接导入**。调用 `Restore(target_db, options, &result)`，按原物理 ID 将所选 SST 导入目标 default。上层需在整个调用期间隔离目标实例，目标 default 必须物理空白。
- **逐条读取**。调用 `Restore(db, options, visitor, &result)`，通过回调取得所选表的键值。调用方保持备份包不可变，并负责目标 ID 映射、事务写入和失败回滚。

## 代码与验证

本文对应以 `DefaultTableBackupRequest` 为参数的按表接口。[引擎实现](../utilities/table_backup/table_backup.cc)负责本地导出、校验与恢复。[GaussDB 接入源码](../material/srcadd/kv_cvw_utils.cpp)另有使用 `GaussdbBackupColumnFamilies` 的调用，按完整列族导出 CUDesc 和 Delta，恢复时按源表筛选记录。两种备份格式分别使用对应的恢复入口。

完成 RocksDB 测试构建后，可运行 [备份回归脚本](../tools/table_backup_smoke_test.sh)，传入测试可执行文件所在目录，例如 `bash tools/table_backup_smoke_test.sh build-debug`。脚本涵盖按表恢复、事务可见性、I/O 错误和进程中断。

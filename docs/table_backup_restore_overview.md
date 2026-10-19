# default/CUDesc 表级备份恢复：总体方案与当前进展

依据 [上层资料](summary.md) 和 [会议说明](meeting_backup_restore_notes.md) 收口范围：**只处理 default/CUDesc，不备份或恢复 delta、index**。源业务正常运行，上层提供可信的一致性及历史保护；恢复到另一个隔离空目标实例。summary 第 11.3 节的物理版本导出方向暂不采用。公开接口以 [table_backup.h](../include/rocksdb/utilities/table_backup.h) 为准。

## 1. 功能范围

- 在单个 RocksDB 中按 `db_id + table_id` 选择一张、多张或上层提供的全部物理表。
- 固定 CUDesc key：`BE32(db_id) | BE32(table_id) | BE64(cuid)`，共 16 字节；前 8 字节可计算完整表范围。
- 上层负责表名/逻辑对象到物理 ID 的解析；全表清单须包含空表。下层不新建 Catalog、不扫描 key 推断空表。
- 备份请求可在业务运行期间到来。provider 可以常驻，但每个请求重新创建读视图，不复用启动时或旧请求的 snapshot。
- delta/index 的正常读写、事务、GDCT 等业务功能保留；只删除专属的 delta 备份/恢复路径。

## 2. 对外执行入口

供内核侧 SQL/C 调用封装使用的备份、恢复各一个简化入口：

```cpp
TableBackupEngine::Backup(
    transaction_db, request, read_context, &backup_result);

TableBackupEngine::Restore(
    isolated_target_db, restore_options, &restore_result);
```

- 备份请求：`DefaultTableBackupRequest`，填写 `tables`、`backup_root`、`backup_id`。`all_tables=true` 时仍传入 Map 展开的完整非空清单，包括空表；没有任何目标对象应由调用层跳过，不用空清单暗示扫描整个 CF。
- 读取上下文：`GaussdbTableBackupContext`，保存已适配到下层语义的 `snapshot_csn/xmin`。它属于内核内部上下文，不表示要求 Roach/SQL 用户新增两个独立参数。
- `Backup()` 内部取得 default 句柄、创建本次 provider，并固定使用 `kUpstreamManaged`；没有暂停业务的选项，也不自动退回本地保守模式。
- 恢复请求：`TableRestoreOptions.backup_dir` 和可选 `tables`；空选择表示恢复包内全部表。
- 简化入口不接收 CF 句柄、scope、provider 或 lease；旧低层接口保留给专项测试和高级适配使用。低层 `CreateForDefaultTablesAtRuntime` 的 all 模式仍由 provider 枚举，和新入口的显式完整清单规则不同。
- 固定 key codec，不根据 `RelFileNode` 自动猜测 table_id，也不重新查询 Catalog。
- 旧 `DeltaKeyLayoutTableBackup*` 和 `CreateForDeltaKeyLayout*` API 已更名，不承诺旧源码无修改编译。
- 这些是同步 C++ 内核侧接口。Roach 在独立进程中，须沿用已有注册 SQL/C 调用通道进入拥有在线 DB 的进程；不能传跨进程 `DB*`，也不应在 Roach 进程重新打开在线源库。本仓库未实现生产 SQL 注册或 RPC。

简化入口的参数对应如下：

| 参数 | 来源与含义 |
| --- | --- |
| `transaction_db` | 当前实例内核上下文中的在线 GaussDB 事务引擎，不是实例名称或路径 |
| `request.tables` | 现有 Map 中 CUDesc 对象解析出的物理 `{db_id, table_id}`；不直接把用户表 OID 或 relfilenode 当作 key 前缀 |
| `request.backup_root` | 上层已经按实例隔离的本地根目录；不在下层再拼实例名 |
| `request.backup_id` | 本次 backupKey 对应的安全目录标识；最终目录恰为 `backup_root/backup_id`，禁止覆盖 |
| `request.all_tables` | 上层确认清单完整的审计标记，不是下层 Catalog 枚举命令 |
| `read_context` | 既有备份视图适配结果；原样保留 C/xmin，不默认为当前最大 CSN，不从日志位置推算 |
| `restore_options` | 约定目录推导的本地包路径及包内源物理表选择；不包含 targetLsn、walPath 或 ID 改写规则 |

`target_sst_size/readahead_size` 使用默认值即可，不要求新增上层配置。备份返回 `Status` 和 `TableBackupResult`；恢复返回 `Status` 和 `TableRestoreResult`，均不声称已经回放到某个 LSN。

## 3. 备份流程与文件传输

1. 校验请求；取得本次事务读视图和稳定物理表清单。
2. 按表前缀扫描 default，包括 snapshot 可见的 memtable、immutable memtable 和 SST 数据。
3. 将可见 KV 写为独立备份 SST，不复制混有其他表的源 SST。
4. 写入 `BACKUP_META`：表、范围、读取边界、文件大小、校验和等。
5. 复验上下文，将 `<backup_id>.inprogress` 发布为最终目录并同步根目录。
6. 成功后返回 `backup_dir`、统计及 `files`，再释放本次资源。

`TableBackupResult.files` 是相对 `backup_dir` 的文件清单：`BACKUP_META` 和所有生成的 SST；`file_count` 仍只统计 SST。空表有元数据记录，可以没有 SST；全空备份仍返回 `BACKUP_META`。上层将清单加入自己的文件传输流程，OBS/NBU、备份集身份及实例路径隔离不由引擎重新实现。

备份 SST 不加入源库 MANIFEST，不参与源库 compaction。`.inprogress` 不是续传检查点；失败不覆盖已有包。最终 rename 后根目录 fsync 失败时结果可能不确定，调用方应检查产物，不能盲目重试覆盖。

## 4. 本轮继续采用“可见 KV 导出”

当前导出的是逻辑读视图中的结果，备份 SST 为 **sequence=0 的普通值记录**，不保留原始多版本 sequence 或删除记录。

因此本轮没有：

- 实现第 11.3 节的物理版本导出；
- 实现 `barrierLsn -> SequenceNumber` 的实例级转换；
- 把上层 XLOG LSN 当成内部 sequence；
- 宣称本次请求 snapshot 就是先前 Roach Barrier 的物理视图；
- 将当前包视为可直接配套原始 CSNLog/XLOG 的生产物理恢复基线。

GaussDB 读视图仍需有效的 `snapshot_csn/xmin`。适配层可以从现有上层快照系统取得它们，不要求 SQL 用户额外输入，但不能伪造或删掉内部可见性条件。sequence—CSN 映射用于版本判断，不自动产生安全的全局事务快照。

新入口保持传入的事务边界 C 不变（普通已提交版本满足 `CSN < C` 才可见），随后建立本请求的 RocksDB snapshot S。上层保证 C 内事务在取得 S 前已完整发布，并且所需历史仍可读取；晚于 C 的提交不会仅因为已写入 S 就被纳入备份。传入的 C/xmin 不会被替换成当前值。对原始 XLOG LSN 的转换不在这个接口中假装实现；只持有 LSN 而没有已适配读视图的调用不能使用当前逻辑导出冒充指定物理边界导出。

## 5. 上层保证与下层保护

上层负责提交发布完整性、历史保留、物理对象稳定性；可以通过现有备份协议保证，不要求新增上层 lease/token 或 Catalog 组件。

`GaussdbTableBackupSourceLease` 是下层已有的本次请求适配对象，不是要求上层新增同名服务。其 `Revalidate()` 可由适配层覆写；若保护全程由外部协议维持，可以使用默认实现。默认返回 OK **不会自动建立任何保护**。provider 仍校验真实 C/xmin 和 snapshot 的有效性。

| 模式 | 当前行为 |
| --- | --- |
| 本地保守模式 | 排空并阻挡本实例事务发布，暂停 flush/compaction，保留 CSNLog；遇到未决版本返回 Busy，结束或失败后释放 |
| 上层保障模式 | 依赖上层协议保证一致性及历史保留，允许新业务写入；下层仍保留 CSNLog |

新 `Backup()` 固定选第二种；低层 provider 的保守默认值保留兼容原有测试，不能据此判断生产封装仍会暂停业务。“不主动暂停”不代表扫描和 SST 写入没有 I/O/CPU 开销。

两种模式都不导出 delta，也不再使用 GDCT 专属备份 pin。共享事务的发布门控仍保留，因为事务可以同时修改 default 和其他列族，不能在事务发布未完成时截取不完整状态。

本地模式不能证明尚未到达本实例的上层事务已完整到齐。并发 DDL、绕过事务的原始写入、外部 SST 导入、XLOG 回放及管理操作仍须由调用方排除。两种模式不自动互相降级。

## 6. 恢复流程与限制

校验备份包、所选表及文件后，检查目标 default 物理空白，再一次性安装所选 SST。

- 当前仅支持原物理 ID、目标 DB 对业务离线、default 列族物理空白。
- delta/index 可以已有数据，本接口不读取、导入或删除它们的数据；但整个目标 DB 的恢复期业务隔离仍由调用方承担。
- 不支持在非空 default 中插入恢复表、在线覆盖、改写 ID或自动失败续传。
- SST 安装成功不等于 CU 文件、SQL 元数据、事务恢复或 PITR 已完成。
- default-only 的现有 v2 备份格式保留。历史 v1 或含非 default 列族的包明确拒绝，不静默跳过其中的 delta 数据；旧包需要使用旧版本读取或重新生成。

会议中的“临时 RocksDB 读取 CUDesc”可按 `打开隔离空库 → Restore(包目录) → 读取 CUDesc` 接入。目标 CF 的 comparator、merge operator、table factory 等须与备份兼容，不能盲目使用任意默认配置。该空库由现有内核恢复封装创建并管理生命周期；新重载不会自动创建、清理或开放业务目标。

备份包不是完整 DB 目录，不能直接对包路径 `DB::Open()`；原 Map 的源 SST 文件名也不能用于定位重新生成的 SST。`Restore()` 使用 `BACKUP_META` 读取新文件清单，保留备份文件，不重写 CUDesc value。之后的 CU 引用、根目录切换和新旧对象身份衔接仍由现有读取链处理，不能把临时库安装成功当成整表业务恢复完成。

## 7. 上下层职责

| 上层继续负责 | 本模块负责 |
| --- | --- |
| 表定义、物理 ID 映射、包含空表的完整清单 | 由 ID 计算范围，验证 CUDesc 键格式 |
| 事务快照来源及备份期间的一致性保证 | 固定读视图，扫描并生成可见 KV 备份 SST |
| CU 文件、CSNLog、XLOG、介质传输和备份集编排 | 本地备份包、文件清单、校验与发布 |
| 恢复目标准备、日志恢复及最终开放业务 | 受支持目标中的 default SST 校验与安装 |

本轮上层改动限定在调用附近：从已有 Map/任务上下文构造请求，调用内核入口，成功后把 `files` 相对路径连同 `BACKUP_META` 加入原文件传输清单；恢复侧按约定目录安装并继续读取。沿用原调度、Map 生成、介质和日志恢复机制，不新增 lease/token 服务，不追查或重写上层参数取得链。每个实例的一次任务应只有一个导出调用所有者，失败按原任务协议处理，不能盲目覆盖或把 `.inprogress` 当作可续传成品。

简化封装已在本仓库实现；实际 SQL/C 注册、Map 到 key 身份的具体取值及 CUDesc 后续路径处理不在本仓库中，尚未宣称完成生产调用。若后续需要大量修改上层恢复链，须另行明确范围，不能默认扩展。

## 8. 验证范围

本轮将原来的跨列族备份测试迁移到 default，覆盖选择恢复、空表、请求时快照、memtable/SST、更新删除、非法列族拒绝、其他列族保持原样、I/O 故障和进程中断；GaussDB 保护/失败释放测试也改为 default 数据。

运行方式见 [验证说明](gdct_runtime_backup_validation.md)。当前模拟负载仍有 delta 业务，用于检查备份期间业务继续工作，但导出和恢复的只有 default。参考扫描与导出使用同一事务读视图，不是独立 MVCC 正确性判定器；模拟负载未覆盖真实上层完整 GC/日志恢复链路。进程中断测试不等于断电或撕裂写测试。

本轮简化接口 Debug 构建通过；自动单测共 152 项通过（表级功能 30、I/O 故障 8、进程中断 8、事务/GDCT 100、运行期协调 6），业务运行期冒烟 59 项全部通过。新增用例验证传入 C 不被后续提交改变、备份期间提交与 flush 可完成、完整 Map 清单和跨数据库子集恢复，以及简化入口失败后清空结果并释放保护。详细结果见验证说明。上述结果属于本地引擎验证，不代表已经完成真实 GaussDB/Roach 联调。

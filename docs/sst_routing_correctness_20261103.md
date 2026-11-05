# SST 文件路由正确性与模拟测试（2026-11-03）

> 历史记录。当前保留本报告的路由正确性修复，同时恢复默认关闭的 `enable_sst_tiering`；使用本地 SST 时须显式启用。见 [当前行为和验证](selective_rollback_20261105.md)。

测试对象为当前未提交工作区，HEAD 为 `2eb70e219c1addaf3d587170b061e49b0197ff08`。本次没有运行性能测试或原生性能对比，也没有修改 GaussDB/access 代码和配置。

## 最终结果

| 检查 | 结果 |
| --- | --- |
| Debug 集中正确性回归 | 161 / 161 通过 |
| ASAN + 泄漏检查：全部路由测试及 OBS 语义 checkpoint 测试 | 58 / 58 通过，无 ASAN/LSAN 报错 |
| options_settable_test | 4 / 4 通过 |
| access 调用模拟矩阵 | 15 / 15 场景通过 |
| 目录修复、崩溃子进程及旧夹具的定向回归 | 4 / 4 通过，亦已包含于集中回归 |
| git diff --check | 通过 |

这些是不同检查层次，部分用例重叠，不应相加视为独立用例总数。

## 发现并修复的实际问题

### 1. 发布记录 Sync 返回错误后，恢复所需目标副本可能被清理

注入的故障先真正执行 journal Sync，再返回 IOError，模拟“记录已落盘，但调用方收到失败”。原实现维持旧内存路由，却将完整目标副本保留为可删除状态；随后清理会删除该副本。冷启动重放已落盘的发布记录，便会指向已删除文件。修复前新增的拉取回归明确复现 `.sst.local-data` 缺失，原始失败日志已保留。

修复：发布日志返回错误时，保护已完成 Sync/Close 的目标副本，保持源副本和当前内存路由；恢复时允许根据持久日志选择目标。此不确定失败状态下保留完整副本，以避免丢数据；操作成功重试或恢复后再按已确认路由清理。

回归包括底层 push/pull 两个方向，以及真实 DB 的 TransferSstFile、旧 MANIFEST 路由、清理、全新后端实例重开、全部键值及 checksum 验证。

### 2. 共享元数据目录时重复重命名导致导出失败

原后端和本地后端可以使用同一物理目录。原后端成功重命名后，原实现再次对本地目录重命名；POSIX 的源不存在可能返回 IOError，而非 IsNotFound，导致 ExportColumnFamily 报错。access 的 OBS 文件系统同样将非 SST 元数据委托本地文件系统，不能依赖两个 FileSystem 对象是否相同来判断目录是否共享。

修复：原后端重命名成功后，通过本地 FileExists 判断源目录是否仍需移动，随后更新路由中的目录及物理路径。增加不同 FS 对象共享元数据目录的定向回归；access 模拟矩阵也实际经过导出路径，全部通过。

## 测试覆盖

- 配置：默认 `sst_local_storage=false`、预算 0 表示无限、正数按实际字节判断、各 CF 的预算独立、任意 CF 名称、动态 SetOptions、容量回退原后端及空间释放后重新接纳。
- 路由和生命周期：混合本地/原后端 SST，flush、compaction、外部 SST 导入、checkpoint、链接、重命名、删除、文件枚举、尺寸和预算统计、冷重开及校验。
- 迁移：双向流式复制、预取复用、旧迭代器/缓存 reader 保持可读、最后 reader 关闭后的清理，以及并发查询、flush、checkpoint、迁移。
- 故障：复制/Close/发布/删除失败、清理重试、日志截断尾部/校验损坏、Sync 已成功但返回错误，以及 DB MANIFEST 与路由日志恢复。
- 进程崩溃：push/pull 各覆盖发布前和发布后、源删除前的 SIGKILL，共 4 个场景；每次在全新 exec 中恢复并验证 payload/路由/清理。
- OBS 语义模型：按 `/home/cky/gaussdb-read-reference/access/rocksdb/obsfilesystem/obs_file_system.cpp` 模拟 SST 对象存储、元数据本地、CF 目录仅列远端、OBS 不支持硬链接，以及删除远端 SST 会同时删除同名本地缓存。使用隔离目录保存两端字节，不访问真实 OBS。
- 三 CF 随机模型：5 个固定种子 `7,31,127,1021,8191`，共 1,000 次写入/删除、200 次显式 flush、55 次双向迁移、20 次手动 compaction、10 次全新后端实例重开。每个 CF 与独立有序映射比对，验证 point read、完整迭代及 checksum；动态切换开关与 0/1/65536 字节预算，核对真实写入后端。
- GaussDB 事务 checkpoint 模型：OBS 语义后端、三 CF 独立路径、Delta CU memtable、1 字节 Delta 接纳阈值强制混合落盘、3 轮 checkpoint 与冷恢复，验证 576 个值及 checksum。最终 Delta 本地写入 1,634 字节、远端 3,268 字节，证明两条路径均被执行。
- access 调用矩阵：7 组行数/批次/CU 容量/并发/桶数，各执行完整流程和仅入库正确性检查，再加 1 个非法批量参数拒绝场景；完整流程含事务、快照、secondary、catch-up、导出、checkpoint、重放恢复。该矩阵不传 `--native`；它验证默认原后端路径的调用兼容性，双后端混合路由另由上述模型验证。

另修正两处仍依赖“Delta 自动落本地”的旧测试，以及两处预算赋给错误 options 对象的夹具配置，确保测试真正向实际 Delta CF 传入显式配置。崩溃验证子进程会启动并排空默认后台队列，避免正常退出时抛弃恢复清理任务而产生 LSAN 泄漏。

## 复现命令

现有构建目录：`build-stage4` 为 Debug；`build-asan` 为 Debug、WITH_ASAN=ON；两者均启用 LZ4。

```bash
cmake --build build-stage4 --target tiered_sst_file_system_test gaussdb_bulk_load_simulator options_settable_test -j 8
cmake --build build-asan --target tiered_sst_file_system_test -j 8
build-stage4/tiered_sst_file_system_test --gtest_filter='*-*Measurement*:*Performance*:*RetainedVersionsReverseScanRejoinsAnchoredDataBlocks'
ASAN_OPTIONS=detect_leaks=1:halt_on_error=1 build-asan/tiered_sst_file_system_test --gtest_filter='TieredSstTest.*:DeltaLifecycleTest.AccessObs*-*Measurement*:*Performance*'
build-stage4/options_settable_test
python3 tools/gaussdb_bulk_load_simulator_test.py build-stage4/gaussdb_bulk_load_simulator bench_logs/sst-routing-strict-20261103/access-matrix
```

集中回归排除了 4 个测量/性能用例，以及与文件路由无关、保留大量版本的 `RetainedVersionsReverseScanRejoinsAnchoredDataBlocks`；不能将结果描述为整个测试二进制无条件全部执行。

最终日志、修复前失败证据及矩阵逐场景日志位于 `bench_logs/sst-routing-strict-20261103/`。新增路由严格测试位于 `env/tiered_sst_route_strict_test.inc`，通过原测试目标编译运行。

## 结论边界

当前实现通过上述文件路由正确性、故障注入、进程崩溃恢复、模拟 OBS 和 access 调用测试。预算按创建 SST 时当前已登记字节做接纳判断，允许单个输出及并发输出越过阈值，测试没有将其误当作硬磁盘配额。SIGKILL 验证进程崩溃，不等同于断电/文件系统故障测试。尚未运行真实 GaussDB datanode、OBS SDK 或真实对象存储联调，因此本报告不将语义模拟通过表述为真实环境已验收。

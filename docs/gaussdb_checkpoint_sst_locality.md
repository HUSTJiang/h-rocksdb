# SST本地化能力说明

GaussDB 使用 RocksDB 持久化数据时，可以按列族将 SST 写入节点本地存储，同时保留 OBS 作为共享存储。采用默认配置时，持续入库期间由 flush 和 compaction 生成的 SST 默认写入本地。由时间或 XLOG 量触发的普通在线 checkpoint 可以在 SST 保持本地的情况下完成持久化。

## 默认配置与使用方式

| RocksDB 选项 | 作用范围 | 默认值 | 行为 |
| --- | --- | --- | --- |
| `enable_sst_tiering` | 数据库 | `true` | 启用 SST 本地与共享后端路由。重开含本地 SST 的数据库时应保留路由能力。 |
| `sst_local_storage` | 列族 | `true` | 将该列族新生成的 SST 优先写入本地。设为 `false` 时，新 SST 写入原存储后端，已有 SST 保持当前位置。 |
| `sst_local_storage_budget` | 列族 | `0` | 控制该列族活跃本地 SST 的准入阈值，单位为字节。`0` 关闭按预算触发的迁移，本地实际容量由文件系统决定。 |
| `sst_local_file_system` | 数据库 | 未显式指定 | 可以指定本地 SST 的文件系统。常规 OBS 部署使用默认本地文件系统，或使用部署显式配置的本地后端。 |

在 OBS 作为原存储后端的部署中，要让 index、delta、cudesc 等列族的常规 SST 输出保留在本地，保持数据库级路由启用，并为相应列族保留 `sst_local_storage=true` 和 `sst_local_storage_budget=0`。已经位于 OBS 的 SST 继续从 OBS 读取。

配置非零预算后，当某列族的活跃本地 SST 达到阈值，后续 SST 写入共享后端，同时异步迁移该列族的本地 SST。迁移结束且活跃本地用量回到阈值以下后，新 SST 可重新写入本地。预先启动的输出和仍被读者占用的文件可能使物理实占超过阈值。

## Checkpoint 与节点交接

| 场景 | SST 放置与持久化行为 |
| --- | --- |
| 普通在线 checkpoint | 使用正常的 redo LSN，覆盖按时间或 XLOG 量触发的后台 checkpoint。按列族策略执行 flush，按日志保留策略处理事务状态与 redo 起点，并发布 MANIFEST。已有 SST 保持原位置。 |
| 扩缩容交接或关机 checkpoint | 使用约定的 `UINT64_MAX`。在发布交接 MANIFEST 前，先将活跃本地 SST 迁至共享后端，交接屏障生效后，新 SST 直接写往共享后端。目标节点可仅凭交接元数据和共享后端读取数据。 |
| 恢复期间的 checkpoint | 以恢复标志为准，执行恢复流程中的持久化操作。即使同时传入 `UINT64_MAX`，也按恢复路径处理。 |

普通在线 checkpoint 完成后，同一节点可按持久化的放置记录找到本地和 OBS 上的 SST。扩缩容交接期间如果迁移失败，checkpoint 返回错误，交接 MANIFEST 暂不发布，源端仍可读取数据并重试。

## 存储范围

SST 本地化控制的是 SST 数据文件的放置。MANIFEST、WAL、CSNLOG 等按 GaussDB 的既有存储与恢复协议处理。即使所有列族启用本地化且预算不限额，离线交接、关机 checkpoint 和显式迁移仍可将 SST 写入 OBS。

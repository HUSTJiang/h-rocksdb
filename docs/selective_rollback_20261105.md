# 指定优化回退（2026-11-05）

将 `1a092d3`、`be0438e`、`6c758f9`、`a7a83c0` 重整为以 `2eb70e2` 为父提交的单个整体提交，保留 SST 路由能力和正确性修复，撤回这四个提交引入的性能优化。原提交保存在 `backup/stage4-before-selective-rollback-20261105`；排查期间的未提交现场保存在 `backup/clsm-investigation-worktree-20261105`。

## 最终行为

- 恢复 `DBOptions::enable_sst_tiering = false`，只有显式设置为 true 才自动包装 Env。调用者直接提供的 TieredSstFileSystem 仍可使用。开关接入配置解析、序列化、BuildDBOptions 和日志。
- CF 的 `sst_local_storage` 和预算保持独立配置；未启用路由、也未提供路由 Env 时，本地 SST 配置报 InvalidArgument。需要读回已有本地 SST 时必须继续启用路由，即使后续输出已改为远端。
- 撤回 `6c758f9` 对非底层小 Delta 删除 SST 的额外 compaction 标记，以及 oldest snapshot 更新时的重标记。正常阈值触发、手动合并和原有底层回收机制保留。
- 撤回 `a7a83c0` 的 index/cudesc 全版本迭代器延迟构建及空探测证明，恢复在构造时建立内部迭代器。底层 SST 迭代器仍引用 ReadOptions，因此保留生命周期修复：全版本迭代器持有参数副本；边界 Slice 对象仍由调用者管理。
- 撤回 `be0438e` 的容量预留扩展和尾节点 Seek 提示，相关接口及调用恢复到该提交之前。更早已有的 index/cudesc 单参数 ReserveChildren 保留。
- 保留其他代码，包括 `6c758f9` 的 insert hint 前缀内存所有权修复、db_id 生命周期修复及 SST 路由恢复修复。需要路由的测试和工具改为显式启用。
- 撤回候选对应的性能报告不纳入最终提交，可在备份分支查看；接入模拟器的负载建模和正确性检查保留。

本次相对原 a7a83c0 恢复 DBOptions 字段并删除 MemTableRep 的新增虚函数接口，接入程序须使用配套头文件重新编译并链接新库。

## 验证

保留有界读视图/reseek 差分测试；保留排查中增加的 ReadOptions 生命周期与 read_tier 捕获回归。SST 测试覆盖默认不包装、显式启用、显式路由 Env、选项往返、小删除文件不再主动合并及手动合并后的删除可见性。

Debug 构建完成：6 个测试程序及 gaussdb_bulk_load_simulator、delta_path_bench、delta_flush_projection_bench、delta_lifecycle_bench。独立的 delta_tpcc_ingest_bench 通过带 Stage4 宏的语法检查。最终编译后仅修改头文件注释和文档，以及恢复一个工具中等价的选项赋值顺序。

| 测试 | 通过数 |
| --- | ---: |
| SST 路由、恢复、Delta 生命周期全套 | 173 |
| index/cudesc 差分、读视图、参数生命周期 | 4 |
| Memtable | 7 |
| 合并迭代器 | 8 |
| InlineSkipList | 19 |
| 可设置选项 | 4 |
| 合计 | 215 |

接入模拟矩阵另有 **26 场景全部通过**，覆盖入库、全过程 CU merge、旧快照、checkpoint、redo/reopen 和列字节 oracle。

源码审计确认：9 个迭代器相关文件及 NewInternalIterator 与 `2eb70e2` 完全一致；16 个路由/正确性生产文件与原 `a7a83c0` 完全一致。其余差异仅包含路由开关、CF 配置解耦、正确性修复、测试和负载建模。

日志目录为 `bench_logs/clsm-selective-rollback-20261105/`；最终构建日志为 `bench_logs/clsm-selective-rollback-rebuild-20261105.log`。

本次回退不构成对原 `clsm_redis_insert` 故障根因或 GaussDB 端到端修复的证明；原故障仍需在完整接入环境复测。

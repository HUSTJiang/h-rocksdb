# SST 路由与全套正确性回归（2026-11-03）

> 历史验收记录：描述回退前的源码和测试结果。当前路由默认关闭，小 Delta 删除 SST 的主动合并及性能候选已撤回；当前行为和验证见 [指定优化回退](selective_rollback_20261105.md)。

起点：`be0438e15e4ecbdc74ef519698b45056eaac3489`，包含本次工作开始时尚未提交的插入提示前缀生命周期修复。本轮不运行原生/current 性能测试，不修改 access、GaussDB 配置或压缩配置。

## 默认选项

`ColumnFamilyOptions::sst_local_storage`、内部 CF 选项均默认 `false`。加速开关不强制开启本地 SST；default、delta、index、cudesc、自定义名称 CF 均有实际写入、flush 和后端路由回归，覆盖加速开启与关闭。关闭时新 SST 走原配置后端，已有本地 SST 仍可恢复读取。

每 CF 独立的容量配置保持原语义：`sst_local_storage_budget=0` 表示无限制；delta/index/cudesc 的默认容量常量为 20/20/10 GiB。没有新增 DB 总开关或按 CF 名称命名的容量选项。

## 实际修复

- 插入提示表拥有前缀内存，避免调用者缓冲区复用或释放后的悬空引用；包括空前缀回归。
- VersionSet 持有 DB ID，ColumnFamilySet 引用该成员，并确保引用目标先构造、后销毁；不引用可能为临时对象的构造参数。DB ID 从 IDENTITY 初始化时也同步 VersionSet，不依赖写入 MANIFEST，确保 Blob 预热与读取使用同一缓存键。
- 缺失/已删除 CF 的 WriteBatch 路径不再为打印日志访问不存在的 memtable。
- Delta 生命周期开启时，小删除 SST 即使未达到普通 L0/大小阈值，也可在可见性边界允许后参与正常的重叠压缩。保留快照检查以及每个输出记录的回收边界；不扩大到普通 CF。
- 路由层兼容 POSIX 的 PathNotFound，物理文件大小检查可发现 SST 截断；显式文件大小查询及链接支持发现由原 Env 写入的外部 SST。导入时校验源文件实际大小并登记路由。
- 复用已删除 SST 编号前清理重放的废弃副本，仍拒绝覆盖有效文件和被读者持有的旧副本；新远端文件也会覆盖旧删除记录。
- 路径键和目录迁移统一冗余分隔符处理，避免重复 export/rename 后残留旧路由。
- 原后端决定 WAL、MANIFEST、日志等非 SST 文件的目录枚举；本地后端只贡献有效本地 SST，保留原 Env 的过滤与故障注入语义。
- 内存及 remap 文件系统默认维持隔离命名空间；显式提供的本地后端仍优先。Legacy Env 和路由包装器转发成对的路径注册/注销。
- RemapFileSystem 的追加重开映射文件路径，复用文件时分别映射新旧路径；补充追加内容与重命名目标检查。
- 冷启动清理同步完成，不将依赖裸 Env 生命周期的正常清理任务遗留到 DB 退出之后。
- CompositeEnv 的空 Env 构造使用默认 Env 的文件/时钟/线程组件，保留 PrepareOptions 前的原有 Inner 语义。
- 恢复标准 LOG/LOG.old 命名，实际重命名滚动文件并维护保留队列，避免对固定 LOG 名称循环等待；保持保留数量和不同 DB 日志前缀一致；旧时间戳文件的解析兼容保留。
- 损坏 footer 的 magic 优先给出对应 corruption；正常 BlockBased/Delta consume 文件仍按实际类型读取。

测试夹具同步修复：日志 Writer 的新增 file_offset 参数；独立 cudesc cache 的容量/类型断言；路由命名空间内的 export/secondary 文件计数与故障文件创建；测试持有的 recovered transaction 释放。未禁用失败测试或放宽快照、恢复、数据校验要求。

## 验证范围与结果

最终 Debug 全套验收通过：登记 12,003 项，其中 11,945 项实际执行并全部通过，58 项为上游已有 disabled，失败 0，退出码 0。4 项性能用例未运行。测试程序统一重建后执行，验收期间未替换二进制；源码哈希复核一致。全套耗时约 904 秒，两个长耗时 WAL 故障注入用例分别约 892/893 秒，均通过。

命令：`ctest --test-dir build-stage4 -j 48 --timeout 1800 --output-on-failure --output-junit <log-dir>/ctest-final-v2.xml -E <下列四项性能用例>`。

已完成的补充检查：

| 检查 | 结果 |
| --- | --- |
| ASAN + LSAN 路由、Delta 生命周期、快照/恢复 | 168/168 通过 |
| ASAN + LSAN VersionSet 全部 | 189/189 通过 |
| ASAN + LSAN memtable / merger / inline skiplist | 8/8、9/9、21/21 通过 |
| ASAN + LSAN 日志滚动全部 | 15/15 通过 |
| ASAN + LSAN cache policy、cache import、backup、export、remap 定向 | 8/8 通过 |
| ASAN + LSAN Blob 缓存预热 | 3/3 通过 |
| 最终程序模拟 access 调用矩阵 | 15/15 场景通过 |
| 小删除尾部合并重复回归 | Debug 连续 3 次通过 |
| 并发 copy/merge/checkpoint/容量回退重复回归 | ASAN 连续 3 次通过 |

原始产物位于本机忽略目录 `bench_logs/full-correctness-20261103/`，不纳入提交。最终代码哈希为 `final-source-sha256.json`；全套命令与结果为 `ctest-final-v2.log`、`ctest-final-v2.xml` 和退出码文件。

全套正确性执行 Debug 的全部测试目标，保留上游原有 disabled 标记；仅排除 4 个明确的性能用例：

- `TieredSstTest.DirectAndRoutedSteadyReadCpuMeasurement`
- `DeltaLifecycleTest.PerformanceOriginalRemote`
- `DeltaLifecycleTest.PerformanceLocalLifecycle`
- `DeltaLifecycleTest.PerformanceCapacityFallback`

故障注入测试保留真实 WAL 同步落盘与原故障矩阵。单独复现的用例耗时约 524 秒且通过；全套每用例超时设为 1800 秒，以容纳并发 I/O 下的耐久性测试，未取消 fsync 或减少场景。

OBS 使用独立后端命名空间和计数/故障注入进行模拟；包含三 CF、容量回退、checkpoint、冷恢复、redo、prepared transaction 和快照保护。这不是实际 GaussDB + OBS 环境验收。

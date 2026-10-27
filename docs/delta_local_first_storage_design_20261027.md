# 仅修改 RocksDB 的 Delta 本地优先存储方案

日期：2026-10-27。本文按最新约束重写，替代此前包含 access 层改造和介质故障讨论的方案。

当前统一方案见 [Delta 内存生命周期与通用事务路径](delta_memory_turnover_transaction_design_20261027.md)：优先让可消费数据在 RAM 完成生命周期，必须落盘的存活数据先放本地，OBS 仅作容量兜底。本文描述其中的文件分层部分；不再把正常先写 SST 作为唯一主路径。本轮只做设计，不执行文中的实施或验证步骤。

## 1. 范围与目标

- 假定本地磁盘和 OBS 介质绝对可靠。
- 实现只修改 `/home/cky/h-rocksdb`；access 源码保持只读，接口与调用方式不变。
- 目标是让 Delta 数据尽量在内存和本地 SSD 内完成写入、扫描、merge 消费与回收，OBS 承担容量超限后的存活数据兜底。
- 本地空间、CPU、内存和带宽仍是有限资源；事务提交、旧快照和并发读取的语义仍保留。
- 本文为实现前的源码设计，不宣称已经实现或取得性能收益。没有真实 OBS 请求。

## 2. 必须落盘时：Delta 各层 SST 本地优先

对于内存无法保留或 checkpoint 必须覆盖的数据，使 Delta 的所有层级 SST 优先使用本地文件系统。保留正常 flush/checkpoint 的语义，本地 compaction 正常整理文件。达到本地容量预算时，再选择部分仍需保留的数据，经整理后迁入 OBS。可证明已经安全消费的 RAM 记录优先直接回收，详见统一方案。

相比固定 L0/L1 本地，这个策略能避免“数据只因层级晋升，就在 merge 消费前上传”。L0/L1 本地可作为简化模式，但本地驻留的主要决策应由容量、数据年龄和回收收益驱动。

```text
access 的 Put / Delete / Iterator / Checkpoint 调用保持原样
                         ↓
              RocksDB Delta memtable
                         ↓ 正常 flush
                本地 Delta SST 池
                  ↙             ↘
       上层 merge 读取并 Delete   达到本地容量预算
                 ↓                    ↓
       RocksDB 保留必要旧版本    本地整理、删除安全无效版本
                 ↓                    ↓
           本地安全回收          仅存活输出写入原 OBS FS
```

RocksDB 不需要新增 access merge 回调：上层已通过普通事务 Delete 告知哪些精确 Delta key 被消费。但 RocksDB 不能仅凭 key 中的 CUID 或一部分 Delete，猜测整个 CU 已经完成 merge。

## 3. 介质路由在 RocksDB 内完成

### 3.1 两个已核对的源码事实

1. [access 的 PrepareObsEnv](/home/cky/gaussdb-read-reference/access/kvstore/kv_store.cpp:378) 给 RocksDB 传入 OBS Env，创建时使用 `FileSystem::Default()` 作为本地文件系统。
2. [ObsFileSystemImpl::NewWritableFile](/home/cky/gaussdb-read-reference/access/rocksdb/obsfilesystem/obs_file_system.cpp:138) 按 SST 文件类型选择 OBS writer，因而单独修改 `cf_paths` 不能绕过这一路由。

在本仓库内，可围绕以下接口实现 DB 内部的分层文件系统：

- 原传入文件系统：保留为远端路径，已有 OBS 调用继续通过它完成。
- `FileSystem::Default()`：作为本地路径；在所给参考环境中与 access 创建 OBS FS 时传入的本地 FS 一致。
- RocksDB 内部持有本地/远端路由状态，不引用或修改 access 的 OBS 类。

原 access 保存的 Env 对象不应被全局替换。RocksDB 应组织自身 DB 私有的 Env/FS 使用关系，确保本地 SST 的创建、读取、验证、枚举、大小查询、删除和目录操作全部进入一致的路由。

只在 BuildTable 改写文件、读取仍走原 FS，会让 flush 后验证和后续查询找不到文件。实施前需要核对 `env->GetFileSystem()` 与 `ImmutableDBOptions::fs` 两种入口，不能只覆盖其中之一。

见 [ImmutableDBOptions 初始化](/home/cky/h-rocksdb/options/db_options.cc:748)、[BuildTable 使用文件系统](/home/cky/h-rocksdb/db/builder.cc:106)、[FileSystem 默认接口](/home/cky/h-rocksdb/include/rocksdb/file_system.h:291)。

### 3.2 文件位置与版本切换

本地/远端位置必须可明确识别，并随文件版本管理。历史上已有的 OBS SST 仍须按原位置读取，不能简单把历史 path-id 0 重新解释成本地。

迁移可按以下顺序组织：

1. 选择输入文件并持有版本引用。
2. 在 DB 主锁外读取本地输入，整理存活输出并写入原远端文件系统。
3. 输出完成后，用版本变更安装新文件及其位置。
4. 旧版本和 iterator 引用释放后回收本地输入。

可以优先复用 compaction 的“新文件 + VersionEdit + 安装 + 旧文件回收”流程，避免在仍被读取的文件上原地改变存储位置。文件位置可以扩展现有 path-id/路径管理或显式记录 tier；具体格式需要结合历史文件兼容性选择。

## 4. 不把 L0 当成无限本地缓冲

让更多数据留在本地，并不要求无限增加 L0 文件。应保留必要的本地整理，控制文件数、读放大和扫描归并成本。

[LevelCompactionBuilder::GetPathId](/home/cky/h-rocksdb/db/compaction/compaction_picker_level.cc:1164) 是现有路径选择点之一。但自动 compaction、trivial move、手动 compaction 和 flush 都需要统一介质策略，不能只修改一个 picker。

建议初期：

- flush 默认本地。
- 普通 Delta compaction 默认输出本地。
- 单独的容量压力策略选择远端输出，并优先选择已封闭、更新少、仍有存活记录的文件范围。
- 高删除比例文件先本地回收，避免刚上传就全部无效。
- 本地预算按 DB 汇总多个 CF，并考虑 compaction 同时持有输入和输出的临时空间。

只有长期安全回收能力足以追上到达速率，本地工作集才会稳定；否则需要 OBS 外溢或背压。本地介质可靠不等于容量无限。

## 5. 利用现有 Delete/GDCT 减少实际上传字节

RocksDB 内已能收到上层 merge 的事务 Delete。当前 [CompactionIterator::ShouldDropForGDCTCompaction](/home/cky/h-rocksdb/db/compaction/compaction_iterator.cc:483) 包含精确删除、提交状态及旧 snapshot 可见性判断，可作为迁移前整理时复用的基础。

目标是使大量 Delta 在本地被删除并回收，整个生命周期不生成远端 payload。异步上传所有本地文件只改变延迟，可能没有减少总上传字节。

需要保留以下边界：

- 未提交删除不能使其他读者的数据消失。
- 对旧 snapshot 仍可见的 payload 需要继续存在。
- 活跃 iterator 持有的文件版本需要维持读取能力。
- 只在能够证明文件内全部记录可丢弃时才整文件删除；否则输出剩余有效记录。

初期复用已有 compaction 迭代器的安全判定。flush 与 compaction 的上下文不同，不能把仅对 compaction 成立的删除规则直接复制到 flush。

进一步可收集按关系/CU 范围的文件属性，减少一个 SST 混入大量不同生命周期数据。优先控制文件粒度与数量，不立即引入每 CU 一个 memtable/CF/SST 的布局。

## 6. memtable 下沉的实现选择

对于必须下沉的数据，第一版采用现有 memtable → 本地 SST：

- 及时释放不可变 memtable 占用。
- checkpoint 不再因此直接写远端 Delta SST。
- 查询和上层 merge 继续使用原有 Iterator/Get 接口。
- 本地已有 SST 可以被普通 compaction、版本及文件引用管理使用。

当前 [GaussdbTxnDB::Checkpoint](/home/cky/h-rocksdb/utilities/transactions/gaussdb/gaussdb_txn_db.cc:821) 会 flush 传入 CF。这条调用可以保留，让数据落到本地，不依赖无限延迟 checkpoint 或增大 memtable。

后续才考虑专用 spill 格式：例如本地未压缩/轻压缩有序 run、按 CU 组织的 payload segment、小型定位目录。它们要继续满足 RocksDB 已向 access 提供的点查、范围读、all-version、事务内可见性和回滚语义。

不能由“底层结构更快”推导整个入库一定更快，需要计算排序、内存复制、块编码、压缩、目录、迭代和清理的总成本。

## 7. 仅在 RocksDB 内可做的其他优化

### 7.1 写入批处理

在不改变 `PutUnlock`、`FlushWriteBufferToDB`、Prepare/Commit 调用语义的前提下，优化已有写组、批编码、锁持有时间、固定开销与事务缓冲处理。现有上层在唯一性检查持有 PK 锁时要求缓冲进入 DB，该语义必须保留。

只能优化已收到的调用，不能擅自推迟应对其他事务可见的状态，或在 access 看不到的情况下省略一次语义必要的写入。

### 7.2 本地 SST 编码与压缩

对短生命周期 Delta，可以比较本地无压缩、轻压缩和现有压缩的总 CPU/SSD/merge 吞吐。上传的存活输出可使用单独压缩策略。是否启用由本地盘带宽和 CPU 测量决定。

### 7.3 本地整理与 merge 读取的资源分配

控制本地 compaction 并发和 I/O 优先级，降低其与前台写入、上层 merge 读取争抢资源的程度。可以按本地占用、删除比例与读放大调节整理，不改变上层 merge 的任务选择和执行频率。

### 7.4 CUDesc 与 Index 分别启用

二者也可使用相同的本地文件路由能力，但配额、冷热策略和收益评估独立。Index/CUDesc 的长期存活数据较多，不能套用 Delta 消费后大比例消亡的假设。

先仅对 Delta 启用，以便区分收益来源，再决定是否扩展到 CUDesc 和 Index。新增选项在 RocksDB options 注册与解析；现有 `delta_options` 已有相应注册结构。见 [CF options](/home/cky/h-rocksdb/options/cf_options.cc:174)。实际开启可使用现有配置透传，或明确的 RocksDB 编译默认策略，不要求修改 access 源码。

## 8. 这个边界内无法直接改变的工作

- COPY 直接构造最终列存 CU 的入口和策略。
- GaussDB 上层 merge 的 CU 选择、调度周期与事务划分。
- SQL 索引唯一性检查由逐行调用改为全批调用。
- access 自己创建和维护的 Delta TOAST/CU 文件。

这些优化需要改上层调用方式，移出当前实施清单。RocksDB 内部的 LSM compaction 仍是 SST 整理，不能代替 GaussDB 的 Delta → 列存 CU merge。

特别是 Delta value 中的外部 TOAST 引用：SST 本地化只改变由 RocksDB 管理的文件，其引用的大值是否访问远端由 access 的 CU storage 路径决定。总 I/O 指标应将这一部分单列。

## 9. 文件分层子方案的未来实现与验证顺序

1. 为 Delta 引入 DB 内部本地/远端 FS 路由和明确的文件位置管理，完成 flush、读、验证、删除全链路。
2. 使 Delta 的普通 flush/compaction 输出本地，先验证纯本地路径的入库、扫描和 checkpoint。
3. 加入容量预算驱动的存活数据迁移，复用 compaction 删除与 snapshot 规则。
4. 优化文件生命周期共置、回收优先级、压缩和资源调度。
5. 分别评估 CUDesc、Index 的本地化收益。

验证使用本地 FS 和可计数/延迟注入的模拟远端 FS，不进行真实 OBS 请求。需要覆盖旧 snapshot、未提交/回滚/prepared 事务、Iterator 与迁移并发、checkpoint、文件位置的普通重开，以及预算超限时行为。这里验证的是逻辑与并发语义，不讨论介质损坏。

关键指标包括稳态 rows/s、每行 CPU、本地写放大、Delta 远端写读字节、文件数量、merge 读取耗时、本地空间峰值及停止入库后的整理债务。最终 CU、Delta TOAST 与 RocksDB 管理的 SST 分别计量。

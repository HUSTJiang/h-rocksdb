# 单 RocksDB 指定表全量备份与恢复：组会 PPT 纲要

> 当前实现更新：本轮已收口为 default/CUDesc-only，delta/index 不再备份恢复；下文保留此前双列族方案的历史讨论，不能作为现行 API 或已交付范围。现行流程、接口、上层职责和限制请以 [总体方案](table_backup_restore_overview.md) 为准。上层资料第 11.3 节物理版本导出暂不采用，仍为可见 KV 导出。

> 用途：组会汇报，重点说明当前成果、生产化缺口及下一步分工。\
> 建议篇幅：正文 12 页，15～20 分钟。\
> 进展口径：2026-09-03。\
> 本版不安排图片或绘图页，流程只使用简短文字表达。

## 第 1 页：汇报主题

### 单 RocksDB 指定表全量备份与恢复

副标题：当前实现、生产化缺口与下一步计划

汇报范围：

- 支持 `default`（CUDesc）和 `delta` 两个列族；
- 支持按指定表进行全量快照备份和恢复；
- 当前不讨论增量备份和时间点恢复（PITR）。

开场结论：

> RocksDB 层“按列族选表、请求时取快照、扫描生成专用 SST、按 Target 离线恢复”的基本数据路径已经实现；下一步主要是接入 GaussDB 的事务、Catalog 和恢复协调信息。

---

## 第 2 页：先看结论——现在做到什么程度

### 已经实现

- 备份单位为 `Target = (column_family, db_id, table_id)`；
- `default` 和 `delta` 独立选择，不会因为选择一个表而默认同时备份两个列族；
- 根据 Key 中的 `db_id + table_id` 直接计算表范围；
- 一个请求中的所有 Target 共用同一个请求时快照；
- 扫描后生成只属于目标表的备份 SST 和 `BACKUP_META v2`；
- 可以从备份中只选择部分 Target 进行恢复。

### 当前准确定位

> 已经完成“单 RocksDB、显式表 ID、离线空目标”的细粒度备份恢复；还不能直接称为 GaussDB 生产级备份恢复。

### 主要缺口

- 生产事务一致性：`snapshot_csn`、publication fence、`xmin/GC pin`；
- Catalog 与 DDL：名称/逻辑对象/`ALL`解析、Schema 和对象身份稳定；
- 生产恢复协调：恢复期间隔离、CUID 保留、崩溃后状态收敛；
- 产品化：任务状态、限速、取消、对象存储和安全校验等。

---

## 第 3 页：备份对象和表范围如何确定

### 选择单位

```text
Target = (Column Family, db_id, table_id)
```

例如请求：

```text
(default, db=1, table=10)
(delta,   db=1, table=20)
```

只备份上述两个 Target，不会自动加入 `(delta, 1, 10)` 或 `(default, 1, 20)`。

### Key Range

CUDesc Key 和 Delta Key 的共同开头都是：

```text
P = BE32(db_id) || BE32(table_id)
```

因此一个表的规范范围可以直接计算为：

```text
[P, PrefixSuccessor(P))
```

当前还会检查：

- CUDesc Key 必须是 16 字节；
- Delta Key 必须是 28 字节；
- Key 必须属于本 Target 的前缀；
- 固定 Key 布局入口必须使用 Bytewise Comparator。

本页要强调：

> 已经给出 `CF + db_id + table_id` 时，不需要 Catalog 才能找出表数据，也不需要全库扫描；可直接在精确 Key Range 内扫描。

---

## 第 4 页：当前已经实现的备份流程

```text
任意时刻收到备份请求
→ 校验请求和 Target
→ Provider.Acquire() 获取本请求 Context
→ Context 中建立统一 Read View
→ 逐 Target 计算 Key Range 并扫描
→ 校验 Key，生成表专用 SST
→ 写 BACKUP_META 和 CRC32C
→ 发布最终备份目录
→ 释放 Snapshot 和 Context
```

### 关键行为

- Provider 可以随服务常驻，但 Snapshot 在请求到达后才创建；
- Snapshot 不与 DB 启动绑定，也不能跨请求复用；
- 同一请求只 `Acquire()` 一次，多个 CF/表共享一个 Read View；
- Snapshot 后产生的新写入不会进入本次物理快照；
- 执行开始、扫描结束、最终发布前共调用三次 `Revalidate()`；
- Context 一直持有到目录发布及根目录 fsync 完成。

### 为什么重写 SST

源 RocksDB SST 可能混有多个表。直接复制相交 SST 会夹带未选择表的数据，因此当前方案扫描快照可见 KV，再生成每个 Target 专用的备份 SST。

---

## 第 5 页：当前备份产物和故障语义

### 备份产物

- 每个非空 Target 对应一个或多个专用 SST；
- 空表仍可在元数据中记录为零文件 Target；
- `BACKUP_META v2` 记录 Target、Key Range、快照信息、文件信息和统计；
- 元数据和文件包含 CRC32C，可检测可信本地介质上的偶发损坏；
- 可读取旧版 `BACKUP_META v1`。

### 元数据中的主要信息

```text
snapshot_sequence / snapshot_csn / xmin
CF / db_id / table_id / key codec / schema fingerprint
range / SST 边界 / 文件大小 / KV 数 / 逻辑字节
comparator / merge operator / table factory
metadata、逻辑数据和文件 CRC32C
```

### 发布语义

- 最终 rename 前失败：最终备份目录不可见，最多遗留 `.inprogress`；
- rename 与 backup-root fsync 都成功：备份发布成功；
- rename 成功但 root fsync 失败：返回错误，但最终目录可能已存在，属于“结果不确定”，调用方需核验，不能直接覆盖或盲目重试。

当前 CRC32C 不等同于密码学防篡改；对象存储或不可信介质需要后续增加 SHA-256、签名或加密。

---

## 第 6 页：`snapshot_sequence`目前怎样确定边界

### RocksDB 层的物理边界

请求到达后创建 RocksDB Snapshot，得到 `snapshot_sequence = S`。

```text
sequence ≤ S：物理上可能被本次迭代器读取
sequence > S：一定不进入本次备份
```

因此，`S`解决的是：

- 扫描多个表期间即使业务继续写，也不会前后看到不同物理时刻；
- 同一请求中的 `default` 和 `delta` 固定在同一个 RocksDB 版本边界。

### 它单独不能解决的问题

GaussDB 的“事务是否可见”不只看 RocksDB sequence，还要看事务提交状态和 CSN。例如：

- 某事务的数据已经写入 RocksDB，但其提交 CSN 晚于备份点，应当不可见；
- 某事务的提交 CSN 早于备份点，但 data、CSNLog 或 GDCT 信息仍在延迟发布，不能在发布完成前截取物理 Snapshot；
- 长时间扫描期间，如果判断历史被 GC 清除，后半程可能无法继续按同一事务视图解释数据。

本页结论：

> 当前 Snapshot 已能形成稳定的 RocksDB 物理边界；生产 GaussDB 备份还要把这个边界与业务事务边界对齐。

---

## 第 7 页：补齐事务信息后，备份边界怎样变化

### 生产请求需要统一取得四类状态

| 信息 | 作用 |
|---|---|
| `snapshot_sequence = S` | 固定 RocksDB 物理版本上限 |
| `snapshot_csn = C` | 判断事务在业务备份时刻是否已经提交并可见 |
| `xmin/GC pin = X` | 长扫描期间保留事务可见性历史，防止 CSNLog/GDCT 等被提前回收 |
| publication fence | 保证所有 `commit_csn < C` 的事务数据及辅助状态已发布，再取得 `S` |

Catalog epoch / DDL guard 另外保证整个过程看到的是同一批对象和 Schema。

### 补齐后的请求流程

```text
收到请求
→ 建立/等待 publication fence
→ 取得 snapshot_csn、xmin 并 pin GC
→ 固定 Catalog epoch / DDL guard
→ 在上述条件下创建 RocksDB Snapshot，得到 S
→ 按统一事务 Read View 扫描所有 Target
→ 发布前 Revalidate 所有保护仍有效
→ 发布备份并释放保护
```

实现时具体加锁顺序可以由上层决定，但必须保证：不存在“CSN 已经属于备份点之前，数据却在取得 S 之后才发布”的遗漏窗口。

### 简化示例

设 `C=500、S=126、X=300`：

| 版本 | 状态 | 是否进入备份 | 原因 |
|---|---|---:|---|
| seq=118，CSN=480，已提交 | 可见 | 是 | 在物理边界内，且在事务边界前 |
| seq=120，CSN=510，已提交 | 未来事务 | 否 | 虽然物理存在，但业务时刻尚不可见 |
| seq=122，已回滚 | 无效 | 否 | 事务未提交 |
| seq=127，CSN=490 | 物理边界外 | 不应出现 | fence 应确保 CSN 早于 500 的发布在取 S 前完成 |

`X=300`不是筛选每条数据的条件，而是保护“如何判断上述版本”的历史资料在备份结束前不被回收。

---

## 第 8 页：Catalog 和 DDL 信息到底为什么需要

### 不需要 Catalog 的场景

调用方已经明确给出：

```text
(CF, db_id, table_id)
```

此时引擎可直接计算范围并完成备份。即使整库扫描再按 ID 过滤也能筛出非空表数据，只是效率更低；当前实现使用精确 Range。

### 需要 Catalog 的场景

| 需求 | 只有 Key 中的 table_id 为什么不够 |
|---|---|
| 按表名选择 | RocksDB Key 不保存业务表名 |
| 选择一个逻辑表并自动展开 CUDesc/Delta | 引擎不知道逻辑对象与物理 Target 的关系 |
| 某个 CF 的 `ALL` | 扫描已有 Key 会漏掉当前为空但应记录的表 |
| Schema 校验 | 相同 table ID 不代表源、目标 Schema 一致 |
| 防止 DDL 并发 | 扫描期间表可能被删建、改结构或发生 ID 复用 |

### DDL guard 带来的流程变化

```text
原流程：给定 ID → 计算 Range → 扫描

生产流程：Catalog 解析 Target 和 Schema
       → 固定 catalog epoch / 阻止冲突 DDL
       → 扫描和发布
       → 发布前检查 epoch/guard 仍有效
```

本页结论：

> Catalog 不是显式 ID 备份的前置条件；它解决的是“用户选的业务对象究竟对应哪些物理 Target，以及整个备份期间这些对象有没有变”。

---

## 第 9 页：当前已经实现的恢复能力

### 当前恢复流程

```text
调用方保持目标 DB 离线
→ 读取 BACKUP_META，选择要恢复的 Target
→ 校验元数据、SST、CRC、Key、Range 和 CF 兼容性
→ 检查被选 CF 是否 pristine
→ 将非空 Target 的 SST 一次 multi-CF ingest
→ 全部为空时跳过 ingest
→ 返回恢复统计，由调用方核验后再决定后续操作
```

### 已经支持

- 从备份中只恢复部分 Target；
- 未选列族不需要传 handle，也不要求为空；
- metadata 或任一 SST 损坏时，在 ingest 前失败；
- 文件复制到 DB 私有目录后再次校验，避免预检后的源文件替换；
- 多个非空 CF 在正常路径中一次同组 ingest。

### 当前硬限制

- 只能恢复原 `db_id/table_id`，不支持 ID rewrite；
- 被选 CF 必须整体 pristine，不能把一个表恢复进已有数据的同一 CF；
- 目标 DB 必须离线，且不能有 live Snapshot；
- 恢复 delta 时 GDCT/runtime 必须是初始状态；
- CUID 不复用和恢复后的业务核验由上层保证；
- MANIFEST 提交结果不确定时，需要保持离线并 close/reopen 核验。

本页结论：

> RocksDB 级选定表备份和恢复已经实现，但恢复目标仍是“离线、空的被选 CF”，不是可直接在线覆盖生产表。

---

## 第 10 页：为什么还需要生产恢复组件

当前离线空目标场景，不依赖这些组件也能完成 RocksDB 细粒度恢复。增加它们是为了避免真实服务中的读写并发、CUID 冲突和宕机后状态不明。

| 待补组件/信息 | 解决的问题 | 带来的流程变化 |
|---|---|---|
| RestoreGate | 恢复期间业务读写、DDL、Snapshot 或后台操作看到半恢复状态 | 恢复前关 Gate，所有核验完成后才能开放 |
| CUID reservation | 恢复出的旧 CUID 被新业务再次分配 | ingest 前固化待保留集合，提交后持久保留 |
| commit marker | ingest 返回异常或进程崩溃后，不知道数据是否已进入 MANIFEST | 重启后根据提交证据判断是未安装还是已安装 |
| ready marker | 数据文件已安装不代表 GDCT/runtime 和业务检查已完成 | 只有写入 ready 后才能解除 Gate |
| reconciliation | 出现 commit 但没有 ready 时，不能盲目重做 ingest | 重启后继续 CUID、GDCT/runtime 和逻辑核验，直至收敛 |

建议的生产恢复流程：

```text
关闭目标服务或取得 RestoreGate
→ 校验目标身份、Schema 和恢复计划
→ 固化 CUID reservation 信息
→ 安装数据并记录 commit
→ 恢复/核验 GDCT、runtime 和 CUID 状态
→ 记录 ready
→ 开放服务
```

术语说明：

- `RestoreGate`、`commit/ready marker`是本项目为单 RocksDB 恢复抽象出的名称，不是照搬的 PingCAP 类名；
- PingCAP 的对应思想包括目标表进入 restore 模式、表 ID 映射和 checkpoint/恢复状态持久化；
- PingCAP 表级快照恢复不一定要求整个集群停机，但目标表在恢复期间会拒绝读写；官方仍建议使用空集群以减少冲突和资源影响。

---

## 第 11 页：实现进展与验证情况

### 进展看板

| 能力 | 状态 |
|---|---|
| 独立 CF/表选择、Key Range 和完整 Key 校验 | 已实现 |
| 请求时 Snapshot、共享 Context、三次 Revalidate | 执行层与接口已实现 |
| 专用 SST、`BACKUP_META v2`、CRC、目录发布 | 已实现 |
| 按 Target 选择的离线 pristine 恢复 | 已实现 |
| 真实 publication fence、CSN/xmin、GC pin | 待 GaussDB 上层接入 |
| Catalog 解析、Schema 对比、DDL guard | 待 Catalog 上层接入 |
| RestoreGate、CUID 保留、commit/ready/reconciliation | 待恢复协调层实现 |
| 限速、取消、任务持久化、对象存储、加密 | 后续产品化 |

### 当前专项测试

- `table_backup_test`：30/30 通过；
- `GDCTTxnTest.BackupReadViewPinsOneSnapshotForDefaultAndDelta`：1/1 通过。

已覆盖 Target 隔离、双 Key 布局、请求时快照、同请求共享 Snapshot、异常 Key、元数据/SST 损坏、部分恢复和非 pristine 拒绝等。

尚未覆盖真实延迟发布、GC 推进、DDL 并发、Catalog 集成，以及恢复中断后的重启收敛；这些是下一阶段验收重点。

---

## 第 12 页：下一步计划与本次会议需要确认的事项

### 建议实施顺序

1. **先补生产备份一致性**
   - 实现真实 GaussDB `TableBackupContextProvider`；
   - 明确 publication fence、`snapshot_csn`、`xmin/GC pin`的取得与释放；
   - 接入 Catalog target 解析和 DDL/Schema guard；
   - 补延迟发布、GC 推进、DDL 并发和长扫描测试。
2. **再补生产恢复闭环**
   - 首期仍建议限定原 ID、离线空目标；
   - 定义 RestoreGate、CUID reservation、commit/ready 和 reconciliation；
   - 通过子进程 kill/reopen 测试验证任何崩溃点都不会提前开放服务。
3. **最后产品化和扩展**
   - 任务状态、进度、限速、取消、空间水位和残留目录治理；
   - 对象存储、安全校验、ID rewrite、恢复到已有 CF 的可行性评估；
   - 增量备份和 PITR 另行设计。

### 本次组会需要确定

- 事务侧由谁提供请求级 publication fence、CSN、xmin 和 GC pin；
- Catalog 侧能否提供物理 Target、空表、Schema 指纹和 DDL guard；
- 首期生产恢复是否确认采用“原 ID、离线空实例/空 CF”；
- CUID/GDCT/runtime 的恢复顺序和责任方；
- 下一阶段联调接口、负责人和验收用例。

结束结论：

> 底层 `Target → Key Range → 请求级统一 Read View → 专用 SST → 选择恢复`主路径无需推倒重来。下一步是把真实上层一致性资源接到现有接口，并用并发和崩溃测试证明完整闭环。

## 参考材料

- [项目级备份与恢复设计章节](table_backup_restore_project_design_chapter.md)
- [单 RocksDB 指定表全量备份与恢复详细设计](table_range_backup_restore_design.md)
- [当前公开接口](../include/rocksdb/utilities/table_backup.h)
- [专项备份恢复测试](../utilities/table_backup/table_backup_test.cc)
- [GaussDB 双列族固定快照测试](../delta/gdct_txn_test.cc)
- [PingCAP BR 快照备份与恢复使用文档](https://docs.pingcap.com/tidb/stable/br-snapshot-guide/)
- [PingCAP BR 快照备份与恢复架构](https://docs.pingcap.com/tidb/stable/br-snapshot-architecture/)
- [PingCAP BR 断点恢复文档](https://docs.pingcap.com/tidb/stable/br-checkpoint-restore/)

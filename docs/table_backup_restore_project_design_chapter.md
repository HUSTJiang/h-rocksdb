# 7 指定表全量备份与恢复

> 当前实现更新：本轮已收口为 default/CUDesc-only，delta/index 不再备份恢复；下文保留此前双列族方案的历史讨论，不能作为现行 API 或已交付范围。现行流程、接口、上层职责和限制请以 [总体方案](table_backup_restore_overview.md) 为准。上层资料第 11.3 节物理版本导出暂不采用，仍为可见 KV 导出。

## 7.1 建设背景与方案定位

第6章解决的是源RocksDB内部按tableid缩小候选SST集合、降低恢复扫描成本的问题。本章进一步解决一个独立问题：如何在业务运行期间，将用户指定的若干张表在某一一致性时刻的完整数据导出为独立备份，并在目标RocksDB中按表选择恢复。

原生RocksDB BackupEngine以整个DB的live file集合为备份单位，适合整库物理备份，但不原生理解业务表。一个源SST也可能同时包含多个tableid；如果直接复制与目标范围相交的源SST，会把未选择表的数据一起带入备份。因此，本方案不复用源库当前的SST边界，而采用以下路径：

```text
表选择 → Key Range → 统一快照扫描 → 重新生成表专用SST
       → BACKUP_META索引 → 原子发布 → 按目标选择并批量恢复
```

方案借鉴业界“将表选择转换为Key Range、固定备份时刻、扫描生成新SST、通过元数据组织恢复”的基本思路，但本项目只有单机单RocksDB，不包含Region、Peer、Raft、PD和多副本调度。

| 备选方案 | 主要问题 | 结论 |
|---|---|---|
| RocksDB BackupEngine整库复制 | 无法按业务表选择和恢复 | 继续用于整库物理备份，不用于本功能 |
| 复制所有与表范围相交的源SST | 源SST可能混入其他表，恢复仍需过滤 | 不采用 |
| 扫描后用WriteBatch逐条恢复 | 恢复WAL、写放大和Compaction压力较高 | 不采用 |
| 统一快照扫描并重新生成专用SST | 备份端需要扫描和重写，但范围精确且恢复可批量导入 | 采用 |

本章所称“全量备份”，是指每个被选中物理目标在同一个请求快照时刻可见的全部用户数据。它既不要求备份整个数据库，也不要求默认同时备份default和delta两个列族。

## 7.2 设计目标与范围

备份和恢复的最小选择单位为：

```text
Target = (Column Family, db_id, table_id)
```

相同的`(db_id, table_id)`出现在不同列族时，是两个相互独立的Target；只有调用方明确同时选择时，两个Target才会进入同一次备份。

本方案支持以下选择方式：

1. 只备份default中的一张或多张CUDesc表。
2. 只备份delta中的一张或多张Delta表。
3. default和delta分别选择不同的表。
4. 显式选择相同数值table_id在两个列族中的数据。
5. 从一份备份中只恢复部分Target；空恢复选择表示恢复备份中记录的全部Target。
6. 目标态支持按列族选择`ALL`，由上层目录枚举该列族的全部表，包括当前为空的表。

对于每个Target，备份输出的是快照时刻普通业务读取能够看到的最终状态：

- 每个user key最多输出一次；
- Merge结果物化为最终value；
- 未提交、已回滚、快照不可见、已经删除或被GDCT屏蔽的数据不输出；
- 不输出point tombstone、range tombstone和历史版本；
- 不保存源RocksDB sequence、WAL、CSNLog或源MANIFEST。

因此，该方案是一种“逻辑读取、物理交付”的备份：读取口径是业务一致性快照，交付介质是可供RocksDB批量导入的外部SST。

当前阶段不包含以下能力：

- 增量备份、日志备份和时间点恢复；
- 在线覆盖已有数据的恢复；
- 自动转换不兼容的Key编码、Comparator或Schema；
- 恢复到新的db_id/table_id；
- 对象存储、加密和跨机器传输；
- 分布式副本、Raft和Region调度；
- 含命名列的wide-column entity导出；当前发现此类value时会失败关闭。

其中ID改写、对象存储和增量能力属于后续规划，并非永久排除。

## 7.3 表选择与Key Range计算

default中的CUDesc Key与delta Key具有相同的表前缀：

| 列族 | 业务对象 | Key结构 | 完整长度 |
|---|---|---|---:|
| default | CUDesc表 | `BE32(dbid) + BE32(tableid) + BE64(cuid)` | 16B |
| delta | Delta表 | `BE32(dbid) + BE32(tableid) + BE64(cuid) + BE32(offset) + BE64(udseq)` | 28B |

两种Key的前8B均为：

```text
P = BE32(dbid) || BE32(tableid)
```

因此，一张表在对应列族中的完整范围可以统一表示为：

```text
[P, PrefixSuccessor(P))
```

`PrefixSuccessor`从前缀末尾向前寻找第一个非`0xff`字节，将其加一并截断后续字节；若8B前缀全部为`0xff`，上界为正无穷。

该范围公式依赖大端编码在字典序下保持字段顺序。固定CUDesc/Delta入口只在目标CF使用BytewiseComparator兼容顺序时启用，否则直接拒绝；自定义default编码需要走底层resolved-range入口并由调用方提供完整范围和归属约束。

显式给定`(CF, db_id, table_id)`后，存储引擎可以直接计算这个范围，不依赖逻辑表与CUDesc/Delta物理表之间的catalog映射。catalog只在以下场景中必需：

- 用户按表名而不是数值ID选择；
- 一个逻辑对象需要自动展开为多个物理Target；
- 用户选择某列族的`ALL`；
- 需要取得权威Schema指纹或DDL版本。

`ALL`不能通过扫描现存Key反推，因为这种方式会遗漏当前没有任何KV的空表。正确做法是由上层目录在同一个catalog read guard下枚举完整表清单，再把结果转换为与显式模式相同的Target集合。

当前实现不发布“零Target备份”。如果某个`ALL`请求的权威catalog确实为空，需要在产品化阶段进一步定义是返回空库备份、无操作成功还是显式错误。

范围只负责确定扫描边界。扫描时还必须执行列族专属的完整Key校验：default必须符合16B CUDesc布局，delta必须符合28B Delta布局；长度、表前缀或完整结构不符时，整个备份失败，避免范围配置错误或异常Key被混入备份。

## 7.4 总体架构与职责边界

```mermaid
flowchart LR
    A["业务运行中<br/>提交备份请求"] --> B{"目标选择"}

    B -->|"当前可用"| C["显式物理Target<br/>(CF, db_id, table_id)"]
    B -.->|"需上层接入"| D["表名 / 逻辑表 / 每CF的ALL"]
    D -.-> E["权威Catalog展开<br/>含空表"]

    C --> F["请求协调与静态校验"]
    E -.-> F
    F --> G["Context Provider<br/>每个请求Acquire一次"]
    H["生产一致性能力<br/>publication fence / GC pin<br/>DDL与catalog guard"] -.-> G

    G --> I["请求专属Context<br/>统一Read View + Target清单"]
    I --> J["按Target范围扫描<br/>只访问被选CF和表"]
    J --> K["生成表专用外部SST"]
    K --> L["BACKUP_META v2<br/>原子发布目录"]
    L --> M["选择Target并恢复"]
    N["RestoreGate / CUID保留<br/>恢复状态标记"] -.-> M
```

图中实线主链的数据面已经具备；表名解析、真正的`ALL`、生产级GaussDB一致性Provider以及恢复维护门仍需项目上层接入。

| 层次/组件 | 主要职责 | 当前边界 |
|---|---|---|
| 业务与任务协调层 | 接收请求、生成backup_id、维护任务状态、限速、取消和运维审计 | 待产品化 |
| Table Catalog | 解析表名和逻辑对象、按CF枚举全部表、提供Schema指纹和DDL稳定性保护 | 显式数值Target不依赖；名称/ALL待接入 |
| Context Provider | 在请求到达后取得publication fence、事务快照、xmin/GC pin和catalog guard | 生命周期接口已实现；真实GaussDB Provider待接入 |
| 备份执行器 | 规范化范围、扫描可见数据、切分SST、计算统计与校验、提交元数据 | 已实现 |
| BACKUP_META | 索引快照、Target、Range、CF兼容信息、文件和校验信息 | v2已实现，兼容读取v1 |
| 恢复执行器 | 选择Target、执行文件校验和selected-CF pristine预检、构造一次multi-CF ingest并返回结果 | 离线最小版已实现 |
| RestoreGate | 阻止恢复期间的读写、DDL、snapshot、compaction和CUID分配，支持重启后继续阻断服务 | 待实现 |

上下层参数传递采用“逻辑请求”和“物理执行计划”分离的方式：

```text
BackupRequest
  backup_id
  scopes[]
    column_family = default | delta
    mode          = EXPLICIT | ALL
    tables[]      = (db_id, table_id)   # ALL时为空

ResolvedBackupPlan / RuntimeContext
  snapshot_sequence / snapshot_csn / xmin
  publication_fence_token / catalog_guard / gc_pin
  targets[]
    column_family / db_id / table_id
    key_codec_id / schema_fingerprint
    ranges[]
```

RocksDB层只执行已经解析的物理Target，不解释表名，不猜测逻辑表关系，也不自动补充另一个列族。

## 7.5 运行期一致性快照设计

备份请求可以在业务运行期间任意时刻到达。Provider对象可以随服务启动而常驻，但备份快照必须在收到本次请求后现场建立，不能在DB启动时预先创建，也不能在多个请求之间复用。

一次请求只建立一个一致性Context，所有被选中的表和列族共用：

```text
RocksDB snapshot sequence
+ 事务 snapshot CSN
+ xmin / GC保护水位
+ publication fence
+ DDL / catalog稳定性保护
```

```mermaid
sequenceDiagram
    autonumber
    participant U as 业务/调度端
    participant API as 运行期备份入口
    participant P as Context Provider
    participant C as 本请求的Runtime Context
    participant E as 备份执行器
    participant R as 源RocksDB
    participant FS as 备份目录

    Note over U,R: DB正常运行，Provider可以常驻，但此时没有本次备份快照
    U->>API: 任意业务时刻提交备份请求
    API->>API: 校验CF、表ID、backup_id和目录参数
    API->>E: Execute(request)
    E->>P: Acquire(request)，每个请求仅一次
    Note over P: 生产实现取得publication fence、<br/>快照、GC pin和DDL/catalog guard
    P->>R: 建立本请求的新快照
    P-->>E: 返回请求级Context
    E->>C: 取得统一Read View和Target清单

    Note over U,R: 普通DML可以继续；<br/>是否进入本次备份只由快照边界决定
    loop 每个被选Target和Range
        E->>R: 在同一Read View上扫描
        R-->>E: 返回快照可见的key/value
        E->>FS: 写入.inprogress目录中的专用SST
    end

    E->>C: Revalidate()
    E->>FS: fsync SST、目录并写BACKUP_META
    E->>C: 最终发布前再次Revalidate()
    E->>FS: rename为最终目录并fsync backup root
    E->>C: 结束作用域，RAII释放快照、pin和guard
    E-->>API: 返回备份结果
    API-->>U: 备份成功
```

仅取得一个CSN数值并不足以形成业务一致性备份。生产Provider还必须保证所有早于该备份时刻的data、CSNLog、事务发布信息和GDCT barrier都已经完整发布，并在备份期间阻止这些信息被GC；DDL或catalog视图也必须在Target解析和最终发布之间保持一致。

当前实现已经保证：静态参数校验通过后，每个运行期请求只调用一次`Acquire()`；所有Target复用同一个Context；最终目录发布前重新校验Context；Context生命周期覆盖SST生成、元数据写入、目录发布和backup-root fsync。普通RocksDB快照路径已具备，真实GaussDB publication fence、GC/xmin pin和DDL guard仍是下一阶段接入项。

## 7.6 备份执行流程

备份流程分为七个步骤：

1. **接收并校验请求**：校验CF scope、显式/ALL模式、重复Target、被选CF handle、backup_id和输出目录。
2. **取得请求级Context**：在请求到达后只Acquire一次统一读视图和稳定性资源。
3. **解析并规范化范围**：将每个Target转换为完整的半开区间`[begin, end)`，拒绝同CF跨表范围重叠。
4. **扫描可见数据**：所有范围使用同一快照，关闭cache填充，按范围顺序读取最终可见key/value。
5. **生成专用SST**：每个文件只属于一个`CF × table × range shard`，达到目标文件大小后在完整KV边界切分。
6. **生成并校验元数据**：记录快照、Target、Range、SST边界、文件大小、统计和CRC32C。
7. **原子发布**：在同一父目录下将`<backup_id>.inprogress`重命名为`<backup_id>`，并同步backup root。

每份SST只属于一个Target，这一约束带来三个直接效果：

- 未选择的表不会因为源SST混杂而进入备份；
- 从一份多表备份中恢复单表时不需要再次过滤SST内容；
- 每个文件都可以独立核对Target归属、Range、统计和校验值。

空表仍会在BACKUP_META中保留Target和Range，只是不生成数据SST。这样显式选择和`ALL`枚举都可以完整表达“备份时存在但没有数据”的表。

当前默认按Target顺序单线程扫描，优先保证事务Read View使用安全和结果可复现。后续并行化必须证明所有worker使用完全相同的RocksDB snapshot、CSN、xmin和catalog guard，不能为不同worker各自获取普通快照。

## 7.7 备份产物与元数据

备份目录按列族、表和Range分片组织：

```text
<backup_root>/<backup_id>/
├── BACKUP_META
└── data/
    ├── default/                         # 仅选择default时存在
    │   └── db-00000001-table-0000000a/
    │       └── range-00000000-part-00000000.sst
    └── delta/                           # 仅选择delta时存在
        └── db-00000001-table-00000014/
            └── range-00000000-part-00000000.sst
```

BACKUP_META使用带版本的二进制TLV格式，当前写出v2。v2按Target平铺记录，因此同一数值table_id在default和delta中可以分别拥有不同的Key codec、Schema指纹、Range和统计信息。

| 信息类别 | 主要内容 |
|---|---|
| 快照信息 | backup_id、snapshot sequence、snapshot CSN、xmin |
| Target信息 | column family、db_id、table_id、Key codec、Schema指纹 |
| Range信息 | begin、exclusive end、是否无穷上界 |
| CF兼容信息 | CF名称、Comparator、Merge Operator、Table Factory、timestamp size |
| 文件信息 | 相对路径、所属Target、Range/分片编号、最小/最大Key、文件大小 |
| 完整性信息 | KV数、Key/Value字节数、逻辑CRC32C、文件CRC32C |

当前`schema_fingerprint`用于记录和审计，恢复器尚未连接目标catalog进行独立Schema比对。CF兼容性检查覆盖CF名称、Comparator、timestamp size、Merge Operator和Table Factory，但还不是完整options/delta-options指纹；这两项都需要在生产目录与恢复协调层接入时补齐。

备份SST满足以下约束：

- 只包含普通value，不包含delete、merge operand和range tombstone；
- 记录使用sequence 0，避免恢复时引入缺失的CSNLog映射；
- 文件user properties记录backup_id、file_id、Target和格式版本；
- delta SST额外记录并校验对应CUID集合；
- 路径必须是实现生成的规范相对路径，禁止绝对路径和目录逃逸。

当前版本继续读取v1双列族元数据，并在内存中展开为两个独立Target。项目发布前还需保留一份由旧版本二进制真实生成的v1备份作为长期兼容测试样本。

## 7.8 备份提交与故障语义

```mermaid
stateDiagram-v2
    [*] --> 不存在
    不存在 --> 生成中: 创建backup_id.inprogress
    生成中 --> 生成中: 扫描并写SST/元数据
    生成中 --> 无效残留: 扫描、I/O、校验或Context失效
    生成中 --> 发布中: SST和元数据fsync后原子rename
    发布中 --> 已发布: backup-root fsync成功
    发布中 --> 结果不确定: backup-root fsync失败
    已发布 --> [*]
    无效残留 --> [*]: 运维清理后重新发起
    结果不确定 --> [*]: 人工核验后决定保留或清理
```

最终目录rename使备份在进程内原子可见，backup-root fsync完成后才达到可返回成功的持久提交状态。只有最终`<backup_id>/BACKUP_META`存在且校验通过时，备份才可用于恢复；任何`.inprogress`目录都不能用于恢复。

最终rename之前失败只会留下未发布的`.inprogress`产物。如果rename已经成功但backup-root fsync返回错误，最终目录可能已经可见，但掉电持久性和API结果不确定，必须进入人工reconciliation，不能自动当作成功或直接覆盖。系统也不能使用相同backup_id和一个新快照继续补写原任务，因为这会把两个备份时刻混合在同一份产物中。当前阶段由运维核验或清理残留后整任务重试；后续若支持断点续传，断点必须同时绑定backup_id、snapshot token和catalog epoch。

## 7.9 恢复流程与当前约束

```mermaid
flowchart TD
    A0["当前硬前置：调用方保证<br/>目标DB在恢复全程离线"] --> A["已发布备份目录"]
    A --> B["解析BACKUP_META<br/>选择恢复Target"]
    B --> C["只绑定被选CF<br/>未选CF可不传handle"]
    C --> D["校验CF兼容性、Target、Range、<br/>SST属性、Key、统计和CRC32C"]
    D --> E{"被选CF是否整体pristine？"}
    E -->|"否"| X["Fail Closed<br/>不执行ingest"]
    E -->|"是"| F{"是否至少存在一个数据SST？"}
    F -->|"有"| G["一次DB::IngestExternalFiles<br/>导入一个或多个被选CF"]
    F -->|"全为空"| H["跳过ingest"]
    G --> H
    H --> I["返回Target、文件和KV统计<br/>当前仍保持离线"]
    I --> J["当前：调用方核验后<br/>决定重新开放服务"]

    P1["生产RestoreGate<br/>替代人工离线门"] -.-> A0
    P2["生产CUID reservation<br/>在delta ingest前完成"] -.-> G
    P3["生产commit marker<br/>与数据安装绑定"] -.-> G
    G -.-> P4["生产reconciliation + ready<br/>完成后才允许开放服务"]
    P4 -.-> J
```

恢复按以下顺序执行：

1. 读取并校验BACKUP_META，选择需要恢复的`(CF, db_id, table_id)`。
2. 只检查本次实际选择的CF；未选择CF可以不提供handle，也不要求为空。
3. 校验源备份和目标CF的名称、Comparator、Merge Operator、Table Factory等兼容条件。
4. 对全部选中SST核对路径、大小、CRC32C、Target归属、Range、Key边界、Key codec、记录类型和逻辑统计。
5. 校验被选CF整体pristine；普通查询结果为空并不足以证明可安全恢复。
6. 将有数据的选中CF组成一次multi-CF ingest调用，保持正常成功路径中的同批安装。

当前恢复能力定位为：

```text
离线 + 原ID + 被选列族整体pristine
```

这里的“整体pristine”是指被选CF没有live SST、blob file和memtable数据，同时目标DB全局没有live snapshot；选择delta时还要求GDCT MANIFEST/runtime状态满足初始条件。当前不支持仅检查某个表Range为空后写入已有CF，也不支持覆盖目标中已有但备份中不存在的Key。

delta恢复还需要项目上层保证恢复CUID不会被后续分配器复用。由于当前GDCT/CUID作用域比单张表更宽，一次恢复使delta变为非pristine后，不能再通过第二次调用继续追加另一批delta表。

恢复调用期间必须由部署或维护流程保证目标DB离线。当前实现能够保证全部预检通过后才进入ingest，并在正常路径中通过一次multi-CF调用安装；但尚未提供RestoreGate、持久化commit/ready marker和启动reconciliation。若MANIFEST写入阶段出现提交结果不确定，必须保持实例离线、关闭重开并核验，不能直接重复导入。

一次multi-CF调用保证的是正常提交和MANIFEST恢复时的同组安装，不等同于在线读隔离；执行期间如果仍有业务读者，可能观察到列族切换过程中的混合状态。因此，RestoreGate或等价的离线维护门是生产恢复的正确性前提，而不是可选的性能优化。

## 7.10 正确性原则

方案以以下不变量作为评审和验收依据：

| 不变量 | 设计保证 |
|---|---|
| 选择隔离 | 引擎只处理请求中明确列出的Target，不自动补充另一CF |
| 范围完整 | 每个Target记录完整canonical Range，即使当前没有KV |
| 快照统一 | 一个请求中的所有CF、表和Range共用同一个请求级Context |
| Key归属 | 范围边界与CF专属完整Key校验同时生效 |
| 文件单一归属 | 一份SST只属于一个Target和一个Range分片 |
| 发布边界 | SST和BACKUP_META完成前只有`.inprogress`；rename使最终目录原子可见，backup-root fsync成功后才返回持久提交成功 |
| 恢复先验 | 选中SST全部校验、被选CF满足pristine后才执行ingest |
| 未选CF隔离 | 未选CF既不要求handle，也不参与兼容性和pristine检查 |
| 多CF安装 | 同一恢复请求的非空文件通过一次multi-CF ingest提交 |
| 失败关闭 | 参数、Range、Key、文件、状态或上下文异常均终止任务，不降级为猜测 |

需要特别区分“数据面已经实现”和“生产闭环已经完成”。当前备份数据面已经能够保证Target隔离、请求级快照生命周期、SST和元数据原子发布；但是GaussDB业务一致性仍依赖真实Provider提供publication fence、GC pin和DDL guard。当前恢复能够保证文件校验、selected-CF pristine预检和正常路径的批量安装，但还不能承诺任意崩溃点之后自动恢复为可服务状态。

生产恢复闭环需要增加内部恢复状态：将数据文件和commit marker放入同一个原子MANIFEST组，完成GDCT/CUID处理和逻辑复核后再写ready marker；DB启动时发现commit存在但ready不存在，必须保持服务阻断并继续同一operation的reconciliation。

## 7.11 性能、资源与安全设计

该方案需要扫描并重写所有选中数据，备份端CPU和顺序I/O成本高于直接复制源SST。换来的收益是范围精确、没有未选表泄漏、备份文件可独立选择，恢复时不需要再次过滤混杂SST。

当前数据面已经采用以下资源策略：

- 扫描设置`fill_cache=false`，避免备份顺序读污染业务Block Cache；
- 默认使用2MiB readahead和128MiB目标SST，可通过压测调整；
- value从Iterator流式写入SST，不在内存中累计整表；
- 当前优先采用单扫描线程，后续只在统一快照可证明的前提下按Target/Range并行。

产品化阶段还需补齐以下运行期控制：

- 接入RocksDB RateLimiter和I/O优先级，限制备份顺序读写对业务请求的影响；
- 在任务层增加并发配额、超时、取消和磁盘空间水位保护；
- 监控快照和GC pin持续时间；长快照可能增加历史版本保留和Compaction空间放大。

建议至少记录以下指标：

- 任务阶段耗时：Acquire、Resolve、Scan、Write、Checksum、Publish、Restore Verify、Ingest；
- 按CF和Target统计扫描KV数、逻辑字节数、SST数和输出字节数；
- snapshot sequence/CSN、快照保持时长、GC pin时长；
- checksum失败、Key归属失败、CF不兼容、目标非pristine和ingest冲突次数；
- readahead字节数、限速等待时间和备份目录剩余空间。

当前备份面向可信本地文件系统，CRC32C用于检测偶发损坏，不提供对抗恶意篡改的密码学完整性。对象存储或跨机器交付前，需要增加SHA-256或等价摘要、路径containment、安全打开和传输加密。日志只记录Target、Range摘要、文件ID和统计，不输出完整二进制Key或Value。

项目实施的主要风险如下：

| 风险 | 影响 | 控制措施 |
|---|---|---|
| publication fence实现不完整 | 可能漏掉备份时刻之前迟到发布的数据或GDCT状态 | 由事务层提供明确协议并进行延迟发布故障注入 |
| catalog枚举遗漏 | `ALL`产物结构合法但实际缺表，尤其可能遗漏空表 | 只接受权威catalog快照，不允许扫描Key猜测 |
| 长时间snapshot/xmin pin | 历史版本回收延迟、Compaction和磁盘空间放大 | 限速、超时、取消、空间水位和快照年龄告警 |
| 扫描重写成本 | 源盘读取、备份盘写入和CPU开销较高，当前无断点续传 | 产品化阶段接入单机并发配额、RateLimiter和容量预留 |
| 恢复CUID复用或提交结果不确定 | delta数据可能被错误隐藏、服务可能在未验收状态开放 | RestoreGate、CUID reservation、commit/ready marker和启动reconciliation |

## 7.12 当前进展与实施计划

| 能力 | 状态 | 说明 |
|---|---|---|
| CUDesc 16B与Delta 28B范围计算及Key归属校验 | 已实现 | 两者使用相同8B表前缀 |
| default-only、delta-only、混合表及显式同ID双CF选择 | 已实现 | 最小单位为`(CF, db_id, table_id)` |
| 请求到达后Acquire一次Context并共享快照 | 接口及测试已实现 | 真实GaussDB Provider待接入 |
| 表专用SST、统计、CRC32C、BACKUP_META v2和原子发布 | 已实现 | 当前为可信本地文件系统 |
| 按Target选择恢复，未选CF不参与检查 | 已实现 | 支持一个或多个被选CF |
| 离线、原ID、被选CF整体pristine的恢复 | 已实现 | 不支持覆盖和Range级写入已有CF |
| 真实publication fence、GC/xmin pin、DDL/catalog guard | 待接入 | 完成后形成生产备份一致性闭环 |
| 表名、逻辑表映射和每CF的ALL枚举 | 待catalog接入 | 必须包含空表 |
| RestoreGate、CUID持久保留、commit/ready marker | 待实现 | 生产恢复闭环 |
| 崩溃后自动判定与启动reconciliation | 待实现 | 当前提交结果不确定时需离线核验 |
| ID改写、对象存储、加密、并行扫描和任务运维 | 后续阶段 | 产品化与扩展能力 |

当前验证基线为专项备份恢复测试30项全部通过，另有1项GaussDB双列族固定快照测试通过。已覆盖CUDesc 16B Key、单列族备份恢复、两个列族选择不同表、相同ID双列族独立记录、部分Target恢复以及请求到达后即时取得快照等场景。

实施计划分为四个阶段：

1. **生产备份上下文**：接入真实GaussDB Context Provider，补齐publication fence、GC/xmin pin、DDL/catalog guard和长时间扫描测试。
2. **目录与恢复闭环**：接入表名、逻辑表映射和每CF的`ALL`，同时实现RestoreGate、CUID reservation、commit/ready marker及启动reconciliation。
3. **产品化**：增加任务持久化、进度、限速、取消、残留目录治理、对象存储、加密和source-to-target ID改写。
4. **扩展能力**：在统一快照可证明的前提下增加并行扫描；增量备份和PITR另行设计，不改变本章全量备份的快照语义。

## 7.13 验收标准

项目验收至少覆盖以下方面：

1. **功能正确性**：default-only、delta-only、两个CF选择不同表、相同ID双CF、多表、空表和备份内部分Target恢复均符合请求。
2. **选择隔离性**：未选择表的任何KV都不得出现在备份SST或恢复结果中。
3. **快照一致性**：快照之后提交的数据不进入本次备份；同一请求不能出现部分表来自另一个快照时刻。
4. **文件完整性**：元数据、文件大小、CRC32C、SST properties、Key边界、逻辑KV数和统计均可复核，任一损坏在ingest前失败。
5. **失败原子性**：最终rename前失败不得产生最终目录；rename后backup-root fsync失败必须报告“提交结果不确定”并进入人工reconciliation，不得自动判定成功或直接覆盖；任一恢复预检失败不得安装任何选中CF文件。
6. **运行期影响**：在约定负载下验证扫描吞吐、业务延迟、快照保持时长、空间放大和限速效果。
7. **生产恢复闭环**：RestoreGate和marker阶段交付后，通过真实kill/reopen测试证明多CF不存在单边可服务状态，commit-without-ready能够在启动时被识别并收敛。

本章描述项目级方案和交付边界；接口、元数据字段、故障窗口及测试矩阵的研发细节见[《单RocksDB指定表全量备份与恢复详细设计》](table_range_backup_restore_design.md)。

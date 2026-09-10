# Epoch 新写路径与 SST 生命周期 Compaction 重构设计

> 本文是一份全新、独立的重构设计，不是对旧 `write_path_optimization_design.md` 的
> 增量修补，也不是 `index-beta` 读路径或分区读架构的移植。
>
> 本设计只借鉴 `index-beta` 已经证明有效的两类工程原则：
>
> 1. 前台写入只承担 WAL、sequence、memtable 和必要的 key 变换；昂贵的
>    索引元数据更新在 flush/compaction worker 中按批次完成。
> 2. SST 的产生、搬迁、删除和索引 delta 使用同一份物理事实；一次事件只
>    扫描一次，不在提交阶段重新推断 owner 或重新物化 key 历史。
>
> Epoch 现有的 route、prestage window、Cuckoo 快速读、locator、MVCC 和
> SuperVersion 语义继续保留。重写的是写端和 SST 生命周期管理：它们必须
> 变成“物理事实驱动、批量 delta、窄 publication”的单一路径。
>
> **文档状态**：这是后续实现的唯一设计基线；当前提交只新增本文件，不把
> 未完成的半重构代码接入运行时。实现必须先完成阶段 A-E，再按第 16 节集中
> 编译、验证和性能测试。

## 1. 范围、目标与非目标

### 1.1 范围

本设计覆盖以下完整链路：

```text
WriteThread/WAL
  -> memtable
  -> flush worker
  -> prestage SST
  -> stage scatter/compaction
  -> bottom compaction
  -> VersionEdit + EpochSnapshot publication
  -> obsolete/pending-output 回收
```

它同时规定 Epoch 元数据如何从上述事实派生、如何持久化、如何崩溃恢复，
以及 stale compaction、flush 并发、资源不足和输出失败时如何处理。

### 1.2 目标

- 前台 point write 的额外工作接近一次 hash/物理 key 适配，不执行 Epoch
  Cuckoo mutation、locator 扫描、canonical walk 或 Manifest 写入。
- 一次 flush merge 同时产生 SST 和紧凑的 `EnterDescriptor`，不再为 route、
  partition、oracle、scatter 各复制完整 key/value。
- 一次物理搬迁只产生 `HandleRemap`；不把搬迁伪装成逻辑写。
- 一次 compaction 直接从 consumed file 的反向关系产生条件 `LogicalExit`
  和输出 `PhysicalRelocate`，不收集 `processed_user_keys` 后再反查历史。
- 所有大计算在 publication gate 外完成；gate 只做校验、COW 指针组合、
  VersionEdit、Manifest 线性化和 SuperVersion 安装。
- 新格式的恢复只折叠新事件；旧 writer、旧 Manifest 和旧运行时状态不兼容。

### 1.3 非目标

- 不移植 `index-beta` 的 hash-prefix reader、partition iterator、filter reader
  或 index CF 读架构。
- 不把 Epoch 的 route Cuckoo 改成 `index-beta` 的 filter/KSE 模型。Epoch
  reader 仍读取 route-local Cuckoo、locator、refcount、tombstone 和已有
  fallback 状态。
- 不在前台 WriteThread 中维护每个 key 的 owner 表。
- 不通过保留旧路径、shadow write、双写校验或运行时开关过渡。
- 不以牺牲 WAL、Version、MVCC、范围墓碑、compaction reservation 或
  SuperVersion 原子性换取吞吐。

## 2. 从 index-beta 借鉴的核心原则

`index-beta` 的高吞吐不是因为它没有元数据，而是因为元数据更新的边界
正确。它的普通 point write 只做物理 key 适配和原生 WriteThread；flush
期间一次顺序 merge 同时生成 SST 和 `HashFilterDelta`；compaction 已经知道
输入文件、输出 block 和 KSE，于是只生成 expected-source delete 和 output
upsert；最终一次 VersionEdit 发布文件和 delta。

Epoch 采用相同的边界，但不采用其读模型：

| `index-beta` 的快路径事实 | Epoch 的对应事实 |
|---|---|
| hash-prefixed memtable key | route/identity descriptor，在 flush merge 时一次产生 |
| 单次 partitioned flush | 单次 prestage/stage 输出，同时收集 EnterDescriptor |
| `HashFilterDelta` | `MetadataPatch` 中的 enter/remap/exit/COW delta |
| 输入文件、输出 block、KSE 已知 | consumed file、output file、handle reverse 关系已知 |
| partition filter COW | route owner/reverse/locator/Cuckoo COW chunk |
| VersionEdit 与 filter state 一次发布 | VersionEdit 与 EpochSnapshot 一次发布 |

因此“元数据很重”不是问题；问题是元数据是否重复扫描、是否在错误的
线程和错误的临界区执行、是否重复表达同一个 SST 事实。

### 2.1 为什么 index-beta 的元数据更重却更快

`index-beta` 并没有回避索引维护：每个 partition 都有自己的 Cuckoo，写入
时需要维护的元数据总量实际上高于当前 Epoch。它仍能在 fillrandom 中达到约
50 万 ops，关键在于以下四个边界，而不是 Cuckoo 的“轻量化”：

1. **写线程只追加事实**：point write 只完成 WAL、sequence、memtable 以及
   一次物理 key/hash 适配；不会在写线程上执行 Cuckoo relocation、跨 partition
   查询或 Manifest 更新。
2. **局部性与批量化**：partition Cuckoo、filter delta 和 block 元数据在同一
   flush/compaction 批次内顺序生成，单次扫描完成；COW 只复制被触碰的
   partition/chunk，未触碰部分通过共享指针复用。
3. **事实复用**：SST merge 已经知道输入 key、输出 block、文件号和 sequence
   边界，后台路径直接把这些事实编码为 upsert/delete delta，不再重新打开
   SST、反查历史或构造 processed-key 列表。
4. **提交很窄**：VersionEdit、delta 和 SuperVersion 在一个线性化点发布；锁
   内没有哈希表重建、全量扫描、字符串物化或等待后台 worker。

本设计只借鉴这四项工程原则。Epoch 仍然保留自己的 route-local Cuckoo、
locator、MVCC 和 fallback 读模型；不会移植 `index-beta` 的 partition reader、
filter 格式或查询架构。换句话说，目标是让“更重的元数据”变成后台一次性、
局部、可丢弃的批量成本，而不是把它从系统中删除。

当前实现 fillrandom 约 20 万 ops，而 `index-beta` 约 50 万 ops；这两个数字
只作为问题背景，不作为阶段 A-D 的调参依据。重构完成、正确性套件通过后，
才在 release 构建和空新 DB 上复测，并以接近 leveling、约 50 万 ops 为验收
目标。

## 3. 新架构总览

### 3.1 五个边界

1. **前台写入边界**：只保留 RocksDB 原生 WAL、sequence、WriteThread、
   memtable 可见顺序和必要的 route/hash 计算。
2. **事实生成边界**：flush/compaction worker 生成 immutable SST 事实和
   `MetadataPatch`，不修改 published state。
3. **物理生命周期边界**：输出文件完成前是 pending-output；完成后通过同一
   `VersionEdit` 进入 Version；旧输入只进入 RocksDB obsolete 流程。
4. **Epoch 逻辑边界**：只处理新 owner 进入、已有 owner 物理搬迁、owner
   条件退出三类事件。
5. **publication 边界**：只在单一线性化点同时发布 Version 和 EpochSnapshot。

### 3.2 单一事实流

一次事件的唯一事实源如下：

```text
SST builder / compaction output
  -> FileFact {file number, level, partition, range, sequence bounds}
  -> KeyFact {identity, source file, sequence/order}
  -> MetadataPatch
  -> VersionEdit + Epoch Manifest records
```

禁止下面的重复表达：

- SST builder 已经枚举过的 key 再交给 oracle 扫描；
- compaction 已经知道 consumed file 后再构造 processed key 列表；
- handle 已经存在时再次调用 LogicalEnter；
- scatter 输出已知时再以 per-key `ApplyFlush` 重建 Cuckoo；
- gate 内重新打开 SST、构造 live image 或遍历所有 route。

## 4. 前台写入路径

### 4.1 正常 point write

正常 `Put`、`Merge`、point `Delete` 的路径固定为：

```text
WriteBatch
  -> sequence 分配
  -> WAL durability
  -> memtable insert
  -> 返回
```

Epoch 不在此路径中：

- 不锁 publication gate；
- 不分配 handle；
- 不访问 owner/reverse/locator/Cuckoo writer state；
- 不追加 canonical owner history；
- 不向 Epoch Manifest 写记录。

route 计算若是 memtable 排序或 SST 分区所必需，可以在 key 进入 memtable
时计算一次并以紧凑形式携带；该值是物理布局提示，不是 published owner。

### 4.2 特殊写操作

`DeleteRange`、`SingleDelete`、merge conflict 检查和 transaction prepare
必须保持 RocksDB 原生语义。若某类操作需要在 hash/route 物理布局下做边界
重写，只能在专用 worker/context 中完成，且重写结果必须仍通过同一 WAL、
sequence 和 memtable 顺序；不能把全量 range 扫描塞入普通 point write 的
共享 gate。

### 4.3 前台复杂度上界

设 batch 中记录数为 `b`，前台 Epoch 额外工作上界为：

```text
O(b) 的必要 key 适配或 hash
```

不得出现：

```text
O(route_count * locator_size)
O(history_length)
O(live_key_count)
```

## 5. Writer-only 状态与读状态分离

### 5.1 Reader-visible 状态

读路径继续使用同一 pinned `EpochSnapshot` 中的：

- route 到 level/partition/prestage 文件 FIFO；
- route-local Cuckoo、dirty/trust 状态；
- handle locator 和 refcount；
- route tombstone watermark/log；
- 与 Version 匹配的 `FileMetaData`；
- record sequence 和 route generation。

不把 patch 队列、reservation token、owner reverse builder、processed key
列表或历史 sink 列表暴露给 reader。

### 5.2 Writer owner image

写端维护按 route 分片的 immutable COW 表：

```text
owner[route][KeyIdentity] -> {
  handle,
  file_number,
  generation
}

file_handles[route][file_number] -> sorted unique handles
```

实现要求：

- chunk/block 粒度 COW；一次 patch 只复制被修改 chunk；
- owner image 只保存当前 live owner，不保存 overwrite 历史；
- reverse table 是 compaction sink 的首选输入；
- key bytes 只在 SST builder 或 Manifest 编码确实需要时 materialize；
- 未修改 chunk 通过 immutable shared pointer 复用；
- writer state 不参与 reader probe 热路径。

### 5.3 Cuckoo 的职责

Cuckoo 仍是读加速索引，不是前台写入日志。它的更新通过批量 delta 完成：

- `LogicalEnter` 生成一次 insert/update；
- `PhysicalRelocate` 不改变 Cuckoo payload；
- `LogicalExit` 生成一次 expected-file delete；
- dirty bucket、collision 和 trust 状态只在 patch builder 中计算；
- 无法安全归属时整体降级为 `Untrusted`，不能在线扫描全 route 历史补救。

## 6. SST 生命周期模型

每个 SST 必须遵循明确状态机：

```text
Allocated
  -> Building
  -> PendingOutput
  -> VersionVisible
  -> ReservedByCompaction
  -> Consumed
  -> Obsolete
  -> DeletedByRocksDB
```

### 6.1 Allocated/Building

- file number 由 VersionSet 分配；
- 文件尚未进入 Version，reader 不可见；
- builder 可以生成 `FileFact` 和 key descriptors；
- 失败时删除 pending output，不改变 published Epoch state。

### 6.2 PendingOutput

- 输出已 close、checksum/大小/range 已固定；
- compaction reservation 和 flush context 仍保护其生命周期；
- 可在 gate 外构造完整 `MetadataPatch`；
- 不得提前把 locator 指向未发布文件。

### 6.3 VersionVisible

同一 `VersionEdit` 中完成：

- add 输出文件；
- delete 已消费输入；
- 添加对应 Epoch Manifest records。

只有 `LogAndApply` 成功后，Version 和 EpochSnapshot 才能一起发布。

### 6.4 Reserved/Consumed/Obsolete

- picker 负责 reservation，worker 不得消费 stale 输入；
- compaction 完成前输入文件仍受 reservation/旧 SuperVersion 保护；
- `PhysicalRelocate` 只修改 locator 文件号，不 unlink 文件；
- 输入文件的删除只能走 RocksDB obsolete/pending-output 回收；
- 旧 SuperVersion 无引用前不得物理删除。

状态转换必须由唯一的 owner 驱动，禁止 Epoch 自己删除文件：

| 转换 | 触发者 | 必须写入的事实 | 失败处理 |
|---|---|---|---|
| `Allocated -> Building` | VersionSet/file-number allocator | file number、reservation token | 释放编号并清理临时文件 |
| `Building -> PendingOutput` | flush/compaction worker | close 后的 `FileFact`、checksum、边界 | 删除 pending output，不产生 patch |
| `PendingOutput -> VersionVisible` | publication gate | VersionEdit add + 对应 patch | 整体 abort，输入仍保持 reserved |
| `VersionVisible -> ReservedByCompaction` | compaction picker | reservation 四元组 | 取消候选，不修改 Epoch |
| `ReservedByCompaction -> Consumed` | 成功的 VersionEdit | input delete、output add、relocate/exit | stale 时整批丢弃 |
| `Consumed -> Obsolete` | RocksDB Version/obsolete queue | obsolete file 标记 | 由 SuperVersion 引用计数延迟 |
| `Obsolete -> DeletedByRocksDB` | purge worker | 物理 unlink | 失败留在 obsolete 队列重试 |

Epoch 只能观察 `VersionVisible` 和 `Consumed` 两个已线性化状态；在此之前
只持有 pending-output 引用，在此之后只等待 RocksDB 的 obsolete 回收。

## 7. Flush：一次 merge、一次事实生成

### 7.1 Flush 输出

flush worker 对 oldest-first memtable 做一次 merge。这个 merge 同时完成：

1. 构建 prestage SST 或 stage 输出；
2. 生成紧凑 `EnterDescriptor`；
3. 生成范围墓碑/sequence 边界等原生 Version 事实；
4. 必要时生成 Cuckoo/filter delta 的输入事实。

```text
EnterDescriptor {
  route
  KeyIdentity identity
  source_file
  sequence
  ordinal
  key_ref // 只在最终 Manifest 或冲突校验需要时使用
}
```

同一 flush 内同一 identity 只保留 newest occurrence。value 不进入 Epoch
descriptor；value 只属于 SST builder。

### 7.2 prestage flush

新 prestage 文件是 transient，尚未进入 reader-visible window 时：

- 不为每个 key 重复做 route apply；
- patch 只保留一次 `LogicalEnter`，目标 file 是该 prestage SST；
- transient 文件如果在同一个批次被 scatter 消费，直接把 enter 目标改为
  stage 输出文件，不先发布再搬迁；
- prestage FIFO 的 oldest-prefix 校验在 patch commit 时完成。

### 7.3 flush worker 与 gate 的边界

gate 外：

- descriptor 按 route 分组、排序、去重；
- 基于 pinned base snapshot 构造 owner/reverse/Cuckoo COW delta；
- 读取输出文件属性和 sequence 边界；
- 预留 capacity token。

gate 内：

- 校验 base record/generation、oldest-prefix 和 file reservation；
- 组合已经构造好的 COW chunk；
- 构造 VersionEdit；
- `LogAndApply`；
- 原子安装新 SuperVersion。

## 8. Stage scatter：物理搬迁优先

### 8.1 已发布输入

对已经在 prestage/stage window 中发布的输入文件：

1. 从 `file_handles[input_file]` 取得 handle 列表；
2. 根据输出 partition/file 生成 `HandleRemap`；
3. 更新 reverse file key；
4. 保留 owner identity、handle、Cuckoo payload、generation 和 refcount。

不得执行：

- `ApplyFlush`；
- canonical history append；
- per-key ownership oracle；
- Cuckoo upsert；
- refcount 增减；
- processed key 列表物化。

### 8.2 transient 输入

transient slot 的 key 尚未有 reader-visible owner：

- 只执行一次 `LogicalEnter`；
- 目标 file 直接设为 scatter output；
- 不生成先 enter 到 transient、再 relocate 到 stage 的双事件。

### 8.3 一对多输出

如果一个 handle 的 key 被拆到多个输出文件：

- 不能任意选择一个目标文件；
- patch builder 必须按输出边界拆分 owner，或把该 route 标为
  `Untrusted` 并交给既有 fallback/rebase；
- 不得通过隐式重复 LogicalEnter 掩盖物理拆分。

## 9. Compaction：从 consumed file 生成 delta

### 9.1 Compaction worker 输入

compaction worker 已经拥有：

- reserved input files；
- output file(s)；
- output level/partition；
- output key range 和 sequence 边界；
- trivial move 或 merge 的物理结果。

这些事实足以构造 Epoch delta，不再向 `CompactionJob` 注册或收集
`processed_user_keys`。

### 9.2 非 bottom 输出

对仍在读加速层中的输出：

```text
consumed file -> file_handles -> HandleRemap(handle, output_file)
```

这是纯 `PhysicalRelocate`：不改变 owner key identity、Cuckoo payload、
refcount 或 logical generation 语义。

### 9.3 进入 bottom

对真正离开读加速层的 owner：

```text
(handle, identity, expected_file=input_file) -> LogicalExit
```

提交时只在 owner 当前 file 仍等于 expected file 时删除。若 flush 已把同一
identity 写到新文件，expected-file 校验失败，旧 compaction 不得删除新 owner。

### 9.4 输出同时包含新版本

同一批次中如果 compaction 输出包含新 flush 版本：

1. 先在 patch 逻辑上应用新 `LogicalEnter`；
2. 再按 expected-file 过滤旧 `LogicalExit`；
3. 对仍在读加速层的部分只产生最终 `PhysicalRelocate`；
4. 不允许旧 sink 结果覆盖新 owner。

### 9.5 trivial move

trivial move 与普通 merge 使用完全相同的规则：输入文件已知，直接查
`file_handles` 生成 remap 或 exit；不能因为没有 merge iterator 就退回
route-wide scan。

## 10. MetadataPatch

所有 flush/scatter/compaction worker 输出同一种不可变 patch：

```text
MetadataPatch {
  base_record_seq
  base_route_generation[route]

  file_add
  file_remove
  prestage_fifo_delta

  logical_enter[]       // 新 owner，一次 key 一次
  physical_relocate[]   // handle -> output file
  logical_exit[]        // expected-file 条件删除

  owner_chunk_delta[]
  file_reverse_chunk_delta[]
  locator_chunk_delta[]
  refcount_delta[]
  cuckoo_delta[]
  trust_dirty_delta[]
  tombstone_delta[]

  capacity_reservation
  manifest_records
}
```

### 10.1 Patch 构造规则

- 只读取 pinned immutable base snapshot 和已完成的 SST 事实；
- 不修改 published state；
- 不在构造阶段调用 `VersionSet::LogAndApply`；
- 不打开历史 consumed SST；
- 不扫描全 route locator；
- 不把同一 key 先 materialize 成多个完整 `std::string` 副本；
- base generation 不匹配时整个 patch 丢弃并释放 reservation，禁止部分提交。

### 10.2 Patch 合并

同一 publication batch 内按固定顺序合并：

```text
new LogicalEnter
  -> expected-file LogicalExit
  -> PhysicalRelocate
  -> file/reverse/locator/refcount/Cuckoo chunk merge
```

实际实现可以把物理 chunk 合并优化为一次构造，但语义顺序必须保持，确保
flush 覆盖 compaction 时不会丢新 owner。

### 10.3 建议的实现接口

实现时把事实生成和提交做成两个无共享可变状态的接口，避免旧 writer 的
隐式副作用：

```cpp
Status BuildFlushPatch(const FlushInput& input,
                       const EpochSnapshot& base,
                       FlushResult* result);          // worker only

Status BuildCompactionPatch(const CompactionResult& result,
                            const EpochSnapshot& base,
                            MetadataPatch* patch);     // worker only

Status CommitMetadataPatch(const MetadataPatch& patch,
                           VersionEdit* edit,
                           PublicationResult* out);   // publication gate only
```

`Build*` 只能读取 immutable `base` 和已经 close 的输出文件；不得修改
`EpochSnapshot`、`Version` 或全局 owner。`CommitMetadataPatch` 不得打开 SST
或调用 iterator，只能验证 generation/reservation、合并预构造的 COW chunk、
填充 `VersionEdit` 并完成一次 `LogAndApply`。任何校验失败都返回 `Aborted`
并丢弃整份 patch，不能留下部分 owner、locator 或 reverse 更新。

patch 的内存归属也必须明确：descriptor 的 key/identity 在 patch 内拥有，
提交成功后随新 snapshot 转移；提交失败或 stale 时一次性释放。禁止把
`Slice` 指向可复用的 merge buffer，也禁止把同一 key 复制到 route-insert、
oracle、sink 和 Manifest 四个临时容器。

## 11. 最小 publication gate

gate 内固定执行：

1. 校验 `base_record_seq`、route generation、prestage oldest-prefix；
2. 校验 Version file reservation 和输出文件已 close；
3. 校验所有 expected-file 条件；
4. 组合 owner/reverse/locator/refcount/Cuckoo COW chunks；
5. 编码已经准备好的 Manifest records；
6. 在一个 `VersionEdit` 中 add/delete 文件；
7. 调用唯一的 `VersionSet::LogAndApply`；
8. 成功后原子发布 Version + EpochSnapshot + capacity transition；
9. 失败则不发布 Epoch state，释放 patch 资源并让 worker 重算。

gate 内禁止：

- 读取 SST 或创建 iterator；
- 运行 canonical/oracle walk；
- 扫描全 route 或全 locator；
- 重建 scatter 输出；
- 分配新的 handle；
- 等待 compaction worker；
- 为旧路径生成兼容记录。

## 12. Manifest 与恢复

新数据库使用新的 Manifest format version，旧格式直接拒绝打开并要求删除
后重建。记录只表达恢复所需的最小事件：

- file add/remove、prestage FIFO 变化和 Version 关联；
- `LogicalEnter` allocation + owner delta；
- `PhysicalRelocate` handle remap；
- `LogicalExit` expected-file delete/retire；
- tombstone/route generation/trust/capacity delta；
- 周期性的 OwnerSnapshot/HandleSnapshot 压缩点。

恢复顺序：

1. 先恢复 Version 文件图和文件生命周期状态；
2. 按 record sequence 折叠 owner/reverse/locator/refcount；
3. 校验每个 live locator 都指向最终 Version 中的 live file；
4. 一次性构建 route Cuckoo reader state；
5. 在同一 SuperVersion publication 中安装 Version 和 EpochSnapshot。

generation、CRC、handle allocation 或 expected-file 链断裂时，不猜测 owner；
该 route 降级为 `Untrusted`，由 fallback/rebase 修复。恢复不能扫描已经
从 Version 删除的历史 SST 来“推断”当前状态。

## 13. 并发、reservation 与失败处理

### 13.1 worker 并发

- worker 只读取 pinned base，写私有 patch；
- 不持 DB mutex、publication gate 或 capacity coordinator 锁执行大计算；
- 同一路由 patch 按 generation 串行提交；不同 route 可并行构建；
- Manifest 提交顺序固定，保证 replay determinism。

### 13.2 stale patch

以下任一条件不满足，patch 整体 stale：

- base record sequence；
- route generation；
- prestage oldest prefix；
- compaction input reservation；
- output file 尚未被其他 publication 消费；
- expected-file 条件。

stale patch 只能丢弃并释放 pending output/reservation，不能部分应用。

### 13.3 capacity

capacity 使用三阶段协议：

```text
reserve (patch 开始前/构建时)
commit (与 VersionEdit 同一 publication)
abort (stale、失败或输出丢弃)
```

容量不足不允许在 gate 内同步重建全表；route 进入 Untrusted，后台容量
monitor 在独立 patch 中 rebase。

## 14. 正确性不变量

- 一个 reader 使用的 SuperVersion 同时固定 Version 和 EpochSnapshot。
- 每个 live identity 至多一个 owner；每个 live handle 指向一个当前 SST。
- `file_handles` 与 owner/locator/refcount 在同一 publication 中一致。
- Cuckoo payload 指向 live handle；物理搬迁不改变 payload。
- `LogicalExit` 必须带 expected-file；失败的条件删除不能删除新 owner。
- zero-ref handle 不得成为读路径终点；retire 只在同一 patch 中完成。
- point delete、snapshot、merge、single delete、range tombstone 和 sequence
  语义仍由 RocksDB 原生 Version/SST iterator 决定。
- VersionEdit add/delete 是原子事实；旧 SST 只能由 obsolete-file 流程回收。
- Manifest replay 与最后一次成功 publication 等价；失败 patch 不可见。
- route mapping、prestage FIFO、trust/fallback 规则不因优化扩大风险范围。

## 15. 复杂度与性能假设

设本次 patch 的新/覆盖 owner 数为 `n`，搬迁 handle 数为 `m`，真正退出
owner 数为 `d`，修改 COW chunk 数为 `c`：

```text
BuildFlushPatch       O(n)
BuildScatterPatch     O(m + output_bytes)
BuildCompactionPatch  O(m + d)
CommitPatch           O(c + manifest_bytes + VersionEdit_files)
```

不允许出现以下结构性回归：

```text
O(route_count * locator_size)
O(history_length)
O(consumed_sst_count * live_key_count)
同一 key 两次 LogicalEnter
物理搬迁触发 per-key ApplyFlush
```

性能目标不是让 Cuckoo 元数据消失，而是让其成本像 `index-beta` 一样被
批量摊平：一次 flush/compaction 处理一次 key stream，一次 delta，一次
publication。正确性测试全部通过后，才允许在 release 构建、空新数据库上
进行写性能测试；在此之前禁止任何性能测试或以性能结果指导局部修补。

## 16. 实现阶段与验收门槛

### 16.0 验证纪律（强制）

这是一次整体替换，不采用“改一点、测一点”的推进方式。阶段 A-D 期间只做
代码阅读、静态检查、接口审计和必要的格式化，不启动 correctness suite、
db_bench 或任何性能基准；也不以局部 benchmark 结果决定架构。只有阶段 E
的全部实现合并后，才进行一次集中 release/debug 编译和完整正确性验证；
正确性全部通过后，才允许进入阶段 F 的 release 写性能测试。

### 阶段 A：边界与数据结构

- 定义 `FileFact`、`EnterDescriptor`、`MetadataPatch`；
- 实现 owner/reverse/locator/refcount 的 COW chunk；
- 删除 writer-only 状态进入 reader probe 的接口；
- 设计新的 Manifest version 和拒绝旧格式的 open 检查。

门槛：只完成接口、序列化和静态审查；不接入线上 publication，也不运行
正确性或性能测试。

### 阶段 B：flush 与 prestage

- flush merge 一次生成 SST 和 EnterDescriptor；
- transient slot 直接合并到最终 stage target；
- 删除在线 canonical/oracle owner 推断；
- flush patch 在 gate 外构造，gate 只提交。

门槛：完成实现和代码审计；不运行测试，等待阶段 E 的集中验证。

### 阶段 C：stage scatter

- 已发布输入只生成 PhysicalRelocate；
- transient 输入只生成一次 LogicalEnter；
- 一对多输出无法安全拆分时明确 Untrusted/fallback；
- 统一 prestage FIFO 和 Version add/delete。

门槛：完成实现和代码审计；不运行测试，等待阶段 E 的集中验证。

### 阶段 D：bottom compaction 与 SST 回收

- compaction 从 `file_handles` 生成 exit/remap；
- 删除 `processed_user_keys` 在线依赖；
- expected-file 条件删除覆盖 racing flush；
- pending-output、reservation、obsolete-file 生命周期全部走 RocksDB 原生
  流程。

门槛：完成实现和代码审计；不运行测试，等待阶段 E 的集中验证。

### 阶段 E：统一 publication/recovery

- flush/scatter/compaction 使用同一种 MetadataPatch commit；
- SuperVersion 同时发布 Version 和 EpochSnapshot；
- 新 Manifest 从空 DB 恢复 owner/reverse/locator/Cuckoo；
- 删除旧 writer、旧记录解析、旧 fallback 分支。

门槛：先完成代码搜索，确认不存在旧在线路径；然后只进行一次集中编译，
运行完整 correctness suite（flush、WAL、MVCC、snapshot、range tombstone、
scatter、trivial move、bottom compaction、崩溃恢复、stale patch、故障注入）。
任一失败先回到实现阶段修复，修复完成后重新集中编译和整套正确性测试，
不进行中间性能测试。

### 阶段 F：性能验证

只有阶段 A-E 全部完成、完整正确性测试通过后：

1. 删除旧 DB、旧 build artifacts 和旧 benchmark 输出；
2. release 编译；
3. 使用固定 fillrandom workload，对比 leveling baseline；
4. 目标是接近 leveling，并达到约 50 万 ops/s；
5. 性能结果只用于验证整体架构，不用于恢复旧路径或增加旁路。

## 17. 完成判定

只有以下条件全部满足，才能声称重构完成：

- 前台 point write 不进入 Epoch publication gate；
- flush 一次 merge 同时产生 SST 和 descriptor；
- transient slot 不产生两次 LogicalEnter；
- 已发布 SST 搬迁只产生 handle remap；
- compaction 只从 consumed file reverse 关系产生 exit/remap；
- gate 内无 SST 读取、全量扫描、oracle/canonical walk 或 scatter 重建；
- owner/reverse/locator/refcount/Cuckoo 与 Version 在同一 publication 一致；
- 新 Manifest 可在空新 DB 上恢复，旧格式直接拒绝；
- WAL、MVCC、范围墓碑、snapshot、compaction reservation 和 obsolete-file
  语义逐项通过正确性测试；
- release fillrandom 在 leveling 附近并达到约 50 万 ops/s。

任何“保留旧路径作为回退”“增加第二套 writer”“性能测试通过但仍有旧
online oracle/sink 扫描”的实现，都不满足本设计。

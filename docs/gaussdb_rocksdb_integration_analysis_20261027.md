# GaussDB PostgreSQL 层与 RocksDB：Delta、Index、CUDesc 协同分析

分析日期：2026-10-27。源码范围：`/home/cky/gaussdb-read-reference`。本报告与源码指纹清单写入 `/home/cky/h-rocksdb/docs`；参考目录保持只读。

## 1. 核心结论与证据范围

这套实现把 PostgreSQL 衍生的 GaussDB 事务、列存访问方法和定制 RocksDB 接在一起。GaussDB 负责关系语义、bucket 路由、XID/CSN、快照、唯一性冲突等待、列存 CU 生成及恢复调度；RocksDB 提供有序 KV、定制事务接口、迭代器、memtable/SST、compaction 和元数据持久化。二者通过事务接口、可见性回调、XLOG 回调以及 checkpoint 接口双向协作。

源码能够直接确认以下事实：

1. **同一个 bucket 对应一个 DB，DB 内有 Index、Delta、CUDesc 三类业务 CF，另外创建 default CF。** 关系通过 key 前缀隔离，未按每张表创建一个 DB。见 [KVDBManager::GetDBID](/home/cky/gaussdb-read-reference/access/kvstore/kv_dbmgr.cpp:49)、[GetColumnFamilies](/home/cky/gaussdb-read-reference/access/kvstore/kv_dbmgr.cpp:97)、[KVStore::OpenDBNormal](/home/cky/gaussdb-read-reference/access/kvstore/kv_store.cpp:482)。
2. **同一 GaussDB 顶层事务在同一个 DB 上复用一个 RocksDB Transaction。** Index、Delta、CUDesc 的 handle 最终按 `dbID` 查找顶层事务表。因此三类 CF 的事务操作可以进入同一个下层事务对象；跨 bucket 则有多个对象，由 GaussDB 组织提交。见 [InitAndGetTransaction](/home/cky/gaussdb-read-reference/access/kvstore/kv_handle.cpp:141)。
3. **SQL 可见性带有 GaussDB 语义。** 读请求传入 `snapshot_csn`、`xmin`，写事务以 GaussDB XID 命名，提交调用 `CommitWithCsn`；配置指定 `GAUSSDB` write policy 并安装多种回调。见 [事务配置](/home/cky/gaussdb-read-reference/access/rocksdb/dbmgr/kv_conf_manager.cpp:205)、[TxnGet](/home/cky/gaussdb-read-reference/access/kvstore/kv_store.cpp:735)、[CommitKVWithCsn](/home/cky/gaussdb-read-reference/access/kvstore/kv_xact.cpp:185)。
4. **Delta merge 是 GaussDB 的行增量转列存过程。** 它扫描某个 CU 的增量记录，生成列存 CU/CUDesc，再事务性删除已消费的 Delta key。RocksDB compaction 则整理 SST，两者有不同入口。见 [HtapMergeOneInsertCU](/home/cky/gaussdb-read-reference/access/cstore/cstore_htap_buffer_automerge.cpp:394)。
5. **CUDesc 有两套需要分别理解的路径。** CLSM 的 `KV_CUDESC` 是 bucket DB 的事务 CF；`CUDescKVCache` 是另一套支持写端、读端、checkpoint 导出和历史快照的元数据系统。统一扫描入口显式区分 CLSM、heap 与 KVCache。见 [CUDescKVScan](/home/cky/gaussdb-read-reference/access/cstore/cudesckv/cstore_cudesc_scan.cpp:17)。
6. **开启 `kv_enable_xlog` 时，RocksDB WAL 和 MANIFEST 通过回调写入 GaussDB XLOG。** checkpoint、恢复和日志回收因此存在上下层契约。见 [配置回调](/home/cky/gaussdb-read-reference/access/rocksdb/dbmgr/kv_conf_manager.cpp:196)、[XLogExternalInsert](/home/cky/gaussdb-read-reference/access/clsm/clsmxlog.cpp:523)。

这些是静态代码结论。本轮没有构建或启动 GaussDB，也没有运行 SQL、访问外部服务或请求真实存储。附件不是完整可构建源码树；它能证明调用与控制流，不能单独证明运行时全部分支的正确性或某次故障的根因。下层定制接口的内部实现不在本报告的取证范围内。

## 2. 参考文件如何对应，哪些内容缺失

参考目录共 440 个文件。完整路径、行数、字节数与 SHA-256 保存在 [源码指纹清单](gaussdb_rocksdb_integration_sources_20261027.json)。目录树指纹为：

```text
dea8a5619ed4f1f31734c04e944f72ab3345fc5d6649548bb39f0d4b647332bb
```

树指纹算法见 JSON 的 `method`。报告以 `access/` 下拆分后的源文件为主要引用。对以下七组文件逐一用 Python 文本读取、规范化换行并去除文件首尾空白比较，内容均相同：

| 根目录附件 | 对应源码 | 阅读时的含义 |
| --- | --- | --- |
| `clsm.cpp.txt` | `access/clsm/clsm.cpp` | CLSM 索引访问方法 |
| `cstore_am_lsm.cpp.txt` | `access/clsm/clsmdelta.cpp` | 实际内容是 Delta 写入/扫描，不是当前同名 `access/cstore/cstore_am_lsm.cpp` |
| `cstore_htap_am.cpp.txt` | `access/cstore/cstore_htap_buffer_automerge.cpp` | 实际内容是 automerge，不是当前同名 `access/cstore/cstore_htap_am.cpp` |
| `kv_handle.cpp.txt` | `access/kvstore/kv_handle.cpp` | 关系操作、事务对象与 DB 的连接层 |
| `kv_store.cpp.txt` | `access/kvstore/kv_store.cpp` | DB 开关、事务读写与 checkpoint |
| `kv_store_mgr.cpp.txt` | `access/kvstore/kv_store_mgr.cpp` | KVStore 集合管理 |
| `kvpack.cpp.txt` | `access/rocksdb/kvpack/kvpack.cpp` | 编码和范围构造 |

附件包含大量 `.cpp`，但缺少若干被引用的头文件、SQL 执行器入口以及下层 RocksDB 实现。因此本文不臆定 `GlobalCUId2BucketId` 的位布局、`IndexMetaBinpacker` 的完整字节定义、`KVType` 枚举值、所有默认参数、定制事务的内部锁序，也不根据文件名判断附件版本的新旧。

## 3. 总体分层与存储布局

```mermaid
flowchart TD
  P["GaussDB PostgreSQL 层：SQL、关系、快照、事务"]
  C["CStore / HTAP：Delta 记录、CU、CUDesc、merge"]
  I["CLSM 索引访问方法"]
  H["KVHandle / KVStoreScan"]
  M["KVStoreManager → KVStore → KVDBManager"]
  D["bucket DB：TransactionDB，GAUSSDB policy"]
  F["default CF + Index CF + Delta CF + CUDesc CF"]
  X["GaussDB XLOG / 事务状态 / oldest xmin"]
  U["CU 数据文件与缓存"]
  P --> C
  P --> I
  C --> H
  I --> H
  H --> M --> D --> F
  C --> U
  D <-->|"事务状态与 XLOG 回调"| X
  P --> X
```

### 3.1 路由层次

关系具有 vgroup/bucket 信息。`KVHandle::Init` 用 vgroup 与 tablespace 找到 KVStore，`GetDBInfo(bucketId)` 选择 bucket DB。`KVDBManager::GetDBID` 返回：

```text
dbID = vgroup_cf_start + bucketID
dbPath = startOption.path / dbID
```

写入使用明确 bucket；扫描可以传入 `-1`，展开到多个本地 bucket。扩缩容/重分布时，`KvStoreType` 和关系的 node count 用于选择源组或目标组的 DB 集合。见 [KVHandle 初始化](/home/cky/gaussdb-read-reference/access/kvstore/kv_handle.cpp:24)、[GetDBInfos](/home/cky/gaussdb-read-reference/access/kvstore/kv_dbmgr.cpp:162)、[GetKvStoreType](/home/cky/gaussdb-read-reference/access/kvstore/kv_dbmgr.cpp:17)。

### 3.2 CF 分工

| 数据 | 逻辑内容 | 路由与 key | value |
| --- | --- | --- | --- |
| Index | SQL 索引项 | 从行 TID 的 CUID 选择 bucket；索引关系元信息前缀 + 索引列编码 | 首部为 `SizeOfItemPointerData64` 大小的 TID，后接可选恢复信息 |
| Delta | INSERT/UPDATE/DELETE 等行操作记录 | Delta 关系元信息前缀 + CUID + offset + eventseq | 序列化操作元组，含操作类型、数据/TOAST 引用等 |
| CUDesc | 列存 CU 的描述记录，包括虚拟列删除信息 | CUDesc 关系元信息前缀 + colid + CUID | 序列化 CUDesc 元组 |
| CU 数据文件 | 已形成的压缩列数据/rowgroup | 由 CStore 的文件和空间管理负责 | 列数据本体；与 RocksDB 内的描述记录相互关联 |

前三行是 CLSM 事务路径。CUDescKVCache 的 key/value 格式另见第 10 节。元信息前缀在当前调用中区分数据库/关系；缺失的头文件使本报告不展开其精确字节布局。

`GetColumnFamilies` 对 Index CF 显式安装 `KVPack::KeyComparator`，并给不同业务 CF 设置各自 `cf_paths`。没有证据支持“每张表/每个 SQL 索引独立 CF”的解释；这些对象由 key 前缀区分。见 [CF 构造](/home/cky/gaussdb-read-reference/access/kvstore/kv_dbmgr.cpp:97)、[关系范围编码](/home/cky/gaussdb-read-reference/access/rocksdb/kvpack/kvpack.cpp:317)。

## 4. Index：SQL 索引如何落到 RocksDB

### 4.1 插入和删除

插入链路：

```text
index AM 调用 clsminsert
  → IndexBinpacker::PackWithRestore
  → LSMInsertCommon
  → 从 ht_ctid 中的 CUID 计算 bucket
  → KVIndex / KVHandle
  → TxnPutIfUnique 或 TxnPut
  → KVStore::TxnPut
  → Transaction::PutUnlock
  → 按 needFlush 决定是否 FlushWriteBufferToDB
```

`PackWithRestore` 同时生成排序 key 与恢复数据。value 首部填入 TID，因此 Index 找到的是行位置，读取行值仍需进入 CStore/Delta；index-only 路径可用 key 和恢复数据重建索引元组。见 [LSMInsertCommon](/home/cky/gaussdb-read-reference/access/clsm/clsm.cpp:38)、[clsminsert](/home/cky/gaussdb-read-reference/access/clsm/clsm.cpp:300)、[PackWithRestore](/home/cky/gaussdb-read-reference/access/rocksdb/kvpack/kvpack.cpp:576)。

`clsmdelete` 编码索引 key、从旧 TID 选择 bucket，调用 `TxnDelete`。`LSMExecDeleteIndex` 比较更新前后的编码 key，只有 key 改变时才删除旧索引项。不能把这一个辅助函数扩展解释为所有 UPDATE 都不维护索引；完整行为还由上层 UPDATE/UPSERT 分支决定。见 [clsmdelete](/home/cky/gaussdb-read-reference/access/clsm/clsm.cpp:274)、[LSMExecDeleteIndex](/home/cky/gaussdb-read-reference/access/clsm/clsm.cpp:406)。

### 4.2 唯一性检查包含 PostgreSQL 事务等待

`TxnPutIfUnique` 并非一个普通 `Get` 后直接 `Put`：

1. 对关系和 key 的哈希选择 `LockForPK` 的 GaussDB LWLock，并以排他模式持有。
2. 在 `[key, upperkey)` 范围创建 `GetAllVersionsForDelta` 迭代器，向当前事务注册；这里虽然 API 名称含 Delta，实际传入的是当前操作的 CF。
3. 查看 `VersionEntry` 的 xmin/xmax 类型，分辨活索引项和其他事务正在插入/删除的项。
4. 如果需要等待某个 XID，释放 PK 锁，调用 `XactLockTableWait(xwait)`，然后重新检查。
5. 没有冲突才写入，并显式要求将事务缓冲写入 DB，之后释放 PK 锁。

见 [TxnPutIfUnique](/home/cky/gaussdb-read-reference/access/kvstore/kv_handle.cpp:300)、[CheckUniqueKey](/home/cky/gaussdb-read-reference/access/kvstore/kv_handle.cpp:272)。这证明部分索引写入等待来自上层事务协调；仅凭 SQL 长时间未返回无法判断它是否正在等待 SST flush。该代码只检查迭代器当前第一项，是否足以覆盖所有版本情形依赖定制迭代器输出契约，附件未给出完整实现。

此外，名为 `KVStore::TxnGetForUpdate` 的实现当前调用的是 `Transaction::Get`，并返回是否已有索引值。不能根据函数名假定它自动取得 RocksDB 悲观行锁。见 [实现](/home/cky/gaussdb-read-reference/access/kvstore/kv_store.cpp:781)。

### 4.3 扫描

`clsmbeginscan/rescan/gettuple/endscan` 实现 PostgreSQL 索引 AM 生命周期。`clsmutils.cpp` 复用部分 B-tree 扫描键处理能力，把条件划分成点查、前缀扫描和范围扫描；它不走 PostgreSQL B-tree 页树来读取 CLSM 数据。

```text
clsm_gettuple_internal
  → 计算可裁剪的 bucket 或选择全部 bucket
  → clsm_prepare_scan_quals
  → KVStoreScan::InitPointQuery / InitTxnScan
  → Transaction::Get / GetIterator
  → 返回 key/value，执行剩余 filter keys
  → value 首部写入 scan->xs_ctup.t_self
  → 可选重建 scan->xs_itup
  → CStore 按 TID 读取 CU 或 Delta，并叠加更新/删除信息
```

见 [扫描类型与条件编码](/home/cky/gaussdb-read-reference/access/clsm/clsmutils.cpp:933)、[索引取元组](/home/cky/gaussdb-read-reference/access/clsm/clsmutils.cpp:995)、[按 TID 读取 Delta](/home/cky/gaussdb-read-reference/access/cstore/cstore_htap_am.cpp:499)、[CStore Delta 回填](/home/cky/gaussdb-read-reference/access/cstore/cstore_am.cpp:2925)。

跨 bucket 扫描为多个 DB 创建迭代器，由 `MultiDBCursor` 管理。是否裁剪到单 bucket 与查询是否覆盖分布键有关。见 [游标构造与 ReadOptions](/home/cky/gaussdb-read-reference/access/kvstore/kv_cursor_impl.cpp:27)。

### 4.4 比较器保留 PostgreSQL 类型与排序规则

索引编码包含类型 tag、NULL/方向以及范围 successor 等信息；`KeyComparator` 支持 bytewise 区段与 RAW 字符串区段。字符比较可能进入 GaussDB 的编码、collation、`bpchar` 尾空格或大小写不敏感语义。其入口还调用 `InitKVStoreThreadContext`。

因此，任意只按原始字节建立的索引加速结构，都需要证明其相等和顺序语义与实际比较器一致。本文仅指出这个接口契约，不评价附件之外的具体加速实现。见 [KeyComparator::Compare](/home/cky/gaussdb-read-reference/access/rocksdb/kvpack/kvcomparator.cpp:60)、[字符比较](/home/cky/gaussdb-read-reference/access/rocksdb/kvpack/kvcomparator.cpp:153)。

## 5. Delta：保存的是行操作历史

### 5.1 INSERT 的单行和批量路径

`HtapInsert::InsertTuple` 先序列化行、取得逻辑 CU 空间，再构造 `UDTupleInfoData`；CLSM 分支进入 `InsertOprToHstoreOpt4LSM`，随后维护索引。TID 使用 CUID 和 `rowOffset + 1`，Delta 内部 offset 采用对应的零起始位置。

```text
HtapInsert::InsertTuple
  → HtapGetNextCU 分配 cuid / rowOffset
  → InsertOprToHstoreOpt4LSM
      → BuildHstoreTuple4LSM
      → DeltaBinpacker::Pack(cuid, offset, eventseq)
      → ClsmCommon::SerializeSingleRow
      → KVDelta::TxnPut
  → InsertIndex
      → CLSM 索引 AM
```

见 [单行 INSERT](/home/cky/gaussdb-read-reference/access/cstore/cstore_htap_am.cpp:1488)、[Delta 元组构造](/home/cky/gaussdb-read-reference/access/clsm/clsmdelta.cpp:38)。这些调用有前后顺序，但它们仍由同一个上层事务管理；先进入 DB 并不表示先独立提交。

批量写走 `InsertBatch4Opt → InsertMultiOprToHstoreOpt4LSM`。后者在循环中写多个 Delta key，仅最后一条把 `needFlush` 传为 true；Index 在外层维护。见 [批量构造](/home/cky/gaussdb-read-reference/access/cstore/cstore_htap_am.cpp:1633)、[多记录写入](/home/cky/gaussdb-read-reference/access/clsm/clsmdelta.cpp:121)、[HTAP 批量写入及索引入口](/home/cky/gaussdb-read-reference/access/cstore/cstore_insert_delta.cpp:404)。附件未包含完整 COPY 执行器，所以这里确认的是 COPY/INSERT 可以调用的批量存储路径，没有假定每一种 COPY 模式都经过同一分支。

入库也有直接生成 CU 的路径。`InitDeltaInfo` 根据 HTAP、`isMergeDelta`、batch mode 等条件决定是否创建 `HtapInsert`；`BatchInsertForVecBatch` 等入口可以先积累批量数据，再写 CU。不能将“启用 LSM”解释为“所有完整行数据都会永久或必然先写入 Delta CF”。见 [插入方式选择](/home/cky/gaussdb-read-reference/access/cstore/cstore_insert_delta.cpp:39)、[批量列存入口](/home/cky/gaussdb-read-reference/access/cstore/cstore_insert_func.cpp:285)。

### 5.2 操作、TOAST、XID 与 eventseq

Delta 记录包含 `oprType`、CUID、offset、eventseq、value、可选列集合与 TOAST 信息。大值可以转为外部 Delta TOAST 引用；引用中记录偏移、大小、XID。`ClsmCommon` 的序列化对 Delta/CUDesc 所走的类型分支写入当前事务 XID，再写列数以及各列的二进制表示。

见 [BuildHstoreTuple4LSM](/home/cky/gaussdb-read-reference/access/clsm/clsmdelta.cpp:38)、[ClsmCommon 序列化](/home/cky/gaussdb-read-reference/access/clsm/clsmcommon.cpp:29)、[反序列化](/home/cky/gaussdb-read-reference/access/clsm/clsmcommon.cpp:117)。

**eventseq 是上层行操作序号，不是 RocksDB sequence number，也不是事务 commit CSN。** 同一个行位置可以有多个操作记录，扫描器需要按操作和可见性还原行。INSERT 构造中出现的 `1` 不代表所有操作序号恒为 1；UPDATE/DELETE 与其他分支有自己的构造逻辑。

SQL 删除可以先增加一个删除操作记录；Delta merge 清理这些记录时再调用 RocksDB 的 `TxnDelete`。这两类“删除”的对象和语义不同。

### 5.3 普通扫描、脏扫描、全版本扫描

`DeltaScanBegin` 根据关系是否启用 CLSM、扫描目标和 snapshot 选择 heap/index 或 RocksDB 路径。RocksDB 侧支持全表、bucket、CU、点位置以及范围读取。

| 场景 | 下层入口 | 上层仍需完成的工作 |
| --- | --- | --- |
| MVCC 查询 | `KVStoreScan → Transaction::GetIterator` | 反序列化并按操作还原行，叠加删除/更新 |
| dirty/conflict/merge 检查 | `GetAllVersionsForDelta` | 读取 `VersionEntry`，检查 GaussDB XID/CSN 状态，决定 xwait |
| 全版本维护扫描 | `GetAllVersionDeltaData` | 枚举版本并解释序列化记录 |

见 [各类扫描入口](/home/cky/gaussdb-read-reference/access/clsm/clsmdelta.cpp:691)、[普通扫描返回](/home/cky/gaussdb-read-reference/access/clsm/clsmdelta.cpp:541)、[dirty 可见性](/home/cky/gaussdb-read-reference/access/clsm/clsmdelta.cpp:586)、[GetAllVersionDeltaData](/home/cky/gaussdb-read-reference/access/kvstore/kv_delta.cpp:35)。

dirty 路径会结合序列化 value 的 xmin、版本条目的 xmax 以及 PostgreSQL 事务状态判断并返回 `xwait`。不能把 AllVersionsIterator 理解成“已经按 SQL snapshot 过滤好的普通用户迭代器”。

## 6. CUDesc：把逻辑行位置连接到列存 CU

CUDesc 描述列数据所在的 CU：构造代码包含 CU 标识、列标识、CU pointer、文件标识、大小等信息；虚拟列描述还承载删除 bitmap、行数或其他行级控制信息。具体字段随列存版本变化。

CLSM 下的写路径：

```text
CStoreInsert::ProcessCUDesc
  → CStore::SaveCUDesc / UpdateCUDesc...
  → InsertVCUCudesc（CLSM 分支）
  → ClsmCudescInsert
  → CudescBinpacker(colid, cuid)
  → ClsmCommon 序列化
  → KVCudesc::TxnPutIfUnique 或 TxnPut
  → 同一 bucket DB 的 KV_CUDESC CF
```

见 [ProcessCUDesc](/home/cky/gaussdb-read-reference/access/cstore/cstore_insert.cpp:816)、[SaveCUDesc](/home/cky/gaussdb-read-reference/access/cstore/cstore_am.cpp:5262)、[InsertVCUCudesc](/home/cky/gaussdb-read-reference/access/cstore/cstore_am.cpp:4733)、[ClsmCudescInsert](/home/cky/gaussdb-read-reference/access/clsm/clsmcudesc.cpp:10)。

普通非 CLSM 分支仍可把 CUDesc 写入 PostgreSQL heap 并维护对应索引。`SaveCUDesc` 还存在 CStore V3 的 `InsertCUDescToKV` 分支，因此特定配置下事务存储和 KVCache 分发可能同时参与；不能把两套 CUDesc 路径简单理解成全局二选一。

CLSM 读取由 `ClsmCudescGet` 或范围扫描完成，后者通过 `KVStoreScan` 传入 snapshot。统一的 `CUDescKVScan` 在 `m_isClsm` 时使用 CLSM 编码和反序列化器，否则选择 heap 或 CUDescKVCache。见 [CUDesc 点查/范围查](/home/cky/gaussdb-read-reference/access/clsm/clsmcudesc.cpp:70)、[统一扫描初始化](/home/cky/gaussdb-read-reference/access/cstore/cudesckv/cstore_cudesc_scan.cpp:69)。

**Index → TID → CUDesc/Delta → CU 文件/行值** 是理解读取路径的关键。Index CF 保存的通常是位置；Delta 提供尚未并入列存的数据与覆盖操作；CUDesc 提供已形成 CU 的描述及删除信息。上层查询把这些数据按相同事务语义组合起来。

源码里可直接看到这个选择：`CStoreTidScanGetCUDesc` 尝试读取指定 CUID 的描述；找不到时把 `m_lastTidScanInDelta` 置为 true，转向 Delta；找到时读取 CUDesc 的删除/更新信息并访问 CU。合并前后索引仍可指向相同逻辑位置，由读路径识别当前 snapshot 下的数据表示。其跨层持久化正确性还需要 CU 文件和事务协议共同保证。见 [按 TID 选择 CU/Delta](/home/cky/gaussdb-read-reference/access/cstore/cstore_am_opt.cpp:695)。

## 7. Delta merge：增量行如何变成列存 CU

### 7.1 插入增量合并

`HtapMergeOneInsertCU` 的控制流如下：

1. 通过 HStore 关系锁与正在写该关系的 DML 协调，再尝试取得指定 CU 的 merge 锁。
2. 对该 CUID 执行 dirty 扫描，构造 `BulkloadRows`、删除 bitmap 和需要清理的 TID/eventseq 列表。
3. 若仍存在进行中的插入/更新，跳过该 CU，把它重新放入待合并集合。
4. 否则调用 `HtapMergeInsertBulkload → BatchExplicitInsert`，按指定 CUID 生成列存 CU 及 CUDesc。
5. 调用 `HtapMergeCleanCU`，逐条对本次已消费的 `(cuid, offset, eventseq)` 执行 `KVDelta::TxnDelete`。
6. 更新 recent-insert/delete-CU 等上层状态并释放 merge 锁；事务结束仍经过 GaussDB 的提交/回滚接口。

见 [merge 主流程](/home/cky/gaussdb-read-reference/access/cstore/cstore_htap_buffer_automerge.cpp:394)、[dirty merge 扫描](/home/cky/gaussdb-read-reference/access/cstore/cstore_htap_buffer_automerge.cpp:561)、[显式 CUID 写入](/home/cky/gaussdb-read-reference/access/cstore/cstore_insert_func.cpp:171)、[Delta 清理](/home/cky/gaussdb-read-reference/access/cstore/cstore_htap_buffer_automerge.cpp:624)。

merge 扫描通过保留 offset 空洞和删除掩码维持逻辑行位置，不能随意把存活行重排后仍使用旧 TID。`BatchExplicitInsert` 只有特定异步排序标志打开时额外插入索引；普通指定 CUID 的合并不等于重建所有索引。见 [SaveDeleteHole 等调用](/home/cky/gaussdb-read-reference/access/cstore/cstore_htap_am_opt.cpp:1026)、[BatchExplicitInsert 的索引分支](/home/cky/gaussdb-read-reference/access/cstore/cstore_insert_func.cpp:214)。

### 7.2 更新/删除增量合并

`HtapMergeOneUpdateCU` 扫描已死亡/更新的 CU 操作，汇集删除 offset；轻量列更新由 `HtapLightUpdateMerge` 整理。已消费的 Delta 记录通过 `TxnDelete` 清理，删除信息通过 `CStoreDelete::UpdateVCBitmap` 合入虚拟列描述，并更新 CUDesc 缓存状态。见 [更新/删除 merge](/home/cky/gaussdb-read-reference/access/cstore/cstore_htap_buffer_automerge.cpp:507)。

所以 Delta merge 本身可能同时产生 CU 文件写入、CUDesc CF 写入、Delta CF 删除；这些工作与前台 Index/Delta 写入并行执行。三类 CF 的操作在同一个 bucket DB 与上层事务框架内产生联系。这里描述的是共享范围和调用顺序，未据此断言任何具体锁等待或死锁。

### 7.3 与 RocksDB compaction 的分工

| 工作 | 调度者 | 输入输出 | 是否理解 SQL 行操作 |
| --- | --- | --- | --- |
| Delta merge | GaussDB HTAP/autovacuum/显式 merge | Delta 操作 → CU 文件、CUDesc、Delta 删除 | 是 |
| RocksDB memtable flush | 下层 DB | memtable → SST 与元数据发布 | 具体定制编码处理需看下层实现 |
| RocksDB compaction | 下层后台任务或上层 CompactRange | SST → 新 SST，整理版本/删除项 | 上层通过配置/事务扩展给出相关契约 |
| KVStore checkpoint | PostgreSQL checkpointer 与 KV worker | 对 bucket DB 的三类业务 CF 调用定制 checkpoint | 连接 GaussDB redo 点与下层恢复状态 |

`hstore_light_merge/full_merge` 与 `LSMCompactRelation/TxnCompactionRange` 在附件中具有独立入口。见 [merge 命令](/home/cky/gaussdb-read-reference/access/cstore/cstore_htap_buffer_fullmerge.cpp:107)、[LSMCompactRelation](/home/cky/gaussdb-read-reference/access/clsm/clsm.cpp:820)、[TxnCompactionRange](/home/cky/gaussdb-read-reference/access/kvstore/kv_store.cpp:1190)。

## 8. 事务与可见性：GaussDB 如何约束下层

### 8.1 四种标识不可互换

| 标识 | 作用 | 源码中的连接位置 |
| --- | --- | --- |
| PostgreSQL/GaussDB XID | 事务身份与进行中/提交/回滚状态 | 写事务 `SetName(GetTopTransactionId())`，value 的 xmin，冲突等待 |
| commit CSN / snapshot CSN | 提交顺序与 SQL snapshot 可见性 | `CommitWithCsn`、`ReadOptions.snapshot_csn` |
| RocksDB sequence number | 下层 DB 写入/快照序列 | `SetSnapshot`；KVCache checkpoint 中记录最新 sequence |
| GaussDB XLOG LSN | redo 与日志持久化位置 | XLOG 回调的 `log_number`、checkpoint redo 边界 |

还有 Delta 的 eventseq，只负责行操作的顺序/标识。KVCache 的某些字段名为 `lsn`，实际赋值来自 `GetLatestSequenceNumber`；必须按赋值来源理解，不能仅凭名称当成 PostgreSQL XLOG LSN。见 [KVCache CheckpointMeta 构造](/home/cky/gaussdb-read-reference/access/rocksdb/cudesc_kvcache_impl.cpp:1347)。

### 8.2 开始、首次访问和语句边界

`AtStart_KVStore` 在启用 LSM 的 DN 上初始化 KV 事务状态。第一次访问某 DB 时创建 RocksDB Transaction；只读访问先标为 read-only，首次写入时用顶层 XID 命名并标为写事务。`KVStore::BeginTransaction` 调用 `SetSnapshot` 和 `DisableIndexing`。

对使用事务级 snapshot 的隔离级别，创建时通过 `SetCsnForValidation` 传递 snapshot CSN。读请求另外设置 SQL snapshot 的 CSN/xmin。见 [开始](/home/cky/gaussdb-read-reference/access/kvstore/kv_xact.cpp:135)、[事务查找/创建](/home/cky/gaussdb-read-reference/access/kvstore/kv_handle.cpp:141)、[下层事务构造](/home/cky/gaussdb-read-reference/access/kvstore/kv_store.cpp:637)。

PostgreSQL `CommandCounterIncrement` 在需要推进命令号时调用 `TxnResetSnapshotSeq`，对已有 KV 事务先 `FlushWriteBufferToDB` 再 `SetSnapshot`。这是上下层对“同一事务内后续命令如何看到前序写入”的同步点，精确读取规则仍由下层 GAUSSDB 事务实现决定。见 [命令边界](/home/cky/gaussdb-read-reference/access/transam/xact.cpp:758)、[snapshot 重置](/home/cky/gaussdb-read-reference/access/kvstore/kv_handle.cpp:202)。

stream 并行读取也有专门处理：启动前对写事务缓冲执行 flush，随后创建基于原事务的 `BeginReadOnlyDerivedTransaction`，供派生读事务使用。见 [stream 准备](/home/cky/gaussdb-read-reference/access/kvstore/kv_xact.cpp:432)、[派生事务](/home/cky/gaussdb-read-reference/access/kvstore/kv_store.cpp:1325)。

### 8.3 prepare、commit、abort

```mermaid
sequenceDiagram
  participant G as GaussDB 事务层
  participant K as KV 事务适配层
  participant R as 各 bucket TransactionDB
  participant X as GaussDB XLOG / 事务状态
  G->>K: AtStart_KVStore
  G->>K: Index / Delta / CUDesc 操作
  K->>R: 按 dbID 复用 Transaction，Put/Delete
  G->>K: AtPrepare_KVStore
  K->>R: 对写事务 Prepare()
  G->>X: 组织提交结果和 commit CSN
  G->>K: AtEOXact_KVStore(commitCsn)
  K->>R: 对事务调用 CommitWithCsn(commitCsn)
  K->>X: 按调用参数执行 XLogFlush
  K->>K: 清理事务对象与映射
```

`AtPrepare_KVStore` 持有共享 `BarrierLock` 协调备份 barrier，对写事务调用 `Prepare`；全只读事务有独立状态分支。`AtEOXact_KVStore` 遍历事务表，统一传入上层 commit CSN，必要时 flush XLOG。`CommitKVWithCsn` 失败会有限重试，最终 PANIC，以防上下层提交状态继续分离。见 [prepare](/home/cky/gaussdb-read-reference/access/kvstore/kv_xact.cpp:344)、[commit](/home/cky/gaussdb-read-reference/access/kvstore/kv_xact.cpp:185)。

示意图把提交协调概括为一条链；具体 GaussDB 提交路径存在分支。源码中普通事务、单独提交路径和显式 prepared transaction 都有各自排序，不能据此认为“所有路径一定先 lower commit 再发布 PostgreSQL 状态”：

- `xact.cpp::DoTxnCommitOnGTM` 在 DN 的 GTM 提交前调用 KV prepare。
- `xact_internal.cpp` 可在 `ProcArrayEndTransaction` 后调用 `AtEOXact_KVStore`；另一分支在更新 CSNLOG 后调用。
- `twophase.cpp::RecordPreparedTransactionOutcome` 在记录 prepared commit 并移除 ProcArray 条目后提交 KV；prepared abort 则先执行 KV abort。

见 [GTM 前 prepare](/home/cky/gaussdb-read-reference/access/transam/xact.cpp:893)、[普通提交清理位置](/home/cky/gaussdb-read-reference/access/transam/xact_internal.cpp:1518)、[另一提交路径](/home/cky/gaussdb-read-reference/access/transam/xact_internal.cpp:1735)、[prepared 结果处理](/home/cky/gaussdb-read-reference/access/transam/twophase.cpp:1958)。这些排序要求下层通过 prepare 状态、CSN 和同步回调处理状态传播窗口；附件中的调用不能替代对下层协议的正确性验证。

abort 通过 `RollbackKVStoreTxn` 对相应下层事务执行 `Rollback` 并清理；尚待显式 COMMIT/ROLLBACK PREPARED 的事务有特殊处理。子事务映射为下层 savepoint：开始 `SetSavePoint`，子事务提交 `PopSavePoint`，失败 `RollbackToSavePoint`，并未为每个子事务重建一组独立 bucket DB。见 [abort](/home/cky/gaussdb-read-reference/access/kvstore/kv_xact.cpp:266)、[子事务](/home/cky/gaussdb-read-reference/access/kvstore/kv_xact.cpp:39)、[savepoint 创建](/home/cky/gaussdb-read-reference/access/kvstore/kv_store_mgr.cpp:936)。

### 8.4 可见性、同步和中断回调

| 配置接口 | GaussDB 实现 | 提供的信息/动作 |
| --- | --- | --- |
| `get_oldest_xid_callback` | `GetOldestXmin4Lsm` | 读取 `recentGlobalXmin`，作为保留旧事务/版本的边界输入 |
| `get_dws_csn_callback` | `GetDwsCsnCallBack` | 查询 GaussDB 事务提交序号 |
| `dws_sync_xid_callback` | `SyncXidCallBack` | `SyncLocalXidWait`，等待事务状态同步 |
| `transaction_sync_timeout_callback` | `SetKvstoreTransactionSyncTimeout` | 记录同步超时，之后由上层检查并报告 ERROR |
| `interrupt_callback` | `CheckForInterruptsCallback` | 处理信号并报告取消/退出请求 |

见 [回调注册](/home/cky/gaussdb-read-reference/access/rocksdb/dbmgr/kv_conf_manager.cpp:221)、[CSN/同步回调](/home/cky/gaussdb-read-reference/access/transam/xact.cpp:3589)、[超时与中断接口](/home/cky/gaussdb-read-reference/access/clsm/clsm.cpp:872)。

从这些回调可知，下层执行查询时可能回到 PostgreSQL 的事务状态设施。GaussDB 的 CSNLOG 与 RocksDB 自身定制事务元数据的关系、缓存或落盘策略，需要下层源码才能确认，不能只因两处名称相似就视为同一个模块。

## 9. WAL、MANIFEST、checkpoint 与恢复

### 9.1 XLOG 连接

参考默认配置的 `kv_enable_xlog=true`。配置解析在启用时设置 `write_wal_to_xlog`、`write_manifest_to_xlog` 和 `write_to_xlog_func`。每个 DB 同时获得 `xlog_db_id` 与 `xlog_bucket_id`。

回调链：

```text
RocksDB 调用 write_to_xlog_func
  → XLogExternalInsertFromRocksDB
      → 为调用线程初始化 GaussDB 上下文与 XLOG 访问
      → XLogExternalInsert
          → 注册 db_id、bucket_id、log_data
          → XLogInsert(RM_CLSM_ID, log_data_type)
          → log_number = ProcLastRecPtr
          → 若 flush=true：XLogFlush(end_lsn)
          → 在满足代码条件时 SyncRepWaitForLSN
      → 将 GaussDB 异常转换为 rocksdb::IOStatus
```

见 [回调实现](/home/cky/gaussdb-read-reference/access/clsm/clsmxlog.cpp:523)。这里只分析本地代码里的日志与复制等待调用，未执行任何外部请求。该连接说明 RocksDB 的日志持久化可能受 GaussDB XLOG 进度约束；附件不能证明所有 WAL/MANIFEST 都走完全相同的同步模式，具体取决于下层调用参数。

### 9.2 PostgreSQL checkpoint 调度 bucket DB

```text
CreateCheckPoint / restartpoint
  → CheckPointGutsKV
  → CheckPointKVStoreIfNeeded(checkPointRedo)
  → KVStoreManager::Checkpoint
  → KVStore::Checkpoint
  → 一个或多个 KV checkpoint worker
  → SingleDBCheckpoint
  → TransactionDB::Checkpoint(&redo, {Index, Delta, CUDesc}, RecoveryInProgress())
```

见 [PG checkpoint 对接](/home/cky/gaussdb-read-reference/access/transam/xlog_interface/xlog_interface_checkpoint.cpp:92)、[KV 调度入口](/home/cky/gaussdb-read-reference/access/kvstore/kv_defs.cpp:437)、[bucket 调度](/home/cky/gaussdb-read-reference/access/kvstore/kv_store.cpp:1508)、[三 CF checkpoint](/home/cky/gaussdb-read-reference/access/kvstore/kv_checkpointer.cpp:136)。

一个 KVStore 的 checkpoint 由 `m_ckptMutex` 串行化，内部可并行处理多个 bucket；secondary DB 跳过 checkpoint。shutdown 分支传 `UINT64_MAX`，之后暂停 LSM 后台工作，避免 shutdown checkpoint 完成后继续产生背景 XLOG。恢复第一遍的 checkpoint 则改走 XlogApplyer 路径。

这不是 `rocksdb::Checkpoint::CreateCheckpoint` 复制数据库目录的普通备份调用；源码明确使用了定制 `TransactionDB::Checkpoint`。其内部是否逐 CF flush、如何保留 prepare 状态以及如何安装版本，参考附件没有完整实现，本文不进一步假定。

### 9.3 两遍恢复

`clsmxlog.cpp` 明确组织两遍恢复：

1. **第一遍**：GaussDB startup/redo 路径解析 CLSM XLOG，通过 `KVStoreManager::ApplyXlog` 按 DB/bucket 取得或启动 `XlogApplyer`，调用下层 `ApplyXlog`；记录是否存在需要第二遍重放的 WAL。
2. **第二遍**：`LSMSecondPassRecoveryIfNeeded` 启动 KVStore 恢复线程，暂时关闭自动 compaction，再扫描 XLOG。RocksDB WAL 数据进入每个 DB 的 recovery stream；事务记录与删除文件记录分别处理。
3. 对某 DB，各非 default CF 的 manifest log-number 信息取最小值作为跳过旧记录的参考边界；stream 有容量和等待控制。结束时发送 terminate 并等待恢复线程完成。

见 [第一遍分发](/home/cky/gaussdb-read-reference/access/clsm/clsmxlog.cpp:208)、[XlogApplyer 入口](/home/cky/gaussdb-read-reference/access/kvstore/kv_store_mgr.cpp:656)、[stream 恢复](/home/cky/gaussdb-read-reference/access/clsm/clsmxlog.cpp:78)、[第二遍主流程](/home/cky/gaussdb-read-reference/access/clsm/clsmxlog.cpp:441)。

恢复后的 prepared transactions 还有枚举与清理接口，说明“恢复数据”之外还需要恢复未决事务状态。见 [恢复事务枚举](/home/cky/gaussdb-read-reference/access/kvstore/kv_store_mgr.cpp:908)、[SQL 辅助入口](/home/cky/gaussdb-read-reference/access/kvstore/kv_xact.cpp:480)。这些入口存在不等于附件证明了所有崩溃窗口均已验证。

### 9.4 Secondary/CVW 读取是专门分支

`OpenDBNormal` 根据启动选项选择 `TransactionDB::Open` 或 `DB::OpenAsSecondary`。CVW 点查通过 `KVHandle::TxnGet` 转入 `PointQuery4Secondary`，实际直接调用 `db->Get`，该函数没有像普通主端事务读那样设置 `snapshot_csn/xmin`；另有 catch-up 接口负责追赶。因此不能把主端的每个事务/快照步骤无条件套到 secondary，整体读一致性还依赖 CVW 的上层调度。见 [打开分支](/home/cky/gaussdb-read-reference/access/kvstore/kv_store.cpp:509)、[读路由](/home/cky/gaussdb-read-reference/access/kvstore/kv_handle.cpp:358)、[secondary 点查](/home/cky/gaussdb-read-reference/access/kvstore/kv_store.cpp:696)、[catch-up](/home/cky/gaussdb-read-reference/access/kvstore/kv_store_mgr.cpp:727)。

## 10. CUDescKVCache：另一条元数据缓存与共享路径

### 10.1 数据模型和事务边界

这一套通过 `CUDescKVWrite → CUDescKVCache → CUDescKVCacheImpl` 写入。key 编码为 cluster、RelFileNode、colid、CUID 的组合，value 在该路径上直接来自 `HeapTuple::t_data/t_len`。它和 CLSM CUDesc 使用的 `ClsmCommon` 序列化格式不同。

写入走 `m_db->Put`，根据 bucket/CSN 选择 CF；读取按请求 CSN 从 `CFMetaSet` 取得 CF 和 RocksDB Snapshot，再执行 `m_db->Get`。这里的历史可见性由“CSN → CF/snapshot/元数据版本”组织，不能套用 CLSM `CommitWithCsn` 的事务路径。见 [KVCache key/value](/home/cky/gaussdb-read-reference/access/cstore/cudesckv/cstore_cudesc_kv.cpp:33)、[写入](/home/cky/gaussdb-read-reference/access/rocksdb/cudesc_kvcache_impl.cpp:862)、[读取](/home/cky/gaussdb-read-reference/access/rocksdb/cudesc_kvcache_impl.cpp:1061)。

`CUDescKVCache` 支持 WRITE、READ_ONLY、READ_WRITE 等模式，通过 vgroup 路由读端/写端。`CUDescKVApply` 可以把 CUDesc 变化整理后写入缓存，并用 snapshot 的 CSN/xmin/xmax 创建 checkpoint；某些直接写入口带有开关和 TODO，实际启用范围不能从默认存在的函数推定。见 [模式路由](/home/cky/gaussdb-read-reference/access/cstore/cudesckv/cstore_cudesc_kv_cache.cpp:107)、[变化应用](/home/cky/gaussdb-read-reference/access/cstore/cstore_cudesc_delta_kv.cpp:48)、[直接写开关](/home/cky/gaussdb-read-reference/access/cstore/cudesckv/cstore_cudesc_kv_write.cpp:122)。

### 10.2 checkpoint、发布、导入与 GC

这套 checkpoint 与第 9 节的 KVStore checkpoint 分属不同模块：

```text
CUDescKVWrite::CheckPoint
  → CUDescKVCache::checkpoint
  → CUDescKVCacheImpl::Checkpoint
  → CheckpointManager::Checkpoint
      → FlushMemTable
      → PauseBackground：禁删文件并暂停背景工作
      → 可选 CompactRange
      → 导出各 CF 的增量 SST 与 checkpoint metadata
      → LaunchBackground：恢复背景工作并允许删文件
  → 按 write-through / write-back 模式完成共享发布
  → 读端 Load / Import / CreateSnapshot
  → 以 CSN、bucket view、snapshot 引用与历史元数据组织读视图和 GC
```

见 [KVCache checkpoint 外层](/home/cky/gaussdb-read-reference/access/rocksdb/cudesc_kvcache_impl.cpp:1322)、[checkpoint 调度](/home/cky/gaussdb-read-reference/access/rocksdb/checkpoint/checkpoint_manager.cpp:392)、[背景工作控制](/home/cky/gaussdb-read-reference/access/rocksdb/checkpoint/checkpoint.cpp:104)。上述是成功路径的结构概括，错误分支需要独立审查，不能由图推断所有退出都会执行恢复动作。

write-through 在调用链中执行共享文件发布；write-back 先持久化本地元数据和 `CKPT_DOING` redo，再调度后台任务。共享流程先记 history、共享 SST，再把 history 标为 `CKPT_DONE` 并更新元数据；读端创建与 checkpoint sequence 对应的 snapshot。见 [两种模式](/home/cky/gaussdb-read-reference/access/rocksdb/checkpoint/checkpoint_manager.cpp:265)、[共享发布](/home/cky/gaussdb-read-reference/access/rocksdb/checkpoint/checkpoint_manager.cpp:947)、[读端 snapshot](/home/cky/gaussdb-read-reference/access/rocksdb/checkpoint/checkpoint_manager.cpp:459)、[snapshot 引用管理](/home/cky/gaussdb-read-reference/access/rocksdb/cfmetaset/snapshot_manager.cpp:32)。

因此，看到一个名为 checkpoint 的耗时，首先应识别模块、实例和模式。KVCache 的后台文件发布、bucket view 或历史快照等待，与 CLSM bucket TransactionDB 的 checkpoint 不能混为一条调用栈。

## 11. 后台线程、资源生命周期与文件回收

RocksDB 的背景线程可能在比较器或 XLOG 回调中进入 GaussDB。`InitKVStoreThreadContext` 为这类线程绑定 TLS、初始化线程身份与 ResourceOwner，并连接 template1 以读取 locale 信息；线程清理有专门入口。因此后台执行并非始终处于与 PostgreSQL 无关的纯 C++ 环境。见 [线程上下文](/home/cky/gaussdb-read-reference/access/kvstore/kv_thread.cpp:36)。

`KVIndex/KVDelta/KVCudesc` 在构造/析构中持有或释放 LSM 扩缩容相关共享锁；具体是否加锁由构造形式和参数决定。CF handle 的生命周期由 DBManager 管理；`KVHandle::Destroy` 只清空引用容器。事务对象则由 GaussDB 事务映射持有，在提交/回滚等路径释放。不能按一个临时 handle 的作用域推断事务已结束。见 [KVIndex](/home/cky/gaussdb-read-reference/access/kvstore/kv_index.cpp:52)、[KVDelta](/home/cky/gaussdb-read-reference/access/kvstore/kv_delta.cpp:15)、[handle 清理](/home/cky/gaussdb-read-reference/access/kvstore/kv_handle.cpp:99)、[DB 关闭](/home/cky/gaussdb-read-reference/access/kvstore/kv_dbmgr.cpp:246)。

迭代器也有两层管理：上层创建 AllVersionsIterator 后向事务注册，正常路径可显式删除；普通 cursor 由 `KVStoreScan::EndScan` 关闭，并在关闭后报告部分状态/取消错误。注册是否自动注销、异常时由谁删除，属于下层与 GaussDB ResourceOwner 的配套契约，参考附件不足以独立证明。见 [iterator 注册](/home/cky/gaussdb-read-reference/access/kvstore/kv_delta.cpp:54)、[scan 结束](/home/cky/gaussdb-read-reference/access/kvstore/kv_scan.cpp:183)。

文件回收也受上层参与。当前 `KvStoreEventListener::OnFlushCompleted` 是空操作；compaction 成功后则把真正被替换的输入 SST 记录为延迟删除项，并排除 trivial move 中仍存在的文件。`OpenDBNormal` 在配置了文件延迟删除时调用 `DisableFileDeletions`。见 [事件监听器](/home/cky/gaussdb-read-reference/access/kvstore/kv_event_listener.cpp:19)、[打开 DB 的删除控制](/home/cky/gaussdb-read-reference/access/kvstore/kv_store.cpp:536)。这说明 SST 生命周期有上层管理，但该空 flush 回调本身不包含发布动作。

关系/数据库删除也按 key 范围进行。`LSMDeleteFilesIfNeeded` 在提交路径处理 LSM fork，映射到 Index、Delta 或 CUDesc 的关系前缀范围；`LSMDeleteFileForDB` 则清理三类 CF 的数据库范围。`KVStore::TxnDeleteRange` 名称含 Txn，但实现创建 `WriteBatch::DeleteRange` 并经 DB 写入辅助函数执行，不是前台 `KVDBTxnInfo` 中逐行操作的同一入口。见 [提交后的关系清理](/home/cky/gaussdb-read-reference/access/clsm/clsm.cpp:608)、[数据库范围清理](/home/cky/gaussdb-read-reference/access/clsm/clsm.cpp:586)、[范围删除实现](/home/cky/gaussdb-read-reference/access/kvstore/kv_store.cpp:1122)。关系可见性、事务决议和物理回收因此也属于协作边界。

## 12. 配置与观测：按实际对象识别工作阶段

以下仅为参考源码的默认值，不等于任何运行实例的有效配置。`KVConfManager` 还会解析配置映射，`KVStore::PrepareOpenOptions` 会覆盖部分选项，恢复时又可能临时禁用自动 compaction。

| 项目 | 参考默认值/设置 | 关联含义 |
| --- | --- | --- |
| `kv_enable_xlog` | true | WAL/MANIFEST 安装 GaussDB XLOG 回调 |
| `write_policy` | GAUSSDB | 定制事务实现 |
| `allow_concurrent_memtable_write` | true | 允许下层并发写 memtable |
| `two_write_queues` | false | 配置解析也显式设置 false |
| `default_write_batch_flush_threshold` | 0 | 传给定制事务；0 的精确语义需读下层实现 |
| Index / CUDesc write buffer | 各 64 MiB，最多 2 个 buffer | 两类元数据 CF 的写缓冲配置 |
| Delta write buffer | 256 MiB，最多 2 个 buffer | 不同于 Index 的配置 |
| L0 slowdown/stop：Index、CUDesc | 20 / 36 | 文件数阈值 |
| L0 slowdown/stop：Delta | 50 / 100 | 文件数阈值 |
| `max_background_jobs` | 4 | 打开时还有线程数调整逻辑 |
| `allow_2pc` | 打开 DB 时设 true | 配合 prepare/commit 路径 |

见 [默认配置](/home/cky/gaussdb-read-reference/access/rocksdb/dbmgr/kv_conf_types.cpp:3)、[解析后的覆盖](/home/cky/gaussdb-read-reference/access/rocksdb/dbmgr/kv_conf_manager.cpp:188)、[打开配置](/home/cky/gaussdb-read-reference/access/kvstore/kv_store.cpp:429)。

接口命名应结合调用对象区分：

| 观测到的动作 | 实际含义 | 可直接定位的源码 |
| --- | --- | --- |
| `TxnFlushBufferToDB` / `FlushWriteBufferToDB` | 把事务缓冲送入 DB；调用本身不能证明发生 SST flush | [TxnFlushBufferToDB](/home/cky/gaussdb-read-reference/access/kvstore/kv_store.cpp:825) |
| `XLogFlush` | GaussDB 日志落盘/推进 | [XLOG 回调](/home/cky/gaussdb-read-reference/access/clsm/clsmxlog.cpp:539)、[事务结束](/home/cky/gaussdb-read-reference/access/kvstore/kv_xact.cpp:248) |
| `m_db->Flush` | 明确调用 RocksDB memtable flush | [FlushMemtable](/home/cky/gaussdb-read-reference/access/rocksdb/checkpoint/checkpoint.cpp:151) |
| `TxnDB::Checkpoint` | KVStore 的三业务 CF 恢复点协调接口 | [SingleDBCheckpoint](/home/cky/gaussdb-read-reference/access/kvstore/kv_checkpointer.cpp:151) |
| `CUDescKVCache::checkpoint` | 元数据缓存导出、发布和历史视图管理 | [KVCache checkpoint](/home/cky/gaussdb-read-reference/access/cstore/cudesckv/cstore_cudesc_kv_cache.cpp:308) |
| `XactLockTableWait` | 唯一性等逻辑等待 PostgreSQL 事务完成 | [唯一性等待](/home/cky/gaussdb-read-reference/access/kvstore/kv_handle.cpp:333) |
| `SyncLocalXidWait` | 下层经回调等待 GaussDB 事务状态同步 | [SyncXidCallBack](/home/cky/gaussdb-read-reference/access/transam/xact.cpp:3600) |

GaussDB 等待事件如 `WAIT_EVENT_LSM_PUT/GET/OPEN_CURSOR/GET_ALL_VERSION_DELTA/CHECKPOINT` 标识包围下层调用的阶段，但事件跨度可能包含其内部多个步骤。解释性能和并发行为时，至少要同时保留 vgroup、bucket/dbID、CF、XID、CSN、XLOG LSN 与线程角色，才能把前台 SQL、merge、checkpoint 和后台任务连起来。

## 13. 可以确认的协作契约与尚未覆盖的边界

从参考代码可以建立以下阅读顺序：

```text
关系和查询条件
  → vgroup/bucket/CF/key 编码
  → GaussDB 顶层事务中的 dbID → Transaction 映射
  → 带 snapshot CSN/xmin 的读写与 all-version 检查
  → Delta / Index / CUDesc 相互关联的操作
  → Prepare → 上层提交决议/CSN → CommitWithCsn
  → XLOG + checkpoint + 两遍恢复
  → CU 文件与 SST 的受控回收
```

需要继续验证的契约包括：下层如何处理已写入 DB 但尚未提交的数据；CSN/XID 同步窗口与旧快照；跨 bucket prepare/commit 的失败恢复；CU 文件写入与 CUDesc/Delta 事务的持久化顺序；迭代器注册和资源销毁；KVCache checkpoint 的异常退出与后台发布完成条件。附件提供了这些契约的上层调用方，尚不足以把它们逐一证明为“绝无正确性风险”。

本报告未使用此前的故障推断、补丁或测试结果作结论依据，也未修改生产代码。它给出的是该参考代码所定义的协作结构，未把结构上的共享、等待或异常分支直接认定为某次运行故障。


## 14. 按完整入库生命周期理解三类 CF 的职责

本节特指 CLSM 路径的 Delta、Index、CUDesc 三类业务 CF。它们位于同一 bucket DB，并按 dbID 复用上层事务所持有的 RocksDB Transaction。最终列存 CU 数据文件由 CStore 管理。

| 阶段 | Delta CF | Index CF | CUDesc CF |
| --- | --- | --- | --- |
| 选择 bucket、分配逻辑行位置 | 准备按 CUID/offset 编码增量记录 | 之后以相同逻辑位置形成索引 value | 可能读取 CU 范围/已有描述等信息；不是每行固定新增一个完整描述 |
| 前台增量插入 | Put 行操作记录及行数据/TOAST 引用 | 有 CLSM 索引时执行查重和 Put，value 含 TID | 完整新列存 CU 的描述主要在形成 CU 时维护 |
| 事务 prepare/commit/abort | 参与事务版本与状态处理 | 参与相同上层事务的提交/回滚 | 本事务触及的描述写入同样参与 |
| merge 消费增量 | 按关系/CU 扫描普通/全版本记录；之后 Delete 已消费 key | 普通保留逻辑 TID 的 merge 通常不重写每条已有索引 | 写入/更新列 CU 描述、虚拟列删除信息等 |
| UPDATE/DELETE | 新增更新/删除操作，后续 merge 消费 | 按索引维护策略删除/插入或保留索引项 | 合并后更新相关 CU 描述与删除 bitmap，具体取决于路径 |
| 查询 | 提供尚在增量中的数据和可见覆盖操作 | 由 SQL 条件定位 TID | 定位和解释 CU，提供相关删除/控制信息 |
| flush/compaction/checkpoint | 持久化及整理增量版本/删除记录 | 持久化及整理索引版本 | 持久化及整理描述版本 |

### 14.1 前台增量路径

```text
INSERT/COPY 的 HTAP/CLSM 存储调用
  → 选择 bucket，分配 cuid 与 rowOffset
  → 写 Delta 操作记录
  → 为已有 SQL 索引维护 Index，执行必要的唯一性检查
  → GaussDB 组织 prepare、commit CSN、CommitWithCsn 或 rollback
```

单行见 [HtapInsert::InsertTuple](/home/cky/gaussdb-read-reference/access/cstore/cstore_htap_am.cpp:1488)。批量见 [InsertDeltaTable](/home/cky/gaussdb-read-reference/access/cstore/cstore_insert_delta.cpp:404)：先调用 HtapInsert 的 InsertBatch，再调用 InsertIdxTableIfNeed。不要将同文件中的普通 heap Delta 分支 InsertDeltaAndIdxes 直接解释为 RocksDB Delta 写入。

[LSMInsertCommon](/home/cky/gaussdb-read-reference/access/clsm/clsm.cpp:38) 进入 Index 操作，[TxnPutIfUnique](/home/cky/gaussdb-read-reference/access/kvstore/kv_handle.cpp:300) 在必要时做 all-version 扫描、XID 等待与重查，再写入。查重成功的 Put 显式要求事务缓冲进入 DB；这与 memtable 刷成 SST 是不同动作。

### 14.2 merge 路径

```text
扫描一个 CU 的 Delta 与事务状态
  → 构造行批量与删除掩码
  → 组织列存 CU 写入及 CUDesc/虚拟列描述维护
  → 事务 Delete 已消费的 Delta key
  → 提交合并事务
  → 下层在旧读者等约束解除后回收无效版本
```

普通按指定 CUID 的 merge 保留逻辑行位置，Index 可继续指向同一 TID；特殊排序、重写或其他路径可能维护索引，不能扩展为所有 merge 都不触及 Index。

物理调用顺序需要精确表述：[SaveAll](/home/cky/gaussdb-read-reference/access/cstore/cstore_insert.cpp:888) 先分配空间并维护普通列 CUDesc，再调用 WriteToStorage，之后维护虚拟列描述；[SaveAllForExplicitInsert](/home/cky/gaussdb-read-reference/access/cstore/cstore_insert.cpp:960) 也交织描述与数据写入。描述 Put 的调用时刻不等于已对其他事务提交可见。不能用“文件先全部写完，才写 CUDesc”概括这些实现。

[ClsmCudescInsert](/home/cky/gaussdb-read-reference/access/clsm/clsmcudesc.cpp:10) 在 checkUnique 分支使用 TxnPutIfUnique，意味着 CUDesc 也会产生全版本读取和冲突判断成本。

### 14.3 批量直接生成 CU 的路径

另有批量列存路径：直接形成 CU，维护 CUDesc 和必要的 Index。此类数据不必先全部经过 RocksDB Delta。是否选择该路径由现有上层策略决定；仅修改 RocksDB 无法自行将普通 Delta Put 转成最终列存 CU。

### 14.4 对优化工作的含义

- Delta 的成本包含前台 Put、merge 读取、消费后 Delete，以及无效 payload 的后台回收。
- Index 的前台工作可随行数和索引数量增长，唯一性扫描/等待可能直接限制入库速度。
- CUDesc 的工作主要随 CU、列数和描述更新次数增长，普通读写之外还要计入 all-version 查重。
- 三类 CF 共享 DB 内部的一部分事务、写入、版本和 checkpoint 设施，优化单一 CF 后仍需观察共同资源。
- RocksDB 内部优化的验收应覆盖写入直到 merge/清理的完整周期，并把 access 的序列化、最终 CU 写入等成本单列。

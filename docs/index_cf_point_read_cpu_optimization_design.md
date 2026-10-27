# index CF 点读调用内的 CPU 冗余消除

日期：2026-10-25。状态：A/B/C 已实现并完成本轮编译、正确性和性能验收；D 为 GaussDB 接入说明。源码基线为本地提交 `a1b14829f5ab9b1a4d047cbc46c1df0ded87b9ce`，本轮改动未提交。

本方案只保留能够与写入、后台、范围路径结构性隔离的优化。目标是在不改变读取结果与事务语义的条件下，减少现有点读调用的分配、重复查找和字节处理；不增加一套索引或维护机制。

## 1. 不可放宽的约束

1. 只对名字为 `index` 的 CF 生效。CF 身份由现有 handle/引擎配置确定，不靠 Comparator 名称识别。其他 CF 使用原入口；底层 DATA 优化复用当前仅为 index CF 设置的点读加速门禁，不改变总开关含义。
2. Put/Delete、写批发布、主键锁、事务提交/回滚、WAL、MANIFEST、flush、compaction、Version 安装与回收不增加操作、分支、锁、计数或元数据维护。不得为了读取判空而增加写时计数器。
3. 普通范围迭代、全版本迭代、NewIterator、Next/Prev、Seek 及其共享解码循环不增加优化检查或工作。复用的内部迭代器类保持原实现，只改变当前点读函数如何持有和调用它。
4. 不新增逐 key、逐文件或全局常驻元数据；不扩大全部 DATA/INDEX/Version/事务对象的布局。新局部对象属于当前点读调用，不跨调用、事务、线程、Version 或重启保留。
5. 不改变 cache、Bloom、SST/压缩、restart、预取、I/O、目录构建条件、后台调度和范围边界。不通过额外扫描、重读、提前预热或扩大 fallback 换收益。
6. snapshot_csn、xmin 验证、原生 snapshot/sequence 获取时序、读己之写、CSN callback、未提交/提交中状态、删除、Merge、范围墓碑、错误及 TryAgain 传播保持原样。

“理论不退化”在这里要求保护路径不新增算法步骤、分配、内存状态或同步，不能仅凭一次压测未发现下降宣称成立。共享对象布局、共享热点函数和编译后调用路径也要审查。硬件调度及代码布局造成的周期差异仍需验收；任一候选若必须向保护路径增加工作才能落地，则不实施。

## 2. 已确认的当前路径

```text
GaussDB KVStore::TxnGet
  → TransactionBaseImpl::Get(string*)
    → GaussdbTxn::Get(PinnableSlice*)
      → 校验 snapshot_csn/xmin，构造原 ReadCallback
      → WriteBatchWithIndex::GetFromBatchAndDB
        → GetFromBatch
          → new WBWIIteratorImpl → Seek → FindLatestUpdate → delete
        → 必要时 DBImpl::GetImpl（仍携带 callback）
          → memtable/immutable → Version/SST → INDEX → DATA → SaveValue
    → 必要时复制到临时 string
  → 复制到最终 KVBuf
```

依据：`utilities/transactions/gaussdb/gaussdb_txn.cc`、`utilities/write_batch_with_index/write_batch_with_index{,_internal}.cc`、`utilities/transactions/transaction_base.cc`、`table/block_based/block.cc`，以及 `/home/cky/gaussdb-read-reference/kv_store.cpp.txt`。

当前 `GaussdbTxn::MultiGet` 已存在，保留其现有快照/callback 和原生 MultiGet。它的批内查找目前仍为每个 key 创建一次 WBWI 迭代器。

真实 SQL 是否调用 Get、MultiGet 或事务迭代器，必须按上层实际入口区分；现有源码摘录并不包含所有 SQL 执行器/游标实现。下面不把 SQL 等值条件一律当作 Get。

## 3. A：单点读省掉空 WBWI 查找与临时堆分配

### 3.1 适用范围与实现

在 `GaussdbTxn::Get` 完成原有参数检查与 callback 准备后，仅为 index CF 选择内部点读入口。入口继续使用现有 WBWI 数据、Comparator 和查找算法：

- 当前整个 WriteBatch 的原生操作数确实为零时，跳过批内查找。只读取现有准确状态，例如 `WriteBatch::Count()`；不能用事务累计 Put 数、未提交 sequence 集合或字节长度代替，也不新增每 CF 空标志。
- 批非空时，在当前调用内直接构造原 `WBWIIteratorImpl`，沿用相同的 Seek/FindLatestUpdate/Entry/Merge 逻辑，省去 new/delete。批中只有其他 CF 数据时，仍走原查找算法，不另造 CF 路由或写时计数。
- 公共查找算法可整理成接收原迭代器引用的内部 helper。其他调用者沿用原入口；不得复制一份删除/Merge 解释器，或在通用逐版本循环中增加 CF 判断。
- 公共 `NewIterator()`、`NewIteratorWithBase()` 及其返回对象的所有权保持原样；本方案不是迭代器池，不向调用者返回栈对象。

准备 timestamp 参数检查、GetFromBatchAndDB 的结果分支及 DB Get 组装保持一致，不能为了快路径漏掉错误。点读 helper 有独立调用边界，不能把它的大局部对象或新检查塞进范围/后台共享函数。

### 3.2 必须保持的事务不变量

**当前批为空不表示事务没有已发布的未提交写入。** PutUnlock/FlushWriteBufferToDB 后，数据可能已在 memtable/SST，而 WBWI 已清空。因此跳过的只能是空批查找，后续仍是带原 GaussDB callback 的 DB Get，不能调用不带 callback 的普通 Get。

以下处理全部保留：

- 批内 Put/Delete/SingleDelete/Merge 的优先级、Comparator 相等语义及合并顺序；
- 批内未命中后继续访问 DB，不能把它解释成整个 DB 不存在；
- 本事务已发布写、其他事务未提交写、历史读、提交中等待/重试及 TryAgain；
- SavePoint 回滚、整笔回滚、批清空重用与恢复后的原生批状态；
- 批内结果继续复制到输出拥有的存储，不能 pin 当前 WBWI 的临时字符串或栈对象。

### 3.3 成本和覆盖

空批省去一次临时对象分配、Seek 与析构；非空批至少省掉迭代器对象自身的堆分配/释放，不承诺整个读取或 Merge 零分配。新增空状态读取只发生在本次 index 点读中。

不改变原生 Put/Delete，也不改变入库唯一性全版本检查。收益只覆盖实际经过 GaussdbTxn::Get 的查询，裸 DB::Get 基准不能代替它。

## 4. B：已有事务 MultiGet 内复用 WBWI 查找对象

只优化已经由调用者发起的 index CF `GaussdbTxn::MultiGet`，不把多个独立 Get 自动合批，不新增上层调度、排序或等待窗口。

实现要求：

1. 整个批确实为空时，整批跳过 WBWI 查询，直接进入原有带 callback 的 MultiGet 流程。
2. 批非空时，在该次 MultiGet 内构造一个原 `WBWIIteratorImpl`，按原查询顺序分别 Seek；复用的是查找对象，不是上一 key 的查询结论。
3. 每个 key 的 MergeContext、状态、value、删除结果和后续 DB 查询集合仍相互独立；保留重复 key、未排序 key、同 key 多次更新和每项错误的处理。
4. 原来的 sorted_input、原生 PrepareMultiGetKeys、状态回填及 callback.valid()/TryAgain 规则保持一致。不借此移动主键锁、写批发布或事务快照获取位置。
5. 单次调用返回即销毁局部迭代器，不跨批保留 WBWI 游标或延长事务/Version 存活。

它能消除每个 key 的迭代器对象分配/释放；不承诺取消每次 Seek，也不额外建立 batch key 索引。底层公共 GetFromBatch 查找算法与方案 A 共用，不能另写一套。

仅在上层本来调用 MultiGet 时生效。本轮不要求把 SQL IN 查询、唯一性检查或 UPDATE/DELETE 的锁定查找改接 MultiGet，因为那需要额外证明上层读视图、锁顺序和写入交错语义。

## 5. C：点读 DATA 公共前缀比较按机器字处理

当前 `DataBlockIter::TryDeferredPointSeek` 的 LCP 计算为逐字节循环。KVPack metadata、tag、warehouse/district 等前导内容可能有较长公共前缀；这一局部循环可改为分块比较。

只替换当前 index CF 正命中点读快路径中的 LCP 原语：

```text
比较两段既有 Slice 的相同前缀
  → 有足够长度时，安全载入一个机器字
  → 相同则前进，不同则求首个不同字节的位置
  → 尾部不足一个机器字时按原有字节处理
  → 返回与原循环完全相同的匹配长度
```

要求：

- 载入范围同时受两段有效长度约束；通过安全的定长 memcpy/现有原语处理非对齐地址，禁止越界读取、类型别名违规和依赖 padding。
- 首个不同字节的位置必须与内存字节顺序一致；处理大小端、零长度和恰好位于边界的差异。不要对零 XOR 调用语义未定义的位扫描。
- 继续沿用 `shared <= common`、长度变化及 internal trailer 跨共享前缀的原证明。只比较字节相等，不把 KVPack payload 当成通用 bytewise 排序编码。
- 保留现有 `CanKeysWithDifferentByteContentsBeEqual()` 适用条件；异字节等价 Comparator、timestamp、不适用类型及损坏处理仍走原路径。
- 不改 DecodeEntry、ParseNextDataKey、BinarySeek、普通 Seek/Next/Prev 或 compaction 解码循环；不给这些保护路径增加分支或扩大栈帧。
- 不增加 scratch 容量、不构建新目录、不改变 restart/hash 命中与冲突规则；快路径失败后的原生处理保持原样，不增加尝试次数。

本项不改变首次目录构建或文件生命周期。真实 GaussDB 与使用相同点读入口的经典 KVPack 基准均可能受益；实际效果取决于匹配长度及编译器生成代码，不能只按机器字宽度推算加速倍数。

## 6. D：GaussDB 上层消除临时结果字符串

此项需要在完整 GaussDB 源码中修改，不属于仅靠当前 RocksDB 仓库就能完成的交付。参考摘录中的 `KVStore::TxnGet` 使用临时 string 接收结果，再 `value.assign` 到 KVBuf。

只在已经确认 CF 为 index 的点读取值分支使用现有 PinnableSlice Get 重载：

```text
原结果：Get → 临时 string → KVBuf
目标：  Get → PinnableSlice → 在有效期内复制到 KVBuf → 释放 pin
```

约束：

- 最终 KVBuf 仍拥有自己的内存；不向上层泄露 block/batch 内存指针，不跨调用保留 pin，不延长文件或旧 Version 生命周期。
- memtable、WBWI、SST 返回的 PinnableSlice 均按各自原始所有权处理。仍保留必要的最终复制，不称为端到端零复制。
- 原事务/多实例查询顺序、ReadOptions、错误、NotFound 后继续下一实例、等待事件、超时检查及输出清空规则保持一致。
- 不改公共 TxnGet 的其他 CF 分支，不调整 SQL 执行顺序，不把范围游标改为点读。

收益是省掉可能发生的中间字符串分配与复制，具体是否发生分配取决于 value 长度和标准库实现。裸 DB::Get 或只包含 RocksDB 的工具不能验证此项上层收益。

### 6.1 GaussDB 的具体接入步骤

接入位置为参考摘录 `kv_store.cpp.txt` 的 `KVStore::TxnGet`，不是在 RocksDB 的公共 Transaction string 重载中替换所有 CF 行为。保留原实例遍历，每个实例取得自己的 `cfHandle` 后，仅 index 分支使用 `dbTxn->Get(rOpt, cfHandle, keySlice, &pinned)`；其他 CF 完整保留原 string 分支。

index 分支的操作顺序仍为：报告 WAIT_EVENT_LSM_GET → 调用事务 Get → 报告 WAIT_EVENT_END → 原同步超时检查 → 成功时复制到最终 KVBuf。NotFound 释放本次 pin 后继续原实例循环，其他错误仍走原错误报告。无论批内结果使用 PinSelf，还是 SST 返回实际 pin，都统一通过 PinnableSlice 的原有 Reset/清理释放，不自行操作 cache handle。

必须特别核对 GaussDB ERROR 的退出机制。若 ereport/超时/内存分配错误通过 longjmp 而非 C++ 异常退出，不能只依赖 PinnableSlice 析构。应使用完整 GaussDB 环境提供的 ResourceOwner 或 PG_TRY/PG_CATCH 清理机制，覆盖 Get、等待事件结束、超时检查和 KVBuf::assign 的整个 pin 有效区间；错误路径先 Reset，再按原机制重抛，正常路径复制后 Reset 并解除清理登记。具体宏/API 以目标 GaussDB 源码为准，不在此仓库伪造可编译接入补丁。

集成验收需主动注入 Get 错误、超时及输出分配失败，确认没有遗留 block pin/reader 引用；正常结果在 Reset 后仍可用。若既有上层清理设施无法安全覆盖，D 项保持接入说明状态，不能交付一个只在正常返回时安全的实现。本轮 RocksDB 的 A/B/C 不依赖 D 项。

## 7. 保护路径成本审查

| 候选 | 新工作只发生在哪里 | 写/删除/发布 | flush/compaction/恢复 | 范围/全版本 | 常驻元数据 |
| --- | --- | --- | --- | --- | --- |
| A | index 事务单点读内部 | 无新增 | 无新增 | 无新增 | 0 |
| B | 已有 index 事务 MultiGet 调用内部 | 无新增 | 无新增 | 无新增 | 0 |
| C | 现有 index DATA 点读 LCP helper | 无新增 | 无新增 | 无新增 | 0 |
| D | GaussDB index TxnGet 的结果消费 | 无新增 | 无新增 | 无新增 | 0 |

这里“无新增”是实现约束，不是实施前已取得的测量结论。复合 SQL 写负载中可能内嵌点读，内嵌读取可以受益，但不能把它当作修改原生写路径的理由。落地时若出现共享布局扩张、写时维护、后台装载工作、范围循环分支或额外 I/O，则该实现不符合本方案。

不缓存可见性或事务状态，不扩大已有块目录，不新增跨请求对象。保留原生事务、版本、文件和缓存引用管理。

## 8. 实施顺序与验收

实施顺序：A → C → B；D 在有完整 GaussDB 环境时独立接入。各项可以独立撤回，不互相要求增加常驻状态或新生产配置。

先完成代码和 C++ 测试工具，再统一编译、集中正确性，最后按用户授权轮数运行性能；本轮仅进行一轮同配置、同数据的完整性能对比。

### 8.1 正确性

- A：空事务、仅 marker/log-data 的空用户操作批、非空批、只有其他 CF 的批；Put/Delete/Merge、多版本、保存点/整笔回滚及批清空重用。重点覆盖 WBWI 已空但本事务数据已发布到 memtable/SST 的读己之写。
- B：空集合、单 key、重复/无序 key、混合命中与缺失、批内和 DB 混合、逐 key Merge 与错误；与原入口比较每项结果，保留原 MultiGet 的读视图，不能用并发写下多个独立 Get 的结果冒充严格等价对照。
- C：以原逐字节 LCP 为差分基准，覆盖所有短长度、非对齐起点、每个差异位置、长度边界及保护页末端；DB 测试覆盖 KVPack 64 域、不同长度/排序、异字节等价、internal/global sequence、hash 冲突、callback 跳过、删除/范围墓碑、Merge 和跨 block。
- D：完整 GaussDB 环境下比较 KVBuf 内容与所有权，覆盖 WBWI/memtable/SST、多实例 NotFound 继续、错误和超时；输出在释放 PinnableSlice 后仍有效。
- 所有引擎项：历史快照、其他事务未提交/提交中、本事务已发布写、并发 flush/compaction、失败与重启恢复、index 与 Delta/default 等其他 CF 隔离。

### 8.2 结构与性能

结构审查先于吞吐判断：核对生产 diff、共享对象大小、保护入口的调用路径和分配点。原生 Put/Delete、后台与范围路径不得为这些优化增加工作；其他 CF 不进入专用 helper。测试计数/采样只放在测试或测量构建中，不能成为生产逐 key 维护。

性能按真实入口分别报告：

| 测量 | 能验证什么 |
| --- | --- |
| index GaussdbTxn::Get，空/非空 WBWI 分开 | A 的分配、查找与端到端成本 |
| 现有 index GaussdbTxn::MultiGet，同批大小和顺序 | B 的每批/每 key 成本；不与改变语义的调用方式混比 |
| 固定 DATA 样本与经典 KVPack DB::Get | C 的字节处理与引擎读收益 |
| 完整 GaussDB TxnGet/SQL 点查 | D 的中间分配及最终输出成本 |
| 纯写删、持续混合写、flush/compaction/drain、正反范围 | 保护负载，包含后台收敛后的成本 |

使用最新冻结版本、同配置、同数据与查询集；保持 cache、Bloom、INDEX 驻留及既有加速一致。热点采样必须来自对应最新候选，不能以历史实现的占比估算收益。小 value、长公共前缀、缺失、历史版本和未提交分布分别标注。

保存完整命令、构建标识、选项、结果/错误校验、分配计数及原始日志。不把预热、失败、额外构建或尾部 drain 隐去；自然文件布局差异与算法收益分别解释。保护路径若新增理论工作，或保护负载出现超出噪声的可重复退化，撤回对应细项，不以降低统计、改变缓存或弱化事务检查补成绩。修复后只补必要验收。

## 9. 本轮实现与验收结果

A/B 由 GaussdbTxn::Get/MultiGet 按 index CF 身份选择 WBWI 私有入口，再使用编译期专门化共用原查找流程。空批读取原生 Count，非空批在栈上持有原 WBWIIteratorImpl；MultiGet 在调用内复用一个对象。公共 NewIterator 所有权、原删除/Merge 判定和其他 CF 的入口保留。没有添加写时计数或对象常驻字段。

C 只替换 TryDeferredPointSeek 的局部 LCP 原语：DecodeFixed64 安全载入，非零 XOR 后计算第一个差异字节，剩余短尾按字节处理。未触及范围或后台的共享解码算法。D 的具体位置、处理顺序、pin 生命周期和 GaussDB ERROR 清理要求见 6.1，未修改外部 GaussDB 参考摘录。

Debug、候选 Release、冻结 Release 编译通过。集中正确性通过 204 项引擎测试（事务/隔离 69、block 8、index/点读 28、table 23、WBWI 61、恢复 15），以及 Debug、Release、INDEX 缓存配置和冻结版四组工具正确性。新增用例验证空批、log-data 批、非空批、其他 CF、已发布写读己之写、其他事务不可见、回滚/保存点、Merge/SingleDelete、重复/无序/有序/空 MultiGet；LCP 对所有短长度、对齐、差异位置及保护页边界做差分验证。

结构审查确认 9 个关键完整文件与 41 个受保护方法体未改变，包括写入/发布/回滚、迭代、flush/compaction 和 callback；结果存于 source-audit.json。双方打印的 WBWI、事务、DATA iterator、DATA/INDEX block、GetContext 大小全部相同。测试专用计数验证 index Get 不再分配临时 WBWI 迭代器、非空 MultiGet 只构造一个局部迭代器、控制 CF 保留原堆分配入口；生产 Release 不启用这些 SyncPoint 计数。

性能使用既有静止 40M key checkpoint 的独立副本：72B key/24B value、64 metadata、64MiB buffer/SST、4KiB DATA、HyperClock 4GiB、filter/index 常驻、原有加速和 Bloom 开启、原生 WAL、XLOG 关闭；双方使用同一 C++ 工具、Release 参数和 taskset 0–15。每个读项目为 8 线程合计 40M 次，另计 40M 次预热。非空 WBWI 项含 1/8 本事务批内命中；MultiGet 固定每批最多 32 key。读与范围项目全部置于写入前，双方均为 L0=1/L1=4，无后台活动或数据发布，避免压实布局差异。

| 项目（ops/s，单个 key 口径） | 冻结版 | 候选版 | 吞吐变化 |
| --- | ---: | ---: | ---: |
| 经典 DB Get | 2,209,246 | 2,260,648 | +2.33% |
| 事务 Get，空 WBWI | 2,090,226 | 2,173,036 | +3.96% |
| 事务 Get，非空 WBWI | 2,120,837 | 2,183,335 | +2.95% |
| 事务 MultiGet，空 WBWI | 2,310,033 | 2,355,876 | +1.98% |
| 事务 MultiGet，非空 WBWI | 2,538,931 | 2,595,823 | +2.24% |

固定 DATA 微样本吞吐 +0.28%、CPU/操作 +0.55%，按基本持平报告，不宣称该样本获得显著收益。经典 DB Get 不经过 A/B，可作为 C 所在引擎路径的端到端观察；本轮不据此承诺所有 key 分布必然更快，亦不将综合事务收益精确拆分到各条修改。

保护负载的前台吞吐均未下降：混合新增 +5.09%、删除找行 +1.80%、纯 Put/发布 +1.02%、纯 Delete +2.81%、短范围 +5.17%、正向全扫描 +2.45%、反向全扫描 +3.99%。混合写删含 drain 总时间 63.192→63.771 秒（+0.92%）；相同约 499.57MB 压实输入的 CPU 63.233→64.658 秒（+2.25%），flush CPU 4.908→4.925 秒（+0.35%）。保留这些小幅负差异，不将其描述为绝对零回退。纯写删的尾部 drain 41.041→34.365 秒伴随实际压实输入减少，不能全部算作维护算法收益。

最终保留 A/B/C；没有增加受保护路径的算法工作，本轮保护前台未出现下降，后台观察为上述小幅差异。原始测试、性能、OPTIONS、完整命令、源码/二进制标识、结构审查及测量边界见 [验收摘要](../bench_logs/index-point-cpu-20261025/summary.md)。仅一轮性能对比，无追加矩阵或性能重跑；初次编译的工具头文件及测试宏括号问题修正后才进入集中正确性，正确性及性能阶段无失败。

## 10. 追加：直接查找批内最新记录与复用 WriteEntry

本节对照是第 9 节完成后的整个工作区（包含未提交 A/B/C），不是只用 a1b1482。冻结前的完整 tracked diff、未跟踪 header 和文档均已备份，冻结 worktree 为 `/home/cky/h-rocksdb-wbwi-latest-baseline-20261025`；原有修改不恢复、不丢弃、不提交。

index 专用 GetFromBatchForIndex 在非空批中调用原 WBWIIteratorImpl::SeekForPrev，以原 `(CF, Comparator key, batch offset)` 顺序找到最后一个不大于查询的条目。必须再次检查 CF 和完整 Comparator 相等关系；缺失 key、CF 边界或前驱不同 key 时返回批内未命中，继续原带 callback 的 DB Get。不能把一个邻近 key 当作结果，也不由 raw bytes 推断 KVPack 排序。

原生 SkipList::SeekForPrev 内部仍可能执行 Seek/Prev；这里省去的是 WBWI 层的 NextKey 遍历、配套解码及比较，不宣称把所有底层搜索变成一次或 O(1)。

末尾记录向前的 Put/Delete/SingleDelete/Merge 解释器由编译期专门化共享。公共 FindLatestUpdate 保留原 Seek/NextKey/Prev 定位和 merge-only 链后的游标恢复；point 专门化没有对外游标，下一次查询必定重新 SeekForPrev，可以省掉只为公共迭代语义服务的恢复步骤。需要检查 Release 中共享 false 专门化被内联，不能给范围或写入路径增加实际 helper 调用/工作。

point 解释器将本次已经解码的终结记录通过调用栈上的 WriteEntry 传给取值/错误处理，省掉再次 Entry 解码。只在终结 Put/Delete/SingleDelete/错误记录时写出；纯 Merge 链继续通过原 MergeContext 访问 DB 并合并。输出 Slice 仍引用原 WBWI 的数据，结果在返回前复制到原来拥有内存的输出；不跨批修改、rebuild 或回滚保留，不新增缓存、对象字段或写时维护。

新增验收覆盖 overwrite=true/false、64 次交错更新、Merge-only、Put/Delete/Merge 混合、大小写等价 KVPack、缺失边界及跨 CF、savepoint rebuild。测试计数检查普通批内 Put 只解码一次、不进入折返，控制入口继续使用原行为。事务回归补长 Merge 链、历史快照、回滚及非空批未命中后读取本事务已发布数据。

工具增加 latest_point 模式，除空批/原混合命中率 Get/MultiGet 外，补充 128-key、8 次重写、全批内命中的 Get 与 32-key MultiGet。双方使用相同工具和冻结 40M 副本；批准备不发布到 DB，读后检查 WAL/flush/compaction 为零，再执行写删、后台与范围保护负载。全部代码和工具完成后统一编译、集中正确性，最后一轮性能；日志位于 `bench_logs/index-wbwi-latest-20261025/`。

### 10.1 实现与验收结论

Debug/双方 Release 首轮编译通过；207 项引擎测试通过（事务 70、WBWI 63、block 8、index 28、table 23、恢复 15），四组原工具回归及诊断入口补验通过。测试证明普通批内 Put 仅一次 Entry 解码、无 WBWI 层折返；公共入口保留原折返及游标行为。13 个受保护完整文件与 41 个方法体相同；公共解释器的共享 false 专门化未形成 Release 独立调用。新增方法均不增加对象字段，WBWI iterator 仍为 48B。

一轮同配置测量中，128-key/8 次重写、全批内命中 Get 为 8.584M→9.828M key/s（+14.49%，CPU/操作 −12.81%），MultiGet 为 9.095M→10.351M key/s（+13.80%，CPU/操作 −14.08%）。这是针对 WBWI 命中的收益，不是整个 SQL 的加速倍数。原 1/8 批内命中 Get/MultiGet 分别 −0.95%/−0.43%，按基本持平报告；空批 Get +1.23%、裸 DB Get +0.57%，不将这些控制项的小差异归因于本次算法。

原轮保护结果全部保留：正向扫描 −3.91%、反向 −1.24%、混合入库 −1.15%、删除找行 +2.54%、纯 Put −2.84%、纯 Delete −3.94%；短范围 +2.57%，但该短样本 CPU 增加。混合写删含 drain 时间 62.533→63.402 秒（+1.39%），相同约 499.57MB 压实输入的 CPU 63.044→64.085 秒（+1.65%），flush CPU 4.971→4.871 秒。

因此只补验负项，没有重跑点读或扩展性能矩阵：固定单核、一次全扫描预热后的正向扫描为 3.344M→3.346M key/s（+0.05%），原下降未重现。逆序、相同新副本的未分隔纯写删复核仍见 Delete −4.24%，没有以“源码未改”直接判通过。随后在每个写线程固定 CPU、Put drain 完成后再 Delete 的控制条件下测量，Put +2.18%、Delete +1.62%；Delete 每操作指令 −2.47%、周期 −2.63%。该条件下没有复现下降，说明需要区分后台重叠和调度，不能据此单独确定某一种原因，也不声称原两次负差异不存在或所有条件绝对零回退。Linux 硬件计数仅在测试工具显式启用，生产代码没有新增计数或维护。

最后补验原连续 Put→Delete→drain 流程，保持后台重叠，双方固定相同 CPU、使用相同活动 DB 路径的同源副本：Delete 565,621→566,222 key/s（+0.106%），CPU −0.086%、指令 +0.461%、周期 −0.035%，原删除下降未再复现；Put +16.60% 不归为读优化收益，drain 37.121→36.875 秒。该补验没有用分阶段负载替代原连续负载，所有原负差异仍保留。

最终保留两项实现；原轮、保护复核及分阶段诊断均归档，未提交。详见 [追加验收记录](../bench_logs/index-wbwi-latest-20261025/summary.md)。

# Delta CF：按 offset 定位、片段执行与批量消费的性能设计

日期：2026-10-29。状态：待实现设计。本文为唯一方案入口，整体重写，尚未取得实测收益。本轮只依据本地 GaussDB 接入参考代码及 RocksDB 源码修改本文，不修改生产代码、access，不运行测试，不访问网络或真实 OBS，不提交。

## 1. 性能目标与确定选择

**把 Delta 组织成 CU 内的稀疏 offset 空间，常见 COPY 数据直接按页内位置寻址；版本和消费按原批次/片段共享；读取以 CU 计划串起内存页、SST 块和精确消费，并将完整消费证明汇总为 CU 屏蔽、内存退休及条件性整文件退休。增加少量页级、原批次级和热点文件范围级信息，换掉逐键比较、重复事务查询、墓碑展开与重复源定位。**

性能是最高优先级。只计功能、空间变小或大 O 改善均不足以接受实现。新结构必须减少真实工作；退化部分重设计或删除，不能用后台释放收益掩盖高频入库、merge 或清理变慢。

| 本版确定的组成 | 职责 |
| --- | --- |
| 有序 CU 目录 | 原 CF 内按 CU 定位与宽范围遍历，批次缓存当前 CU |
| 稀疏 offset 目录 | 替代 CU 内全 key 比较树的高层搜索，直接定位有关 offset 页 |
| 单份自适应记录页 | 普通连续数据用短偏移；复杂事件/版本只影响所在页 |
| 共享版本描述 | 在确切原 sequence/发布映射上按组复用不可变事务终态 |
| 聚合精确消费树 | 原 TxnDelete 的压缩表示，批量安装并直接形成 xmax |
| 有界 CU 文件/块范围缓存 | 原 Version 下复用热点 CU 的磁盘源定位，不展开全局 CU→SST 图 |
| 可选 SST 连续块组摘要 | 给重复 CU 扫描提供已定位锚点，未命中时直接原生路径 |
| CU 完整消费摘要/barrier | 在确切消费范围与原版本条件上做整代/整段屏蔽，复用同一消费事实 |
| 生命周期分配与内存预算 | 小 CU 按需、活跃页批量分配、已消费页及时退役，限制无效保留和缓存膨胀 |
| 条件性整文件退休 | 文件全部内容均无保留依赖时沿原 Version 生命周期删除，不拆 SST 数据块 |

不增加每 key 的 owner、CSN 指针、第二索引、统计旁路或回收计数。允许非 per-key 空间增长，不等于允许独立后台维护、第二次全量扫描或隐藏额外 I/O。元数据仅在原批次、页创建/分裂、文件生成和读计划边界处理，仍纳入性能账。

## 2. 从源码得到的负载与成本边界

### 2.1 实际接入流程

```mermaid
flowchart LR
    SQL["COPY / SQL 行"] --> WB["TxnPut → 原写缓冲"]
    WB --> PUB["原显式 flush / 发布"]
    PUB --> MEM["Delta 内存记录与版本"]
    MEM --> SST["必要 flush → 原 CF SST"]
    MEM --> SCAN["按 CU 的 AllVersions merge"]
    SST --> SCAN
    SCAN --> U["上层构建 CU / 更新相关表"]
    U --> DEL["精确 TxnDelete 源 key"]
    DEL --> CS["压缩消费 / 原发布"]
    CS --> SCAN
    CS --> FREE["原条件允许后的正常释放"]
```

| 本地源码事实 | 设计结论 |
| --- | --- |
| MultiOpr 连续 TxnPut，由最后一条等原边界要求显式发布 | 不改 access，复用现成批次；小批和单行照常完成，不等待凑 CU |
| BeginTransaction 设置 snapshot、protection=8 并 DisableIndexing | 保留原保护；不把默认路径“去掉 WBWI”当作收益 |
| key 包含 dbid/relid/cuid/offset/event | CU 分区，offset 路由，event/内部版本精确定位；不解析 SQL value |
| CU merge 用 AllVersions，TID 定位有 CU+offset 边界 | 同一 offset 目录服务批量扫描和点范围访问 |
| insert merge 保存 tids/seqs 后精确删除；update/delete merge 清理实际记录 | 精确消费通用，但不证明整个 CU 连续、完整或只有一个 event |
| 在途 insert/update 可使 merge 停止，Delete 状态影响 xmax | 不能冻结 Dirty 或把消费折叠成不可见 bit |
| 同 CU 可跨多个 memtable、SST、level 和介质 | 索引不消除必要来源，读计划必须绑定原视图 |

目标编码为 `dbid[4]/relid[4]/cuid[8]/offset[4]/event[8]`，CU 前缀 16B，user key 28B；只在 codec、bytewise 顺序及无不兼容 timestamp 等条件确认后使用专用表示。原 internal sequence/type 不等同于 event、XID 或 CSN。

### 2.2 真正可以减少的工作

本地 `AllVersionsIteratorForDelta::FindValidImpl` 逐内部记录解析 key、检查范围、查询 CSN，遇到 Delete 后保存 key，再关联 Put 的 xmax；`MemTable::Add` 则编码完整记录并经 MemTableRep 安装。主要机会是省掉这些过程中的重复查找、状态查询和墓碑中间表示。

上层仍逐行序列化、调用 API、处理返回及更新其他 CF；WAL、原保护及应返回的数据仍有成本。原生已有顺序 hint、arena、Slice 返回、块缓存和预取，不能冒称为本设计新增收益。

## 3. 总结构：一个索引体系，四种执行粒度

```mermaid
flowchart TB
    API["原 Delta CF API / 原事务与发布"] --> CU["每内存代有序 CU 目录"]
    CU --> C["CuState：一个共享状态"]
    C --> R["稀疏 offset 目录"]
    R --> D["连续页：16 位偏移 / 可证明的定步长"]
    R --> G["复杂页：32/64 位位置项 + 有序事件/版本"]
    D --> P["唯一 native entry / payload"]
    G --> P
    C --> X["聚合精确消费树"]
    C --> V["原批次/片段级版本描述"]
    X --> FENCE["完整消费证明 → CU barrier / 退休候选"]
    READ["CuReadPlan"] --> CU
    READ --> HC["有界热点 CU 源缓存"]
    HC --> VER["原 Version：文件范围 / 文件身份"]
    VER --> SI["原块索引 + 可选连续块组摘要"]
    SI --> BC["CUBlockCursor → 原 data block reader"]
    BC --> LOC["原 file ID 路由：缓存 / 正确介质"]
    FENCE --> RET["页/代正常释放 + 条件性整文件退休"]
    READ --> OUT["原 Get / Iterator / VersionEntry"]
    P --> OUT
    X --> OUT
    V --> OUT
    BC --> OUT
```

执行粒度分别是：原写批安装、页/片段读取、精确集合消费、不可变终态组解释。数据与事务权威仍是原逻辑写、CSNLOG、SuperVersion/Version；新增描述只能引用或无损组织，不能另建事务发布序列。

“单份”表示每条逻辑记录只有一个主索引归属：连续页升级后旧索引被替代；压缩 Delete 不再保留完整墓碑树；缓存不是权威数据，不把一次发布留成一个永久独立 stream。

## 4. CU 和 offset 目录

### 4.1 CU 状态允许小幅增大

保留单一有序 CU 目录，key 与状态 ID 槽按 24B 预算；不另存哈希表和排序副本。CuState 目标从极限压缩转为一个约 64B 的状态，容纳 offset 根、当前页提示、消费根、payload 池、版本描述入口和结构协调信息。字段应按实际实现核算，不预填无用途状态。

目录加 CuState 的摊销目标约 **96—128B/CU/保留内存代**，相对更紧的 32B 状态方案增加约 32B/CU。首个页、slab 尾部、共享池和实际子结构另计。目标是用这点空间减少热路径间接访问，不追求最小 sizeof。

同 CU 在 T 个未释放内存代存在就计 T 份；SST-only CU 不分配永久内存 CuState。按批次复用当前 CU，缓存必须受原代引用保护，CF drop/recreate 与退休后不可复用裸 ID。

### 4.2 offset 高位直接路由

以 256 个 offset 为一个逻辑窗口示例：`window = offset >> 8`，`local = offset & 255`。高 24 位使用路径压缩的稀疏 radix 目录，只为实际范围分配节点；有序子槽/占用信息针对页，不是每 key 的 live bitmap。

首次定位经过固定宽整数的有限层目录，连续安装/扫描缓存当前页。不能为每 CU 预分配 2^24 个窗口指针，不能按空 offset 空间扫描。稀疏页有序后继由主目录提供，不另建一张全行扫描表。

256 是初始局部性参数，不是语义或上层 CU 大小。一个逻辑窗口可以用有界有序子页表达变长记录；复杂数据量增加时在这一主结构内分裂，不形成需要读时归并的无序 lanes。

极小 CU 从内联小表示开始，达到现有插入所需容量再建目录；新页的路径/分裂是主索引自己的更新，不增加独立维护线程或第二遍排序。稀疏跨度、节点空置和单行 CU 的实际代价必须单列。

## 5. 记录页：更强的直接寻址，复杂性保持局部

### 5.1 三种互斥表示

| 页格式 | 适用条件与寻址 | 位置空间与执行 |
| --- | --- | --- |
| 连续短偏移页 | offset 连续、一个 event、每 user key 一个内部记录，原 entry 不改 | local ordinal → 16 位偏移 → 所属 payload 窗口，省完整 key 二分 |
| 通用有序页 | 稀疏、乱序、多 event、多内部版本或大地址域 | 在目标 offset 页内按 event/sequence/type 有序定位，32 位位置为主，必要时宽引用 |
| 可证明的定步长页 | 连续性质成立，现有物理记录分配已为固定 stride | 地址由 base+ordinal×stride 直接计算，可省位置数组；不是默认格式 |

短偏移页中的原记录仍保留完整 native key/内部版本/value，避免每次返回时重建 key 或复制 value。16 位只在所属地址窗口可表达时成立；不为凑 64KiB 空间强制复制、填充或扩大 value。

payload 窗口从公共池按实际批次/页需求取得，小 CU 不预占 64KiB。窗口耗尽可在同一有序窗口结构内分裂或采用通用位置表示，不能截断地址。大记录使用明确 extent；不能为了短引用加入逐行 owner 表。

### 5.2 只做局部主索引转换

当前页性质在创建/原安装上下文确定，不为每条记录维护多套候选编码或动态统计。插入时沿原索引必需的 key/版本比较发现该表示已不能容纳，才局部转成通用页；只移动位置引用，不搬 payload、不转换整个 CU。

一个页的格式只向通用方向推进，不来回转换。转换替代主索引原有的局部分裂/重组工作，成本必须实测；不能称它为零维护。若单次异常使转换成本压过收益，应让该类批次直接使用通用页，不保留额外例外树。

定步长只利用已有的确定布局，不添加逐行 stride 探测、封口全页校验或 value padding 任务；没有这一证明就用短偏移/通用页。不通过封口后重新编码来追求零位置项。

### 5.3 页级属性支撑读取

页头预算约 48—80B，包含 offset 边界、模式、位置/数据池身份、发布端点及可选版本/消费描述 ID。只有页确实同 event/版本归属时才共享，混合页不靠错误推断省判断。

普通页打开时选择专用 reader，循环内直接推进 ordinal/位置，不逐行查格式/全局状态。通用页保留精确版本处理。16B CU 前缀从索引比较中剥离，完整记录字节仍可直接返回。

## 6. 并发写入、安装与发布

### 6.1 将 CU/页定位提前到分配之前

`MemTable::Add` 已持有 key、sequence、type 和 encoded_len；专用分支应在分配前确定 CU/offset 页和合适的地址窗口，再完成同一 native 编码/保护并安装位置。不能等 `MemTableRep::Allocate(len)` 后又为查找 payload 归属增加 per-key 反向表。

WriteBatch decoder / MemTableInserter 沿一次原批遍历复用 CuInstallContext，保留原 sequence/sub-batch 和每 key 保护。不得再扫描一遍 WB 来搜集路由信息，不改变上层显式发布，也不等待凑页。

```mermaid
sequenceDiagram
    participant A as 原接入
    participant W as 原写缓冲 / WriteImpl
    participant I as CuInstallContext
    participant M as offset 目录与唯一页
    participant P as 原 PreRelease / 发布
    A->>W: 原 TxnPut 与原显式 flush
    W->>I: 逐原操作解码，sequence/sub-batch 已确定
    I->>I: 复用 CU/窗口，选择当前页
    I->>M: 分配、原编码/保护、安装位置
    M-->>I: 完成或原错误
    I->>P: 完成记录、消费、版本描述的可读依赖
    P-->>A: 原顺序发布和返回
```

### 6.2 页并发协议

单个连续页只在已有安装协调能够保证连续完成时使用单追加端点；不能让独立 writer 预占洞，然后让新协议等待洞补齐。冲突/乱序按通用页处理，不增加 writer lanes。

已发布的短偏移槽不移动，记录与槽完成后 release 发布端点，读取 acquire。稳定页直接推进；活跃页按原可见性要求观察局部变化。

通用页采用页局部写协调及合法原子槽/受保护映像；禁止普通字段 seqlock 的数据竞争，禁止跨用户 API 持有阻塞 writer 的读 latch。结构变更先保证后继可达，再发布父/根，旧读通过原 guard 保持描述有效。

模式切换必须保留并发未完成插入：稳定描述发布新根后，旧安装上下文按其代号验证并将同一记录位置恰好一次登记到正确表示，必要重试只处理引用，不复制 payload、不另挂一个待归并源。读者只取得原流程允许发布的数据；不能靠等待所有 writer 补洞完成格式切换。该协议须与原重复 internal key 契约一起验证。

Next 仅在相关并发变化时重定位，不能每条从根查找。不能把 Dirty 所允许的并发观察冻结为一次页拷贝。所有重试、页复制、竞争和转换成本进入门禁；不合格先改协议，不以正确性需要为理由保留低性能实现。

## 7. 共享版本描述：把事务解释从每 key 提升到原批次/片段

### 7.1 描述与权威

新增 VersionSpan 描述预算 48—64B/实际可共享原批次或 sequence span，包含精确归属范围、原发布身份、状态和必要生命周期信息。CU/页对描述的链接按交集计量，不为每行增加一个指针。连续页直接在页头保存描述 ID；混合页不能假装共享。

只对有足够原批次/片段共享度的组建立描述，利用原 batch 数量与页已有记录数在边界判断；小事务或 T 接近 N 时继续原状态路径，禁止退化成新 per-key 状态表。初始准入阈值可从 32 条同归属记录起验证，属于待测参数，不是固定语义。

描述不是第二份 CSNLOG。in-progress/committing 使用原查询；只有原状态更新成功、原终态统一发布依赖完成后才提供可复用终态。某个 sequence 已 committed 不证明其他页/sequence 都完成，失败或部分写入不得启用组终态。

### 7.2 执行收益

同页/片段已知使用一个可共享终态时，reader 取得一次原终态，后续直接生成所需 xmin/xmax/类型，不逐行查全局缓存。对混合片段只复用确切版本组，其他版本照原处理。

保留原 snapshot、command sequence、prepare、自身写和 AllVersions oldest_lsn/历史边界；描述失效或不能证明时在原读边界使用原判断。不冻结 Dirty，不凭 CU 归属跳过状态变化。

## 8. 精确消费：安装更少、读取直接使用

### 8.1 私有构建和聚合

原 TxnDelete 输入就是全部删除事实。连续同 event 用跨固定桶边界的 run，密集散点用局部 bitmap，稀疏/小批用列表或原生表示；保留精确 key、原操作顺序、重复 key 与 sequence/sub-batch。CU 相同不证明同事务，offset 首尾不证明无洞。

每 CU 一个聚合消费根，按 offset 的不重叠单元组织 event 集合及有序删除历史；相同模式可合并，重叠只拆有关单元，历史可共享。不按发布批次挂独立永久 stream，不保留完整墓碑树加另一份压缩副本。

run 不被强制按 256 个 offset 的数据窗口切碎。消费游标与数据页在扫描时相交，保留跨页压缩收益。输入 D 仍至少 O(D)，安装主要按实际单元 q 及被触及历史处理；高熵表示不合算则直接原生，不同时构建几套共享索引。

### 8.2 页级精确覆盖提示

允许在确切被一个消费跨度完整覆盖的简单页上保存 8—16B CoverageHint，指向消费版本及对应关系。它仅缓存可证明的页级匹配，避免同一页每条记录重新搜索消费树；不是 per-key live bit，也不直接证明可回收。

只在原消费安装或必要扫描已经确定关系时生成，按实际受影响页处理，不另扫全部 CU。事件或内部版本关系不统一、存在洞、来源不完整时不用提示，沿聚合消费游标精确处理。提示带原读/版本适用条件，不能对旧 snapshot 或在途状态误用。

### 8.3 AllVersions 直接产生 xmax

```mermaid
flowchart TD
    O["打开 CU 原读视图与有关源"] --> P["定位页/块，选择专用 reader"]
    P --> V["读取原 Put 版本组"]
    V --> C["页覆盖提示或精确消费游标"]
    C --> T["共享终态描述或原动态查询"]
    T --> E["原 VersionEntry：key/value/xmin/xmax/类型"]
    E --> N["当前页内推进，边界再切换"]
    N --> V
```

省掉仅作为关系输入的墓碑展开、保存 last key 和重复解析，不省掉必须返回的 Put 版本。多次 Delete/Put 仍按原 internal 顺序找到对应关系，不能只取最大 CSN。

普通 Iterator 需要逻辑 Delete 时逐次生成原事件，不永久展开；无匹配 Put 的 Delete 仍可能遮蔽旧源或携带必要状态/错误，不擅自丢弃。消费解码、事务状态和读取错误必须传播。

第一阶段保留原逐键 WAL/WB，先降低安装/内存/merge 成本；不把日志和 CRC 字节下降计入收益。压缩持久化见第 11 节。

### 8.4 整 CU 屏蔽与 barrier：精确消费证明的汇总

整 CU 屏蔽指对一个确切消费代/范围的整体跳过，不把 CU ID 当作永久删除标志。记录 `CF+CU、消费代/来源边界、消费发布版本、完整性证明引用`，预算约 32—64B/实际保留摘要；保留历史按原读者需要计量，不给每 key 加标记。

证明必须来自同一精确消费集合与实际记录范围：在已知 CU 页/代关闭边界，全部相关 key/event/内部版本的消费关系已完整覆盖；对应事务已按原流程生效；摘要不覆盖新写入/新代。扫描提前停止、只见当前 key、offset 首尾或旧来源缺项都不构成完整证明。不能因为第一次遇到一个 TxnDelete 就建立整 CU 阈值屏蔽。

建立摘要利用原消费安装和已有页/版本边界，不重新扫描全库，也不维护另一份 live 图。不能证明时保留精确消费快路径，该 CU 不建立 barrier。

| 使用方式 | 生效条件 |
| --- | --- |
| 普通 Get/snapshot 扫描整体跳过旧代 | 该读者按原 snapshot/command sequence 规则确实看到完整消费，且摘要覆盖目标来源 |
| Delta AllVersions | 默认用摘要和精确消费生成 xmax；只有原接口本来允许省略该代历史时才整体跳过，不擅自丢 VersionEntry |
| 后续新写 | 在边界之外继续正常可见；同 CU 新 event/新代不能继承旧屏蔽 |
| 内存/文件退休 | 还需所有保留读、prepare/恢复与实际引用都允许，不以“某新读者看不到”直接释放 |

CSN 与 RocksDB sequence 各有职责，不能互相比较替代。GDCT 的读条件形如 reader CSN 超过 publish CSN 且 row CSN 早于 scan 门槛，但该阈值本身不证明删除集合完整。本方案只在精确覆盖已成立后使用类似可见性摘要；sequence 冻结/重写、跨代混合无法保持来源身份时不得据旧边界误屏蔽。

barrier 是同一消费事实的可重建摘要；若其存在只是加速，丢失后可回到持久精确消费。若要进一步裁剪原消费或依赖摘要退休文件，证明/边界及所需消费依赖必须先纳入原 VersionEdit/checkpoint 闭包，不能留下仅 RAM 的恢复依据。旧读仍需精确版本关系时不能提前删除精确表示。

## 9. CuReadPlan 与有界源缓存

### 9.1 原读取上下文统一执行

CuReadPlan 包含原 SuperVersion/Version 引用、CU/offset-event 范围、有关内存页、文件/块游标、聚合消费、当前版本模式。普通 Get 定位目标版本；TID 范围可直接找到 offset 窗口；宽扫按有序 CU 和窗口推进。

返回的 key/value 保留原 Slice/PinnableSlice 生命周期；完整 native entry 使普通结果不需额外 value 复制或 key 重建。

只有实际有消费的 CU 才建立消费游标，只有已证明共享状态的片段才用组 reader。页内不查全局 generation、owner map 或源缓存；CF/代能力在打开/安装上下文确定。

### 9.2 热点 CU 磁盘源缓存

新增有字节上限的 CU SourcePlanCache，key 包含原 Version 的不可复用身份与 CU，value 为该 CU 已验证的文件/索引锚点和范围。只缓存磁盘源；每次打开计划仍从原 SuperVersion 取得必要内存代，不能用旧列表漏掉新发布来源。

缓存项预算约 96—128B/热点 CU 根，来源范围约 32—64B/实际热点 CU-文件块组。它不含 per-key 对象，不全库预建。与已有 cache 共用进程级容量管理，按实际字节 charge，不在每个 bucket/DB 预留一整份固定缓存。

缓存不独立 pin 旧 Version 或 payload，只保存不可变身份/锚点；读计划先取得原 Version 引用并验证身份，再复用。失配直接从原范围选择重建，检查发生在 Seek/打开计划，不能每 Next 对账。

默认惰性建立，文件安装只利用原 Version 身份使旧项不可误用；不遍历全部缓存做更新，不新增后台目录维护。没有重复 CU 查询时不应承担持久建图成本。

## 10. SST：从原生有界扫描提升到可复用块锚点

### 10.1 最小能力始终可用

同 CU key 在符合条件的单 SST 中连续。原 Version 以 CU 范围枚举文件，原 block index 定位边界，CUBlockCursor 复用实际 index/data block reader、缓存、校验、解压和预取。

单 CU 可跨同层多个文件；L0 重叠、旧版本及跨 CU 的范围墓碑照原规则参加。不能使用点查每层单文件假设。separator 不等于实际末 key，混合边界块读取后精确过滤。

### 10.2 连续块组摘要，换掉重复根搜索

在 SST 生成的现有块边界，利用当时已有的首/末 key，记录连续物理块组的 CU 范围和原索引锚点。纯 CU 相邻块用一个 run；混合块用保守首末 CU 范围。单 CU 文件可直接利用原文件界限，无需额外摘要。

一个组的预算为 32—64B，按实际字段/压缩核算；不是每 CU/每块都一个对象，更不是每 key 一项。不枚举混合块中全部 CU，不增加逐 key 成员哈希更新。组摘要缺少精确成员时只用于候选缩小，不能制造假阴性。

摘要与原文件索引/属性共同登记，无独立网络 sidecar。根/小摘要可随原文件元数据持有；大分组索引随原索引页缓存。不为一次冷查询额外请求一个摘要：未驻留或不能直接取得时，走原块索引；从已有实际索引访问建立锚点供后续复用。

限制生成时摘要总字节和缓存字节。若混合/短块组太多，将有关范围合并为“不确定组”并回退原块定位，不能把额外索引膨胀转嫁给元数据 I/O。初始生成预算可从每文件数 KiB 验证，不能按行数无限增长。

### 10.3 查询接口与锚点使用

| 能力 | 常见执行 |
| --- | --- |
| LocateCUBlocks | 命中已验证源计划/组锚点直接打开有关索引位置；否则原文件范围和 index Seek |
| SeekCUKey/OffsetEvent | 内存直接路由 offset 页；SST 在有关块组内调用原精确 key Seek |
| Next/PrevCUBlock | 原 index iterator 前后推进，不生成全块数组 |
| ReadCurrentBlock | 读现有 block cache 或权威路由确定的介质 |
| ScanCU/ScanCURange | 共享内存、消费与磁盘来源，保留原版本合并和错误 |

锚点应使用不可变文件身份、索引分区/entry 位置和必要边界，不存易失效裸 cache 指针；只有 ordinal 而无直接索引能力时不能宣称跳过原索引搜索。

数据、持久消费和范围墓碑是不同读取通道：只有摘要证明某通道完整时才排除该通道，不能因“无该 CU 的 data block”就跳过必要 Delete/范围墓碑。

缓存命中真正减少重复文件枚举、索引根/分区搜索和初始化；只换接口而仍重复执行原 Seek 不算收益。首次冷扫不承诺优于原生。

### 10.4 介质与范围

文件选中后通过现有权威 file ID 路由一次确定介质，不先试 OBS 再试本地。合法边界候选无匹配 key 与错误介质试读不同；摘要不能保证任意混合块零假阳性。

预取限制在实际相邻块及原预算，不拉整个远端 SST。增加的元数据不维护第二份介质位置，迁移不逐 CU 更新。

### 10.5 条件性整文件退休

增加整文件退休能力，复用 CU 完整消费证明、文件内容摘要和原 Version 引用，不引入块打洞、块退休 mask 或部分 SST 重写协议。

优先支持单 CU/少量已知 CU 的文件。文件原范围能证明单 CU 时复用已有信息；少量 CU 混装时仅在原输出已提供 CU 边界的情况下保存有界的确切 owner/来源摘要，不加逐 key 成员表，也不回读 SST 发现成员。只知道最小/最大 CU 或混合块保守范围，不能证明文件所有内容都已消费。

退休准入要求：文件全部 Put/内部历史均在有效消费证明内；未完成事务和保留历史不再需要；文件内的 Delete、压缩消费、范围墓碑等不再遮蔽其他仍存在来源，或必要依赖已由同一原安装流程承接。文件仅“数据区全死”不够。

完成持久化证明与原原子 Version 安装后，将文件从新 Version 移除，再由原 obsolete-file 流程等待旧 Version、迭代器、checkpoint/备份持有等实际引用解除后删除。全死文件可省读内容和重写；引用未解除前仍计真实占用，不能提前宣称释放。

候选只在消费提交、保留边界推进和有关文件安装/引用释放时合并，不每行更新全局文件计数、不轮询全库。成员不完整或混合文件有活记录时回到原 compaction，不为追求退休新增一轮大规模局部重写。

生成 SST 时，大 CU 可在接近原目标文件大小的自然边界对齐；小 CU 仅有限成组，不强制一 CU 一文件，不把历史文件重新切一遍。冷热/生命周期混装所造成的保留放大计入结果。

## 11. 持久消费、checkpoint 与恢复

压缩消费保存在原 CF 的 SST 内专用表示，在 TableReader 打开时识别格式；不能只实现 RAM 压缩或另建业务 CF。记录保持 native entry，消费与可选块摘要分别有明确文件格式标识。

| 入口 | 必须完成的闭包 |
| --- | --- |
| 文件范围/摘要 | 最小最大 key 覆盖全部逻辑 Put/Delete；块摘要的完整性按通道表达 |
| Get/filter | data Bloom negative 不能排除压缩消费区 Delete；纯 Put 文件不增加必读消费区 |
| 普通 Iterator | 按原 comparator 输出必要逻辑 Delete，无永久常驻展开 |
| Delta AllVersions | 用消费关系产生原 VersionEntry，保留在途及错误语义 |
| flush/compaction | 原快照/输入覆盖规则，必要消费继续遮蔽旧源；只有已有可丢弃证明时省 payload 输出 |
| Version 安装 | 同一原 VersionEdit 登记文件及所需索引/消费依赖，无第二发布序号 |
| checkpoint/WAL 截断 | 记录、消费、事务状态与 redo 边界完整持久后才能裁剪依赖 |
| replay/reopen | 原 WAL 写重建相同索引；持久消费可直接查询，不强制展开成逐行树 |
| 旧 SST/外部 ingest | 使用其实际格式及原索引，缺少新摘要不等于没有数据或 Delete |

不能为获取“可丢弃”收益额外全量预扫；复用原必要版本处理或页级确切关系。任何摘要都不能替代原事务发布、snapshot、savepoint、prepare/commit 和恢复证明。

## 12. 按 CU 生命周期分配、释放与控制峰值

### 12.1 生命周期与可调分配粒度

```mermaid
stateDiagram-v2
    [*] --> SmallCU: 首次实际输入
    SmallCU --> ActiveCU: 原批次需要更大容量
    ActiveCU --> MergeCandidate: 原 merge 调度/稳定片段
    MergeCandidate --> PartlyConsumed: 精确清理已提交
    PartlyConsumed --> FullyCovered: 已证明当前代完整消费
    FullyCovered --> Retained: 旧读/事务/恢复仍需要
    FullyCovered --> Reclaimable: 原保留依赖已解除
    Retained --> Reclaimable: 保留边界推进
    Reclaimable --> Released: 索引与借用引用解除
    Released --> [*]
```

这是物理数据代/片段的生命周期，不是禁止同 CU 再写。后续同 CU 写入另有当前页和明确来源边界，与正在消费/保留的旧代共存；不能把 logical CU 的一次 merged 标志永久作用于未来数据。

| 阶段 | 分配与组织 | 释放/压力行为 |
| --- | --- | --- |
| 很小 CU | 内联目录与共享池小块，按实际输入分配 | 不为每 CU 预留大 arena、64KiB 窗口或线程数组 |
| 活跃 COPY | 在原批次内按实际记录大小选择页/窗口，复用当前分配上下文 | 批量分配降低 allocator 成本；未用尾部按字节统计，不无限保留 TLS 小块 |
| 等待 merge | 封口的是确定片段，不是整个 CU 的未来写入 | 页模式稳定，不因等待消费预建额外索引或复制数据 |
| 部分消费 | 保留必要数据，精确消费/覆盖摘要共享 | 仅有关 CU/页候选；不按每 Delete free，不强制为腾空间复制活 value |
| 完整消费但历史必要 | 尽量只保留必要数据及共享元信息 | 区分逻辑消费、必要历史、当前借用与无关 arena 保留 |
| 符合退休条件 | 先解除可解引用依赖，再等待当前借用 | 释放 payload、已无用位置页和历史描述，再按实际字节归账 |
| SST-only/无其他依赖 | 不保留永久内存 CuState | barrier/消费按恢复与遮蔽需要存在，不能只剩空目录无限增长 |

小块可共用物理 slab，但必须支持块/槽回到池中；共享 slab 未清空前仍可能保留物理页。分配器 free 不等于 RSS 已下降，应同时报告有效占用、池保留和进程实际驻留。大页只在确实有批量数据时建立，不能用峰值预留换表面吞吐。

### 12.2 真正解除整代 payload 拥有关系

payload 唯一。原 SuperVersion 可以持有代元数据，不能仍由不可拆 arena 无条件拥有全部 payload。稳定页描述及独立 fence 必须允许先判断退休，再访问数据；旧根不得先解引用释放后的记录。

reader 在页/块边界保护必要依赖，页内不逐 key 增减 owner/refcount。分裂可共享旧块，不为短引用或回收边界搬 value。共享块保留放大、页依赖集合和当前 borrowed Slice/PinnableSlice 都计量；旧读合法 reseek 所需历史不能删除。

整 CU/代摘要只在其原读语义允许时帮助整批解除依赖。完整消费不能替代 snapshot、prepare、AllVersions oldest_lsn、恢复和物理引用条件。普通读屏蔽、原允许丢弃、实际释放分成明确步骤。

### 12.3 预算、滞留与压力兜底

复用原 write buffer/内存预算框架，记账覆盖 payload、索引、消费、版本/屏蔽历史、未用尾部、当前借用、退休待释放和必要 staging；缓存也按真实 charge 受进程级上限约束。按原分配/批次边界检查，不新增每行全局空间原子量或全局锁。

达到压力时依次做有明确收益的动作：回收已经证明可释放的页/代；淘汰可重建的源/块范围缓存及池空闲容量；按原流程将仍必要的内存来源 flush 到本地优先介质/容量不足时远端；最后使用原预算背压，不另开无界内存缓冲。

flush 完成不自动解除旧 memtable 的所有引用。实际借用的内存须等使用者退出；若某旧 source 未来仍可合法 Seek，则要保留它所需数据，或先完成等价的文件后备来源切换后才能释放内存。该切换若实现，必须保留原 key/版本、source identity 与结果寿命，不能只改一个指针假称解决。未实现时 pinned 字节如实计入，不能把“已经落盘”当作 RAM 已释放。

不可回收字节必须能归因到具体保留代、长读、prepare、借用或原引用耦合。无界历史读、硬 RAM 上限与永不背压不能同时无条件保证；设计要消除无关保留，并把确有需要的历史与可释放膨胀区分开，不能用超额分配掩盖。

本地容量按真实仍存在的文件字节决策，不估算、不预留、不等待清理；旧 Version 文件及迁移临时副本未释放仍计空间。并发无预留输出可能超过多个 SST，不能保证只超一个。

## 13. 理论复杂度、空间和收益边界

### 13.1 工作量

C 为单内存代 CU 数，h 为 offset 目录实际层数，u 为目标复杂页的事件/内部记录数，P 为应返回 Put 版本，D 为逻辑 Delete 输入，q 为消费单元，T 为可共享终态组，S 为必要来源数。

| 操作 | 结构目标与限定 |
| --- | --- |
| 首次 CU 定位 | O(log C)，批次缓存 |
| 连续页 Put/Get | 目录 O(h) 后页内 O(1)；命中当前页时直接定位，仍有原保护/版本工作 |
| 通用页定位 | O(h + log u)，不把整个 CU 都升级为全 key 搜索 |
| 内存顺扫 | 定位 + P + 必要页/消费/动态版本处理，不扫空 offset 域 |
| 批量消费 | O(D) 输入 + 有关单元/历史修改，q 小时省节点与安装，不对复杂重叠报 O(q) |
| 磁盘 CU 冷定位 | 原文件范围及索引成本，不加必读摘要请求 |
| 磁盘 CU 热定位 | 验证原 Version 身份 + 命中的必要来源/锚点，实际读块仍保留 |
| 跨源 merge | 保留 S 个有关源的必要合并，不能省略来源因子 |

固定宽 radix 的有限层不意味着任意分布固定低延迟。稀疏节点空置、复杂页、强竞争、格式转换和共享状态命中都必须实测。

### 13.2 非 per-key 空间换取什么

| 元数据 | 初始预算 | 用途与限额 |
| --- | --- | --- |
| CU 目录/状态 | 约 96—128B/CU/保留内存代 | 一份根和执行状态，避免热路径多次间接访问 |
| 页头 | 约 48—80B/实际页 | 格式、地址、边界与原发布端点 |
| VersionSpan | 约 48—64B/可共享组 | 少查重复终态；低共享度不建立 |
| 页覆盖提示 | 8—16B/实际适用页 | 省页内重复消费搜索；非回收证明 |
| CU 完整消费摘要 | 约 32—64B/实际保留代或发布点 | 共享精确覆盖与版本，不建立 per-key barrier |
| 少量 CU 文件 owner 摘要 | 按实际 owner/来源、每文件有界 | 只用于能完整证明的整文件退休，复杂文件回原流程 |
| 热点 CU 源根 | 约 96—128B/缓存 CU | 原 Version 下复用磁盘来源 |
| 热点来源范围 | 约 32—64B/实际缓存块组 | 可直接复用的索引锚点；按字节淘汰 |
| SST 块组摘要 | 约 32—64B/连续组 | 合并不确定组和生成字节限额，缓存不强制常驻 |

以上为字段预算，非实际 sizeof。CU 多代重复、原批次与 CU/页的链接交集、节点空槽、barrier 历史、文件 owner 交集、旧读、构建临时空间和 allocator 碎片另外计入。源缓存与摘要共用进程级实际配额，不按 DB/bucket 预占。

连续短偏移页满 256 条时，位置项 2B/key，页头约 0.19—0.31B/key，加上目录、空尾、共享描述后核算总量；低占用不能沿用满页报价。通用位置至少 4B，加有序页占用/分隔开销。定步长可以没有位置数组，但该条件不保证普遍存在。

原 skiplist 链接预算约 10.7B/记录，仅是索引部分；entry/value、WB/WAL、事务和缓存仍在。对大 value，仅缩小索引不会等比例减少总 RAM 或提升总吞吐。

SST 原 block index 全驻留仍需计：普通 binary index、无 first key 时可先按 32—64B/数据块规划，文件/分区/cache 对象另计，非实测或上界。每块 20 条实际记录的示例：4000 万保留记录约 61—122MiB 原索引主体；上层累计 4000 万 SQL 行不等于同时保留这么多物理版本。

### 13.3 性能收益必须能拆解

主要希望将昂贵的逐键比较/树跳转变为直接 offset 寻址，将大量可压缩 Delete 安装与墓碑解释向 q 收敛，将可复用 CSN 查询向 T 收敛，并让重复 CU 查询复用来源/块锚点。仍处理 D 个真实输入、返回 P 个必要版本和读取应读数据。

不能把整个 SQL/COPY→merge 生命周期写成 O(T+q)，也不能仅因单组件更快承诺端到端倍数。上层、其他 CF、WAL/保护和数据 I/O 的占比会限制收益。全部元数据维护、转换、读匹配、缓存 charge 和后台 CPU 必须计回最终结果。

## 14. 高频路径预算与否决条件

| 路径 | 应执行 | 不得叠加 |
| --- | --- | --- |
| 普通连续 Put | 原编码/保护、缓存 CU/页、位置安装、原发布 | 查消费树、全局 owner/CSN 表、逐行统计旁路 |
| 无消费 CU merge | 必要源、页/块推进、原动态判断或确切终态组 | 空消费 wrapper、其他 CU 状态查询、每行源缓存校验 |
| 有消费 CU merge | 精确消费游标/提示与记录共同推进 | 完整原墓碑循环后再查新消费树 |
| Get/TID 范围 | 目标 offset 页或有关磁盘块，必要版本/消费 | 扫完整 CU、双重定位、额外 sidecar 请求 |
| flush/replay | 原必要输入遍历及边界内元数据 | 重新扫描 WB/全 CU 建目录、强制常驻展开消费 |

不合格实现包括：每条新增 owner/refcount、永久双份主索引、无界 run/版本批次读源、每 Next 从根重查、为压缩复制 payload、在途状态被错误缓存、热点缓存 pin 旧文件、摘要 cold miss 比原生多一次请求、或强迫所有 CU 使用大页/大对象。

局部回退只处理不适用边界，不得以全部关闭新能力作为方案成功。尚未证明共享/直接定位性质时走原判断，不做高成本“先探测再优化”。

## 15. 代码接入与实施顺序

| 职责 | 本地接入点 | 准入结果 |
| --- | --- | --- |
| CU/offset 主索引、页格式 | MemTableRep、MemTable::Add 前置分配上下文 | 原 InsertKey/重复版本契约，单份索引，无 owner 反查 |
| 原批次安装复用 | WriteBatch decoder、MemTableInserter、事务显式 flush | 一次原遍历，无二次预扫，原 sequence/保护/错误 |
| VersionSpan | 原 PreRelease 完成边界、原 sequence 归属 | 小批无 per-key 描述，终态发布成功才复用 |
| 精确消费 | 原 Delete 私有构建/安装、同 CF table 格式 | 内存→持久→恢复完整且无双份墓碑 |
| CU reader | Delta AllVersions、普通 Get/Iterator | 直接 xmax 与终态组等价，Dirty/在途观察保留 |
| 块组摘要与源缓存 | table builder 块边界、Version、TableReader | 按字节有界，cold 无额外请求，hot 真正少做搜索 |
| CU barrier / 整文件退休 | 精确消费、原可见性/保留边界、VersionEdit 和 obsolete-file | 证明完整后整代屏蔽/全死文件无重写退休，未证明不扩大删除 |
| 生命周期 owning / 预算 | payload 池、页描述、原 WBM/cleanup | 无逐行 owner，释放与压力可计量，无界历史不被隐藏 |

实施顺序：

1. 固化 codec/comparator、原返回/发布/错误契约，建立同配置原生基线及按批/块计量。
2. 完成单份 CU/offset 索引与短偏移/通用页、并发协议；先证实普通 Put/Get/扫描收益，失败即重设计。
3. 接入最小 VersionSpan 和精确消费完整链，再实现 AllVersions 的直接关系生成与页 reader；不同时改 WAL 编码。
4. 完成原生 CUBlockCursor，再接入有界源缓存/块组摘要；逐项确认热收益与冷无新增 I/O。
5. 完成 CU 完整消费摘要与原读语义适配，再接入真正 owning、生命周期预算和条件性整文件退休；不增加块打洞或局部重写协议。
6. 组合验收后再决定定步长页等条件性表示；不以未计入维护的理论结果交付。

## 16. 验收与本地依据

本轮不运行测试。后续只用本地模拟介质和事务，覆盖三类 merge、稀疏多 event、重复 internal key、交错 Put/Delete、多子批、savepoint/rollback/prepare/commit、旧快照、Dirty 状态变化、小批、强竞争、跨代/文件、范围墓碑、checkpoint/replay 及迁移路由；另覆盖部分 merge 不建 barrier、消费后同 CU 新写、旧读仍需 xmax、单/混合 CU 文件依赖、退休前崩溃、长读压力与 pinned 字节。

主性能负载为 **4000 万上层 SQL 行 COPY**，按真实接入的 CU 切分、原发布和 merge 清理模拟，不是一 CU 4000 万 key，也不以 Put+Delete 合计替代 SQL 行数。CU 大小、value、事务和并发是明确参数或实际配置，不能把预算示例当默认。

以相同终点比较总完成时间，包含必要清理/持久化与后台欠账；同时计 Put 安装、merge、消费、状态查询、元数据维护/转换、真实 I/O、空间峰值与驻留积分。与原生配对，GDCT 作参考。先解释基线重复波动，再归因实现；3% 门槛仅在测量误差足够小的同条件样本上判断。

保存命令、构建身份、原始日志和结论，修复后只重跑必要验收。理论优化幅度不当作实测吞吐；缺陷、推断和现场根因分开记录。

| 依据 | 本地位置 |
| --- | --- |
| key/MultiOpr/CU 与 TID 扫描 | `../gaussdb-read-reference/access/clsm/clsmdelta.cpp` 的 BuildHstoreTuple4LSM、InsertMultiOprToHstoreOpt4LSM、GetAllVersionCUDeltaScanIter/PointDeltaScanIter |
| 原事务选项与发布 | `../gaussdb-read-reference/access/kvstore/kv_store.cpp` 的 BeginTransaction、TxnPut、TxnDelete；snapshot、protection=8、DisableIndexing |
| 三类 merge | `../gaussdb-read-reference/access/cstore/cstore_htap_am_opt.cpp`、`cstore_htap_buffer_automerge.cpp` 的 ScanMergeCU、HtapMergeCleanCU/Row |
| 安装与实际分配顺序 | `db/memtable.cc` 的 MemTable::Add；`db/write_batch.cc` 的 MemTableInserter / InsertInto |
| 原生 hint 与重复插入契约 | `memtable/inlineskiplist.h`、`memtable/skiplistrep.cc`、`include/rocksdb/memtablerep.h` |
| 原发布与 CSN | `utilities/transactions/gaussdb/gaussdb_txn.cc`、`gaussdb_txn_db.cc`、`callback.cc`、`lsn_csn_log.h` |
| AllVersions 逐版本成本与 Slice 寿命 | `utilities/transactions/gaussdb/utils/all_versions_iterator_impl.cc`、`include/rocksdb/gaussdb/all_versions_iterator.h` |
| 视图与文件身份 | `db/version_set.h`、`db/version_edit.h`、`db/db_impl/db_impl.cc` |
| 索引锚点与现有读取 | `table/format.h`、`table/block_based/block_based_table_reader.h`、`block_based_table_iterator.h` |
| 块边界与文件摘要 | `table/block_based/block_based_table_builder.cc` 的 Add/Flush/原索引属性输出 |
| 权威介质路由 | `env/tiered_sst_file_system.cc` |

GDCT 只从本地分支作同口径参照：其 Put 仍有 skiplist，Delete 已有分桶 run，文件引用按 CU/文件关系而非每 key。另核对 `delta/global_delete_count_table.h/.cc` 的 scan/publish CSN、publish LSN 区分，以及 `delta/hotspot_manager.cc` 的 barrier 产生与恢复；其旧范围 barrier 曾丢失精确键集合，不能直接作为本设计完整性证明。不能用错误基线夸大收益或默认宽范围删除成立。

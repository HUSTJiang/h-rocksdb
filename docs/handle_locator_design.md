# Handle-Locator Slab 设计与实现规范

## 1. 文档定位

本文定义当前 Epoch-Slab 项目的 **Handle-Locator** 方案：用 route-local 的短
handle 代替每个 key 的绝对 KSE，在不增加 SST 探测次数的前提下，把点查询从

```text
key -> KSE -> epoch/FIFO 解码 -> layer/slot -> SST
```

改为

```text
key -> Cuckoo(handle) -> route locator[handle] -> 一个 SST
```

本文同时规定写入、scatter、sink、空逻辑槽位、恢复、GC、信任状态、容量边界、
并发发布和验收标准。它是一个新的索引格式设计，不是对旧 KSE record 的兼容
层；Handle 模式启用后，不能在同一个 route 中混用 KSE payload 和 Handle payload。

`.eslab` 不属于本方案。所有可信持久化信息都进入现有 Manifest 的 route snapshot
和 route delta；内存中的 Cuckoo、locator 和 collision directory 都是 Manifest
派生结构。

## 2. 设计目标与非目标

### 2.1 目标

1. 对最新点查询，干净 Cuckoo hit 只执行一次 `LookupFile`。
2. 干净 Cuckoo miss 不扫描非底层 SST；只按 bottom 有序 range 至多探测一个 SST。
3. 读路径不取业务互斥锁；固定的 `EpochSnapshot/SuperVersion` pin 之后只读不可变对象。
4. scatter 只改 route-level locator，正常情况下不逐 key 重写 Cuckoo payload。
5. sink 只删除真正进入 bottom 的最新 key，并按受影响 key 数量更新 route 状态。
6. handle 的逻辑信息量接近当前 route 活动非底层 SST 数量（含 prestage 窗口，见 §3.1），而不是 `f^H`。
7. 支持 partial scatter、空输出、第二 bank 和旧快照并发读取，不产生错位或假阴性。
8. 物理 SST 仍由 RocksDB `CompactionJob` 生成；Handle 层不另造一套 SST 格式。

### 2.2 非目标

- 不为 snapshot 查询保存每个 snapshot 的 handle；snapshot 可见性由一次 direct probe
  失败后的 route-local fallback 完成。
- 不把 bottom key 放进 route Cuckoo；bottom 仍由有序、不重叠的 range index 定位。
- 不用 fingerprint 命中代替 full-key 验证；任何候选 SST 都必须进行完整 key/sequence
  语义检查。
- 不用 Handle-Locator 解决物理 Compaction 调度；调度仍由现有单 coordinator +
  并行 `CompactionJob` 负责。
- 不保留旧 `.eslab`、旧 KSE record 的兼容读取或自动降级协议。

## 3. 为什么需要 handle

### 3.1 当前 KSE 的信息冗余

令：

```text
f = fanout（现网默认 4，见 prestage_buffer.h）
H = non_bottom_stages（现网 2，route_count = 16）
M = H * (f - 1)
P = f（prestage 窗口上界：窗口满 fanout 即 seal，单个 route 触及槽位不超过 f）
```

在 compaction 及时、单 bank 稳态下，一个 route 同时存在的非底层物理 SST 上界是
`M`；prestage 窗口在本方案中同样是 first-class source（§4.1）：每个窗口槽位按其
触及的 route 各占一个 handle。因此单 route 活跃 handle 上界为：

```text
Amax' = c_rebase * c_bank * H * (f - 1) + f
```

当前 16-bit KSE 还编码了绝对 epoch/FIFO 距离，以承受 scatter 中的空槽位和物理
滞留，因此通常远宽于上式。Handle 只编码 route-local 的逻辑句柄，时间和物理
位置全部移到 route-level locator 中。

Cuckoo payload 固定 8-bit（§4.4），code 1..255 中可分配 handle 1..254
（`handle + 1` 编码，0 保留给空 slot，code 1 即 handle 0 永不存储）。预算校验为
`Amax' + 2 <= 256`，下表是各拓扑的占用（含 prestage 窗口与 null/保留码）：

| fanout | H | 单 bank Amax'+2 | 所需位宽 | 双 bank Amax'+2 | 所需位宽 |
|---:|---:|---:|---:|---:|---:|
| 4 | 2（现网） | 12+4+2=18 | 5 bit | 24+4+2=30 | 5 bit |
| 4 | 4 | 24+4+2=30 | 5 bit | 48+4+2=54 | 6 bit |
| 8 | 6 | 84+8+2=94 | 7 bit | 168+8+2=178 | 8 bit |
| 4 | 8 | 48+4+2=54 | 6 bit | 96+4+2=102 | 7 bit |

全部组合（含双 bank）都装得进 8-bit，且现网拓扑只用 5 bit，余量充足。推荐
`c_rebase = 2`；giant sink 需要第二 bank 时临时使用 `c_bank = 2`。`f^H` 仍必须
满足现有上限 `f^H <= 32768`。

### 3.2 一个不可同时满足的三角约束

以下三个条件不能在任意 merge 工作负载下同时成立：

1. scatter 后绝不修改任何 key 的 payload；
2. handle ID 永远限制在当前 `O(H(f-1))` 个槽位内；
3. 不允许任何额外的 handle 间接或周期性重编号。

原因是多个 source handle 合并成一个 SST 后，旧 key 仍然携带旧 handle。若既不
改 key，也不保存旧 handle 到新 SST 的映射，读者无法知道这些 key 已经合并到哪里。

本文采用工程上最轻的折中：

- 正常 scatter：保留旧 handle，直接把所有受影响 handle 的 locator 更新为新 SST；
- locator 数量达到 `Amax'` 的阈值前：不做逐 key Cuckoo 重写；
- 达到阈值：对单个 route 做一次后台 **rebase**，只重建该 route 的 handle index，
  将历史 handle 压缩成当前活动 handle 集合；
- rebase 期间旧 snapshot 继续读旧表，完成后一次原子发布新表。

因此正常路径保持单 SST direct lookup 和低写放大，历史句柄不会无界增长，且最终
信息量仍为 `O(log(H(f-1)))`，只增加一个可配置常数因子。

## 4. 核心对象

### 4.1 Handle

Handle 是 route-local、snapshot-local 解释的逻辑 source 标识，不是：

- RocksDB file number；
- absolute epoch；
- level/path 编号；
- sequence number；
- 可以跨 route 直接比较的全局 ID。

建议使用 `uint16_t` 作为逻辑类型，但 Cuckoo payload 固定只用低 8 位（§4.4）。
Handle `0` 不对外分配，用于空值；实际写入 Cuckoo 的 payload 为 `handle + 1`，
避免和空 slot 的全零 entry 混淆。实现必须在初始化时验证 `Amax' + 2 <= 256`
（`Amax'` 含 prestage 窗口，见 §3.1）；不能在运行中静默截断 handle。若参数组合
超出 8-bit 命名空间，应提高 entry 位宽或降低预算（提前 rebase、限制 bank），
而不是复用已分配的 handle。

prestage SST 同样是 source：flush 产生一个 prestage SST 时，按其 key 实际触及的
每个 route 各分配一个 handle（一个未分区 SST 可对应多个 route 的多个 handle，
天然 alias，见 §21.2）。此后该 key 在 route 表里只需一次 probe：命中 prestage
handle 经 locator 直达 prestage SST，不再需要第二张 prestage Cuckoo 表——这就是
single-probe 的来源。

一个 handle 在一个 snapshot 中最多对应一个 route-local 物理 SST 或一个显式空
槽位。多个历史 handle 可以暂时指向同一个新 SST；这是 scatter 合并时避免逐 key
更新的关键。locator entry 必须带 generation，generation 不是查询时的额外查找，
而是发布/恢复校验用的元数据。

### 4.2 RouteHandleView

每个 route 在 `EpochSnapshot` 中发布一个不可变 view：

```cpp
struct HandleLocatorEntry {
  uint64_t file_number;       // 0 表示逻辑空槽位
  uint64_t locator_generation;
  uint8_t state;              // kFile, kEmpty, kRetired
};

struct RouteHandleView {
  uint64_t generation;
  uint64_t latest_sequence_watermark;
  uint8_t handle_bits;  // 固定 8（§4.4）；保留字段用于校验与未来扩位
  std::shared_ptr<const RouteHandleCuckoo> index;
  std::shared_ptr<const LocatorDirectory> locator;
  std::shared_ptr<const CollisionDirectory> collisions;
  std::shared_ptr<const HandleRefTable> refs;
  std::shared_ptr<const DirtyBucketBitset> dirty_buckets;
  RouteTrustState trust;
};
```

`RouteHandleView` 与 `EpochSnapshot` 一起原子发布。读者拿到 snapshot 后，所有字段
都是 immutable；读路径不需要业务 mutex，也不需要对 locator entry 单独做 atomic
操作。

### 4.3 LocatorDirectory

locator 是 route-level 的 handle 到物理文件映射：

```text
route locator[handle] = {file_number, locator_generation, state}
```

它不是一个 per-key map。目录使用固定大小 chunk 的结构共享数组，推荐 chunk 为
64 或 128 个 entry：

- 只修改少数 handle 时，只复制受影响 chunk；
- scatter 输出空时写入 `kEmpty`，不删除槽位、不压缩数组；
- sink 后没有 key 引用的 handle 发布为 `kRetired`；
- `file_number` 只在同一 snapshot 的 locator 中解释。

正常 direct hit 只包含一次数组索引，不进行 binary search、epoch 解码、layer 遍历
或 Bundle/Bitmap 查询。

### 4.4 Cuckoo entry 编码

entry 固定 24-bit：16-bit fingerprint + 8-bit payload。4-slot bucket 共 12 字节，
12 可被 4 整除，因此 bucket 数组天然 4 字节对齐，零填充、零内存浪费：

```text
bits [23:8] : fingerprint（16-bit，见 §5.1）
bits [7:0]  : handle_code = handle + 1（0 表示空 slot）
```

```text
entry_bytes = 3, bucket_stride = 12 B, chunk(64 slots) = 192 B
```

24-bit 不是原生位宽，读写必须经 traits 的 pack/unpack（`memcpy` 三字节，x86
编译为单条 mov；禁止手写非对齐 `uint32_t*` 强转）。`HintOf(entry)` 直接取
16-bit fingerprint——恰好满足 core 对 `uint16_t` hint 的要求（比现状 route 从
tag、prestage 从低 16 位派生更直接），驱动 alternate-bucket reflection；stash
保留 32-bit signature 不变。`Cuckoo32Core` 的其余骨架（4-slot bucket、双桶探测、
bounded relocation、1024 stash、64-slot chunk、attributable failure）不动，只把
slot 存储从 `uint32_t` 数组换成字节数组 + `EntryBytes = 3` 常量。

这带来三个结论：

1. 主表内存从 4 B/entry 降至 3 B/entry（现状 route 表 `Pack(tag16,KSE16)`、
   prestage 表 `Pack(fp28,slot4)` 都是 4 B/entry，见 route_latest_index.h、
   prestage_latest_index.h）；
2. fingerprint 从现状的 16/28-bit 统一为 16-bit：单槽假阳性 `2^-16`，一次 lookup
   探测 8 槽，约 `1.2e-4` 概率多一次经 full-key 验证否决的无效 SST 探测——只增加
   可验证的候选，不产生假阳性 value/假阴性（§2.2、§7.3 的 full-key 验证不变）；
3. 8-bit payload 提供 code 1..255，其中可分配 handle 为 1..254（`handle+1`
   编码，code 1 即 handle 0 永不存储），覆盖 §3.1 全部拓扑预算（含 prestage
   与双 bank），无需 bit-packed 非对齐表。

只有在实测内存成为瓶颈时，才考虑继续压缩 fingerprint。非对齐读取会增加写放大、
COW 复杂度和读侧解码成本，不是默认实现。

## 5. 碰撞与信任状态

### 5.1 正确 collision identity

对 key 计算：

```text
fingerprint = F(hash)
b1 = FirstBucket(hash.low64)
b2 = AlternateBucket(b1, fingerprint)
group = {fingerprint, min(b1,b2), max(b1,b2)}
```

fingerprint 全方案统一为 16-bit（§4.4；现状 route tag16 与 prestage fp28 在此
收敛，group 基数略增但仍精确）。只有相同 fingerprint 且候选 bucket pair 相同的
key，才属于同一个真正歧义组。不同候选桶对的相同 fingerprint 不是 collision。

`CollisionDirectory` 只保存真正歧义组：

```text
group -> [(full_key_identity, handle), ...]
```

不考虑两个不同完整 key 的 128-bit hash 碰撞。即使外部 key 与某个 fingerprint
偶然相同，direct SST probe 失败后也只能进入 fallback，不能直接返回错误 value 或
authoritative miss。

### 5.2 三态 trust

Handle Cuckoo 延续 route 级三态：

```text
Available
PartiallyUntrusted
Untrusted
```

- `Available`：dirty bitset 为空；对于 latest read，Cuckoo hit/miss 对非底层 plane
  都有权威性，历史 snapshot 仍必须走版本语义和 fallback。
- `PartiallyUntrusted`：只要 key 的两个候选 bucket 都干净，仍走 direct path；任一
  bucket dirty 就跳过 Cuckoo 结论并 fallback。
- `Untrusted`：不使用 Cuckoo，直接走 route-local fallback；只有完整 rebase/rebuild
  成功后才能重新发布 `Available`。

插入失败只标记可归因的候选 bucket；dirty 比例达到阈值（建议 40%）或无法归因时，
升级为 `Untrusted`。普通成功插入不清除 dirty bit。

`Untrusted` 经由成功的增量 publication 保持：无 index 的旧 route 在 flush/sink
中只推进 log、locator、refcounts 与 cursor，不重建表、不恢复 trust（log_state
空壳默认 `Available`，carry-over 必须显式写回 `Untrusted`）；只有完整
rebase/rebuild 或前向快照安装能把它带回 `Available`。

### 5.3 Cuckoo 容量与 handle 命名空间是两件事

必须区分：

- Cuckoo table capacity：物理 bucket/slot 数，用于 90% 装载率、扩容和全局 Q；
- handle namespace：locator 可以同时表示多少个 handle（固定 8-bit，预算见 §3.1），用于 rebase 触发；
- locator metadata：每个 handle 的 file/state 元数据。

Cuckoo 扩容不自动改变 handle 位宽。handle namespace 接近 `Amax'` 时触发 rebase；
如果 rebase 还不能在 `Amax'` 内完成，则阻塞该 route 的新 flush 安装或将其标为
`Untrusted`，绝不能发布无法定位的 payload。

## 6. Handle 生命周期与 GC

### 6.1 分配

flush 为每个受影响的 `(route, 新的非底层 SST)` 分配一个 handle——prestage SST
在此与其他 source 一视同仁，按触及 route 逐个分配（§4.1）。一个 route 的新
版本更新只改动该批 key 的 Cuckoo entry；未受影响 key 不复制、不重哈希。

每个 handle 记录一个轻量 `live_key_count`：

- 新 key 或 update 到新 SST：新 handle 引用数加一，旧 handle 引用数减一；
- sink 真正移除 key：对应 handle 引用数减一；
- 普通 scatter：不改 key 的 handle 引用数，只 remap locator。

`live_key_count == 0` 且旧 snapshot 不再可见后，handle 可进入 free list。free list
只供 rebase 后的密集分配使用；正常 scatter 不为了回收而扫描 route。

### 6.2 Scatter 的稳定 handle

假设多个输入 handle 在某个 route 上都被归并到一个输出 SST：

```text
handle 3 -> input-A.sst
handle 7 -> input-B.sst

scatter output -> output.sst

locator[3] = output.sst
locator[7] = output.sst
```

Cuckoo 中的 key payload 不变，读者仍然一次 locator 索引得到同一个 output SST。
这一步只修改受影响 locator chunk，并在同一 snapshot 中与物理 SST 安装一起发布。

若一个输入 handle 的 key 在同一 route 上被拆到两个不同输出 SST，则不能把它简单
remap 成一个 file number。默认 CompactionJob 必须保证：

```text
对每个 (route, input_handle)，输出至多一个物理 SST
```

若该不变量无法满足，必须选择以下一种明确动作：

1. 让 planner 重新切分，使每个 route/handle 只有一个叶子输出；
2. 对受影响 key 做一次 route-local rebase，分配新 handle；
3. 暂时发布 `Untrusted`，使用完整 fallback。

不得把一个 handle 随意指向多个文件，也不得靠“取第一个文件”掩盖拆分。

### 6.3 Rebase

rebase 是控制历史 handle 数量的后台操作，只针对一个 route：

1. pin 当前 `RouteHandleView`，读取 canonical latest-key image；
2. 按当前仍有 key 引用的物理 source SST 重新分配连续 handle；
3. 从完整 key image 构建新的 Cuckoo、collision directory、locator 和 ref table；
4. 校验每个 live key 都有且仅有一个 handle，所有 handle 都有合法 locator；
5. 在 publication gate 外完成构建；
6. gate 内验证 route generation 和受影响 locator generation 没有冲突；
7. 一次发布新 view，旧 view 继续由旧读者使用；
8. 新 view 安装后，旧 table 的释放由 shared snapshot 生命周期完成。

触发条件建议：

```text
allocated_handle_count >= 80% * Amax'
或 free_handle_count == 0
或 collision/trust rebuild 已经需要扫描 canonical image
```

rebase 失败时保留旧 view，不发布半成品；如果 namespace 已耗尽而无法及时 rebase，
该 route 只能暂停新增 flush 安装或进入 `Untrusted`，不能返回可能错误的 direct hit。

### 6.4 为什么 rebase 不破坏读一致性

旧 snapshot 中 `handle=3` 的含义仍由旧 locator 解释；新 snapshot 中同一个数值可
被重新分配给另一 source SST，但新旧 snapshot 不混读。读者始终从同一个
`EpochSnapshot` 取得 Cuckoo 和 locator，因此不存在跨 snapshot 的 ABA 解释问题。

## 7. Get 读路径

### 7.1 快速路径

固定 snapshot 后，点查询按以下顺序执行：

```text
1. memtable / immutable memtable
2. 计算 route 和 128-bit key hash
3. 读取 route HandleView 和 trust/dirty 状态
4. 若可用且候选 bucket 干净：Probe Cuckoo
5. Cuckoo hit：取 handle
6. locator[handle]：取一个 file number
7. 对这个 SST 执行一次 LookupFile(full internal key)
8. full-key/sequence/range-tombstone 语义确认后直接返回
```

注意：prestage key 与 stage/bottom key 共用同一张 route Cuckoo（prestage 槽位
即 handle，§4.1），不存在第二张 prestage 表的探测——这就是 single-probe 的来源。
正常 hit 的路径中没有：

- KSE/epoch 减法和模运算；
- layer 扫描；
- Bundle/Bitmap 查找；
- 临时候选 vector；
- 业务 mutex；
- Registry 二次解析 file identity。

`LookupFile` 之前的操作都是 snapshot 内存读取和固定次数的 hash/bucket 访问。

### 7.2 干净 miss

仅对“当前最新读取”（没有指定历史 snapshot，或 snapshot sequence 不小于该 view
的 latest watermark），Available 且候选 bucket 干净时，Cuckoo miss 对非底层 plane
才是 authoritative miss：

```text
Cuckoo miss
  -> 不扫描非底层 SST
  -> FindBottomFile(route, user_key)
  -> bottom 无覆盖文件：直接 NotFound
  -> 有且仅有一个覆盖 SST：LookupFile(one bottom SST)
```

bottom range 必须按 user-key 有序且互不重叠。候选为 0 时不探测，候选为 1 时直接
取该文件，只有实现允许的极小候选数才做直接比较或二分；不得退化为 bottom 全扫描。
对于历史 snapshot，Cuckoo miss 不能证明不存在更旧版本，必须跳过该短路并进入
route-local fallback；否则会把非底层保存的旧版本误判为 NotFound。

### 7.3 Direct hit 不是终端时

fingerprint 不是 full-key identity，snapshot 也可能要求比 direct SST 更旧的版本。
因此 direct probe 的结果必须分类：

- 找到可见 value：终止并返回；
- 找到可见 deletion：终止并返回 NotFound；
- 被更高 sequence 的范围墓碑覆盖：按墓碑语义终止；
- SST 中没有完整 key，或只找到对当前 snapshot 不可见版本：进入 fallback；
- locator 状态为 `kEmpty/kRetired`：不得把它当作权威 point miss，进入 fallback。

fallback 只探测该 route 的非底层成员，按新到旧遍历；完成后再使用 bottom range index
至多定位一个 bottom SST。外部 key 的 fingerprint 假阳性只能增加一次无效 direct
probe，不能产生假阳性 value 或假阴性。

### 7.4 部分不可信和整体不可信

- `PartiallyUntrusted` 且两个候选 bucket 都干净：仍走 7.1/7.2。
- 任一候选 bucket dirty：跳过 Cuckoo 结论，进入 route-local fallback。
- `Untrusted`：完全不读取 Cuckoo/locator，直接 fallback。

fallback 期间不得查询其他 route。一个 route 的底层仍然只由有序 range index 选择
至多一个候选 SST。

### 7.5 Snapshot 与范围墓碑

Handle 只代表该 route 的最新 source 位置，不保存每个 snapshot 的历史位置。若
direct SST 的版本高于目标 snapshot，或者 Cuckoo miss 而目标 snapshot 早于
latest watermark，fallback 继续按新到旧查找较旧版本。只有 latest watermark
之后的读取才允许使用 7.2 的 authoritative miss 短路。

范围墓碑索引与 HandleView 分离，但与同一个 snapshot 原子发布：

- 墓碑不覆盖 key：不阻断 direct hit；
- 墓碑覆盖 key 且 sequence 更高：可以在内存中直接裁决删除；
- 墓碑状态无法证明：保留正常 fallback，不得用不完整索引返回 miss。

## 8. Flush、scatter、sink

### 8.1 Flush

flush 只产生新的 source：

1. MemTable 形成物理 SST（含未分区的 prestage SST）；
2. 对受影响 route 分配新 handle：prestage SST 按其 key 实际触及的每个 route 各
   分配一个（同一文件可对应多个 route 的多个 handle，alias，见 §21.2），stage
   分区 SST 按所属 route 分配；同一 batch 内分配顺序固定为 route 号升序、同
   route 内按 slot/输出顺序，以保证回放确定性（§13.5）；
3. 对本批 key 增量执行 `key -> handle` Cuckoo update；同一 batch 内重复 key
   去重（首个即最新胜出），避免 refcount 双减和 log 重复；
4. 增量更新 ref table 和 locator chunk；
5. 生成 `HandleFlushDelta`；
6. 与物理 SST、EpochSnapshot 和 VersionEdit 一次原子发布。

命名空间耗尽（`cursor + sources - 1 > kHandleMax`）时本次安装返回 `Aborted`
且不改变任何状态，由引擎先 rebase（dense 重排）再重试；rebase 仍无法腾出
空间时走冻结发布（§14.4）。已 poison 的 route 直接走冻结分支，不再分配。

flush 不重写未受影响 route，不复制整个 Cuckoo，不扫描 route 的完整 key image。

### 8.2 普通 scatter

普通 scatter 仍由 RocksDB `CompactionJob` 完成归并和输出。Handle 层只接收 Job
结果：

```text
ScatterResult {
  input_files;
  output_files_by_route;   // 每个 route 至多一个 output
  empty_routes;
  input_handle_set_by_route;
}
```

安装阶段对每个受影响 route：

1. 校验输入 file/generation 仍是当前 locator 指向的 source；
2. 对所有输入 handle 写入新的 `file_number` 或 `kEmpty`；
3. 更新 route 级 locator generation；
4. 不修改 key 的 Cuckoo handle payload；
5. 与物理 Version 和 logical slot 一次发布。

输入集合取整棵 compaction 树的 consumed 文件（输出叶子对应的输入节点可能
不在输出层，逐节点查找会落空），且只 remap 仍有活引用（`refs > 0`）的
handle：已排空（`refs == 0`）的 handle 不再被任何活 key 引用，原地保留可
以避免 sink-only publication 无谓 COW route state（§10.3 的 COW 恒等测试
即依赖此条）。refcounts 本身不受 scatter 影响。

一个 scatter 的持久化增量只包含受影响 handle 的 remap，不包含完整 route Cuckoo。

### 8.3 Sink

sink 将 H-1 非底层 source 与 bottom overlap 交给一个 `CompactionJob`。Job 完成后：

1. 底层按 user-key range 合并，保持不重叠和有序；
2. 对确实进入 bottom 的最新 key 生成删除集合；
3. 从 Cuckoo 删除这些 key，并减少其 handle refcount；
4. refcount 归零的 handle 发布 `kRetired`；
5. 更新 bottom range index；
6. 在一个 VersionEdit/Manifest delta 中原子安装。

如果底层无重叠且上层只有一个完整 route SST，允许 trivial move；此时物理文件可
直接移动，Handle 层只做 locator remap。若 sink 只改变物理位置而没有 key 进入
bottom，则不得错误删除 Cuckoo entry。

删除集合的推导是 locator 驱动的：对 trivial move（`kSinkToBottom`），被移动的
单个物理文件即全部 consumed 集合，locator 指向它的 key 即删除；对物理归并，
用整树 consumed 文件集合探测每个候选 key 的 locator。refcount 簿记由
canonical log 驱动，与有无 resident index 无关（trust 丢失不冻结 refs）。

retire 扫描是无条件的：sink publication 是此前各 publication 已排空到零（key
搬迁）但尚未 retire 的 handle 的惰性回收点，即使本批 `dec` 为空也要扫描。
retire 是 refcounts 的纯函数，回放端重算的结果必须与提交的
`retired_handles` 完全一致，否则即为 Corruption（提交了不可能的状态）。

### 8.4 空输出与逻辑槽位

空输出不是删除逻辑位置。scatter 的每个叶子结果都必须有明确的 materialization：

```text
kFile   -> locator 指向实际 SST
kEmpty  -> locator/file slot 显式为空
```

空槽位不参与 `LookupFile`，但保留在 Manifest 和 EpochSnapshot 中，防止后续物理
SST 的相对位置发生压缩。Handle direct hit 不应正常落到空槽位；如果由于旧 snapshot、
过滤删除或 collision 假阳性落到 `kEmpty`，只允许 fallback，不得直接返回权威 miss。

## 9. Partial scatter 与多 route 安装

partial scatter 的核心不变量不是“每个物理位置一定有文件”，而是：

```text
每个 route 的每个 live key 都能通过其 handle 在同一 snapshot 中得到唯一 locator。
```

因此子分区 3 没有物理输出时：

- 子分区 3 的 logical slot 记录 `kEmpty`；
- 子分区 1、2、4 的 locator 直接写入各自输出 file；
- 子分区 3 以前的其他 handle 不会因物理文件数量减少而向前压缩；
- 新一轮 flush 分配新 handle，不按“当前物理 SST 个数”推导旧 handle。

这彻底避免“某个 child 没有 SST，导致后续 SST rank 左移，旧 key 误定位到旧版本
文件”的问题。Handle 不依赖 rank，也不依赖 `E mod W`，空输出不会改变已有 handle
的含义。

## 10. 并发、COW 与原子发布

### 10.1 读端

读端只 pin 一个 `EpochSnapshot`/`SuperVersion` 对。进入 snapshot 后：

- route view、Cuckoo chunk、locator chunk、collision directory 全部 immutable；
- 不取 route mutex、compaction mutex 或 Manifest mutex；
- 不对 locator entry 做 CAS；
- 不访问已被新 snapshot 替换的可变对象。

因此读端成本是固定的 hash、两个 bucket、一次 locator 数组访问和一次 SST lookup。

### 10.2 写端

coordinator 仍是唯一 publication 顺序权威。物理 Job 可以并行：

1. Job 在旧 snapshot 上读取输入并生成输出；
2. 每个 Job 生成 thread-local 的 route locator delta；
3. 同 route 的 delta 合并为一个 route batch；
4. 不同 route 的 batch 可并行构建；
5. publication 阶段只复制受影响 route 的 Cuckoo/locator chunk；
6. 以 route generation、affected handle generation 和输入 file identity 做冲突校验；
7. 所有变更与 VersionEdit 一起一次发布。

普通 scatter 不因无关 route 的 flush 而失败；只有它实际要 remap 的 handle 已被
新的 flush/sink 改动时，才需要重试。

### 10.3 COW 范围

禁止以下操作出现在普通 flush/scatter/sink 热路径：

- 复制完整 route Cuckoo；
- 复制全局 routes/bottom 数组；
- 重建全局 collision directory；
- 为一个 route 序列化完整历史；
- 对每个 key 重复计算 path、epoch 或 file number。

允许的复制范围仅为：

- 本批变化的 Cuckoo bucket chunk；
- 本批变化的 locator chunk；
- 本批 collision group；
- 本批 Manifest delta。

rebase 是唯一有意扫描单 route canonical image 的操作，且在锁外构建、成功后一次
发布。

## 11. Manifest 与恢复

### 11.1 Manifest record

建议增加四类内部记录：

```text
HandleFlushDelta
  route, generation, new handles（含 prestage SST 的 per-route handle，§8.1 的
  固定分配顺序），key -> handle updates, locator additions

HandleScatterDelta
  route, generation, input handle -> file/empty remap, output files

HandleSinkDelta
  route, generation, deleted key identities, retired handles, bottom edits

HandleRouteSnapshot
  route, generation, handle_bits, dense handle state, locator state,
  collision groups, trust state, canonical-log checkpoint
```

已实现的字段契约（`db/epoch/epoch_manifest_records.h`，与 checksum 一起
做 CRC32C 覆盖；decode 先验 checksum 再解释任何字段；checksum 本身不计入
校验 span）：

```text
HandleFlushPayload
  route, base_generation, allocations（按 handle 升序，连续且起始于旧 cursor；
  file 只要求非零——PreStage slot 文件可能在同 batch 内被 scatter 消费，从不
  进入 partition index；dense cursor 链才是可回放不变量）,
  key_updates（按 hash128 升序；同 batch 内重复 key 去重，首个胜出）,
  tombstones（本 publication 新增的 range tombstone；route 墓碑日志必须随恢复存活，
  Get 在 fast path 之前查它，§14.1）, new_dirty_buckets（升序）,
  trust_state, bucket_count（Untrusted 时为 0）, cuckoo_capacity（Untrusted 时为 0）

HandleScatterPayload
  route, base_generation, remaps（按 handle 升序；keys 不动、refcounts 不动）,
  new_dirty_buckets, trust_state, bucket_count（scatter 不改变 trust/容量/index）

HandleSinkPayload
  route, base_generation, deleted_keys（按 hash128 升序）, retired_handles（升序）,
  new_dirty_buckets, trust_state, bucket_count, cuckoo_capacity（0 = 不变）,
  sink_shift_delta（canonical log 的 shift 前进，随恢复重放）

HandleSnapshotPayload（rollover 折叠与 rebase/rebuild 发布）
  route, generation（绝对值）, sink_shift, cuckoo_capacity, bucket_count,
  trust_state, dirty_buckets（完整集合，升序；fold 时合并全链）,
  handles（dense locator image，按 handle 升序；已 retire 的 handle 以
  state=kRetired 保留在 image 中（decode 允许 state 1..3），安装时经
  LocatorDirectory::InstallImage 单戳整体写入（含 retired 标记，不额外
  消耗 generation），使恢复后的 image 与 live 完全一致）,
  key_updates（全量 key -> handle，按 hash128 升序）, tombstones（完整墓碑 image）,
  next_handle（恢复后分配器 cursor）
```

物理 SST 的 add/delete、底层 range 更新和上述 Handle delta 必须属于同一次逻辑
publication。只写了 SST 而没有写 Handle delta，或反过来，恢复后都不得被视为已提交。

### 11.2 追加与 rollover

普通 flush/scatter/sink 只追加最小 route delta。Manifest rollover 时写一份压缩的
route snapshot：

- 只保留当前 live key image 的 checkpoint；
- 只保留当前 handle -> locator 表；
- 只保留未完成的 collision/trust 元数据；
- 丢弃已被 snapshot 覆盖的旧 delta。

rollover 不按 file number 排序 handle，也不能把物理 SST 顺序当作逻辑 handle 顺序。
handle 的意义只由该 route snapshot 的 locator 解释。

### 11.3 恢复流程

全量恢复：

```text
读取最新全局物理 Version
 -> 读取每个 route 的 HandleRouteSnapshot
 -> 按 record_seq 回放 snapshot 之后的 route delta
 -> 校验 handle 范围、locator file 存在性、collision group、generation
 -> 从 canonical live-key image 构建/验证 Cuckoo
 -> 一次发布完整 EpochSnapshot
```

单 route 恢复：

```text
定位该 route 的 snapshot/record 区间
 -> 只回放该 route 的 delta
 -> 使用全局 physical file registry 解析 file number
 -> 构建该 route HandleView
 -> 原子替换该 route 的 snapshot chunk
```

Manifest 记录不完整、handle 越界、locator 指向不存在 file、generation 回退、
Cuckoo 构建失败时，必须发布 `Untrusted`，然后用 route fallback；不能发布一个看似
可用但可能漏 key 的 Cuckoo。

回放的确定性规则（`HandleStateManager::ApplyRecorded*`，与上面字段契约一一对应）：

- `base_generation` 必须等于 route 当前 generation；不等时整条 delta 跳过，
  发布 `Untrusted` 并只前进一个 generation（与提交链保持 lockstep；log、
  locator、refcounts、cursor 原样保留，只丢 index 与容量 token）。
- flush：allocations 必须从旧 cursor 开始连续；每个 key_update 的 handle 必须
  出自本 batch 的 allocations（null handle 只允许出现在冻结链上）；分配的
  file 只要求非零（§11.1：同 batch 内被消费的 transient slot 文件不进
  partition index）。
- sink：`sink_shift_delta` 照常推进 canonical shift；retire 集合是 refcounts 的
  纯函数——重算结果与提交的不一致即为 Corruption；`cuckoo_capacity == 0`
  表示沿用旧 tier。
- scatter：不重建 index；提交的 trust/bucket_count 必须与现状完全一致
  （scatter 不改变它们），非空 remap 目标必须在 `live_files` 中。
- snapshot：只向前安装（generation 回退即 Corruption）；携带完整 dirty 集合，
  不继承旧 bitset；每个 live key 的 handle 必须在 dense image 中存在且非
  retired（否则即为 Corruption）；cursor 必须大于 image 最大 handle；安装即
  清除 poison（快照是完整可信 image）。
- index 统一从 canonical live-key image 按 hash128 确定序重建，并逐 key 验证
  probe 命中且 handle 一致、bucket 空间与提交一致；任何注资/构建/验证缺口都
  降级为 `Untrusted` 而不是让恢复失败——trust 是建议性的，错误答案不行
  （与 `RouteStateManager::BuildInitialCuckoo` 同一哲学）。结构性不可能
  （trusted 却无 tier/无 bucket 但有 live key、dirty 越界、空表 Partial）
  才是 Corruption。
- snapshot 安装不追加 catch-up ring（等价于 `CompactKeyLog`：log 改写取代历史，
  只有严格更新的 generation 才会被 catch-up 重放）。
- 恢复是两遍的（`defer_index`）：第一遍按 record_seq 单遍有序折叠所有记录，
  只折 canonical log、locator、refcounts、分配器 cursor 与 trust 元数据，不建
  任何 index（`O(记录数)` 而非 `O(记录数²)`）；几何以
  `recorded_bucket_count` 保留，scatter 的 bucket 一致性校验读它而不是空 index。
  第二遍每 route 一次 `BuildInitialHandleState` 注资建表：tier 取已提交容量
  （无提交时按 live 数取整），probe 逐 key 验证，任一缺口即发布 `Untrusted`。

### 11.4 Manifest-only rebuild

Manifest 可以支持不重启 DB 的 route 重建：读取该 route 的最新 snapshot 和 delta，
在后台生成新 Cuckoo/locator，完成后一次发布。重建期间旧读者继续使用旧 view；若
route 已不可信，读者直接 fallback。重建本身不依赖 `.eslab`。

## 12. GC 与空间控制

### 12.1 内存 GC

route locator 使用 chunked immutable COW。GC 分两层：

1. snapshot GC：旧 `EpochSnapshot` 最后一个 reader 释放后，整个旧 route view、旧
   Cuckoo chunk 和旧 locator chunk 才可回收；
2. handle GC：新 view 中 `live_key_count == 0` 的 handle 进入 retired 集合，rebase
   时回收并压缩 namespace。

普通 scatter 不因为一个空输出而移动其他 handle；只追加/修改对应 locator entry。

### 12.2 持久化 GC

Manifest rollover 负责删除已被压缩 snapshot 覆盖的 route delta。物理 SST 的删除
仍由 RocksDB Version/obsolete-file 生命周期管理；Handle 层只在 Version 确认不可见
后删除 locator 引用。

### 12.3 容量限制

Handle namespace 的预算不是 Cuckoo entry capacity 的替代品：

- Cuckoo slot capacity 继续受 route/global entry budget 管理；
- locator chunk 和 collision directory 计入 route metadata bytes；
- rebase 需要旧 view 与新 view 并存，必须预留构建峰值；
- Q 不足时，rebase 失败保留旧 view并 fallback，不发布残缺表。

如果项目启用全局容量限制，建议同时暴露：

```text
route_cuckoo_capacity_entries
route_handle_namespace_entries
route_locator_bytes
route_collision_bytes
```

这四个指标分别统计，不能把“24-bit entry 的 3 B”误报成全部 route 内存。

## 13. 实现分层

### 13.1 公共 Cuckoo core

复用当前 `Cuckoo32Core` 的算法骨架，不复用 KSE 语义；slot 存储从 `uint32_t`
数组改为字节数组 + `EntryBytes = 3` 常量，其余（4-slot bucket、双桶探测、
bounded relocation、1024 stash、64-slot chunk、attributable failure）不动：

```text
CuckooCore<Traits, EntryBytes=3>
  - 24-bit entry storage (16-bit fingerprint + 8-bit handle)
  - 12 B bucket stride（4 字节对齐，零填充）
  - 4-slot bucket / two candidate buckets
  - bounded relocation and stash（stash 保留 32-bit signature）
  - chunk COW（chunk = 64 slots = 192 B）
  - attributable bucket failure

RouteHandleCuckoo
  - fingerprint/handle pack-unpack
  - collision-group directory
  - trust/dirty classification
  - key -> handle API
```

`HintOf(entry)`、`PayloadOf(entry)` 和 `Pack()` 必须由 Handle traits 提供，读路径不
使用虚函数或通用 variant。

`key -> handle` 的返回值不是“看到相同 fingerprint 就命中”。规范 API 如下：

```cpp
struct HandleProbe {
  ProbeKind kind;  // kExactHit, kCleanMiss, kCandidate, kUntrusted
  Handle handle;   // 仅 kExactHit/kCandidate 有意义
};

HandleProbe Lookup(const Slice& user_key) const {
  // 1. 计算 fingerprint 和两个候选 bucket；
  // 2. 读取候选 bucket 中的 entry；
  // 3. 若 group 无歧义，entry 即 exact candidate；
  // 4. 若 group 有歧义，查询该 group 的 full-key collision directory；
  // 5. directory 找不到完整 key 时返回 kCleanMiss，而不是任意 candidate。
}
```

在 `PartiallyUntrusted` 状态下，只要任一候选 bucket dirty，返回 `kUntrusted` 并由
调用者 fallback；不能只因为另一候选 bucket 是 clean 就使用一个可能不完整的组。
`kCandidate` 仍必须经过目标 SST 的 full-key 检查，不能直接作为可见 value。

### 13.2 Locator

建议新增 `route_handle_locator.{h,cc}`：

```cpp
class LocatorDirectory {
 public:
  const HandleLocatorEntry& Get(Handle h) const;
  LocatorDirectory ApplyRemap(Span<const HandleRemap> delta) const;
  LocatorDirectory Retire(Span<const Handle> handles) const;
};
```

`ApplyRemap()` 只复制受影响 chunk。它不负责查 file metadata；file number 交给现有
Version/TableCache 的 `LookupFile`，避免二次 Registry 解析。

Locator API 的错误语义必须固定：`Get(h)` 在 `h == 0`、超出当前 namespace 或 entry
generation 不属于本 view 时返回 `kInvalid`，而不是返回一个默认 file number。调用
者对 `kInvalid`、`kEmpty` 和 `kRetired` 统一进入 fallback；这些值都不能构成
authoritative miss。`ApplyRemap()` 要求 delta 中的 handle 唯一且按 handle 升序，
重复 handle 或 generation 回退直接使 candidate 失效。

### 13.3 Route index wrapper

建议新增 `route_handle_index.{h,cc}`，替代 route Cuckoo wrapper 的 KSE payload：

```cpp
struct HandleChange {
  std::string key;
  Handle handle;
  bool remove = false;
};

struct HandleProbe {
  ProbeKind kind;
  Handle handle;
};
```

`RouteHandleIndex::Lookup()` 只返回 handle，不知道 level、epoch、path 或 file number。
随后由同一 `RouteHandleView` 的 locator 完成一次数组定位。

### 13.4 Engine 接入点

需要替换的业务边界：

1. flush finalize：生成 `HandleFlushDelta`；
2. scatter install：生成 `HandleScatterDelta`；
3. sink install：生成 `HandleSinkDelta`；
4. EpochSnapshot：保存 route HandleView；
5. Get：移除 KSE/epoch decode，改为 handle + locator；
6. Manifest：增加 route snapshot/delta 回放；
7. capacity/trust monitor：增加 handle namespace/rebase 任务；
8. metrics：增加 direct locator、remap、rebase 和 fallback 计数。

### 13.5 Delta 的确定性编码

Manifest delta 不保存进程地址、vector 顺序或临时 Cuckoo bucket 排列。每条 delta
按以下固定顺序编码：

```text
publication_id, record_seq, route_id, base_generation,
handle allocations (handle ascending),
locator remaps (handle ascending),
key changes/collision groups (hash128 ascending),
retired handles (handle ascending), checksum
```

同一逻辑批次由所有线程合并后只生成一份 route delta；重复的 key change 在写入前
按 `(hash128, sequence)` 去重，后写入的同 generation edit 覆盖前一条。新 handle
（含 prestage handle）按 route 号升序、同 route 内按分配顺序编码，保证重放时
handle 号与 locator 逐一对应。恢复端只接受 checksum 正确且 `base_generation`
等于当前 route generation 的 delta；否则停止回放该 route 并发布 `Untrusted`。
确定性编码保证崩溃重放、跨平台恢复和测试差分不会依赖实现细节。

## 14. 关键伪代码

### 14.1 Point Get

```cpp
GetResult GetLatest(const ReadContext& ctx, const Slice& user_key) {
  auto snap = ctx.PinEpochSnapshot();
  const uint64_t route = snap->RouteOf(user_key);
  const RouteHandleView& view = snap->RouteView(route);

  if (RangeTombstoneDefinitelyCovers(view, user_key, ctx.snapshot_seq())) {
    return NotFound;
  }

  const bool latest_read = ctx.snapshot_seq() >= view.latest_sequence_watermark;
  if (latest_read && FastPathUsable(view, user_key)) {
    HandleProbe probe = view.index->Lookup(user_key);
    if (probe.kind == kExactHit || probe.kind == kCandidate) {
      const HandleLocatorEntry& loc = view.locator->Get(probe.handle);
      if (loc.state == kFile && loc.file_number != 0) {
        GetResult r = LookupFile(loc.file_number, user_key, ctx);
        if (r.IsTerminal()) return r;
      }
      // Empty, retired, fingerprint false positive, or snapshot mismatch.
    } else if (probe.kind == kCleanMiss) {
      const SstRef* bottom = snap->FindBottomFile(route, ctx.ucmp, user_key);
      return bottom == nullptr ? NotFound
                               : LookupFile(bottom->file_number, user_key, ctx);
    }
  }

  return RouteFallbackNewestToOldest(snap, route, user_key, ctx);
}
```

真实实现应将 `FastPathUsable()`、统计采样和 range tombstone 处理内联化，避免热路
径临时 vector 与重复 context 构造。

### 14.2 Scatter install

```cpp
for (const RouteScatterResult& result : job.results) {
  RouteHandleViewBuilder b = base.RouteView(result.route).CloneForDelta();
  for (const Handle h : result.input_handles) {
    b.Remap(h, result.output_file_number /* or 0 for kEmpty */);
  }
  b.BumpGeneration();
  candidate.SetRouteView(result.route, b.Finish());
}
Publish(candidate, matching_version_edit);
```

该循环的复杂度是受影响 handle 数，不是 route 全部 key 数。输入 handle 被多个
输出 route 使用时，每个 route 各自生成 remap；不能把一个 route 的 locator 直接
复用于另一个 route。

### 14.3 Rebase install

```cpp
auto source = snapshot.RouteView(route);
auto image = BuildCanonicalLatestKeyImage(source);
auto dense = AssignDenseHandles(image, source.locator);
auto index = BuildHandleCuckoo(image, dense);
auto locator = BuildLocator(dense);
ValidateEveryLiveKey(image, index, locator);

PublishIfGenerationUnchanged(route, source.generation,
                             RouteHandleView{index, locator, ...});
```

`BuildCanonicalLatestKeyImage()` 只在 rebase/recovery/trust rebuild 中使用，不能放进
普通 flush 或 scatter 热路径。

### 14.4 冻结发布与 poison（generation 链断裂时）

回放跳过一条记录（generation 链断裂）后，canonical log 无法再为每个活 key
背书，route 进入冻结态（`replay_poisoned`）：

- 此后一切 live/recorded flush 都是 log-only 冻结发布：key 以 null handle 进
  log，locator 与 cursor 不动，永不建表，读走正确 fallback；
- `NeedsRebase` 对 poisoned route 恒为真；monitor 每轮尝试 `RebaseRoute` 治愈，
  成功即发 `kHandleSnapshot` 记录并清除 poison；
- `BuildInitialHandleState` 与 monitor 候选拒绝一切 poisoned route；
- 快照安装是前向整体安装，天然清除 poison。

冻结是粘滞的：`replay_poisoned` 一旦置位，只有完整可信的快照安装或成功的
rebase 能清除。`locate_newest` 返回 `NotFound` 表示该 key 最新版本在底层，
重建 image 中合法剔除（clean-miss 交给底层）。

## 15. 测试与验收

### 15.1 编码和索引单测

- 8-bit 命名空间边界、`handle=0` 空值、最大合法 handle（254，`handle+1`
  编码下 code 255；handle 255 会绕回 code 0，必须拒绝）、`Amax'+2<=256` 校验；
- 24-bit pack/unpack、fingerprint 提取、bucket 12 B 步长对齐（零填充断言）；
- 4-slot 双桶、relocation、stash、collision group；
- locator chunk COW 只复制受影响 chunk；
- 同一 SST 被多个 handle 指向时的 direct lookup（含 prestage SST 跨 route alias）；
- prestage handle 分配/consume/remap 全周期单测（flush→scatter→sink）。

### 15.2 正确性矩阵

必须覆盖：

1. clean hit、clean miss、full-key false candidate；
2. partial dirty bucket、Untrusted fallback；
3. 单个 child 空输出和连续多个空输出；
4. partial scatter 后新增 flush；
5. 多个输入 handle 合并到一个输出 SST；
6. sink trivial move、sink overlap merge、sink 删除 key；
7. point delete、range tombstone 覆盖/不覆盖；
8. 多版本和 snapshot sequence；
9. rebase 与并发 flush/scatter 交错；
10. old snapshot 在新 locator 发布后继续读旧文件；
11. Manifest rollover + delta replay + restart；
12. 单 route Manifest-only rebuild；
13. Cuckoo 插入失败、collision directory、trust 恢复。

每个 case 都必须与 Full-L0 oracle 或标准 RocksDB Get 做差分，特别检查：

```text
found value、deleted、NotFound、fallback 次数、LookupFile 次数
```

### 15.3 统计指标

读侧至少记录：

```text
handle_direct_hit
handle_authoritative_miss
handle_full_key_miss
handle_partial_dirty_fallback
handle_untrusted_fallback
handle_fallback_sst_probes
handle_bottom_probes
handle_lookupfile_calls
```

写/后台至少记录：

```text
handle_flush_allocations
locator_remap_count
locator_empty_count
handle_retire_count
rebase_count
rebase_keys
rebase_duration
max_allocated_handle_count
locator_bytes
collision_directory_bytes
```

验收要求：

- clean hit 的 direct path 只有一次 `LookupFile`；
- clean miss 不探测非底层 SST，bottom 至多一次；
- fallback 始终只访问对应 route 和唯一 bottom candidate；
- 任意状态不出现假阴性；
- 普通 scatter 的额外元数据写入量与受影响 handle 数成正比；
- rebase 之外不存在 route 全量 Cuckoo 重建；
- 旧 snapshot 和新 snapshot 的结果均正确。

### 15.4 性能验收

至少比较三组：

1. 单版本 `readrandom`：KSE 路径 vs Handle-Locator；
2. 多版本、部分 miss、范围墓碑：两者的 direct hit/fallback 比例和 SST 探测数；
3. 随机写、scatter、sink 混合：flush、Compaction、rebase 的 CPU 和 wall time。

报告必须把恢复/预热与纯 read 阶段分开。Handle 方案的预期优势主要来自：

- 去除 epoch/FIFO 解码；
- 去除 layer/path 扫描；
- locator 一次数组访问；
- scatter 不逐 key 改写 Cuckoo。

若 SST I/O 占绝大多数，ops 提升可能有限；此时必须用 CPU profile 和
`LookupFile` 计数区分“少探测 SST”与“索引 CPU 过重”。

## 16. 开关与部署顺序（已定案：直接替代，无兼容）

已拍板：Handle-Locator **直接替代 KSE，不做兼容与双路径 flag**。
`ConfigPayload.enable_epoch_handle_locator` 保留为弃用 no-op（引擎已无 KSE
分支），旧 DB 不兼容是有意为之。

```cpp
uint32_t handle_alias_budget_factor = 2;
uint32_t handle_rebase_threshold_pct = 80;
```

部署顺序（均已完成，以全部正确性测试跑通为停止条件）：

1. 先实现公共 Cuckoo traits 和 locator 单测；
2. 实现 HandleView 与 Manifest snapshot/delta；
3. 接入 flush，保持 scatter/sink 旧路径做差分；
4. 接入 scatter locator remap；
5. 接入 sink key 删除和 bottom range；
6. 接入 Get direct path；
7. 接入 rebase、容量和 trust monitor；
8. 完成 restart、partial scatter、空输出、多版本和压力测试后再开放选项。

后续收尾（与上面同一次验收）：

9. KSE 死代码删除：`RouteLatestIndex`、`PrestageLatestIndex`、KSE builder、
   `RouteState::cuckoo`、第二张 prestage 表、`TreeConsumesLocation` 均已删除；
   `LocateKse`/`ComputeEAdj` 保留给 dev tool（`epoch_unit_driver` 的 partition
   位置数学自测），引擎读/写路径不再引用；
10. rollover fold 对含 null-handle key 的 route 做 passthrough（§11.1）：冻结链
    在 rebase 治愈前不得折成快照，原样透传原始记录，重放走冻结分支后由 rebase
    治愈；
11. 非 sink 叶子禁止按 `target_file_size_base` 切分（已实现，非 planner 手术）：
    一个 handle 只定位一个文件，切分会把同一 handle 的 key 打散，locator 无法
    表示——这是正确性必要条件（安装层 `AppendSst` 单文件槽位、`assert(size==1)`
    + `.front()`、FIFO closure 计数三处共同锁定），不是偏好。实现为 ordered
    模式下每个 subcompaction 恰好覆盖一个终叶（边界即叶边界），native
    `CompactionOutputs::ShouldStopBefore` 在尺寸阈值处咨询 epoch 按 key 的
    policy：终叶为 sink 才允许切分，stage 叶一律单文件。vanilla 默认行为不变
    （policy 为空）；sink（range-disjoint + 二分 + install 遍历 vector）保持
    切分；
12. rebase 探测 `locate_newest_` 不得 `delete` arena 拥有的迭代器
    （`BlockBasedTable::NewIterator` 在 arena 非空时 placement-new，调用方禁
    止释放）：probe 改走堆迭代器（传空 arena）；另两处 arena 用法（merge 归并
    的裸指针 + `ScopedArenaIterator`）经核查模式正确。附带：probe 不再触碰裸
    `cfd_->current()`（flush 安装/recovery 线程无 DB mutex，并发 LogAndApply
    可释放 Version），改为由不可变快照自带的 `SstRef` 合成 `FileMetaData` 按
    号开文件；
13. 桶数几何单 lineage 规则：所有 payload 写方（flush/scatter/sink/
    `SnapshotOf`）统一用 checker 公式 `index?.bucket_count() :
    recorded_bucket_count`，live 构建出新表时同步 `recorded_bucket_count`。
    反例：空 sink（无删除时不 clone resident index）曾以 Available + 0 桶提交，
    fold last-wins 归零后 replay 的 scatter 校验（`scatter changes trust`）
    在 open 时爆炸，而 live 因 state 内 recorded 完好而不受影响——只在大规模
    （空 sink + rollover fold + 折后 scatter 三者齐备）现形；
14. sink 删除扫描的门必须是 poison 标志而非 trust（`kAvailable=0`、
    `kPartiallyUntrusted=1`、`kUntrusted=2`）：`processed_dedup` 探针路径与
    trivial 分支都曾以 `trust != Untrusted` 整路由跳过，但 Untrusted 包含
    “capacity-refused 型”（无 poison、无 index、几何完好）——它的 live
    handle 仍必须上报，否则消费其文件后悬空（指向已删除 SST），fold 快照携
    死文件导致 open replay 以 `snapshot file not live` 失败（live 读经
    fallback 仍正确，故只在 reopen 现形；manifest 确定性回放可复现）。修复：
    两分支一律以 `replay_poisoned` 为门（与 install 侧 frozen 分支同条件）；
    无 index 路由回退到“canonical log × merge 集合”交集扫描（handle 取自
    log，merge 未见的不列，locator 判定存活——与 trivial 分支同 race 语义），
    processed 集合每任务懒构建一次，每路由只扫一次。retire 侧本就只依赖
    refs+locator，无需改动。scatter remap 无 trust 门（只看 locator+refs），
    不受影响。

任何一个阶段出现 generation 不一致、locator 越界、Cuckoo trust 丢失或 Manifest
半提交，都必须保留旧 view 并走 fallback；绝不能为了性能发布不完整 HandleView。

## 17. 最终系统形态

在稳态、Cuckoo 可用且没有 snapshot 版本冲突时，点查形态为：

```text
(route, key)
  -> route-local Cuckoo 一次 probe
  -> 短 handle
  -> locator[handle] 一次数组访问
  -> LookupFile(one SST)
  -> full-key/sequence/range-tombstone terminal decision
```

scatter 只做 route-level locator remap；sink 只对真正进入 bottom 的 key 做删除；空
逻辑槽位只占据明确的 locator/Manifest 状态，不压缩其他 handle 的相对位置；rebase
只在历史 handle 接近常数倍预算时对单 route 后台执行一次。

这套方案把 per-key 的时间位宽压缩为接近 `log2(H(f-1))`，把必须保留的历史变化
转移到 route-level indirection，并保持：

- 读端无业务锁、固定常数级内存操作；
- clean hit 单 SST 探测；
- clean miss 不扫描非底层；
- partial scatter 不错位；
- Manifest 可全量或单 route 恢复；
- 普通 flush/scatter/sink 只做最小增量；
- 在不牺牲正确性的前提下，历史 handle 不会无限膨胀。

## 18. 必须保持的系统不变量

以下不变量是实现的正确性边界，而不是优化建议。任何无法满足不变量的批次都不
得发布为 `Available`。

### 18.1 route ownership

Handle 是 route-local 的，因此一个 route 的所有非底层输出必须继续属于同一个
route。Compaction 可以改变 stage、logical slot 和物理 file，但不能把一个 route
的 key 静默安装到另一个 route 的 HandleView 中。若物理规划确实改变了 route
ownership，必须把它视为两个 route 的 sink/install：在目标 route 为 key 分配新
handle，并在同一 publication 中从源 route 删除旧引用。

### 18.2 唯一定位

对任一已发布 snapshot 和任一 live key，必须同时成立：

```text
key 在 route Cuckoo 中至多有一个有效 handle
有效 handle 在 locator 中恰好有一个 state
state == kFile 时 file_number != 0 且该文件属于该 snapshot
state == kEmpty/kRetired 时 direct probe 不能作为权威结果
```

`kEmpty` 只表示逻辑槽位没有物理 SST，不表示 route 中没有该 key。`kRetired` 只
能出现在没有 live key 引用且旧 snapshot 已经释放的 view 中；恢复遇到这种状态
必须按记录顺序重建引用，不能直接把它当成当前 key 的定位结果。

### 18.3 snapshot 原子性

一次 publication 的原子单位是：

```text
VersionEdit + physical file visibility + affected RouteHandleView(s)
             + bottom range/tombstone metadata
```

读者不允许观察其中一部分。所有新对象先在 gate 外构建，再在 coordinator 内用
generation 校验并一次替换指针；校验失败时丢弃候选 view 并重算，旧 view 保持可读。

### 18.4 Cuckoo 结论的权限

只有 `Available` 且两个候选 bucket 都未置 dirty 的 Cuckoo 才能产生：

```text
hit       -> 一个 direct locator 候选
miss      -> 非底层没有该 key 的权威结论
```

任何 full-key collision、locator 空槽、generation 不匹配、文件不可见、snapshot
版本不满足或候选 bucket dirty，都会取消该次 Cuckoo 结论并进入 fallback。fallback
必须检查同 route 的非底层成员，再检查有序 bottom 的至多一个覆盖文件；不能访问其
他 route，也不能把“没有探测到文件”当作权威 miss。

## 19. 事务、失败和重试语义

### 19.1 publication 阶段

每个 flush/scatter/sink 采用四阶段状态机：

```text
Prepared -> Persisted -> Installed -> Retired
```

`Prepared` 只包含锁外生成的 immutable candidate 和最小 delta；此时读者看不到新
文件。`Persisted` 表示 VersionEdit 和 Handle delta 已经按 RocksDB 日志语义可靠
落盘，但仍未替换内存 snapshot。`Installed` 才将 Version、locator 和 Cuckoo view
一起发布。旧 view 在所有 reader 释放后进入 `Retired`。

任意阶段失败都遵循以下规则：

- `Prepared` 失败：直接释放候选对象，不修改 route 状态；
- `Persisted` 失败：不得安装内存 view，重试使用同一 input generation；
- `Installed` 前检测到 generation/file identity 冲突：放弃候选并重新规划；
- 已安装后后台清理失败：不回滚已发布 view，只保留旧文件到 RocksDB 认为安全的
  obsolete 生命周期；
- 恢复遇到不完整尾记录：截断到最后一个完整 publication，后续 route 发布
  `Untrusted` 并走 fallback。

Manifest delta 必须包含唯一的 `publication_id` 和单调 `record_seq`。重放时先按
`record_seq` 去重，再检查 `publication_id` 的 begin/commit 完整性，避免崩溃在同一
批次重放两次造成 handle 引用计数或 locator generation 回退。

### 19.2 并发重试

CompactionJob 不持有 publication gate。Job 输入携带：

```text
route_generation
input_file_numbers
input_locator_generations
```

安装只允许在这些值仍与当前 snapshot 相等时进行。无关 route 的更新不使该 Job
失效；同 route 只有实际重叠 handle 或 file 被更新时才重试。重试不能原地修改已
发布的 Cuckoo/chunk，必须生成新的 candidate。

## 20. Canonical image、恢复和重建边界

Handle index 本身不是 key 的权威数据源。为使恢复和 rebase 可重复，系统定义
route 的 canonical latest-key image 为：每个 live key 的 `hash128`、当前 handle、
sequence/deletion 标志和所属 route。实现可从以下两种来源获得它：

1. Manifest route snapshot/delta 中的 canonical image checkpoint；
2. 若 checkpoint 被截断或校验失败，从当前 Version 可见的 route SST 重新扫描构建。

Manifest snapshot 只需保存 hash identity，不必保存 value；只有真正发生 128-bit
hash 假设之外的外部 key 冲突时，collision directory 才保存完整 key identity。
因此 snapshot 可以重建 Cuckoo 和 locator，同时不把 value 数据重复写入 Manifest。

恢复流程必须先恢复物理 Version，再恢复 route metadata，最后构建 Cuckoo。不能在
物理 file 尚未确认可见时发布 locator；file 缺失时对应 route 直接为 `Untrusted`。
rebase 与恢复使用相同的 image 校验规则：每个 image entry 恰好出现在一个 Cuckoo
slot，且其 handle locator 唯一指向包含该 key 最新可见版本的 SST。

## 21. Handle 分配、别名和回收的精确定义

### 21.1 分配规则

一个 flush 输出一个 source SST 时，为它分配一个新的 route-local handle——prestage
SST 在此与其他 source 一视同仁（按触及 route 逐个分配，顺序见 §8.1）。一个
batch 内同 route 的所有 key 更新共享这个 handle；同一 key 的旧 handle 引用只在
新 view 成功安装后递减。删除只产生 `remove` delta，不复用尚未 retired 的 handle。

handle 分配器采用单调 `next_handle` 加 free-list（payload 固定 8-bit，见 §4.4）：

```text
先取 free-list 中已确认安全的 handle；否则使用 next_handle++；
next_handle == 255（1..254 已分配完，§4.4）或 alias_count 接近 Amax'（含 prestage，§3.1）时，先排队 rebase；
rebase 未成功不得安装会超出 namespace 的 flush。
```

### 21.2 alias 与 scatter

scatter 将多个输入 handle 合并到一个输出文件时只写 locator remap，因此会产生
短期 alias：`h1, h2, ... -> output.sst`。alias 不改变 key 的 Cuckoo payload，也不
改变 refcount。只有当一个输入 handle 的引用数降为零并且没有旧 snapshot 使用它时
才可以 retire。若一个输入 handle 的 key 被拆入多个输出，必须在 Job 结果中显式
报告该拆分；安装端不得选择任意一个文件，必须执行 route-local rebase 或为拆分
输出分配新 handles。

### 21.3 rebase 触发与安全阈值

使用以下任一条件触发后台 rebase：

```text
next_handle * 100 >= kHandleMax(254) * threshold_pct（默认 80）
replay_poisoned == true（冻结链必须先物理重解）
```

`NeedsRebase(state, threshold_pct)` 即实现该判定。rebase 需要旧、新 view 同时
存在，因此容量预算至少按 `old_bytes + new_bytes +
build_scratch` 计算。容量不足时保留旧 view 并将 route 标为 `PartiallyUntrusted` 或
`Untrusted`，读端 fallback；不能通过压缩 locator、复用未确认安全的 handle 或
丢弃 dirty bucket 来“勉强完成”。

rebase 需要旧、新 view 同时存在，因此容量预算至少按 `old_bytes + new_bytes +
build_scratch` 计算。容量不足时保留旧 view 并将 route 标为 `PartiallyUntrusted` 或
`Untrusted`，读端 fallback；不能通过压缩 locator、复用未确认安全的 handle 或
丢弃 dirty bucket 来“勉强完成”。

## 22. 成本模型和预期收益

令 `A = c_bank * c_rebase * H * (f - 1)`，`B = ceil(A / load_factor)` 为 Cuckoo
bucket slot 容量，`K` 为本批受影响 key/handle 数，`R` 为 route 数，则：

| 操作 | 预期时间复杂度 | 额外分配/IO |
|---|---|---|
| clean point get | `O(1)` CPU + 1 SST lookup | 0 |
| clean miss | `O(1)` CPU + 至多 1 bottom lookup | 0 |
| ordinary flush | `O(K)` | 受影响 bucket/locator chunk + 一个 delta |
| scatter install | `O(number of input handles)` | 受影响 locator chunk + 一个 delta |
| sink install | `O(number of removed live keys)` | 受影响 bucket/locator chunk + 一个 delta |
| rebase/recovery rebuild | `O(live keys in one route)` | 一次 route 级新表峰值 |

相比现状 32-bit entry（route `Pack(tag16,KSE16)`、prestage `Pack(fp28,slot4)`，
均为 4 B/entry），handle entry 固定 24-bit（fp16 + handle8），主表内存下降 25%。
fingerprint 从 16/28-bit 统一为 16-bit：单次 lookup 约 `1.2e-4` 概率多一次经
full-key 验证否决的无效 SST 探测，不影响正确性；换来的是 prestage 并入同一张表
（省掉整张 prestage Cuckoo 及其每次探测）。

读性能的上限由一次 `LookupFile` 和 TableReader 内部 index/filter 检查决定。Handle
方案不能消除 SST 的实际 I/O，但应消除 epoch 运算、layer 扫描、Registry 二次解析、
候选 vector 构造和无关 route 探测。写性能的主要成本是受影响 bucket 的局部 COW 和
一条 Manifest delta；全量 route Cuckoo clone 只能出现在 rebase/recovery。

## 23. 实现清单和验收门槛

实现合并前必须逐项确认：

1. Cuckoo traits 的 pack/unpack、candidate bucket pair 和 collision group 定义已
   固定，并有边界单测；
2. `RouteHandleView`、locator chunk 和 collision directory 都是 immutable，发布
   只有一个原子 root 替换；
3. flush、scatter、sink 都生成最小 route delta，普通批次不扫描 canonical image；
4. split-handle、空输出、partial scatter、sink overlap 和 trivial move 都有显式
   安装测试；
5. clean hit/miss、dirty、Untrusted、full-key collision、snapshot 和范围墓碑都
   有分支矩阵测试；
6. Manifest rollover、尾记录截断、重复 publication、全量恢复和单 route 恢复均与
   oracle 差分；
7. rebase 交错 flush/compaction 时旧读者和新读者均能得到正确版本；
8. 统计 `LookupFile` 次数、fallback SST 数、direct hit/miss、locator remap、
   rebase duration 和 peak bytes，并区分恢复、预热和纯 read 阶段；
9. 无兼容开关：Handle-Locator 直接替代 KSE（§16），`enable_epoch_handle_locator`
   仅保留为弃用 no-op；未完成全部正确性验收前不得打开生产默认值。

最终验收必须同时满足：

```text
任意可见 key 无假阴性、无旧版本误读；
clean hit 恰好一次 direct LookupFile；
clean miss 不探测非底层且 bottom 至多一次；
fallback 只访问对应 route 及其唯一 bottom candidate；
普通 flush/scatter/sink 不发生全量 Cuckoo/locator clone；
恢复、rebase、并发 publication 不产生半发布 view；
读写和 Compaction 的 CPU/IO 不因无关 route、冗余序列化或全局锁显著放大。
测试key随route均匀分布。
```

# Route Cuckoo 身份仲裁与 Sink 缩容方案

## 1. 身份语义

Route Cuckoo 的最小身份单位是 compact 身份：

```text
identity = (fingerprint16, aux16)      // side block 中的 5B 记录
tag      = Fingerprint(hash.high64)    // 槽中保存的 16-bit 匹配位
b1/b2    = 由 aux 与 fingerprint 归一化出的候选桶对
```

主表采用 4-slot bucket 和双桶探测。**每个 compact 身份最多只有一个常驻代表**：FIFO
最新的写入者。代表之外的元素不占用任何常驻内存：

* 同一身份的旧版本（同一个完整 key 在更旧的非底层 SST 中）；
* 恰好与代表共享 tag、甚至共享归一化候选桶对的不同完整 key。

注意第二类是真实存在的：`FindBuckets` 只按 tag 匹配，所以两个 tag 相同、归一化候选桶
对也相同的**不同**身份无法同时常驻 —— 后写入的会覆盖先写入的。这不是损坏，而是设计
的一部分：一个身份一个槽，覆盖是正常的 upsert 语义。

规则：

- tag 相同、归一化桶对不同：两条独立 entry，互不影响；
- 完整 key 相同（同一身份的旧版本）：覆盖，只更新 handle/file 事实；
- 完整 key 不同但身份相同或归一化桶对相同：后者覆盖前者，两者都不进任何 side 结构；
- **不维护 `tag -> keys`、`CollisionGroupId` 或任何 side collision directory**。

## 2. 为什么不需要 collision table

写入端在 flush 时只知道“本次的 key 及其身份”，不可能知道 Cuckoo 中该身份当前属于哪个
完整 key。因此任何“先判断这是 upsert 还是身份冲突”的做法在写入端都无法实现。正确的
做法是**根本不判断**：

1. **无条件覆盖。** flush 对每个身份直接做 newest-wins 的 upsert，不需要知道旧代表是谁。
2. **sink 无条件删除。** sink 退休一个 handle 时，直接移除该 handle 的 Cuckoo 条目和
   locator 事实，不检查该身份是否还有其它 live key。这是安全的：更深的文件更旧，当代表
   所在的源一路沉到 `H-1` 时，同一身份的其它 key 必然已经先进入 bottom。此时该身份的空缺
   正是**权威 miss**，不构成假阴性。
3. **scatter 只 remap。** scatter 只把 `locator[handle]` 指向新的非底层 SST。它不可能
   改变某个身份的代表 key，也不会改变任何 FIFO 顺序。
4. **rebuild 按 FIFO 重放。** 重建只要按 §3 的 FIFO 顺序重放 side block 记录，第一个
   （最新）记录自然成为唯一代表，与增量路径的结果一致。

读端的兜底能力是这套论证的另一半：一次落在错误代表上的查询，会在 SST 级 full-key 校验
中被判负，从而转入 route-local fallback。因此覆盖既不会造成误读，也不会造成漏读。

不一致的证据损失（side block 缺失、损坏、插入失败、namespace 耗尽）仍然只扩大局部
fallback：标记对应候选 bucket pair 为 dirty，或把整条 route 标记为 Untrusted。

## 3. FIFO 顺序（唯一 recency 定义）

“FIFO 顺序”只有一个定义：**stage 深度优先，同 stage 内 epoch number 从新到旧，
file number 仅作为确定性 tiebreak**（`EpochFileNewerThan`）。

* 更浅的 stage 永远更新：一个 stage 槽只可能来自它自己的上一层闭包在本次 compaction 中
  退休的 slot，所以 `stage(i)` 的任意文件都比 `stage(i+1)` 的任意文件新。
* 同一 stage 内 epoch number 越大越新：flush 和 compaction 输出都会预留新的 epoch number。
* **file number 不是 recency。** scatter 输出带着全新的 file number 和全新的 epoch
  number，却承载旧数据。任何按 epoch number 降序或 file number 降序单独排序的做法都会
  把 scatter 输出排到比它更新的 stage 文件之前，从而把旧版本选成代表（陈旧读）。

Version 恢复的文件遍历顺序、每个 route 的 source 列表顺序、以及
`RouteProjectionInput::order`，全部由 `EpochFileNewerThan` 给出。projection builder 只
依赖这个顺序做“每个身份第一条记录成为唯一代表”的仲裁。

## 4. 读路径的落点与兜底

```text
tag/b1/b2 -> Cuckoo 双桶探测
  -> clean miss（两个候选桶都可信）：权威 miss，直接按 bottom 范围定位
  -> 命中：handle -> locator[handle] -> 一个非底层 SST -> 普通 TableCache::Get
       -> full-key hit：返回最新版本
       -> full-key miss：转 route-local fallback（代表不是查询 key）
  -> dirty bucket pair / Untrusted：不采信探测结论，直接 route-local fallback
```

外部不存在的 key 仍可能与常驻 entry 产生 16-bit fingerprint 假阳性。它最多形成一个 SST
candidate；full-key miss 后进入 fallback，不会返回错误值或假阴性。

`Cuckoo clean miss` 只有在两个候选 bucket 都可信、且 range plane 完整时才算权威 miss；
range plane 缺失或不完整时直接走 native tombstone-aware fallback。

## 5. 身份概率与内存

设物理 slot 装载率为 `alpha`。一个 key 与另一个 key 共享 16-bit tag **并且**共享归一化
候选桶对的概率近似为：

```text
Pambiguous ~= 8 * alpha / 65535
```

在 route 容量 8,388,608、约 5,368,710 keys 的示例中，物理装载率约 57.6%：

```text
Pambiguous ~= 0.00703%
```

这个量级的歧义不值得任何常驻结构：它由 SST 级 full-key 校验吸收，代价是极少数请求多
一次 route-local fallback。因此 resident 成本严格保持

```text
3 B / resident identity（fingerprint16 + handle8）
```

不含 key 字节、owner 记录、版本记录或任何第二份索引。locator 的规模由有限 handle
namespace 决定，dirty bitset 由 bucket pair 决定，range plane 由 tombstone fragment
数量决定。

## 6. Sink 缩容触发条件

route Cuckoo 基础容量保持：

```text
C0 = 65536 entries
```

扩容档位为 `C0 * growth_factor^k` 序列（`growth_factor` 默认为 2）。除首次建表（目标为
C0）外，每次普通 grow 的目标容量严格为当前容量乘以 `growth_factor`（`NextGrowCapacity`），
不做多档跳跃：与 shrink 一样，容量是已提交的持久化元数据，不是每次 resize 从 live key
数重新推导出来的量。

只有一次已经成功发布、并且确实从该 route Cuckoo 删除了 live entries 的 sink，才能创建 shrink hint。flush、scatter、周期性 monitor、重启和单纯容量压力都不能独立触发缩容。

全部满足时允许缩容，且目标容量**严格为当前容量的一半**（`ShrinkTargetCapacity`）：

```text
post-sink state == Available
sink_deleted_live_entries > 0
Ccurrent > C0
live_entries * 100 < Ccurrent * 35

Ctarget = max(C0, Ccurrent / 2)
Ctarget < Ccurrent
```

35% 使用严格小于作为触发条件，恰好 35% 不触发。缩容是一次**单档**操作，不是任意比例，
也不是 `Ccurrent/2^k` 的多档下降：容量是已提交的持久化元数据，不是每次 resize 从 live
key 数重新推导出来的量。这与“grow 使用当前容量乘 2”严格对称。

`Ctarget = Ccurrent/2` 与 35% 触发条件共同保证缩容后的装载率必然低于 70%：
`live < 0.35 * Ccurrent` 且 `Ctarget = Ccurrent/2`，所以 `live / Ctarget < 0.70`。70% 因此是
触发条件的推论，不需要在构建时再单独校验一次；它与 90% grow 水位之间至少留 20 个
百分点的间隔，避免 grow/shrink 抖动。

C0 是唯一下限，`Ccurrent == C0` 永不缩容，所以不存在“缩到 C0 后装载率仍低于 35% 就
继续缩”的情形。一次 sink 只产生一次缩容机会；没有新的 sink 删除就不得再次缩容。

## 7. Shrink hint

sink 完成 route Cuckoo 删除并发布 post-sink state 后，才允许生成：

```text
ShrinkHint {
  route
  post_sink_generation
  current_capacity
  post_sink_live_entries
  deleted_live_entries
}
```

hint 不复制 Cuckoo 或完整 key 集合。若 sink 只推进逻辑位置、删除集合为空，或删除的 key
已经不在 Cuckoo 中，不生成 hint。

monitor 可以合并同 route 的多个 hint，但不得把没有 sink 因果关系的普通低装载率 route加入缩容候选。

## 8. 缩容构建与发布

缩容不是原地 resize。旧 generation 可能仍被无锁 Get 持有，必须使用 snapshot rebuild：

1. monitor 读取最新 route snapshot；
2. 验证它仍对应 hint 的 post-sink generation，状态为 Available，并满足 35% 条件；
3. 计算 `Ctarget = max(C0, Ccurrent/2)`（严格一半），并确认 `Ctarget < Ccurrent`；
4. 为完整 `Ctarget` 申请 BuildReservation；
5. publication gate 外按 §3 的 FIFO 顺序从 live 非底层 point side block 重建新 Cuckoo；
6. 同一次构建中重算候选桶对并生成 dirty bitset（若仍有任何条目无法容纳）；
7. catch-up 构建期间的 flush/sink delta；
8. gate 内重新验证 generation、live count 和 35% 触发条件；
9. 验证全部 live 身份均可表示、无 insertion failure、dirty bitset clean；
10. 一次发布 `Available + Ctarget`；
11. build capacity 转 resident，旧 resident 转 retired；
12. 旧 SuperVersion 的最后读者退出后释放旧表和 RetiredCapacity。

有限 Q 下必须计算真实并存峰值。构建阶段旧表和新表同时存在，不能因为最终容量会下降而透支 hard limit。预留失败只取消或推迟 shrink，不能撤销已经提交的 sink。

## 9. 并发与取消

以下任一条件发生时，shrink candidate 不得发布：

- source generation 已变化且 catch-up ring 不完整；
- 并发 flush 使 live count 不再低于 35%（`live * 100 >= Ccurrent * 35`）；
- `Ctarget` 不再严格小于当前容量（`Ccurrent == C0`）；
- route 已启动 grow、trust rebuild 或另一 shrink；
- Cuckoo placement 构建或内存分配失败；
- Manifest/LogAndApply/publication 失败。

候选失败后继续使用原有 Cuckoo，不改变 trust state，不产生读 fallback。下一次是否重试仍需要有效 sink hint；不得由一个陈旧 hint无限重试并阻塞 grow。

如果 shrink 构建期间 route 发生新的 sink，可以 catch-up 删除；如果发生 flush 插入，也可以 catch-up，但最终必须重新检查 35% 触发条件（`live * 100 < Ccurrent * 35`，`Ccurrent` 仍是本候选的 source 容量）。无法证明完整 catch-up 时直接丢弃候选。

## 10. Trust 状态关系

普通 shrink 只接受 `Available` source。

- `PartiallyUntrusted`：进入 trust rebuild 候选，不把缩容当作清除 dirty bit的捷径；
- `Untrusted`：按正式 rebuild 流程恢复；
- sink 后同时满足 trust rebuild 和 shrink 条件：正确性 rebuild 优先，目标容量只有在存在有效 post-sink hint 时才允许低于旧容量；
- shrink 成功结果必须是 `Available + clean dirty bitset`。

dirty bucket pair 限制影响范围：只有候选桶对涉及 dirty 的查询走 fallback。整条 route 只有
在无法归因的 entry 损失时才发布为 Untrusted。

## 11. Manifest 与恢复

Manifest route capacity record 必须保存当前 Cuckoo 容量档位及其 generation。Cuckoo
bucket array 仍是派生内存结构，不直接持久化。

恢复规则：

- 按 §3 的 FIFO 顺序读取 live 非底层 point side block；
- 使用 Manifest 记录的容量档位（route 级 committed record）；
- 每个身份第一条（最新）记录成为唯一代表，后续同身份记录被覆盖；
- 全部完成后一次发布 Available；
- 容量不足时发布 Untrusted/nullptr 并走 fallback；
- 不得仅因 reopen 后 key 数较少就选择更小容量，否则等价于没有 sink 触发的隐式缩容。

只有已经成功提交 shrink publication 的较小档位才能进入后续 Manifest record。

## 12. 实现改造边界

`RouteHandleIndex::ApplyCompact` 对输入做一次身份去重（`seen_identities`），第一条记录
胜出；`FindBuckets` 仍然只按 tag 匹配。以下内容**不得**存在：

```text
不得存在:
  CollisionGroupId
  tag -> representative / tag -> all keys
  side collision directory / pending collision 集合
  RouteProjectionKeyResolver / dirty_sources
```

容量 coordinator 的 shrink build 类型遵守：

```text
Resident + Build + Retired <= Q
```

Q=0 表示无限制；有限 Q 下 shrink build 可使用 hard-limit admission，因为它最终释放容量，但不能超过 100% Q。

所有改造保持：

- 32-bit `fingerprint16 + handle8` 主 payload不变；
- handle 编码和 direct locator不变；
- Get 无业务互斥锁；
- route state 一次原子发布；
- flush/sink 只记录最小增量；
- scatter 只做 locator remap。

## 13. 正确性测试

身份仲裁测试：

- 同一身份的重复记录只保留一条 entry，且代表是最新的文件；
- tag 相同、归一化桶对不同的两条身份同时常驻，互不干扰；
- tag 相同**且**归一化桶对相同的两条身份只留一条代表，route 仍为 `Available`、无 dirty
  位，两条 handle 都可定位，落败 key 由 SST 级 full-key 校验转入 fallback；
- 不存在的 key 在完整 range plane 下得到 clean miss，直接 bottom 定位；
- 外部 fingerprint 假阳性 full-key miss 后 fallback 返回正确最新版本；
- 每个 live 非底层 point 记录都满足：探测命中，或其候选桶对被标脏（不变式测试）；
- FIFO 顺序测试：更浅 stage 的文件比更深 stage 的文件新，即使后者 epoch number 更大；
  scatter 输出不会因为拿到新 epoch number 而被排到更浅文件之前。

缩容测试：

- `Ccurrent==C0` 永不缩容；
- sink 未删除 live entry 不触发；
- 35% 不触发（恰好 35% 也不触发），低于 35% 触发；
- 缩容目标始终严格等于 `max(C0, Ccurrent/2)`，既不是任意比例也不是多档下降；
- `Ccurrent/2` 与 35% 触发条件共同保证缩容后装载率 < 70%；
- 一次 sink 只产生一次缩容机会，没有新 sink 删除时不连续缩容；
- 并发 flush 使 live count 回到 35% 以上时取消 shrink；
- build reservation不足、构建失败或 publication 失败时旧表保持可用；
- 旧读者在 shrink 发布后仍可安全读取旧 generation；
- capacity 三账户始终守恒且不超过 Q；
- shrink 后 reopen 保持已提交容量档位；
- range tombstone、point deletion、snapshot 和 iterator 差分全部一致。

## 14. 性能验收

必须报告：

- route key 数、物理装载率、身份歧义命中率；
- direct hit、authoritative miss、dirty-pair fallback 和 full-key false-positive fallback 比例；
- 每次 Get 的平均 SST probe；
- shrink build CPU、读取 side block 的字节数和 publication 时间；
- shrink 前后主表、bitset 和 COW 的真实内存；
- grow/shrink 次数及是否出现水位抖动；
- readrandom 吞吐与 fallback 比例。

验收目标是使正常 route 查询保持单次 Cuckoo + 单 SST probe，同时让 sink 后长期空闲的扩容 table 逐级回收空间，并且任何缩容失败都不影响已提交数据和读正确性。

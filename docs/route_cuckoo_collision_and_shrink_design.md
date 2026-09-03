# Route Cuckoo 碰撞修正与 Sink 缩容方案

## 1. 问题与目标

当前 `RouteLatestIndex` 的 entry 为：

```text
fingerprint16 + KSE16 = 32 bit
```

主表采用 4-slot bucket 和双桶探测，但当前 collision directory 按整个 route 内的 16-bit fingerprint/tag 分组。这个范围严重过宽：查询同时知道两个候选 bucket，相同 tag 但候选桶对不同的 entry 并不冲突。

以 `fanout=8`、64 MiB SST、平均 100 B/KV 为例，单周期每 route 约有 5,368,710 个非底层 key。16-bit tag 只有 65,535 个有效值，每个 tag 平均约 81.92 个 key。按全局 tag 分组会使几乎所有 key 进入 side directory，并使当前 non-representative 分支大量 fallback，破坏 4 B/key 的主表目标和单 SST direct lookup。

本方案有两个目标：

1. 把碰撞 identity 修正为 Cuckoo 中真正不可区分的候选桶对，只让极少数 key 进入 side directory；
2. 当一次 sink 确实删除了 live entries，并使扩容后的 route table 严重空闲时，安全地按二次幂档位缩容，使装载率收敛到 35%～70%，同时保持无锁读、Manifest-only 恢复和容量账户守恒。

旧的全局-tag collision 逻辑直接移除，不保留兼容或降级路径。

## 2. 正确的碰撞 identity

对一个 key：

```text
tag = Fingerprint16(hash.high64)
b1  = FirstBucket(hash.low64)
b2  = AlternateBucket(b1, tag)
```

Get 会检查 `b1` 和 `b2`。真正不可仅凭主表区分的 group 是：

```text
CollisionGroupId = {
  tag,
  min(b1, b2),
  max(b1, b2)
}
```

桶对必须规范化为无序 pair。两个 key 的 first bucket 可能互为 alternate bucket；虽然 `(tag,b1)` 不同，但查询访问的是同一对 bucket，仍属于同一歧义组。

规则：

- tag 相同、规范化桶对不同：不是 collision；
- 完整 key 相同：是 update，只更新 KSE；
- 完整 key 不同且 `CollisionGroupId` 相同：进入 exact side directory；
- 不得再维护 `tag -> all route keys` 的全局碰撞集合。

## 3. Side collision directory

Side directory 只保存真正歧义的 group：

```text
CollisionGroupId
  -> [(full-key identity, KSE), ...]
```

不考虑 128-bit full-key hash 碰撞时，可以保存稳定 128-bit key identity，避免复制完整用户 key；若实现要求绝对 full-key 语义，则保存 full key 或在最终命中 SST 中完成 full-key 验证。

读路径：

```text
计算 tag、b1、b2、CollisionGroupId
-> group 不在 side directory：普通双桶 lookup
-> group 在 side directory：按 exact key identity 直接取得 KSE
-> KSE + epoch/FIFO locator
-> LookupFile(one SST)
```

collision group 中的所有 key 都允许通过 exact directory direct lookup，不再保留“只有 representative direct，其余全部 fallback”的规则。

外部不存在 key 仍可能与普通 entry 产生 16-bit fingerprint 假阳性。它最多形成一个 SST candidate；direct SST full-key miss 后进入 route-local fallback，不能返回错误值或假阴性。

## 4. 增量碰撞发现

写端已有 canonical key log，可判断本次 key 是 update 还是新 key：

- update 且 group 非碰撞：更新已有 slot 的 KSE；
- update 且 group 已碰撞：更新 side directory 中该 key 的 KSE；
- 新 key 且候选桶对内没有相同 tag：普通插入；
- 新 key 且候选桶对内已有相同 tag：发现真实 collision group。

32-bit 主表 slot 不携带旧 full-key identity。首次发现 collision 时，如果无法从增量直接获得旧 key identity，禁止猜测或返回任意 payload。该 group 进入 `collision_pending`：

```text
collision_pending group
-> 将对应 b1/b2 标记为 dirty
-> 当前 snapshot 发布 PartiallyUntrusted
-> 涉及该桶对的查询暂时 route fallback
-> 后台从 canonical live-key image 构造 exact group
-> 原子发布完整 side directory
```

多个 pending group 必须合并处理。后台对一个 route 的 canonical live-key image 最多扫描一次，提取本批全部 group；禁止每发现一个 collision 就全量扫描一次 route。

正常 grow、trust rebuild、sink shrink 和 Manifest recovery 都必须重新计算全部 `CollisionGroupId`，并顺带消除 `collision_pending`。

## 5. 碰撞率与目标

设物理 slot 装载率为 `alpha`。一个 key 与其他 key 具有相同 16-bit tag 和相同无序候选桶对的概率近似为：

```text
Pambiguous ~= 8 * alpha / 65535
```

在 route 容量 8,388,608、约 5,368,710 keys 的示例中，实际物理 slot 装载率约为 57.6%：

```text
Pambiguous ~= 0.00703%
普通 direct group ~= 99.99297%
```

真实 collision group 由 exact side directory 处理后，已有 key 的最终 direct KSE 定位率应进一步接近 100%。side directory 规模应接近上述万分之一量级，而不是接近 route 全量 key。

4 B 是主表每个物理 slot 的 payload。考虑低于 100% 的装载率、dirty bitset、COW directory 和 side directory后，真实总内存必然略高于 4 B/live-key；验收必须分别报告主 payload 和总真实内存，不能混为同一指标。

## 6. Sink 缩容触发条件

route Cuckoo 基础容量保持：

```text
C0 = 65536 entries
```

扩容档位为二次幂序列。除首次建表外，每次普通 grow 至少为当前容量的 2 倍；若预测增量更大，可以直接跳到满足装载率要求的更高二次幂档位，但不得使用小于 2 倍的增长比例。

只有一次已经成功发布、并且确实从该 route Cuckoo 删除了 live entries 的 sink，才能创建 shrink hint。flush、scatter、周期性 monitor、重启和单纯容量压力都不能独立触发缩容。

全部满足时允许按二次幂档位缩容：

```text
post-sink state == Available
sink_deleted_live_entries > 0
Ccurrent > C0
live_entries * 100 < Ccurrent * 35
route 没有正在运行的 grow/rebuild/shrink

Ctarget = Ccurrent / 2^k, k >= 1
Ctarget >= C0
live_entries * 100 >= Ctarget * 35
live_entries * 100 <= Ctarget * 70
```

35% 使用严格小于作为触发条件，恰好 35% 不触发。`k` 必须是整数，目标只能是 `Ccurrent/2`、`Ccurrent/4`、`Ccurrent/8` 等二次幂子档位，禁止任意比例缩容。选择满足 35%～70% 的最小合法容量，使缩容尽可能充分；若更小档位会低于 35%，则选择前一个档位。若 C0 下限使所有合法档位都低于 35%，只能缩到 C0，这是基础容量下限导致的明确例外。一次 sink 可以合并多个二次幂档位，但没有新的 sink 删除就不得再次缩容。

缩容后装载率最多 70%，与 90% grow 水位之间至少保留 20 个百分点，避免 grow/shrink 抖动。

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

hint 不复制 Cuckoo、canonical log 或完整 key 集合。若 sink 只推进逻辑位置、删除集合为空，或删除的 key 已经不在 Cuckoo 中，不生成 hint。

monitor 可以合并同 route 的多个 hint，但不得把没有 sink 因果关系的普通低装载率 route加入缩容候选。

## 8. 缩容构建与发布

缩容不是原地 resize。旧 generation 可能仍被无锁 Get 持有，必须使用 snapshot rebuild：

1. monitor 读取最新 route snapshot；
2. 验证它仍对应 hint 的 post-sink generation，状态为 Available，并满足 35% 条件；
3. 计算 `Ctarget=Ccurrent/2^k`，选择满足 35%～70% 目标的最小二次幂档位，并不得低于 C0；
4. 为完整 `Ctarget` 申请 BuildReservation；
5. publication gate 外从 post-sink canonical live-key image 构建新 Cuckoo；
6. 按正确 `CollisionGroupId` 同时构建 exact side directory；
7. catch-up 构建期间的 flush/sink delta；
8. gate 内重新验证 generation、live count、source capacity 和目标装载率；
9. 验证全部 live key 均可表示、无 insertion failure、无 collision pending、dirty bitset clean；
10. 一次发布 `Available + Ctarget + exact side directory`；
11. build capacity 转 resident，旧 resident 转 retired；
12. 旧 SuperVersion 的最后读者退出后释放旧表和 RetiredCapacity。

有限 Q 下必须计算真实并存峰值。构建阶段旧表和新表同时存在，不能因为最终容量会下降而透支 hard limit。预留失败只取消或推迟 shrink，不能撤销已经提交的 sink。

## 9. 并发与取消

以下任一条件发生时，shrink candidate 不得发布：

- source generation 已变化且 catch-up ring 不完整；
- 并发 flush 使 live count 不再低于 35%；
- `Ctarget` 的预计装载率超过 90%；
- route 已启动 grow、trust rebuild 或另一 shrink；
- Cuckoo placement、side-directory 构建或内存分配失败；
- Manifest/LogAndApply/publication 失败。

候选失败后继续使用原有 Cuckoo，不改变 trust state，不产生读 fallback。下一次是否重试仍需要有效 sink hint；不得由一个陈旧 hint无限重试并阻塞 grow。

如果 shrink 构建期间 route 发生新的 sink，可以 catch-up 删除；如果发生 flush 插入，也可以 catch-up，但最终必须重新检查 35% 和 90% 两条容量条件。无法证明完整 catch-up 时直接丢弃候选。

## 10. Trust 状态关系

普通 shrink 只接受 `Available` source。

- `PartiallyUntrusted`：进入 trust rebuild 候选，不把缩容当作清除 dirty bit的捷径；
- `Untrusted`：按正式 rebuild 流程恢复；
- sink 后同时满足 trust rebuild 和 shrink 条件：正确性 rebuild 优先，目标容量只有在存在有效 post-sink hint 时才允许低于旧容量；
- shrink 成功结果必须是 `Available + clean dirty bitset`。

碰撞 pending 使用 dirty bucket 限制影响范围；不可归因的 entry 损失仍必须把整个 route 发布为 Untrusted。

## 11. Manifest 与恢复

Manifest route snapshot/delta 必须保存当前 Cuckoo 容量档位及其 generation。Cuckoo bucket array和 side directory 仍是派生内存结构，不直接持久化。

恢复规则：

- 从 canonical route snapshot + delta 重建 live-key image；
- 使用 Manifest 记录的容量档位或更大档位；
- 按规范化 bucket-pair identity 重建 exact side directory；
- 全部完成后一次发布 Available；
- 容量不足时发布 Untrusted/nullptr 并走 fallback；
- 不得仅因 reopen 后 key 数较少就选择更小容量，否则等价于没有 sink 触发的隐式缩容；
- 不读取或生成 `.eslab`。

只有已经成功提交 shrink publication 的较小档位才能进入后续 Manifest snapshot。

## 12. 实现改造边界

`RouteLatestIndex` 需要把以下索引从 tag 级改为 collision-group 级：

```text
old:
  unordered_set<uint16_t> tags
  tag -> representative

new:
  set<CollisionGroupId> exact_groups
  set<CollisionGroupId> pending_groups
  CollisionGroupId + key_identity -> KSE
```

`HasCollisionTag()` 和 `IsNonRepresentativeCollision()` 应删除，替换为一次 group-aware lookup。Get 不应先查全局 tag set 再强制 fallback。

容量 coordinator 增加 shrink build 类型，但仍遵守：

```text
Resident + Build + Retired <= Q
```

Q=0 表示无限制；有限 Q 下 shrink build 可使用 hard-limit admission，因为它最终释放容量，但不能超过 100% Q。

所有改造保持：

- 32-bit `tag16 + KSE16` 主 payload不变；
- KSE 编码和 direct locator不变；
- Get 无业务互斥锁；
- route state 一次原子发布；
- flush/sink 只记录最小增量；
- scatter 不更新 route Cuckoo key 集合。

## 13. 正确性测试

碰撞测试：

- 相同 tag、不同候选桶对不进入 side directory；
- first/alternate 反向但规范化桶对相同，必须识别为同一 group；
- 同 group 的不同 key 均通过 exact directory返回正确 KSE；
- repeated update 只更新自身 KSE；
- collision pending 的两个桶强制 fallback，无假阴性；
- 批量 pending group只扫描一次 canonical image；
- grow/rebuild/recovery 后 pending 清空，side directory 完整；
- 外部 fingerprint 假阳性 direct miss 后 fallback 返回正确最新版本。

缩容测试：

- `Ccurrent==C0` 永不缩容；
- sink 未删除 live entry 不触发；
- 35% 不触发，低于 35% 触发；
- 缩容目标始终是 `Ccurrent/2^k`，禁止任意非二次幂比例；
- 一次 sink 可合并多个二次幂档位，但没有新 sink 时不连续缩容；
- C0 下限导致装载率低于 35% 时保持 C0，不再继续缩容；
- 并发 flush 使目标装载率超限时取消 shrink；
- build reservation不足、构建失败或 publication 失败时旧表保持可用；
- 旧读者在 shrink 发布后仍可安全读取旧 generation；
- capacity 三账户始终守恒且不超过 Q；
- shrink 后 reopen 保持已提交容量档位和完整 collision directory；
- range tombstone、point deletion、snapshot 和 iterator 差分全部一致。

## 14. 性能验收

必须报告：

- route key 数、物理装载率和 collision group 数；
- side directory key 数及其占 live key 比例；
- direct hit、authoritative miss、collision pending fallback 和 full-key false-positive fallback比例；
- 每次 Get 的平均 SST probe；
- shrink build CPU、读取 canonical image 的字节数和 publication 时间；
- shrink 前后主表、bitset、COW 和 side directory 的真实内存；
- grow/shrink 次数及是否出现水位抖动；
- 与修改前全局-tag collision 实现的 readrandom 吞吐对比。

验收目标是使正常 route 查询恢复接近单次 Cuckoo + 单 SST probe，同时让 sink 后长期空闲的扩容 table逐级回收空间，并且任何缩容失败都不影响已提交数据和读正确性。

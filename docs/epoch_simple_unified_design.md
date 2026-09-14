# Epoch-Slab 设计现状与读路径优化方案

本文只记录三件事：当前模型与实现现状、不得破坏的边界约束、以及读路径后续优化方案。
已落地并验证过的修复/调优不在此复述（见 git 历史与对应测试）。本方案不是兼容方案：
旧 KSE、逻辑槽位、collision table、旧 Manifest/runtime 状态和旧路径都已删除，不做双读、
迁移、探测或 bridge；新数据库只使用 Version/live SST、SST side block、route Cuckoo、
handle locator、range evidence 和固定容量记录。

## 1. 最终模型（现状）

物理真相只有 native Version 中的 live SST。内存 projection 是可丢弃的读加速缓存，
由以下部分组成：

* 每 route 一个 Cuckoo，slot 为 `fingerprint16 + handle8`，常驻成本为 3B/代表；
* 每 route 一个 handle locator，映射到非 bottom SST；
* 每 route 的 range tombstone evidence；
* bucket dirty/trust 状态和 route capacity token。

compact identity 为 `fingerprint + aux`。每个 identity 只保留 FIFO/Version 顺序中的
最新代表。其它 full key 不进入任何 collision table、owner map、key vector 或引用表。
读路径命中代表 SST 后做普通 full-key 校验；校验失败进入该 route 的 native fallback。
身份冲突只能增加少数 fallback，绝不能产生 clean miss 假阴性。

点删除也是该 identity 的最新 point operation，必须进入代表流程；不能因为它是删除
操作就从 side block 或 projection 中丢弃。范围墓碑独立按 route 切分、合并和校验。

## 2. 生命周期约束（边界约束）

### Flush

Flush 使用 RocksDB 原生 flush iterator/build 流。每个 key 在构建 SST 时只访问一次，
顺带生成 side block、计算 route、分配或覆盖 handle，并在当前 projection 上做增量
newest-wins upsert。flush 不查询旧 SST，不扫描完整 route，不复制旧 key history。

物理 SST、side block 和 metadata patch 生成完后，才在 publication gate 内原子安装。
side block、handle claim、capacity admission 或 generation 校验失败时保留旧状态，
删除未发布输出并允许重试。

Handle claim 必须遵守唯一回收约束：候选 handle 只有在当前已发布 projection 的
locator 中不处于 `kFile`（live 文件）状态时才可复用，否则继续向后寻找。已发布投影
仍引用的 handle 一旦被新 flush 复用，旧 Cuckoo 条目会被重指向新文件，读端出现
candidate full-key miss 并退回 route-local fallback（结果正确但损失性能）。该约束由
`EpochSideBlockRegistry::ClaimHandleLocked` 通过快照 locator 强制。

### Scatter

Scatter 是普通 RocksDB compaction job。原生合并流只消费选中的输入 SST。输出 side
block 为每个 route 记录一个**输出独占的 claimed handle**（`ClaimHandleLocked`：
live-locator 校验 + 最低位优先，和 flush 相同），而不是沿用某个输入/驻留 handle；
被消费的 handle 仍由 install 增量 remap 到该输出文件，identity 代表不变、不重扫
其它 SST。独占性是重建一致性的前提：若两个 live 文件在同一 route 上共用 handle，
fresh rebuild（reopen/recovery）只能把该 handle 解析到一个文件，另一个文件的
Cuckoo 条目会变成指向无该 key 文件的 phantom，读端表现为 candidate full-key miss +
fallback。每个输出 section 的 claim/reserve/publish 都是 O(1) 文件级操作，不引入
逐 key 扫描或 route 级全量扫描。

### Sink

Sink 也是普通 compaction job，区别仅在输出 leaf 是 bottom。bottom 不写 point side
block，进入 bottom 的代表从非底层 Cuckoo/locator 中退出。

Sink 严禁扫描整个 route Cuckoo 的 bucket/slot 空间。它只能处理本次任务真正进入
bottom 的 route 和实际消费文件对应的 handle：根据 locator 中的 `handle -> file` 事实，
对消费文件执行有限 handle 集合的 retire/remove。不得使用全表 slot sweep、逐 key
reverse lookup 或其它 route 的 owner 反查。

### Rebuild / Recovery / Resize

recovery、repair、grow、shrink 共用 `RebuildRouteSuites()` +
`LiveSstSideBlocks` + `FreshRouteProjectionBuilder`。差异只在 route 范围和目标容量：

* recovery：所有 live route，容量取已提交的 route capacity record；
* repair：保持当前容量；
* grow：目标容量为当前容量的下一档；
* shrink：目标容量为当前容量的上一档，不能低于最小档位。

这些操作都从 Version 中的 live non-bottom SST side block 按 FIFO 顺序重建。bottom
不参与 point projection；range evidence 只来自 tombstone/non-bottom side block。
候选结果必须 COW 构建、原子发布、带 generation/file-set guard，失败只释放 build
reservation 并保留旧状态。

正常 Cuckoo 插入失败只把对应 candidate bucket pair 标脏并继续构建部分可信 projection；
不能把整个 route 无条件标成 `Untrusted`。只有没有可用 resident 表（例如共享内存预算
无法 admission）或 route 证据整体不可用时，才进入 fallback-only `Untrusted`。

## 3. 正确性闭环约束（边界约束）

所有 DB 测试必须使用全新目录，不迁移旧 DB。每个场景都要验证：

* fill/overwrite/delete/range tombstone 的 status/value 与 leveling reference 完全一致；
* flush 后代表立即可读，scatter 后 locator 只发生正确 remap；
* sink 后进入 bottom 的 key 不再命中旧 handle，身份重新出现时可直接插入或覆盖；
* 同 identity 的不同 full key 只能产生 candidate + fallback，不能 clean miss；
* Cuckoo 插入失败只污染对应 bucket pair，部分 dirty route 仍能在干净 pair 走快路径；
* side block 缺失/损坏只影响对应 route，不能污染其它 route；
* close/reopen 从 Version/live side block 重建等价 projection；bottom 不被重新加入 Cuckoo；
* grow/shrink/repair 使用同一 rebuild builder，旧 projection 在候选完成前继续服务；
* 失败、stale、容量不足和 publication rollback 后旧文件、旧 projection、旧 token
  均保留且可重试；
* `Resident + BuildReservation + Retired` 在有限 Q 模式下守恒；本轮 db_bench 使用 Q=0；
* sink、scatter、flush 的额外工作只随本次输入 SST/key/handle 增长，不随全 route
  Cuckoo capacity 或全库 key 数增长。

## 4. 测试与基准门禁（现状）

### Debug correctness

Debug 门禁使用独立 `build-debug` 目录（Debug 构建，`SyncPoint` 生效）：

```bash
cd build-debug
make -j80 rocksdb route_handle_index_test route_projection_test epoch_new_path_test
./route_handle_index_test
./route_projection_test
./epoch_new_path_test
```

三个 suite 覆盖：

* `route_handle_index_test`（17 项）：Cuckoo/identity 语义、locator COW/remap/retire、
  `RemoveCompactHandles` 的 retired-handle 匹配边界；
* `route_projection_test`（29 项）：fresh/delta builder、range 归一化、dirty/trust、
  handle relocation 与 full-key candidate 语义；
* `epoch_new_path_test`（51 项 DB 级）：单/连续 flush、跨 flush overwrite、point/range
  delete、差分与 reopen、scatter/sink、flush 失败重试与 stale 拒绝、grow/evict/repair、
  side-block 注入失败、容量 admission 失败、多线程写入与 drain。

### Release db_bench

只有 Debug 门禁全绿后才允许性能测试。使用全新 DB、均匀 route 分布、非底层 stage=3
（`fanout=4`，stage 分区数 1-4-16，16 bottom routes）、`target_file_size_base=4194304`，
Epoch harness 当前配置：

```text
route_initial_capacity = 1048576   # 16 routes x 约 500K keys/route
route_capacity_limit = 0
slab_memory_capacity_bytes = 0
```

读写两阶段都必须启用 bloom filter，保持 `cache_index_and_filter_blocks=false` 且
`cache_size=0`（关闭 block cache）：index/filter 由 TableReader 直接持有并随表缓存
常驻，不存在 block cache 竞争与淘汰：

```text
bloom_bits = 10
cache_index_and_filter_blocks = 0
cache_size = 0
```

写入阶段（总 4M keys，8 threads）：

```bash
build-release/db_bench \
  --benchmarks=fillrandom,waitforcompaction --num=1000000 --threads=8 \
  --key_size=72 --value_size=24 --reverse_key_bytes=true \
  --disable_wal=1 --compression_type=none \
  --target_file_size_base=4194304 --write_buffer_size=4194304 \
  --statistics=1 --histogram=0 --seed=7 \
  --bloom_bits=10 --cache_index_and_filter_blocks=0 --cache_size=0 \
  --epoch_slab=1 --db=<fresh_dir>
```

写入阶段以 `fillrandom,waitforcompaction` 结尾，epoch drain 完成后再退出；读取前先用
`--benchmarks=waitforcompaction --use_existing_db=1` 打开一次清除过期文件，然后重启进程
只跑读，保证读期间无后台 sink。db_bench 的 `WaitForCompactionHelper` 在 epoch drain
成功后只等待 flush 与 running-compactions，不等待不适用于 epoch CF 的
`rocksdb.compaction-pending` 谓词。

读取阶段（每线程 4M readrandom，8 threads，总 32M reads）：

```bash
build-release/db_bench \
  --benchmarks=readrandom --num=2000000 --reads=4000000 --threads=8 \
  --key_size=72 --value_size=24 --reverse_key_bytes=true \
  --use_existing_db=1 --disable_wal=1 --compression_type=none \
  --target_file_size_base=4194304 --write_buffer_size=4194304 \
  --statistics=1 --histogram=0 --seed=7 \
  --bloom_bits=10 --cache_index_and_filter_blocks=0 --cache_size=0 \
  --epoch_slab=1 --db=<fresh_dir>
```

每次必须分别保存 leveling 与 Epoch 的：

* fillrandom/readrandom ops/s、延迟和 CPU；
* Cuckoo hit、clean/authoritative miss、candidate full-key miss、fallback 次数；
* locator probe、bottom probe、SST probe、side-block decode 次数；
* flush/scatter/sink 次数和耗时；
* route capacity、resident/build/retired token 账目；
* close/reopen 后的相同统计和逐 key 差分结果。

`perf record`/`perf stat` 只在 correctness 门禁全绿后运行，且必须使用上面的完整
workload（fill 8M ops / read 32M gets），禁止小量测试；用于确认 CPU 主要花在原生
flush/compaction/TableCache，而不是全表 Cuckoo sweep、逻辑槽位调度或重复 side-block
扫描。

## 5. 当前性能现状

### 5.1 Leveling 冻结基准（2026-09-14，禁止改动）

Leveling 基准只运行一次，作为后续所有 Epoch 性能对照的固定参照，禁止再改动其参数、
DB 或日志。原始日志与运行脚本：

```text
日志：/home/cky/h-rocksdb/bench_logs/leveling/fill.log
      /home/cky/h-rocksdb/bench_logs/leveling/read.log
脚本：/home/cky/h-rocksdb/bench_logs/run_baseline.sh
DB：  /tmp/opencode/pf4_level
构建：build-release/db_bench（Release；HEAD 7013f60 + 含 worker input Version pin
修复的未提交工作树）
```

关键数据（8 threads，key_size=72，value_size=24，seed=7，bloom_bits=10，
cache_index_and_filter_blocks=0，cache_size=0）：

| 阶段 | ops | ops/s | 延迟 | 耗时 | 吞吐 |
| --- | --- | --- | --- | --- | --- |
| fillrandom（每线程 1M） | 8,000,000 | 440,129 | 18.097 µs/op | 18.176 s | 40.3 MB/s |
| readrandom（每线程 4M） | 32,000,000 | 3,075,430 | 2.459 µs/op | 10.405 s | 140.8 MB/s |

readrandom 的 found 计数来自单线程消息（`Stats::Merge` 只保留一个线程的 message）：
该线程 4M reads 中命中 2,001,961。该值由 key 空间与 `--num=2000000` 的取值方式决定，
leveling 与 Epoch 完全一致，因此可用于等价性对照；绝对命中率不作为门禁指标。

### 5.2 Epoch 落定基线（当前代码）

最终拓扑 `non_bottom_stages=3`：stage 分区数 1-4-16，bottom routes=16。写入以
`fillrandom,waitforcompaction` 结束（drain 完成后退出），再打开一次清除过期文件，
然后重启进程连读两次，读期间已无后台 sink。

```text
日志：/home/cky/h-rocksdb/bench_logs/epoch/fill.log
      /home/cky/h-rocksdb/bench_logs/epoch/read.log
      /home/cky/h-rocksdb/bench_logs/epoch/read_steady.log
DB：  /tmp/opencode/pf_epoch_final
```

| 阶段 | ops | ops/s | 延迟 | 耗时 | 吞吐 |
| --- | --- | --- | --- | --- | --- |
| fillrandom（每线程 1M，含 drain） | 8,000,000 | 254,863 | 31.165 µs/op | 31.389 s | 23.3 MB/s |
| readrandom（重启落定读 #1） | 32,000,000 | 2,747,363 | 2.754 µs/op | 11.648 s | 125.7 MB/s |
| readrandom（重启落定读 #2） | 32,000,000 | 2,724,925 | 2.710 µs/op | 11.743 s | 124.7 MB/s |

落定读为冻结 leveling 值的 88.6%（2,724,925 / 3,075,430）。found=2,001,961 与
leveling 完全一致。读诊断：`candidate=4,981,920`、`cuckoo_hit=4,973,984`、
`auth_miss=26,999,712`、`full_key_miss=112`、`fallback=114`（3.4e-6），miss 率
112/4,973,984 ≈ 2.3e-5 与 16-bit fingerprint 碰撞概率一致，全部是设计接受的候选
满 key 校验路径，无 stale handle 映射；`snapshots_files=10`、`bottom_files=32`、
`max_partition_count=2`、`compactions=0`、`sinks=0`、`background_sinks=0`（读期间
完全空闲）。写入为 leveling 的 57.9%（254,863 / 440,129），是后续写路径优化的基线。

写路径基线噪声（同参数、3 次 fresh DB 重复，仅 fill+wait）：`fillrandom`
256,498 / 255,122 / 252,904 ops/s（中位 255,122，极差 3,594 约 1.4%），耗时
31.189 / 31.358 / 31.632 s，进程 max RSS 655,672 / 646,144 / 661,968 KB（极差约
2.4%）。3% 的写路径预算高于当前运行噪声，可用 3 次中位数判定；内存判定以
`EstimatedBytes()`/route 账目为准，RSS 仅作粗筛。

### 5.3 读路径现状（cache_size=0，同窗口交叉 A/B）

同窗口交叉 A/B（最终代码，32M gets）显示 leveling 稳定快 6-8%：

| run | Epoch | leveling |
| --- | --- | --- |
| A/B #1（statistics=1） | 2,712,670 | 2,929,074 |
| A/B #2（statistics=1） | 2,791,102 | 2,929,763 |
| A/B #1（statistics=0） | 3,055,535 | 3,330,385 |
| A/B #2（statistics=0） | 3,097,934 | 3,396,385 |

per-op profile：Epoch 用更少指令但更多停顿（同为 32M gets）：

| 指标 | Epoch | leveling |
| --- | --- | --- |
| instructions | 308.2-308.9e9 | 348.7e9 |
| cycles | 291-303e9 | 270-289e9 |
| IPC | 1.04-1.06 | 1.21-1.29 |
| L1-dcache miss | 9.3-9.6% | 6.9-7.0% |
| dTLB load miss | ~200-220M | ~85-99M |
| page-faults | ~50K | ~7K |

Epoch 独有热点（full read，perf record self%）：`RouteHandleIndex::FindPayloadBuckets`
9.9%（每 read 的 Cuckoo 探测：hash + 候选桶 + stash）、`EpochEngine::Get` 3.4%
（memtable/projection 派发与状态机）、SstRef lambda 1.6%、`FindBottomFile` 0.9%、
`SampledAdd` 0.8%；省下 leveling 的 `FilePicker` 2.5%、`Version::Get` 3.0%、
Statistics/Histogram（`--statistics=1`）约 4-5% 与 comparator 约 1%。annotate 显示
`FindPayloadBuckets` 约 76% 时间停在 `SlotRoot→Mid→Leaf→Chunk` 四级指针追逐
（49% 载入 leaf->chunks 指针 + 21% 读 chunk 内条目字节 + 6.2% mid->leaves +
1.2% root->mids），不是容量本身。`XXH3_hashLong` 在两者各约 2.3%（leveling 的
bloom hash 同样调用），malloc/free 约 2%（cache_size=0 下数据块读缓冲），内核态
约 19-20%（pread 路径），这三项两引擎对等，不是差距来源。

block cache 参数对照（`--cache_index_and_filter_blocks=true`
`--pin_l0_filter_and_index_blocks_in_cache=true`，`cache_size` 取各 DB 实际大小的 1/8：
leveling 13,926,409 B（111,411,279/8）、epoch 17,081,624 B（136,652,992/8），
`statistics=1`，重启落定读、两次交叉）：

| run | Epoch | leveling |
| --- | --- | --- |
| cache 1/8 #1 | 1,877,111 | 1,252,828 |
| cache 1/8 #2 | 1,817,189 | 1,239,138 |

两者 data block 缓存行为几乎相同（约 14.4-14.6M miss、1.81-1.87M hit，命中率约 11%），
但 Epoch 快约 48%。原因是 Epoch 的 handle/bottom 探测都以 `level=0` 进入
TableCache/BlockBasedTable（`GetState::LookupFile`），
`pin_l0_filter_and_index_blocks_in_cache` 使其 index/filter 常驻 reader
（`index.hit=0`、`filter.hit=0`，无每 Get cache 查找），而 leveling 按真实 level 探测，
每 Get 需要 15.96M index + 31.83M filter 的 cache 查找，并涉及更多候选文件；小
data cache 下这些额外探测/查找开销被放大。data cache 命中率相同说明差异来自 per-Get
探测开销，而不是数据块缓存效果。

## 6. 读路径优化方案（后续优化预期）

### 6.1 差距根因

1. **Cuckoo 探测的依赖链与 miss 放大**：`FindInBuckets` 对 miss（32M 中约 27M 是
   authoritative miss + clean miss）要扫满 2 桶 x 4 槽，每槽一次 `LoadSlot` 四级
   shared_ptr 追逐（root->mid->leaf->chunk，cuckoo32_core.h:192-214），每级一个独立
   4KB 页；且每次 `LoadSlot` 还检查 writer-only 的 `mutable_slot_root_`。dTLB
   7.1/get（leveling 2.6/get）主要由它贡献。stash 非空时 `StashFind` 先用同样的四级
   追逐做线性探测（cuckoo32_core.h:424-437）。
2. **对象图过深**：进入探测前要经过
   `SuperVersion->snapshot->routes chunk->RouteState->projection->cuckoo->slot_root`
   等 8-10 个依赖指针（epoch_partition_index.h:139-143、epoch_engine.cc:3062-3097）。
3. **每 Get 一次 `unordered_map` 查找**：`resolve_resident` 调
   `VersionStorageInfo::GetFileMetaDataByNumber`（version_set.h:366-391），而
   SuperVersion 已 pin 住对应 Version 与 FileMetaData，可直接缓存指针
   （epoch_engine.cc:3009-3045）。
4. **非底层命中仍在读 bloom（死优化）**：locator/Cuckoo 命中解析到的必然是非 bottom
   文件（bottom 不写 point side block、不驻留 Cuckoo）；该文件对这条 identity 是权威
   来源，SST full-key 校验必须做，但 bloom 预筛几乎必然回 "maybe"，是纯开销。代码本意
   正是命中时 `skip_filters=true`（epoch_engine.cc:3148-3153），但 `ProbeHandle` 从不
   返回 `kExactHit`（epoch_side_block_registry.cc:88 有 NOTE，诊断 `exact=0`），条件
   永远为 false，4.98M 次命中探测每次都白做 bloom；只有 fingerprint 假阳性（112/32M）
   在跳过后会多读索引/数据块。
5. **热点自伤开销**：`SampledAdd` 0.8%（epoch_engine.cc:105-165）；`EpochGetProfAdd`
   每 Get 约 10 次全局 bool 检查、`kCollectLookupFileStats` 每次探测一次检查
   （epoch_engine.cc:176-202、300-303）；`Signature`/stash 与 `CoveringSequence`
   （route_projection.cc:98-118，逐 fragment 扫描，`lookup_fragments` 索引未被使用）
   在无墓碑场景下完全可以跳过。

### 6.2 优化边界约束（不得破坏）

* COW 不可变发布：读者永不见到半成品；插入失败只标脏 candidate pair；
* 5B side-block 身份（fp16+aux16+code8）与 `CandidateBucketsFor` 的位等价必须保持；
* stash signature 必须可由 side block 重建（在线/重建/reshard 用同一公式）；
* marker/tombstone 语义、dirty/trust 状态机、route-local fallback 的正确性路径不变；
* 读路径不得引入锁、每 Get 堆分配或新的原子 RMW；
* 写路径不得增加 per-key 或明显可见的开销；写路径性能破坏不得超过 3%（以 §5.2 的
  epoch fill+wait 3 次中位数为基线，实测噪声约 ±1.4%）；
* 不得增加任何 per-key 额外内存（只允许 O(route)/O(file)/O(snapshot) 的有界固定项）；
* 16 route 拓扑与既有门禁/基准口径不变。

### 6.3 Phase 1（不动布局与语义，建议先做）

1. **按桶探测**：每桶一次四级追逐取回 12B（桶不跨 chunk：64 slot/chunk 整除
   4 slot/bucket，`off=(index%64)*3`，`off+12<=192` 恒在界内；用两次非对齐 memcpy
   载入 u64+u32），4 槽在寄存器里 shift/mask 匹配；删掉每槽的 `mutable_*`/越界检查。
   8 次追逐 -> 2 次，省约 6x3 个依赖 load。预计 **-400~600 cycles/get**。
2. **快照读视图**：发布时生成连续 `RouteReadView[16]`（raw `slot_root`/dirty words/
   locator base/range 指针/POD 标志），绕开 5-7 个 shared_ptr 跳转。**-100~200**。
3. **发布期指针缓存**：locator 条目与 bottom SstRef 直接存 `FileMetaData*`（安全性
   同现注释：快照与 Version 同装、SuperVersion 全程 pin），去掉每 Get 的
   `unordered_map` 查找。**-100~200**。
4. **非底层命中跳 bloom**：凡经可信 Cuckoo 命中、locator 解析到 `kFile` 的非 bottom
   探测一律 `skip_filters=true`（不再依赖从未发生的 `kExactHit`，或恢复该分类）；
   `GetState::LookupFile` 已按探测参数传 `skip_filters`，只需在 fast path 计算处改为
   “命中即跳过”。正确性由 SST full-key 校验兜底（假阳性仅 112/32M，代价是多读少量
   索引/数据块）；clean miss 的 bottom 探测、fallback 扫描、dirty/untrusted 路径保持
   读 bloom 不变。**-30~60 cycles/get**。
5. **清自伤开销**：`EpochGetProfAdd`/`kCollectLookupFileStats` 改编译期开关；
   `SampledAdd` 的采样 shift 改 thread-local 缓存、flush 粒度放大或 release 关闭。
   **-80~120**。
6. **惰性化**：stash 为空时不算 `Signature`、不查 stash；range fragments 为空时跳过
   `CoveringSequence`。**-10~30**。

### 6.4 Phase 2（Cuckoo 布局内部改造，不改磁盘格式）

7. **目录降层**：root(256 raw ptr) -> leaf(256 chunk ptr) -> chunk，读链 4 级 -> 2 级；
   发布只拷 root（约 2KB）+ 被改 leaf（4KB）。若可接受约 291KB/次发布拷贝，可再做
   一维 `chunk*` 数组（1 级）。**-100~200 + TLB**。
8. **2MB THP 竞技场**：chunk/leaf 用 `aligned_alloc(2MiB)` + `madvise(MADV_HUGEPAGE)`
   分配；slot 数据约 3.5MB 目前散在约 900 个 4KB 页，是 dTLB +4.5/get 的主因。
   **-150~300**。
9. **（可选，内存中性版）24-bit 槽 + SIMD 匹配**：保持 3B/代表的存储，用一次 8B +
   一次 4B 载入 12B 桶（`off+12<=192` 恒在界内），经 `pshufb`（SSSE3，带标量回退）
   把 4x3B 展开成 4x32-bit lane 后 `pand/pcmpeqd/pmovmskb` 一次匹配；读侧无分支，
   写路径与 per-key 内存均不变。把 24-bit 条目补齐为 32-bit 槽（+1B/代表）会违反
   §6.2 的内存约束，除非显式豁免，否则不采用。

### 6.5 Phase 3（微优化）（完全忽略，永远不做）

10. 去掉 `SlabLookupKeyScratch` 的 76B 拷贝（seed 折叠 cfid 或确认 XXH3 内联）；
    `FindBottomFile` 结果直接携带 `FileMetaData*`；`LookupKey` 构造保持现状。
11. 探测内两个候选桶的追逐交错展开（ILP），必要时对 root/mid/leaf 发 prefetch。

### 6.6 写路径与内存约束符合性校验（静态）

| 项 | 写路径影响 | 内存影响 | 判定 |
| --- | --- | --- | --- |
| 1.1 按桶探测 | 只新增读侧 `LoadBucketRO`；`InsertIntoBuckets`/`StoreSlot` 保持原样 | 0 | 满足 |
| 1.2 快照读视图 | 仅 publish 时重建 O(route)=16 条 POD，非 per-key | 约 1KB/快照，随快照回收 | 满足 |
| 1.3 FileMetaData* 缓存 | 仅按 delta 触达的 handle/文件解析（O(changed)，或退化为 O(files)/publish），禁止按 key 回填 | locator 每条 +8B（<=256 条/route）或 SstRef 每文件 +8B | 满足（须限定解析范围） |
| 1.4 非底层命中跳 bloom | 无（读侧分支；只改命中探测的 `skip_filters`） | 0 | 满足 |
| 1.5 清自伤开销 | 只关读侧 `metrics_.get_*` 采样；route heat 的 `SampledAddImmediate`（epoch_engine.cc:1930）与 `SampledAddTls().Flush()`（:2755）保留 | 0 | 满足（采样 shift 的运行时语义须保持） |
| 1.6 惰性化 | Apply 的 `Signature` 路径不变 | 0 | 满足 |
| 2.7 目录降层 | `StoreSlot`/COW 拷贝进入改动范围：每 publish 拷贝 root（<=2KB，或 flat 约 145KB）+ 触达 leaf（4KB/leaf），与当前 root/mid/leaf 拷贝同量级 | 目录总量不增（flat raw-ptr 约 145KB < 当前约 296KB） | 条件满足（3 次 fill 中位数 >=97%） |
| 2.8 THP 竞技场 | 分配器进入 COW 拷贝热路径：必须 size-class 空闲链表 + 线程本地缓存，禁止写路径 mmap/madvise | 192B 紧密打包，per-key 0；必须回收，避免 arena 只增不减 | 条件满足（分配器设计是前置，需写路径实测） |
| 2.9 槽匹配 | 读侧 SIMD | 0（采用 pshufb 内存中性版） | 替代方案满足；原 4B 补齐方案不满足 §6.2 |
| 3.10 hash/scratch/FindBottomFile | 无额外机制；若 seed 折叠 cfid 会改变插入布局，需重建一致性回归 | 0（FindBottomFile 指针缓存同 1.3 口径） | 满足（需门禁+重建回归） |
| 3.11 prefetch/ILP | 无 | 0 | 满足 |

全局规则：任何项若无法静态证明写路径与内存中性，必须先按 §6.7 的 3 次 fill 中位数
验证 >=97% 才继续；不达标回退该项。

### 6.7 预期总账与验证协议

预计合计 **-900~1,600 cycles/get**，把当前 +6%（statistics=1）/ +8%（statistics=0）
的劣势翻成 Epoch 领先约 2%~10%（估算），cache 1/8 场景（现已领先约 48%）不受影响。

验证协议：每改一项跑一次门禁（debug+release 17+29+51）-> canonical
fill+wait+purge+重启读 x2（found=2,001,961、fallback 约 100、无 stale）->
statistics=1/0 交叉 A/B + `perf stat`（cycles/insns/IPC/dTLB/L1）+ annotate 确认目标
热点行消失 -> 抽查 cache 1/8 不回退。写路径每项用 3 次 fresh-DB fill+wait 中位数
判定 >= 基线 97%（ops/s >= 247,468 或耗时 <= 32.3 s），并对比 `EstimatedBytes()`/
route 与 max RSS 确认无 per-key 内存增长。任何一项导致 fallback/full_key_miss 量级
变化或门禁红灯，立即回退该项再排查。

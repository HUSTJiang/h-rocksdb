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
| fillrandom（每线程 1M，含 drain） | 8,000,000 | 274,965 | 28.911 µs/op | 29.095 s | 25.2 MB/s |
| readrandom（重启落定读 #1） | 32,000,000 | 2,896,888 | 2.651 µs/op | 11.046 s | 132.6 MB/s |
| readrandom（重启落定读 #2） | 32,000,000 | 3,023,593 | 2.589 µs/op | 10.583 s | 138.4 MB/s |

（上表为 Phase 1 最终代码于 2026-09-14 的最后一次 canonical 全量跑，日志已覆盖
`bench_logs/epoch/`。同一 DB 打开连读场景下可比性最高；fill 数值受文件系统缓存与
后台负载影响，单次跑仅作量级参照。）

落定读 #2 为冻结 leveling 值的 98.3%（3,023,593 / 3,075,430）。found=2,001,961 与
leveling 完全一致。读诊断：`candidate=2,411,776`、`cuckoo_hit=2,398,208`、
`auth_miss=29,596,416`、`clean_miss=29,609,216`、`full_key_miss=48`、`fallback=72`
（约 3e-5），miss 率 48/2,398,208 ≈ 2.0e-5 与 16-bit fingerprint 碰撞概率一致，
全部是设计接受的候选满 key 校验路径，无 stale handle 映射；`snapshots_files=3`、
`bottom_files=32`、`max_partition_count=3`、`compactions=0`、`sinks=0`、
`background_sinks=0`（读期间完全空闲）、`fallback_sst_probes=0`。canonical 的
snapshot/route 划分存在运行间差异（优化前一轮为 `snapshots_files=10`、
`candidate≈4.98M`，本轮 3 / 2.4M），而 found 与 fallback 量级恒定；因此**性能对比
以同一 DB 的同窗口 A/B 为准**，canonical 只作正确性与回归验收。写入为 leveling 的
62.5%（274,965 / 440,129）。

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

去掉 L0 pin 的对照（同日、同 DB、同窗口交叉，仅
`--pin_l0_filter_and_index_blocks_in_cache=false`，cache_size 仍取各 DB 1/8：
leveling 13,926,409 B、epoch 15,722,519 B，statistics=1）：

| 配置 | Epoch (ops/s) | leveling (ops/s) | Epoch/leveling |
| --- | --- | --- | --- |
| pin_l0=true | 1,911,411 | 1,255,079 | **+52%** |
| pin_l0=false | 1,277,447 | 769,866 | **+66%** |

不 pin 后两个引擎都显著变慢（leveling -38.7%、epoch -33.2%）：index/filter 不再常驻
reader，每 Get 都要走 block cache，与 data block 争用 1/8 的小 cache（data block
miss 约 14.3-14.6M 不变）。但 epoch 每 Get 的 index/filter cache 查找更少
（约 45.7M 次/32M gets，leveling 约 80.3M 次），受损更小，因此优势反而从 +52% 扩大到
+66%。这否定了"epoch 优势仅来自 pin 常驻"的猜测——pin 常驻只是掩盖了 leveling 更多的
per-Get 查找开销。

### 5.4 Phase 1 落地后的现状（2026-09-14）

测量协议：同一窗口顺序跑 lev1/epoch1/lev2/epoch2（statistics=1、cache_size=0、固定
DB `/tmp/opencode/pfB_level` 与 `/tmp/opencode/pf_epoch_final`），比值 =
mean(epoch)/mean(leveling)；perf stat 为同一完整 workload 单次计数；写路径为 3 次
fresh-DB `fillrandom,waitforcompaction` 的中位数。

Phase 1 每项落地后的 A/B 比值（绝对值随机器负载整体漂移，比值才是口径）：

| 阶段 | Epoch (ops/s) | leveling (ops/s) | 比值 |
| --- | --- | --- | --- |
| 优化前基线 | 2,771,253 | 2,909,477 | 0.952 |
| Opt 4 非底层命中跳 bloom | 2,961,558 | 3,057,108 | 0.969 |
| Opt 6 惰性 signature/stash | 2,985,688 | 3,082,140 | 0.969 |
| Opt 1 按桶探测 | 3,035,765 | 3,142,101 | 0.966 |
| Opt 5 清自伤开销 | 3,044,504 | 3,141,965 | 0.969 |
| Opt 2 快照 RouteReadView | 3,142,169 | 3,101,546 | 1.013 |
| Opt 2 复核 | 3,051,585 | 3,050,935 | 1.000 |
| 最终复核（机器负载波动较大） | 2,891,456 | 2,955,514 | 0.978 |

Phase 1 把 epoch 从 -4.8% 拉回到 0 ~ +1.3%（同窗口噪声约 ±2 个点）。

perf stat（完整 32M reads，单次，含 open）：

| 指标 | 优化前 | Phase 1 后 | 变化 |
| --- | --- | --- | --- |
| cycles | 293.2-293.9e9 | 285.4e9 | -2.7% |
| instructions | 308.6-309.2e9 | 299.2e9 | -3.2% |
| L1-dcache miss | 9.55% | 9.03% | -0.5pt |
| dTLB load miss | 203.6-227.3M | 178.3M | -12~-22% |
| page-faults | 50-88K | 67.8K | 噪声 |
| IPC | 1.05 | 1.05 | 持平 |

profile：`FindPayloadBuckets` 仍约 11.5%（hash + 两条候选桶链 + dirty 测试，剩余
瓶颈在 leaf/chunk 的 cache/TLB miss），但 `EpochEngine::Get` self 3.58%→2.27%、
probe_ref lambda 1.65%→1.55%，`SampledAdd` 与 `EpochGetProfAdd` 已退出热点（<0.7%）。

写路径（3 次 fresh-DB fill+wait）：278,278 / 254,054 / 265,943 ops/s（中位 265,943），
对比基线中位 255,122 为 **+4.2%（无回退，远低于 3% 预算）**；max RSS
665,400-687,384 KB（基线 646,144-661,968 KB），无 per-key 结构，增量来自快照读视图
（约 1KB/快照，随快照回收）。

正确性：最终代码 debug+release 三个 suite 全绿；读诊断与优化前完全一致
（found=2,001,961、candidate 约 4.98M、fallback=114、full_key_miss=112、exact=0）。
注意仓库存在**优化前就存在**的偶发测试不稳定：`FlushedKeysStayFastAcrossScatterSinkAndReopen`
/`OverwrittenKeysStayFastAcrossScatterSinkAndReopen` 在全量跑时约 1/3-1/2 概率以
`db->Get` NotFound（test.cc:144）或堆损坏 abort 失败。baseline 复测（不带本优化）
release 3/5、debug 4/5 通过，失败签名与本轮相同；只过滤这两个用例时 3/3 通过。
该问题与本次优化无关，但会降低门禁单次运行的可信度（后续需要单独立项定位）。

## 6. 读路径优化方案（Phase 1 已落地）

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
Phase 1 实际落地与实测见 §6.8（同窗口 A/B 已达 0~+1.3%）；Phase 2 未实施，是否推进
取决于对容量语义（2.7）与分配器改造风险（2.8）的决策。

验证协议：每改一项跑一次门禁（debug+release 17+29+51）-> canonical
fill+wait+purge+重启读 x2（found=2,001,961、fallback 约 100、无 stale）->
statistics=1/0 交叉 A/B + `perf stat`（cycles/insns/IPC/dTLB/L1）+ annotate 确认目标
热点行消失 -> 抽查 cache 1/8 不回退。写路径每项用 3 次 fresh-DB fill+wait 中位数
判定 >= 基线 97%（ops/s >= 247,468 或耗时 <= 32.3 s），并对比 `EstimatedBytes()`/
route 与 max RSS 确认无 per-key 内存增长。任何一项导致 fallback/full_key_miss 量级
变化或门禁红灯，立即回退该项再排查。

### 6.8 已完成项实测收益与代价（Phase 1）

| 项 | 状态 | 实测收益 | 代价 | 判定 |
| --- | --- | --- | --- | --- |
| 4 非底层命中跳 bloom | 已实现 | A/B 比值 +1.7pt（0.952→0.969）；跳过 4.98M/32M 次 bloom | 假阳性 112/32M 多读少量索引/数据块；写路径 0；内存 0 | 保留 |
| 6 惰性 signature/stash + 空 range 跳过 | 已实现 | <噪声（预计 <0.3%） | 0 | 保留 |
| 1 按桶探测（一次 chase 取 12B + 寄存器匹配） | 已实现 | cycles -2.2%、instructions -2.3%、dTLB -16%、L1 miss -0.35pt；A/B 比值变化 <0.5pt（噪声） | 写路径未触碰（`InsertIntoBuckets`/`StoreSlot` 原样）；内存 0 | 保留 |
| 5 清自伤开销（prof/collect 编译期、采样 flush 加粗） | 已实现 | instructions 再 -0.5%、cycles 再 -0.7%；`SampledAdd` 退出热点（0.82%→<0.7%） | profiler 改为 `-DEPOCH_GET_PROF_BUILD` 重建启用；采样计数 flush 粒度变化（shift=0 的精确断言不受影响） | 保留 |
| 2 快照 RouteReadView | 已实现 | A/B 比值 +3~4pt（0.969→1.000~1.013）；`EpochEngine::Get` self -1.3pt；dTLB -7% | 每 publish O(route)=16 次刷新 + 约 1KB/快照；写路径代价已含在 3x fill 的 +4.2% 中 | 保留 |
| 3 FileMetaData* 发布期缓存 | 暂缓 | 未实现（预计 -100~200 cycles/get） | 发布时序下拿不到同装 Version；按 SstRef/快照缓存跨 Version 存在悬垂风险 | 需生命周期安全的挂钩后再做 |
| 3.11 双桶交错加载 | 已回退 | 实测无收益（比值 0.965-1.005，波动内） | — | 回退 |
| 2.7 目录降层 | 暂缓 | 预估 -100~200 cycles/get（剩 1 级指针 + TLB） | 去掉 mid 后单 route 目录容量受 256x256 上限约束（约 4.19M 槽），需引入可增长叶数组并可能扩拷 root，与"只拷 root+被改 leaf"的预估冲突；收益 <2% 不值当前风险 | 暂缓（容量语义需显式决策） |
| 2.8 THP 竞技场 | 暂缓 | 预估 -150~300 cycles/get（dTLB 仍 ~5.6/get，leveling 2.6） | 需专用 size-class 分配器 + 空闲链表 + 线程缓存，且分配进入 COW 写路径与全生命周期，正确性风险高、收益不确定 | 暂缓（先做分配器设计评审） |
| 2.9 pshufb 内存中性版 | 暂缓 | 当前瓶颈是 cache/TLB miss 而非比较指令 | 预计 <噪声 | 暂缓 |
| 3.10/3.11 Phase 3 | 不做 | — | Phase 3 永久忽略（用户裁定）；3.11 已实测无收益并回退 | 不做 |

Phase 1 累计：同窗口 A/B 从 -4.8% 到 0~+1.3%；instructions -3.2%、dTLB -12~-22%；
写路径 3 次 fill 中位数 +4.2%（无损失），max RSS 在基线波动内；三个门禁 suite
debug+release 全绿（已知优化前就存在的偶发 flake 见 §5.4）。

## 7. 写路径（flush / compaction / rebuild）诊断与系统级优化方案

背景：8M `fillrandom`（8 线程、4MB write buffer / target file、statistics=1、
disable_wal、无 waitforcompaction）下 epoch 只有 leveling 的 ~59%。本章先回答"慢在
哪里"（空间结构、流程、锁三个层面），再以 index-beta 为参照给出一个整体的目标系统，
最后给出覆盖布局/各路径/流程与锁的详细方案。只含分析与方案，不含代码改动。

贯穿全章的两个硬约束：

- **不得以加大缓冲/memtable/imm 上限的方式获取收益**；
- **评判口径是索引套件的总维护代价**：不允许把工作挪到更重的路径（例如 sink 交给
  rebuild）来粉饰单路径。

### 7.1 基准事实

#### 7.1.1 与 leveling 的差距

| 引擎 | ops/s | wall | SLOW-WRITE | flush.write.bytes | fill-only DB |
| --- | --- | --- | --- | --- | --- |
| epoch | 256,085 | 31.24 s | 多笔 0.52-1.18 s | 1.75 GB | 4.32 GB / 835 SST |
| leveling | 433,799 | 18.44 s | 0 | 0.85 GB | 0.17 GB / 43 SST |

（epoch canonical fill+wait 为 274,965 ops/s。fill-only DB 大小含未 drain 的文件，
只作参考。）

**结论一：停顿不是缓冲问题。** `max_write_buffer_number` 扫描（诊断手段）：

| wbn | 8 | 16 | 32 | 64 | 8（16MB buffer） |
| --- | --- | --- | --- | --- | --- |
| ops/s | 256,085 | 288,655 | 375,605 | 401,454 | 394,130 |

leveling 用 db_bench 默认 `max_write_buffer_number=2`（epoch 分支强制抬到 8）零停顿；
epoch 用 8 个仍大量停顿。瓶颈在 **flush 完成路径的实现延迟**，任何方案都不得靠加大
缓冲掩盖。

#### 7.1.2 CPU 组成与 flush 关键路径

perf（同一完整 workload：epoch 31.2 s / 207 CPU-s，leveling 18.4 s / 95 CPU-s）：

| 组成 | epoch | leveling |
| --- | --- | --- |
| 前台 WriteImpl（含 AwaitState） | 48.5%（AwaitState 28.9% ≈ 60 CPU-s） | 65.7%（AwaitState 34.2%） |
| flush 线程（Run 7.9% / TryInstall+Finalize 7.7% / ApplyOneFlushDelta 7.5% / BuildAndStage 5.4%） | ≈28.5% | ≈10% |
| 后台 worker / compaction | RunPhysicalTaskOnWorker 18.0% | CompactionJob 20.4% |
| malloc/free + operator new | 约 10-12% | 约 1-2% |

单 flush 的 flush 线程 CPU：epoch ≈ 230 ms vs leveling ≈ 97 ms（~2.4x）。

flush 关键路径归属（1% ≈ 2.07 CPU-s）：

| 归属 | epoch | 折算 |
| --- | --- | --- |
| `ApplyOneFlushDeltaLocked` 子树 | 7.50% | 15.5 CPU-s ≈ **1.9 µs/key** |
| ├ `DeltaRouteProjectionBuilder::Build` | 6.86% | 14.2 CPU-s |
| ├ `ApplyCompact` | 5.30% | 11.0 CPU-s |
| └ `StoreSlot`（含分配/拷贝） | 4.15% | 8.6 CPU-s ≈ 1.1 µs/key |
| 构建侧 `InternalAdd`（side collect） | 3.10% | 6.4 CPU-s ≈ 0.8 µs/key |
| 构建侧 `ResolvePoint`/`AssignBottom`/`FinalizeSections` | ≈1.3% | ≈2.7 CPU-s |

一次批量化的 Cuckoo 更新理论成本是"1-2 次随机读 + 一条 64B 写"（几十 ns/key）。当前
~1.9 µs/key（约 20-40x）说明是**套件实现偏重**，不是索引维护天然贵。

#### 7.1.3 后台编排与写放大

epoch 日志（fill-only）：`jobs scatter=61/29,401 ms sink=2/2,629 ms`、
`install=63/4,183 ms`（其中 sink per-key apply 1,123 ms、LogAndApply 380 ms）、
`backpressure_ms=1,922`。worker 任务总时长 ≈ 整段 wall ⇒ 8 worker 池平均只有约
1-3 个真正在跑（协调器/安装/资源预订形成气泡）。

写放大（已定位，见 §7.5.7）：`rocksdb.flush.write.bytes` 1.75 GB vs leveling
0.85 GB（payload 8M × 104B ≈ 832 MB）；临时插桩证实 **~1.9× 的放大全部来自
stale-generation 中止后的整份重写**（build/submit 比 1.79-1.93），与写线程数无关
（单线程同样 1.93×）。fill-only DB 的 835 SST / 4.32 GB 还包含 scatter 的多级重写，
不是单一 flush 放大。

### 7.2 现状诊断：慢在哪里

#### 7.2.1 空间结构：它不是数据，是对象图

必要数据很小：**每 key 只有 Cuckoo 的 3B 槽**（fp16 + handle8；按 0.9 装载率
≈3.3B/key，外加每 route 固定 8KB stash）。locator（256×24B=6KB/route）与 ref 表
（256×4B=1KB/route）是**按 handle** 计的：一个 handle 服务一整个 (file,route) 输出
（`epoch_side_block_registry.cc:62-72`，整段 section 共享同一 handle code），8-bit
命名空间封顶 256 个/route，因此是每 route 常数、不随 key 数增长；side block 的 5B
记录只存在于 SST properties（磁盘），不驻留内存。但当前实现把每个 key 的操作展开成
多级对象和容器：

1. **Cuckoo 表是四级 `shared_ptr` 目录树**（`root → mid → leaf → chunk`，256 路/级，
   `cuckoo32_core.h:339-356`），叶子下的 chunk 只有 192B（64 × 3B 槽，`:65,332-334`）。
   一次 per-key `StoreSlot` 要：
   - 首次触达时 `make_shared<SlotRoot>(*slot_root_)`（整份 256 指针目录拷贝）；
   - 对被触的 mid/leaf/chunk 各 `make_shared` 克隆一次（192B 拷贝 + 控制块分配）；
   - 在 8 个 writer 专属 `unordered_map`（`mutable_slot_mids_/leaves_/copies_` 等，
     `:534-544`）里各插节点。
   读取槽位（`LoadSlot`）每次都要追 4 级 `shared_ptr`；插入失败后的 relocation
   搜索还有 O(k²) 的 visited 线性扫描（`:396-401`）。
   16 route × C0=1M 槽 ⇒ 每 route ~1.2M 槽、~1.9 万 chunk 分散在堆上，一次 flush
   delta 会触达其中 ~2.4k 个 chunk。
2. **身份被拆成四层结构 + 一个全局命名服务**：24-bit Cuckoo entry → handle →
   `LocatorDirectory`（handle→file，`route_handle_locator.h:59-144`）→
   `HandleRefTable`（handle→refcount）→ `EpochSideBlockRegistry` 的全局
   claims/cursor/floor（`epoch_side_block_registry.h:136-145`）。locator/ref 本身是
   小表（≤256 项、6KB/1KB，且已按 1536B chunk COW），不是瓶颈；但"每 key 跨这四层
   并接触全局 registry 锁"既是空间问题也是流程/锁问题。
3. **delta 是对象树而不是数据**：`RouteProjectionInput` / `RouteSideSection` /
   `RouteHandleIndex::Change{std::string key}` / `CompactChange` / `HandleRemap` /
   `MetadataPatch{std::map base_route_generation; vector<FileFact{std::string
   smallest/largest}>; std::map<file, vector<section>> side_blocks; std::map<route,
   vector<CompactChange>> retire_entries; std::set trust_loss}`（`epoch_engine.h:213-259`）。
   每个 key 的身份在补丁里被拷贝/持有多次，每个容器按条分配节点。
4. **证据/权威结构也对象化**：`RouteProjection` 五个 `shared_ptr` 成员
   （`route_projection.h:65-84`）、`DirtyBucketBitset`、每 fragment 两个 `std::string`
   边界、`RouteState` 整份拷贝。
5. **代价表现**：malloc/free 占 10-12% CPU（leveling 1-2%）；RSS 665-687MB（基线
   646-662MB）；per-key CPU 1.9 µs（提交）+ 0.8 µs（构建）。

结论：真正必要的只有"一条 3B 槽写 + 一个小表项更新"；对象、层级、所有权机器都是税。

#### 7.2.2 流程：每条路径都走两遍，重活放在单线程临界区

**Flush**（`PrepareFlushLocked → BuildAndStage → FinalizeFlushBatchLocked →
ApplyOneFlushDeltaLocked`）：

- 写侧（`BuildAndStage`）：memtable 按 L0 partition 分组、逐 key side collect（含整
  key 拷贝与哈希、5B 编码 + CRC32，`route_side_collector.cc:46`）、按 (file,route)
  从全局 registry 认领 handle（cursor scan + `std::set` + live probe，
  `epoch_side_block_registry.cc:210-261`）、写出 SST；产出 `FlushEpochDelta`（对象
  补丁）。
- 提交侧（`FinalizeFlushBatchLocked` / `ApplyOneFlushDeltaLocked`，commit 线程 +
  writer gate）：`current->Clone()` 整份 COW → 对每个 route
  `DeltaRouteProjectionBuilder::Build` **再遍历一遍全部记录**：`unordered_set` 去重、
  `ApplyCompact` 里再一遍 `unordered_map` 去重 + 候选桶探测 + `StoreSlot` chunk COW、
  remaps sort/unique、`ExtendAndRemap`/`ApplyBatch`、重算 trust/dirty →
  `SetRouteState` → `RefreshReadViews` O(R)。
- 即：**同一个 flush 的 key 被处理两遍**（输出 pass 与提交 pass），提交 pass 的
  per-key 成本 ~1.9 µs，且全部发生在 writer gate 内。

**Compaction**：

- 规划（读目录）→ worker 跑 native job + single-pass 输出并构建补丁：普通 route 的
  side block、sink 的 `retire_entries`（**再解一遍每个被消费的非 bottom 输入
  side block**，`epoch_engine.cc:4295-4334`）→ 作业排入 `done_jobs_` →
  coordinator 单线程逐个 `InstallTaskBatch`：validate → `ApplyTaskDelta`
  （scatter：`HandleRemap`/`ApplyRemap` + projection 重建；sink：扫 locator
  1..255 收集 retired、`Retire`/`ReleaseHandles` 小表拷贝、`Clone` Cuckoo +
  `RemoveCompactHandles` 逐 identity 候选桶探测，`epoch_engine.cc:4732-4804`）→
  生成 VersionEdit → `LogAndApply` → 每 route `SetRouteState` + 发布。
- 即：scatter 的位置变更、sink 的删除证据都是"worker 先产出对象补丁，install 再按
  key/identity 应用一遍"的两段式；`retire_entries` 的解码是输入记录的第二次遍历。

**Rebuild / 恢复 / 扩缩容**（`RebuildRouteSuites`，`epoch_engine.cc:1965+`）：

- 每个 route 各自 `LoadRoute` 重读**全部** source side blocks 与**全部** tombstone
  SST（每文件为每 route 解码一次）、`FreshRouteProjectionBuilder::Build` 再走
  `unordered_set` 去重 + `ApplyCompact` 的 `unordered_map` 去重 + `std::map<Handle,
  pair>`（`route_projection.cc:169,300`）；grow/shrink 也走同一全量重建。
- recovery 每 adopt 一个点拿一次全局锁（`epoch_engine.cc:5704-5713`）、属性读两遍
  （`:5955-5961`）；repair 完全不感知 epoch（`db/repair.cc`）；eviction 每 victim
  一次 publish（`:2508-2550`）；capacity monitor 每 50ms 只处理 1 个 route
  （`:1924-1940`）。
- 即：明明有 resident 表却回读磁盘；明明只变 route 的一小部分，却按 route 全量重建；
  恢复/容量路径把 per-point/per-victim 操作串行化。

#### 7.2.3 锁与可见性：在原生协议之上又叠了两层

RocksDB 原生写协议只有：`db mutex` + VersionEdit 顺序 + `LogAndApply`。epoch 额外有：

1. **epoch writer gate（`EpochInstallGuard`，`epoch_engine.h:1066-1073`）**：flush
   finalize 与 compaction install 全部串行；且 O(keys) 的 apply 就在 gate 内执行
   （canonical 里单次 sink per-key retire 约 0.5 s、`LogAndApply` 0.38 s 都在 gate
   内）。install 的 apply 段虽放开 db mutex，但 gate 仍把彼此串行。
2. **`commit_in_progress_`**：同一时刻只允许一个 flush commit；其他 flush 提交线程
   等待，imm 很快触到 stop token，表现为 SLOW-WRITE。
3. **coordinator 单线程安装**：`DriveCoordinator` 先把 `done_jobs_` 全部安装完才规划
   新作业（`epoch_engine.cc:1703-1738`），安装期间 worker 空闲——这就是"任务总时长≈
   wall、只有 1-3 个 worker 在跑"的原因。
4. **registry 全局锁（`mu_`）**：`FinalizeSections` 全程持锁，per (file,route) 认领
   要 cursor scan + `std::set` + live locator probe；recovery 每点 `NoteAdopted`
   再加一次锁（`epoch_side_block_registry.cc:320-325`）。
5. **第二套可见性协议**：`published_` 原子指针 + `EpochSnapshot::Clone` +
   `RefreshReadViews` + read views 裸指针（`epoch_partition_index.h:152-168`）+
   claims 的 Peek/Consume/reserved/floor + capacity tokens/reservations/Q/
   eviction/grow-shrink。这些不属于 RocksDB 原生版本机制，却都挂在写路径上。

结论：epoch 的停顿不是"索引维护天然贵"，而是**重量级 per-key 工作被放在只能单线程
执行的双层临界区（gate + `commit_in_progress_`）里，且 coordinator 把"安装"和"规划"
串成了一条单线程链**。leveling 没有这些，所以 wbn=2 也不停顿。

#### 7.2.4 归因汇总

| 现象（证据） | 层面 | 直接后果 | 对应方案 |
| --- | --- | --- | --- |
| flush 提交 1.9 µs/key（perf 7.5%） | 空间（对象图）+ 流程（两遍） | imm 排空慢 → SLOW-WRITE | 7.5.1 / 7.5.2 |
| sink install 1.12 s、retire 二次遍历 | 流程 + 空间 | worker 空闲、写停顿 | 7.5.3 / 7.5.4 |
| coordinator 装完再规划（busy 1-3） | 锁（单线程链） | 后台吞吐 -40% | 7.5.6 |
| registry 全局锁与 per-key claim | 锁 | flush 尾段串行 | 7.5.1 / 7.5.6 |
| malloc 12% CPU、RSS 上升 | 空间 | CPU/内存浪费 | 7.5.1 |
| 前台 AwaitState 28.9% | 表现 | — | 随上面消除 |
| flush 写放大 ~1.9×（stale 中止重写） | 流程 + 锁（pinned base + 批内 abort） | I/O 与停顿互相放大 | 7.5.7 |

### 7.3 参照实现：index-beta 为什么轻

参照：`/tmp/index-beta`（`origin/index-beta`，hash LSM）。写性能为 leveling 的 90%+，
与 epoch 同为 Cuckoo 族，但代价结构完全不同。

#### 7.3.1 它的做法

1. **状态扁平**：每个 hash 分区一个扁平 `CuckooFilter<uint64_t,16,Entry>`，entry 4B
   `{KSE, block_ordinal}`（位置内联，`util/hash_filter_types.h:289-292,90-113`）；
   Version 上挂 `shared_ptr<const ...>` 状态。没有 locator/ref-table/handle/claim/
   capacity 第二层。
2. **输出 pass 内联建 delta**：flush 在 `BuildTable` 里边写边填 `HashFilterDelta`
   （`db/flush_job.cc:1100-1140`）；compaction 在 merge 输出循环里直接 upsert/delete
   （`db/compaction/compaction_job.cc:2862-2912`）。没有第二次 per-key 扫描。
3. **提交 = 分区级 COW + 批量 apply + 指针发布**：`LogAndApply` 内 `ApplyDelta`
   （`db/version_set.cc:6512-6525`）：复制分区指针表（未触分区零拷贝）→ 对每个触达
   分区 `Clone()` **整张扁平表一次 memcpy**（`util/cuckoofilter/cuckoofilter.h:944-965`）
   → 批量 upsert/delete → `version->set_hash_filter_state()`（纯指针交换）。注意它
   **不是 per-entry 增量**，而是分区粒度增量；之所以便宜，是因为表扁平紧凑、clone 是
   一次顺序 memcpy、apply 是批量原地写。
4. **delta 是数据**：`partition_id → {upserts, deletes}` 的 reserved POD 向量
   （`util/hash_filter_types.h:115-139`）。
5. **无自造锁/可见性**：没有 gate/snapshot clone/read view/claim/token；读路径无锁，
   发布只换指针；溢出/碰撞用 bitset 标记 + 异步权威重建，不阻塞写。

#### 7.3.2 对照

| 维度 | index-beta | epoch 现状 | epoch 目标（§7.4） |
| --- | --- | --- | --- |
| 状态布局 | 分区扁平表 + `shared_ptr` 目录 | 四级 `shared_ptr` 目录 + 192B chunk + 8 个 writer map | 固定 chunk 扁平目录 + slab + 内嵌引用计数 |
| 更新 | 输出 pass 建 POD delta | 输出 pass 建对象补丁 + 提交 pass 逐 key 重建 | 输出/merge pass 建 POD delta |
| 提交 | 触达分区 clone 一次 + 批量 apply + 指针交换 | `EpochSnapshot::Clone` + 两次 dedup + chunk COW + locator/ref 更新 + `RefreshReadViews` | route 内触达 chunk clone 一次 + 批量 apply + 指针发布 |
| 删除/迁移 | upsert/delete 直接进分区表 | `HandleRemap`/`Retire`/`ReleaseHandles`/`RemoveCompactHandles` 多层 per-key 对象 | POD `relocate/delete` op，批量 apply |
| 发布/锁 | Version 指针交换 | writer gate + `commit_in_progress_` + coordinator 单线程 + registry 全局锁 | 无 gate；LogAndApply 顺序即串行；registry 区间化 |
| 可见性 | Version 唯一 | `published_` + snapshot clone + read views + claims（第二套） | Version 唯一，读者经 superversion 持 state |
| 位置更新 | compaction 用新 KSE 覆盖 | scatter 保 handle、经 locator 间接映射 | 保留（语义），locator 小表整体 clone |
| 精确性 | 近似（溢出 fallback + 异步重建） | 精确（fingerprint + full-key fallback、trust/dirty） | 保留 |

#### 7.3.3 可借鉴与不可照搬

**骨架借鉴（本章方案的全部基础）**：输出 pass 内联建 delta；提交按 COW 单元 clone
一次 + 批量 apply + 指针发布；状态不可变共享；可见性随 Version；内存扁平紧凑。

**不可照搬（语义必须原样保留）**：精确命中规则与 fingerprint/full-key fallback；
handle 唯一稳定（scatter 不改 handle，locator 必须存在）；evidence/trust/dirty 与
range 证据；capacity 层级；side-block 持久格式；recovery adoption。这些只决定"delta
里有什么 op、状态里有哪些小表"，不改变数据流形状。

### 7.4 目标系统

#### 7.4.1 一条数据流（四条路径同构）

```
                 ┌────────── 输出/merge pass（唯一一次 per-key 遍历） ──────────┐
MemTable / SST ─►│ 写 SST 的同时，向 route delta 追加 POD op：upsert/delete/relocate │
                 └──────────────────────────────┬───────────────────────────────┘
                                                ▼
                     RouteDelta（POD：route → {upserts, deletes, remaps}）
                                                │ 挂到该 job 的 VersionEdit
                                                ▼
                  LogAndApply（db mutex）：对 base Version 的 RouteStateMap 应用
                                                │
                                                ▼
      RouteStateMap' = 共享未触 route/chunk + 触达 chunk clone 一次 + 批量 apply
                                                │ 指针发布
                                                ▼
              新 Version / SuperVersion ⇒ 读者无锁持 shared_ptr<const RouteState>
```

四条路径都只在这条流水线上工作，区别仅是 delta 里放什么 op：

- **flush**：upsert（新 identity + handle + 位置）＋首次建表；
- **scatter**：relocate（handle 不变，换 file）＋ generation；
- **sink**：delete（把移入 bottom 的 identity 从非 bottom 索引移除）＋ relocate；
- **rebuild**：build（后台从 side block 生成新 RouteState，而不是补丁）。

#### 7.4.2 设计不变量（违反其一即否决）

- **I1 单遍**：所有 delta 只在既有输出 pass（flush 的 TableBuilder 写 pass /
  compaction 的 merge pass）内构建；禁止任何第二次 per-key 遍历。
- **I2 增量提交**：COW 单元是 route 的扁平表（小表整 clone；大表可细化到
  chunk/page）；每个触达单元 clone 一次后批量写完该单元全部 op；未触
  单元/route 零复制；提交成本 O(触达 route 表大小 + op 数)，分配次数
  O(触达 route 数)。W1a 实测：一条路由一次 flush delta = 1 次分配 + 1 次
  3MB 顺序 memcpy（mmap 3B/slot × 1M），相对原先 ~2.5k 次 chunk
  `make_shared` + map 操作，CPU 降低一个数量级；代价是并发世代各持一份表
  镜像（RSS 计入 §7.6.2，O(并发世代 × route 表)，与 key 数无关）。
- **I3 delta 是数据**：POD op 向量，reserve + move；对象图
  （`RouteProjectionInput`/`HandleRemap`/`MetadataPatch`/`Change{std::string}`）退出
  写路径。
- **I4 不可变共享**：状态是 `shared_ptr<const RouteState>`，内部为 chunk 指针目录；
  读路径无锁；**可见性唯一来源是 RocksDB Version**。
- **I5 无 gate 无阻塞**：删除 epoch writer gate、`commit_in_progress_`、drain、写路径
  registry 全局锁与一切等待点；发布随 VersionEdit/LogAndApply，顺序由 Version 天然
  给出。
- **I6 扁平紧凑**：固定大小 chunk + 扁平目录 + slab + 内嵌引用计数；禁止 per-key 堆
  对象（chunk `make_shared`、容器节点、per-key 字符串）。

#### 7.4.3 空间模型

| 对象 | 布局 | 更新方式 | 成本 |
| --- | --- | --- | --- |
| Cuckoo 槽表 | 固定 chunk（1-4KB，紧密槽数组）的扁平 `shared_ptr<const Chunk>` 目录 | 触达 chunk clone 一次 + 批量写槽 | 每 chunk 一次顺序 memcpy |
| locator / refs / retired | 固定 256 项小表（6KB / 1KB / 32B bitset） | 每次 delta 整体 clone 一次 | 常数级 |
| RouteState | 上述指针 + capacity/trust/generation | 指针组装 | O(1) |
| RouteDelta | `route → {vector<PointOp>, vector<RelOp>}`，POD | 输出 pass append；提交按 chunk 分组 | 无 per-op 分配 |
| claims | 每 route 有序 handle 区间表 + 原子 cursor | 每 (file,route) 领一段区间 | 无 per-key 锁 |

#### 7.4.4 发布与锁模型

- 唯一发布点：`LogAndApply`。flush/compaction/rebuild 各自把 delta 挂 VersionEdit，
  在 `LogAndApply` 内对 base Version 的 state 应用；同一 route 的并发修改由 Version
  顺序自然串行，不需要额外 gate。
- 读者从 SuperVersion 取 `shared_ptr<const RouteState>`（或 route 的 state 指针）并
  持有到查找结束；删除 read views/`RefreshReadViews`/`EpochSnapshot::Clone`。
- coordinator 只做"规划 + 预留 + 回收"；安装不再由它独占执行，worker 完成后直接提交，
  规划与安装解耦。
- capacity/eviction/grow-shrink/recovery-adopt 一律移出写路径：需要时后台构建新状态
  并随 Version 发布。

#### 7.4.5 语义守恒清单

handle 唯一性与稳定性；fingerprint + full-key 精确规则；evidence/trust/dirty 与 range
归一化；capacity 层级与 token 生命周期；side-block 线上格式；recovery adoption。方案
只改变"数据怎么流动、放在哪、谁在何时拥有"，不改变索引回答问题的语义。

### 7.5 优化方案

#### 7.5.1 空间布局与内存管理（W1）

1. **Cuckoo 扁平化**：四级目录 → 扁平 chunk 指针目录；chunk = 1-4KB 紧密槽数组
   （chunk 内仍是 4 槽桶、双桶探测、stash 语义不变）；目录按页 COW。
2. **slab + 内嵌引用计数**：chunk 从 size-class slab 分配，引用计数内嵌，消除
   `make_shared` 控制块与 8 个 writer `unordered_map`；writer 状态改为"本 delta 已
   clone 的 chunk 线性表"。
3. **批量 apply**：delta 按 (route, chunk) 分组；一个 chunk 只 clone 一次，组内 op
   一次性写入；探测命中的槽位原地更新；relocation 遵循同一 chunk 账本。
4. **小表扁平化**：locator/refs/retired 改固定数组/bitset，整体 clone。顺带修正文档
   此前对"locator 全量扩拷贝"的夸大——它本来就是 1536B chunk COW；小表不是瓶颈，
   但整表 clone 更简单。
5. **delta POD 化**：定义 `PointOp{fp16, aux16, handle, file, kind}` 与
   `RelOp{handle, file}`；per-key 去重合并为一次平面哈希（或在不影响 ref/locator
   语义时省略）；删除 `std::string key` 与 `std::map/set` 容器。
6. **claims 区间化**：输出 pass 内按 (file,route) 领区间，registry 只存区间；删除
   per-key claim 与全局锁。
7. **证据扁平**：range fragments 用 arena/共享只读缓冲；`RouteProjection` 成员内嵌为
   RouteState 字段，减少 `shared_ptr` 层数。

预期：写路径 per-key 堆分配 ≈0；提交 = 顺序 memcpy + 批量槽写；allocator 占比从
10-12% 回到 1-2%。

**W1a 已落地（2026-09-14）**：`Cuckoo32Core` 的 slot/stash 存储已从"四级目录
+ 192B chunk 指针 + writer 8 个 `unordered_map`"改为**单一扁平数组**：

- 发布态：`shared_ptr<const vector<uint8_t>>`（slots，3B/slot 紧密）+ 
  `shared_ptr<const vector<uint64_t>>`（stash）；`CopyStateFrom` 仅拷贝指针。
- writer 态：`BeginMutation` 一次 `resize + memcpy` 生成整表私有副本
  （`EndMutation` move 成新的不可变发布态）；`StoreSlot`/`StoreStash` 原地写，
  读者与 writer 物理隔离，未发布表永不改（I4）。
- 每条路由一次 flush delta 的分配从 ~2.5k 次降到 1 次；`LoadSlot`/
  `LoadBucketBytes` 变为单指针加偏移；chunk 概念仅保留在文档的空间模型中。
- 与"小表整 clone"一致：route 表 ~3MB，250 次 flush × 16 路由的额外复制
  约 12GB 顺序 memcpy（<1s CPU），换来 allocator/dTLB 压力的数量级下降。

结果（8M fill，同机 leveling 对照见 §7.6.2）：fill **706-780k ops/s**
（median ~722k，leveling 425-460k，median ~432k，为 leveling 的 1.6-1.7×）；
user CPU 169s → 101-110s；canonical `install` 累计 12.5s → 5.3-6.1s；
SLOW-WRITE 0；flush 写放大 1.07×。代价：max RSS 665MB → 833-1006MB
（扁平世代镜像，见 I2 与 §7.6.2；若要压回，可将 COW 单元细化为 chunk/slab，
属 W1b 可选项）。

#### 7.5.2 Flush

现状数据流见 §7.2.2。目标数据流：

1. `BuildAndStage` 输出 pass：逐 key 只做一次路由/指纹/aux 计算与 5B 编码；同时向该
   route 的 `RouteDelta.upserts` 追加 `PointOp`（handle 由 (file,route) 区间一次领取
   后顺序分配）。
2. delta 挂到 flush 的 memtable VersionEdit。
3. `LogAndApply` 内 apply：按 chunk 分组 → 触达 chunk clone 一次 → 批量写槽 →
   locator/refs 小表整体 clone → 组装新 RouteState → 挂 Version。
4. 删除：`FinalizeFlushBatchLocked` 的 per-key 重建、`DeltaRouteProjectionBuilder` 的
   两处 hash 去重、`EpochSnapshot::Clone`、`RefreshReadViews`、`commit_in_progress_`。

| 项目 | 现状（位置） | 目标 |
| --- | --- | --- |
| 两次 per-key 去重（`route_projection.cc:384` + `route_handle_index.cc:234`） | `unordered_set` + `unordered_map`，每 key 两次哈希+节点 | 单次 POD 去重或顺序 apply |
| per-key 192B chunk COW（`cuckoo32_core.h:234-266`） | 首触 chunk `make_shared` + 8 个 writer map | delta 按 chunk 分组，clone 一次，slab 复用 |
| 每 record 整 key 拷贝（`route_side_collector.cc:46`） | `std::string` assign 超 SSO | Slice/复用；emission 关闭时不进 collector |
| registry 全局锁 + cursor scan（`epoch_side_block_registry.cc:57,210-261`） | per (file,route) 锁内认领 | (file,route) 区间一次领取，无全局锁 |
| encode 5B+CRC 后立即 decode（`route_side_block.cc:146`） | 为拿事实表再解一遍 | 直接复用 collector sections |
| 两次 route 计算（`epoch_engine.cc:631-634`） | lane selector + ResolvePoint 各一次 | route 随 key 传进 collector |
| 76B scratch memcpy + splitmix（`epoch_side_block_registry.cc:31-43`） | 每 key 一次 | cfid 折进 seed 或直接 hash internal key |
| 每次 publish `Clone` + `RefreshReadViews`（`epoch_partition_index.cc:272-281,407-434`） | O(R) 全量 | 删除；只换指针（I2/I4） |

预期：flush 索引税从 ~2.7 µs/key 压向 <0.5 µs/key；提交不再受 per-key 工作支配。

**已落地（2026-09-14）**：

- **F1 去重合并**：两个 projection builder 本就在构造 `changes` 前用
  `unordered_set` 按 identity 收敛（`route_projection.cc:169-214` fresh、
  `:386-423` delta）。新增 `ApplyContext::identities_unique`；builder 置位后
  `ApplyCompact` 跳过内部第二次 `unordered_map` 去重（`route_handle_index.cc:237-247`）。
  语义等价：builder 的第一条（最新）记录即唯一代表，内层 map 必然二连命中。
  实测 user CPU 169s → 158s（W3-F1 单独贡献约 7%）。
- **F2 批内批量 install**：`DriveCoordinator` 每轮把 `done_jobs_` 全量出队，
  一次 `InstallTaskBatch` 完成 gate/clone/LogAndApply/SuperVersion（原先每
  task 一次）；按 per-task `run_status` 分流 finish/discard，硬失败仍走
  BGError。install 次数与 task 数解耦（canonical install=63-65 次与 job 数
  相当，因完成时间分散；收益主要在成批完成时摊薄 gate 与 SuperVersion）。
- 剩余项（整 key 拷贝、registry 锁、encode/decode 往返、两次 route 计算、
  publish `Clone`+`RefreshReadViews`）与 §7.5.1 W1a 的 chunk/slab 细化一并列为
  W1b/W2：per-key 堆分配已由扁平整表 COW 先行消除大半，其余项待 W2 发布协议
  落地时统一删除（见 §7.6.1 状态列）。

#### 7.5.3 Compaction — Scatter

现状：worker 产出输出与新 side block，位置变更经对象补丁在 install 逐 key 应用；
per-key 还有 lane selector 树查找、range normalize 多次、规划期拷贝等。

目标：

1. **relocate 内联**：merge 输出 pass 中，已知输出 lane 的每个被搬运记录直接向
   `RouteDelta.remaps` 追加 `RelOp{handle, output_file}`（handle 从输入 side-block
   记录取，不重算路由/指纹，能复用侧块解析结果就复用）。
2. **locator 整表 clone**：scatter 只动 locator、不动 Cuckoo（handle 身份不变）；
   Cuckoo/range 证据共享。
3. **lane 预计算**：每 task 预计算 route→lane 有序区间表，per-key 一次二分替代递归树
   + `std::map`。
4. **省掉重复工作**：emission 关闭时不调用 collector；range 只在 seal 时规范化一次
   （decode 只校验 CRC，install 复用）；规划期 SstRef 用 move/共享、skip 集增量维护；
   合并重复的 `SetRouteState`。

| 项目 | 现状（位置） | 目标 |
| --- | --- | --- |
| lane selector 树查找 + `std::map`（`epoch_engine.cc:4147-4154`） | per-key 重算 | 每 task 预计算 + 一次二分 |
| emission 关闭仍进 collector（`route_side_collector.cc:40-49`） | parse+拷贝后判断 | 不调用 |
| 死代码 `handles_to_remap`（`epoch_engine.cc:4467-4528`） | 不可达 per-handle `Get` | 删除 |
| O(F²) 元数据查找（`epoch_engine.cc:4242-4250`） | 线性查 | file_number→index |
| `route_outputs` 每 route 重扫（`epoch_engine.cc:4420-4428`） | O(R·F·S) | 一次反向索引 |
| SstRef/FileFact 字符串拷贝（`epoch_engine.cc:350-368`） | 值语义逐层复制 | 共享/arena |
| range normalize ×4（`route_side_collector.cc:119-126`） | seal/encode/decode/install | seal 一次 |
| 规划期拷贝（`epoch_engine.cc:3618-3628,3666-3676`） | tree/inputs/bottom 各一份 | move/共享 |
| 重复 `SetRouteState`（`epoch_engine.cc:4902-4905,4925-4927`） | 同一状态应用两次 | 合并一次 |

预期：scatter worker per-key 成本减半以上；install 只做 locator 小表 clone + 指针发布。

**已落地（2026-09-14）：浅树 scatter + 窗口批量（wall 提升的核心）**

- **问题**：原 tree 规划把"父窗口 1 个输出恰好闭合一个子窗口"的情况融合
  （`BuildTreeNode`），于是 L0（stage-0 只有 1 个分区）的一串窗口会级联融合成
  "L0→底层"的单个大 job；实测**所有 task 峰值并发 = 1**，64 个 job 全串行，
  drain ~20s（wall 31-34s）。
- **方案**：`BuildTreeNode` 不再融合子窗口——每个 task 只把一层窗口合并到下一层；
  `PickScatter` 每次消费**多个 FIFO 对齐窗口**（`fanout × 4`，不足 16 个文件时回落
  到单窗口，保持逐窗口发布可观察）。L1/L2 的 `fanout^level` 个分区因此可并行，
  stage-0 串行链长度降 4 倍。
- **实测**：scatter job 60→35、sink 16；job 峰值并发 1→8；`run_ms` 19-20s→13.9-14.6s；
  总输入 2.2GB→1.8GB、输出 1.5GB→1.1GB（批量后重写更少）；**canonical wall
  16.8-18.3s vs leveling 22.9-23.6s（快 1.3×）**。
- **正确性**：窗口 FIFO 对齐与 sink 语义不变；`MultipleStageWindows…`、
  `DirtySourceLeavesThroughSink…`、ASan 全套 51/51、debug/release 51/51 全绿；
  `readseq` 全库计数与 leveling 完全一致（999,651）。

**已落地：worker 数与 install 并行**

- `ResolveWorkerCount` 在 `max_background_compactions <= 0` 时回退到
  `max_background_jobs - 1`（旧逻辑回退 1，把整个 coordinator 池收缩成单 worker）；
  db_bench epoch 分支同时显式设置 `max_background_compactions = 8`。
- install 从 coordinator 拆到独立 `InstallerLoop`（§7.5.6-2）：worker 完成后入
  `done_jobs_`，安装线程批量发布；coordinator 只规划/预留/发射，不再"装完才规划"。
  `pending_installs_` 计入 worker 背压与 drain 屏障，teardown 时先停安装线程再丢弃
  未发布任务（语义与原先一致）。
- **执行体已由 §7.5.8 定稿取代**：全局 single-pass 执行保留为 hash 模式/异常
  回退；ordered-prefix 的物理执行改为"每叶一条 range 裁剪 iterator、零拷贝、
  跑在专用 `epoch_compaction` 池（默认 8）"。

#### 7.5.4 Compaction — Sink

现状：worker 为 `retire_entries` 再解一遍所有被消费输入 side block；install 扫
locator 1..255、`Retire`/`ReleaseHandles`、`Clone` Cuckoo 后逐 identity 探测删除。

目标：

1. **delete 内联**：merge pass 处理到每个被消费的非 bottom 记录时，直接向该 route 的
   `RouteDelta.deletes` 追加 identity（fp/aux；handle 可选作 witness），不再解
   side block——merge 本来就在逐 key 遍历。
2. **批量 retire**：提交时按 route 做一次 locator 扫描取得 retired 集合（O(#handles)
   的有界操作，不是 per-key）；Cuckoo 侧按 delta 分组的 identity 在候选桶批量删除
   （stored handle ∈ retired 才删）；locator/refs 整表 clone。
3. **整 route 清空 O(1)**：retire 后该 route 无任何 kFile handle（常见于小 route）时，
   直接把新版 RouteState 指向空表，不 clone Cuckoo。
4. **禁止用 rebuild 替代 retire**：rebuild 要重读整 route 的 side block 并重建全套
   结构，总代价更高。

| 项目 | 现状（位置） | 目标 |
| --- | --- | --- |
| install per-key `RemoveCompactHandles` + Cuckoo `Clone`（`epoch_engine.cc:4779-4798`） | 二次遍历构建 + 逐 identity 探测 + clone | merge 内联 DeleteOp；触达 chunk clone 一次批量删；无残留 O(1) |
| `Retire`/`ReleaseHandles` 小表拷贝（`route_handle_locator.cc:169-211,243-262`） | 1536B chunk + ~1KB 向量 | 保留（小表整拷贝可接受） |
| worker `retire_entries` 二次遍历 + `std::map<route,vector>`（`epoch_engine.cc:4295-4334`） | 解输入 side block | 删除（由 merge 内联） |
| 每 sink route 一次 publish + `RefreshReadViews` O(R)（`epoch_engine.cc:5302`） | 单 route 变更全量刷新 | 删除；随 Version 指针发布 |

预期：canonical 中 2 个 sink 的 retire 1.12 s → <50 ms。

**状态（2026-09-14）**：sink 事实已取自输入文件密封的 5B point side block（无数据块
重读、无 per-key 查表）；残留成本是 install 内逐 identity 的 Cuckoo 探测删除 +
`std::set` 成员判定（canonical `install split sink_ms=1292ms`，占 install apply 的
99%）。未做内联：需把删除挂进 merge 输出 pass，与 W2 的发布协议一并改，本轮保持
"证据元数据 + 探测删除"语义（正确性优先）。

#### 7.5.5 Rebuild / 恢复 / 扩缩容 / repair / eviction

| 项目 | 现状（位置） | 目标 |
| --- | --- | --- |
| 每 route 重读全部 side block + 全部 tombstone（`epoch_engine.cc:2259-2279`） | per-route decode 所有文件 | 每文件 decode 一次跨 route 共享；tombstone 按 id 区间索引 |
| decoded sections 两份 + `LoadRoute` 复制（`epoch_engine.cc:2018-2032`） | 缓存整份再按 route 复制 | 只读视图过滤，单一所有者 |
| 两次 dedup + `std::map` handles（`route_projection.cc:169,300`） | 同 flush 的实现税 | 单次 POD 去重，直接构造 locator/refs |
| `DirtyBucketBitset::MarkPair` O(k²)（`slab_trust.h:60-70`） | 线性扫 failed_pairs | 去重 map/排序合并 |
| grow/shrink 全量重读重建（`epoch_engine.cc:1965+,2597+`） | 不用 resident 表 | 有 resident 走双倍容量 rehash（不读盘）；否则后台批量重建 |
| 每次 publish 全量 `Clone`+`RefreshReadViews`（`epoch_partition_index.cc:272-281,407-434`） | 单 route 变更全量发布 | 删除；新状态共享未触 route |
| recovery 每点 `NoteAdopted` 全局锁（`epoch_engine.cc:5704-5713`） | per-record 锁 | 按 (file,route) 区间批量 adopt |
| recovery 二次属性遍历（`epoch_engine.cc:5955-5961`） | 重复读 properties | 复用第一次读取 |
| repair 不感知 epoch（`db/repair.cc`） | placement/capacity 丢失 | repair 感知 epoch 或重建 metadata |
| eviction 每 victim 一次 publish（`epoch_engine.cc:2508-2550`） | 逐个 clone/发布 | 批量 victim 一次发布 |
| monitor 每 tick 1 route（`epoch_engine.cc:1924-1940`） | 积压追赶慢 | 按预算批处理 |

约束记录：route count 不可运行时改变（`epoch_engine.cc:5505`，PartitionMap 不可变、
配置校验拒绝变更）；扩缩容只支持单 route 容量层级。repair 与 route-count resize 需要
单独设计，不在本次实现修复范围。

#### 7.5.6 流程与锁

1. **删除 writer gate / `commit_in_progress_` / drain / 一切等待点**：发布只经
   `LogAndApply`；flush 与 compaction 的 delta 在 Version 顺序上自然串行，不再互相
   抢占（I5）。
2. **coordinator 与安装解耦**：coordinator 只规划、预留、回收；worker 完成后直接提交
   （或经短提交队列），不在"装完才规划"处形成气泡。
3. **registry 无锁化**：claims 改区间表 + 原子 cursor；`FinalizeSections` 不再持全局
   锁；recovery 区间 adopt。
4. **capacity/eviction/grow-shrink 后台化**：全部改为后台构建新状态 + Version 发布，
   写路径不等待任何容量决策；reservation 只做后台准入，不挡 flush/sink 提交。
5. **读者切换**：读路径从 superversion 取并持有 `shared_ptr<const RouteState>`；删除
   `RefreshReadViews`/read views/`EpochSnapshot::Clone`。
6. **保留**：db mutex 内的 VersionEdit 顺序与 `LogAndApply`——这是原生机制，leveling
   同样使用，不构成额外停顿。

**状态（2026-09-15）**：第 2 条已落地——install 已从 coordinator 拆到独立
`InstallerLoop` 线程（`done_jobs_` 批量安装、`pending_installs_` 背压/屏障、teardown
语义不变），coordinator 不再"装完才规划"；**执行线程模型由 §7.5.8 定稿**：
ordered-prefix 的叶 job 跑在专用 `epoch_compaction` 池（默认 8），不再复用
`max_background_jobs` 派生的 worker 池；第 6 条为现行实现；第 1/3/4/5 条依赖
W2 发布协议（read views 删除、registry 无锁区间、capacity 后台化），未在本轮动。

#### 7.5.7 Flush 写放大：现象、归因与方案（已定位）

**现象**

- 8M `fillrandom`：epoch `flush.write.bytes` 1.75 GB vs leveling 0.85 GB（2.06×）；
  本轮复测 1.58-1.81 GB（1.87-2.14×）。leveling 的 flush 写入 ≈ payload × 1.02
  （8M × 104B ≈ 832 MB，写 846.6 MB），即**一次成型、无重写**。
- 计数可信：`IOSTATS(bytes_written)` 与所有 `BuildAndStage` 输出 `file_size` 之和一致
  （1581 MB vs 1509 MB，差值即文件属性/元数据），不存在重复计数或隐藏的第二遍写出；
  单次 build 的输出 ≈ 4.45 MB，正好是一个 memtable 的数据量。
- fill-only DB 的 835 SST / 4.32 GB 不是单一 flush 放大：其中还包含 scatter 的多级
  重写（本轮 `in=1786 MB out=1172 MB`）与 16 分区文件；比较口径以 `flush.write.bytes`
  为准。

**测量**（临时插桩 `ApplyOneFlushDeltaLocked`/`BuildAndStage`，跑完已回退）

| 指标 | 8 线程 | 1 线程（8M） |
| --- | --- | --- |
| 提交 flush 数（`flush_count`） | 189 | 185 |
| 物理 build 次数（`BuildAndStage`） | 339 | 357 |
| Apply 尝试 / 成功 | 275 / 190 | 288 / 186 |
| **stale_gen 中止** | **85** | **102** |
| 其他中止（future_seq/future_gen/stale_seq/busy/other） | 0 | 0 |
| 构建字节 | 1509.5 MB | 1619.4 MB |
| `flush.write.bytes` | 1581.1 MB | 1697.9 MB |
| 放大（÷ 提交 payload ≈ 846 MB） | 1.87× | 2.0× |

关键比例：
- **build/commit ≈ 1.79-1.93**；
- **stale_gen 占 Apply 尝试的 31-35%，是唯一的中止原因**；
- 另有 64-69 次 build 因同批前序 delta 中止而**根本没有进入 Apply**（head-of-line 丢弃）。

**归因**

1. **每次成功提交 bump 所有 route 的 generation**：flush 的 key 在 16 个 route 上哈希
   随机分布，每个 flush 都 touch 全部 route（`base_route_generation` 记录全部 16 个）。
2. **pinned base 失效判定过于激进**：`BuildAndStage` 在构建时 pin
   `base_route_generation`，`ApplyOneFlushDeltaLocked` 只要发现
   `state->generation > pinned` 就返回 `Incomplete`（`epoch_engine.cc:925-935`）。
   该检查的本意是 handle namespace rebase 防护，但普通 flush 提交同样会 +1
   generation；而 apply 本身已经是基于最新 `next` 重新构建 projection（不是使用
   build 期快照），所以绝大多数"失效"其实可安全应用。
3. **中止即整份重写**：中止后 `CompleteFlushBatchLocked` 删除已写输出
   （`DeleteAbandonedFiles`）、MemTableList 恢复 memtable、`ScheduleFlushRetry`
   重新 flush（`epoch_engine.cc:1506-1517`）——已写字节全部作废重写。
4. **批内 head-of-line**：`FinalizeFlushBatchLocked` 遇到第一个失败 delta 立即返回，
   同批后续 delta 即使完全可应用也被丢弃重建（64-69 次 build 纯浪费）。
5. **自我强化循环**：commit 越慢（per-key route apply + clone + gate，
   `ApplyOneFlushDeltaLocked` ≈1.9 µs/key），在飞 build 越多、abort 概率越高、I/O 越多、
   commit 更慢。单线程同样 1.93× 说明这不是写线程并发，而是**后台 flush 并发（4）与
   慢 commit 的窗口问题**。

**优化方案**

架构解（W2/W3 的落地，正是不变量 I1-I3）：

1. **delta 数据化 + 对当前 base 应用**：提交时把 POD op 应用到 latest RouteState，
   删除 pinned projection 与 `base_route_generation` 失效判定；只要没有真实
   namespace rebase，普通 generation bump 不再导致中止。
2. **批内 per-delta 独立**：一个 delta 失败不拖累同批其他 delta（"谁失败谁重试"），
   消除 head-of-line 丢弃。
3. **rebase 与 publication 解耦**：把"claim 的 handle 是否仍被当前 locator 命名空间
   接受"作为单独、罕见的校验（rebase 时），与普通提交解耦。

过渡期（不改架构也能拿回大头）：

4. 放宽 stale abort：apply 已针对 latest `next` 构建，只在真实 rebase 中止；
5. 修 head-of-line：`FinalizeFlushBatchLocked` 逐 delta 应用，失败者单独退回重试；
6. 兜底（不推荐）：重试时复用已建 SST、只重做 projection/claims——与 delta 数据化
   方向冲突，仅作最后手段。

**预期与验证**

- `flush.write.bytes` → 1.0-1.1× payload（≈ leveling 的 846 MB），fill-only 时长与
  `backpressure_ms` 同步下降（abort 重试正是"写放大 → 停顿"的传导链）。
- 插桩口径验收：build/commit → 1.0；stale abort → 0；`flush.write.bytes / (keys ×
  104B)` ≈ 1.0。

**已落地（方案 4/5，2026-09-14）**：`RouteState` 新增 `rebase_generation`
（仅 namespace rebase/整表重建时 bump），flush/compaction pin 的 `base_route_epoch`
改存 `rebase_generation`，失效判定改为只认真实 rebase；`MetadataPatch` 字段更名后
六处 compaction pin 同步。新增永久计数器 `flush_build_count`/`flush_abort_count`/
`flush_abort_stale_image`（db_bench 打印）。实测：`flush_build=257=flush_count`、
`abort=0`、`stale_image=0`、`flush.write.bytes=890MB`（payload 832MB，1.07×）、
SLOW-WRITE 0。方案 1-3（delta 数据化对 latest 应用、批内 per-delta 独立、rebase 与
publication 解耦）是 W2/W3 的架构目标，本轮以 rebase 语义分离达成等价效果，仍未
引入独立 delta 队列。

#### 7.5.8 Compaction 执行：零拷贝并行叶 iterator（最终方案，2026-09-15 定稿）

**决策**：Compaction 的物理执行改为"每叶一条 iterator、零拷贝、由专用
`epoch_compaction` 线程池并行执行"。本方案取代两个此前的候选：run-buffer
方案（每叶记录缓冲 + DFS 依赖调度）与 native `CompactionJob` subcompaction
路径（B，保持不启用）。`RunPhysicalTaskOnWorker` 的全局 single-pass 执行体
保留，仅用于 hash 路由模式与异常回退。

**方案取舍：复用 `CompactionJob` vs 自管 sub-job（结论：自管）**

两个候选的执行语义其实相同——`CompactionJob::Run()` 内部就是"每
subcompaction 一条 range 裁剪的 iterator + 零拷贝 `CompactionIterator` +
`TableBuilder`"（`compaction_job.cc:657-688`）。差别在调度、生命周期与语义
附属物：

| 维度 | 复用 `CompactionJob`（native 路径） | 自管 sub-job（本方案） |
| --- | --- | --- |
| 线程模型 | `Run()` 为每个 subcompaction 直接 `port::Thread`（首个 inline），末尾 join（`compaction_job.cc:668-688`）；**不可注入执行器**，每个 task 最多再起 `叶数-1` 条裸线程，与"独立池默认 8"冲突，且并发度 = task 数 × 叶数，无法用池上限约束 | 每个叶一个 job 提交到专用池，并发度严格 = 池大小；调用线程不 join、不阻塞 |
| 与 epoch 记账 | 池外线程不可见；`worker_utilization_ns`、`jobs_in_flight_`、`pending_installs_`、drain 屏障都要额外适配 | 叶 job 纳入现有计数与背压/drain 条件，语义连续 |
| 输出文件号 | 由 `CompactionJob` 在 worker 线程 `versions_->NewFileNumber()` 现场分配，epoch 的 lane 预留（`single_pass_lane_roots/rollover`）与 FIFO 槽算术需要重新对齐 | 沿用 coordinator 预留的 lane，输出位置确定 |
| 语义附属物 | 免费获得：job 级 range tombstone 收集/aggregator、subcompaction 输出管理、`GetOutputFiles`、per-subcompaction side-block 开关（已接线） | 需要自己补：**每叶 seed 范围墓碑**（唯一新增语义点）；其余（CompactionIterator/aggregator/side block/rollover）都是现成类，直接复用 |
| 现状风险 | 该路径自 `single_pass = true` 起为死代码，`GetOutputFiles`/epoch 输出映射/side block 均未经验证，恢复等于重新验收一条停用已久的路径 | 新代码集中在 epoch 内部，失败面可控 |
| 改造位置 | 需要动 `db/compaction/compaction_job.cc` 才能换执行器/线程池——把 epoch 耦合进核心 compaction，影响其他调用方 | 只动 `epoch_engine` + `builder`（seed 参数），核心路径零改动 |

结论：**若放弃"独立池"要求，复用 `CompactionJob` 是更少代码的选择**（墓碑
处理与 subcompaction 状态免费）；但独立池是硬要求，而 `CompactionJob` 的
线程模型不可池化，改造它反而侵入核心路径。因此选**自管 sub-job + 专用
池**，并显式承担两项成本：每叶范围墓碑 seed、叶 job 生命周期/指标。
`Compaction`/`CompactionJob` 外壳继续只用于 Version pin、picker 注册与
清理（现状用途），不调用其 `Run()`。

**规模扩展（数千叶场景，自管方案的决定性优势）**

- epoch 的 lane 模型要求 stage 叶"1 个 handle ↔ 恰好 1 个输出 SST"，因此
  native subcompaction 的粒度被迫 = 叶粒度；而 `SetSubcompactionBoundaries`
  是 custom boundaries：RocksDB 会跳过自身的 subcompaction 规划与节流
  （`compaction_job.cc:266` 仅在 `!custom_boundaries_` 时规划，
  `GenSubcompactionBoundaries` 不执行），`CompactionJob::Run()` 随后
  **无条件为每个 subcompaction 起一条裸 `port::Thread`**（:668-688）。
  数千叶 = 每 task 数千线程 → 线程爆炸、栈内存、调度抖动、join 延迟，且
  没有池/优先级/背压可约束。
- 也不能把多个叶合并进一个 native subcompaction：native 的每个
  subcompaction 只产出一条输出流（仅按 size split），不做按叶路由，合并
  会破坏 1:1 lane 与 FIFO 槽算术。
- 自管 sub-job 的并发度 = 专用池大小（默认 8），与叶数无关：数千叶只是数千
  个小的队列项 + 原子完成计数，无线程爆炸；drain/背压/优先级照常接入。
- 自管方案随叶数增长的成本与对策：
  1. **输入打开次数** O(输入文件数 × 叶数)：按 `FileMetaData` 的
     smallest/largest 跳过与叶 range 不相交的文件（ordered-prefix 下深层的
     stage 文件天然只与其子树叶相交，只有 L0/根文件覆盖全部叶）；
  2. **叶分组参数**：当叶数 ≫ 池大小时，可让一个 job 处理一组相邻叶，组内
     共享一次输入扫描、单线程内联分发到组内各 builder（仍零拷贝）。该参数
     从"1 叶/job"（最大并行）到"全部叶/job"（即现状 single-pass，最少打开）
     连续可调，是路由规模与打开次数的调节旋钮；
  3. **范围墓碑 seed 按 range 相交筛选**（不是全量广播），成本与墓碑数而非
     叶数乘积增长；
  4. **公平性**：数千 job 下需按 task 轮转或按组调度，避免单 task 独占池。
- 结论：**叶数上千时 native subcompaction 不可行（线程数=叶数），自管
  sub-job 是唯一可扩展形态**；这也是选它的首要理由，控制面（池/记账/优先级）
  只是附加收益。

**执行模型（ordered-prefix）**

1. task 在 `PreparePhysicalTask` 之后不再交给单个 worker 整体执行，而是按
   最终叶（`task->ordered_leaves`，含 stage 与 bottom 的 `KeyRange`）展开为
   互相独立的叶 job，提交到专用池；叶之间无依赖、无 barrier、无 DFS、无
   优先级反转。
2. 每个叶 job：
   - `ReadOptions.iterate_lower_bound/iterate_upper_bound` = 该叶
     `StageRange`/`BottomRange`；
   - 复用 `MakeInputIterator(ro, task->compaction.get(), &seed_agg, ...)`
     建立该叶自己的合并 iterator（与 single-pass 同一 API，
     `epoch_engine.cc:4212`）；
   - 调 `BuildTableMulti`（单 lane）→ 内部 `CompactionIterator` 逐条把
     `key()/value()` 直接交给 `TableBuilder`：**零拷贝**；
   - 写该叶预留的 lane（`single_pass_lane_roots/rollover`，
     `epoch_engine.cc:4144-4160`）：stage 叶恰好 1 个文件，bottom 叶按
     `target_file_size_base` roll。
3. 输出收集与安装完全复用现状：`single_pass_metas/properties/side_blocks`
   → 按叶映射与跨叶边界校验（`epoch_engine.cc:4294-4345`）→ `done_jobs_`
   → `InstallerLoop`。install 事务、reservation、backpressure、drain 语义
   不变。

**专用线程池（新增）**

- 新增独立的 `epoch_compaction` 线程池：不复用 RocksDB 后台池，也不与
  coordinator/installer 混用；默认 **8** 个 worker。大小由
  `epoch_compaction_workers` 参数化（0 = 默认 8），即 scanner/builder 的
  并发上限；不写死任何叶数/输入文件数/路由数。
- 生命周期由 `EpochEngine` 拥有：先停 coordinator 发射，再排空在飞叶 job，
  最后停 installer；teardown 时未启动的叶 job 直接丢弃（与 `done_jobs_`
  leftover 同路径）。
- 背压与计量：`jobs_in_flight_`、`pending_installs_`、`worker_utilization_ns`
  改为按叶 job 计数（task 完成 = 其全部叶 job 完成）；`WaitForCompactionDrain`
  的 idle 条件把叶 job 队列与在飞计数纳入；新增叶 job 并行度、open/seek、
  dispatch/build 耗时指标。
- 范围墓碑收集放在 **coordinator 入队之前**（不是第一个叶 job 惰性执行）：
  收集是一次性的元数据扫描，若留在 worker 侧，同一 task 的其余 worker 会在
  `std::call_once` 上阻塞一个扫描时长（池越大浪费越多）；移到 coordinator 后
  worker 永不等待，收集失败也在任何叶执行前放弃该 task。同步驱动路径
  （`RunOneCompaction`/`TEST_StressExecuteTask`）仍是单线程，经同一
  `call_once` 惰性收集，语义不变。

**零拷贝与代价**

- **数据字节**：ordered-prefix 下叶 range 互不相交，每个输入文件的每个字节
  只被读一次（stage 文件只与其子树叶相交）；无记录拷贝、无 run 缓冲。
- **打开/seek 不是成本（实测）**：`run_ms` 的相位拆分显示，叶 job 的
  `MakeInputIterator` 构造（iter）全库累计 8-15ms、首次 seek 25-30ms、
  墓碑 seed 2ms——合计不到 `run_ms` 的 0.2%。表打开走 table cache、seek
  的值域互不重叠，重复打开的开销可以忽略；以 open 计数纳入观测即可。
- **`run_ms` 的真实构成（实测，canonical，G=1）**：loop（逐记录
  CompactionIterator + selector + builder Add + UpdateBoundaries）约 80%，
  finish（每输出文件 Finish + Sync + Close）约 19%，seek/iter 合计 <0.2%。
  单 worker 下逐记录 loop ≈ **0.73µs**；8 worker 并发时升到 **1.1-1.3µs**
  （`cache_size=0` 下多流交错读同一文件破坏 readahead + 共享资源竞争），
  这是 `run_ms` 高于整 task 的主要来源，属并发度本身的开销而非重复读。
- **单叶 selector 快路径**：group=1 的 job 已知唯一叶，in-span 记录直接
  返回 lane 0，省掉逐记录 `AssignStableRoute + TreeLeafForRoute + map` 查找
  （低竞争下逐记录从 ~1.0µs 降到 ~0.73µs）；并发高时被 I/O 竞争掩盖。
- **块级边界重复**：`fill_cache=false` 下跨叶边界的块可能被相邻两叶各读
  一次，属块粒度的少量重复，不是读放大；数据字节总量仍为 1×。
- **内存**：仅每叶 iterator/块引用与 builder 状态，O(叶数 × 块大小)，远小于
  run-buffer 方案。
- **hash 路由**：无 range，每叶会全量重扫（字节 ×叶数），因此 hash 模式回退
  现有 single-pass 流式执行；`epoch_parallel_max_buffered_bytes` 仅约束回退
  路径与在飞叶 job 数。

**范围墓碑（正确性关键）**

- task 级先收集一次全部输入的 range tombstone（`MakeInputIterator` 的
  `range_del_agg` 参数已具备该能力；墓碑稀疏、开销小），为每个叶的
  `CompactionRangeDelAggregator` seed 该集合；收集在 **coordinator 入队前**
  完成，worker 不在 `call_once` 上互等（见"专用线程池"）。
- 效果：每叶都能丢弃被墓碑覆盖的点键；**写出仍只发生在 start key 所属叶**
  （该叶的流内本就含该墓碑，`CompactionIterator` 正常处理），存储位置与
  single-pass 的 lane 路由逐字节一致，无需广播/抑制标志。
- `BuildTableMulti` 增加"传入已 seed 的 aggregator / 墓碑列表"可选参数。

**语义复用清单**：`MergingIterator`（每叶一条）、`CompactionIterator`
（seqno 丢弃 / 快照可见性 / tombstone / 单删契约）、
`CompactionRangeDelAggregator`、`BuildTableMulti`（per-lane side block /
rollover / paranoid 校验）、输出映射与安装事务——全部沿用，不新增压缩语义。

**代码落点（2026-09-15 实现）**

- `include/rocksdb/epoch_slab_options.h`：`epoch_compaction_workers` = 专用池
  大小（0 → 默认 8，硬上限 64）；新增 `epoch_compaction_leaf_group`（默认 1，
  0/1 = 每叶一 job；N = 每 N 个相邻叶一个 job，即规模旋钮）。
- `db/epoch/epoch_engine.{h,cc}`：专用池创建/停止；task→叶 job 展开
  （`EnqueueLeafJobsLocked`）；叶 job 执行体（`RunLeafJob`/`RunLeafGroupBuild`/
  `RunWholeTaskBuild`）；完成计数与 tail 抽取（`FinalizeTaskRun`，从
  `RunPhysicalTaskOnWorker` 尾部重构，同步驱动 `RunPhysicalTaskOnWorker` 内联
  跑叶 job）；`EnsureTaskRangeDels`（call_once 收集）；背压
  （`tasks_in_flight_ + pending_installs_`）/drain/指标接入；叶 job open 计数用
  `SstOverlapsLeafSpan` 按 `FileMetaData` smallest/largest 跳过不相交文件。
- `db/builder.{h,cc}`：`BuildTableMulti` 的 lane selector 增加
  `is_range_del` 与 `kBuildTableDropLane` 返回（span 外 range-del sentinel 丢弃、
  由 owner 叶写出）；新增 `seeded_range_del_agg` 参数（传入已 seed 的
  aggregator，其余零改动）。
- 不改：`CompactionJob` native subcompaction 路径、install/reservation/发布
  协议。

**实现中发现并处理的三个非显然点**

1. **必须 `ClippingIterator`**：`ReadOptions.iterate_lower_bound/upper_bound`
   只被 `CompactionMergingIterator` 当作"文件可跳过"提示，不强制裁剪输出；
   不包 `ClippingIterator`（内部 key 界 `kMaxSequenceNumber`/
   `kValueTypeForSeek`）会报 `lane selector out of range`。
2. **`BuildTableMulti` 的 metas/properties/side_blocks 必须预分配到 lane 数**
   （即使单 lane job 只填自己那段），否则报 `invalid multi-table build
   arguments`；`PreparePhysicalTask` 已统一预分配。
3. **范围墓碑 seed 是防御性代码**：`TombstoneSsts` 从不进入 compaction 输入
   （不在分区表的 `CollectInputs` 里），故"跨叶墓碑"在生产不可达；seed/丢弃
   逻辑按正确性实现并用集成用例覆盖，不依赖它生效。

**验收（2026-09-15，实际结果）**

- 门禁 debug/release/ASan 全绿：`epoch_new_path_test` **55/55**（原 51 + 新增
  4：`ParallelLeafJobsSplitMultiLeafScatter`、`LeafGroupJobsAmortizeOpens`、
  `HashRoutingFallsBackToSinglePass`、`DeleteRangeAcrossLeavesWithParallelCompaction`）、
  `route_handle_index_test` 17/17、`route_projection_test` 29/29。（同日 bug
  修复后为 61/17/30 + ASan 61。）
- `readseq` 计数与 leveling 一致（999,651，需先清理重开）；读 A/B 不回退
  （epoch 3.06M vs leveling 2.94-2.99M ops/s，found 2,001,961/4M 一致）。
- canonical wall ×3 = **16.66/16.54/16.37s**（浅树+批量基线 16.8-18.3s，不
  回退且略优）；RSS 940MB-1.08GB；leafjobs **peak=8**、count 192/228/196
  （44-53 scatter + 16 sink，= 4×scatter+sink，group=1 时逐叶展开成立）、
  opens 1456-1584、`run_ms` 19.4-21.5s、backpressure 55-63ms、SLOW-WRITE 0。
- 新增用例反证：`ParallelLeafJobsSplitMultiLeafScatter` 的
  `leaf_job_count == 4*scatter + sink` 与 `peak_in_flight ≥ 2` 证明并发执行体
  确已启用（非退化为整 task single-pass）。
- 验收期间发现并修复一个既有问题（非本轮引入，用旧实现复现）：宽范围跨
  route 墓碑 + 多次 compaction 后 reopen 会丢一条 route 的 range evidence。
  根因是 `EpochSideBlockRegistry::SplitRange` 的开闭区间守卫写反，无上界的
  最后一个 route 被整体跳过（详见 §7.6.2 遗留项，状态：已修复）。
  `DeleteRangeAcrossLeavesWithParallelCompaction` 的重开半程已恢复完整断言。

#### 7.5.9 自定义 route 分流器与自定义 comparator（2026-09-15 落地）

**自定义 route 分流器**：route 归属原本只有两种规则——ordered 模式取 user key 的
前 `ordered_prefix_bytes` 字节、hash 模式哈希整键。`EpochRouteRouter` 允许把
"取哪段 key 作为 route key"替换为自定义、确定性的映射。

- 接口（`include/rocksdb/epoch_route_router.h`）：
  `EpochRouteRouter{Name(), EncodeConfig(), RouteKey(user_key, out),
  ValidateComparator()}`；`EpochSlabOptions::route_router`（`shared_ptr`，默认
  null = 原前缀规则）；设置后 `ordered_prefix_bytes` 忽略。
- 契约：`RouteKey` 必须是 user key 的**前缀字节**、字节序与 user comparator 对
  前导字节的排序一致（route 边界会作为 user-key 边界参与 `SstOverlapsLeafSpan`、
  ClippingIterator、leaf 连续性检查），且必须能处理任意（含过短）key；实现需
  线程安全。本实现只做"取哪段前缀"，不做字节序变换。
- hash 模式：有 router 时 stage 哈希输入从整键改为 route key，同一路由键组共置
  且组间哈希均匀。
- 持久化与校验：router 身份（`Name()` + `EncodeConfig()`）作为 partition map 的
  尾部扩展写入 Manifest（默认前缀模式不写扩展，旧库配置字节不变、向后兼容）；
  `Decode` 解析扩展，`ValidateAgainst` / `ValidateEpochConfig` 逐字节校验——换
  router、改配置或去掉 reopen 一律 `InvalidArgument`。

**自定义 comparator**：`PathAllocator::ValidateComparator` 只保留"不支持 user
timestamp"这一硬性检查，任何自定义 comparator 均可直接使用，**与是否配置 router
无关**；配置了 router 时还会调用 `EpochRouteRouter::ValidateComparator` 钩子。
调用方自行保证 comparator 的排序与 route-key 前缀序一致。

**验收（debug/release/ASan，2026-09-15）**：

- `epoch_new_path_test` 新增 2 个通用用例：
  `RouteRouterIdentityIsPersistedAndValidated`（自定义 router：同名同配置可重开，
  改名/改配置/去掉均失败）、`CustomComparatorWithoutRouterSupported`（默认前缀
  路由 + 自定义 comparator 端到端 + reopen）；全套 **66/66**。
- 内建专用路由器与其用例、基于路由的范围操作优化见
  `docs/epoch_gaussdb_route_design.md`。

### 7.6 迁移计划与验证

#### 7.6.1 阶段

| 阶段 | 内容 | 风险 | 验收 | 状态（2026-09-14） |
| --- | --- | --- | --- | --- |
| W1 空间布局 | 扁平 chunk + slab + 内嵌引用计数 + 小表整 clone + POD delta + claims 区间（接口不变） | 低（局部重构） | 现有门禁全绿；fill-only ops/s 不回退；malloc 占比下降 | **W1a 已落地**：`Cuckoo32Core` 单扁平整表 + 整表 COW（分配 ~2.5k/路由·delta → 1，fill 706-780k vs leveling 425-460k，I2 已修订）；W1b（chunk/slab 细化压 RSS、collector/registry/claims）待做 |
| W2 发布协议 | RouteState 挂 Version；删除 gate/`commit_in_progress_`/read views/`EpochSnapshot::Clone`；读者持 `shared_ptr` | 中（可见性/生命周期） | 并发正确性门禁；无 SLOW-WRITE；写 ≥ leveling | 部分：`session 无 gate`（`commit_in_progress_` 只剩注释），RouteState 已是 `shared_ptr<const>`；`EpochSnapshot::Clone`/`RefreshReadViews`/`read_views_` 仍在（`epoch_partition_index.cc:272,407`）——删除需专门并发验证窗口，未在本轮动 |
| W3 delta 内联 | flush 输出 pass、scatter merge pass、sink delete 全部内联；删除第二遍遍历与对象补丁；删除 pinned-generation 失效判定与批内 head-of-line abort | 中（语义等价性） | per-key 遍历计数=1；**flush build/commit → 1.0、stale abort → 0、flush.write.bytes ≈ payload（§7.5.7）** | **flush 侧已落地**：`rebase_generation` 分离（W3-flush，build/commit=1.0、abort=0、WA 1.07×）+ F1 去重跳过 + F2 批量 install（§7.5.2）；sink 侧已用密封 5B side block 证据（无数据块重读），逐 identity 探测删除保留 |
| W4 后台机器 | capacity/eviction/grow-shrink/recovery/repair 版本化批量化 | 中（token/版本生命周期） | rebuild 耗时、recovery 打开时间、eviction 延迟达标 | **并行化与安装解耦已落地**：worker 数修复（1→8）、drain 规划空转修复、install 独立线程、浅树 scatter + 窗口批量（§7.5.3/§7.5.6）；**物理执行已按 §7.5.8 落地**（每叶零拷贝 iterator + 专用 `epoch_compaction` 池默认 8，2026-09-15 验收通过）；recovery/eviction/grow 的批量化未在本轮动 |

每阶段详细改造点见 §7.5；W1/W2 可先用现有门禁与 A/B 验证，W3/W4 需要新增不变量断言。

**W4 本轮已落地的小项**：`WaitForCompactionDrain` 原先每轮空转都重算
`BuildCompactionTree`/`PickSink`（perf：树 7.4% + SstRef 拷贝 4.7%），现改为
"先查 `coordinator_idle()`，非空闲 1ms 退避，空闲才规划"；语义不变（final
snapshot 复核仍在）。fill user CPU 再降 120-128s → 101-110s。

#### 7.6.2 验证协议

- 每项：门禁（debug+release 三个 suite）→ fill-only ×3 记录 ops/s、SLOW-WRITE 次数/
  最大停顿、flush/install/backpressure、worker busy%、max RSS、perf stat
  （cycles/insns/dTLB）→ canonical fill+wait ×3 → 读侧同窗口 A/B 确认不回退。
- 不变量断言：I1 每条路径 per-key 遍历恰好一次；I2 未触 route 零复制、单次提交
  分配 O(触达 route 数)（W1a 整表 COW；原"clone 次数 == 触达 chunk 数"随 I2 修订）；
  I3 delta 为 POD；I4 旧状态在发布后仍可无锁读；I5 全路径无 gate/等待点；I6 无
  per-key 分配（分配计数断言）。
- 总约束：无 per-key 额外内存、不加大缓冲/memtable、总维护代价只降不升；写路径吞吐
  与 leveling 同一水平；正确性有保障。

**W1a/W3/W4 + 浅树 scatter 验收记录（2026-09-14，同机 `/tmp/opencode` NVMe
ext4，8M keys × 24B value，参数见 §7.1）**

门禁（release + debug + ASan）：`route_handle_index_test` 29、`route_projection_test`
17、`epoch_new_path_test` 51 全通过（最终二进制，三套构建；ASan 51/51 且 0 error）。
已知 flake 已修复（见下），不再需要过滤复跑。

| 指标 | leveling（对照） | epoch 修复前（本轮起点） | epoch 最终 |
| --- | --- | --- | --- |
| fill-only ops/s ×3 | 460k/432k/425k | 343k/353k/387k | **780k/722k/714k**（median 722k，1.67×） |
| fill-only wall | 17.7-19.0s | — | **10.6-11.6s** |
| fill user CPU | 89-102s | 169s | **104-106s** |
| canonical fill+wait ops/s ×3 | 452k/435k/447k | 275k（Phase1） | **755k/729k/747k** |
| **canonical wall ×3** | 22.9-23.6s | 36.8s | **16.8/17.2/18.3s（median 17.2s，快 1.3×）** |
| drain（fill 结束→walldone） | ~4.2s | ~20s | **6.5-7.7s** |
| flush.write.bytes | 848MB | 1.75GB | **890MB（1.07× payload 832MB）** |
| flush build/commit、stale abort | — | 1.79-1.93、85/102 | **1.0、0**（flush_build=count） |
| scatter/sink job | — | — | **35-36 scatter + 16 sink；in 1.77-1.82GB / out 1.11-1.14GB** |
| `run_ms`（worker 串行等价时长） | — | ~28s | **13.9-14.6s** |
| install 累计（canonical） | — | 12.5-13.5s | **4.0-5.7s**（apply 1.0-1.3s + logapply 0.6s） |
| SLOW-WRITE（>0.5s） | 0 | 多笔 0.5-1.2s | **0**（×3） |
| worker busy | — | — | 35-36 job/8 线程，峰值并发 8（浅树前恒为 1） |
| max RSS | 53-62MB | 665-687MB | 974-1057MB（扁平世代镜像，I2 已修订；见下 RSS 实验） |
| 读 A/B（各引擎各库，交错 ×3） | 3.29M/3.01M/3.26M（median 3.26M） | — | **3.02M/3.03M/2.81M（median 3.02M）** |
| 读 A/B（同一份 epoch 数据，交错 ×2） | 3.07M/3.07M | — | **3.15M/2.81M**（中位持平，差 ~3% 属噪声） |

结论：

- **端到端 canonical epoch 已快于 leveling**：wall 16.8-18.3s vs 22.9-23.6s
  （约 1.3×）。fill 段 1.67× 中约一半来自"leveling 把 L0→L1 归并内联在 fill 里、
  epoch 推到 drain"的口径差；即便如此，把 drain 加总后 epoch 仍领先，说明核心
  路径（flush 写放大 1.07×、scatter 批量、install 批量化与安装线程解耦）确有收益。
  此前 31-33s 的 drain 独占问题根因是窗口级联融合导致 job 并发恒为 1（§7.5.3），
  浅树 + 窗口批量后消除。
- **工作量不缺失**：8M 写为 ~1M 键 × 8 版本；`readseq` 全库计数 epoch/leveling
  **完全一致（999,651）**，`readrandom` 全 found；总写入 epoch 约 2.9GB（flush
  890MB + scatter/sink out 1.1GB）vs leveling 约 3.1GB（flush 848MB + compaction
  2247MB）——epoch 写得更少且更快。
- 达标项：端到端 wall、flush 写放大、SLOW-WRITE 0、install 批量化与安装解耦、
  读 A/B 不回退。遗留：RSS（974MB-1.06GB，W1b 待细化）、W2 读路径瘦身、
  sink 内联删除、recovery/eviction 批量化。

**§7.5.8 并行叶执行验收记录（2026-09-15，同机同参数）**

门禁（release + debug + ASan）：`epoch_new_path_test` **55/55**（+4 新用例）、
`route_handle_index_test` 17/17、`route_projection_test` 29/29，三套构建全绿，
ASan 0 error。

| 指标 | 浅树+批量基线（§7.5.8 前） | 并行叶执行（本轮） |
| --- | --- | --- |
| **canonical wall ×3** | 16.8/17.2/18.3s | **16.73/16.46/16.17s**（最终；略优） |
| 叶 job 计数 | —（整 task 1 job） | **192/228/196**（= 4×scatter + sink，group=1 逐叶展开） |
| 叶 job 峰值并发 | — | **8**（= 池大小） |
| 输入打开次数（叶 job open） | — | **1456-1584** |
| `run_ms`（worker 累计） | 13.9-14.6s | **19.4-21.5s**（80% 逐记录 loop + 19% 文件 finish；打开/seek <0.2%，见零拷贝与代价） |
| backpressure | — | **55-63ms** |
| SLOW-WRITE（>0.5s） | 0 | **0**（×3） |
| max RSS | 974MB-1057MB | **940MB-1.08GB** |
| `readseq` | 999,651 | **999,651**（一致，需清理重开） |
| 读 A/B（readrandom） | 2.94-2.99M | **3.06M**（found 2,001,961/4M 一致） |

结论：叶级并行在 wall 上不劣于整 task single-pass（略优），并行度确为池大小
8。`run_ms` 上升不是重复打开（打开/seek <0.2%），而是：(1) 逐记录 loop 在
8 worker 并发下由 ~0.73µs 膨胀到 ~1.1-1.3µs（无 block cache 时多流交错读同一
文件破坏 readahead + 共享资源竞争）；(2) G=1 运行实际做了更多工作——scatter
任务 52-56 个 vs 35-41 个，记录 +13%、输出字节 +10%：叶级并行让 task 更快
完成/安装，planner 因而拆出更多更小的合并，属执行粒度→安装时序→规划序列的
反馈效应（planner 策略，非执行器开销）。两者都被 8 路并行抵消后 wall 仍优。
规模旋钮 `epoch_compaction_leaf_group` 与 open/相位计数已就位，后续叶数增长
或想压 CPU 时可据此调节（§7.5.8 规模扩展）。

**墓碑收集移到 coordinator + 单叶 selector 快路径后最终复测**：canonical
wall ×3 = **16.73/16.46/16.17s**（同噪声带，无回退），RSS 978MB-1.05GB，
leafjobs peak=8、count 184-216、opens 1456-1536、`run_ms` 18.8-20.0s；
相位拆分：seed 1.2-1.5ms、iter 8-9ms、seek 25-28ms、loop 15.5-16.4s、
finish 3.2-3.6s（逐记录 loop 与文件 finish 是全部成本，打开/seek 合计
<0.2%）。门禁三套复跑全绿（release/debug 55/17/29 + ASan 55，0 error）。
worker 不再在 `call_once` 上互等；单叶 job 不再逐记录做路由/树查找。
随后（同日）两个既有 bug 修复 + 回归用例落地，门禁复跑为
**release/debug 61/17/30 + ASan 61，0 error**（见遗留项）。

**遗留项与理由（2026-09-14）**：

- **W2 读路径瘦身**（删除 `RefreshReadViews`/`EpochSnapshot::Clone` 发布协议）：
  收益在读路径与 RSS 生命周期，当前读已与 leveling 持平/略优，而该重构会改动
  "不可变发布 + 读视图"核心协议，风险与收益不匹配；保留为后续可选项。
- **W3 sink 内联删除**：sink 当前只有 16 个 job/1.9s（浅树后占比 <5%），
  内联 retire 的复杂度换不回可测收益，暂缓。
- **W4 recovery/eviction/grow-shrink 批量化**：不在 canonical 热路径上，
  需单独基准（重启/淘汰延迟）验收，本轮未动。
- **宽范围跨 route 墓碑 + 多次 compaction 后 reopen 丢 range evidence
  （既有问题，2026-09-15 发现并修复）**：`DeleteRange([0x00,0xff))` 覆盖全部
  4 个 route、随后 10 次 flush/compaction 的场景，重开后其中一条 route 的
  点键绕过墓碑被读出；用 `git stash` 在 HEAD（6dcb186）复现，确认与 §7.5.8
  叶执行无关。根因：`EpochSideBlockRegistry::SplitRange` 的两个守卫写反
  （`before` 误用 `has_largest`、`after` 误用 `has_smallest`），无上界的最后
  一个 route（`has_largest=false`、`largest_exclusive` 为空）被 `begin >= ""`
  判为 after 而整体跳过，墓碑 side block 缺该 route 的 range section，reopen
  后该 route 无 range evidence。修复：交换守卫；另加 recovery 加固
  `audit_tombstone_range_sections`（side block 可解码但被覆盖 route 缺
  `kRouteSideRangeFragment` 时记入 range_gap 走 native 回退）。回归：
  `route_projection_test` 新增 `RouteRangeSplitTest.OpenEndedLastRouteIsNeverSkipped`，
  `epoch_new_path_test` 新增 6 例（`WideCrossRouteTombstoneSurvivesCompactionAndReopen`、
  `TombstoneCoveringOpenEndedLastRouteSurvivesReopen`、
  `TombstoneCoveringOpenLowerFirstRouteSurvivesReopen`、
  `MultipleRangeTombstonesAcrossRoutesSurviveReopen`、`SingleRouteTombstoneSurvivesReopen`、
  `RangeTombstoneIdempotentAcrossRepeatedReopen`），并恢复
  `DeleteRangeAcrossLeavesWithParallelCompaction` 的重开断言。
- **`RecoveredFullStageWindowSchedulesScatter` 间歇崩溃（既有问题，
  2026-09-15 发现并修复）**：debug 下单测约 1/40 段错误（单进程
  `--gtest_repeat` 下约 1/300），栈在 reopen 的
  `DB::Open → DeleteObsoleteFiles → VersionSet::GetObsoleteFiles`，读到的
  `ObsoleteFileInfo` 元素已损坏（`metadata=nullptr`，或 shared_ptr 控制块被
  路径字符串内容覆盖）；`git stash` 在 HEAD（6dcb186）同频率复现，确认与
  §7.5.8 无关。根因：epoch task 销毁（installer/协调器/teardown 线程）在
  DB mutex 之外释放 `Compaction`，其析构经 `Version::Unref` 触发
  `Version::~Version` 向 `VersionSet::obsolete_files_` 追加，而主线程此时正
  持锁在 `GetObsoleteFiles` 中遍历同一 vector；并发 push 触发 reallocation，
  遍历落到已释放内存（读到 moved-from 元素或字符串覆盖的 shared_ptr）。
  修复：`EpochEngine::FinishTask`（task 销毁唯一漏斗）在 `db_->mutex_` 下
  `reset()` task 的 `Compaction`，与所有 `obsolete_files_` 变更同锁（也一并
  覆盖 `~Compaction` 里的 CFD 引用释放）。该用例保留为回归复现器：修复前
  gdb `--gtest_repeat=300` 两次均在首轮崩溃，修复后 3000 次重复 + release/
  debug/ASan 全套门禁零崩溃。

**RSS 实验（2026-09-14，W1b 决策依据）**：RSS 高的主因是 glibc 对 3MB 世代
vector 的分配器缓存（`EndMutation` 把旧 buffer 还给 allocator，但不归还内核），
不是泄漏。用环境变量强制归还验证：

| 配置 | wall | max RSS | install 累计 |
| --- | --- | --- | --- |
| 默认 | 17.2s | ~1.0GB | 4.0-5.7s |
| `MALLOC_MMAP_THRESHOLD_=MALLOC_TRIM_THRESHOLD_=128KB` | 24.7s | 398MB | 11.2s |
| 仅 `MALLOC_TRIM_THRESHOLD_=128KB` | 25.2s | 457MB | 11.1s |

强制归还用一次 1.4× wall 换 60% RSS，**与"wall 优先"的验收口径冲突，故不作为
默认**；两条路都保留在 W1b（chunk/slab + 引用计数，或 install 侧延迟归还），
当前默认维持扁平 COW。

**已修复：`epoch_new_path_test` 间歇性崩溃/heap 破坏（pre-existing，ASan 定位）**

现象：全量跑时间歇失败/崩溃（wrong value、`test.cc:144` NotFound、SIGABRT/SIGSEGV
于测试自身 `std::map` 迭代）。用 `git stash` 在 HEAD（41036cd）重建验证：
**HEAD 全量跑 6 次崩溃 4 次**（崩溃点 `GrowNewGeometry…`/`RandomOperation…`/
`FlushedKeys…`），确认与 W1a/W3/W4 改动无因果。

根因（ASan `heap-use-after-free`）：`SampledAddBatch`（`epoch_engine.cc:105-136`）
是 thread_local 采样批，Slot 里保存引擎内 `std::atomic<uint64_t>*` 原始指针。
引擎析构（`DBImpl::~DBImpl` delete `EpochEngine`）后，同一线程的下一个 `Add`/`GetMetrics`
若槽位指针不匹配会先 `Flush(old_slot)`，或 `GetMetrics()` 直接全量 `Flush()` —— 都会
向已释放引擎的计数器写入（测试里 `GetMetrics` 栈：
`epoch_engine.cc:2824 → SampledAddBatch::Flush:130`）。写入落在已 free 的 2256B 区块，
破坏堆元数据，最终在别处以 `MemTable::~MemTable`/测试 `std::map` 崩溃暴露。

修复：新增 `SampledCounter`（`epoch_engine.h`，`shared_ptr<atomic>` 存储），12 个
Get 采样计数器改用它；`SampledAddBatch::Slot` 在切槽时**连同 keepalive 引用一起
接管**，`Flush` 永远只写仍有共享所有权的对象。线程跨引擎存活时，pending 计数写入
"孤儿但存活"的旧计数器并被丢弃——有界（每线程 ≤32 槽），不 UAF、不泄漏、不影响
计数语义。热路径不变：`SampledAdd` 仍只做一次 countdown + 原始指针比较，分配只在
引擎构造（12 次）与槽位切换时发生。

验证：
- ASan 全量 **5/5 通过、0 error**（修复前 ASan 首轮即精确报出 UAF 栈）；
- debug 全量 **5/5**、release 全量 **5/5**（修复前 HEAD 为 4/6 崩溃）；
- 性能不回退：fill 762k/707k/798k ops/s（中位 ~762k），user CPU 100-111s，
  `flush_build=flush_count`（251-257）、abort=0、SLOW-WRITE=0、RSS 850-1041MB；
- 读 A/B：epoch 3.09M/3.05M vs leveling 2.90M/2.97M ops/s，不回退。

**已修复：epoch 引擎自建 `VersionEdit` 未携带 column family id（门禁验证发现）**

引擎此前只托管 default CF（id 0，可省略），Manifest 记录回放时按 id 0 归属；一旦
托管非 default CF（GaussDB `index` CF，id 1），compaction install 与 route capacity
记录会被归到 default CF，重开报
`VersionBuilder: Cannot delete table file ... not in the LSM tree`。修复：
`FinalizeRecovery`、`CompactionInstall`、route capacity edit 显式
`SetColumnFamily(cfd_->GetID())`；回归用例 `GaussdbGateIndexCfCompactsAndReopens`
（移除修复行即复现）。门禁 release/debug/ASan **71/71** 全绿，详见
`docs/epoch_gaussdb_route_design.md` §8.6。

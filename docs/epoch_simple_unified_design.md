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

## 7. 写路径性能排查与优化方案（2026-09-14）

背景：8M `fillrandom`（8 线程、4MB write buffer / target file、statistics=1、
disable_wal、无 waitforcompaction）下 epoch 只有 leveling 的 ~59%。本章只做测量与
方案，不含代码改动。

### 7.1 测量

| 引擎 | ops/s | wall | SLOW-WRITE | flush.write.bytes | fill-only DB |
| --- | --- | --- | --- | --- | --- |
| epoch | 256,085 | 31.24 s | 多笔 0.52-1.18 s | 1.75 GB | 4.32 GB / 835 SST |
| leveling | 433,799 | 18.44 s | 0 | 0.85 GB | 0.17 GB / 43 SST |

（epoch canonical fill+wait 为 274,965 ops/s。fill-only DB 大小含未 drain 的文件，
只作参考。）

epoch 单跑（`max_write_buffer_number` 扫描，其余参数相同）：

| wbn | 8 | 16 | 32 | 64 | 8（16MB buffer） |
| --- | --- | --- | --- | --- | --- |
| ops/s | 256,085 | 288,655 | 375,605 | 401,454 | 394,130 |

⇒ 缓冲扫描只是**诊断手段**：它证明瓶颈在 epoch 的 flush 完成路径延迟，而不是缓冲容量。
注意这一轮 leveling 用的是 db_bench 默认 `max_write_buffer_number=2`（epoch 分支强制
抬到 8）：**leveling 用 2 个 4MB 缓冲零停顿（434k），epoch 用 8 个仍大量停顿（256k）**。
因此任何方案都不得靠加大缓冲/memtable/imm 上限来掩盖，必须修完成路径的实现。

perf（同一完整 workload，单次；epoch 31.2 s / 207 CPU-s，leveling 18.4 s / 95 CPU-s）：

| 组成 | epoch | leveling |
| --- | --- | --- |
| 前台 WriteImpl（含 AwaitState） | 48.5%（其中 AwaitState 28.9% ≈ 60 CPU-s） | 65.7%（AwaitState 34.2%） |
| flush 线程 | FlushJob::Run 7.9%；TryInstall/FinalizeFlushBatch 7.7%；ApplyOneFlushDelta 7.5%；BuildAndStage 5.4% | flush 约 10% |
| 后台 worker/compaction | RunPhysicalTaskOnWorker 18.0% | CompactionJob 20.4% |
| malloc/free + operator new | 约 10-12%（COW/分配 churn） | 约 1-2% |

单 flush 的 flush 线程 CPU：epoch ≈ 230 ms vs leveling ≈ 97 ms（~2.4x）。

按 self/子树样本折算的 flush 关键路径归属（1% ≈ 2.07 CPU-s）：

| 归属 | epoch | 折算 | leveling 对应 |
| --- | --- | --- | --- |
| `ApplyOneFlushDeltaLocked` 子树 | 7.50% | 15.5 CPU-s ≈ **1.9 µs/key** | `TryInstallMemtableFlushResults` 0.04%（≈ 0） |
| ├ `DeltaRouteProjectionBuilder::Build` | 6.86% | 14.2 CPU-s | — |
| ├ `ApplyCompact` | 5.30% | 11.0 CPU-s | — |
| └ `StoreSlot`（含分配/拷贝） | 4.15% | 8.6 CPU-s ≈ 1.1 µs/key | — |
| 构建侧 `InternalAdd`（side collect） | 3.10% | 6.4 CPU-s ≈ 0.8 µs/key | — |
| 构建侧 `ResolvePoint`/`AssignBottom`/`FinalizeSections` | 约 1.3% | 约 2.7 CPU-s | — |
| 分配器（`operator new`+`_int_malloc`+`_int_free`） | 约 12% | 约 25 CPU-s | 约 1% |

而一次批量化的 Cuckoo 更新理论成本是"1-2 次随机读 + 一条 64B 写"（几十 ns/key）。
当前 ~1.9 µs/key（约 20-40x）说明**套件实现本身偏重**，不只是"索引维护天然贵"。

epoch 日志（fill-only）：`jobs scatter=61/29,401 ms sink=2/2,629 ms`、
`install=63/4,183 ms`（其中 sink per-key apply 1,123 ms、LogAndApply 380 ms）、
`backpressure_ms=1,922`。worker 任务总时长 ≈ 整段 wall ⇒ 8 worker 池平均只有约
1-3 个真正在跑（协调器/安装/资源预订形成气泡）。

写放大异常（待专项确认）：`rocksdb.flush.write.bytes` epoch 1.75 GB vs leveling
0.85 GB；1 线程 1M 复现 224 MB vs 100 MB；fill-only DB 里 scatter 输出出现多轮
字节数完全相同的 4 文件链（重复重写同一批数据）。

### 7.2 根因（按影响排序）

1. **flush 完成路径的实现延迟 + 与 compaction install 串行 ⇒ writer 停顿（直接原因，
   约 40% 吞吐；与缓冲容量无关）**。leveling 用 wbn=2 零停顿，epoch 用 wbn=8 仍停顿：
   `FinalizeFlushBatchLocked` 在 commit 线程上对每个 key 做 route projection apply
   （去重、签名、桶查找、192B chunk COW 拷贝/relocation）、locator/ref table 扩容
   拷贝、`SetRouteState`/`RefreshReadViews`；且被 `commit_in_progress_` 与 epoch
   writer gate 串行化（一次只提交一个 flush）；同一把 gate 还被 scatter/sink install
   占用（canonical 里单次 sink per-key retire 约 0.5 s、`LogAndApply` 0.38 s），flush
   commit 经常排队数百 ms，imm 很快触到 stop token。flush 构建同样每 key 做第二次
   route 计算、sketch 指纹、side collect（含整 key 拷贝）、排序、全局 registry
   mutex 下认领 handle、5B 编码 + CRC32，随后还要 decode 回事实表。修复点在
   §7.5.1/§7.5.3，不是缓冲。
2. **后台 install 与 flush 抢同一把 writer gate，协调器单线程安装（放大停顿）**。
   `InstallTaskBatch`（sink 的 per-key retire/remap + `LogAndApply`）持 gate；
   `DriveCoordinator` 先把 done 作业逐个装完再规划新作业，安装期间 worker 空闲。
3. **索引套件实现偏重（核心质疑成立：必要成本轻、当前实现重）**。理论成本是
   几十 ns/key，实测 flush commit ~1.9 µs/key + 构建侧 side collect ~0.8 µs/key，
   主要来自：
   - **两次 per-key 去重**：`Build` 先 `unordered_set` 去重，`ApplyCompact` 又做
     `unordered_map` 去重（一次哈希 + 节点分配 ×2）；
   - **per-key chunk COW**：`StoreSlot` 首次触到 bucket 就 clone 整个 192B chunk +
     `make_shared`；route 内平均 ~2 key/bucket，等于每 key 一次 192B 拷贝 + 一次分配；
   - **per-key 整 key 拷贝**：`RouteSideBlockCollector::InternalAdd` 对 72B key 做
     `last_user_key_.assign`（超过 SSO → 每 key 一次堆分配）；
   - **每 flush 数组扩容**：`LocatorDirectory::ExtendAndRemap` /
     `HandleRefTable::ApplyBatch` 每次分配 `new_size+1` 并整体拷贝；
   - **全局 registry 锁下认领 handle**（cursor scan 1..255 + `std::set` + live
     locator probe，按 route/file 次）；5B+CRC32 编码后又 decode 一遍；每 key 两次
     route 计算。
   实测分配器开销约 12% CPU vs leveling 约 1%，与上述临时容器/字符串/COW 分配一致。
4. **写放大/空间放大**：flush.write.bytes 2.2x、重复 scatter 重写、835 文件/4.3GB
   （其中部分是 fill-only 未 drain 的文件）。需要专项定位，可能直接吃掉 flush I/O。
5. **前台 Put 本身是 vanilla**（perf 已证实），无额外开销；AwaitState 自旋是停顿的
   表现，不是原因。

### 7.3 优化方案

Phase W1（先做，目标先回到 ~400k，再冲 leveling 之上）：
1. **明确不做缓冲扩容**（用户约束，且 leveling wbn=2 零停顿已证伪"缓冲不足"）：不允许
   提高 `max_write_buffer_number`/`db_write_buffer_size`/memtable 大小来掩盖完成路径
   延迟。所有收益必须来自下面各项的实现修复。
2. **flush 两阶段提交**：A 阶段（短临界区）只安装 version edit、释放 memtable、
   发布文件可见性；B 阶段由后台 ingest 任务构建 projection/Cuckoo/locator 并发布
   读视图，pending 窗口内读侧走 side-block fallback。把 per-key 重索引从写停顿的
   关键路径上彻底移走；预计消除停顿主因，是根治点。代价：可见性窗口/快照/恢复
   一致性设计，风险中高。
3. **索引套件实现减重（目标把 ~1.9 µs/key 压到 <0.5 µs/key）**：
   - 单次去重：flush 流本就有序，按 route 分组后可一次线性去重，去掉两套
     `unordered_set/map`；
   - 按 chunk 聚合变更：一个 chunk 只 clone 一次、批量写槽位；复用 scratch，
     减少 shared_ptr 分配与 192B 拷贝次数；
   - `LocatorDirectory`/`HandleRefTable` 增量或区间更新，避免每 flush 全量
     `new+copy`；
   - 去掉 per-record 整 key `std::string` 拷贝；
   - registry handle 认领批量化/移出全局锁；
   - 不再 encode→decode 往返，直接复用 collector sections；route 只算一次。
   预计索引维护 CPU -70% 以上；与 W1.2 叠加后彻底离开写停顿关键路径。

Phase W2（flush 构建减压）：
4. route 计算只做一次（lane selector 把 route 传给 collector）；
5. `ResolvePoint` 去掉 76B `SlabLookupKeyScratch` memcpy（cfid 折进 seed 或直接
   hash internal key）；
6. `InternalAdd` 去掉 per-record 整 key `std::string` 拷贝；
7. `FinalizeSections` 的 registry mutex 分片/缩短临界区（handle 认领批量化）；
8. 去掉 encode→decode 往返，直接复用 collector sections。
预计 flush 构建 CPU -20~40%，接口改动为主，风险低-中。

Phase W3（后台与写放大）：
9. install 批量化/按 route 并行发布，规划与安装解耦，减少 gate 占用与协调气泡；
10. sink retire 就地批量化：按 (route,bucket) 排序分组、同桶一次 chunk 删除，或
    route 无更新文件残留时整表置空（O(1)），替代 per-key `RemoveCompactHandles`；
    **不得转 rebuild**（总代价更贵），仅当确有并发新文件残留时才逐项 retire；
11. **专项确认 flush.write.bytes 2.2x 的来源**（统计每个 flush 实际输出文件/字节，
    区分 IOSTATS 归属与真实重复写出），若为真实重复则修掉；
12. 检查 scatter/sink 是否反复重写同一批数据（无进展重写），必要时调整调度/合并
    策略。

### 7.5 索引套件分路径维护：过重实现与减重方案

统一基准：per-key 索引维护的目标是"1-2 次随机读 + 一条 64B 写"（几十 ns/key）；所有
per-key 堆分配、哈希容器、整 chunk 拷贝、字符串拷贝都是实现税；发布路径不得把
per-key 工作放在写停顿临界区。**不采用任何加大缓冲/memtable/imm 上限的方案。**
**评判口径是全路径总维护代价：不允许把工作挪到更重的路径来粉饰单路径。**
例如 sink 的 per-key retire 必须就地做便宜（批量/整表退休），绝不能"交给 rebuild"
（rebuild 要重读整 route 的 side block 并重建全套结构，成本远高于 retire，属于
总代价上升）。两阶段发布只改变调度、不增加总工作量，仅作为次级手段。（行号对应当
前工作树。）

#### 7.5.1 Flush（build + commit）

| # | 过重点 | 位置 | 原因 | 减重方案 | 预期 |
| --- | --- | --- | --- | --- | --- |
| F1 | 两次 per-key 去重 | `route_projection.cc:384,409-420` + `route_handle_index.cc:235` | 先 `unordered_set` 再 `unordered_map`，各一次哈希 + 节点分配 | flush 流按 internal key 有序且 route 分组稳定：一次排序/线性去重 | commit -0.3~0.5 µs/key |
| F2 | per-key 192B chunk COW + `make_shared` | `cuckoo32_core.h:234-266` | 每个首次触碰 bucket 都 clone 整个 chunk；~2 key/bucket ⇒ 几乎每 key 一份 | 按 chunk 聚合变更：一个 chunk 只 clone 一次、批量写槽位、复用 scratch | -0.5 µs/key，分配降一个量级 |
| F3 | 每 flush 全量数组 new+copy | `route_handle_locator.cc:98-133,212-241` | `ExtendAndRemap`/`ApplyBatch` 分配 `new_size+1` 并整体拷贝 | 预留容量 + 增量写；只 detach 被改的 1536B chunk | 分配器压力显著下降 |
| F4 | 每 record 整 key 拷贝 | `route_side_collector.cc:46` | 72B key `assign` 超 SSO ⇒ 每 key 一次堆分配 | Slice/复用迭代器 key；emission 关闭时根本不进 collector | build -0.3~0.8 µs/key |
| F5 | registry 全局锁 + cursor scan 认领 | `epoch_side_block_registry.cc:57,210-261` | `FinalizeSections` 全程持 `mu_`，每 route 扫 1..255 + `std::set` + live probe | 锁分片/批量认领；排序后在锁外准备 | 缩短 flush 尾段串行 |
| F6 | encode 5B+CRC32 后立即 decode | `route_side_block.cc:146`、`epoch_engine.cc:654-662` | 为拿 FileFact 又把刚编码的 block 解码 | 直接复用 collector sections；decode 只在 reopen/rebuild | -0.1~0.2 µs/key |
| F7 | 每 key 两次 route 计算 | `epoch_engine.cc:631-634` + `epoch_side_block_registry.cc:31-43` | lane selector 算过 route，ResolvePoint 又算 | 把 route 传进 collector/registry | 省一次 prefix/binary search |
| F8 | 76B scratch memcpy + splitmix | `epoch_side_block_registry.cc:31-43`、`slab_types.h:92-100` | `SlabLookupKeyScratch` 拷贝 cfid+key 再 hash | cfid 折进 XXH3 seed 或直接 hash internal key | 每 key 省一次 memcpy/mix |
| F9 | 每次 publish 全量 `RefreshReadViews` + `Clone` 构造后丢弃 | `epoch_partition_index.cc:272-281,407-434` | O(R) 刷新与"构造完整目录再覆盖" | 只刷新 touched routes；Clone 改浅构造 | 发布延迟 O(touched) |

小结：F1-F8 把 flush 的索引税从 ~2.7 µs/key 压向 <0.5 µs/key；再叠加两阶段发布，
flush 完成不再被索引维护支配。

#### 7.5.2 Compaction — Scatter

| # | 过重点 | 位置 | 原因 | 减重方案 | 预期 |
| --- | --- | --- | --- | --- | --- |
| S1 | 每 key lane selector 递归树查找 + `std::map` | `epoch_engine.cc:4147-4154,3444-3461` | route→leaf 在 task 内稳定却 per-key 重算 | 每 task 预计算 route→lane 有序区间表，per-key 一次二分 | worker CPU -5~10% |
| S2 | emission 关闭仍进 collector | `route_side_collector.cc:40-49`、`block_based_table_builder.cc:1028-1037` | 先 parse + key 拷贝再判断 emit | 关闭时完全不调用 collector | 与 S1 合计 per-key 去半 |
| S3 | sink 的 `retire_entries` 全量、无去重 | `epoch_engine.cc:4295-4334` | 每个输入点 push 一份；正确性实际由 locator retire 兜底 | 删除或 worker 内去重批量 | worker/内存双降 |
| S4 | 死代码 `handles_to_remap` + per-handle `Get` | `epoch_engine.cc:4467-4528` | sink 路径 `exits_to_bottom` 恒真，后续不可达 | 删除 | 每 sink route 省 O(256) map 节点 |
| S5 | O(F²) 元数据查找 | `epoch_engine.cc:4242-4250`、`version_edit.h:633-643` | 线性查 meta / placement | file_number→index；placement 用 map | per-file O(1) |
| S6 | `route_outputs` 每 route 重扫全部 side blocks | `epoch_engine.cc:4420-4428` | O(R·F·S) | 一次反向索引 route→outputs | 大 task 收益明显 |
| S7 | SstRef/FileFact 内部 key 字符串多次拷贝 | `epoch_engine.cc:4229-4230,4354-4355,350-368` | 值语义逐层复制 | 复用/共享字符串或 arena | 分配器压力 - |
| S8 | range fragments 最多 4 次 normalize | `route_side_collector.cc:119-126`、`route_side_block.cc:213-221,381-388`、`epoch_engine.cc:5062` | seal、encode、decode、install 各来一遍 | seal 一次规范化；decode 只 CRC；install 复用 | 有 range 的负载收益 |
| S9 | 规划期 SstRef 多份拷贝 + 每次 plan 拷贝 skip 集 | `snap.cc:522-528`、`epoch_engine.cc:3618-3628,3666-3676` | tree/inputs/bottom 各持一份 | move/共享 + 增量维护 | 规划气泡变小 |
| S10 | 重复 `SetRouteState`（sink bottom） | `epoch_engine.cc:4902-4905,4925-4927` | 同一 `next_states` 应用两次 | 合并一次 | 每 task 省一次 COW |

#### 7.5.3 Compaction — Sink

| # | 过重点 | 位置 | 原因 | 减重方案 | 预期 |
| --- | --- | --- | --- | --- | --- |
| K1 | install per-key `RemoveCompactHandles` + Cuckoo `Clone` | `epoch_engine.cc:4779-4798`、`route_handle_index.cc:424-481` | 逐身份 probe 删除，另有 `seen` `unordered_set` 与 `std::set<Handle>`；每身份一次桶 probe + 192B chunk clone | **就地批量 retire（不是 rebuild）**：(a) retire 身份按 bucket 排序分组，同一 chunk 只 detach 一次、一次线性扫描删除同桶多项（去重靠相邻比较）；(b) sink 语义覆盖整 route 的全部非 bottom 输入（`exits_to_bottom`）时，install 先 O(F) 校验该 route 无更新文件残留，若无则整表置空/复用空单例（O(1)），仅在确有残留时才走 (a)；(c) `retired_set` 改 256-bit 位图；(d) worker 侧 `retire_entries` 按 (route,bucket) 排序去重后再交 install | retire 从 1.12 s（2 sinks）→ <50 ms，且**总维护代价下降**（同桶合并后 chunk clone 次数从 ~K 降到 ~触达 chunk 数） |
| K2 | `Retire`/`ReleaseHandles` 全量拷贝 | `route_handle_locator.cc:169-211,243-262` | 受触 chunk 1536B copy；ref table `new_size+1` 全数组 copy | 原地复用缓冲；按剩余量决定重排 | retire 成本 -50%+ |
| K3 | worker `retire_entries` 无去重 + `std::map<route,vector>` | `epoch_engine.cc:4295-4334` | 与 S3 同源 | 与 S3 一起删/批量 | 见 S3 |
| K4 | 每 sink route 一次 publish + `RefreshReadViews` O(R) | `epoch_engine.cc:5302`、`epoch_partition_index.cc:407-434` | 单 route 变更全量刷新 | 只刷新 touched routes；多 task 合并发布 | O(touched) |

#### 7.5.4 Rebuild / 扩缩容 / 恢复 / repair / eviction

| # | 过重点 | 位置 | 原因 | 减重方案 | 预期 |
| --- | --- | --- | --- | --- | --- |
| R1 | 每 route rebuild 重读全部 source side blocks + 全部 tombstone SST | `epoch_engine.cc:2259-2279` | 逐 route 各自 decode；所有 tombstone 对每个 route 都解 | 按文件 decode 一次、跨 route 共享；tombstone 按 id 区间建索引 | rebuild I/O+CPU 成倍降 |
| R2 | decoded sections 两份 + `LoadRoute` 过滤复制 | `epoch_engine.cc:2018-2032`、`route_projection.cc:31-68` | 缓存完整 vector 再按 route 复制 | 引用/视图过滤，单一所有者 | 分配与峰值内存下降 |
| R3 | 两次 dedup + `std::map` handles | `route_projection.cc:169,300`、`route_handle_index.cc:235` | 与 F1 同源的实现税 | 单次排序去重，直接构造 locator/ref table | rebuild per-key -30~50% |
| R4 | `DirtyBucketBitset::MarkPair` O(k²) | `slab_trust.h:60-70` | 每次 mark 线性扫 `failed_pairs_` | 去重 map/排序合并 | 脏桶多的 route 收益 |
| R5 | grow/shrink 全量 side-block 重读重建（仅 2x 档） | `epoch_engine.cc:1965+,2597+` | 扩容不利用 resident table | 优先从 resident table 双倍容量 rehash（不读盘）；无 resident 才重建；每 pass 批量多 route | grow/shrink CPU -50%+ |
| R6 | 每次 publish 全量 `Clone` + `RefreshReadViews` | `epoch_partition_index.cc:272-281,407-434` | 单 route 变更全量发布 | 与 F9/K4 同 | O(touched) |
| R7 | recovery 每点 `NoteAdopted` 一次全局锁 | `epoch_engine.cc:5704-5713`、`epoch_side_block_registry.cc:320-325` | per-record 加锁 | 按 (file,route) 区间批量 adopt | 打开时间显著降 |
| R8 | recovery 二次属性遍历预热 | `epoch_engine.cc:5955-5961` | 已逐文件读过 properties 又 `GetPropertiesOfAllTables` | 复用第一次读取 | 打开 I/O 减半 |
| R9 | repair 不感知 epoch | `db/repair.cc` 无 epoch 代码 | placement/capacity 记录丢失，epoch open 直接失败 | 设计 repair 路径：从 side block 重建 placement/capacity、或 repair 中写入 epoch 配置 | 修复能力对齐 |
| R10 | eviction 每 victim 一次 publish | `epoch_engine.cc:2508-2550` | 逐个 victim clone/发布/SuperVersion | 批量 victim 一次发布 | 准入延迟降 |
| R11 | monitor 每 50 ms 仅处理 1 route | `epoch_engine.cc:1924-1940` | 每 tick 单 route，积压追赶慢 | 按预算批处理（可配置上限） | 追平延迟降 |

约束记录：route count（fanout^H）不可运行时改变（`epoch_engine.cc:5505`，PartitionMap
不可变、配置校验拒绝变更）；扩缩容只支持单 route 容量层级 grow/shrink。repair 与
route-count resize 需要单独设计，不属于本次实现修复范围。

### 7.6 跨路径共性改造

1. **chunk COW 聚合**：Cuckoo（192B）、locator（1536B）、RouteChunk 统一"一次 detach
   + 原地写 + 单次发布"，消除 per-key/per-change 克隆。
2. **容器替换 + scratch 复用**：per-key 路径上的 `unordered_map/set`、`std::map`、
   `std::set` 换成排序数组/平面哈希，跨 flush/task 复用 buffer。
3. **字符串零拷贝**：内部 key、collector `last_user_key_`、SstRef/FileFact 不再
   per-key 复制；Slice/共享 string/arena。
4. **发布增量化**：`Clone` 浅构造 + 只刷新 touched routes + 同批合并发布，替代每次
   全量 O(R)/O(sum partitions)。
5. **registry/claim 批量化**：`FinalizeSections` 锁分片或锁外准备；install 批量
   consume；recovery 区间 adopt。
6. **一次 decode、一次 normalize、一次反向索引**：side block 只在需要时解码一次，
   route→output/claim/range 映射建一次复用。
7. **写/空间放大专项**：确认 `flush.write.bytes` 2.2x（`db/flush_job.cc:164` 的
   IOSTATS 归属 vs 真重复写出）与 scatter 输出重复链（同尺寸文件多代）。
8. **清理死代码/坏度量**：`PeekAdoption`、`install_resolve_ns`、`task->job_run_ns`、
   `side_block_bytes`、`shrink_hint_count/shrink_failure`、未增量的 registry
   counters；补 rebuild/sink-retire 计时，便于逐项验证。

### 7.7 验证协议

- 每项：门禁（debug+release 三个 suite）→ fill-only ×3 记录 ops/s、SLOW-WRITE
  次数/最大停顿、flush/install/backpressure、worker busy%、max RSS、perf stat
  （cycles/insns/dTLB）→ canonical fill+wait ×3 → 读侧同窗口 A/B 确认不回退。
- 阶段目标：W1.2/W1.3 后 ≥ 440k（不低于 leveling）；写路径每项仍遵守"无 per-key
  额外内存、无明显 per-key 开销"约束，且不得通过加大缓冲/memtable 获取收益。

# 运行期表级备份恢复：演示与验证说明

## 1. 这次接入了什么

`gdct_simulation_bench` 现在可以在业务运行中接收一次备份请求。请求到来后才创建读事务和 Snapshot，完成选表备份，再从这份备份中独立选择恢复哪些表、哪些列族，恢复到独立空库并逐项比较；最后关闭重开恢复库，再比较一次。

例如，备份 41、42、43 三张物理表的 default 和 delta，再只恢复 42 表的 delta。验证不仅检查 42 表的数据正确，也会检查 41、43 表和整个 default 列族没有被意外导入。

启动时只有请求监听/定时线程，没有预建 Snapshot。触发器还会等待至少一次初始业务插入已经提交，并检查负载尚未结束。如果业务先结束，就记录“请求未执行”，不会在业务结束后补做并冒充运行期备份。

当前是单实例模拟接入，用于验证数据链路和上层接口约定，不是生产备份服务。每次进程运行只处理一个请求，不自动重试；备份默认关闭。

## 2. 两种模式的实际含义

| 参数 | 请求到来后怎么做 | 业务受到的影响 |
| --- | --- | --- |
| `--backup_mode=local` | 模拟业务层暂停新事务准入，排空已进入事务，再取得库内本地保护 | 参考扫描和备份期间暂停新事务；备份发布后恢复 |
| `--backup_mode=upstream` | 模拟上层暂时阻止新提交发布、排空已有发布，取得 C/S；随后继续写入，保留活跃读者 pin | 主要在取得边界时短暂等待；参考扫描和备份期间可以并发写 |

local 的额外准入协调允许已进入事务完成同线程嵌套事务，防止“外层等内层、内层被备份拦住”的死锁。准入排空发生在取得底层本地发布保护之前。库本身并不会替调用方排空所有尚未提交的业务事务；绕过这层模拟协调时，本地扫描仍可能因未决版本返回 Busy。

upstream 的模拟发布范围覆盖“分配 CSN → `CommitWithCsn()` 完整返回（包括 GDCT 发布）→ 模拟 DWS 状态发布”。在这个保护下取得 C，再由 provider 创建本次 RocksDB Snapshot；取得 S 后释放短期发布保护。活跃读者登记及本地 CSNLog/GDCT pin 则保持到备份发布完成。真实上层接入时，必须用真实协议替换这些模拟保证，不能只把模式切换为 upstream。

两种模式都使用运行期间不变的配置作为模拟 Catalog，不执行 DDL。`--backup_tables=all` 枚举配置中的全部物理表，包含尚未写入的空表；这不是对现有键的扫描推断，也不代表真实逻辑表与 CUDesc/Delta 表 ID 的映射已经接入。

## 3. 选择与触发参数

所有参数使用 `--名字=值`。启用备份时必须给出新的 `--db_root`、一个明确的 `--mode`，以及列族和表选择；不支持在 `--mode=all` 下启用备份。

| 参数 | 含义 |
| --- | --- |
| `--mode=gdct` | 本示例使用的业务模式；也可单独选择 vanilla、partition 或 gdct_only |
| `--backup_mode=off/local/upstream` | 默认 off；off 时不能附加其他备份参数 |
| `--backup_cf=default/delta/both` | 必须显式指定；不隐式同时备份两个列族 |
| `--backup_tables=41,43` 或 `all` | 必须显式指定；数字是配置范围内的物理 table_id，模拟 db_id 固定为 1 |
| `--restore_cf=default/delta/both` | 可选；省略时继承 backup_cf，只能选择本次备份已包含的列族 |
| `--restore_tables=42` 或 `all` | 可选；默认 all 表示恢复全部**已备份表**，不是整个源库的全部表；显式列表必须是备份表集合的子集 |
| `--backup_cudesc=true` | 为 default 写入模拟 CUDesc；选择 default/both 时必须开启 |
| `--backup_after_ms=100` | 从业务开始计时，延迟后请求备份；默认 20 ms |
| `--backup_jitter_ms=10`、`--backup_seed=7` | 再加一个 `[0, jitter]` 的随机延迟；seed 控制延迟抽样，不保证线程调度或备份内容完全可重复 |
| `--backup_trigger_file=路径` | 改用外部文件到达触发；启动时文件不能存在，且与 delay/jitter 参数互斥 |
| `--backup_reference_max_bytes=67108864` | 两列族共用的恢复参考缓冲分配上限，默认 64 MiB；只缓存恢复范围的 KV，仍扫描、统计全部备份范围；超限失败，不截断参考或跳过校验 |
| `--backup_drain_timeout_ms=5000` | 准入/发布排空等待限制；不是整个备份的总超时 |

default/CUDesc 的键使用 `dbid | tableid | cuid` 的 16 字节布局，但值只是模拟元数据。初始 CUDesc 与对应初始业务写入位于同一事务，merge 时也会更新。它不包含 CU 外部列存数据文件，不可用于宣称真实 GaussDB 逻辑表已经完整备份。

业务仍需使用 Delta 负载路径，即 `--vanilla_workload_cf=delta`。历史 default 负载使用的 28 字节键，不是这里验证的 CUDesc 格式。

备份和恢复选择是两次独立选择，但恢复不能扩大备份范围。例如 `--backup_tables=41,43 --restore_tables=all` 只恢复 41、43；改成 `--restore_tables=42` 会在启动业务、创建源库之前报错。重复表 ID、未知列族和未知恢复参数也会被拒绝。省略全部 restore 参数则保留原来的“恢复本次备份全部目标”行为。

## 4. 一次随机延迟请求

在仓库根目录运行。以下命令每次使用新目录，不需要删除上一次产物；若使用其他构建目录，替换可执行文件路径即可。

```bash
CCACHE_DIR=/tmp/ccache-h-rocksdb CCACHE_TEMPDIR=/tmp \
  cmake --build build-debug --target gdct_simulation_bench -j2
demo_root=$(mktemp -d /tmp/gdct-backup-demo.XXXXXX)
./build-debug/gdct_simulation_bench \
  --db_root="$demo_root" --mode=gdct \
  --vanilla_workload_cf=delta --workload_model=table_active \
  --table_id_base=41 --table_count=3 --active_table_count=3 \
  --writer_threads_per_table=1 --cuid_count=24 --rows_per_cuid=512 \
  --update_rows_per_merge=64 --update_merge_rounds=2 \
  --late_writer_rows_per_merge=8 --scan_threads=0 --value_size=64 \
  --backup_mode=local --backup_cf=both --backup_tables=all \
  --restore_cf=delta --restore_tables=42 \
  --backup_cudesc=true --backup_after_ms=100 \
  --backup_jitter_ms=10 --backup_seed=7 --destroy_after=false \
  >"$demo_root/result.json" 2>"$demo_root/run.log"
printf '结果与工件目录：%s\n' "$demo_root"
```

这个示例备份全部三张表、两个列族，只恢复 42 表的 delta。比较另一模式时，重新执行上述命令并改为 `--backup_mode=upstream`，仍要生成新的 `demo_root`。只备份 Delta 时使用 `--backup_cf=delta`；省略两个 restore 参数则恢复本次备份的全部目标。

示例显式设置 `late_writer_rows_per_merge=8`，使 merge 后仍通常存在可见 Delta 数据，便于验证实际 SST 导出。该业务参数当前默认是 0；在刚好没有可见 Delta 行的时刻，空备份也可能完全正确，因此不能把“备份条目非零”当作通用正确性条件。极快机器上若请求晚于负载结束，应增加 `cuid_count` 或减小延迟，不要把未执行当成功。

## 5. 在业务运行中手动发送请求

下面的示例先启动业务，等待日志中的 `BACKUP_REQUEST_READY`，然后通过创建文件发出请求。这个文件只表示请求到达，不包含表清单；列族/表范围已由本次启动参数配置。

```bash
manual_root=$(mktemp -d /tmp/gdct-backup-manual.XXXXXX)
./build-debug/gdct_simulation_bench \
  --db_root="$manual_root" --mode=gdct \
  --vanilla_workload_cf=delta --workload_model=table_active \
  --table_id_base=41 --table_count=3 --active_table_count=3 \
  --writer_threads_per_table=1 --cuid_count=96 --rows_per_cuid=512 \
  --update_rows_per_merge=64 --update_merge_rounds=2 \
  --late_writer_rows_per_merge=8 --scan_threads=0 --value_size=64 \
  --backup_mode=upstream --backup_cf=both --backup_tables=all \
  --backup_cudesc=true --backup_trigger_file="$manual_root/request.backup" \
  --destroy_after=false \
  >"$manual_root/result.json" 2>"$manual_root/run.log" &
demo_pid=$!
until rg -q BACKUP_REQUEST_READY "$manual_root/run.log"; do
  kill -0 "$demo_pid" 2>/dev/null || break
  sleep 0.01
done
if kill -0 "$demo_pid" 2>/dev/null; then
  touch "$manual_root/request.backup"
fi
wait "$demo_pid"
printf '结果与工件目录：%s\n' "$manual_root"
```

也可以在另一个终端观察 READY 日志后，再手动 `touch` 打印出的目录中的 `request.backup`。文件不能预先存在；重复触碰不会产生第二个备份任务。

## 6. 产物与结果怎样看

启用演示时，源库路径 `<db_root>/<mode>` 必须不存在。程序会独占创建新源目录，拒绝复用已有源库；不会先删除旧库再运行。每个请求也会创建独立的 `backup-<mode>-...` 作业目录：

- `snapshot/`：成功发布的备份，包含 `BACKUP_META` 和专属 SST。
- `snapshot.inprogress/`：备份中间产物，发生失败时可能留下，不能直接作为成功备份。
- `restored/`：新建的普通 RocksDB 恢复库，保留以便检查。

失败不自动重试、不覆盖既有恢复路径；已产生的目录保留供排查。`destroy_after=false` 用于保留源库；本示例不提供任何清理旧目录的命令。

成功需同时查看进程退出状态和 JSON：`backup_triggered=true`、`backup_verified=true`、`backup_status` 成功，且业务的 `data_errors=0`。`backup_trigger_inserted_rows` 应大于 0，`backup_trigger_completed_cuids` 应小于配置 CU 总数，说明请求发生在已有业务数据、负载尚未完成的时刻。

验证分两层进行：同一个请求读视图扫描全部备份范围，将总条目数、总 KV 字节数与导出统计核对；其中仅恢复范围的 KV 保留在参考缓冲中。恢复验证不是只比较条目数或校验和：它逐项比较选中范围的每一个 key 和 value，完整扫描恢复库的 default/delta 两个列族，也检查未选范围没有多余数据；随后关闭并重开目标库，再比较一次，最终关闭成功后才设置 `backup_verified=true`。备份保护在导出完成后已经释放，后续恢复/校验不再为了备份暂停源业务。

备份统计和恢复统计不能混用：

| JSON 字段 | 对应范围 |
| --- | --- |
| `backup_cf`、`backup_tables`、`backup_target_count` | 本次备份选择与物理目标数；一个“列族 + db_id + table_id”算一个目标 |
| `backup_entry_count`、`backup_reference_entries`、`backup_reference_bytes` | 全部备份范围的导出条目数、参考扫描条目数、参考 KV 字节数 |
| `backup_restore_cf`、`backup_restore_tables`、`backup_restore_target_count` | 第二次恢复选择与实际恢复的物理目标数 |
| `backup_restore_entry_count`、`backup_restore_reference_entries`、`backup_restore_reference_bytes` | 恢复子集的实际条目数、参考条目数和参考 KV 字节数 |
| `backup_file_count`、`backup_restore_file_count` | 完整备份生成的 SST 数量、其中用于恢复的 SST 数量 |

例如备份有 6 个物理目标，恢复只选 42 表的 delta，则恢复目标数为 1；恢复条目数应与**恢复参考条目数**相等，不要求与完整备份条目数相等。空表仍属于所选目标，但可能有 0 条记录、没有 SST；这本身不是错误。

## 7. 耗时与阻塞指标

所有时间单位为微秒。**保护持有多久**和**所有线程一共等了多久**是两种不同的计量，不应互相替代。

| JSON 字段 | 怎么理解 |
| --- | --- |
| `backup_acquire_us` | provider 取得请求保护、lease 和读视图的时间 |
| `backup_reference_scan_us` | 同一读视图下额外扫描参考 key/value 的时间 |
| `backup_context_hold_us` | context 成功取得后到全部释放的时间，包含参考扫描和备份发布 |
| `backup_total_us` | Acquire、参考扫描及备份导出的合计；不包含外层 local 准入排空和后续恢复 |
| `backup_restore_us` | 创建空恢复库并导入 SST 的时间 |
| `backup_verify_us` | 两轮逐项比较、关闭重开及最终关闭的时间 |
| `backup_drain_us` | local 模式在进入 provider 前等待业务事务排空的时间 |
| `backup_local_pause_us` | local 准入排空成功后，到允许新事务进入的独占持有时间 |
| `backup_publication_fence_us` | upstream 发布排空成功后，到 S 取得并释放短期保护的持有时间 |
| `backup_admission_wait_us/count` | 被模拟准入门实际阻塞的业务线程累计等待时间/次数 |
| `backup_publication_wait_us/count` | 被模拟发布门实际阻塞的业务线程累计等待时间/次数 |

例如保护持有 100 ms，4 个线程分别等了 90 ms，累计等待可能是 360 ms；这不表示备份暂停了 360 ms。持有时间从排空成功后开始，排空阶段也可能让新事务等待，所以它也不是所有业务停顿时间的完整替代值。wait 指标不累计普通互斥锁竞争，也不测量所有 RocksDB 内部锁等待。

参考扫描是验证额外成本，local 的暂停时间包含这段扫描，不能直接拿本示例的 `backup_total_us` 当作“不做逐项参考验证时的纯备份开销”。选择较小恢复子集只减少参考缓存和恢复工作，不会缩小备份范围或跳过其余范围的参考扫描。

`backup_reference_bytes` 统计全部备份范围的 KV 字节，`backup_restore_reference_bytes` 统计恢复子集的 KV 字节，两者都不是实际内存用量。缓冲上限约束后者对应的参考数据分配，还计入记录长度字段、块头和已分配容量，不代表整个进程的内存上限。参考超限会报错并释放本次读视图和保护，不进入恢复阶段。

## 8. 自动验证与尚未覆盖的范围

```bash
bash tools/gdct_backup_smoke_test.sh ./build-debug/gdct_simulation_bench
```

脚本在全新临时目录运行多种保护模式、列族/表选择、外部触发、限制及错误输入场景，并保留每个场景的 JSON、日志和数据库。单场景超时可通过 `GDCT_BACKUP_SMOKE_TIMEOUT_SECONDS` 调整。后续用例数和是否全部通过，以当次执行输出为准。

上一轮基线实测：冒烟 **38/38** 通过，含两种模式、三种列族选择、手动请求、并发读线程、小写缓冲、参考内存不足、错误参数与表 ID 溢出、既有源路径拒绝和错过触发时刻等；产物目录为 `/tmp/gdct-backup-smoke.3PlZzq`。当轮协调器测试 **6/6**、表级备份测试 **30/30**、GDCT 事务回归 **88/88** 通过。

本轮在原脚本上新增二次选择恢复场景：两种保护模式分别备份三张表、两个列族，再只恢复中间表的 both/default/delta，共 6 项非空正例；另增加 12 项非法恢复参数检查和 4 项空数据边界正例。非空正例要求恢复数据非空，确保实际执行 SST 导入，并检查恢复目标数小于备份目标数。更新后的脚本已实测 **60/60** 检查通过，产物目录为 `/tmp/gdct-backup-smoke.OxCluU`。这个数字包含成功恢复、备份关闭、参数拒绝、受控失败及错过触发窗口等检查，**不是 60 次成功恢复**；也不代表长期吞吐或生产一致性已经验证。

空数据边界先经 **4/4** 独立诊断验证，再纳入上述 60 项脚本：local/upstream 两种模式分别验证“非空备份中只恢复尚未写入的表”和“全部选定备份目标在边界时皆为空”。三张表依次运行，1 ms 后请求备份、恢复 43 表的两个列族；每次最终都完成三张表、24 个 CU 的业务，且 `data_errors=0`。也就是说 43 表只是备份时尚未写入，不是从未产生业务数据的虚设 Catalog 项。脚本检查请求仍在第一张表的业务窗口、备份和恢复目标数正确，并以 0 条恢复记录、2 个恢复目标、0 个恢复 SST 通过双轮空库校验。先前独立诊断的完整参数、JSON、日志和数据库另保留在 `/tmp/gdct-backup-empty-review.Rtf6lx`，命令记录见其中 `parameters.md`；它们不再重复计入脚本的 60 项总数。

仍需注意以下边界：

- 参考数据与实际备份使用同一个 context 的事务可见性接口。它能检测导出/恢复遗漏、额外数据和重开后差异，但不是独立的 MVCC 正确性判定器；若两次扫描共享相同可见性错误，这个比较未必发现。
- 模拟 Catalog 不变化，模拟发布协调和活跃读者登记只约束本程序产生的业务。它们没有验证真实上层、并发 DDL、root DB 直接写、外部导入或 XLOG 重放。
- 模拟负载仍关闭后台 GDCT 工作调度，因此没有完整覆盖生产中的 barrier 清理和外部 CU 生命周期。上层模式的普通 flush/compaction 可以继续，但不能据此声称全部回收链路都已验证。
- 此处可恢复本次备份的全部目标或子集，但目标始终是新建的普通离线空库。没有生产恢复准入、改写表 ID、恢复到非空列族、在线覆盖或恢复后对外发布功能。
- 二次选择的非空数据、空表和全空备份已纳入脚本，但只覆盖短时模拟场景，不替代长期并发压力测试。
- 一次进程仅一个备份请求，没有常驻任务队列、总超时、任务取消、自动失败重试与断点续传。进程中断和磁盘错误注入已由单独测试覆盖部分关键边界，不包含在上述 60 项脚本检查中；故障结果及限制见 [总体方案第 9 节](table_backup_restore_overview.md#9-失败与中断时当前保证到哪一步)。长期压测与真实上层接入仍需继续推进。

## 9. 单独运行错误注入与进程中断测试

```bash
CCACHE_DIR=/tmp/ccache-h-rocksdb CCACHE_TEMPDIR=/tmp \
  cmake --build build-debug --target table_backup_fault_test table_backup_crash_test gdct_txn_test -j2
./build-debug/table_backup_fault_test
./build-debug/table_backup_crash_test
./build-debug/gdct_txn_test --gtest_filter='GDCTBackupIoFaultTest.*'
```

本轮 I/O 注入 **8/8**、进程中断 **8/8**、双模式保护释放 **4/4** 均通过，分别重复 10 轮也全部通过；GDCT 全量回归 **92/92**、原表级备份 **30/30** 和协调器 **6/6** 通过。磁盘满是对专属备份文件返回 `NoSpace`，不会真的写满磁盘。进程中断测试需要 Debug + POSIX，其他构建会跳过，不能把跳过当作验证通过。

进程用例包含发布前后，以及多 CF 导入中“只准备了部分 CF”和“MANIFEST 已提交、仅安装第一个 CF 内存视图”的退出点。它们不模拟断电或撕裂写，也不证明任意时刻都能自动续作。根目录同步失败后可能已有最终备份目录；恢复提交后、返回前退出也可能已有完整目标数据，因此错误后不能盲目覆盖产物或再次导入。

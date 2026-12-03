# GaussDB CLSM 入库优化与 V3 现场对照指南

优先测带存量主键的新增数据入库。分别报告前台追加吞吐，以及从追加开始到后台排空的总耗时。初始 COPY、建主键、混合更新删除各自计时。CLSM 与 V3 使用同一份基础数据和同一套负载配置、主键定义、并发和持久化设置，建表时切换 CLSM 模式。

## 工作区已经改了什么

| 修改 | 解决的问题与现场关注点 |
| --- | --- |
| RocksDB 的 Delta 回收水位 | 原先在事务第一次写入时登记 XID 与序列号，最后一个归并事务的尾批可能一直等不到安全回收。本次在有序单写队列的主库上，于发布前登记每个数据批的末端。回收继续受全局 xmin 和已发布序列限制。看最后一轮归并后，各桶的 Delta SST 和删除记录能否在没有追加写入时释放。 |
| RocksDB 的块内迭代 | 严格受限的块内快进把已准备的 value 状态交给迭代器包装层，省掉重复的 value 准备。关注短扫描和同 CU 连续扫描的迭代次数、读块量和 CPU。 |
| Delta 读取正确性 | 当前分支的 Delta 版本解析走基线路径，直接查 CSNLOG。现场重点覆盖计算 VW 在 catch-up 后的旧快照、计数和返回行键，以及异常退出后的重放。 |
| 模拟器的入库与排空 | 按仓归组后路由到本地桶，在桶内分配 CU 和连续 offset。保留带主键逐行查重和逐行应用 Index 的调用，Delta 按批应用。可预置并落盘 Index，再计时追加。排空支持有限并行。高频调用统计改由各工作线程独立记录，再汇总到总计。 |
| 混合回放与恢复 | 500 路逻辑 SQL 与 64 个执行客户端独立配置，固定原语句、访问键域和事件编号。可分别测 `history` 索引前缀扫描、同 CU 删除位图投影和 WAL 同步后退出重开。回放逐列族核对键、行数和值摘要。 |
| GaussDB 测试负载 | 默认给 `history` 建主键 `(h_c_w_id, h_c_d_id, h_c_id, h_date, h_id)`。原删除条件覆盖前四列，自动生成的 `h_id` 区分同一时刻的支付记录。旧 CSV 仍以原八列导入。写、删入口支持单独设置并发上限，总逻辑客户端数仍由测试配置决定。 |
| 可选负载 | 独立脚本可把同一客户端连续的 4 条或 8 条 `stock` 更新合并提交，也可把多个 `history` 删除谓词组合成集合删除。原 SQL 作为基准保留。分组会改变提交与回滚粒度，另开一组给 CLSM 和 V3 同时使用，单列语句、命中行、提交数和事务 P99。 |

前台的主要成本仍是带主键追加。CLSM 每行先查主键的所有版本，在主键锁内逐行应用 Index 写入。整批 Delta 已能批写，V3 也使用 `heap_multi_insert`。现场同时采集两边每行 CPU、日志字节和提交延迟，才能判断差距来自 Delta 批写、主键维护还是持久化等待。初始 COPY 还可能走直接生成 CU 的路径，单独归类。[CLSM 主键写入](../../gaussdb-read-reference/access/kvstore/kv_handle.cpp#L300) · [CLSM 批写分流](../../gaussdb-read-reference/access/cstore/cstore_htap_am.cpp#L1645) · [V3 批写](../../gaussdb-read-reference/access/cstore/cstore_htap_delta.cpp#L498) · [详细设计与实测](gaussdb_tpcc_delta_tuning_design.md)

### 本地已有结果

以下是 RocksDB 直连模拟，真实 GaussDB CLSM/V3 的成绩留给现场。入库主对照采用默认 100 仓、500 路逻辑输入、每路一批 2,000 条 `order_line`，共 100 万新增行、64 个执行客户端和每事务 WAL 同步。模拟路由使用 16 桶，排空用 10 个 worker。

| 百万行三轮中位数 | 回收水位修改前 | 回收水位修改后 |
| --- | ---: | ---: |
| 前台入库 | 3.627 s | 3.613 s |
| 后台排空 | 4.357 s | 2.475 s |
| 入库、归并、排空合计 | 9.544 s | 7.716 s |
| 前台事务 P99 | 581.5 ms | 579.8 ms |
| 每轮排空后 Delta SST | 约 15.73 MB | 0 MB |

后台排空的中位耗时缩短约 43%，前台入库和 P99 接近。原水位每轮仍有 16 个 Delta SST，包含 88 万条旧值和 88 万条点删除。改后旧快照跨归并读取通过，释放后可物理回收。35 项模拟器回归、默认规模混合回放重开及同步 WAL 后故障恢复均通过。

有存量主键的并行 SkipList 插入位置复用将采样的 memtable 用时由 6.73 µs 降到 5.06 µs，百万行前台时间中位数为 3.57 s 和 3.58 s，候选已撤回。后续优先拆分 Index 查重、写组等待和 WAL 同步的成本。[回收日志与复跑脚本](/home/cky/.cache/gaussdb-delta-frontier.PyQLny/delta-frontier-logs.tar.gz) · [有存量主键对照原始汇总](/home/cky/.cache/gaussdb-index-hint.3aa4n8/seeded-summary.log)

## 在原 TPC-C 框架测 V3

在 GaussDB 参考目录的 `test/config.json` 中将 **`"table_type": "lsm"` 改为 `"table_type": "v3"`**，再重新建表和导入同一份基础数据。当前 DDL 生成器对两档输出如下。保留 `orientation=column` 和 `enable_hstore_opt=on`，两档都有相同的分布键和主键定义。

```sql
-- table_type = lsm
WITH (orientation=column, enable_hstore_opt=on, clsm_mode=all)

-- table_type = v3
WITH (orientation=column, enable_hstore_opt=on)
```

当前默认 `partition=false`，流程是建表、基础 COPY、建主键、ANALYZE，再执行追加。两档保持 `history_index=true`、仓数、批次大小、并发和提交设置一致。建表后检查实际表选项及索引访问方法。若现场构建对省略 `clsm_mode` 的表仍启用 CLSM，原框架这一轮不能计为 V3。可用下文已有的专项脚本显式建 V3 表。[DDL 生成器](../../gaussdb-read-reference/test/gen_create_tables.py#L252) · [默认配置](../../gaussdb-read-reference/test/config.json) · [主键定义](../../gaussdb-read-reference/test/03_create_indexes.sql)

在专用压测数据库和测试目录副本执行。生成的建表 SQL 会先 DROP 同名测试表。下面示例沿用 `run_setup.sh --keep-data`，两组复用现有 `data/`，跑完一组就保存日志和 DDL。没有 CSV 时先按原框架默认规模执行 `python3 gen_data.py 100`。两组生成的建表与主键 SQL 可直接比较。

```bash
set -euo pipefail
# TEST_DIR 指向有 data/、无旧 log 的 test 目录副本，配置已指向专用压测库。
cd "$TEST_DIR"
run_dir=$(mktemp -d)

for mode in lsm v3; do
  mkdir "$run_dir/$mode"
  python3 - "$mode" <<'PY'
import json
import sys
from pathlib import Path

path = Path("config.json")
config = json.loads(path.read_text())
config["table_type"] = sys.argv[1]
path.write_text(json.dumps(config, indent=4) + "\n")
PY
  bash run_setup.sh --keep-data 2>&1 | tee "$run_dir/$mode/setup.log"
  # 此时核对实际表选项、主键、基础行数和持久化设置，再开始计时。
  bash run_tpcc_write.sh 2>&1 | tee "$run_dir/$mode/write.log"
  bash run_hstore_merge.sh 2>&1 | tee "$run_dir/$mode/merge.log"
  mv log "$run_dir/$mode/log"
  cp -a config.json 01_create_tables.sql 03_create_indexes.sql "$run_dir/$mode/"
done
printf '结果目录 %s\n' "$run_dir"
```

- 首轮在追加后测归并。连续触发归并时，每轮另存 `hstore_merge.log`，脚本会覆盖上一轮的文件。若测包含 DELETE/UPDATE 的完整流程，两组都使用 `bash run_all.sh --keep-data --merge-after-dml`。该流程在追加和 DELETE/UPDATE 都结束后才发起归并。
- 两档开跑前确认 `fsync`、写入会话的 `synchronous_commit`、节点与 bucket 拓扑、后台并发和冷热状态一致。原 shell 流程使用现场生效的会话设置。建议交换两组先后至少做三轮配对，各轮独立建表。RocksDB 直连工具的 `--native` 表示引擎内部关闭加速的诊断对照，真实 V3 采用上述 GaussDB 建表路径。

最少检查 `order_line`、`history`、`orders` 和 `stock` 的选项与主键。下例用于这些表位于当前 schema 的环境。

```sql
SELECT t.relname, t.reloptions, a.amname AS primary_key_am,
       pg_get_indexdef(i.indexrelid) AS primary_key_ddl
FROM pg_class t
JOIN pg_namespace n ON n.oid = t.relnamespace
LEFT JOIN pg_index i ON i.indrelid = t.oid AND i.indisprimary
LEFT JOIN pg_class ix ON ix.oid = i.indexrelid
LEFT JOIN pg_am a ON a.oid = ix.relam
WHERE n.nspname = current_schema()
  AND t.relname IN ('order_line', 'history', 'orders', 'stock')
ORDER BY t.relname;
```

## 专用入库对照入口

要优先量化带存量主键的追加，用 `run_clsm_v3_ingest.py`。它自动创建 CLSM `all` 与 V3 `off` 两张表，用同一份输入分别跑基础 COPY、建主键、并行追加和轻量归并，校验文件 SHA-256、影响行数、键域和值摘要。下例是与默认 `order_line` 行数对齐的专项夹具，约 3,000 万基础行加 100 万新增行，使用确定性租户键和 payload。

```bash
ref=/path/to/gaussdb-read-reference/test
python3 "$ref/run_clsm_v3_ingest.py" prepare --root "$run_dir/shared-input" \
  --clients 500 --seed-rows 60000 --batch-rows 2000 --batches 1

python3 "$ref/run_clsm_v3_ingest.py" run --input "$run_dir/shared-input" \
  --output "$run_dir/indexed-append-insert" --prefix append_insert \
  --database "$database" --port "$port" --host "$host" \
  --active-clients 64 --append-method insert --first clsm
```

使用 `--append-method copy` 测带主键的追加 COPY，或用 `--first v3` 交换顺序。每次使用新的表前缀和输出目录。具备权限时重复传入 `--metrics-node 节点名` 记录各 DN 的分阶段 XLOG，并用 `--kvstats-group 节点组名` 保存 RocksDB 列族统计。完成现场重启或恢复后，用原输入和表前缀、一个新的输出目录，加 `--audit-only` 再验一次数据。脚本在本地替身上验证了 INSERT、COPY、模式检查、指标采样和重开审计入口。[专用对照脚本](../../gaussdb-read-reference/test/run_clsm_v3_ingest.py)

## 现场要收集的指标

| 阶段 | 必收数据 | 用于判断 |
| --- | --- | --- |
| 基础 COPY、建主键 | 每表实际导入行数和 CSV 字节，COPY 墙钟时间与行/秒，建主键墙钟时间，索引访问方法 | CLSM 是否把成本从 COPY 转移到了建主键，能否与后续追加分开解释 |
| 带主键追加 | 成功行数、语句数、提交数、失败与重试，前台墙钟时间、行/秒，事务或批次 P50/P95/P99，CN/DN CPU 与每节点吞吐 | 前台是否反超、P99 是否恶化、是否有节点或桶偏斜 |
| Index 与事务等待 | 唯一性探测次数和耗时、写组等待及每组请求数、WAL/XLOG 写入与同步耗时、memtable 应用耗时、写停顿和热点桶。V3 同时采集 Delta heap、主键索引和 WAL 等待的热点 | 若主要耗在写组和发布，优先减少逐行固定工作。若主要耗在查重，先观察命中/落空、索引层数和读块 |
| 归并和排空 | 每轮、每表的 `merged_cus` 和耗时，待归并 CU/行数随时间变化，最后一批提交到安全水位、再到物理释放的时间。记录排空前后每桶/列族的存活 SST、L0 文件数、flush 与 compaction 写出及待压缩字节 | 区分归并算力、旧快照卡住回收和压缩积压。在追加停止后仍按固定间隔采样，直到完成预先约定的排空条件 |
| 日志与空间 | 每阶段各 DN 的 XLOG 位置差和字节/成功行，CLSM 的 Index、Delta、CUDesc SST 文件数、字节和峰值。V3 记录表、Delta heap、主键索引及可观测的 CU 空间 | 区分日志放大、索引维护放大和旧 Delta 滞留。XLOG/SST 采样标明节点、桶、列族与共享范围 |
| 混合更新删除 | 各表语句数、命中/落空和受影响行数，按表的 P99。`history` 留执行计划、索引条件和实际扫描行数，`order_line` 留每 CU 删除行数与位图命中比例 | 决定是否继续优化索引前缀扫描、小事务提交或同 CU 删除 |
| 正确性和恢复 | 归并前后、重开后的行数、主键域和内容摘要，重复键、回滚和旧快照检查。CLSM 记录写 VW 与计算 VW catch-up 后的查询结果及 `clsm_cvw_flushread` 差异 | 性能数据以可见性、提交持久化和恢复结果一致为前提 |

前台吞吐用成功新增行数除以从开始跑追加到最后一次成功提交的墙钟时间。端到端吞吐使用同一行数，计时到先约定的后台排空点。轻量归并末轮返回 0 时，仍同时保留 Delta/SST 和压缩积压数据。若测持续写入，按固定窗口记录新增速率、P99 和积压走势。原 shell runner 的整段耗时与客户端日志可用于定位总耗时，批次 P99 需采集逐批时间戳或用专项脚本的 `batch_p99_ms`；当该字段为空时一并交回原始客户端日志和采样数。

每轮交回实际配置、两边生成的 DDL 和主键定义、输入摘要、各阶段日志及指标原始采样。原框架重点保留 `run_setup.log`、`load_*.log`、`create_indexes.log`、`insert/client_*.log`、`delete/client_*.log` 和各轮 `hstore_merge.log`。专项脚本保留 `results.json`、每客户端日志、阶段 XLOG/SST 快照和归并前后及重开校验输出。

## 本地原始日志摘录

```text
p1-baseline-db files=16 bytes=15733503 entries=1760000 deletions=880000 range_deletions=0 raw_value_bytes=140800000
p1-candidate-initial-db files=0 bytes=0 entries=0 deletions=0
phase=delta_reclaim_old_snapshot rows=539 PASS
verify_full=reopen index_rows=539 delta_rows=0 cudesc_rows=70 cu_payload_bytes=68992 PASS
WAL_SYNCED_BEFORE_EXIT delta_active_entries=1349527
RESULT PASS WAL recovery index=3301768 delta=2799295 digest=4508906915286101508
35 scenarios PASS
```

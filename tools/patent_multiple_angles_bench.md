# patent_multiple_angles_bench 使用说明

## 1. 脚本目标

`tools/patent_multiple_angles_bench.py` 用于在统一基线下，对比以下 compaction/case 在多个负载角度下的表现：

- `leveling`
- `hash_nofilter`
- `hash_low_filter`
- `hash_medium_filter`
- `hash_high_filter`

脚本会自动执行多轮 `db_bench`，并在结束后输出：

- Markdown 汇总：`multiple_angles_result.md`
- TSV 汇总：`multiple_angles_summary.tsv`
- 原始明细：`results.json`、`results.csv`


## 2. 前置要求

## 2.1 可执行文件

- 默认读取：`build/db_bench`
- 可通过环境变量覆盖：`DB_BENCH=/path/to/db_bench`

## 2.2 编译建议

按当前项目约定，构建并行度统一使用 `-j72`：

```bash
make db_bench -j72
```

## 2.3 自定义 db_bench 能力

此脚本依赖项目中的扩展 benchmark/flag（例如 `filluniquerandommt`、`mix_delete_if_exists`）。  
如果 `db_bench --help` 中缺失相关项，脚本执行会失败。


## 3. 默认测试矩阵

## 3.1 5 个角度 (Angles)

- `A1` 角度1_生产型随机混合读写  
  `prepare: filluniquerandommt`  
  `workload: randommixupdputdel`（只统计 workload）

- `A2` 角度2_混合负载稳定性  
  `prepare: filluniquerandommt + waitforcompaction`  
  `workload: readwhilewriting`（只统计 workload）

- `A3` 角度3_压实期性能保持  
  `prepare: filluniquerandommt`（不 waitforcompaction）  
  `workload: readrandom`（只统计 workload）

- `A4` 角度4_重启恢复效率  
  `prepare: filluniquerandommt + waitforcompaction`  
  `workload: readrandom`（prepare 与 workload 分离进程）

- `A5` 角度5_更新压测吞吐  
  `prepare: filluniquerandommt + waitforcompaction`  
  `workload: updaterandom`（只统计 workload）

## 3.2 默认 Cases

- `leveling`
- `hash_nofilter`
- `hash_low_filter`
- `hash_medium_filter`
- `hash_high_filter`

## 3.3 TSV 默认选取的 4 个 case

默认 `TSV_CASES` 为：

- `leveling`
- `hash_low_filter`
- `hash_medium_filter`
- `hash_high_filter`

即 TSV 默认不包含 `hash_nofilter`。


## 4. 关键参数与基线约束

## 4.1 固定基线（脚本会强校验）

- `FANOUT=4`
- `NUM_LEVELS=4`
- `TARGET_FILE_SIZE_BASE=4194304`（4MB）

若外部传入不一致，脚本会直接退出，避免不可比结果。

## 4.2 常用环境变量

- `NUM`：默认 `4000000`
- `THREADS`：默认 `8`
- `UPDATE_READS`：默认 `4000000`
- `UPDATE_WRITES`：默认 `4000000`
- `PREFILL_OPS`：默认 `2000000`
- `PREFILL_KEYSPACE`：默认 `500000`
- `HOT_KEYSPACE`：默认等于 `PREFILL_KEYSPACE`
- `CAP_LOW` / `CAP_MEDIUM` / `CAP_HIGH`：默认 `32768/65536/131072`
- `OUT_DIR`：默认 `/tmp/patent_multiple_angles_时间戳`
- `CMD_TIMEOUT_SEC`：默认 `1800`

## 4.3 A1 删除语义开关

- `A1_MIX_DELETE_IF_EXISTS=true|false`（默认 `true`）  
  启用后，A1 的 delete 会先检查 key 存在再删除。


## 5. 运行方式

## 5.1 最小示例

```bash
python3 tools/patent_multiple_angles_bench.py
```

## 5.2 带参数示例

```bash
NUM=4000000 \
UPDATE_READS=4000000 \
UPDATE_WRITES=4000000 \
THREADS=8 \
CAP_LOW=32768 \
CAP_MEDIUM=65536 \
CAP_HIGH=131072 \
python3 tools/patent_multiple_angles_bench.py
```

## 5.3 只跑部分角度/部分 case

```bash
ONLY_ANGLES=A1,A3 \
ONLY_CASES=leveling,hash_low_filter,hash_medium_filter,hash_high_filter \
python3 tools/patent_multiple_angles_bench.py
```


## 6. 输出文件与终端提示

执行完成后会打印类似：

- `OUT_DIR=...`
- `multiple_angles_result_md=...`
- `multiple_angles_summary_tsv=...`
- `multiple_angles_summary_tsv_rows=...`

输出目录中包含：

- `results.json`：完整结构化结果
- `results.csv`：全字段平铺结果
- `results.md`：按角度的人类可读汇总
- `multiple_angles_result.md`：与 `results.md` 同内容的兼容命名
- `multiple_angles_summary.tsv`：用于报告/画图的精选列


## 7. TSV 列定义与 20 行要求

TSV 包含以下列（制表符分隔）：

- `Case`
- `Topology`
- `filter容量(传入)`
- `ops/sec`
- `Get P95`
- `Get P99`
- `filter命中率(%)`
- `overflow丢弃率(%)`
- `filter开销(MB)`
- `filter占总SST(%)`
- `LiveSST大小(MB)`
- `LiveSST数`

默认完整运行时，TSV 期望行数为：

- `5 angles * 4 cases = 20`

脚本会按 `(angle, case)` 矩阵严格检查完整性，并打印：

- `multiple_angles_summary_tsv_rows=20 (expected 5*4=20)`（默认全量场景）


## 8. 与 20 行相关的控制项

## 8.1 `TSV_CASES`

可覆盖 TSV 要导出的 case 列表，例如：

```bash
TSV_CASES=leveling,hash_low_filter,hash_medium_filter,hash_high_filter
```

## 8.2 `TSV_STRICT_ROWS`

- 默认：`true`
- 含义：如果缺任何 `(angle, case)` 行，脚本直接报错退出

当你使用了 `ONLY_ANGLES`/`ONLY_CASES` 导致矩阵不完整时，有两个选择：

1. 调整 `TSV_CASES` 与筛选条件，保证矩阵完整
2. 显式设置 `TSV_STRICT_ROWS=false`（允许不完整 TSV）


## 9. 常见问题

## 9.1 报错：`TSV summary row-matrix is incomplete`

原因：开启了严格校验，但被筛选后的数据无法覆盖每个 `(angle, case)` 组合。  
处理：调整 `ONLY_ANGLES`、`ONLY_CASES`、`TSV_CASES`，或设置 `TSV_STRICT_ROWS=false`。

## 9.2 报错：`TSV_CASES contains unknown or filtered-out cases`

原因：`TSV_CASES` 中含有不存在 case，或被 `ONLY_CASES` 过滤掉。  
处理：修正 `TSV_CASES`，确保其子集属于当前有效 `CASES`。

## 9.3 报错：`db_bench not found`

原因：`build/db_bench` 不存在，或 `DB_BENCH` 路径无效。  
处理：先执行 `make db_bench -j72`，或修正 `DB_BENCH`。


## 10. 无 sudo、无系统 Python、仅可访问国内互联网

适用场景：

- 没有 `sudo`
- 系统没有 `python3`
- 只能访问中国大陆可达站点（不能访问 Google/GitHub 等）

最简流程分 3 步：安装 Python、可选安装 `uv`、运行脚本。

### 10.1 安装 Python（清华镜像，无需 sudo）

```bash
mkdir -p "$HOME/miniconda3"
wget -O "$HOME/miniconda3/miniconda.sh" \
  https://mirrors.tuna.tsinghua.edu.cn/anaconda/miniconda/Miniconda3-latest-Linux-x86_64.sh
bash "$HOME/miniconda3/miniconda.sh" -b -u -p "$HOME/miniconda3"
"$HOME/miniconda3/bin/conda" create -y -n patent-bench python=3.10
```

### 10.2 可选：安装 uv（清华 PyPI）

```bash
"$HOME/miniconda3/bin/conda" run -n patent-bench \
python -m pip install -i https://pypi.tuna.tsinghua.edu.cn/simple uv
```

### 10.3 运行脚本（推荐直接用 Python）

```bash
DB_BENCH=/home/cky/h-rocksdb/db_bench \
NUM=4000000 \
UPDATE_READS=4000000 \
UPDATE_WRITES=4000000 \
THREADS=8 \
CAP_LOW=32768 \
CAP_MEDIUM=65536 \
CAP_HIGH=131072 \
"$HOME/miniconda3/bin/conda" run -n patent-bench \
python tools/patent_multiple_angles_bench.py
```

验证环境：

```bash
"$HOME/miniconda3/bin/conda" run -n patent-bench python --version
```

#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BIN="${ROOT_DIR}/build/gdct_simulation_bench"
RUN_ID="${1:-short_$(date +%Y%m%d_%H%M%S)}"
OUT_DIR="${ROOT_DIR}/a_test_tmp/bench_runs/${RUN_ID}"

mkdir -p "${OUT_DIR}"

COMMON_ARGS=(
  --db_root="${OUT_DIR}/db"
  --table_count=512
  --cuid_count=10240
  --rows_per_cuid=60000
  --update_percent=25
  --update_merge_rounds=5
  --lifecycle_active_cuid_percent=50
  --lifecycle_concurrent_writer_percent=5
  --writer_threads=32
  --max_background_jobs=8
  --max_subcompactions=8
  --l0_split_factor=1
  --scan_threads=1
  --scan_interval_ms=500
  --scan_range_rows=3000
  --get_sample_interval=256
  --value_size=64
  --report_interval_seconds=60
  --compact_after_write=false
  --enable_gdct_delete_fast_path="${ENABLE_GDCT_DELETE_FAST_PATH:-true}"
  --enable_gdct_delete_fast_path_skip_duplicate_locks="${ENABLE_GDCT_DELETE_FAST_PATH_SKIP_DUPLICATE_LOCKS:-true}"
  --archive_log_dir="${OUT_DIR}"
  --destroy_after=true
)

echo "run_id=${RUN_ID}"
echo "out_dir=${OUT_DIR}"
echo "binary=${BIN}"
printf 'common_args=%q ' "${COMMON_ARGS[@]}"
echo

read -r -a MODES <<< "${MODES:-vanilla partition gdct_only gdct}"
for mode in "${MODES[@]}"; do
  log_file="${OUT_DIR}/${mode}.log"
  echo "[$(date '+%F %T')] start mode=${mode} log=${log_file}"
  printf 'command=%q ' "${BIN}" "--mode=${mode}" "${COMMON_ARGS[@]}"
  echo
  "${BIN}" --mode="${mode}" "${COMMON_ARGS[@]}" >"${log_file}" 2>&1
  echo "[$(date '+%F %T')] finish mode=${mode} log=${log_file}"
done

echo "[$(date '+%F %T')] all modes finished"

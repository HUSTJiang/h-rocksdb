#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BIN="${ROOT_DIR}/build/gdct_simulation_bench"
RUN_ID="${1:-$(date +%Y%m%d_%H%M%S)}"
OUT_DIR="${ROOT_DIR}/a_test_tmp/bench_runs/${RUN_ID}"

mkdir -p "${OUT_DIR}"

ACTIVE_TABLE_COUNT_VALUE="${ACTIVE_TABLE_COUNT:-4}"
WRITER_THREADS_PER_TABLE_VALUE="${WRITER_THREADS_PER_TABLE:-8}"
DEFAULT_SCAN_THREADS=$((ACTIVE_TABLE_COUNT_VALUE * WRITER_THREADS_PER_TABLE_VALUE))
SCAN_THREADS_VALUE="${SCAN_THREADS:-${DEFAULT_SCAN_THREADS}}"

COMMON_ARGS=(
  --db_root="${OUT_DIR}/db"
  --workload_model="${WORKLOAD_MODEL:-table_active}"
  --table_assignment="${TABLE_ASSIGNMENT:-contiguous}"
  --table_count=512
  --cuid_count=10240
  --rows_per_cuid=60000
  --active_table_count="${ACTIVE_TABLE_COUNT_VALUE}"
  --writer_threads_per_table="${WRITER_THREADS_PER_TABLE_VALUE}"
  --update_rows_per_merge="${UPDATE_ROWS_PER_MERGE:-5000}"
  --late_writer_rows_per_merge="${LATE_WRITER_ROWS_PER_MERGE:-0}"
  --update_merge_rounds=5
  --write_buffer_size="${WRITE_BUFFER_SIZE:-268435456}"
  --max_background_jobs=8
  --max_subcompactions=1
  --l0_split_factor=1
  --gdct_manifest_group_commit_records="${GDCT_MANIFEST_GROUP_COMMIT_RECORDS:-32}"
  --gdct_manifest_group_commit_wait_us="${GDCT_MANIFEST_GROUP_COMMIT_WAIT_US:-50000}"
  --scan_threads="${SCAN_THREADS_VALUE}"
  --scan_interval_ms=100
  --scans_per_cuid="${SCANS_PER_CUID:-200}"
  --scan_range_rows=1000
  --get_sample_interval=256
  --value_size=64
  --report_interval_seconds=60
  --compact_after_write=false
  --enable_gdct_delete_fast_path="${ENABLE_GDCT_DELETE_FAST_PATH:-true}"
  --enable_gdct_delete_fast_path_skip_duplicate_locks="${ENABLE_GDCT_DELETE_FAST_PATH_SKIP_DUPLICATE_LOCKS:-true}"
  --enable_gdct_barrier_wal_persist="${ENABLE_GDCT_BARRIER_WAL_PERSIST:-true}"
  --archive_log_dir="${OUT_DIR}"
  --destroy_after=true
)

echo "run_id=${RUN_ID}"
echo "out_dir=${OUT_DIR}"
echo "binary=${BIN}"
printf 'common_args=%q ' "${COMMON_ARGS[@]}"
echo

# read -r -a MODES <<< "${MODES:-vanilla partition gdct_only gdct}"
read -r -a MODES <<< "${MODES:-gdct}"
for mode in "${MODES[@]}"; do
  log_file="${OUT_DIR}/${mode}.log"
  echo "[$(date '+%F %T')] start mode=${mode} log=${log_file}"
  printf 'command=%q ' "${BIN}" "--mode=${mode}" "${COMMON_ARGS[@]}"
  echo
  "${BIN}" --mode="${mode}" "${COMMON_ARGS[@]}" >"${log_file}" 2>&1
  echo "[$(date '+%F %T')] finish mode=${mode} log=${log_file}"
done

echo "[$(date '+%F %T')] all modes finished"

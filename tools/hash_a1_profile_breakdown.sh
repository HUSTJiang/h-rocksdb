#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
DB_BENCH="${DB_BENCH:-$ROOT_DIR/build/db_bench}"
OUT_DIR="${OUT_DIR:-/tmp/a1_profile_$(date +%Y%m%d_%H%M%S)}"
LOG_DIR="$OUT_DIR/logs"
PROFILE_DIR="$OUT_DIR/profile"
RUN_DIR="$OUT_DIR/run"
WORK_DIR="$OUT_DIR/work"

THREADS="${THREADS:-8}"
NUM="${NUM:-500000}"
UPDATE_READS="${UPDATE_READS:-500000}"
UPDATE_WRITES="${UPDATE_WRITES:-500000}"
A1_NUMDISTINCT="${A1_NUMDISTINCT:-$NUM}"

REDUCED_NUM="${REDUCED_NUM:-120000}"
REDUCED_UPDATE_READS="${REDUCED_UPDATE_READS:-120000}"
REDUCED_UPDATE_WRITES="${REDUCED_UPDATE_WRITES:-120000}"

HASH_FANOUT="${HASH_FANOUT:-4}"
NUM_LEVELS="${NUM_LEVELS:-4}"
TARGET_FILE_SIZE_BASE="${TARGET_FILE_SIZE_BASE:-4194304}"
FILTER_CAPACITY="${FILTER_CAPACITY:-65536}"

MAX_BG_JOBS="${MAX_BG_JOBS:-40}"
MAX_BG_COMPACTIONS="${MAX_BG_COMPACTIONS:-32}"
LOW_PRI_THREADS="${LOW_PRI_THREADS:-32}"
HIGH_PRI_THREADS="${HIGH_PRI_THREADS:-8}"
SUBCOMPACTIONS="${SUBCOMPACTIONS:-1}"

KEY_SIZE="${KEY_SIZE:-74}"
VALUE_SIZE="${VALUE_SIZE:-12}"

RUN_FULL_BASELINE="${RUN_FULL_BASELINE:-1}"
RUN_REDUCED_PROFILE="${RUN_REDUCED_PROFILE:-1}"
RUN_STRACE="${RUN_STRACE:-1}"
RUN_VMSTAT="${RUN_VMSTAT:-1}"
RUN_WCHAN="${RUN_WCHAN:-1}"

WCHAN_INTERVAL_SEC="${WCHAN_INTERVAL_SEC:-1}"

mkdir -p "$OUT_DIR" "$LOG_DIR" "$PROFILE_DIR" "$RUN_DIR" "$WORK_DIR"

SUMMARY_MD="$OUT_DIR/A1_profile_summary.md"
DETAIL_MD="$OUT_DIR/A1_detailed_cost_breakdown.md"
RUN_CMDS_SH="$OUT_DIR/run_profile_commands.sh"

command_exists() {
  command -v "$1" >/dev/null 2>&1
}

if [[ ! -x "$DB_BENCH" ]]; then
  echo "[ERROR] db_bench not found or not executable: $DB_BENCH" >&2
  exit 1
fi
if ! command_exists python3; then
  echo "[ERROR] python3 not found" >&2
  exit 1
fi

HAVE_STRACE=0
if [[ "$RUN_STRACE" == "1" ]] && command_exists strace; then
  HAVE_STRACE=1
fi

HAVE_VMSTAT=0
if [[ "$RUN_VMSTAT" == "1" ]] && command_exists vmstat; then
  HAVE_VMSTAT=1
fi

COMMON_DB_ARGS=(
  "--db=$WORK_DIR/hash_medium_db"
  "--threads=$THREADS"
  "--key_size=$KEY_SIZE"
  "--value_size=$VALUE_SIZE"
  "--num_levels=$NUM_LEVELS"
  "--compression_type=none"
  "--target_file_size_base=$TARGET_FILE_SIZE_BASE"
  "--stats_interval_seconds=0"
  "--statistics"
  "--level0_file_num_compaction_trigger=4"
  "--max_bytes_for_level_base=$((HASH_FANOUT * TARGET_FILE_SIZE_BASE))"
  "--max_bytes_for_level_multiplier=$HASH_FANOUT"
  "--max_background_jobs=$MAX_BG_JOBS"
  "--max_background_compactions=$MAX_BG_COMPACTIONS"
  "--num_low_pri_threads=$LOW_PRI_THREADS"
  "--num_high_pri_threads=$HIGH_PRI_THREADS"
  "--subcompactions=$SUBCOMPACTIONS"
  "--secondary_cache_uri="
  "--use_compressed_secondary_cache=false"
  "--compressed_secondary_cache_size=0"
  "--num_column_families=2"
  "--num_hot_column_families=2"
  "--column_family_distribution=0,100"
  "--hash_fanout=$HASH_FANOUT"
  # The hash memtable applies HASH_FANOUT to this base budget internally.
  "--write_buffer_size=$TARGET_FILE_SIZE_BASE"
  "--max_write_buffer_number=2"
  "--hash_cuckoo_filter_enabled"
  "--hash_cuckoo_filter_capacity=$FILTER_CAPACITY"
)

if "$DB_BENCH" --help 2>/dev/null | grep -q "index_column_family_name"; then
  COMMON_DB_ARGS+=("--index_column_family_name=index")
fi

extract_metric_line() {
  local file="$1"
  local pattern="$2"
  grep -E "$pattern" "$file" | tail -n 1 || true
}

extract_ops_sec() {
  local file="$1"
  grep -E "randommixupdputdel\s*:" "$file" | tail -n 1 | awk '{print $(NF-1)}' || true
}

extract_get_p95_p99() {
  local file="$1"
  local line
  line="$(grep -E "db\.get\.micros" "$file" | tail -n 1 || true)"
  if [[ -z "$line" ]]; then
    echo "N/A N/A"
    return
  fi
  local p95 p99
  p95="$(echo "$line" | sed -n 's/.*P95:\s*\([0-9.]*\).*/\1/p')"
  p99="$(echo "$line" | sed -n 's/.*P99:\s*\([0-9.]*\).*/\1/p')"
  echo "${p95:-N/A} ${p99:-N/A}"
}

extract_write_p95_p99() {
  local file="$1"
  local line
  line="$(grep -E "db\.write\.micros" "$file" | tail -n 1 || true)"
  if [[ -z "$line" ]]; then
    echo "N/A N/A"
    return
  fi
  local p95 p99
  p95="$(echo "$line" | sed -n 's/.*P95:\s*\([0-9.]*\).*/\1/p')"
  p99="$(echo "$line" | sed -n 's/.*P99:\s*\([0-9.]*\).*/\1/p')"
  echo "${p95:-N/A} ${p99:-N/A}"
}

extract_counter_tail() {
  local file="$1"
  local key="$2"
  grep -E "$key" "$file" | tail -n 1 || true
}

run_with_optional_vmstat_and_wchan() {
  local label="$1"
  local cmd_log="$2"
  shift 2

  local pid vmstat_pid wchan_pid
  vmstat_pid=""
  wchan_pid=""

  if [[ "$HAVE_VMSTAT" == "1" ]]; then
    vmstat 1 > "$PROFILE_DIR/${label}.vmstat.log" 2>&1 &
    vmstat_pid="$!"
  fi

  "$@" > "$cmd_log" 2>&1 &
  pid="$!"

  if [[ "$RUN_WCHAN" == "1" ]]; then
    (
      while kill -0 "$pid" >/dev/null 2>&1; do
        date +%s
        ps -L -p "$pid" -o wchan= 2>/dev/null | awk '{cnt[$1]++} END {for (k in cnt) print k"\t"cnt[k]}'
        echo "---"
        sleep "$WCHAN_INTERVAL_SEC"
      done
    ) > "$PROFILE_DIR/${label}.wchan.samples.log" 2>&1 &
    wchan_pid="$!"
  fi

  wait "$pid"

  if [[ -n "$wchan_pid" ]]; then
    wait "$wchan_pid" || true
  fi
  if [[ -n "$vmstat_pid" ]]; then
    kill "$vmstat_pid" >/dev/null 2>&1 || true
    wait "$vmstat_pid" >/dev/null 2>&1 || true
  fi
}

run_strace_profiles() {
  local label="$1"
  shift

  if [[ "$HAVE_STRACE" != "1" ]]; then
    return 0
  fi

  strace -f -c -o "$PROFILE_DIR/${label}.strace.c.txt" "$@" > "$LOG_DIR/${label}.strace.stdout.log" 2>&1 || true
  strace -f -tt -T -e trace=futex -o "$PROFILE_DIR/${label}.futex.detail.log" "$@" > "$LOG_DIR/${label}.futex.stdout.log" 2>&1 || true
}

summarize_wchan() {
  local file="$1"
  if [[ ! -f "$file" ]]; then
    echo "N/A"
    return
  fi
  awk 'NF==1 && $1 ~ /^[0-9]+$/ {next} /^---$/ {next} NF==2 {cnt[$1]+=$2} END {for (k in cnt) print cnt[k],k}' "$file" \
    | sort -nr | head -n 8 | awk '{printf("%s(%s) ", $2, $1)} END {print ""}'
}

summarize_futex_detail() {
  local file="$1"
  if [[ ! -f "$file" ]]; then
    echo "N/A"
    return
  fi
  awk '
    /futex\(/ {
      kind="OTHER"
      if ($0 ~ /FUTEX_WAIT_BITSET/) kind="WAIT_BITSET"
      else if ($0 ~ /FUTEX_WAIT_PRIVATE/) kind="WAIT_PRIVATE"
      else if ($0 ~ /FUTEX_WAIT,/) kind="WAIT"
      else if ($0 ~ /FUTEX_WAKE_PRIVATE/) kind="WAKE_PRIVATE"
      else if ($0 ~ /FUTEX_WAKE,/) kind="WAKE"
      if (match($0, /<([0-9.]+)>/, m)) {
        t[kind]+=m[1]
        c[kind]++
      }
    }
    END {
      for (k in c) {
        printf("%s:count=%d,time=%.6f ", k, c[k], t[k])
      }
      print ""
    }
  ' "$file"
}

write_summary_header() {
  cat > "$SUMMARY_MD" <<EOF_SUM
# A1 Profile Summary

- generated_at: $(date -Iseconds)
- root_dir: $ROOT_DIR
- db_bench: $DB_BENCH
- out_dir: $OUT_DIR

## Stage Status

- full_size_a1_baseline: $( [[ "$RUN_FULL_BASELINE" == "1" ]] && echo "enabled" || echo "skipped" )
- workload_drain_focus: enabled
- reduced_syscall_profile: $( [[ "$RUN_REDUCED_PROFILE" == "1" ]] && echo "enabled" || echo "skipped" )
- strace: $( [[ "$HAVE_STRACE" == "1" ]] && echo "enabled" || echo "unavailable_or_disabled" )
- vmstat: $( [[ "$HAVE_VMSTAT" == "1" ]] && echo "enabled" || echo "unavailable_or_disabled" )
- wchan_sampling: $( [[ "$RUN_WCHAN" == "1" ]] && echo "enabled" || echo "disabled" )

## Key Metrics
EOF_SUM
}

write_detail_header() {
  cat > "$DETAIL_MD" <<EOF_DETAIL
# A1 Detailed Cost Breakdown

- generated_at: $(date -Iseconds)
- out_dir: $OUT_DIR
- env_snapshot:
  - THREADS=$THREADS
  - NUM=$NUM
  - UPDATE_READS=$UPDATE_READS
  - UPDATE_WRITES=$UPDATE_WRITES
  - REDUCED_NUM=$REDUCED_NUM
  - REDUCED_UPDATE_READS=$REDUCED_UPDATE_READS
  - REDUCED_UPDATE_WRITES=$REDUCED_UPDATE_WRITES
  - FILTER_CAPACITY=$FILTER_CAPACITY
  - HASH_FANOUT=$HASH_FANOUT
  - NUM_LEVELS=$NUM_LEVELS

## Artifacts

- baseline result md: \`$RUN_DIR/full_a1/multiple_angles_result.md\`
- workload log: \`$LOG_DIR/workload.log\`
- drain log: \`$LOG_DIR/drain.log\`
- reduced workload log: \`$LOG_DIR/reduced_workload.log\`
- reduced drain log: \`$LOG_DIR/reduced_drain.log\`
- replay script: \`$RUN_CMDS_SH\`

EOF_DETAIL
}

write_replay_script() {
  cat > "$RUN_CMDS_SH" <<EOF_REPLAY
#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$ROOT_DIR"
DB_BENCH="$DB_BENCH"
OUT_DIR="$OUT_DIR"

THREADS="$THREADS"
NUM="$NUM"
UPDATE_READS="$UPDATE_READS"
UPDATE_WRITES="$UPDATE_WRITES"
REDUCED_NUM="$REDUCED_NUM"
REDUCED_UPDATE_READS="$REDUCED_UPDATE_READS"
REDUCED_UPDATE_WRITES="$REDUCED_UPDATE_WRITES"

RUN_FULL_BASELINE="$RUN_FULL_BASELINE"
RUN_REDUCED_PROFILE="$RUN_REDUCED_PROFILE"
RUN_STRACE="$RUN_STRACE"
RUN_VMSTAT="$RUN_VMSTAT"
RUN_WCHAN="$RUN_WCHAN"

bash "$ROOT_DIR/tools/hash_a1_profile_breakdown.sh"
EOF_REPLAY
  chmod +x "$RUN_CMDS_SH"
}

append_summary_table() {
  local label="$1"
  local log_file="$2"
  local ops get95 get99 wr95 wr99
  ops="$(extract_ops_sec "$log_file")"
  read -r get95 get99 <<<"$(extract_get_p95_p99 "$log_file")"
  read -r wr95 wr99 <<<"$(extract_write_p95_p99 "$log_file")"

  {
    if ! grep -q "^| Stage |" "$SUMMARY_MD"; then
      echo "| Stage | ops/sec | get_p95 | get_p99 | write_p95 | write_p99 |"
      echo "|---|---:|---:|---:|---:|---:|"
    fi
    echo "| $label | ${ops:-N/A} | ${get95:-N/A} | ${get99:-N/A} | ${wr95:-N/A} | ${wr99:-N/A} |"
  } >> "$SUMMARY_MD"
}

append_counter_section() {
  local title="$1"
  local log_file="$2"
  {
    echo
    echo "### $title"
    echo
    echo "- compact.read.bytes: $(extract_counter_tail "$log_file" "compact.read.bytes")"
    echo "- compact.write.bytes: $(extract_counter_tail "$log_file" "compact.write.bytes")"
    echo "- numfiles.in.singlecompaction: $(extract_counter_tail "$log_file" "numfiles.in.singlecompaction")"
    echo "- db.flush.micros: $(extract_counter_tail "$log_file" "db.flush.micros")"
  } >> "$SUMMARY_MD"
}

append_detail_section() {
  local phase="$1"
  local log_file="$2"
  local wchan_file="$3"
  local futex_detail="$4"
  local strace_c="$5"

  {
    echo "## $phase"
    echo
    echo "- log: \`$log_file\`"
    echo "- wchan_top: $(summarize_wchan "$wchan_file")"
    echo "- futex_subtype: $(summarize_futex_detail "$futex_detail")"
    if [[ -f "$strace_c" ]]; then
      echo "- strace -f -c (top lines):"
      echo '```text'
      sed -n '1,12p' "$strace_c"
      echo '```'
    else
      echo "- strace -f -c: unavailable"
    fi
    if [[ -f "$PROFILE_DIR/${phase}.vmstat.log" ]]; then
      echo "- vmstat tail:"
      echo '```text'
      tail -n 8 "$PROFILE_DIR/${phase}.vmstat.log"
      echo '```'
    fi
    echo
  } >> "$DETAIL_MD"
}

run_full_baseline() {
  if [[ "$RUN_FULL_BASELINE" != "1" ]]; then
    return 0
  fi
  mkdir -p "$RUN_DIR/full_a1"
  (
    cd "$ROOT_DIR"
    ONLY_ANGLES=A1 \
    OUT_DIR="$RUN_DIR/full_a1" \
    python3 tools/patent_multiple_angles_bench.py > "$LOG_DIR/full_a1.log" 2>&1
  )
}

prepare_db() {
  rm -rf "$WORK_DIR/hash_medium_db"
  "$DB_BENCH" \
    "--benchmarks=filluniquerandommt" \
    "--num=$NUM" \
    "${COMMON_DB_ARGS[@]}" \
    > "$LOG_DIR/prepare.log" 2>&1
}

run_workload_phase() {
  run_with_optional_vmstat_and_wchan \
    "workload" \
    "$LOG_DIR/workload.log" \
    "$DB_BENCH" \
    "--benchmarks=resetstats,randommixupdputdel,stats" \
    "--num=$NUM" \
    "--numdistinct=$A1_NUMDISTINCT" \
    "--reads=$UPDATE_READS" \
    "--writes=$UPDATE_WRITES" \
    "--mix_updatepercent=32" \
    "--mix_putpercent=49" \
    "--mix_deletepercent=19" \
    "--mix_put_if_unique_readonly=true" \
    "--mix_delete_if_exists=true" \
    "${COMMON_DB_ARGS[@]}"
}

run_drain_phase() {
  run_with_optional_vmstat_and_wchan \
    "drain" \
    "$LOG_DIR/drain.log" \
    "$DB_BENCH" \
    "--benchmarks=waitforcompaction,stats" \
    "--use_existing_db=true" \
    "--num=$NUM" \
    "${COMMON_DB_ARGS[@]}"
}

run_reduced_profile() {
  if [[ "$RUN_REDUCED_PROFILE" != "1" ]]; then
    return 0
  fi

  rm -rf "$WORK_DIR/reduced_hash_medium_db"
  local reduced_common=("${COMMON_DB_ARGS[@]}")
  reduced_common[0]="--db=$WORK_DIR/reduced_hash_medium_db"

  "$DB_BENCH" \
    "--benchmarks=filluniquerandommt" \
    "--num=$REDUCED_NUM" \
    "${reduced_common[@]}" \
    > "$LOG_DIR/reduced_prepare.log" 2>&1

  "$DB_BENCH" \
    "--benchmarks=resetstats,randommixupdputdel,stats" \
    "--num=$REDUCED_NUM" \
    "--numdistinct=$REDUCED_NUM" \
    "--reads=$REDUCED_UPDATE_READS" \
    "--writes=$REDUCED_UPDATE_WRITES" \
    "--mix_updatepercent=32" \
    "--mix_putpercent=49" \
    "--mix_deletepercent=19" \
    "--mix_put_if_unique_readonly=true" \
    "--mix_delete_if_exists=true" \
    "${reduced_common[@]}" \
    > "$LOG_DIR/reduced_workload.log" 2>&1

  "$DB_BENCH" \
    "--benchmarks=waitforcompaction,stats" \
    "--use_existing_db=true" \
    "--num=$REDUCED_NUM" \
    "${reduced_common[@]}" \
    > "$LOG_DIR/reduced_drain.log" 2>&1

  run_strace_profiles \
    "reduced_workload" \
    "$DB_BENCH" \
    "--benchmarks=resetstats,randommixupdputdel,stats" \
    "--num=$REDUCED_NUM" \
    "--numdistinct=$REDUCED_NUM" \
    "--reads=$REDUCED_UPDATE_READS" \
    "--writes=$REDUCED_UPDATE_WRITES" \
    "--mix_updatepercent=32" \
    "--mix_putpercent=49" \
    "--mix_deletepercent=19" \
    "--mix_put_if_unique_readonly=true" \
    "--mix_delete_if_exists=true" \
    "${reduced_common[@]}"

  run_strace_profiles \
    "reduced_drain" \
    "$DB_BENCH" \
    "--benchmarks=waitforcompaction,stats" \
    "--use_existing_db=true" \
    "--num=$REDUCED_NUM" \
    "${reduced_common[@]}"
}

main() {
  echo "[INFO] out_dir=$OUT_DIR"
  echo "[INFO] db_bench=$DB_BENCH"

  write_replay_script

  run_full_baseline
  prepare_db
  run_workload_phase
  run_drain_phase
  run_reduced_profile

  write_summary_header
  append_summary_table "workload" "$LOG_DIR/workload.log"
  append_summary_table "drain(waitforcompaction)" "$LOG_DIR/drain.log"
  if [[ -f "$LOG_DIR/reduced_workload.log" ]]; then
    append_summary_table "reduced_workload" "$LOG_DIR/reduced_workload.log"
  fi
  if [[ -f "$LOG_DIR/reduced_drain.log" ]]; then
    append_summary_table "reduced_drain" "$LOG_DIR/reduced_drain.log"
  fi

  append_counter_section "Workload Counters" "$LOG_DIR/workload.log"
  append_counter_section "Drain Counters" "$LOG_DIR/drain.log"

  write_detail_header
  append_detail_section "workload" \
    "$LOG_DIR/workload.log" \
    "$PROFILE_DIR/workload.wchan.samples.log" \
    "$PROFILE_DIR/reduced_workload.futex.detail.log" \
    "$PROFILE_DIR/reduced_workload.strace.c.txt"
  append_detail_section "drain" \
    "$LOG_DIR/drain.log" \
    "$PROFILE_DIR/drain.wchan.samples.log" \
    "$PROFILE_DIR/reduced_drain.futex.detail.log" \
    "$PROFILE_DIR/reduced_drain.strace.c.txt"

  {
    echo "## Full Baseline"
    if [[ -f "$RUN_DIR/full_a1/multiple_angles_result.md" ]]; then
      echo
      echo "- baseline_result: \`$RUN_DIR/full_a1/multiple_angles_result.md\`"
      echo "- baseline_summary_tsv: \`$RUN_DIR/full_a1/multiple_angles_summary.tsv\`"
    else
      echo
      echo "- baseline was skipped or failed."
    fi
    echo
    echo "## Raw Artifacts"
    echo
    find "$OUT_DIR" -maxdepth 3 -type f | sed "s#^#- #"
  } >> "$DETAIL_MD"

  echo "[DONE]"
  echo "[DONE] summary=$SUMMARY_MD"
  echo "[DONE] detail=$DETAIL_MD"
}

main "$@"

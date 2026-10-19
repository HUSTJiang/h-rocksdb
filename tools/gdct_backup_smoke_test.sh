#!/usr/bin/env bash
# Runtime table-backup integration checks for the standalone GDCT simulator.
# Run: bash tools/gdct_backup_smoke_test.sh [path/to/gdct_simulation_bench]
# This intentionally keeps every fresh temporary database and log for inspection.
set -euo pipefail
ulimit -c 0

usage() {
  printf '%s\n' \
    "Usage: bash tools/gdct_backup_smoke_test.sh [benchmark_binary]" \
    "Default binary: build-debug/gdct_simulation_bench" \
    "Optional: GDCT_BACKUP_SMOKE_TIMEOUT_SECONDS=90 (per process)." \
    "All databases and logs are retained in a fresh /tmp directory."
}

if [[ ${1:-} == --help || ${1:-} == -h ]]; then
  usage
  exit 0
fi
if (( $# > 1 )); then
  usage >&2
  exit 2
fi

script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
repo_dir=$(cd -- "$script_dir/.." && pwd)
benchmark_binary=${1:-"$repo_dir/build-debug/gdct_simulation_bench"}
if [[ ! -x "$benchmark_binary" ]]; then
  printf 'Benchmark is not executable: %s\n' "$benchmark_binary" >&2
  printf '%s\n' 'Build it with: cmake --build build-debug --target gdct_simulation_bench -j2' >&2
  exit 2
fi
for command_name in python3 timeout mktemp; do
  if ! command -v "$command_name" >/dev/null 2>&1; then
    printf 'Required command is unavailable: %s\n' "$command_name" >&2
    exit 2
  fi
done
case_timeout=${GDCT_BACKUP_SMOKE_TIMEOUT_SECONDS:-90}
if [[ ! $case_timeout =~ ^[1-9][0-9]*$ ]]; then
  printf '%s\n' 'GDCT_BACKUP_SMOKE_TIMEOUT_SECONDS must be a positive integer.' >&2
  exit 2
fi

smoke_root=$(mktemp -d /tmp/gdct-backup-smoke.XXXXXX)
running_pid=
passed_cases=0
finish() {
  local exit_status=$?
  if [[ -n $running_pid ]] && kill -0 "$running_pid" 2>/dev/null; then
    kill "$running_pid" 2>/dev/null || true
    wait "$running_pid" 2>/dev/null || true
  fi
  printf 'Retained smoke artifacts: %s\n' "$smoke_root"
  return "$exit_status"
}
trap finish EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

common_args=(
  --mode=gdct
  --vanilla_workload_cf=delta
  --workload_model=table_active
  --table_assignment=contiguous
  --table_id_base=41
  --table_count=3
  --active_table_count=3
  --writer_threads_per_table=1
  --cuid_count=24
  --rows_per_cuid=512
  --update_rows_per_merge=64
  --late_writer_rows_per_merge=8
  --update_merge_rounds=2
  --scan_threads=0
  --value_size=64
  --get_sample_interval=64
  --report_interval_seconds=1
  --max_background_jobs=2
  --write_buffer_size=1048576
  --target_file_size_base=1048576
  --destroy_after=false
)
backup_args=(
  --backup_mode=local
  --backup_cf=default
  --backup_tables=41,43
  --backup_reference_max_bytes=67108864
  --backup_drain_timeout_ms=5000
)

fail_case() {
  printf 'FAIL %s: %s\n' "$case_name" "$1" >&2
  if [[ -f $case_dir/stderr.log ]]; then
    tail -n 35 -- "$case_dir/stderr.log" >&2
  fi
  exit 1
}

new_case() {
  case_name=$1
  case_dir="$smoke_root/$case_name"
  mkdir -- "$case_dir"
  printf 'RUN %s\n' "$case_name"
}

pass_case() {
  passed_cases=$((passed_cases + 1))
  printf 'PASS %s\n' "$case_name"
}

merge_benchmark_args() {
  # Cases override the shared workload defaults, but the benchmark deliberately
  # rejects duplicate flags. Merge here so each final CLI key is sent only once.
  local argument key
  local -A argument_index=()
  benchmark_args=()
  for argument in "${common_args[@]}" "--db_root=$case_dir/db" "$@"; do
    key=${argument%%=*}
    if [[ ${argument_index[$key]+present} ]]; then
      benchmark_args[${argument_index[$key]}]=$argument
    else
      argument_index[$key]=${#benchmark_args[@]}
      benchmark_args+=("$argument")
    fi
  done
}

run_benchmark() {
  merge_benchmark_args "$@"
  timeout --signal=TERM --kill-after=5s "${case_timeout}s" \
    "$benchmark_binary" "${benchmark_args[@]}" \
    >"$case_dir/stdout.json" 2>"$case_dir/stderr.log"
}

check_success_json() {
  python3 - "$case_dir/stdout.json" "$case_dir" "$1" "$2" "$3" "${4:-$2}" "${5:-all}" <<'PY'
import json
import pathlib
import sys

(result_path, case_dir, expected_mode, expected_cf, expected_tables,
 expected_restore_cf, expected_restore_tables) = sys.argv[1:]
with open(result_path, encoding="utf-8") as source:
    result = json.load(source)

def check(condition, message):
    if not condition:
        raise SystemExit("Backup smoke assertion failed: " + message)

for flag in ("backup_requested", "backup_triggered", "backup_verified"):
    check(result.get(flag) is True, flag + " must be true")
check(result.get("backup_mode") == expected_mode, "protection mode mismatch")
check(result.get("backup_cf") == expected_cf, "selected CF mismatch")
check(result.get("backup_tables") == expected_tables, "selected table IDs mismatch")
selected_tables = (result["table_count"] if expected_tables == "all"
                   else len(expected_tables.split(",")))
selected_cfs = 1
check(result.get("backup_target_count") == selected_tables * selected_cfs,
      "physical target count differs from the requested table/CF selection")
check(result.get("backup_restore_cf") == expected_restore_cf,
      "restore CF selection mismatch")
check(result.get("backup_restore_tables") == expected_restore_tables,
      "restore table selection mismatch")
restore_tables = (selected_tables if expected_restore_tables == "all"
                  else len(expected_restore_tables.split(",")))
restore_cfs = 1
check(result.get("backup_restore_target_count") == restore_tables * restore_cfs,
      "restored physical targets differ from the second selection")
check(result.get("backup_restore_entry_count") == result.get("backup_restore_reference_entries"),
      "restored entries differ from the selected snapshot reference")
check(0 <= result.get("backup_restore_entry_count", -1) <= result["backup_entry_count"],
      "restored entry count exceeds the backup")
if expected_restore_cf == expected_cf and expected_restore_tables == "all":
    check(result["backup_restore_entry_count"] == result["backup_entry_count"],
          "default restore must restore every backed-up entry")
else:
    check(result["backup_restore_entry_count"] > 0,
          "subset restore case must exercise nonempty data")
    check(result["backup_restore_target_count"] < result["backup_target_count"],
          "subset restore must exclude backed-up physical targets")
check(result.get("data_errors") == 0, "workload reported data errors")
check(isinstance(result.get("backup_status"), str) and result["backup_status"],
      "backup status must be present")
check(result.get("backup_trigger_inserted_rows", 0) > 0,
      "backup must run after business inserts, not at DB startup")
check(0 <= result.get("backup_trigger_completed_cuids", -1) < result["cuid_count"],
      "backup must be requested before the workload finishes")
for field in ("backup_reference_entries", "backup_snapshot_sequence",
              "backup_snapshot_csn", "backup_snapshot_xmin"):
    check(result.get(field, 0) > 0, field + " must be positive")
check(result.get("backup_entry_count") == result["backup_reference_entries"],
      "exported entry count differs from the reference snapshot")
check(result.get("backup_file_count", 0) > 0, "nonempty backup must contain an SST")
for field in ("backup_total_us", "backup_reference_scan_us", "backup_restore_us",
              "backup_verify_us", "backup_admission_wait_us",
              "backup_publication_wait_us", "backup_local_pause_us",
              "backup_publication_fence_us"):
    check(isinstance(result.get(field), (int, float)) and result[field] >= 0,
          field + " must be a nonnegative duration")

case_path = pathlib.Path(case_dir).resolve()
for field in ("backup_dir", "backup_restore_dir"):
    check(bool(result.get(field)), field + " must be present")
    path = pathlib.Path(result[field]).resolve()
    check(case_path in path.parents, field + " must stay inside this test case")
    check(path.is_dir(), field + " must exist")
check((pathlib.Path(result["backup_dir"]) / "BACKUP_META").is_file(),
      "completed backup metadata must exist")
check((pathlib.Path(result["backup_restore_dir"]) / "CURRENT").is_file(),
      "restored DB must exist")
print("  entries={backup_reference_entries}, S={backup_snapshot_sequence}, "
      "C={backup_snapshot_csn}, total_us={backup_total_us}, "
      "local_pause_us={backup_local_pause_us}".format(**result))
PY
}

check_empty_json() {
  python3 - "$case_dir/stdout.json" "$case_dir" "$1" "$2" <<'PY'
import json
import pathlib
import sys

result_path, case_dir, expected_mode, expected_tables = sys.argv[1:]
with open(result_path, encoding="utf-8") as source:
    result = json.load(source)

def check(condition, message):
    if not condition:
        raise SystemExit("Empty restore smoke assertion failed: " + message)

for flag in ("backup_requested", "backup_triggered", "backup_verified"):
    check(result.get(flag) is True, flag + " must be true")
check(result.get("backup_status") == "OK", "empty backup/restore failed")
check(result.get("backup_mode") == expected_mode, "protection mode mismatch")
check(result.get("backup_cf") == "default", "backup must cover default only")
check(result.get("backup_tables") == expected_tables, "backup selection mismatch")
check(result.get("backup_restore_cf") == "default", "restore must cover default only")
check(result.get("backup_restore_tables") == "43", "must restore the last table")
check(result.get("table_count") == result.get("non_empty_table_count") == 3,
      "all three configured tables must receive real business work")
check(result.get("completed_tables") == 3 and result.get("completed_cuids") == 24,
      "all table/CUID work must complete after releasing backup protection")
check(result.get("cuid_count") == 24 and result.get("active_table_count") == 1,
      "empty-boundary setup requires three sequential eight-CUID tables")
check(result.get("data_errors") == 0, "workload reported data errors")
# With contiguous assignment and one active table, the last table cannot
# receive writes before the first eight-CUID table has completed. Do not
# silently pass if a delayed requester misses the intended empty boundary.
check(0 <= result.get("backup_trigger_completed_cuids", -1) < 8,
      "request missed the first table's workload window")
check(0 < result.get("backup_trigger_inserted_rows", 0) <= 8 * 512,
      "request must follow first-table writes, before table 43 starts")
for field in ("backup_snapshot_sequence", "backup_snapshot_csn", "backup_snapshot_xmin"):
    check(result.get(field, 0) > 0, field + " must be positive")
check(result.get("backup_restore_target_count") == 1,
      "empty table must still record one restored physical target")
for field in ("backup_restore_reference_entries", "backup_restore_reference_bytes",
              "backup_restore_entry_count", "backup_restore_file_count"):
    check(result.get(field) == 0, field + " must be zero for empty table 43")
check(result.get("backup_entry_count") == result.get("backup_reference_entries"),
      "full backup entry count differs from its reference")
if expected_tables == "all":
    check(result.get("backup_target_count") == 3, "all backup must record three targets")
    check(result.get("backup_entry_count", 0) > 0 and result.get("backup_file_count", 0) > 0,
          "empty subset must come from an otherwise nonempty backup")
else:
    check(result.get("backup_target_count") == 1, "empty backup must record one target")
    for field in ("backup_entry_count", "backup_reference_entries",
                  "backup_reference_bytes", "backup_file_count"):
        check(result.get(field) == 0, field + " must be zero for an entirely empty backup")
case_path = pathlib.Path(case_dir).resolve()
for field in ("backup_dir", "backup_restore_dir"):
    check(bool(result.get(field)), field + " must be present")
    path = pathlib.Path(result[field]).resolve()
    check(case_path in path.parents and path.is_dir(), field + " must be a retained case directory")
check((pathlib.Path(result["backup_dir"]) / "BACKUP_META").is_file(),
      "even an empty backup must have completed metadata")
check((pathlib.Path(result["backup_restore_dir"]) / "CURRENT").is_file(),
      "empty restore must create and successfully reopen a real DB")
print("  backup_entries={backup_entry_count}, restore_entries={backup_restore_entry_count}, "
      "restore_targets={backup_restore_target_count}, completed_tables={completed_tables}".format(**result))
PY
}

run_success() {
  local protection=$1
  local selected_cf=$2
  local selector=$3
  shift 3
  new_case "${protection}_${selected_cf}_${selector//,/_}_auto"
  if ! run_benchmark "${backup_args[@]}" \
      "--backup_mode=$protection" "--backup_cf=$selected_cf" \
      "--backup_tables=$selector" --backup_cudesc=true \
      --backup_after_ms=100 --backup_jitter_ms=10 --backup_seed=7 "$@"; then
    fail_case 'benchmark failed or timed out'
  fi
  check_success_json "$protection" "$selected_cf" "$selector" || fail_case 'invalid result JSON'
  pass_case
}

# The simulator compares every restored KV with its separately scanned request
# snapshot, including the absence of unselected tables and column families.
for protection in local upstream; do
  run_success "$protection" default 41,43
  run_success "$protection" default all
done

# Back up default A/B/C, then independently restore only B.
for protection in local upstream; do
  for restore_cf in default; do
    new_case "${protection}_restore_${restore_cf}_subset"
    if ! run_benchmark "${backup_args[@]}" \
        "--backup_mode=$protection" --backup_cf=default --backup_tables=all \
        --backup_cudesc=true --cuid_count=48 --backup_after_ms=300 \
        --backup_jitter_ms=10 --backup_seed=7 \
        "--restore_cf=$restore_cf" --restore_tables=42; then
      fail_case 'second-stage subset restore failed or timed out'
    fi
    check_success_json "$protection" default all "$restore_cf" 42 || \
      fail_case 'invalid subset restore result JSON'
    pass_case
  done
done

# At the early request boundary only the first table has been written. Table
# 43 is empty then, but must receive and finish its real workload afterwards.
# Cover both an empty restore subset of a nonempty backup and an all-empty
# selected backup; neither case may be skipped merely because there is no SST.
for protection in local upstream; do
  for selector in all 43; do
    new_case "${protection}_empty_restore_from_${selector}"
    if ! run_benchmark "${backup_args[@]}" \
        "--backup_mode=$protection" --backup_cf=default "--backup_tables=$selector" \
        --backup_cudesc=true --active_table_count=1 --cuid_count=24 \
        --backup_after_ms=1 --restore_cf=default --restore_tables=43; then
      fail_case 'empty-boundary backup/restore failed or timed out'
    fi
    check_empty_json "$protection" "$selector" || fail_case 'invalid empty-boundary result JSON'
    pass_case
  done
done

# Exercise user scans plus nested late-writer transactions while small buffers
# force flush/compaction activity. These are correctness checks, not benchmarks
# of production GaussDB's reader registry or GDCT background pruning.
for protection in local upstream; do
  new_case "${protection}_default_scanners"
  if ! run_benchmark "${backup_args[@]}" \
      "--backup_mode=$protection" --backup_cf=default --backup_tables=all \
      --backup_cudesc=true --backup_after_ms=100 --backup_jitter_ms=10 \
      --backup_seed=7 --scan_threads=2 --scans_per_cuid=4 \
      --write_buffer_size=65536 --target_file_size_base=65536; then
    fail_case 'scanner/flush workload failed or timed out'
  fi
  check_success_json "$protection" default all || fail_case 'invalid scanner result JSON'
  pass_case
done

# Create the request only after the benchmark has announced that its runtime
# requester is ready. A larger workload keeps this test independent of startup
# duration; no startup Snapshot or preexisting request is accepted.
new_case upstream_default_manual
trigger_file="$case_dir/request.backup"
merge_benchmark_args "${backup_args[@]}" --backup_mode=upstream --backup_cf=default \
  --backup_tables=41,43 --backup_cudesc=true --cuid_count=96 \
  "--backup_trigger_file=$trigger_file"
timeout --signal=TERM --kill-after=5s "${case_timeout}s" \
  "$benchmark_binary" "${benchmark_args[@]}" \
  >"$case_dir/stdout.json" 2>"$case_dir/stderr.log" &
running_pid=$!
ready_deadline=$((SECONDS + 20))
while ! grep -q 'BACKUP_REQUEST_READY' "$case_dir/stderr.log" 2>/dev/null; do
  kill -0 "$running_pid" 2>/dev/null || fail_case 'benchmark exited before request readiness'
  (( SECONDS < ready_deadline )) || fail_case 'timed out waiting for request readiness'
  sleep 0.01
done
sleep 0.05
touch -- "$trigger_file"
if ! wait "$running_pid"; then
  running_pid=
  fail_case 'manual request failed or timed out'
fi
running_pid=
check_success_json upstream default 41,43 || fail_case 'invalid manual-request result JSON'
pass_case

new_case backup_off
if ! run_benchmark --backup_mode=off --cuid_count=3 --rows_per_cuid=64 \
    --update_rows_per_merge=8; then
  fail_case 'backup-off control failed'
fi
python3 - "$case_dir/stdout.json" <<'PY'
import json
import sys
with open(sys.argv[1], encoding="utf-8") as source:
    result = json.load(source)
assert result["data_errors"] == 0, "backup-off workload failed"
assert result["backup_requested"] is False, "backup-off requested a backup"
assert result["backup_triggered"] is False, "backup-off acquired a snapshot"
assert result["backup_verified"] is False, "backup-off reports a restoration"
PY
pass_case

# Deliberately fail after acquiring the request-scoped protection. Completion
# of all business CUIDs checks that the failure releases writer admission and
# the local publication gate instead of leaving the workload blocked.
new_case reference_limit_cleanup
exit_status=0
run_benchmark "${backup_args[@]}" --backup_reference_max_bytes=1 \
  --backup_after_ms=100 || exit_status=$?
(( exit_status != 0 && exit_status != 124 && exit_status != 137 )) || \
  fail_case "expected reference-limit failure, got $exit_status"
python3 - "$case_dir/stdout.json" <<'PY'
import json
import sys
with open(sys.argv[1], encoding="utf-8") as source:
    result = json.load(source)
assert result["backup_requested"] is True, "request was silently disabled"
assert result["backup_triggered"] is True, "failure preceded request acquisition"
assert result["backup_verified"] is False, "failed reference scan reports success"
assert result["backup_status"], "missing reference-limit diagnostic"
assert result["data_errors"] == 0, "backup failure broke business writes"
assert result["completed_cuids"] == result["cuid_count"], "writer admission leaked"
PY
pass_case

run_invalid() {
  local name=$1
  shift
  new_case "invalid_$name"
  local exit_status=0
  run_benchmark "${backup_args[@]}" "$@" || exit_status=$?
  (( exit_status != 0 && exit_status != 124 && exit_status != 137 )) || \
    fail_case "expected immediate nonzero rejection, got $exit_status"
  [[ ! -e $case_dir/db ]] || fail_case 'invalid arguments reached DB creation'
  [[ -s $case_dir/stderr.log ]] || fail_case 'missing rejection diagnostic'
  pass_case
}

run_invalid protection --backup_mode=invalid
run_invalid column_family --backup_cf=invalid
run_invalid backup_delta --backup_cf=delta
run_invalid backup_index --backup_cf=index
run_invalid backup_both --backup_cf=both
run_invalid missing_column_family --backup_cf=
run_invalid empty_tables --backup_tables=
run_invalid duplicate_tables --backup_tables=41,41
run_invalid unknown_table --backup_tables=40
run_invalid overflow_table --backup_tables=4294967296
run_invalid overflow_catalog_id --table_id_base=4294967337
run_invalid overflow_catalog_count --table_count=4294967299
run_invalid negative_table --backup_tables=-1
run_invalid malformed_table --backup_tables=41oops
run_invalid trailing_separator --backup_tables=41,
run_invalid malformed_delay --backup_after_ms=20oops
run_invalid negative_delay --backup_after_ms=-1
run_invalid negative_jitter --backup_jitter_ms=-1
run_invalid invalid_bool --backup_cudesc=maybe
run_invalid missing_cudesc --backup_cf=default --backup_cudesc=false
run_invalid zero_reference_limit --backup_reference_max_bytes=0
run_invalid unknown_option --backup_unknown=1
run_invalid option_without_equals --backup_after_ms
run_invalid unsupported_workload_cf --vanilla_workload_cf=default
run_invalid multiple_modes --mode=all
run_invalid unsupported_mode --mode=unknown
run_invalid conflicting_trigger --backup_after_ms=20 \
  "--backup_trigger_file=$smoke_root/unused-request"
run_invalid restore_cf --restore_cf=invalid
run_invalid empty_restore_cf --restore_cf=
run_invalid unsupported_restore_delta --restore_cf=delta
run_invalid unsupported_restore_index --restore_cf=index
run_invalid unsupported_restore_both --restore_cf=both
run_invalid empty_restore_tables --restore_tables=
run_invalid duplicate_restore_tables --restore_tables=41,41
run_invalid unbacked_restore_table --restore_tables=42
run_invalid unknown_restore_table --restore_tables=40
run_invalid overflow_restore_table --restore_tables=4294967296
run_invalid malformed_restore_table --restore_tables=41oops
run_invalid trailing_restore_separator --restore_tables=41,
run_invalid unknown_restore_option --restore_unknown=1
run_invalid restore_without_equals --restore_tables

new_case invalid_preexisting_trigger
trigger_file="$case_dir/already-requested.backup"
touch -- "$trigger_file"
exit_status=0
run_benchmark "${backup_args[@]}" \
  "--backup_trigger_file=$trigger_file" || exit_status=$?
(( exit_status != 0 && exit_status != 124 && exit_status != 137 )) || \
  fail_case "expected preexisting-trigger rejection, got $exit_status"
[[ ! -e $case_dir/db ]] || fail_case 'preexisting trigger reached DB creation'
pass_case

# The simulator must reject an existing source directory without deleting its
# content, even though historical non-backup benchmark runs were destructive.
new_case invalid_existing_source
mkdir -p -- "$case_dir/db/gdct"
sentinel_file="$case_dir/db/gdct/KEEP_THIS_FILE"
printf '%s\n' 'existing source must remain untouched' >"$sentinel_file"
exit_status=0
run_benchmark "${backup_args[@]}" || exit_status=$?
(( exit_status != 0 && exit_status != 124 && exit_status != 137 )) || \
  fail_case "expected existing-source rejection, got $exit_status"
[[ -f $sentinel_file ]] || fail_case 'existing source sentinel was deleted'
[[ $(<"$sentinel_file") == 'existing source must remain untouched' ]] || \
  fail_case 'existing source sentinel was overwritten'
[[ ! -e $case_dir/db/gdct/CURRENT ]] || fail_case 'existing source was opened'
pass_case

# A missed request is an error, not permission to take a replacement Snapshot
# after the workload has stopped. This should finish without waiting 60 seconds.
new_case missed_runtime_window
exit_status=0
case_timeout=20 run_benchmark "${backup_args[@]}" --backup_after_ms=60000 \
  --cuid_count=3 --rows_per_cuid=64 --update_rows_per_merge=8 || exit_status=$?
(( exit_status != 0 && exit_status != 124 && exit_status != 137 )) || \
  fail_case "expected missed-window failure, got $exit_status"
python3 - "$case_dir/stdout.json" <<'PY'
import json
import sys
with open(sys.argv[1], encoding="utf-8") as source:
    result = json.load(source)
assert result["backup_requested"] is True, "request was silently disabled"
assert result["backup_triggered"] is False, "backup ran after the business window"
assert result["backup_verified"] is False, "missed request reports success"
assert result["backup_status"], "missing missed-window diagnostic"
PY
pass_case

printf 'All %s GDCT runtime backup smoke cases passed.\n' "$passed_cases"

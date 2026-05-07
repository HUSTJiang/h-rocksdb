#!/usr/bin/env bash

set -euo pipefail

ROOT_DIR="$(cd "$(dirname "$0")/.." && pwd)"
DB_BENCH="${DB_BENCH:-$ROOT_DIR/build/db_bench}"
PROFILE_NAME="${PROFILE_NAME:-large}"
RUN_TAG="$PROFILE_NAME"
OUT_DIR=""
SUMMARY_ONLY=0

SEEDS_CSV="${SEEDS_CSV:-12345}"
THREADS_CSV="${THREADS_CSV:-4}"
HASH_FANOUTS_CSV="${HASH_FANOUTS_CSV:-4}"
NUM_LEVELS_CSV="${NUM_LEVELS_CSV:-4}"
HASH_FILTER_CAPACITIES_CSV="${HASH_FILTER_CAPACITIES_CSV:-4096,16384,65536}"

NUM="${NUM:-3125000}"
KEY_SIZE="${KEY_SIZE:-74}"
VALUE_SIZE="${VALUE_SIZE:-12}"
TARGET_FILE_SIZE_BASE="${TARGET_FILE_SIZE_BASE:-4194304}"
TOTAL_MEMTABLE_MULTIPLIER="${TOTAL_MEMTABLE_MULTIPLIER:-8}"
LEVEL0_FILE_NUM_COMPACTION_TRIGGER="${LEVEL0_FILE_NUM_COMPACTION_TRIGGER:-4}"
MAX_BACKGROUND_JOBS="${MAX_BACKGROUND_JOBS:-8}"
MAX_BACKGROUND_COMPACTIONS="${MAX_BACKGROUND_COMPACTIONS:-6}"
NUM_LOW_PRI_THREADS="${NUM_LOW_PRI_THREADS:-6}"
NUM_HIGH_PRI_THREADS="${NUM_HIGH_PRI_THREADS:-2}"
SUBCOMPACTIONS="${SUBCOMPACTIONS:-4}"
UPDATE_READS="${UPDATE_READS:-750000}"
UPDATE_WRITES="${UPDATE_WRITES:-750000}"
READS="${READS:-750000}"

PHASES=(load update settle read)
BASE_GROUPS=(leveling hash_nofilter)

usage() {
  cat <<EOF
Usage:
  $(basename "$0") [options] [out_dir]
  $(basename "$0") --summary-only <out_dir>

Examples:
  $(basename "$0")
  $(basename "$0") /tmp/hash_large_test/run_01
  $(basename "$0") --fanouts-csv 4 --num-levels-csv 3 --threads-csv 1
  $(basename "$0") --summary-only /tmp/hash_large_test/run_01

Options:
  -h, --help                    Show this message.
  --summary-only                Rebuild summary.tsv / summary.md from logs.
  --seeds-csv CSV               Override SEEDS_CSV.
  --threads-csv CSV             Override THREADS_CSV.
  --fanouts-csv CSV             Override HASH_FANOUTS_CSV.
  --num-levels-csv CSV          Override NUM_LEVELS_CSV.
  --capacities-csv CSV          Override HASH_FILTER_CAPACITIES_CSV.

Environment overrides:
  DB_BENCH
  NUM
  KEY_SIZE
  VALUE_SIZE
  TARGET_FILE_SIZE_BASE
  TOTAL_MEMTABLE_MULTIPLIER
  LEVEL0_FILE_NUM_COMPACTION_TRIGGER
  MAX_BACKGROUND_JOBS
  MAX_BACKGROUND_COMPACTIONS
  NUM_LOW_PRI_THREADS
  NUM_HIGH_PRI_THREADS
  SUBCOMPACTIONS
  UPDATE_READS
  UPDATE_WRITES
  READS
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    -h|--help)
      usage
      exit 0
      ;;
    --summary-only)
      SUMMARY_ONLY=1
      shift
      ;;
    --summary-only=*)
      SUMMARY_ONLY=1
      OUT_DIR="${1#*=}"
      shift
      ;;
    --seeds-csv)
      SEEDS_CSV="$2"
      shift 2
      ;;
    --seeds-csv=*)
      SEEDS_CSV="${1#*=}"
      shift
      ;;
    --threads-csv)
      THREADS_CSV="$2"
      shift 2
      ;;
    --threads-csv=*)
      THREADS_CSV="${1#*=}"
      shift
      ;;
    --fanouts-csv)
      HASH_FANOUTS_CSV="$2"
      shift 2
      ;;
    --fanouts-csv=*)
      HASH_FANOUTS_CSV="${1#*=}"
      shift
      ;;
    --num-levels-csv)
      NUM_LEVELS_CSV="$2"
      shift 2
      ;;
    --num-levels-csv=*)
      NUM_LEVELS_CSV="${1#*=}"
      shift
      ;;
    --capacities-csv)
      HASH_FILTER_CAPACITIES_CSV="$2"
      shift 2
      ;;
    --capacities-csv=*)
      HASH_FILTER_CAPACITIES_CSV="${1#*=}"
      shift
      ;;
    -*)
      echo "Unknown option: $1" >&2
      usage
      exit 1
      ;;
    *)
      if [[ -n "$OUT_DIR" ]]; then
        echo "Unexpected argument: $1" >&2
        usage
        exit 1
      fi
      OUT_DIR="$1"
      shift
      ;;
  esac
done

OUT_DIR="${OUT_DIR:-/tmp/hash_large_test/${RUN_TAG}_$(date +%Y%m%d_%H%M%S)}"

require_positive_int() {
  local name="$1"
  local value="$2"
  if ! [[ "$value" =~ ^[1-9][0-9]*$ ]]; then
    echo "$name must be a positive integer: $value" >&2
    exit 1
  fi
}

is_power_of_two() {
  local value="$1"
  (( value > 1 && (value & (value - 1)) == 0 ))
}

validate_hash_fanout() {
  local fanout="$1"
  if ! is_power_of_two "$fanout"; then
    echo "hash fanout must be a power of two greater than 1: $fanout" >&2
    exit 1
  fi
  if (( TOTAL_MEMTABLE_MULTIPLIER % fanout != 0 )); then
    echo "TOTAL_MEMTABLE_MULTIPLIER=$TOTAL_MEMTABLE_MULTIPLIER must be divisible by fanout=$fanout" >&2
    exit 1
  fi
  if (( TOTAL_MEMTABLE_MULTIPLIER / fanout < 2 )); then
    echo "fanout=$fanout would require max_write_buffer_number < 2 with TOTAL_MEMTABLE_MULTIPLIER=$TOTAL_MEMTABLE_MULTIPLIER" >&2
    exit 1
  fi
}

require_positive_int "NUM" "$NUM"
require_positive_int "KEY_SIZE" "$KEY_SIZE"
require_positive_int "VALUE_SIZE" "$VALUE_SIZE"
require_positive_int "TARGET_FILE_SIZE_BASE" "$TARGET_FILE_SIZE_BASE"
require_positive_int "TOTAL_MEMTABLE_MULTIPLIER" "$TOTAL_MEMTABLE_MULTIPLIER"
require_positive_int "LEVEL0_FILE_NUM_COMPACTION_TRIGGER" "$LEVEL0_FILE_NUM_COMPACTION_TRIGGER"
require_positive_int "MAX_BACKGROUND_JOBS" "$MAX_BACKGROUND_JOBS"
require_positive_int "MAX_BACKGROUND_COMPACTIONS" "$MAX_BACKGROUND_COMPACTIONS"
require_positive_int "NUM_LOW_PRI_THREADS" "$NUM_LOW_PRI_THREADS"
require_positive_int "NUM_HIGH_PRI_THREADS" "$NUM_HIGH_PRI_THREADS"
require_positive_int "SUBCOMPACTIONS" "$SUBCOMPACTIONS"
require_positive_int "UPDATE_READS" "$UPDATE_READS"
require_positive_int "UPDATE_WRITES" "$UPDATE_WRITES"
require_positive_int "READS" "$READS"

IFS=',' read -r -a SEEDS <<< "$SEEDS_CSV"
IFS=',' read -r -a THREADS <<< "$THREADS_CSV"
IFS=',' read -r -a HASH_FANOUTS <<< "$HASH_FANOUTS_CSV"
IFS=',' read -r -a NUM_LEVELS <<< "$NUM_LEVELS_CSV"
IFS=',' read -r -a HASH_FILTER_CAPACITIES <<< "$HASH_FILTER_CAPACITIES_CSV"

if [[ "$SUMMARY_ONLY" -eq 0 ]]; then
  for seed in "${SEEDS[@]}"; do
    require_positive_int "seed" "$seed"
  done
fi

for thread_count in "${THREADS[@]}"; do
  require_positive_int "thread count" "$thread_count"
done

for fanout in "${HASH_FANOUTS[@]}"; do
  require_positive_int "hash fanout" "$fanout"
  validate_hash_fanout "$fanout"
done

for num_levels in "${NUM_LEVELS[@]}"; do
  require_positive_int "num_levels" "$num_levels"
  if (( num_levels < 2 )); then
    echo "num_levels must be at least 2: $num_levels" >&2
    exit 1
  fi
done

for capacity in "${HASH_FILTER_CAPACITIES[@]}"; do
  require_positive_int "hash filter capacity" "$capacity"
done

if [[ "$SUMMARY_ONLY" -eq 0 && ! -x "$DB_BENCH" ]]; then
  echo "db_bench not found or not executable: $DB_BENCH" >&2
  exit 1
fi

if [[ "$SUMMARY_ONLY" -eq 1 && ! -d "$OUT_DIR/logs" ]]; then
  echo "logs directory not found: $OUT_DIR/logs" >&2
  exit 1
fi

mkdir -p "$OUT_DIR/logs"

write_run_config() {
  cat > "$OUT_DIR/run_config.env" <<EOF
PROFILE_NAME=$PROFILE_NAME
DB_BENCH=$DB_BENCH
SEEDS_CSV=$SEEDS_CSV
THREADS_CSV=$THREADS_CSV
HASH_FANOUTS_CSV=$HASH_FANOUTS_CSV
NUM_LEVELS_CSV=$NUM_LEVELS_CSV
HASH_FILTER_CAPACITIES_CSV=$HASH_FILTER_CAPACITIES_CSV
NUM=$NUM
KEY_SIZE=$KEY_SIZE
VALUE_SIZE=$VALUE_SIZE
TARGET_FILE_SIZE_BASE=$TARGET_FILE_SIZE_BASE
TOTAL_MEMTABLE_MULTIPLIER=$TOTAL_MEMTABLE_MULTIPLIER
LEVEL0_FILE_NUM_COMPACTION_TRIGGER=$LEVEL0_FILE_NUM_COMPACTION_TRIGGER
MAX_BACKGROUND_JOBS=$MAX_BACKGROUND_JOBS
MAX_BACKGROUND_COMPACTIONS=$MAX_BACKGROUND_COMPACTIONS
NUM_LOW_PRI_THREADS=$NUM_LOW_PRI_THREADS
NUM_HIGH_PRI_THREADS=$NUM_HIGH_PRI_THREADS
SUBCOMPACTIONS=$SUBCOMPACTIONS
UPDATE_READS=$UPDATE_READS
UPDATE_WRITES=$UPDATE_WRITES
READS=$READS
EOF
}

db_path_for() {
  local seed="$1"
  local fanout="$2"
  local num_levels="$3"
  local thread_count="$4"
  local group="$5"
  local capacity="$6"
  printf '%s/db_seed_%s_f%s_l%s_t%s_c%s_%s\n' \
    "$OUT_DIR" "$seed" "$fanout" "$num_levels" "$thread_count" "$capacity" "$group"
}

log_path_for() {
  local seed="$1"
  local fanout="$2"
  local num_levels="$3"
  local thread_count="$4"
  local capacity="$5"
  local group="$6"
  local phase="$7"
  printf '%s/logs/seed_%s_f%s_l%s_t%s_c%s_%s_%s.log\n' \
    "$OUT_DIR" "$seed" "$fanout" "$num_levels" "$thread_count" "$capacity" "$group" "$phase"
}

run_bench() {
  local log_path="$1"
  shift
  echo "+ $*" > "${log_path}.cmd"
  "$@" > "$log_path" 2>&1
}

append_common_args() {
  local fanout="$1"
  local num_levels="$2"
  local max_bytes_for_level_base=$(( fanout * TARGET_FILE_SIZE_BASE ))

  BENCH_ARGS=(
    --num="$NUM"
    --key_size="$KEY_SIZE"
    --value_size="$VALUE_SIZE"
    --num_levels="$num_levels"
    --compression_type=none
    --target_file_size_base="$TARGET_FILE_SIZE_BASE"
    --stats_interval_seconds=0
    --statistics
    --level0_file_num_compaction_trigger="$LEVEL0_FILE_NUM_COMPACTION_TRIGGER"
    --max_bytes_for_level_base="$max_bytes_for_level_base"
    --max_bytes_for_level_multiplier="$fanout"
    --max_background_jobs="$MAX_BACKGROUND_JOBS"
    --max_background_compactions="$MAX_BACKGROUND_COMPACTIONS"
    --num_low_pri_threads="$NUM_LOW_PRI_THREADS"
    --num_high_pri_threads="$NUM_HIGH_PRI_THREADS"
    --subcompactions="$SUBCOMPACTIONS"
  )
}

append_phase_args() {
  local phase="$1"
  local thread_count="$2"

  case "$phase" in
    load)
      BENCH_ARGS+=(--benchmarks=fillseq,waitforcompaction)
      ;;
    update)
      BENCH_ARGS+=(
        --benchmarks=resetstats,updaterandom,stats
        --use_existing_db=true
        --reads="$UPDATE_READS"
        --writes="$UPDATE_WRITES"
        --threads="$thread_count"
      )
      ;;
    settle)
      BENCH_ARGS+=(
        --benchmarks=resetstats,waitforcompaction,stats
        --use_existing_db=true
      )
      ;;
    read)
      BENCH_ARGS+=(
        --benchmarks=resetstats,readrandom,stats
        --use_existing_db=true
        --reads="$READS"
        --threads="$thread_count"
      )
      ;;
    *)
      echo "Unknown phase: $phase" >&2
      exit 1
      ;;
  esac
}

append_group_args() {
  local group="$1"
  local fanout="$2"
  local capacity="$3"
  local level_wb="$TARGET_FILE_SIZE_BASE"
  local level_max_wb="$TOTAL_MEMTABLE_MULTIPLIER"
  local hash_wb=$(( fanout * TARGET_FILE_SIZE_BASE ))
  local hash_max_wb=$(( TOTAL_MEMTABLE_MULTIPLIER / fanout ))

  case "$group" in
    leveling)
      BENCH_ARGS+=(
        --write_buffer_size="$level_wb"
        --max_write_buffer_number="$level_max_wb"
      )
      ;;
    hash_nofilter)
      BENCH_ARGS+=(
        --num_column_families=2
        --num_hot_column_families=2
        --column_family_distribution=0,100
        --index_column_family_name=index
        --write_buffer_size="$hash_wb"
        --max_write_buffer_number="$hash_max_wb"
        --hash_fanout="$fanout"
      )
      ;;
    hash_filter)
      BENCH_ARGS+=(
        --num_column_families=2
        --num_hot_column_families=2
        --column_family_distribution=0,100
        --index_column_family_name=index
        --write_buffer_size="$hash_wb"
        --max_write_buffer_number="$hash_max_wb"
        --hash_fanout="$fanout"
        --hash_cuckoo_filter_enabled
        --hash_cuckoo_filter_capacity="$capacity"
      )
      ;;
    *)
      echo "Unknown group: $group" >&2
      exit 1
      ;;
  esac
}

run_case_phase() {
  local seed="$1"
  local fanout="$2"
  local num_levels="$3"
  local thread_count="$4"
  local group="$5"
  local capacity="$6"
  local phase="$7"
  local db_path
  local log_path

  db_path="$(db_path_for "$seed" "$fanout" "$num_levels" "$thread_count" "$group" "$capacity")"
  log_path="$(log_path_for "$seed" "$fanout" "$num_levels" "$thread_count" "$capacity" "$group" "$phase")"

  append_common_args "$fanout" "$num_levels"
  append_phase_args "$phase" "$thread_count"
  append_group_args "$group" "$fanout" "$capacity"

  run_bench "$log_path" "$DB_BENCH" "${BENCH_ARGS[@]}" --seed="$seed" --db="$db_path"
}

generate_summaries() {
  HCCL_PROFILE_NAME="$PROFILE_NAME" \
  HCCL_DB_BENCH="$DB_BENCH" \
  HCCL_NUM="$NUM" \
  HCCL_KEY_SIZE="$KEY_SIZE" \
  HCCL_VALUE_SIZE="$VALUE_SIZE" \
  HCCL_TARGET_FILE_SIZE_BASE="$TARGET_FILE_SIZE_BASE" \
  HCCL_TOTAL_MEMTABLE_MULTIPLIER="$TOTAL_MEMTABLE_MULTIPLIER" \
  HCCL_LEVEL0_FILE_NUM_COMPACTION_TRIGGER="$LEVEL0_FILE_NUM_COMPACTION_TRIGGER" \
  HCCL_MAX_BACKGROUND_JOBS="$MAX_BACKGROUND_JOBS" \
  HCCL_MAX_BACKGROUND_COMPACTIONS="$MAX_BACKGROUND_COMPACTIONS" \
  HCCL_NUM_LOW_PRI_THREADS="$NUM_LOW_PRI_THREADS" \
  HCCL_NUM_HIGH_PRI_THREADS="$NUM_HIGH_PRI_THREADS" \
  HCCL_SUBCOMPACTIONS="$SUBCOMPACTIONS" \
  HCCL_UPDATE_READS="$UPDATE_READS" \
  HCCL_UPDATE_WRITES="$UPDATE_WRITES" \
  HCCL_READS="$READS" \
  python3 - "$OUT_DIR" <<'PY'
import csv
import math
import os
import re
import statistics
import sys
from collections import defaultdict
from pathlib import Path


DETAIL_COLUMNS = [
    "seed",
    "group",
    "workload",
    "threads",
    "fanout",
    "num_levels",
    "capacity",
    "ops_sec",
    "micros_op",
    "loaded_partitions",
    "loaded_entries",
    "loaded_mb",
    "insert_attempts",
    "overflow_drops",
    "overflow_drop_ratio",
    "filter_queries",
    "filter_hit",
    "filter_miss",
    "filter_overflow_miss",
    "filter_unavailable",
    "compaction_rebuild_requests",
    "filter_hit_rate",
    "partition_count",
    "calc_filter_bytes",
    "calc_filter_mb",
]

SUMMARY_COLUMNS = [
    "group",
    "workload",
    "threads",
    "fanout",
    "num_levels",
    "capacity",
    "seed_count",
    "ops_sec",
    "micros_op",
    "loaded_partitions",
    "loaded_entries",
    "loaded_mb",
    "insert_attempts",
    "overflow_drops",
    "overflow_drop_ratio",
    "filter_queries",
    "filter_hit",
    "filter_miss",
    "filter_overflow_miss",
    "filter_unavailable",
    "compaction_rebuild_requests",
    "filter_hit_rate",
    "partition_count",
    "calc_filter_bytes",
    "calc_filter_mb",
]

GROUP_ORDER = {"leveling": 0, "hash_nofilter": 1, "hash_filter": 2}
META_RE = re.compile(
    r"^seed_(?P<seed>[^_]+)_f(?P<fanout>\d+)_l(?P<num_levels>\d+)_t(?P<threads>\d+)"
    r"_c(?P<capacity>\d+)_(?P<group>leveling|hash_nofilter|hash_filter)"
    r"_(?P<phase>load|update|settle|read)\.log$"
)


def load_config(config_path: Path):
    config = {
        "PROFILE_NAME": os.environ.get("HCCL_PROFILE_NAME", "large"),
        "DB_BENCH": os.environ.get("HCCL_DB_BENCH", ""),
        "NUM": os.environ.get("HCCL_NUM", ""),
        "KEY_SIZE": os.environ.get("HCCL_KEY_SIZE", ""),
        "VALUE_SIZE": os.environ.get("HCCL_VALUE_SIZE", ""),
        "TARGET_FILE_SIZE_BASE": os.environ.get("HCCL_TARGET_FILE_SIZE_BASE", ""),
        "TOTAL_MEMTABLE_MULTIPLIER": os.environ.get("HCCL_TOTAL_MEMTABLE_MULTIPLIER", ""),
        "LEVEL0_FILE_NUM_COMPACTION_TRIGGER": os.environ.get(
            "HCCL_LEVEL0_FILE_NUM_COMPACTION_TRIGGER", ""
        ),
        "MAX_BACKGROUND_JOBS": os.environ.get("HCCL_MAX_BACKGROUND_JOBS", ""),
        "MAX_BACKGROUND_COMPACTIONS": os.environ.get("HCCL_MAX_BACKGROUND_COMPACTIONS", ""),
        "NUM_LOW_PRI_THREADS": os.environ.get("HCCL_NUM_LOW_PRI_THREADS", ""),
        "NUM_HIGH_PRI_THREADS": os.environ.get("HCCL_NUM_HIGH_PRI_THREADS", ""),
        "SUBCOMPACTIONS": os.environ.get("HCCL_SUBCOMPACTIONS", ""),
        "UPDATE_READS": os.environ.get("HCCL_UPDATE_READS", ""),
        "UPDATE_WRITES": os.environ.get("HCCL_UPDATE_WRITES", ""),
        "READS": os.environ.get("HCCL_READS", ""),
    }
    if not config_path.exists():
        return config

    for line in config_path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        config[key] = value
    return config


def parse_bench_metrics(text: str, bench_name: str):
    pattern = re.compile(
        r"^\s*"
        + re.escape(bench_name)
        + r"\s*:\s*([0-9.]+)\s+micros/op\s+([0-9.]+)\s+ops/sec\b",
        re.MULTILINE,
    )
    match = pattern.search(text)
    if not match:
        raise ValueError(f"Could not find benchmark line for {bench_name}")
    micros_op = float(match.group(1))
    ops_sec = float(match.group(2))
    return micros_op, ops_sec


def parse_optional_match(text: str, pattern: str, cast=int):
    match = re.search(pattern, text, re.MULTILINE)
    if not match:
        return None
    values = []
    for group in match.groups():
        values.append(cast(group))
    return values


def parse_hash_filter_stats(text: str, group: str):
    defaults = {
        "loaded_partitions": 0,
        "loaded_entries": 0,
        "loaded_mb": 0.0,
        "insert_attempts": 0,
        "overflow_drops": 0,
        "overflow_drop_ratio": 0.0,
        "filter_queries": 0,
        "filter_hit": 0,
        "filter_miss": 0,
        "filter_overflow_miss": 0,
        "filter_unavailable": 0,
        "compaction_rebuild_requests": 0,
        "filter_hit_rate": None,
    }
    if group != "hash_filter":
        return defaults

    loaded = parse_optional_match(
        text,
      r"Loaded hash routing filters and bucket miss bitset \(current version, approx in-memory\):\s+"
        r"([0-9]+) partitions / ([0-9]+) entries / ([0-9.]+) MB",
        cast=float,
    )
    inserts = parse_optional_match(
        text,
        r"Hash filter insert attempts:\s+([0-9]+) \(overflow drops ([0-9]+)\)",
    )
    probes = parse_optional_match(
        text,
        r"Hash filter probes:\s+([0-9]+) \(hit ([0-9]+), miss ([0-9]+), "
        r"overflow miss ([0-9]+), unavailable ([0-9]+)\)",
    )
    rebuilds = parse_optional_match(
        text,
        r"Hash filter compaction rebuild requests:\s+([0-9]+)",
    )

    if loaded:
        defaults["loaded_partitions"] = int(loaded[0])
        defaults["loaded_entries"] = int(loaded[1])
        defaults["loaded_mb"] = float(loaded[2])

    if inserts:
        defaults["insert_attempts"] = int(inserts[0])
        defaults["overflow_drops"] = int(inserts[1])
        if defaults["insert_attempts"]:
            defaults["overflow_drop_ratio"] = (
                100.0 * defaults["overflow_drops"] / defaults["insert_attempts"]
            )

    if probes:
        defaults["filter_queries"] = int(probes[0])
        defaults["filter_hit"] = int(probes[1])
        defaults["filter_miss"] = int(probes[2])
        defaults["filter_overflow_miss"] = int(probes[3])
        defaults["filter_unavailable"] = int(probes[4])
        if defaults["filter_queries"]:
            defaults["filter_hit_rate"] = (
                100.0 * defaults["filter_hit"] / defaults["filter_queries"]
            )

    if rebuilds:
        defaults["compaction_rebuild_requests"] = int(rebuilds[0])

    if defaults["filter_hit_rate"] is None and defaults["filter_queries"]:
        defaults["filter_hit_rate"] = (
            100.0 * defaults["filter_hit"] / defaults["filter_queries"]
        )

    return defaults


def partition_count(fanout: int, num_levels: int):
    return sum(fanout ** exponent for exponent in range(1, num_levels))


def median_or_none(values):
    values = [value for value in values if value is not None]
    if not values:
        return None
    return statistics.median(values)


def serialize(value):
    if value is None:
        return "NA"
    if isinstance(value, float):
        if math.isnan(value):
            return "NA"
        return f"{value:.3f}".rstrip("0").rstrip(".")
    return str(value)


def format_md_value(value, digits=1):
    if value is None:
        return "NA"
    if isinstance(value, float):
        return f"{value:.{digits}f}"
    return str(value)


def capacity_label(capacity):
    if capacity >= 1024 * 1024 and capacity % (1024 * 1024) == 0:
        return f"{capacity // (1024 * 1024)}M"
    if capacity >= 1024 and capacity % 1024 == 0:
        return f"{capacity // 1024}K"
    return str(capacity)


def collect_detail_rows(log_dir: Path):
    rows = []
    for path in sorted(log_dir.glob("*.log")):
        match = META_RE.match(path.name)
        if not match:
            continue
        meta = match.groupdict()
        if meta["phase"] not in {"update", "read"}:
            continue

        fanout = int(meta["fanout"])
        num_levels = int(meta["num_levels"])
        capacity = int(meta["capacity"])
        text = path.read_text(encoding="utf-8", errors="replace")
        workload = "updaterandom" if meta["phase"] == "update" else "readrandom"
        micros_op, ops_sec = parse_bench_metrics(text, workload)
        filter_stats = parse_hash_filter_stats(text, meta["group"])
        parts = partition_count(fanout, num_levels)
        calc_filter_bytes = 8 * capacity * parts if meta["group"] == "hash_filter" else 0

        row = {
            "seed": meta["seed"],
            "group": meta["group"],
            "workload": workload,
            "threads": int(meta["threads"]),
            "fanout": fanout,
            "num_levels": num_levels,
            "capacity": capacity,
            "ops_sec": ops_sec,
            "micros_op": micros_op,
            "partition_count": parts,
            "calc_filter_bytes": calc_filter_bytes,
            "calc_filter_mb": calc_filter_bytes / 1048576.0,
        }
        row.update(filter_stats)
        rows.append(row)

    if not rows:
        raise SystemExit(f"No update/read logs found under {log_dir}")
    return rows


def build_summary_rows(detail_rows):
    numeric_columns = [column for column in DETAIL_COLUMNS if column not in {
        "seed",
        "group",
        "workload",
    }]
    grouped = defaultdict(list)
    for row in detail_rows:
        key = (
            row["group"],
            row["workload"],
            row["threads"],
            row["fanout"],
            row["num_levels"],
            row["capacity"],
        )
        grouped[key].append(row)

    summary_rows = []
    for key, rows in grouped.items():
        summary = {
            "group": key[0],
            "workload": key[1],
            "threads": key[2],
            "fanout": key[3],
            "num_levels": key[4],
            "capacity": key[5],
            "seed_count": len(rows),
        }
        for column in numeric_columns:
            summary[column] = median_or_none([row[column] for row in rows])
        summary_rows.append(summary)

    summary_rows.sort(
        key=lambda row: (
            row["workload"],
            row["fanout"],
            row["num_levels"],
            row["threads"],
            GROUP_ORDER[row["group"]],
            row["capacity"],
        )
    )
    return summary_rows


def write_tsv(path: Path, columns, rows):
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=columns, delimiter="\t")
        writer.writeheader()
        for row in rows:
            serialized = {column: serialize(row.get(column)) for column in columns}
            writer.writerow(serialized)


def summary_lookup(summary_rows):
    lookup = {}
    for row in summary_rows:
        key = (
            row["group"],
            row["workload"],
            row["fanout"],
            row["num_levels"],
            row["threads"],
            row["capacity"],
        )
        lookup[key] = row
    return lookup


def build_summary_md(out_dir: Path, config, detail_rows, summary_rows):
    lookup = summary_lookup(summary_rows)
    workloads = sorted({row["workload"] for row in summary_rows})
    seeds = sorted({row["seed"] for row in detail_rows}, key=lambda value: int(value))
    fanouts = sorted({row["fanout"] for row in detail_rows})
    num_levels = sorted({row["num_levels"] for row in detail_rows})
    threads = sorted({row["threads"] for row in detail_rows})
    capacities = sorted(
        {row["capacity"] for row in detail_rows if row["group"] == "hash_filter" and row["capacity"] > 0}
    )

    lines = [
        "# hash_compaction_compare_large",
        "",
        f"Profile: `{config.get('PROFILE_NAME', 'large')}`",
        "",
        f"db_bench: `{config.get('DB_BENCH', '')}`",
        "",
        f"Output dir: `{out_dir}`",
        "",
        f"Seeds: `{','.join(seeds)}`",
        "",
        "## Config",
        "",
        "| Parameter | Value |",
        "|---|---:|",
        f"| num | {config.get('NUM', 'NA')} |",
        f"| key_size | {config.get('KEY_SIZE', 'NA')} |",
        f"| value_size | {config.get('VALUE_SIZE', 'NA')} |",
        f"| target_file_size_base | {config.get('TARGET_FILE_SIZE_BASE', 'NA')} |",
        f"| total_memtable_multiplier | {config.get('TOTAL_MEMTABLE_MULTIPLIER', 'NA')} |",
        f"| level0_file_num_compaction_trigger | {config.get('LEVEL0_FILE_NUM_COMPACTION_TRIGGER', 'NA')} |",
        f"| hash_fanouts | {','.join(str(value) for value in fanouts)} |",
        f"| num_levels | {','.join(str(value) for value in num_levels)} |",
        f"| threads | {','.join(str(value) for value in threads)} |",
        f"| hash_filter_capacities | {','.join(str(value) for value in capacities)} |",
        f"| max_background_jobs | {config.get('MAX_BACKGROUND_JOBS', 'NA')} |",
        f"| max_background_compactions | {config.get('MAX_BACKGROUND_COMPACTIONS', 'NA')} |",
        f"| num_low_pri_threads | {config.get('NUM_LOW_PRI_THREADS', 'NA')} |",
        f"| num_high_pri_threads | {config.get('NUM_HIGH_PRI_THREADS', 'NA')} |",
        f"| subcompactions | {config.get('SUBCOMPACTIONS', 'NA')} |",
        f"| updaterandom reads/writes | {config.get('UPDATE_READS', 'NA')} / {config.get('UPDATE_WRITES', 'NA')} |",
        f"| readrandom reads | {config.get('READS', 'NA')} |",
    ]

    for workload in workloads:
        lines.extend(
            [
                "",
                f"## {workload}",
                "",
                "| fanout | num_levels | threads | leveling ops/sec | hash_nofilter ops/sec | best hash_filter ops/sec | best capacity | best hit-rate | best calc_filter_mb |",
                "|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
            ]
        )
        for fanout in fanouts:
            for level in num_levels:
                for thread_count in threads:
                    leveling = lookup.get(("leveling", workload, fanout, level, thread_count, 0))
                    nofilter = lookup.get(("hash_nofilter", workload, fanout, level, thread_count, 0))
                    hash_filter_rows = [
                        row
                        for row in summary_rows
                        if row["group"] == "hash_filter"
                        and row["workload"] == workload
                        and row["fanout"] == fanout
                        and row["num_levels"] == level
                        and row["threads"] == thread_count
                    ]
                    if not hash_filter_rows:
                        continue
                    best = max(hash_filter_rows, key=lambda row: row["ops_sec"] or 0.0)
                    lines.append(
                        "| {fanout} | {level} | {thread_count} | {leveling_ops} | {nofilter_ops} | {best_ops} | {capacity} | {hit_rate} | {calc_mb} |".format(
                            fanout=fanout,
                            level=level,
                            thread_count=thread_count,
                            leveling_ops=format_md_value(leveling["ops_sec"] if leveling else None, 0),
                            nofilter_ops=format_md_value(nofilter["ops_sec"] if nofilter else None, 0),
                            best_ops=format_md_value(best["ops_sec"], 0),
                            capacity=capacity_label(best["capacity"]),
                            hit_rate=format_md_value(best["filter_hit_rate"], 1),
                            calc_mb=format_md_value(best["calc_filter_mb"], 1),
                        )
                    )

    lines.extend(
        [
            "",
            "## Notes",
            "",
            f"- Raw logs are under `{out_dir / 'logs'}`.",
            f"- Summary TSV: `{out_dir / 'summary.tsv'}`.",
            "- `filter_overflow_miss` is taken directly from `Hash filter probes` logs when available.",
        ]
    )
    return "\n".join(lines) + "\n"


def main():
    out_dir = Path(sys.argv[1]).resolve()
    log_dir = out_dir / "logs"
    config = load_config(out_dir / "run_config.env")
    detail_rows = collect_detail_rows(log_dir)
    detail_rows.sort(
        key=lambda row: (
            row["seed"],
            row["workload"],
            row["fanout"],
            row["num_levels"],
            row["threads"],
            GROUP_ORDER[row["group"]],
            row["capacity"],
        )
    )
    summary_rows = build_summary_rows(detail_rows)
    write_tsv(out_dir / "summary.tsv", SUMMARY_COLUMNS, summary_rows)
    (out_dir / "summary.md").write_text(
        build_summary_md(out_dir, config, detail_rows, summary_rows),
        encoding="utf-8",
    )


if __name__ == "__main__":
    main()
PY
}

if [[ "$SUMMARY_ONLY" -eq 0 ]]; then
  write_run_config
  for seed in "${SEEDS[@]}"; do
    for fanout in "${HASH_FANOUTS[@]}"; do
      for num_levels in "${NUM_LEVELS[@]}"; do
        for thread_count in "${THREADS[@]}"; do
          for group in "${BASE_GROUPS[@]}"; do
            capacity=0
            for phase in "${PHASES[@]}"; do
              echo "Running seed=$seed fanout=$fanout levels=$num_levels threads=$thread_count group=$group phase=$phase"
              run_case_phase "$seed" "$fanout" "$num_levels" "$thread_count" "$group" "$capacity" "$phase"
            done
          done
          for capacity in "${HASH_FILTER_CAPACITIES[@]}"; do
            for phase in "${PHASES[@]}"; do
              echo "Running seed=$seed fanout=$fanout levels=$num_levels threads=$thread_count group=hash_filter capacity=$capacity phase=$phase"
              run_case_phase "$seed" "$fanout" "$num_levels" "$thread_count" hash_filter "$capacity" "$phase"
            done
          done
        done
      done
    done
  done
fi

generate_summaries

echo "Results written to: $OUT_DIR"
echo "Summary TSV: $OUT_DIR/summary.tsv"
echo "Summary MD: $OUT_DIR/summary.md"

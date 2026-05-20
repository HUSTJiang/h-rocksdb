#!/usr/bin/env python3

import csv
import json
import math
import os
import re
import shutil
import subprocess
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, List, Optional, Tuple


@dataclass(frozen=True)
class CaseConfig:
    case_name: str
    group: str
    filter_capacity: int


@dataclass(frozen=True)
class AngleConfig:
    angle_name: str
    prepare_benchmarks: str
    workload_benchmarks: str
    workload_bench_name: str
    workload_reads: int
    workload_writes: Optional[int]


ROOT = Path(__file__).resolve().parents[1]
DB_BENCH = Path(os.environ.get("DB_BENCH", ROOT / "build" / "db_bench"))

NUM = int(os.environ.get("NUM", "5000000"))
KEY_SIZE = int(os.environ.get("KEY_SIZE", "74"))
VALUE_SIZE = int(os.environ.get("VALUE_SIZE", "12"))
FANOUT = int(os.environ.get("FANOUT", "2"))
NUM_LEVELS = int(os.environ.get("NUM_LEVELS", "4"))
TARGET_FILE_SIZE_BASE = int(os.environ.get("TARGET_FILE_SIZE_BASE", str(16 * 1024 * 1024)))
THREADS = int(os.environ.get("THREADS", "8"))

UPDATE_READS = int(os.environ.get("UPDATE_READS", "1000000"))
UPDATE_WRITES = int(os.environ.get("UPDATE_WRITES", "1000000"))

MAX_BYTES_FOR_LEVEL_BASE = FANOUT * TARGET_FILE_SIZE_BASE
WRITE_BUFFER_SIZE_HASH = FANOUT * TARGET_FILE_SIZE_BASE
LEVELING_WRITE_BUFFER_SIZE = TARGET_FILE_SIZE_BASE

TOTAL_MEMTABLE_MULTIPLIER = int(os.environ.get("TOTAL_MEMTABLE_MULTIPLIER", "8"))
MAX_WRITE_BUFFER_NUMBER_HASH = TOTAL_MEMTABLE_MULTIPLIER // FANOUT
MAX_WRITE_BUFFER_NUMBER_LEVELING = TOTAL_MEMTABLE_MULTIPLIER

# enough capacity: expected unique updated keys / top-level partition count
# U = N * (1 - exp(-W/N)); enough = ceil(U / fanout)
EXPECTED_UNIQUE_UPDATES = NUM * (1.0 - math.exp(-UPDATE_WRITES / float(NUM)))
CAP_ENOUGH = math.ceil(EXPECTED_UNIQUE_UPDATES / FANOUT)
CAP_HALF = math.ceil(CAP_ENOUGH / 2.0)
CAP_QUARTER = math.ceil(CAP_ENOUGH / 4.0)

OUT_DIR = Path(
    os.environ.get(
        "OUT_DIR",
        f"/tmp/patent_effect_bench_{time.strftime('%Y%m%d_%H%M%S')}",
    )
)
LOG_DIR = OUT_DIR / "logs"
DB_DIR = OUT_DIR / "dbs"


CASES: List[CaseConfig] = [
    CaseConfig("leveling", "leveling", 0),
    CaseConfig("hash_nofilter", "hash_nofilter", 0),
    CaseConfig("hash_1/4_filter", "hash_filter", CAP_QUARTER),
    CaseConfig("hash_1/2_filter", "hash_filter", CAP_HALF),
    CaseConfig("hash_enough_filter", "hash_filter", CAP_ENOUGH),
]

ANGLES: List[AngleConfig] = [
    AngleConfig(
        "角度1_点查找性能",
        "fillseq,waitforcompaction,resetstats,updaterandom,waitforcompaction",
        "resetstats,readrandom,stats",
        "readrandom",
        workload_reads=2000000,
        workload_writes=None,
    ),
    AngleConfig(
        "角度2_混合负载稳定性",
        "fillseq,waitforcompaction,resetstats,updaterandom,waitforcompaction",
        "resetstats,readrandomwriterandom,stats",
        "readrandomwriterandom",
        workload_reads=2000000,
        workload_writes=2000000,
    ),
    AngleConfig(
        "角度3_压实期性能保持",
        "fillseq,waitforcompaction,resetstats,updaterandom",
        "resetstats,readwhilewriting,stats",
        "readwhilewriting",
        workload_reads=2000000,
        workload_writes=2000000,
    ),
    AngleConfig(
        "角度4_重启恢复效率",
        "fillseq,waitforcompaction,resetstats,updaterandom,waitforcompaction",
        "resetstats,readrandom,stats",
        "readrandom",
        workload_reads=2000000,
        workload_writes=None,
    ),
]


def run_cmd(cmd: List[str], log_path: Path) -> None:
    with log_path.open("w", encoding="utf-8") as f:
        subprocess.run(cmd, stdout=f, stderr=subprocess.STDOUT, check=True)


def common_args() -> List[str]:
    return [
        f"--num={NUM}",
        f"--key_size={KEY_SIZE}",
        f"--value_size={VALUE_SIZE}",
        f"--num_levels={NUM_LEVELS}",
        "--compression_type=none",
        f"--target_file_size_base={TARGET_FILE_SIZE_BASE}",
        "--stats_interval_seconds=0",
        "--statistics",
        "--level0_file_num_compaction_trigger=4",
        f"--max_bytes_for_level_base={MAX_BYTES_FOR_LEVEL_BASE}",
        f"--max_bytes_for_level_multiplier={FANOUT}",
        "--max_background_jobs=8",
        "--max_background_compactions=6",
        "--num_low_pri_threads=6",
        "--num_high_pri_threads=2",
        "--subcompactions=4",
    ]


def case_args(case: CaseConfig) -> List[str]:
    if case.group == "leveling":
        return [
            f"--write_buffer_size={LEVELING_WRITE_BUFFER_SIZE}",
            f"--max_write_buffer_number={MAX_WRITE_BUFFER_NUMBER_LEVELING}",
        ]

    args = [
        "--num_column_families=2",
        "--num_hot_column_families=2",
        "--column_family_distribution=0,100",
        "--index_column_family_name=index",
        f"--write_buffer_size={WRITE_BUFFER_SIZE_HASH}",
        f"--max_write_buffer_number={MAX_WRITE_BUFFER_NUMBER_HASH}",
        f"--hash_fanout={FANOUT}",
    ]
    if case.group == "hash_filter":
        args.extend(
            [
                "--hash_cuckoo_filter_enabled",
                f"--hash_cuckoo_filter_capacity={case.filter_capacity}",
            ]
        )
    return args


def parse_bench_metrics(text: str, bench_name: str) -> Tuple[float, float]:
    pattern = re.compile(
        r"^\s*" + re.escape(bench_name) + r"\s*:\s*([0-9.]+)\s+micros/op\s+([0-9.]+)\s+ops/sec",
        re.MULTILINE,
    )
    m = pattern.search(text)
    if not m:
        raise ValueError(f"bench line not found for {bench_name}")
    micros_op = float(m.group(1))
    ops_sec = float(m.group(2))
    return micros_op, ops_sec


def parse_float(text: str, pattern: str) -> Optional[float]:
    m = re.search(pattern, text, re.MULTILINE)
    if not m:
        return None
    return float(m.group(1))


def parse_int(text: str, pattern: str) -> Optional[int]:
    m = re.search(pattern, text, re.MULTILINE)
    if not m:
        return None
    return int(m.group(1))


def parse_filter_stats(text: str, is_filter_case: bool) -> Dict[str, Optional[float]]:
    stats: Dict[str, Optional[float]] = {
        "loaded_partitions": None,
        "loaded_entries": None,
        "loaded_mb": None,
        "insert_attempts": None,
        "overflow_drops": None,
        "overflow_drop_ratio": None,
        "filter_queries": None,
        "filter_hit": None,
        "filter_miss": None,
        "filter_overflow_miss": None,
        "filter_unavailable": None,
        "filter_hit_rate": None,
    }
    if not is_filter_case:
        return stats

    loaded = re.search(
        r"Loaded hash routing filters and bucket miss bitset \(current version, approx in-memory\):\s+"
        r"([0-9]+) partitions / ([0-9]+) entries / ([0-9.]+) MB",
        text,
        re.MULTILINE,
    )
    if loaded:
        stats["loaded_partitions"] = int(loaded.group(1))
        stats["loaded_entries"] = int(loaded.group(2))
        stats["loaded_mb"] = float(loaded.group(3))

    inserts = re.search(
        r"Hash filter insert attempts:\s+([0-9]+) \(overflow drops ([0-9]+)\)",
        text,
        re.MULTILINE,
    )
    if inserts:
        insert_attempts = int(inserts.group(1))
        overflow_drops = int(inserts.group(2))
        stats["insert_attempts"] = insert_attempts
        stats["overflow_drops"] = overflow_drops
        if insert_attempts > 0:
            stats["overflow_drop_ratio"] = overflow_drops * 100.0 / insert_attempts

    probes = re.search(
        r"Hash filter probes:\s+([0-9]+) \(hit ([0-9]+), miss ([0-9]+), overflow miss ([0-9]+), unavailable ([0-9]+)\)",
        text,
        re.MULTILINE,
    )
    if probes:
        q = int(probes.group(1))
        h = int(probes.group(2))
        stats["filter_queries"] = q
        stats["filter_hit"] = h
        stats["filter_miss"] = int(probes.group(3))
        stats["filter_overflow_miss"] = int(probes.group(4))
        stats["filter_unavailable"] = int(probes.group(5))
        if q > 0:
            stats["filter_hit_rate"] = h * 100.0 / q

    return stats


def parse_hash_level_ratio(text: str) -> Tuple[Optional[int], Optional[int], Optional[float]]:
    rows = re.findall(
        r"^Hash-(\d+)\s+([0-9]+)\s+([0-9]+)\s+[0-9.]+\s+[0-9]+\s+[0-9.]+\s+[0-9]+$",
        text,
        re.MULTILINE,
    )
    if not rows:
        return None, None, None
    data = [(int(lv), int(parts), int(files)) for lv, parts, files in rows]
    data.sort(key=lambda x: x[0])
    bottom_files = data[-1][2]
    non_bottom_files = sum(x[2] for x in data[:-1])
    ratio = None
    if bottom_files > 0:
        ratio = non_bottom_files / float(bottom_files)
    return non_bottom_files, bottom_files, ratio


def fmt(v: Optional[float], digits: int = 2) -> str:
    if v is None:
        return "NA"
    if isinstance(v, float):
        return f"{v:.{digits}f}"
    return str(v)


def main() -> None:
    if not DB_BENCH.exists():
        raise SystemExit(f"db_bench not found: {DB_BENCH}")

    OUT_DIR.mkdir(parents=True, exist_ok=True)
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    DB_DIR.mkdir(parents=True, exist_ok=True)

    all_rows: List[Dict[str, object]] = []

    for angle in ANGLES:
        for case in CASES:
            case_id = case.case_name.replace("/", "_")
            angle_id = angle.angle_name
            db_path = DB_DIR / f"{angle_id}__{case_id}"
            if db_path.exists():
                shutil.rmtree(db_path)

            prepare_log = LOG_DIR / f"{angle_id}__{case_id}__prepare.log"
            workload_log = LOG_DIR / f"{angle_id}__{case_id}__workload.log"

            print(f"[RUN] {angle.angle_name} / {case.case_name} prepare")
            prepare_cmd = [str(DB_BENCH)] + common_args() + case_args(case) + [
                f"--benchmarks={angle.prepare_benchmarks}",
                f"--db={db_path}",
                f"--reads={UPDATE_READS}",
                f"--writes={UPDATE_WRITES}",
                f"--threads={THREADS}",
            ]
            run_cmd(prepare_cmd, prepare_log)

            print(f"[RUN] {angle.angle_name} / {case.case_name} workload")
            workload_cmd = [str(DB_BENCH)] + common_args() + case_args(case) + [
                f"--benchmarks={angle.workload_benchmarks}",
                f"--db={db_path}",
                "--use_existing_db=true",
                f"--reads={angle.workload_reads}",
                f"--threads={THREADS}",
            ]
            if angle.workload_writes is not None:
                workload_cmd.append(f"--writes={angle.workload_writes}")
            run_cmd(workload_cmd, workload_log)

            text = workload_log.read_text(encoding="utf-8", errors="replace")
            micros_op, ops_sec = parse_bench_metrics(text, angle.workload_bench_name)

            get_p95 = parse_float(text, r"rocksdb\.db\.get\.micros P50 : [0-9.]+ P95 : ([0-9.]+)")
            get_p99 = parse_float(text, r"rocksdb\.db\.get\.micros P50 : [0-9.]+ P95 : [0-9.]+ P99 : ([0-9.]+)")
            write_p95 = parse_float(text, r"rocksdb\.db\.write\.micros P50 : [0-9.]+ P95 : ([0-9.]+)")
            write_p99 = parse_float(text, r"rocksdb\.db\.write\.micros P50 : [0-9.]+ P95 : [0-9.]+ P99 : ([0-9.]+)")

            delay_values = [int(x) for x in re.findall(r"total-delays:\s+([0-9]+)", text)]
            stop_values = [int(x) for x in re.findall(r"total-stops:\s+([0-9]+)", text)]
            write_stall_delays = max(delay_values) if delay_values else 0
            write_stall_stops = max(stop_values) if stop_values else 0

            filter_stats = parse_filter_stats(text, case.group == "hash_filter")
            non_bottom_files, bottom_files, nb_bottom_ratio = parse_hash_level_ratio(text)

            row: Dict[str, object] = {
                "angle": angle.angle_name,
                "case": case.case_name,
                "group": case.group,
                "filter_capacity": case.filter_capacity,
                "ops_sec": ops_sec,
                "micros_op": micros_op,
                "get_p95": get_p95,
                "get_p99": get_p99,
                "write_p95": write_p95,
                "write_p99": write_p99,
                "write_stall_delays": write_stall_delays,
                "write_stall_stops": write_stall_stops,
                "non_bottom_hash_files": non_bottom_files,
                "bottom_hash_files": bottom_files,
                "non_bottom_bottom_ratio": nb_bottom_ratio,
                "prepare_log": str(prepare_log),
                "workload_log": str(workload_log),
            }
            row.update(filter_stats)
            all_rows.append(row)

    with (OUT_DIR / "results.json").open("w", encoding="utf-8") as f:
        json.dump(
            {
                "config": {
                    "db_bench": str(DB_BENCH),
                    "num": NUM,
                    "key_size": KEY_SIZE,
                    "value_size": VALUE_SIZE,
                    "fanout": FANOUT,
                    "num_levels": NUM_LEVELS,
                    "target_file_size_base": TARGET_FILE_SIZE_BASE,
                    "threads": THREADS,
                    "update_reads": UPDATE_READS,
                    "update_writes": UPDATE_WRITES,
                    "expected_unique_updates": EXPECTED_UNIQUE_UPDATES,
                    "cap_quarter": CAP_QUARTER,
                    "cap_half": CAP_HALF,
                    "cap_enough": CAP_ENOUGH,
                },
                "rows": all_rows,
            },
            f,
            ensure_ascii=False,
            indent=2,
        )

    columns = sorted({k for row in all_rows for k in row.keys()})
    with (OUT_DIR / "results.csv").open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=columns)
        writer.writeheader()
        for row in all_rows:
            writer.writerow(row)

    print("")
    print("=== Done ===")
    print(f"OUT_DIR={OUT_DIR}")
    print(f"results_json={OUT_DIR / 'results.json'}")
    print(f"results_csv={OUT_DIR / 'results.csv'}")
    print(f"cap_quarter={CAP_QUARTER}")
    print(f"cap_half={CAP_HALF}")
    print(f"cap_enough={CAP_ENOUGH}")


if __name__ == "__main__":
    main()

#!/usr/bin/env python3
'''
NUM=4000000 \
UPDATE_READS=4000000 \
UPDATE_WRITES=4000000 \
THREADS=8 \
CAP_LOW=8192 \
CAP_MEDIUM=32768 \
CAP_HIGH=131072 \
python3 tools/patent_four_angles_bench.py
'''

import csv
import json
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
    angle_id: str
    title: str
    prepare_benchmarks: str
    workload_benchmarks: str
    workload_bench_name: str
    prepare_reads: Optional[int]
    prepare_writes: Optional[int]
    workload_reads: Optional[int]
    workload_writes: Optional[int]
    workload_batch_size: Optional[int] = None
    prepare_num_override: Optional[int] = None
    workload_num_override: Optional[int] = None
    workload_extra_args: Tuple[str, ...] = ()


ROOT = Path(__file__).resolve().parents[1]
DB_BENCH = Path(os.environ.get("DB_BENCH", ROOT / "build" / "db_bench"))
DB_BENCH_HELP = ""

# Baseline invariants requested by user:
# fanout=4, num_levels=4, target_file_size_base=4MB
NUM = int(os.environ.get("NUM", "4000000"))
# Keep prefill operation count fixed at 2M, while allowing a smaller
# key-space to increase version overlap/file complexity.
PREFILL_OPS = int(os.environ.get("PREFILL_OPS", "2000000"))
PREFILL_KEYSPACE = int(os.environ.get("PREFILL_KEYSPACE", "500000"))
KEY_SIZE = int(os.environ.get("KEY_SIZE", "74"))
VALUE_SIZE = int(os.environ.get("VALUE_SIZE", "12"))
THREADS = int(os.environ.get("THREADS", "8"))
UPDATE_READS = int(os.environ.get("UPDATE_READS", "4000000"))
UPDATE_WRITES = int(os.environ.get("UPDATE_WRITES", "4000000"))
A1_NUMDISTINCT = int(os.environ.get("A1_NUMDISTINCT", str(NUM)))
A1_READWRITE_PERCENT = int(os.environ.get("A1_READWRITE_PERCENT", "32"))
A1_DELETE_PERCENT = int(os.environ.get("A1_DELETE_PERCENT", "19"))
A1_MIX_UPDATE_PERCENT = int(os.environ.get("A1_MIX_UPDATE_PERCENT", "32"))
A1_MIX_PUT_PERCENT = int(os.environ.get("A1_MIX_PUT_PERCENT", "49"))
A1_MIX_DELETE_PERCENT = int(os.environ.get("A1_MIX_DELETE_PERCENT", "19"))

FANOUT = int(os.environ.get("FANOUT", "4"))
NUM_LEVELS = int(os.environ.get("NUM_LEVELS", "4"))
TARGET_FILE_SIZE_BASE = int(
    os.environ.get("TARGET_FILE_SIZE_BASE", str(4 * 1024 * 1024))
)
if FANOUT != 4 or NUM_LEVELS != 4 or TARGET_FILE_SIZE_BASE != 4 * 1024 * 1024:
    raise SystemExit(
        "Baseline locked: require FANOUT=4, NUM_LEVELS=4, "
        "TARGET_FILE_SIZE_BASE=4194304 (4MB)."
    )

MAX_BYTES_FOR_LEVEL_BASE = FANOUT * TARGET_FILE_SIZE_BASE

TOTAL_MEMTABLE_MULTIPLIER = int(
    os.environ.get("TOTAL_MEMTABLE_MULTIPLIER", "8")
)
LEVELING_WRITE_BUFFER_SIZE = TARGET_FILE_SIZE_BASE
LEVELING_MAX_WRITE_BUFFER_NUMBER = TOTAL_MEMTABLE_MULTIPLIER
HASH_WRITE_BUFFER_SIZE = TARGET_FILE_SIZE_BASE * FANOUT
HASH_MAX_WRITE_BUFFER_NUMBER = TOTAL_MEMTABLE_MULTIPLIER // FANOUT

# Disallow conflicting env overrides so every run stays comparable.
if "WRITE_BUFFER_SIZE" in os.environ and int(os.environ["WRITE_BUFFER_SIZE"]) != TARGET_FILE_SIZE_BASE:
    raise SystemExit(
        "Baseline locked: WRITE_BUFFER_SIZE must equal TARGET_FILE_SIZE_BASE."
    )
if "LEVELING_WRITE_BUFFER_SIZE" in os.environ and int(os.environ["LEVELING_WRITE_BUFFER_SIZE"]) != LEVELING_WRITE_BUFFER_SIZE:
    raise SystemExit(
        "Baseline locked: LEVELING_WRITE_BUFFER_SIZE must equal TARGET_FILE_SIZE_BASE."
    )
if "HASH_WRITE_BUFFER_SIZE" in os.environ and int(os.environ["HASH_WRITE_BUFFER_SIZE"]) != HASH_WRITE_BUFFER_SIZE:
    raise SystemExit(
        "Baseline locked: HASH_WRITE_BUFFER_SIZE must equal FANOUT*TARGET_FILE_SIZE_BASE."
    )
if TOTAL_MEMTABLE_MULTIPLIER <= 0:
    raise SystemExit("TOTAL_MEMTABLE_MULTIPLIER must be a positive integer.")
if TOTAL_MEMTABLE_MULTIPLIER % FANOUT != 0:
    raise SystemExit(
        "TOTAL_MEMTABLE_MULTIPLIER must be divisible by FANOUT "
        f"(got {TOTAL_MEMTABLE_MULTIPLIER} and {FANOUT})."
    )
if HASH_MAX_WRITE_BUFFER_NUMBER < 2:
    raise SystemExit(
        "hash max_write_buffer_number would be < 2; "
        f"got TOTAL_MEMTABLE_MULTIPLIER={TOTAL_MEMTABLE_MULTIPLIER}, FANOUT={FANOUT}."
    )

LEVEL0_FILE_NUM_COMPACTION_TRIGGER = int(
    os.environ.get("LEVEL0_FILE_NUM_COMPACTION_TRIGGER", "4")
)
# Forced fixed settings for reproducibility/comparability.
MAX_BACKGROUND_JOBS = 8
MAX_BACKGROUND_COMPACTIONS = 6
NUM_LOW_PRI_THREADS = 6
NUM_HIGH_PRI_THREADS = 2
SUBCOMPACTIONS = int(os.environ.get("SUBCOMPACTIONS", "4"))

if PREFILL_OPS <= 0 or PREFILL_KEYSPACE <= 0:
    raise SystemExit("PREFILL_OPS and PREFILL_KEYSPACE must be positive.")
if PREFILL_KEYSPACE >= PREFILL_OPS:
    raise SystemExit(
        "PREFILL_KEYSPACE should be smaller than PREFILL_OPS to increase "
        "file/version complexity."
    )

# Passed capacities, names aligned with latest wording.
CAP_LOW = int(os.environ.get("CAP_LOW", "8192"))
CAP_MEDIUM = int(os.environ.get("CAP_MEDIUM", "32768"))
CAP_HIGH = int(os.environ.get("CAP_HIGH", "131072"))

OUT_DIR = Path(
    os.environ.get(
        "OUT_DIR",
        f"/tmp/patent_four_angles_{time.strftime('%Y%m%d_%H%M%S')}",
    )
)
LOG_DIR = OUT_DIR / "logs"
DB_DIR = OUT_DIR / "dbs"
CMD_TIMEOUT_SEC = int(os.environ.get("CMD_TIMEOUT_SEC", "1800"))

CASES: List[CaseConfig] = [
    CaseConfig("leveling", "leveling", 0),
    CaseConfig("hash_nofilter", "hash_nofilter", 0),
    CaseConfig("hash_low_filter", "hash_filter", CAP_LOW),
    CaseConfig("hash_medium_filter", "hash_filter", CAP_MEDIUM),
    CaseConfig("hash_high_filter", "hash_filter", CAP_HIGH),
]

ANGLES: List[AngleConfig] = [
    AngleConfig(
        angle_id="A1",
        title="角度1_生产型随机混合读写",
        # Build a random-key base first; no stats are collected in this phase.
        prepare_benchmarks="fillrandom",
        workload_benchmarks="resetstats,randommixupdputdel,stats",
        workload_bench_name="randommixupdputdel",
        prepare_reads=None,
        prepare_writes=PREFILL_OPS,
        workload_reads=UPDATE_READS,
        workload_writes=UPDATE_WRITES,
        # Prefill keeps 2M operations but on a smaller key-space.
        prepare_num_override=PREFILL_KEYSPACE,
        workload_extra_args=(
            f"--numdistinct={A1_NUMDISTINCT}",
            f"--mix_updatepercent={A1_MIX_UPDATE_PERCENT}",
            f"--mix_putpercent={A1_MIX_PUT_PERCENT}",
            f"--mix_deletepercent={A1_MIX_DELETE_PERCENT}",
            "--mix_put_if_unique_readonly=true",
        ),
    ),
    AngleConfig(
        angle_id="A2",
        title="角度2_混合负载稳定性",
        prepare_benchmarks="fillseq,waitforcompaction,resetstats,updaterandom,waitforcompaction",
        workload_benchmarks="resetstats,readwhilewriting,stats",
        workload_bench_name="readwhilewriting",
        prepare_reads=UPDATE_READS,
        prepare_writes=UPDATE_WRITES,
        workload_reads=UPDATE_READS,
        workload_writes=UPDATE_WRITES,
    ),
    AngleConfig(
        angle_id="A3",
        title="角度3_压实期性能保持",
        prepare_benchmarks="fillseq,waitforcompaction,resetstats,updaterandom",
        workload_benchmarks="resetstats,readrandom,stats",
        workload_bench_name="readrandom",
        prepare_reads=UPDATE_READS,
        prepare_writes=UPDATE_WRITES,
        workload_reads=UPDATE_READS,
        workload_writes=None,
    ),
    AngleConfig(
        angle_id="A4",
        title="角度4_重启恢复效率",
        prepare_benchmarks="fillseq,waitforcompaction,resetstats,updaterandom,waitforcompaction",
        workload_benchmarks="resetstats,readrandom,stats",
        workload_bench_name="readrandom",
        prepare_reads=UPDATE_READS,
        prepare_writes=UPDATE_WRITES,
        workload_reads=UPDATE_READS,
        workload_writes=None,
    ),
]

ONLY_ANGLES = {
    token.strip() for token in os.environ.get("ONLY_ANGLES", "").split(",")
    if token.strip()
}

if ONLY_ANGLES:
    ANGLES = [angle for angle in ANGLES if angle.angle_id in ONLY_ANGLES]
    if not ANGLES:
        raise SystemExit(
            "ONLY_ANGLES is set but no angle matched. "
            "Expected values like A1,A2,A3,A4."
        )


def run_cmd(cmd: List[str], log_path: Path) -> None:
    with log_path.open("w", encoding="utf-8") as f:
        subprocess.run(
            cmd,
            stdout=f,
            stderr=subprocess.STDOUT,
            check=True,
            timeout=CMD_TIMEOUT_SEC,
        )


def common_args(num_override: Optional[int] = None) -> List[str]:
    phase_num = NUM if num_override is None else num_override
    return [
        f"--num={phase_num}",
        f"--key_size={KEY_SIZE}",
        f"--value_size={VALUE_SIZE}",
        f"--num_levels={NUM_LEVELS}",
        "--compression_type=none",
        f"--target_file_size_base={TARGET_FILE_SIZE_BASE}",
        "--stats_interval_seconds=0",
        "--statistics",
        f"--level0_file_num_compaction_trigger={LEVEL0_FILE_NUM_COMPACTION_TRIGGER}",
        f"--max_bytes_for_level_base={MAX_BYTES_FOR_LEVEL_BASE}",
        f"--max_bytes_for_level_multiplier={FANOUT}",
        f"--max_background_jobs={MAX_BACKGROUND_JOBS}",
        f"--max_background_compactions={MAX_BACKGROUND_COMPACTIONS}",
        f"--num_low_pri_threads={NUM_LOW_PRI_THREADS}",
        f"--num_high_pri_threads={NUM_HIGH_PRI_THREADS}",
        f"--subcompactions={SUBCOMPACTIONS}",
        "--secondary_cache_uri=",
        "--use_compressed_secondary_cache=false",
        "--compressed_secondary_cache_size=0",
    ]


def case_args(case: CaseConfig) -> List[str]:
    if case.group == "leveling":
        return [
            f"--write_buffer_size={LEVELING_WRITE_BUFFER_SIZE}",
            f"--max_write_buffer_number={LEVELING_MAX_WRITE_BUFFER_NUMBER}",
        ]

    args = [
        "--num_column_families=2",
        "--num_hot_column_families=2",
        "--column_family_distribution=0,100",
        f"--hash_fanout={FANOUT}",
        f"--write_buffer_size={HASH_WRITE_BUFFER_SIZE}",
        f"--max_write_buffer_number={HASH_MAX_WRITE_BUFFER_NUMBER}",
    ]
    # Upstream db_bench may not support this extended flag.
    if "index_column_family_name" in DB_BENCH_HELP:
        args.append("--index_column_family_name=index")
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
        r"^\s*"
        + re.escape(bench_name)
        + r"\s*:\s*([0-9.]+)\s+micros/op\s+([0-9.]+)\s+ops/sec",
        re.MULTILINE,
    )
    m = pattern.search(text)
    if not m:
        raise ValueError(f"bench line not found for {bench_name}")
    return float(m.group(1)), float(m.group(2))


def parse_float(text: str, pattern: str) -> Optional[float]:
    m = re.search(pattern, text, re.MULTILINE)
    return float(m.group(1)) if m else None


def parse_filter_stats(text: str, is_filter_case: bool) -> Dict[str, Optional[float]]:
    stats: Dict[str, Optional[float]] = {
        "filter_queries": None,
        "filter_hit": None,
        "filter_miss": None,
        "filter_overflow_miss": None,
        "filter_unavailable": None,
        "filter_hit_rate": None,
        "insert_attempts": None,
        "overflow_drops": None,
        "overflow_drop_ratio": None,
        "loaded_partitions": None,
        "loaded_entries": None,
        "loaded_mb": None,
    }
    if not is_filter_case:
        return stats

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

    inserts = re.search(
        r"Hash filter insert attempts:\s+([0-9]+) \(overflow drops ([0-9]+)\)",
        text,
        re.MULTILINE,
    )
    if inserts:
        attempts = int(inserts.group(1))
        drops = int(inserts.group(2))
        stats["insert_attempts"] = attempts
        stats["overflow_drops"] = drops
        if attempts > 0:
            stats["overflow_drop_ratio"] = drops * 100.0 / attempts

    loaded = re.search(
        r"Loaded hash routing filters and bucket miss bitset \(current version, approx in-memory\):\s+([0-9]+) partitions / ([0-9]+) entries / ([0-9.]+) MB",
        text,
        re.MULTILINE,
    )
    if loaded:
        stats["loaded_partitions"] = float(loaded.group(1))
        stats["loaded_entries"] = float(loaded.group(2))
        stats["loaded_mb"] = float(loaded.group(3))

    return stats


def parse_sst_shape(text: str) -> Tuple[Optional[float], Optional[int], Optional[float]]:
    rows = re.findall(
        r"^\s*L(\d+)\s+([0-9]+)/[0-9]+\s+([0-9.]+)\s+([KMG]?B)\b",
        text,
        re.MULTILINE,
    )
    if not rows:
        return None, None, None
    total_files = 0
    total_mb = 0.0
    for _, files, size, unit in rows:
        total_files += int(files)
        value = float(size)
        if unit == "KB":
            total_mb += value / 1024.0
        elif unit == "MB":
            total_mb += value
        elif unit == "GB":
            total_mb += value * 1024.0
        else:
            total_mb += value / (1024.0 * 1024.0)
    l0 = re.search(r"^\s*L0\s+([0-9]+)/[0-9]+\s+([0-9.]+)\s+([KMG]?B)\b", text, re.MULTILINE)
    l0_mb = None
    if l0:
        value = float(l0.group(2))
        unit = l0.group(3)
        if unit == "KB":
            l0_mb = value / 1024.0
        elif unit == "MB":
            l0_mb = value
        elif unit == "GB":
            l0_mb = value * 1024.0
        else:
            l0_mb = value / (1024.0 * 1024.0)
    return total_mb, total_files, l0_mb


def parse_sst_shape_by_cf(
    text: str,
    cf_name: str,
) -> Tuple[Optional[float], Optional[int], Optional[float]]:
    section_pattern = re.compile(
        r"\*\* Compaction Stats \[" + re.escape(cf_name) + r"\] \*\*.*?(?=\n\*\*|\Z)",
        re.MULTILINE | re.DOTALL,
    )
    level_rows_pattern = re.compile(
        r"^\s*L(\d+)\s+([0-9]+)/[0-9]+\s+([0-9.]+)\s+([KMG]?B)\b",
        re.MULTILINE,
    )
    l0_pattern = re.compile(
        r"^\s*L0\s+([0-9]+)/[0-9]+\s+([0-9.]+)\s+([KMG]?B)\b",
        re.MULTILINE,
    )

    def to_mb(value: float, unit: str) -> float:
        if unit == "KB":
            return value / 1024.0
        if unit == "MB":
            return value
        if unit == "GB":
            return value * 1024.0
        return value / (1024.0 * 1024.0)

    last_rows: List[Tuple[str, str, str, str]] = []
    last_l0_mb: Optional[float] = None
    for section in section_pattern.finditer(text):
        content = section.group(0)
        rows = level_rows_pattern.findall(content)
        if not rows:
            continue
        last_rows = rows
        l0 = l0_pattern.search(content)
        if l0:
            last_l0_mb = to_mb(float(l0.group(2)), l0.group(3))

    if not last_rows:
        return None, None, None

    total_files = 0
    total_mb = 0.0
    for _, files, size, unit in last_rows:
        total_files += int(files)
        total_mb += to_mb(float(size), unit)
    return total_mb, total_files, last_l0_mb


def parse_hash_logical_shape(
    text: str,
    cf_name: str,
) -> Dict[str, Optional[object]]:
    out: Dict[str, Optional[object]] = {
        "hash_logical_sst_total_mb": None,
        "hash_logical_sst_total_count": None,
        "hash_logical_breakdown": None,
    }
    section_pattern = re.compile(
        r"\*\* Hash Compaction Logical Level Stats \["
        + re.escape(cf_name)
        + r"\].*?(?=\n\*\*|\Z)",
        re.MULTILINE | re.DOTALL,
    )
    row_pattern = re.compile(
        r"^\s*(Hash-[0-9]+|Bottom)\s+([0-9]+)\s+([0-9]+)\s+([0-9.]+)\s+([0-9]+)\s+([0-9.]+)\s+([0-9]+)\s*$",
        re.MULTILINE,
    )

    last_rows: List[Tuple[str, str, str, str, str, str, str]] = []
    for section in section_pattern.finditer(text):
        rows = row_pattern.findall(section.group(0))
        if rows:
            last_rows = rows

    if not last_rows:
        return out

    total_files = 0
    total_mb = 0.0
    breakdown_parts: List[str] = []
    for level_name, _, files, _, _, size_mb, _ in last_rows:
        total_files += int(files)
        total_mb += float(size_mb)
        breakdown_parts.append(f"{level_name}:{files}")
    out["hash_logical_sst_total_mb"] = total_mb
    out["hash_logical_sst_total_count"] = total_files
    out["hash_logical_breakdown"] = ",".join(breakdown_parts)
    return out


def scan_disk_sst(db_path: Path) -> Tuple[float, int]:
    files = list(db_path.glob("*.sst"))
    total_bytes = sum(f.stat().st_size for f in files)
    return total_bytes / (1024.0 * 1024.0), len(files)


def format_md_table(rows: List[Dict[str, object]]) -> str:
    header = (
        "| Case | filter容量(传入) | ops/sec | micros/op | Get P95 | Get P99 | "
        "filter命中率(%) | overflow丢弃率(%) | filter开销(MB) | filter占总SST(%) | "
        "LiveSST大小(MB) | LiveSST数 | LiveAvg(MB) | Hash逻辑分布 |\n"
        "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|"
    )
    lines = [header]
    for row in rows:
        def f(key: str, digits: int = 2) -> str:
            v = row.get(key)
            if v is None:
                return "N/A"
            if isinstance(v, float):
                return f"{v:.{digits}f}"
            return str(v)

        lines.append(
            "| {case} | {cap} | {ops} | {mop} | {p95} | {p99} | {hit} | {ovf} | {fmb} | {fratio} | {sst_mb} | {sst_cnt} | {avg_sst_mb} | {logical_dist} |".format(
                case=row["case"],
                cap=row["filter_capacity"],
                ops=f("ops_sec", 0),
                mop=f("micros_op", 3),
                p95=f("get_p95", 3),
                p99=f("get_p99", 3),
                hit=f("filter_hit_rate", 2),
                ovf=f("overflow_drop_ratio", 2),
                fmb=f("filter_overhead_mb", 2),
                fratio=f("filter_overhead_ratio_pct", 2),
                sst_mb=f("sst_total_mb", 2),
                sst_cnt=f("sst_total_count", 0),
                avg_sst_mb=f("avg_sst_mb", 2),
                logical_dist=row.get("hash_logical_breakdown", "N/A") or "N/A",
            )
        )
    return "\n".join(lines)


def main() -> None:
    global DB_BENCH_HELP
    if not DB_BENCH.exists():
        raise SystemExit(f"db_bench not found: {DB_BENCH}")
    try:
        help_out = subprocess.run(
            [str(DB_BENCH), "--help"],
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            check=False,
            encoding="utf-8",
            errors="replace",
        )
        DB_BENCH_HELP = help_out.stdout
    except Exception:
        DB_BENCH_HELP = ""

    OUT_DIR.mkdir(parents=True, exist_ok=True)
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    DB_DIR.mkdir(parents=True, exist_ok=True)

    all_rows: List[Dict[str, object]] = []

    for angle in ANGLES:
        for case in CASES:
            case_id = case.case_name
            db_path = DB_DIR / f"{angle.angle_id}__{case_id}"
            if db_path.exists():
                shutil.rmtree(db_path)

            prepare_log = LOG_DIR / f"{angle.angle_id}__{case_id}__prepare.log"
            workload_log = LOG_DIR / f"{angle.angle_id}__{case_id}__work.log"
            steady_log = LOG_DIR / f"{angle.angle_id}__{case_id}__steady.log"

            print(f"[RUN] {angle.title} / {case.case_name} prepare")
            prepare_cmd = [str(DB_BENCH)] + common_args(
                angle.prepare_num_override
            ) + case_args(case) + [
                f"--benchmarks={angle.prepare_benchmarks}",
                f"--db={db_path}",
                f"--threads={THREADS}",
            ]
            if angle.prepare_reads is not None:
                prepare_cmd.append(f"--reads={angle.prepare_reads}")
            if angle.prepare_writes is not None:
                prepare_cmd.append(f"--writes={angle.prepare_writes}")
            run_cmd(prepare_cmd, prepare_log)

            print(f"[RUN] {angle.title} / {case.case_name} workload")
            workload_cmd = [str(DB_BENCH)] + common_args(
                angle.workload_num_override
            ) + case_args(case) + [
                f"--benchmarks={angle.workload_benchmarks}",
                f"--db={db_path}",
                "--use_existing_db=true",
                f"--threads={THREADS}",
            ]
            if angle.workload_reads is not None:
                workload_cmd.append(f"--reads={angle.workload_reads}")
            if angle.workload_writes is not None:
                workload_cmd.append(f"--writes={angle.workload_writes}")
            if angle.workload_batch_size is not None:
                workload_cmd.append(f"--batch_size={angle.workload_batch_size}")
            if angle.workload_extra_args:
                workload_cmd.extend(angle.workload_extra_args)
            run_cmd(workload_cmd, workload_log)

            print(f"[RUN] {angle.title} / {case.case_name} steady")
            steady_cmd = [str(DB_BENCH)] + common_args() + case_args(case) + [
                "--benchmarks=waitforcompaction,stats",
                f"--db={db_path}",
                "--use_existing_db=true",
                f"--threads={THREADS}",
            ]
            run_cmd(steady_cmd, steady_log)

            work_text = workload_log.read_text(encoding="utf-8", errors="replace")
            steady_text = steady_log.read_text(encoding="utf-8", errors="replace")

            micros_op, ops_sec = parse_bench_metrics(
                work_text, angle.workload_bench_name
            )
            get_p95 = parse_float(
                work_text,
                r"rocksdb\.db\.get\.micros P50 : [0-9.]+ P95 : ([0-9.]+)",
            )
            get_p99 = parse_float(
                work_text,
                r"rocksdb\.db\.get\.micros P50 : [0-9.]+ P95 : [0-9.]+ P99 : ([0-9.]+)",
            )

            stats_cf = "default" if case.group == "leveling" else "index"
            sst_total_mb_physical, sst_total_count_physical, l0_mb_physical = (
                parse_sst_shape_by_cf(steady_text, stats_cf)
            )
            if sst_total_mb_physical is None:
                sst_total_mb_physical, sst_total_count_physical, l0_mb_physical = (
                    parse_sst_shape(steady_text)
                )

            hash_logical_shape = (
                parse_hash_logical_shape(steady_text, "index")
                if case.group != "leveling"
                else {
                    "hash_logical_sst_total_mb": None,
                    "hash_logical_sst_total_count": None,
                    "hash_logical_breakdown": None,
                }
            )
            sst_total_mb = (
                hash_logical_shape["hash_logical_sst_total_mb"]
                if hash_logical_shape["hash_logical_sst_total_mb"] is not None
                else sst_total_mb_physical
            )
            sst_total_count = (
                hash_logical_shape["hash_logical_sst_total_count"]
                if hash_logical_shape["hash_logical_sst_total_count"] is not None
                else sst_total_count_physical
            )
            avg_sst_mb = None
            if sst_total_mb is not None and sst_total_count:
                avg_sst_mb = float(sst_total_mb) / int(sst_total_count)

            filter_stats = parse_filter_stats(
                work_text, case.group == "hash_filter"
            )
            filter_overhead_mb = filter_stats.get("loaded_mb")
            filter_overhead_ratio_pct = None
            if (
                filter_overhead_mb is not None
                and sst_total_mb is not None
                and float(sst_total_mb) > 0
            ):
                filter_overhead_ratio_pct = (
                    float(filter_overhead_mb) * 100.0 / float(sst_total_mb)
                )

            row: Dict[str, object] = {
                "angle": angle.angle_id,
                "angle_title": angle.title,
                "case": case.case_name,
                "group": case.group,
                "filter_capacity": case.filter_capacity,
                "ops_sec": ops_sec,
                "micros_op": micros_op,
                "get_p95": get_p95,
                "get_p99": get_p99,
                "sst_total_mb": sst_total_mb,
                "sst_total_count": sst_total_count,
                "avg_sst_mb": avg_sst_mb,
                "sst_total_mb_physical": sst_total_mb_physical,
                "sst_total_count_physical": sst_total_count_physical,
                "l0_mb_physical": l0_mb_physical,
                "filter_overhead_mb": filter_overhead_mb,
                "filter_overhead_ratio_pct": filter_overhead_ratio_pct,
                "prepare_log": str(prepare_log),
                "work_log": str(workload_log),
                "steady_log": str(steady_log),
            }
            row.update(hash_logical_shape)
            row.update(filter_stats)
            all_rows.append(row)

    result_json = OUT_DIR / "results.json"
    with result_json.open("w", encoding="utf-8") as f:
        json.dump(
            {
                "config": {
                    "db_bench": str(DB_BENCH),
                    "num": NUM,
                    "prefill_ops": PREFILL_OPS,
                    "prefill_keyspace": PREFILL_KEYSPACE,
                    "key_size": KEY_SIZE,
                    "value_size": VALUE_SIZE,
                    "threads": THREADS,
                    "update_reads": UPDATE_READS,
                    "update_writes": UPDATE_WRITES,
                    "a1_numdistinct": A1_NUMDISTINCT,
                    "a1_readwritepercent": A1_READWRITE_PERCENT,
                    "a1_deletepercent": A1_DELETE_PERCENT,
                    "a1_mix_updatepercent": A1_MIX_UPDATE_PERCENT,
                    "a1_mix_putpercent": A1_MIX_PUT_PERCENT,
                    "a1_mix_deletepercent": A1_MIX_DELETE_PERCENT,
                    "fanout": FANOUT,
                    "num_levels": NUM_LEVELS,
                    "target_file_size_base": TARGET_FILE_SIZE_BASE,
                    "total_memtable_multiplier": TOTAL_MEMTABLE_MULTIPLIER,
                    "leveling_write_buffer_size": LEVELING_WRITE_BUFFER_SIZE,
                    "leveling_max_write_buffer_number": LEVELING_MAX_WRITE_BUFFER_NUMBER,
                    "hash_write_buffer_size": HASH_WRITE_BUFFER_SIZE,
                    "hash_max_write_buffer_number": HASH_MAX_WRITE_BUFFER_NUMBER,
                    "level0_file_num_compaction_trigger": LEVEL0_FILE_NUM_COMPACTION_TRIGGER,
                    "max_background_jobs": MAX_BACKGROUND_JOBS,
                    "max_background_compactions": MAX_BACKGROUND_COMPACTIONS,
                    "num_low_pri_threads": NUM_LOW_PRI_THREADS,
                    "num_high_pri_threads": NUM_HIGH_PRI_THREADS,
                    "subcompactions": SUBCOMPACTIONS,
                    "cap_low": CAP_LOW,
                    "cap_medium": CAP_MEDIUM,
                    "cap_high": CAP_HIGH,
                },
                "rows": all_rows,
            },
            f,
            ensure_ascii=False,
            indent=2,
        )

    result_csv = OUT_DIR / "results.csv"
    columns = sorted({k for row in all_rows for k in row.keys()})
    with result_csv.open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=columns)
        writer.writeheader()
        writer.writerows(all_rows)

    angle_groups: Dict[str, List[Dict[str, object]]] = {}
    for row in all_rows:
        angle_groups.setdefault(str(row["angle_title"]), []).append(row)

    md_lines: List[str] = []
    for title in [a.title for a in ANGLES]:
        rows = angle_groups.get(title, [])
        if not rows:
            continue
        md_lines.append(f"## {title}")
        md_lines.append(format_md_table(rows))
        md_lines.append("")

    result_md = OUT_DIR / "results.md"
    result_md.write_text("\n".join(md_lines), encoding="utf-8")

    print("")
    print("=== Done ===")
    print(f"OUT_DIR={OUT_DIR}")
    print(f"results_json={result_json}")
    print(f"results_csv={result_csv}")
    print(f"results_md={result_md}")


if __name__ == "__main__":
    main()

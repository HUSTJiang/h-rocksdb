#!/usr/bin/env python3
'''
NUM=4000000 \
UPDATE_READS=4000000 \
UPDATE_WRITES=4000000 \
THREADS=8 \
CAP_LOW=32768 \
CAP_MEDIUM=65536 \
CAP_HIGH=131072 \
python3 tools/patent_multiple_angles_bench.py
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
    display_name: str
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
    # By default, keep angle execution in a single workload process.
    # Only A4 is allowed to model restart semantics.
    steady_benchmarks: Optional[str] = None
    restart_before_workload: bool = False


@dataclass(frozen=True)
class BackgroundConfig:
    max_background_jobs: int
    max_background_compactions: int
    num_low_pri_threads: int
    num_high_pri_threads: int
    subcompactions: int


@dataclass(frozen=True)
class TopologyConfig:
    fanout: int
    num_levels: int
    level0_file_num_compaction_trigger: int


ROOT = Path(__file__).resolve().parents[1]
DB_BENCH = Path(os.environ.get("DB_BENCH", ROOT / "build" / "db_bench"))
DB_BENCH_HELP = ""

NUM = int(os.environ.get("NUM", "4000000"))
KEY_SIZE = int(os.environ.get("KEY_SIZE", "74"))
VALUE_SIZE = int(os.environ.get("VALUE_SIZE", "12"))
THREADS = int(os.environ.get("THREADS", "8"))
UPDATE_READS = int(os.environ.get("UPDATE_READS", "4000000"))
UPDATE_WRITES = int(os.environ.get("UPDATE_WRITES", "4000000"))
A1_FILL_NUM = int(os.environ.get("A1_FILL_NUM", str(NUM)))
A1_WORKLOAD_NUM = int(os.environ.get("A1_WORKLOAD_NUM", str(NUM)))
A1_NUMDISTINCT = int(os.environ.get("A1_NUMDISTINCT", str(A1_WORKLOAD_NUM)))
A1_MIX_UPDATE_PERCENT = int(os.environ.get("A1_MIX_UPDATE_PERCENT", "32"))
A1_MIX_PUT_PERCENT = int(os.environ.get("A1_MIX_PUT_PERCENT", "49"))
A1_MIX_DELETE_PERCENT = int(os.environ.get("A1_MIX_DELETE_PERCENT", "19"))
A1_MIX_DELETE_IF_EXISTS = os.environ.get("A1_MIX_DELETE_IF_EXISTS", "true").lower() in (
    "1",
    "true",
    "yes",
    "on",
)
A1_VERIFY_GET_ALL = os.environ.get("A1_VERIFY_GET_ALL", "false").lower() in (
    "1",
    "true",
    "yes",
    "on",
)
A1_VERIFY_KEY_COUNT = int(
    os.environ.get("A1_VERIFY_KEY_COUNT", str(max(A1_FILL_NUM, A1_WORKLOAD_NUM)))
)
A1_VERIFY_PREFILL_COUNT = int(
    os.environ.get("A1_VERIFY_PREFILL_COUNT", str(A1_FILL_NUM))
)
DB_BENCH_SEED = os.environ.get("DB_BENCH_SEED", "").strip()

if A1_VERIFY_KEY_COUNT <= 0 or A1_VERIFY_PREFILL_COUNT < 0:
    raise SystemExit("A1 verification key counts must be positive/non-negative.")
if A1_VERIFY_PREFILL_COUNT > A1_VERIFY_KEY_COUNT:
    raise SystemExit(
        "A1_VERIFY_PREFILL_COUNT must not exceed A1_VERIFY_KEY_COUNT."
    )

FANOUT = int(os.environ.get("FANOUT", "4"))
NUM_LEVELS = int(os.environ.get("NUM_LEVELS", "4"))
TARGET_FILE_SIZE_BASE = int(
    os.environ.get("TARGET_FILE_SIZE_BASE", str(4 * 1024 * 1024))
)
MAX_BYTES_FOR_LEVEL_BASE = int(
    os.environ.get(
        "MAX_BYTES_FOR_LEVEL_BASE",
        str(FANOUT * TARGET_FILE_SIZE_BASE),
    )
)
MAX_BYTES_FOR_LEVEL_MULTIPLIER = int(
    os.environ.get("MAX_BYTES_FOR_LEVEL_MULTIPLIER", str(FANOUT))
)

TOTAL_MEMTABLE_MULTIPLIER = int(
    os.environ.get("TOTAL_MEMTABLE_MULTIPLIER", "8")
)
LEVELING_WRITE_BUFFER_SIZE = int(
    os.environ.get(
        "LEVELING_WRITE_BUFFER_SIZE",
        os.environ.get("WRITE_BUFFER_SIZE", str(TARGET_FILE_SIZE_BASE)),
    )
)
LEVELING_MAX_WRITE_BUFFER_NUMBER = int(
    os.environ.get(
        "LEVELING_MAX_WRITE_BUFFER_NUMBER",
        os.environ.get("MAX_WRITE_BUFFER_NUMBER", str(TOTAL_MEMTABLE_MULTIPLIER)),
    )
)
HASH_WRITE_BUFFER_SIZE = int(
    # Production hash memtables apply the fanout multiplier internally so one
    # aggregate flush yields roughly TARGET_FILE_SIZE_BASE per partition.
    os.environ.get("HASH_WRITE_BUFFER_SIZE", str(TARGET_FILE_SIZE_BASE))
)

LEVEL0_FILE_NUM_COMPACTION_TRIGGER = int(
    os.environ.get("LEVEL0_FILE_NUM_COMPACTION_TRIGGER", "4")
)


def check_int_alias_conflict(primary: str, alias: str) -> None:
    if primary not in os.environ or alias not in os.environ:
        return
    if int(os.environ[primary]) != int(os.environ[alias]):
        raise SystemExit(
            f"Conflicting values for {primary} and {alias}: "
            f"{os.environ[primary]} vs {os.environ[alias]}."
        )


check_int_alias_conflict("LEVELING_WRITE_BUFFER_SIZE", "WRITE_BUFFER_SIZE")
check_int_alias_conflict(
    "LEVELING_MAX_WRITE_BUFFER_NUMBER", "MAX_WRITE_BUFFER_NUMBER"
)
if FANOUT != 0 and TOTAL_MEMTABLE_MULTIPLIER % FANOUT != 0:
    raise SystemExit(
        "TOTAL_MEMTABLE_MULTIPLIER must be divisible by FANOUT "
        f"(got {TOTAL_MEMTABLE_MULTIPLIER} and {FANOUT})."
    )
HASH_MAX_WRITE_BUFFER_NUMBER = int(
    os.environ.get(
        "HASH_MAX_WRITE_BUFFER_NUMBER",
        str(TOTAL_MEMTABLE_MULTIPLIER // FANOUT if FANOUT != 0 else TOTAL_MEMTABLE_MULTIPLIER),
    )
)


DEFAULT_TOPOLOGY = TopologyConfig(
    fanout=FANOUT,
    num_levels=NUM_LEVELS,
    level0_file_num_compaction_trigger=LEVEL0_FILE_NUM_COMPACTION_TRIGGER,
)

# Default background settings. Leveling uses subcompactions while hash
# compaction parallelizes through independent background jobs.
LEVELING_BACKGROUND = BackgroundConfig(
    max_background_jobs=10,
    max_background_compactions=8,
    num_low_pri_threads=8,
    num_high_pri_threads=2,
    subcompactions=int(os.environ.get("LEVELING_SUBCOMPACTIONS", "4")),
)
HASH_BACKGROUND = BackgroundConfig(
    max_background_jobs=40,
    max_background_compactions=32,
    num_low_pri_threads=32,
    num_high_pri_threads=8,
    subcompactions=int(os.environ.get("HASH_SUBCOMPACTIONS", "1")),
)

# Passed capacities, names aligned with latest wording.
CAP_LOW = int(os.environ.get("CAP_LOW", "32768"))
CAP_MEDIUM = int(os.environ.get("CAP_MEDIUM", "65536"))
CAP_HIGH = int(os.environ.get("CAP_HIGH", "131072"))

OUT_DIR = Path(
    os.environ.get(
        "OUT_DIR",
        f"/tmp/patent_multiple_angles_{time.strftime('%Y%m%d_%H%M%S')}",
    )
)
LOG_DIR = OUT_DIR / "logs"
DB_DIR = OUT_DIR / "dbs"
CMD_TIMEOUT_SEC = int(os.environ.get("CMD_TIMEOUT_SEC", "1800"))
PREFILL_MODE = os.environ.get("PREFILL_MODE", "unique_random_mt").strip().lower()
DISABLE_BLOCK_CACHE = os.environ.get("DISABLE_BLOCK_CACHE", "false").lower() in (
    "1",
    "true",
    "yes",
    "on",
)
HASH_FILTER_DISABLE_BLOCK_CACHE = os.environ.get(
    "HASH_FILTER_DISABLE_BLOCK_CACHE", "true"
).lower() in (
    "1",
    "true",
    "yes",
    "on",
)
PREFILL_BENCH_BY_MODE = {
    "unique_random_mt": "filluniquerandommt",
    "seq": "fillseq",
}
if PREFILL_MODE not in PREFILL_BENCH_BY_MODE:
    raise SystemExit(
        "PREFILL_MODE must be one of: "
        + ",".join(sorted(PREFILL_BENCH_BY_MODE.keys()))
    )
if A1_VERIFY_GET_ALL and PREFILL_MODE != "unique_random_mt":
    raise SystemExit("A1_VERIFY_GET_ALL requires PREFILL_MODE=unique_random_mt.")
PREFILL_BENCH = PREFILL_BENCH_BY_MODE[PREFILL_MODE]

CASES: List[CaseConfig] = [
    CaseConfig("leveling", "leveling", "leveling", 0),
    CaseConfig("hash_nofilter", "hash_no_filter", "hash_nofilter", 0),
    CaseConfig(
        "hash_low_filter",
        f"hash_{CAP_LOW}(low)_filter",
        "hash_filter",
        CAP_LOW,
    ),
    CaseConfig(
        "hash_medium_filter",
        f"hash_{CAP_MEDIUM}(medium)_filter",
        "hash_filter",
        CAP_MEDIUM,
    ),
    CaseConfig(
        "hash_high_filter",
        f"hash_{CAP_HIGH}(high)_filter",
        "hash_filter",
        CAP_HIGH,
    ),
]

ANGLES: List[AngleConfig] = [
    AngleConfig(
        angle_id="A1",
        title="角度1_生产型随机混合读写",
        # Build a unique-random-key base first; no stats are collected in this phase.
        prepare_benchmarks=PREFILL_BENCH,
        # Keep A1 in a single workload process (no extra steady reopen):
        # collect workload stats first, then wait for compaction and dump final LSM stats.
        workload_benchmarks="resetstats,randommixupdputdel,stats,waitforcompaction,stats",
        workload_bench_name="randommixupdputdel",
        prepare_reads=None,
        prepare_writes=None,
        workload_reads=UPDATE_READS,
        workload_writes=UPDATE_WRITES,
        # filluniquerandommt inserts a unique random permutation over
        # [0, A1_FILL_NUM), so fill range and fill count stay identical.
        prepare_num_override=A1_FILL_NUM,
        workload_extra_args=(
            f"--numdistinct={A1_NUMDISTINCT}",
            f"--mix_updatepercent={A1_MIX_UPDATE_PERCENT}",
            f"--mix_putpercent={A1_MIX_PUT_PERCENT}",
            f"--mix_deletepercent={A1_MIX_DELETE_PERCENT}",
            "--mix_put_if_unique_readonly=true",
            f"--mix_delete_if_exists={'true' if A1_MIX_DELETE_IF_EXISTS else 'false'}",
        ),
        workload_num_override=A1_WORKLOAD_NUM,
        steady_benchmarks=None,
    ),
    AngleConfig(
        angle_id="A2",
        title="角度2_混合负载稳定性",
        prepare_benchmarks=f"{PREFILL_BENCH},waitforcompaction",
        workload_benchmarks="resetstats,readwhilewriting,stats",
        workload_bench_name="readwhilewriting",
        prepare_reads=None,
        prepare_writes=None,
        workload_reads=UPDATE_READS,
        workload_writes=UPDATE_WRITES,
        steady_benchmarks=None,
    ),
    AngleConfig(
        angle_id="A3",
        title="角度3_压实期性能保持",
        prepare_benchmarks=PREFILL_BENCH,
        workload_benchmarks="resetstats,readrandom,stats",
        workload_bench_name="readrandom",
        prepare_reads=None,
        prepare_writes=None,
        workload_reads=UPDATE_READS,
        workload_writes=None,
        prepare_num_override=NUM,
        steady_benchmarks=None,
    ),
    AngleConfig(
        angle_id="A4",
        title="角度4_重启恢复效率",
        prepare_benchmarks=f"{PREFILL_BENCH},waitforcompaction",
        workload_benchmarks="resetstats,readrandom,stats",
        workload_bench_name="readrandom",
        prepare_reads=None,
        prepare_writes=None,
        workload_reads=UPDATE_READS,
        workload_writes=None,
        restart_before_workload=True,
        steady_benchmarks=None,
    ),
    AngleConfig(
        angle_id="A5",
        title="角度5_更新压测吞吐",
        prepare_benchmarks=f"{PREFILL_BENCH},waitforcompaction",
        workload_benchmarks="resetstats,updaterandom,stats",
        workload_bench_name="updaterandom",
        prepare_reads=None,
        prepare_writes=None,
        workload_reads=UPDATE_READS,
        workload_writes=UPDATE_WRITES,
        steady_benchmarks=None,
    ),
]


ONLY_ANGLES = {
    token.strip() for token in os.environ.get("ONLY_ANGLES", "").split(",")
    if token.strip()
}
ONLY_CASES = {
    token.strip() for token in os.environ.get("ONLY_CASES", "").split(",")
    if token.strip()
}
TSV_CASES = [
    token.strip()
    for token in os.environ.get(
        "TSV_CASES",
        "leveling,hash_low_filter,hash_medium_filter,hash_high_filter",
    ).split(",")
    if token.strip()
]
TSV_STRICT_ROWS = os.environ.get("TSV_STRICT_ROWS", "false").lower() in (
    "1",
    "true",
    "yes",
    "on",
)

if ONLY_ANGLES:
    ANGLES = [angle for angle in ANGLES if angle.angle_id in ONLY_ANGLES]
    if not ANGLES:
        raise SystemExit(
            "ONLY_ANGLES is set but no angle matched. "
            "Expected values like A1,A2,A3,A4,A5."
        )

if ONLY_CASES:
    CASES = [case for case in CASES if case.case_name in ONLY_CASES]
    if not CASES:
        raise SystemExit(
            "ONLY_CASES is set but no case matched. "
            "Expected values like leveling,hash_high_filter."
        )

KNOWN_CASE_NAMES = {case.case_name for case in CASES}
unknown_tsv_cases = [name for name in TSV_CASES if name not in KNOWN_CASE_NAMES]
if unknown_tsv_cases and TSV_STRICT_ROWS:
    raise SystemExit(
        "TSV_CASES contains unknown or filtered-out cases: "
        + ",".join(unknown_tsv_cases)
    )
if unknown_tsv_cases:
    TSV_CASES = [name for name in TSV_CASES if name in KNOWN_CASE_NAMES]


def run_cmd(cmd: List[str], log_path: Path) -> None:
    with log_path.open("w", encoding="utf-8") as f:
        subprocess.run(
            cmd,
            stdout=f,
            stderr=subprocess.STDOUT,
            check=True,
            timeout=CMD_TIMEOUT_SEC,
        )


def background_config_for(case: CaseConfig) -> BackgroundConfig:
    return LEVELING_BACKGROUND if case.group == "leveling" else HASH_BACKGROUND


def topology_for(angle: AngleConfig, case: CaseConfig) -> TopologyConfig:
    return DEFAULT_TOPOLOGY


def hash_write_buffer_size(topology: TopologyConfig) -> int:
    _ = topology
    return HASH_WRITE_BUFFER_SIZE


def hash_max_write_buffer_number(topology: TopologyConfig) -> int:
    _ = topology
    return HASH_MAX_WRITE_BUFFER_NUMBER


def topology_label(topology: TopologyConfig) -> str:
    return f"F{topology.fanout}/L{topology.num_levels}"


def common_args(
    angle: AngleConfig,
    case: CaseConfig,
    num_override: Optional[int] = None,
) -> List[str]:
    phase_num = NUM if num_override is None else num_override
    bg = background_config_for(case)
    topology = topology_for(angle, case)
    args = [
        f"--num={phase_num}",
        f"--key_size={KEY_SIZE}",
        f"--value_size={VALUE_SIZE}",
        f"--num_levels={topology.num_levels}",
        "--compression_type=none",
        f"--target_file_size_base={TARGET_FILE_SIZE_BASE}",
        "--stats_interval_seconds=0",
        "--statistics",
        f"--level0_file_num_compaction_trigger={topology.level0_file_num_compaction_trigger}",
        f"--max_bytes_for_level_base={MAX_BYTES_FOR_LEVEL_BASE}",
        f"--max_bytes_for_level_multiplier={MAX_BYTES_FOR_LEVEL_MULTIPLIER}",
        f"--max_background_jobs={bg.max_background_jobs}",
        f"--max_background_compactions={bg.max_background_compactions}",
        f"--num_low_pri_threads={bg.num_low_pri_threads}",
        f"--num_high_pri_threads={bg.num_high_pri_threads}",
        f"--subcompactions={bg.subcompactions}",
        "--secondary_cache_uri=",
        "--use_compressed_secondary_cache=false",
        "--compressed_secondary_cache_size=0",
    ]
    if DISABLE_BLOCK_CACHE or (
        case.group == "hash_filter" and HASH_FILTER_DISABLE_BLOCK_CACHE
    ):
        args.extend(
            [
                "--cache_size=-1",
                "--compressed_cache_size=-1",
                "--cache_index_and_filter_blocks=false",
                "--prepopulate_block_cache=0",
                "--row_cache_size=0",
            ]
        )
    if DB_BENCH_SEED:
        args.append(f"--seed={DB_BENCH_SEED}")
    return args


def case_args(angle: AngleConfig, case: CaseConfig) -> List[str]:
    topology = topology_for(angle, case)
    if case.group == "leveling":
        return [
            f"--write_buffer_size={LEVELING_WRITE_BUFFER_SIZE}",
            f"--max_write_buffer_number={LEVELING_MAX_WRITE_BUFFER_NUMBER}",
            "--whole_key_filtering=true",
        ]

    args = [
        "--num_column_families=2",
        "--num_hot_column_families=2",
        "--column_family_distribution=0,100",
        f"--hash_fanout={topology.fanout}",
        f"--write_buffer_size={hash_write_buffer_size(topology)}",
        f"--max_write_buffer_number={hash_max_write_buffer_number(topology)}",
    ]
    # Upstream db_bench may not support this extended flag.
    if "index_column_family_name" in DB_BENCH_HELP:
        args.append("--index_column_family_name=index")
    if case.group == "hash_filter":
        capacity_by_level = ":".join(
            [str(case.filter_capacity)] * (topology.num_levels - 1)
        )
        args.extend(
            [
                "--hash_cuckoo_filter_enabled",
                "--hash_cuckoo_filter_capacity_by_level="
                f"{capacity_by_level}",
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
        "hash_logical_state": None,
        "hash_logical_levels": None,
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
    state_parts: List[str] = []
    levels: List[Dict[str, object]] = []
    for level_name, partitions, files, avg_per_part, max_per_part, size_mb, compacting in last_rows:
        file_count = int(files)
        size_value = float(size_mb)
        total_files += file_count
        total_mb += size_value
        breakdown_parts.append(f"{level_name}:{files}")
        state_parts.append(
            f"{level_name}:P{partitions}/F{files}/Avg{avg_per_part}/Max{max_per_part}/"
            f"{size_mb}MB/C{compacting}"
        )
        levels.append(
            {
                "level": level_name,
                "partitions": int(partitions),
                "files": file_count,
                "avg_per_part": float(avg_per_part),
                "max_per_part": int(max_per_part),
                "size_mb": size_value,
                "compacting": int(compacting),
            }
        )
    out["hash_logical_sst_total_mb"] = total_mb
    out["hash_logical_sst_total_count"] = total_files
    out["hash_logical_breakdown"] = ",".join(breakdown_parts)
    out["hash_logical_state"] = "; ".join(state_parts)
    out["hash_logical_levels"] = levels
    return out


def format_md_table(rows: List[Dict[str, object]]) -> str:
    header = (
        "| Case | Topology | filter容量(传入) | ops/sec | micros/op | Get P95 | Get P99 | "
        "filter命中率(%) | overflow丢弃率(%) | filter开销(MB) | filter占总SST(%) | "
        "LiveSST大小(MB) | LiveSST数 | LiveAvg(MB) | Hash逻辑分布 |\n"
        "|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|"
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
            "| {case} | {topology} | {cap} | {ops} | {mop} | {p95} | {p99} | {hit} | {ovf} | {fmb} | {fratio} | {sst_mb} | {sst_cnt} | {avg_sst_mb} | {logical_dist} |".format(
                case=row.get("case_display", row["case"]),
                topology=row.get("topology", "N/A"),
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


def format_metric_value(
    row: Dict[str, object],
    key: str,
    digits: int = 2,
    is_int: bool = False,
) -> str:
    value = row.get(key)
    if value is None:
        return "N/A"
    if is_int:
        try:
            return str(int(round(float(value))))
        except (TypeError, ValueError):
            return str(value)
    if isinstance(value, float):
        return f"{value:.{digits}f}"
    return str(value)


def write_summary_tsv(rows: List[Dict[str, object]], output_path: Path) -> None:
    headers = [
        "Case",
        "Topology",
        "filter容量(传入)",
        "ops/sec",
        "Get P95",
        "Get P99",
        "filter命中率(%)",
        "overflow丢弃率(%)",
        "filter开销(MB)",
        "filter占总SST(%)",
        "LiveSST大小(MB)",
        "LiveSST数",
    ]
    with output_path.open("w", encoding="utf-8", newline="") as f:
        writer = csv.writer(f, delimiter="\t")
        writer.writerow(headers)
        for row in rows:
            writer.writerow(
                [
                    row.get("case_display", row.get("case", "N/A")),
                    row.get("topology", "N/A"),
                    row.get("filter_capacity", "N/A"),
                    format_metric_value(row, "ops_sec", is_int=True),
                    format_metric_value(row, "get_p95", digits=3),
                    format_metric_value(row, "get_p99", digits=3),
                    format_metric_value(row, "filter_hit_rate", digits=2),
                    format_metric_value(row, "overflow_drop_ratio", digits=2),
                    format_metric_value(row, "filter_overhead_mb", digits=2),
                    format_metric_value(row, "filter_overhead_ratio_pct", digits=2),
                    format_metric_value(row, "sst_total_mb", digits=2),
                    format_metric_value(row, "sst_total_count", is_int=True),
                ]
            )


def select_tsv_rows(
    all_rows: List[Dict[str, object]],
    angle_order: List[str],
    case_order: List[str],
    strict_rows: bool,
) -> List[Dict[str, object]]:
    matrix: Dict[Tuple[str, str], Dict[str, object]] = {}
    for row in all_rows:
        angle = str(row.get("angle", ""))
        case = str(row.get("case", ""))
        matrix[(angle, case)] = row

    selected: List[Dict[str, object]] = []
    missing: List[Tuple[str, str]] = []
    for angle in angle_order:
        for case in case_order:
            key = (angle, case)
            row = matrix.get(key)
            if row is None:
                missing.append(key)
                continue
            selected.append(row)

    expected = len(angle_order) * len(case_order)
    if strict_rows and (missing or len(selected) != expected):
        missing_text = ", ".join([f"{a}:{c}" for a, c in missing]) or "none"
        raise SystemExit(
            "TSV summary row-matrix is incomplete. "
            f"expected={expected}, got={len(selected)}, missing={missing_text}. "
            "Adjust ONLY_ANGLES/ONLY_CASES/TSV_CASES or set TSV_STRICT_ROWS=false."
        )
    return selected


def format_hash_logical_levels_table(rows: List[Dict[str, object]]) -> str:
    hash_rows: List[Tuple[str, Dict[str, object]]] = []
    for row in rows:
        levels = row.get("hash_logical_levels")
        if not isinstance(levels, list):
            continue
        for level in levels:
            if isinstance(level, dict):
                hash_rows.append((str(row.get("case_display", row["case"])), level))

    if not hash_rows:
        return ""

    lines = [
        "| Case | LogicalLevel | Partitions | Files | Avg/Part | Max/Part | Size(MB) | Compacting |",
        "|---|---|---:|---:|---:|---:|---:|---:|",
    ]
    for case_name, level in hash_rows:
        lines.append(
            "| {case} | {level} | {partitions} | {files} | {avg:.1f} | {max_part} | {size:.1f} | {compacting} |".format(
                case=case_name,
                level=level["level"],
                partitions=level["partitions"],
                files=level["files"],
                avg=float(level["avg_per_part"]),
                max_part=level["max_per_part"],
                size=float(level["size_mb"]),
                compacting=level["compacting"],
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
            steady_log: Optional[Path] = None
            if angle.steady_benchmarks:
                steady_log = LOG_DIR / f"{angle.angle_id}__{case_id}__steady.log"
            topology = topology_for(angle, case)

            print(f"[RUN] {angle.title} / {case.case_name} prepare")
            prepare_cmd = [str(DB_BENCH)] + common_args(
                angle, case, angle.prepare_num_override
            ) + case_args(angle, case) + [
                f"--benchmarks={angle.prepare_benchmarks}",
                f"--db={db_path}",
                f"--threads={THREADS}",
            ]
            if angle.prepare_reads is not None:
                prepare_cmd.append(f"--reads={angle.prepare_reads}")
            if angle.prepare_writes is not None:
                prepare_cmd.append(f"--writes={angle.prepare_writes}")
            if angle.angle_id == "A1" and A1_VERIFY_GET_ALL:
                prepare_cmd.append("--mix_verify_deterministic_prefill=true")
            run_cmd(prepare_cmd, prepare_log)

            if angle.restart_before_workload:
                print(
                    f"[RUN] {angle.title} / {case.case_name} reopen db "
                    "(prepare->workload via separate db_bench process)"
                )

            print(f"[RUN] {angle.title} / {case.case_name} workload")
            workload_benchmarks = angle.workload_benchmarks
            workload_extra_args = list(angle.workload_extra_args)
            if angle.angle_id == "A1" and A1_VERIFY_GET_ALL:
                workload_benchmarks = workload_benchmarks.replace(
                    ",waitforcompaction,stats",
                    ",flush,waitforcompaction,verifygetall,stats",
                )
                if workload_benchmarks == angle.workload_benchmarks:
                    raise SystemExit(
                        "A1 verification requires waitforcompaction in the workload sequence."
                    )
                workload_benchmarks = "mixverifyinit," + workload_benchmarks
                workload_extra_args.extend(
                    [
                        "--mix_verify_get_all=true",
                        "--mix_verify_deterministic_prefill=true",
                        f"--mix_verify_key_count={A1_VERIFY_KEY_COUNT}",
                        f"--mix_verify_prefill_count={A1_VERIFY_PREFILL_COUNT}",
                    ]
                )
            workload_cmd = [str(DB_BENCH)] + common_args(
                angle, case, angle.workload_num_override
            ) + case_args(angle, case) + [
                f"--benchmarks={workload_benchmarks}",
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
            if workload_extra_args:
                workload_cmd.extend(workload_extra_args)
            run_cmd(workload_cmd, workload_log)

            steady_text = ""
            if angle.steady_benchmarks and steady_log is not None:
                print(f"[RUN] {angle.title} / {case.case_name} steady")
                steady_cmd = [str(DB_BENCH)] + common_args(angle, case) + case_args(angle, case) + [
                    f"--benchmarks={angle.steady_benchmarks}",
                    f"--db={db_path}",
                    "--use_existing_db=true",
                    f"--threads={THREADS}",
                ]
                run_cmd(steady_cmd, steady_log)
                steady_text = steady_log.read_text(encoding="utf-8", errors="replace")

            work_text = workload_log.read_text(encoding="utf-8", errors="replace")
            if (
                angle.angle_id == "A1"
                and A1_VERIFY_GET_ALL
                and "A1_POINT_GET_VERIFY PASS" not in work_text
            ):
                raise SystemExit(
                    f"A1 point-Get verification did not report PASS: {workload_log}"
                )
            sst_text = steady_text if steady_text else work_text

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
                parse_sst_shape_by_cf(sst_text, stats_cf)
            )
            if sst_total_mb_physical is None:
                sst_total_mb_physical, sst_total_count_physical, l0_mb_physical = (
                    parse_sst_shape(sst_text)
                )

            hash_logical_shape = (
                parse_hash_logical_shape(sst_text, "index")
                if case.group != "leveling"
                else {
                    "hash_logical_sst_total_mb": None,
                    "hash_logical_sst_total_count": None,
                    "hash_logical_breakdown": None,
                    "hash_logical_state": None,
                    "hash_logical_levels": None,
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
                "case_display": case.display_name,
                "group": case.group,
                "topology": topology_label(topology),
                "fanout": topology.fanout,
                "num_levels": topology.num_levels,
                "level0_file_num_compaction_trigger": topology.level0_file_num_compaction_trigger,
                "max_bytes_for_level_base": MAX_BYTES_FOR_LEVEL_BASE,
                "max_bytes_for_level_multiplier": MAX_BYTES_FOR_LEVEL_MULTIPLIER,
                "write_buffer_size": (
                    LEVELING_WRITE_BUFFER_SIZE
                    if case.group == "leveling"
                    else hash_write_buffer_size(topology)
                ),
                "max_write_buffer_number": (
                    LEVELING_MAX_WRITE_BUFFER_NUMBER
                    if case.group == "leveling"
                    else hash_max_write_buffer_number(topology)
                ),
                "filter_capacity": case.filter_capacity,
                "point_get_verification": (
                    "PASS"
                    if "A1_POINT_GET_VERIFY PASS" in work_text
                    else ("NOT_RUN" if not A1_VERIFY_GET_ALL else "FAIL_OR_MISSING")
                ),
                "point_get_verification_enabled": A1_VERIFY_GET_ALL,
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
                "steady_log": str(steady_log) if steady_log is not None else None,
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
                    "a1_fill_num": A1_FILL_NUM,
                    "a1_workload_num": A1_WORKLOAD_NUM,
                    "key_size": KEY_SIZE,
                    "value_size": VALUE_SIZE,
                    "threads": THREADS,
                    "update_reads": UPDATE_READS,
                    "update_writes": UPDATE_WRITES,
                    "a1_numdistinct": A1_NUMDISTINCT,
                    "a1_mix_updatepercent": A1_MIX_UPDATE_PERCENT,
                    "a1_mix_putpercent": A1_MIX_PUT_PERCENT,
                    "a1_mix_deletepercent": A1_MIX_DELETE_PERCENT,
                    "a1_mix_delete_if_exists": A1_MIX_DELETE_IF_EXISTS,
                    "a1_verify_get_all": A1_VERIFY_GET_ALL,
                    "a1_verify_key_count": A1_VERIFY_KEY_COUNT,
                    "a1_verify_prefill_count": A1_VERIFY_PREFILL_COUNT,
                    "db_bench_seed": DB_BENCH_SEED or None,
                    "fanout": FANOUT,
                    "num_levels": NUM_LEVELS,
                    "default_topology": {
                        "fanout": DEFAULT_TOPOLOGY.fanout,
                        "num_levels": DEFAULT_TOPOLOGY.num_levels,
                        "level0_file_num_compaction_trigger": DEFAULT_TOPOLOGY.level0_file_num_compaction_trigger,
                        "max_bytes_for_level_base": MAX_BYTES_FOR_LEVEL_BASE,
                        "max_bytes_for_level_multiplier": MAX_BYTES_FOR_LEVEL_MULTIPLIER,
                    },
                    "target_file_size_base": TARGET_FILE_SIZE_BASE,
                    "total_memtable_multiplier": TOTAL_MEMTABLE_MULTIPLIER,
                    "leveling_write_buffer_size": LEVELING_WRITE_BUFFER_SIZE,
                    "leveling_max_write_buffer_number": LEVELING_MAX_WRITE_BUFFER_NUMBER,
                    "hash_write_buffer_size": HASH_WRITE_BUFFER_SIZE,
                    "hash_max_write_buffer_number": HASH_MAX_WRITE_BUFFER_NUMBER,
                    "level0_file_num_compaction_trigger": LEVEL0_FILE_NUM_COMPACTION_TRIGGER,
                    "leveling_background": {
                        "max_background_jobs": LEVELING_BACKGROUND.max_background_jobs,
                        "max_background_compactions": LEVELING_BACKGROUND.max_background_compactions,
                        "num_low_pri_threads": LEVELING_BACKGROUND.num_low_pri_threads,
                        "num_high_pri_threads": LEVELING_BACKGROUND.num_high_pri_threads,
                        "subcompactions": LEVELING_BACKGROUND.subcompactions,
                    },
                    "hash_background": {
                        "max_background_jobs": HASH_BACKGROUND.max_background_jobs,
                        "max_background_compactions": HASH_BACKGROUND.max_background_compactions,
                        "num_low_pri_threads": HASH_BACKGROUND.num_low_pri_threads,
                        "num_high_pri_threads": HASH_BACKGROUND.num_high_pri_threads,
                        "subcompactions": HASH_BACKGROUND.subcompactions,
                    },
                    "cap_low": CAP_LOW,
                    "cap_medium": CAP_MEDIUM,
                    "cap_high": CAP_HIGH,
                    "prefill_mode": PREFILL_MODE,
                    "prefill_bench": PREFILL_BENCH,
                    "disable_block_cache": DISABLE_BLOCK_CACHE,
                    "hash_filter_disable_block_cache": HASH_FILTER_DISABLE_BLOCK_CACHE,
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
        hash_levels_table = format_hash_logical_levels_table(rows)
        if hash_levels_table:
            md_lines.append("")
            md_lines.append("### Hash 多层级状态")
            md_lines.append(hash_levels_table)
        md_lines.append("")

    result_md = OUT_DIR / "results.md"
    result_md.write_text("\n".join(md_lines), encoding="utf-8")
    multiple_angles_result_md = OUT_DIR / "multiple_angles_result.md"
    multiple_angles_result_md.write_text("\n".join(md_lines), encoding="utf-8")
    summary_tsv = OUT_DIR / "multiple_angles_summary.tsv"
    tsv_rows = select_tsv_rows(
        all_rows,
        [a.angle_id for a in ANGLES],
        TSV_CASES,
        TSV_STRICT_ROWS,
    )
    write_summary_tsv(tsv_rows, summary_tsv)

    print("")
    print("=== Done ===")
    print(f"OUT_DIR={OUT_DIR}")
    print(f"results_json={result_json}")
    print(f"results_csv={result_csv}")
    print(f"results_md={result_md}")
    print(f"multiple_angles_result_md={multiple_angles_result_md}")
    print(f"multiple_angles_summary_tsv={summary_tsv}")
    print(
        "multiple_angles_summary_tsv_rows="
        f"{len(tsv_rows)} (expected {len(ANGLES)}*{len(TSV_CASES)}="
        f"{len(ANGLES) * len(TSV_CASES)})"
    )


if __name__ == "__main__":
    main()

#!/usr/bin/env python3
"""Run sustained, alternating native / exact / batch-marker workloads.

Each process keeps ONE database open for its entire timed workload. Every CU
undergoes repeated insert/update merge rounds, periodic flush and compaction,
then a checkpoint/reopen verification. The default six 90-second runs provide
nine minutes of workload; setup and final verification are additional.
"""

import argparse
import csv
import datetime
import hashlib
import json
import os
from pathlib import Path
import platform
import statistics
import subprocess
import time


MODES = {
    "native": ["--optimized=0", "--batch-markers=0"],
    "exact": ["--optimized=1", "--batch-markers=0"],
    "marker": ["--optimized=1", "--batch-markers=1"],
}


def percentile(values, fraction):
    values = sorted(values)
    position = (len(values) - 1) * fraction
    lo = int(position)
    hi = min(lo + 1, len(values) - 1)
    return values[lo] + (values[hi] - values[lo]) * (position - lo)


def summarize(data):
    rounds = data["rounds"]
    rows = sum(item["deleted_rows"] for item in rounds)
    merge = sum(item["merge_seconds"] for item in rounds)
    load = data["compaction_seconds"] + sum(sum(item[field] for field in (
        "seed_seconds", "seed_flush_seconds", "merge_seconds", "flush_seconds",
        "compaction_seconds")) for item in rounds)
    cu_times = [seconds for item in rounds for seconds in item["cu_merge_seconds"]]
    memory = [item[stage]["delta_state_bytes"] for item in rounds
              for stage in ("before_seed_flush", "before_delete", "after_delete",
                            "after_flush", "after_compact")]
    gc_rounds = [item for item in rounds if item["compaction_seconds"] > 0]
    first_gc_elapsed = -1
    cumulative_deletes = 0
    for item in rounds:
        cumulative_deletes += item["deleted_rows"]
        if (data["optimized"] and first_gc_elapsed < 0 and
                item["after_compact"]["codec_deletes"] < cumulative_deletes):
            first_gc_elapsed = item["elapsed_seconds"]
    return {
        "rounds": len(rounds), "deleted_rows": rows,
        "workload_wall_seconds": data["workload_wall_seconds"],
        "wall_rows_per_second": rows / data["workload_wall_seconds"],
        "load_flush_compaction_seconds": load,
        "final_compaction_seconds": data["compaction_seconds"],
        "load_flush_compaction_rows_per_second": rows / load,
        "load_flush_compaction_us_per_row": load * 1e6 / rows,
        "merge_seconds": merge, "merge_rows_per_second": rows / merge,
        "merge_us_per_row": merge * 1e6 / rows,
        "cu_merge_p50_ms": percentile(cu_times, .5) * 1e3,
        "cu_merge_p95_ms": percentile(cu_times, .95) * 1e3,
        "cu_merge_p99_ms": percentile(cu_times, .99) * 1e3,
        "wal_bytes_per_deleted_row": data["wal_bytes_written"] / rows,
        "flush_bytes_per_deleted_row": data["flush_bytes_written"] / rows,
        "compact_read_bytes_per_deleted_row": data["compact_bytes_read"] / rows,
        "compact_write_bytes_per_deleted_row": data["compact_bytes_written"] / rows,
        "manifest_live_bytes": data["manifest_bytes_before_checkpoint"],
        "sst_live_bytes": data["live_sst_bytes_before_checkpoint"],
        "wal_live_bytes": data["live_wal_bytes_before_checkpoint"],
        "other_live_bytes": data["other_file_bytes_before_checkpoint"],
        "peak_delta_state_bytes": max(memory),
        "peak_persistent_deletes": max(item["after_flush"]["persistent_deletes"]
                                       for item in rounds),
        "final_persistent_deletes": data["after_compact"]["persistent_deletes"],
        "final_persistent_bytes": data["after_compact"]["persistent_bytes"],
        "logical_deletes_reclaimed": (rows - data["after_compact"]["codec_deletes"]
                                       if data["optimized"] else 0),
        "final_round_latest_sequence": rounds[-1]["latest_sequence"],
        "final_round_oldest_sequence": rounds[-1]["oldest_sequence"],
        "periodic_compactions": len(gc_rounds),
        "compactions_reducing_gdct_count": sum(
            item["after_compact"]["persistent_deletes"] <
            item["after_flush"]["persistent_deletes"] for item in gc_rounds),
        "first_gc_elapsed_seconds": first_gc_elapsed,
        "max_delta_sst_deletions": max(item["delta_sst_deletions"] for item in rounds),
        "verification_seconds": data["verification_seconds"],
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", default="build/gdct_exact_delete_bench")
    parser.add_argument("--output", required=True)
    parser.add_argument("--seconds", type=int, default=90)
    parser.add_argument("--repeats", type=int, default=2)
    parser.add_argument("--modes", default="native,exact,marker")
    parser.add_argument("--cpus", default="")
    parser.add_argument("--rows", type=int, default=4096)
    parser.add_argument("--tables", type=int, default=2)
    parser.add_argument("--cus-per-table", type=int, default=4)
    parser.add_argument("--compact-every", type=int, default=4)
    parser.add_argument("--flush-threshold", type=int, default=65536)
    parser.add_argument("--scan-mode", choices=("mixed", "allversions"),
                        default="mixed")
    parser.add_argument("--eventseq-mode", choices=("shared", "per-row"),
                        default="shared")
    parser.add_argument("--validation-sample", type=int, default=256)
    args = parser.parse_args()
    if min(args.seconds, args.repeats, args.rows, args.tables, args.cus_per_table,
           args.compact_every, args.validation_sample) < 1:
        parser.error("duration and count options must be positive")
    modes = args.modes.split(",")
    if len(set(modes)) != len(modes) or any(mode not in MODES for mode in modes):
        parser.error("modes must be distinct names from native,exact,marker")
    output = Path(args.output).resolve()
    output.mkdir(parents=True, exist_ok=True)
    if any(output.iterdir()):
        parser.error("output directory must be empty")
    binary = str(Path(args.binary).resolve())
    metadata = {"utc_start": datetime.datetime.now(datetime.timezone.utc).isoformat(),
                "arguments": vars(args), "platform": platform.platform(),
                "cpu_affinity": sorted(os.sched_getaffinity(0)),
                "binary": binary,
                "binary_sha256": hashlib.sha256(Path(binary).read_bytes()).hexdigest(),
                "method": "one persistent DB per run; alternating order; no cache dropping",
                "planned_workload_seconds": args.seconds * args.repeats * len(modes)}
    metadata["linked_libraries"] = subprocess.check_output(["ldd", binary], text=True)
    metadata["rocksdb_library_sha256"] = {}
    for line in metadata["linked_libraries"].splitlines():
        fields = line.split()
        if fields and fields[0].startswith("librocksdb") and len(fields) >= 3:
            path = Path(fields[2])
            if path.is_file():
                metadata["rocksdb_library_sha256"][str(path.resolve())] = hashlib.sha256(
                    path.read_bytes()).hexdigest()
    metadata["source_sha256"] = {}
    for source in ("tools/gdct_exact_delete_bench.cc", __file__):
        path = Path(source).resolve()
        metadata["source_sha256"][str(path)] = hashlib.sha256(path.read_bytes()).hexdigest()
    for name, command in (("cpu", ["lscpu"]), ("git_head", ["git", "rev-parse", "HEAD"]),
                          ("git_status", ["git", "status", "--short"])):
        metadata[name] = subprocess.check_output(command, text=True)
    cache = Path(binary).parent / "CMakeCache.txt"
    if cache.exists():
        metadata["cmake_cache"] = cache.read_text()
    (output / "metadata.json").write_text(json.dumps(metadata, indent=2))
    runs = []
    print(f"Planned sustained workload: {metadata['planned_workload_seconds']}s", flush=True)
    with (output / "runs.jsonl").open("w") as raw:
        for repeat in range(args.repeats):
            order = modes if repeat % 2 == 0 else list(reversed(modes))
            for mode in order:
                label = f"{repeat}-{mode}"
                command = [binary, *MODES[mode], f"--duration-seconds={args.seconds}",
                           f"--rows={args.rows}", f"--tables={args.tables}",
                           f"--cus-per-table={args.cus_per_table}",
                           f"--compact-every={args.compact_every}",
                           f"--validate-sample={args.validation_sample}",
                           f"--flush-threshold={args.flush_threshold}",
                           f"--scan-mode={args.scan_mode}",
                           f"--eventseq-mode={args.eventseq_mode}",
                           "--retain-history=0", "--interleaved=1", "--seed-flush=1",
                           "--read-repeats=1", f"--progress-file={output / (label + '.progress.jsonl')}"]
                if args.cpus:
                    command = ["taskset", "-c", args.cpus, *command]
                rss = output / (label + ".peak-rss-kib")
                if Path("/usr/bin/time").exists():
                    command = ["/usr/bin/time", "-f", "%M", "-o", str(rss), *command]
                started = time.monotonic()
                print(f"Starting {label}: one DB for >= {args.seconds}s", flush=True)
                completed = subprocess.run(command, text=True, capture_output=True)
                (output / (label + ".stdout")).write_text(completed.stdout)
                (output / (label + ".stderr")).write_text(completed.stderr)
                if completed.returncode:
                    raise RuntimeError(f"{label} failed ({completed.returncode}); see {output}")
                result = json.loads(completed.stdout)
                if result.get("data_errors") != 0 or not result.get("reopen_verified"):
                    raise RuntimeError(f"{label} failed correctness validation")
                entry = {"mode": mode, "repeat": repeat, "command": command,
                         "process_seconds": time.monotonic() - started,
                         "result": result, "metrics": summarize(result)}
                if rss.exists():
                    entry["metrics"]["process_peak_rss_kib"] = int(rss.read_text().strip())
                runs.append(entry)
                raw.write(json.dumps(entry) + "\n")
                raw.flush()
                print(f"Finished {label}: {entry['metrics']['rounds']} rounds, "
                      f"{entry['metrics']['wall_rows_per_second']:.0f} rows/s", flush=True)
    summary = {}
    records = []
    for mode in modes:
        grouped = [run["metrics"] for run in runs if run["mode"] == mode]
        summary[mode] = {}
        for metric in grouped[0]:
            values = [run[metric] for run in grouped]
            item = {"median": statistics.median(values), "min": min(values), "max": max(values)}
            summary[mode][metric] = item
            records.append({"mode": mode, "metric": metric, **item})
    (output / "summary.json").write_text(json.dumps(summary, indent=2))
    with (output / "summary.csv").open("w", newline="") as file:
        writer = csv.DictWriter(file, fieldnames=("mode", "metric", "median", "min", "max"))
        writer.writeheader()
        writer.writerows(records)
    print(f"Results: {output / 'summary.json'}", flush=True)


if __name__ == "__main__":
    main()

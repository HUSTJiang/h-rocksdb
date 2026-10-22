#!/usr/bin/env python3
"""Run paired native/exact-delete benchmarks; retain every raw result.

Example:
  python3 tools/run_gdct_exact_delete_bench.py --binary build/gdct_exact_delete_bench \
      --output /tmp/gdct-exact-results --cpus 0-3 --repeats 5

Each subprocess creates its own database. Warmups are saved but excluded from
summaries. Pair order alternates to reduce order bias. No cache-dropping or
machine configuration changes are performed.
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

CASES = {
    "batch": ["--flush-threshold=0", "--offset-stride=1", "--seed-flush=1"],
    "batch_64k": ["--flush-threshold=65536", "--offset-stride=1", "--seed-flush=1"],
    "flush_each": ["--flush-threshold=1", "--offset-stride=1", "--seed-flush=1"],
    "sparse": ["--flush-threshold=0", "--offset-stride=8", "--seed-flush=1"],
    "mixed_memtable": ["--flush-threshold=0", "--offset-stride=1", "--seed-flush=0"],
    "interleaved": ["--flush-threshold=1", "--offset-stride=1", "--seed-flush=1", "--interleaved=1"],
    "interleaved_64k": ["--flush-threshold=65536", "--offset-stride=1", "--seed-flush=1", "--interleaved=1"],
    "per_row_eventseq": ["--flush-threshold=0", "--offset-stride=1", "--seed-flush=1", "--eventseq-mode=per-row"],
}


def flatten(obj, prefix=""):
    result = {}
    for key, value in obj.items():
        name = f"{prefix}.{key}" if prefix else key
        if isinstance(value, dict):
            result.update(flatten(value, name))
        elif isinstance(value, list):
            for index, child in enumerate(value):
                if isinstance(child, dict):
                    result.update(flatten(child, f"{name}.{index}"))
        else:
            result[name] = value
    return result


def aggregate(data):
    rounds = data["rounds"]
    totals = {key: sum(row[key] for row in rounds)
              for key, value in rounds[0].items()
              if type(value) in (int, float) and
              (key.endswith("_seconds") or key in
               ("deleted_rows", "point_queries", "multiget_queries"))}
    totals["merge_rows_per_second"] = totals["deleted_rows"] / totals["merge_seconds"]
    totals["seed_and_merge_seconds"] = totals["seed_seconds"] + totals["merge_seconds"]
    totals["load_and_flush_seconds"] = (totals["seed_and_merge_seconds"] +
                                        totals["seed_flush_seconds"] + totals["flush_seconds"])
    totals["peak_delta_memtable_after_delete_bytes"] = max(
        row["after_delete"]["delta_memtable_bytes"] for row in rounds)
    totals["peak_delete_added_memtable_bytes"] = max(
        row["after_delete"]["delta_memtable_bytes"] - row["before_delete"]["delta_memtable_bytes"]
        for row in rounds)
    totals["peak_delta_state_after_delete_bytes"] = max(
        row["after_delete"]["delta_state_bytes"] for row in rounds)
    totals["sst_and_manifest_bytes_before_checkpoint"] = (
        data["live_sst_bytes_before_checkpoint"] +
        data["manifest_bytes_before_checkpoint"])
    data["totals"] = totals


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", default="build/gdct_exact_delete_bench")
    parser.add_argument("--output", required=True)
    parser.add_argument("--cpus", default="")
    parser.add_argument("--repeats", type=int, default=5)
    parser.add_argument("--rows", type=int, default=4096)
    parser.add_argument("--tables", type=int, default=2)
    parser.add_argument("--cus-per-table", type=int, default=4)
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--cases", default=",".join(CASES))
    parser.add_argument("--no-warmup", action="store_true")
    args = parser.parse_args()
    if min(args.repeats, args.rows, args.tables, args.cus_per_table, args.rounds) < 1:
        parser.error("counts must be positive")
    cases = args.cases.split(",")
    if any(case not in CASES for case in cases):
        parser.error("unknown case")
    output = Path(args.output).resolve()
    output.mkdir(parents=True, exist_ok=True)
    if (output / "runs.jsonl").exists():
        parser.error("output already contains runs.jsonl; use a fresh directory")
    binary = str(Path(args.binary).resolve())
    metadata = {"utc_start": datetime.datetime.now(datetime.timezone.utc).isoformat(),
                "platform": platform.platform(), "cpu_affinity": sorted(os.sched_getaffinity(0)),
                "requested_cpus": args.cpus, "arguments": vars(args),
                "binary": binary, "host_cpu_count": os.cpu_count()}
    metadata["binary_sha256"] = hashlib.sha256(Path(binary).read_bytes()).hexdigest()
    # The CMake target may link the shared library, so identify that build too.
    libraries = subprocess.run(["ldd", binary], text=True, capture_output=True)
    metadata["linked_libraries"] = libraries.stdout
    metadata["rocksdb_library_sha256"] = {}
    for line in libraries.stdout.splitlines():
        fields = line.split()
        if fields and fields[0].startswith("librocksdb") and len(fields) >= 3:
            path = Path(fields[2])
            if path.is_file():
                metadata["rocksdb_library_sha256"][str(path.resolve())] = hashlib.sha256(
                    path.read_bytes()).hexdigest()
    cache = Path(binary).parent / "CMakeCache.txt"
    if cache.exists():
        metadata["cmake_cache"] = cache.read_text()
    for name, cmd in [("cpu", ["lscpu"]), ("git_head", ["git", "rev-parse", "HEAD"]),
                      ("git_status", ["git", "status", "--short"])]:
        metadata[name] = subprocess.check_output(cmd, text=True)
    (output / "metadata.json").write_text(json.dumps(metadata, indent=2))
    runs = []
    with (output / "runs.jsonl").open("w") as out:
        for case in cases:
            for repeat in range(-int(not args.no_warmup), args.repeats):
                order = [0, 1] if repeat % 2 == 0 else [1, 0]
                for optimized in order:
                    label = f"{case}-{'warmup' if repeat < 0 else repeat}-{'exact' if optimized else 'native'}"
                    command = [binary, f"--optimized={optimized}", f"--rows={args.rows}",
                               f"--tables={args.tables}", f"--cus-per-table={args.cus_per_table}",
                               f"--rounds={args.rounds}", *CASES[case]]
                    if args.cpus:
                        command = ["taskset", "-c", args.cpus, *command]
                    rss_file = output / (label + ".peak-rss-kib")
                    if Path("/usr/bin/time").is_file():
                        command = ["/usr/bin/time", "-f", "%M", "-o", str(rss_file), *command]
                    start = time.monotonic()
                    completed = subprocess.run(command, text=True, capture_output=True)
                    (output / (label + ".stdout")).write_text(completed.stdout)
                    (output / (label + ".stderr")).write_text(completed.stderr)
                    if completed.returncode:
                        raise RuntimeError(f"{label}: exit {completed.returncode}; see {output}")
                    try:
                        data = json.loads(completed.stdout)
                    except json.JSONDecodeError as exc:
                        raise RuntimeError(f"{label}: invalid JSON; see saved stdout") from exc
                    if data.get("data_errors") != 0 or data.get("reopen_verified") is not True:
                        raise RuntimeError(f"{label}: correctness verification did not pass")
                    aggregate(data)
                    if rss_file.exists():
                        data["process_peak_rss_kib"] = int(rss_file.read_text().strip())
                    entry = {"case": case, "repeat": repeat, "optimized": bool(optimized),
                             "process_seconds": time.monotonic() - start,
                             "command": command, "result": data}
                    out.write(json.dumps(entry) + "\n")
                    out.flush()
                    print(f"{label}: completed in {entry['process_seconds']:.3f}s", flush=True)
                    if repeat >= 0:
                        runs.append(entry)
    summary = {}
    records = []
    for case in cases:
        grouped = {mode: [flatten(run["result"]) for run in runs
                          if run["case"] == case and run["optimized"] == mode]
                   for mode in (False, True)}
        common = set.intersection(*(set(row) for rows in grouped.values() for row in rows))
        summary[case] = {}
        for metric in sorted(common):
            samples = {mode: [row[metric] for row in rows] for mode, rows in grouped.items()}
            if not all(type(value) in (int, float) for values in samples.values() for value in values):
                continue
            native = statistics.median(samples[False])
            exact = statistics.median(samples[True])
            item = {"native_median": native, "exact_median": exact,
                    "change_percent": (exact / native - 1) * 100 if native else None,
                    "native_min": min(samples[False]), "native_max": max(samples[False]),
                    "exact_min": min(samples[True]), "exact_max": max(samples[True])}
            summary[case][metric] = item
            records.append({"case": case, "metric": metric, **item})
    (output / "summary.json").write_text(json.dumps(summary, indent=2))
    with (output / "summary.csv").open("w", newline="") as out:
        writer = csv.DictWriter(out, fieldnames=list(records[0]))
        writer.writeheader()
        writer.writerows(records)
    print(f"Results: {output / 'summary.json'}", flush=True)


if __name__ == "__main__":
    main()

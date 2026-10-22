#!/usr/bin/env python3
"""Compare equal simulation workloads, alternating native deletes and GDCT."""

import argparse
import datetime
import hashlib
import json
import os
from pathlib import Path
import statistics
import subprocess
import time


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", default="build/gdct_simulation_bench")
    parser.add_argument("--output", required=True)
    parser.add_argument("--cu-count", type=int, default=768)
    parser.add_argument("--repeats", type=int, default=2)
    parser.add_argument("--rows", type=int, default=60000)
    parser.add_argument("--update-rows", type=int, default=5000)
    args = parser.parse_args()
    if min(args.cu_count, args.repeats, args.rows, args.update_rows) <= 0:
        parser.error("counts must be positive")
    if args.update_rows > args.rows:
        parser.error("update rows cannot exceed initial rows")
    output = Path(args.output).resolve()
    output.mkdir(parents=True, exist_ok=True)
    if any(output.iterdir()):
        parser.error("output directory must be empty")
    binary = Path(args.binary).resolve()
    metadata = {
        "started_utc": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "arguments": vars(args),
        "binary_sha256": hashlib.sha256(binary.read_bytes()).hexdigest(),
        "cpu_affinity": sorted(os.sched_getaffinity(0)),
        "comparison": "same gdct mode, L0 settings and verification; only delete fast path differs",
        "primary_metric": "writer_seconds: fixed workload wall time, including scans and merge commits",
        "merge_metric": "merge_txn_seconds_sum sums concurrent transactions, not wall time",
        "limitations": ["simulation, not upper-layer application binary",
                        "historical harness disables background GDCT GC",
                        "no CU-table value materialization in this harness",
                        "single host; repeated runs do not establish statistical significance"],
    }
    for name, command in (("cpu", ["lscpu"]), ("head", ["git", "rev-parse", "HEAD"]),
                          ("working_tree", ["git", "status", "--short"])):
        metadata[name] = subprocess.check_output(command, text=True)
    libraries = subprocess.check_output(["ldd", str(binary)], text=True)
    metadata["linked_libraries"] = libraries
    metadata["library_sha256"] = {}
    for line in libraries.splitlines():
        fields = line.split()
        if fields and fields[0].startswith("librocksdb") and len(fields) > 2:
            path = Path(fields[2]).resolve()
            metadata["library_sha256"][str(path)] = hashlib.sha256(path.read_bytes()).hexdigest()
    paths = subprocess.check_output(["git", "diff", "--name-only"], text=True).splitlines()
    paths += ["delta/gdct_delete_memtable.h", "delta/gdct_delete_memtable.cc", __file__]
    metadata["source_sha256"] = {
        str(Path(p)): hashlib.sha256(Path(p).read_bytes()).hexdigest()
        for p in paths if Path(p).is_file() and not p.startswith("docs/")
    }
    (output / "metadata.json").write_text(json.dumps(metadata, indent=2))
    runs = []
    expected_deletes = args.cu_count * (args.rows + 2 * args.update_rows)
    with (output / "runs.jsonl").open("w") as record:
        for repeat in range(args.repeats):
            modes = ["native", "marker"] if repeat % 2 == 0 else ["marker", "native"]
            for mode in modes:
                label = f"{repeat}-{mode}"
                command = [str(binary), "--mode=gdct",
                           f"--enable_gdct_delete_fast_path={int(mode == 'marker')}",
                           "--enable_gdct_batch_markers=1",
                           f"--db_root={output / 'databases' / label}",
                           f"--archive_log_dir={output / 'logs' / label}",
                           f"--cuid_count={args.cu_count}", f"--rows_per_cuid={args.rows}",
                           f"--update_rows_per_merge={args.update_rows}",
                           "--update_merge_rounds=2", "--table_count=4",
                           "--active_table_count=4", "--writer_threads_per_table=2",
                           "--scan_threads=0", "--report_interval_seconds=10",
                           "--destroy_after=true"]
                (output / f"{label}.command.json").write_text(json.dumps(command, indent=2))
                print(f"Starting {label}: {args.cu_count} CUs, {expected_deletes} deletes", flush=True)
                started = time.monotonic()
                with (output / f"{label}.json").open("w") as out, \
                     (output / f"{label}.log").open("w") as err:
                    completed = subprocess.run(command, stdout=out, stderr=err)
                if completed.returncode:
                    raise RuntimeError(f"{label} failed: {completed.returncode}; inspect its log")
                data = json.loads((output / f"{label}.json").read_text())
                expected = {"completed_cuids": args.cu_count,
                            "inserted_rows": args.cu_count * args.rows,
                            "update_rows": args.cu_count * 2 * args.update_rows,
                            "merge_delete_rows": expected_deletes, "data_errors": 0}
                for key, value in expected.items():
                    if data[key] != value:
                        raise RuntimeError(f"{label}: {key}={data[key]}, expected {value}")
                entry = {"mode": mode, "repeat": repeat, "result": data,
                         "process_seconds": time.monotonic() - started}
                runs.append(entry)
                record.write(json.dumps(entry) + "\n")
                record.flush()
                print(f"Finished {label}: workload {data['writer_seconds']}s; "
                      f"merge transaction sum {data['merge_txn_seconds_sum']}s", flush=True)
    metrics = ["writer_seconds", "mode_wall_seconds", "merge_txn_seconds_sum",
               "merge_prescan_seconds_sum", "merge_txn_p50_us", "merge_txn_p95_us",
               "merge_txn_p99_us", "wal_bytes", "flush_write_bytes",
               "compact_read_bytes", "compact_write_bytes", "live_sst_bytes"]
    summary = {}
    for metric in metrics:
        native = [r["result"][metric] for r in runs if r["mode"] == "native"]
        marker = [r["result"][metric] for r in runs if r["mode"] == "marker"]
        a, b = statistics.median(native), statistics.median(marker)
        summary[metric] = {"native": native, "marker": marker,
                           "native_median": a, "marker_median": b,
                           "reduction_percent": 100 * (a - b) / a if a else None}
    (output / "summary.json").write_text(json.dumps(summary, indent=2))
    print(json.dumps(summary["writer_seconds"]), flush=True)


if __name__ == "__main__":
    main()

#!/usr/bin/env python3
"""Compare foreground/flush GDCT with unpartitioned 64 MiB/partitioned 256 MiB."""

import argparse
import datetime
import hashlib
import json
import os
from pathlib import Path
import statistics
import subprocess
import time


CASES = [
    ("foreground-64", False, False, 64 << 20),
    ("flush-64", True, False, 64 << 20),
    ("foreground-partition-256", False, True, 256 << 20),
    ("flush-partition-256", True, True, 256 << 20),
]


def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", default="build/gdct_simulation_bench")
    parser.add_argument("--output", required=True)
    parser.add_argument("--cu-count", type=int, default=3600)
    parser.add_argument("--rows", type=int, default=4096)
    parser.add_argument("--update-rows", type=int, default=512)
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--partition-target-tables", type=int, default=1)
    args = parser.parse_args()
    if min(args.cu_count, args.rows, args.update_rows, args.repeats,
           args.partition_target_tables) <= 0:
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
        "cases": CASES,
        "binary_sha256": digest(binary),
        "cpu_affinity": sorted(os.sched_getaffinity(0)),
        "primary_metrics": ["writer_seconds", "writer_plus_compact_seconds"],
        "limitations": [
            "Local filesystem; no OBS request latency or bandwidth simulation.",
            "Simulation uses transaction calls; it does not execute SQL or write CU values.",
            "Partition comparisons also change MemTable size, as requested.",
            "Test target is explicit: default production target 32 would not split nine tables.",
            "Final manual CompactRange standardizes drain work; it is extra test work.",
            "Merge/flush/compaction sums overlap and are not wall times.",
            "Exact GDCT counters are instantaneous, not peaks; GC is asynchronous.",
            "GaussDB's 10000-sequence GC fence leaves an incomplete final interval unreclaimed.",
        ],
    }
    for name, command in (("cpu", ["lscpu"]),
                          ("head", ["git", "rev-parse", "HEAD"]),
                          ("working_tree", ["git", "status", "--short"])):
        metadata[name] = subprocess.check_output(command, text=True)
    metadata["linked_libraries"] = subprocess.check_output(
        ["ldd", str(binary)], text=True)
    metadata["library_sha256"] = {}
    for line in metadata["linked_libraries"].splitlines():
        fields = line.split()
        if fields and fields[0].startswith("librocksdb") and len(fields) > 2:
            path = Path(fields[2]).resolve()
            metadata["library_sha256"][str(path)] = digest(path)
    paths = subprocess.check_output(
        ["git", "diff", "--name-only"], text=True).splitlines() + [__file__]
    metadata["source_sha256"] = {
        p: digest(p) for p in paths if Path(p).is_file() and not p.startswith("docs/")
    }
    (output / "metadata.json").write_text(json.dumps(metadata, indent=2) + "\n")
    runs = []
    with (output / "runs.jsonl").open("w") as record:
        for repeat in range(args.repeats):
            # Rotate starting case; reverse alternate rounds to reduce order bias.
            order = CASES[repeat % 4:] + CASES[:repeat % 4]
            if repeat % 2:
                order = order[::-1]
            for name, flush, partition, memtable in order:
                label = f"{repeat}-{name}"
                command = [
                    str(binary), "--mode=gdct_only", "--workload_model=table_active",
                    f"--enable_partition={int(partition)}",
                    f"--enable_gdct_flush_interception={int(flush)}",
                    "--enable_gdct_delete_fast_path=1", "--enable_gdct_batch_markers=1",
                    f"--write_buffer_size={memtable}", "--enable_background_gc=true",
                    f"--l0_target_tables_per_partition={args.partition_target_tables}",
                    "--l0_split_factor=2", "--l0_min_tables_to_split=2",
                    "--compact_after_write=true", "--destroy_after=true",
                    f"--db_root={output / 'databases' / label}",
                    f"--archive_log_dir={output / 'logs' / label}",
                    f"--cuid_count={args.cu_count}", f"--rows_per_cuid={args.rows}",
                    f"--update_rows_per_merge={args.update_rows}",
                    "--update_merge_rounds=2", "--late_writer_rows_per_merge=0",
                    "--table_count=9", "--active_table_count=4",
                    "--writer_threads_per_table=4", "--scan_threads=0",
                    "--report_interval_seconds=10",
                ]
                (output / f"{label}.command.json").write_text(
                    json.dumps(command, indent=2) + "\n")
                print(f"Starting {label}", flush=True)
                started = time.monotonic()
                with (output / f"{label}.json").open("w") as out, \
                     (output / f"{label}.log").open("w") as err:
                    completed = subprocess.run(command, stdout=out, stderr=err)
                if completed.returncode:
                    raise RuntimeError(f"{label} failed; inspect its log")
                data = json.loads((output / f"{label}.json").read_text())
                expected = {
                    "completed_cuids": args.cu_count,
                    "inserted_rows": args.cu_count * args.rows,
                    "update_rows": args.cu_count * 2 * args.update_rows,
                    "merge_delete_rows": args.cu_count * (args.rows + 2 * args.update_rows),
                    "data_errors": 0, "enable_partition": partition,
                    "write_buffer_size": memtable,
                    "enable_gdct_flush_interception": flush,
                    "enable_background_gc": True,
                }
                for key, value in expected.items():
                    if data[key] != value:
                        raise RuntimeError(f"{label}: {key}={data[key]}, expected {value}")
                data["writer_plus_compact_seconds"] = (
                    data["writer_seconds"] + data["manual_compact_seconds"])
                entry = {"case": name, "repeat": repeat, "result": data,
                         "process_seconds": time.monotonic() - started}
                runs.append(entry)
                record.write(json.dumps(entry) + "\n")
                record.flush()
                print(f"Finished {label}: workload {data['writer_seconds']}s; "
                      f"with final compact {data['writer_plus_compact_seconds']:.1f}s; "
                      f"partitions {data['delta_l0_precompact']['partition_count']}", flush=True)
    metrics = [
        "writer_seconds", "writer_plus_compact_seconds", "mode_wall_seconds",
        "manual_compact_seconds", "merge_txn_seconds_sum", "merge_prescan_seconds_sum",
        "merge_txn_p95_us", "insert_put_p95_us", "wal_bytes", "flush_write_bytes",
        "compact_read_bytes", "compact_write_bytes", "live_sst_bytes",
        "manifest_write_io_count", "manifest_total_bytes", "write_stall_micros",
        "flush_time_micros", "compaction_time_micros", "flush_count", "compaction_count",
        "gdct_exact_deletes_before_compact", "gdct_exact_bytes_before_compact",
        "gdct_exact_deletes_after_compact", "gdct_exact_bytes_after_compact",
        "last_sequence_after_compact", "oldest_sequence_after_compact",
    ]
    summary = {}
    for name, _, _, _ in CASES:
        samples = [run["result"] for run in runs if run["case"] == name]
        summary[name] = {
            metric: {"values": [s[metric] for s in samples],
                     "median": statistics.median(s[metric] for s in samples)}
            for metric in metrics
        }
        summary[name]["actual_partition_counts"] = [
            s["delta_l0_precompact"]["partition_count"] for s in samples]
    (output / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    for name, _, _, _ in CASES:
        print(f"{name}: workload median {summary[name]['writer_seconds']['median']:.1f}s; "
              f"with compact {summary[name]['writer_plus_compact_seconds']['median']:.1f}s")


if __name__ == "__main__":
    main()

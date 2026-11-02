#!/usr/bin/env python3
"""Native tombstones versus foreground GDCT, with SST-only delay sensitivity."""
import argparse
import datetime
import hashlib
import json
import os
from pathlib import Path
import statistics
import subprocess
import time


PROFILES = {
    "local": (0, 0, 0),
    "sst-2ms-256MiB": (2000, 10000, 256),
    "sst-10ms-128MiB": (10000, 50000, 128),
}


def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", required=True)
    parser.add_argument("--binary", default="build/gdct_simulation_bench")
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--cu-count", type=int, default=3600)
    parser.add_argument("--rows", type=int, default=4096)
    parser.add_argument("--update-rows", type=int, default=512)
    parser.add_argument("--write-buffer-mib", type=int, default=256)
    parser.add_argument("--profiles", nargs="+", choices=PROFILES, default=list(PROFILES))
    args = parser.parse_args()
    if min(args.repeats, args.cu_count, args.rows, args.update_rows,
           args.write_buffer_mib) <= 0:
        parser.error("counts must be positive")
    if args.update_rows > args.rows:
        parser.error("update rows exceed initial rows")
    output = Path(args.output).resolve()
    output.mkdir(parents=True, exist_ok=True)
    if any(output.iterdir()):
        parser.error("output must be empty")
    binary = Path(args.binary).resolve()
    paths = subprocess.check_output(["git", "diff", "--name-only"], text=True).splitlines()
    paths += [__file__, "tools/sst_delay_env.h", "tools/sst_delay_env_test.cc"]
    libraries = subprocess.check_output(["ldd", str(binary)], text=True)
    metadata = {
        "started_utc": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "arguments": vars(args), "profiles": PROFILES,
        "head": subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip(),
        "binary_sha256": digest(binary), "linked_libraries": libraries,
        "source_sha256": {p: digest(p) for p in paths if not p.startswith("docs/")},
        "cpu_affinity": sorted(os.sched_getaffinity(0)),
        "baseline": "Same GaussDB transaction stack and delta CF, GDCT and L0 partition off; native point tombstones.",
        "model": {
            "scope": "SST data only; WAL/MANIFEST remain local",
            "read": "1 MiB GET ranges, shared 256 MiB logical LRU, shared in-flight fetches",
            "write": "Local staging, one simulated upload at Sync/Fsync/Close; no per-Append RTT",
            "bandwidth": "Aggregate per direction, read and upload budgets independent",
            "limitations": [
                "Hypothetical sensitivity parameters, not measured OBS values.",
                "No HEAD/LIST/DELETE latency, retries, jitter, multipart overlap or async upload.",
                "Actual bytes backed by local filesystem; simulated cache stores metadata only.",
                "RocksDB block cache is additional; uploads do not prewarm logical range cache.",
                "No SQL, CU-table writes or independent user scans; merge scans always run.",
                "One final CompactRange does not imply complete physical reclamation.",
                "Per-phase sums and injected wait sums overlap across threads.",
            ],
        },
    }
    metadata["library_sha256"] = {}
    for line in libraries.splitlines():
        fields = line.split()
        if fields and fields[0].startswith("librocksdb") and len(fields) > 2:
            metadata["library_sha256"][fields[2]] = digest(fields[2])
    (output / "metadata.json").write_text(json.dumps(metadata, indent=2) + "\n")
    runs = []
    with (output / "runs.jsonl").open("w") as record:
        for repeat in range(args.repeats):
            profiles = args.profiles[repeat % len(args.profiles):] + args.profiles[:repeat % len(args.profiles)]
            for index, profile in enumerate(profiles):
                cases = ["native", "gdct"] if (repeat + index) % 2 == 0 else ["gdct", "native"]
                read_us, upload_us, bandwidth = PROFILES[profile]
                for case in cases:
                    label = f"{repeat}-{profile}-{case}"
                    command = [
                        str(binary), "--mode=" + ("vanilla" if case == "native" else "gdct_only"),
                        "--vanilla_workload_cf=delta", "--workload_model=table_active",
                        "--enable_partition=0", f"--write_buffer_size={args.write_buffer_mib << 20}",
                        "--enable_gdct=" + ("0" if case == "native" else "1"),
                        "--enable_gdct_flush_interception=false", "--enable_gdct_delete_fast_path=1",
                        "--enable_gdct_batch_markers=1", "--enable_background_gc=true",
                        "--compact_after_write=true", "--destroy_after=true",
                        f"--db_root={output / 'databases' / label}",
                        f"--archive_log_dir={output / 'logs' / label}",
                        f"--cuid_count={args.cu_count}", f"--rows_per_cuid={args.rows}",
                        f"--update_rows_per_merge={args.update_rows}",
                        "--update_merge_rounds=2", "--late_writer_rows_per_merge=0",
                        "--table_count=9", "--active_table_count=4", "--writer_threads_per_table=4",
                        "--scan_threads=0", f"--sst_read_latency_us={read_us}",
                        f"--sst_upload_latency_us={upload_us}", f"--sst_bandwidth_mib_per_sec={bandwidth}",
                        "--sst_cache_mib=256", "--sst_read_chunk_kib=1024",
                    ]
                    (output / f"{label}.command.json").write_text(json.dumps(command, indent=2) + "\n")
                    print(f"Starting {label}", flush=True)
                    start = time.monotonic()
                    with (output / f"{label}.json").open("w") as stdout, (output / f"{label}.log").open("w") as stderr:
                        run = subprocess.run(command, stdout=stdout, stderr=stderr)
                    if run.returncode:
                        raise RuntimeError(f"{label}: exit {run.returncode}; inspect log")
                    result = json.loads((output / f"{label}.json").read_text())
                    expected = {
                        "data_errors": 0, "completed_cuids": args.cu_count,
                        "inserted_rows": args.cu_count * args.rows,
                        "update_rows": args.cu_count * 2 * args.update_rows,
                        "merge_delete_rows": args.cu_count * (args.rows + 2 * args.update_rows),
                        "workload_cf": "delta", "enable_partition": False,
                        "enable_gdct": case == "gdct", "write_buffer_size": args.write_buffer_mib << 20,
                        "enable_gdct_flush_interception": False,
                        "sst_read_latency_us": read_us, "sst_upload_latency_us": upload_us,
                        "sst_bandwidth_mib_per_sec": bandwidth,
                    }
                    for key, value in expected.items():
                        if result[key] != value:
                            raise RuntimeError(f"{label}: {key}={result[key]}, expected {value}")
                    if profile != "local" and not (result["sst_final_io"]["get_requests"] and result["sst_final_io"]["upload_requests"]):
                        raise RuntimeError("SST delay injection did not execute")
                    result["writer_plus_compact_seconds"] = result["writer_seconds"] + result["manual_compact_seconds"]
                    item = {"profile": profile, "case": case, "repeat": repeat, "result": result,
                            "process_seconds": time.monotonic() - start}
                    runs.append(item)
                    record.write(json.dumps(item) + "\n")
                    record.flush()
                    print(f"Finished {label}: workload {result['writer_seconds']:.1f}s; "
                          f"with compact {result['writer_plus_compact_seconds']:.1f}s; "
                          f"CPU {result['process_cpu_seconds']:.1f}s; "
                          f"stall {result['write_stall_micros']/1e6:.1f}s", flush=True)
    summary = {}
    for profile in args.profiles:
        summary[profile] = {}
        for case in ["native", "gdct"]:
            data = [r["result"] for r in runs if r["profile"] == profile and r["case"] == case]
            metrics = {}
            for key, value in data[0].items():
                if isinstance(value, (float, int)) and not isinstance(value, bool):
                    values = [d[key] for d in data]
                    metrics[key] = {"values": values, "median": statistics.median(values)}
            for phase in ["sst_workload_io", "sst_final_io"]:
                metrics[phase] = {key: {"values": [d[phase][key] for d in data],
                                       "median": statistics.median(d[phase][key] for d in data)}
                                  for key in data[0][phase]}
            summary[profile][case] = metrics
    (output / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    for profile, cases in summary.items():
        native = cases["native"]["writer_seconds"]["median"]
        gdct = cases["gdct"]["writer_seconds"]["median"]
        change = f"{(gdct/native-1)*100:+.1f}%" if native > 0 else "N/A (native time rounded to zero)"
        print(f"{profile}: native {native:.1f}s; GDCT {gdct:.1f}s; "
              f"GDCT time change {change}", flush=True)


if __name__ == "__main__":
    main()

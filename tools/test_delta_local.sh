#!/usr/bin/env bash
set -euo pipefail

repo_root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
build_dir=${BUILD_DIR:-"$repo_root/build-local-tests"}
if [[ $# == 1 && $1 == --help ]]; then
  echo "Usage: $0 [smoke]  (environment: BUILD_DIR, JOBS, TMPDIR)"
  echo "Larger workload: \"$build_dir/gdct_simulation_bench\" --mode=gdct --cuid_count=500 --rows_per_cuid=60000"
  exit 0
fi
if (( $# > 1 )) || [[ ${1:-smoke} != smoke ]]; then
  echo "Usage: $0 [smoke]" >&2
  exit 2
fi

cmake -S "$repo_root" -B "$build_dir" -DCMAKE_BUILD_TYPE=Release \
  -DROCKSDB_BUILD_SHARED=OFF -DWITH_BENCHMARK_TOOLS=ON -DWITH_GFLAGS=OFF \
  -DFAIL_ON_WARNINGS=OFF
cmake --build "$build_dir" --target gdct_simulation_bench --parallel "${JOBS:-2}"

python3 - "$build_dir/gdct_simulation_bench" <<'PY'
import json
import subprocess
import sys
import tempfile

cuids, rows, update_rows, rounds, scans = 4, 128, 32, 2, 2
inserted = cuids * rows
updated = cuids * rounds * update_rows

with tempfile.TemporaryDirectory(prefix="rocksdb-delta-") as db_root:
    for mode in ("vanilla", "partition", "gdct_only", "gdct"):
        command = [
            sys.argv[1], f"--mode={mode}", f"--db_root={db_root}",
            "--vanilla_workload_cf=delta", "--workload_model=table_active",
            "--table_count=2", "--active_table_count=2", "--writer_threads_per_table=1",
            f"--cuid_count={cuids}", f"--rows_per_cuid={rows}",
            f"--update_rows_per_merge={update_rows}", f"--update_merge_rounds={rounds}",
            "--scan_threads=1", f"--scans_per_cuid={scans}", "--scan_range_rows=32",
            # Keep this small workload in memory until the manual compaction.
            "--write_buffer_size=16777216",
            "--get_sample_interval=1", "--compact_after_write=true", "--destroy_after=true",
        ]
        result = json.loads(subprocess.check_output(command, text=True))
        gdct = mode in ("gdct_only", "gdct")
        expected = {
            "mode": mode,
            "workload_cf": "delta",
            "enable_partition": mode in ("partition", "gdct"),
            "enable_gdct": gdct,
            "gdct_exact_deletes_before_compact": inserted + updated if gdct else 0,
            "completed_tables": 2,
            "completed_cuids": cuids,
            "inserted_rows": inserted,
            "update_rows": updated,
            "merge_delete_rows": inserted + updated,
            "scan_ops": cuids * scans,
            "data_errors": 0,
        }
        for key, value in expected.items():
            if result.get(key) != value:
                sys.exit(f"{mode}: expected {key}={value}, got {result.get(key)!r}")
        print(f"PASS {mode}: {cuids} CUs, {inserted} inserts, {updated} updates, "
              f"{inserted + updated} merge deletes, {cuids * scans} scans", flush=True)
PY

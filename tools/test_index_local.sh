#!/usr/bin/env bash
set -euo pipefail

usage() {
  cat <<'EOF'
Usage: tools/test_index_local.sh [smoke|full]

Run the original GaussDB Q3 customer point lookup with Index acceleration off
and on. Each group prepares its own database, checks 256 queries in checked
mode, then warms up and measures the pure read workload using eight threads.
Each query issues one Index Get, one Delta Seek and fourteen CUDesc Gets.

Profile   Total Index rows    Warmup queries per thread    Timed queries per group
smoke              127,444                          128                      8,192
full            60,014,125                      125,000                 20,000,000

The default is smoke. BUILD_DIR selects the CMake build directory, JOBS sets
build parallelism (default 2), and TMPDIR selects the parent for temporary
databases. For full, allow tens of GiB (e.g. 30 GiB) for data and compaction.
Each group's database is removed after its read phase.
EOF
}

if (( $# > 1 )); then
  usage >&2
  exit 2
fi
case "${1:-smoke}" in
  smoke)
    dimensions=(--warehouses=4 --items=1000 --orders=20 --lines=1)
    warmup=128
    reads=8192
    ;;
  full)
    dimensions=(--warehouses=375)
    warmup=125000
    reads=20000000
    ;;
  -h|--help) usage; exit 0 ;;
  *) usage >&2; exit 2 ;;
esac

repo_root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
build_dir=${BUILD_DIR:-"$repo_root/build-local-tests"}
cmake -S "$repo_root" -B "$build_dir" -DCMAKE_BUILD_TYPE=Release \
  -DROCKSDB_BUILD_SHARED=OFF -DWITH_BENCHMARK_TOOLS=ON -DWITH_GFLAGS=OFF \
  -DFAIL_ON_WARNINGS=OFF
cmake --build "$build_dir" --target gaussdb_read_chain_bench --parallel "${JOBS:-2}"

work_dir=$(mktemp -d "${TMPDIR:-/tmp}/rocksdb-index-read-chain.XXXXXXXX")
trap 'rm -rf -- "$work_dir"' EXIT
bench="$build_dir/gaussdb_read_chain_bench"
run_q3() {
  local mode=$1 warmup_per_thread=$2 queries=$3
  local log="$work_dir/$mode.log"
  shift 3
  "$bench" "$@" --mode=read "--read_mode=$mode" "--warmup=$warmup_per_thread" \
    "--reads=$queries" | tee "$log"
  if ! grep -Eq "^q3: queries=$queries .* rows=$queries " "$log" ||
     ! grep -Eq "^  index:Get=$queries Seek=0 Next=0 delta:Seek=$queries Next=[0-9]+ entries=[0-9]+ cudesc:Get=$((queries * 14))$" "$log" ||
     ! grep -Fxq "  classes: q3=$queries" "$log"; then
    echo "Unexpected Q3 read counts in $mode mode (expected $queries queries)" >&2
    return 1
  fi
}

for acceleration in 0 1; do
  db="$work_dir/db-$acceleration"
  common=("--db=$db" --benchmarks=q3 --threads=8 --cache_bytes=268435456
          "--cf_acceleration=$acceleration" "${dimensions[@]}")
  echo "Preparing Q3 fixture with Index acceleration=$acceleration"
  "$bench" "${common[@]}" --mode=prepare
  run_q3 checked 0 256 "${common[@]}"
  run_q3 pure "$warmup" "$reads" "${common[@]}"
  rm -rf -- "$db"
done

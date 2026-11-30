#!/usr/bin/env bash
set -euo pipefail

usage() {
  cat <<'EOF'
Usage: tools/test_index_local.sh [smoke|full]

Each profile prepares and reads an independent database for both settings of
enable_index_cf_acceleration. Eight threads execute one Index Get, one Delta
Seek and fourteen CUDesc Gets per query.

Profile   Index rows    Warmup queries   Timed queries (per setting)
smoke        120,000             1,024           8,192
full      60,000,000         1,000,000      20,000,000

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
  smoke) rows=120000; warmup=1024; reads=8192 ;;
  full)  rows=60000000; warmup=1000000; reads=20000000 ;;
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
for group in baseline optimized; do
  db="$work_dir/$group"
  "$bench" prepare "$db" "$group" "$rows"
  "$bench" read "$db" "$group" "$rows" "$warmup" "$reads"
  rm -rf -- "$db"
done

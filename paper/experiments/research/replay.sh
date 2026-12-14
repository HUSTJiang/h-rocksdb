#!/usr/bin/env bash
# replay.sh /path/to/route-paper-worktree /path/to/librocksdb.a /fresh/destination
set -euo pipefail
src=$1
lib=$2
out=$3
here=$(cd "$(dirname "$0")" && pwd)
mkdir "$out"
g++ -std=c++17 -O2 -Wall -Wextra -Werror -pthread -fno-rtti \
    -DROCKSDB_PLATFORM_POSIX -DROCKSDB_LIB_IO_POSIX -DOS_LINUX \
    -I"$src" -I"$src/include" "$here/source_map.cc" "$lib" -lgflags -o "$out/source_map"
"$out/source_map" > "$out/census.csv"
g++ -std=c++17 -O2 -Wall -Wextra -Werror -pthread -fno-rtti \
    -DROCKSDB_PLATFORM_POSIX -DROCKSDB_LIB_IO_POSIX -DOS_LINUX \
    -I"$src" -I"$src/include" "$here/arena_probe.cc" -Wl,--wrap=_Znwm -o "$out/arena_probe"
"$out/arena_probe" > "$out/arena.csv"
python3 -B "$here/check.py" "$out/census.csv" "$out/arena.csv"

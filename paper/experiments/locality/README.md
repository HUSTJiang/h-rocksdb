# Working-set size and primary-key encoding

The two directories preserve the C++ clients, storage bindings, build commands, Python drivers and executable manifests used for the reported measurements. Use `working_set/boundary.py` for the working-set matrix. Its imports from `working_set/run.py` implement a single resource-limited fixture and the paired aggregation. The standalone batch at the bottom of that older module schedules a different matrix. The key-encoding experiment uses `key_encoding/run.py` and `key_encoding/scale_scope.py`.

## Engine identity

The RouteLSM source is the storage repository's `paper` revision `f31cb6c1bb335a772f1ff25fb133deb66c751995` with `provenance/restart_interval.patch`. The patch makes the per-block restart interval configurable. The original build replaced `read_table.cc.o` in the base static library. The patched header, reader and db_bench source in the paper worktree match the patch applied to that revision. `patched_source_sha256.json` and `route_archive.json` record the source, target-object and archive fingerprints. A separate uncommitted unit-test addition in the paper worktree does not enter the measured library.

| Artifact | SHA-256 |
| --- | --- |
| RouteLSM base static library | `50c49ad4559117cb523d433ad79256cbe121007e30ff842de5dad7095c34bb98` |
| RouteLSM measured static library | `39f50d2d85c9970477532e26264857cb4a538de7aeb70596686a56a31b5a6024` |
| RocksDB 8.1.1 measured static library | `06884c17a5d1da0ec20c00c354a904efdb302cf2a52b50cbfce66254ecb13d7d` |

RocksDB uses upstream tag `v8.1.1` at `6a436150417120a3f9732d65a2a5c2b8d19b60fc`. The tag record and the extracted-tree check are in `provenance/`. For each value width or encoding, the two engines linked the same compiled client object. Both manifests identify that object and the engine-specific executables. The measurements used the existing archives in `build/route-restart-candidate` and `build/route-baselines/rocksdb-8.1.1-6a436150/build`.

## Replay on the storage repository

The original environment used Linux cgroup v2, a user systemd manager with memory delegation, CPU IDs 0–15, the `nvme0n1` device counter and Python 3.11 or newer. The C++ clients were built with GCC and `-march=native`. Each fresh scope begins with the database load, has a 256 MiB memory limit, and disables swap. Allow space for the fresh fixture databases. The existing measured libraries, matching headers and binaries live in the storage repository's `build/` tree.

Run the following commands from the repository root. The destination must be a new directory. Staging validates the measured libraries, patched sources and ten client executables, then creates the layout expected by the original scripts. The two runs below are independent and should run sequentially on the same device.

```sh
python3 paper/experiments/locality/stage.py build/locality-replay
python3 build/locality-replay/route-dec12/boundary.py register
python3 build/locality-replay/route-dec12/boundary.py run
python3 build/locality-replay/route-e3-encoding/run.py formal
```

To recompile the clients from the archived source against the same libraries, stage into a different directory with `--rebuild-clients`. This retains the historical manifests in this package, reports how many rebuilt executable hashes match, and records new build hashes in the staging directory for the replay. `--repo PATH` selects the storage repository when the paper project is extracted elsewhere.

### Rebuilding the libraries from the storage repository

The [source overlay and build instructions](../engine/README.md) also produce these two trees from the public release. In that layout pass the directory immediately above `build/` as `--repo` and select `--source-built-libraries`. Staging checks the reconstructed inputs against the measured hashes before relinking the clients.

An independent source build requires the indicated RouteLSM commit in the storage repository, CMake, Ninja, a C++ compiler, and gflags. With that repository as the current directory, the following commands prepare both source trees separately, apply the measured RouteLSM changes, and compile both static libraries.

```bash
artifact="$PWD/paper/experiments/locality"
replay_root=$(mktemp -d)
trees="$replay_root/build"
mkdir -p "$trees/route-baselines"
git worktree add --detach "$trees/route-paper-worktree" f31cb6c1bb335a772f1ff25fb133deb66c751995
git -C "$trees/route-paper-worktree" apply "$artifact/provenance/restart_interval.patch"
up="$trees/route-baselines/rocksdb-8.1.1-6a436150"
git clone --depth 1 --branch v8.1.1 https://github.com/facebook/rocksdb.git "$up/src"
flags=(-G Ninja -DCMAKE_BUILD_TYPE=Release -DPORTABLE=OFF -DROCKSDB_BUILD_SHARED=OFF
       -DWITH_GFLAGS=ON -DWITH_TESTS=OFF -DWITH_SNAPPY=OFF -DWITH_LZ4=OFF
       -DWITH_ZSTD=OFF -DWITH_ZLIB=OFF -DWITH_BZ2=OFF -DWITH_LIBURING=OFF -DFAIL_ON_WARNINGS=OFF)
cmake -S "$trees/route-paper-worktree" -B "$trees/route-restart-candidate" "${flags[@]}"
cmake --build "$trees/route-restart-candidate" --target rocksdb
cmake -S "$up/src" -B "$up/build" "${flags[@]}" -DWITH_BENCHMARK_TOOLS=OFF -DWITH_CORE_TOOLS=OFF -DWITH_TRACE_TOOLS=OFF
cmake --build "$up/build" --target rocksdb
python3 "$artifact/stage.py" "$replay_root/replay" --repo "$replay_root" --source-built-libraries
```

For this mode the staging step checks the RouteLSM and upstream commits and the patched source hashes, records both rebuilt libraries in `linked_libraries.json`, then relinks the clients. Compiler versions, build paths and embedded build metadata can change executable and library hashes. Use the commands above for the two drivers with `$replay_root/replay` in place of `build/locality-replay`.

## Measurements and checks

Working-set trials pair three shuffled loads at each of five record-size/population combinations. A 32-byte key starts with an eight-byte little-endian ID. Reads sample uniformly or direct 95% of requests to the lowest 1% of numeric IDs. Every returned byte is verified. Reported throughput divides the combined operation count of two timed segments by their combined wall time. Process storage-read bytes come from `/proc/self/io`; the separate device-wide read counter uses 512-byte sectors. A cgroup-confirmed load failure yields no throughput for that engine and fixture. The driver emits `route-dec12/boundary/paired.csv` and preserves the failure evidence alongside the fixture.

Key-encoding trials hold one million logical IDs, 32-byte keys, 80-byte values, eight uniform readers and three paired seeds fixed. The clients encode the ID in little endian, in big endian, or as a five-byte text tenant prefix followed by the big-endian tenant-local ID. The tenant count is 64. Each timed segment executes two million Gets per reader. A subsequent full-key replay on RouteLSM records the route, canonical candidate count and number of attempted sources separately from timing. The driver checks request-stream checksums both between engines and across encodings. It writes `route-e3-encoding/formal/paired.csv`.

The paper's paired measurements are indexed in `../data/working_set.csv` and `../data/key_encoding.csv`. Those files use the independent load as the unit of replication. The first and second timed segments of each fixture share its database.

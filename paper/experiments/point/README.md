# Point lookup experiments

`native-cells.csv` summarizes three independent loads per engine at four reader counts. `native-pairs.csv` contains the paired throughput ratios. `native-windows.csv` contains the operation count, elapsed time, SST size and cgroup peak for each engine and window. `upstream` denotes RocksDB 8.1.1.

`get-pairs.csv` reports three fresh-load pairs for each read domain using one compiled full-value client across RouteLSM, RocksDB and LevelDB. `get-windows.csv` contains the individual windows, including sampled P99. `level-screen.csv` records the disjoint LevelDB cache/restart screen. Rates are operations/s, archived sizes are bytes and sampled latency is in µs. In this client `miss` names a uniform domain ten times larger than the populated key set. About one request in ten returns a value.

The native and shared-client suites use different load permutations, value generators and timed return checks. Each reported speedup pairs two systems within the same suite, load seed and read seed. With three independent loads per cell, the bounds reported in the experiment log are the observed minimum and maximum.

Shared-client workers initialize their request generators with `read_seed + thread_id`. The formal read seeds are 8053, 8059 and 8069. The first two runs therefore share two of their eight worker generators. Each run has an independently permuted load, and the experimental unit for paired ranges is the database build.

The native driver's consecutive worker seeds start at 7817, 7829 and 7841. At 16 readers, adjacent trials have four worker seeds in common. The three trials at each lower reader count use disjoint worker seed ranges.

For LevelDB, `timed_sst` is the inventory on disk after conditioning and before the measured process opens the database. That directory may still contain obsolete SSTs. `end_sst` is the inventory after the process exits. Conditioning scheduled 3–11 background jobs. The six formal processes scheduled zero jobs. Opening the database discarded 2–6 obsolete files, and the surviving files retained their SHA-256 digests and per-level live counts.

## Replaying the experiment

`fixtures.json` records the original order of databases, arguments, affinity and returned status summaries. Each tagged fixture starts in an empty directory under its own cgroup. Linux cgroup v2 with a user systemd manager, delegated memory limits, CPUs 0–15 and Python 3.11 or later are required to reproduce the scope.

```sh
python3 replay.py native /path/to/binaries /new/run-native
python3 replay.py screen /path/to/binaries /new/run-level-screen
python3 replay.py formal /path/to/binaries /new/run-three-engines
```

Use `--fixture route-7193` with the native suite to replay one complete load and its four read windows. The formal suite reuses the published screen winner for each domain. The replay checks per-thread response summaries and writes the actual executable digest next to each run. The measured executable digests appear in the manifest. Each window of native db_bench checks all hits and total returned bytes. Every hit in the shared Get client checks all 80 bytes against the value generated for that key and load seed.

The binary directory uses the following names.

| Name | Measured executable under the repository build directory |
|---|---|
| `route_db_bench` | `route-restart-candidate/db_bench_audit` |
| `upstream_db_bench` | `route-size-nov30/tools/upstream/db_bench_audit` |
| `route_get` | `route-e2-disco-dec01/route_exact` |
| `upstream_get` | `route-e2-disco-dec01/upstream_exact` |
| `level_get` | `route-dbbench-dec12/leveldb` |

For a fresh build of the shared client, `build_client.py --help` lists the source and static-library inputs. The frozen RouteLSM library is `route-restart-candidate/librocksdb.a`; the matching headers come from `route-paper-worktree`. The upstream library and sources are under `route-baselines/rocksdb-8.1.1-6a436150`. Both native db_bench programs use the archived driver extensions for the matched seeded key stream, reopen/warm operation and per-thread point audit. The LevelDB library is the unmodified 1.23 release, commit `99b3c03b3284f5886f9ef9a4ef703d57373e61be`, built in CMake Release mode. `level_adapter.cc` uses its native full-value Get, flushes the last memtable and waits for scheduled background work. [LevelDB release source](https://github.com/google/leveldb/tree/99b3c03b3284f5886f9ef9a4ef703d57373e61be)

The upstream RocksDB source archive is pinned to `6a436150417120a3f9732d65a2a5c2b8d19b60fc`. The repository's `build/route-baselines/provenance.json` records the tag, archive and library digests and a linked runtime version probe. [RocksDB release source](https://github.com/facebook/rocksdb/tree/6a436150417120a3f9732d65a2a5c2b8d19b60fc)

To rebuild the two native front ends, prepare the engine sources and static libraries as described in the [engine build notes](../locality/README.md). The RouteLSM source must already include the measured restart-interval change. The following command runs from the storage repository root. It applies the two driver patches to private copies, checks their SHA-256 digests, and records the resulting executable and library hashes. Each binary is named as expected by the point replay driver. Build metadata and compiler versions can affect its hash.

```sh
python3 paper/experiments/point/build_native.py --out build/native-point-replay \
  --route-source build/route-paper-worktree --route-lib build/route-restart-candidate/librocksdb.a \
  --upstream-source build/route-baselines/rocksdb-8.1.1-6a436150/src \
  --upstream-lib build/route-baselines/rocksdb-8.1.1-6a436150/build/librocksdb.a
```

## Repeating the reader-build control

The [nine raw windows](reader-build-windows.csv) and [three paired comparisons](reader-build-pairs.csv) use the databases from the native concurrency experiment. Each reader opens a private copy of the original files. The two RouteLSM readers must see the same SST digests. The driver rotates all three binaries, audits every worker and rejects any change to the SST inventory. The timing windows use new request seeds and eight workers.

With the frozen repository builds, pass the parent of the native fixture directories as `--fixtures`. For example, from the repository root:

```sh
python3 paper/experiments/point/reader_builds.py register --out build/reader-replay \
  --fixtures build/route-dbbench-dec12/fresh01 --build build
python3 paper/experiments/point/reader_builds.py run --out build/reader-replay
```

For a source build, use the [engine instructions](../engine/README.md) and prepare a second RouteLSM tree with `prepare.py --original-reader`. Compile the original tree with GCC 11.4 for the historical control. Pass its source and library as `--baseline-route-source` and `--baseline-route-lib` in the native driver build above. This creates `baseline_route_db_bench` alongside the two ordinary binaries. Use this directory with `--binaries` in place of `--build` at registration, and use the output directory of `replay.py native` as `--fixtures`. The registration records both local and measured binary hashes. A comparison under a different toolchain is a new build-sensitivity trial.

## DiscoDB and RemixDB

The RemixDB comparison uses the `api remixdb` registry entry distributed in the Disco authors' artifact at `a2c6e0fa6c1c2ab12c590a5dceef98265d3006b6`. Its selector sets `dbits=false` while keeping the B-tree file system and per-key tags. The open adapter checks the selected API and physical file system. The runner independently decodes each on-disk `.remix` footer to verify run count, key extent, tag and discriminative-bit flags. [Author artifact](https://github.com/SheldonZhong/disco/tree/a2c6e0fa6c1c2ab12c590a5dceef98265d3006b6) [REMIX, FAST '21](https://www.usenix.org/conference/fast21/presentation/zhong)

Both engines repeat all six formal windows in this batch using the same client object, seeds, operation counts and full-value checks as the LevelDB batch. Every engine/domain/seed gets a new database. RemixDB uses its native WAL and compaction with a 4 MiB memtable and 8 MiB WAL budget. Its 0 and 64 MiB read-cache configurations are screened on held-out read seeds before locking the final cache for each domain. `link_remix.py` accepts the author checkout, the frozen shared engine at `build/route-e2-disco-dec01/disco.so`, the common client object and an output directory. In the binary directory the executable is named `remix_get`. Replay the `remix-screen` and `remix-formal` suites in separate new directories.

`remix-cells.csv` and `remix-pairs.csv` summarize the same-batch pairs. `remix-screen.csv` contains the independent selector runs. `remix-footers.csv` records physical index metadata for each formal database. In `remix-windows.csv`, zero in the RemixDB `restart` column denotes an inapplicable RocksDB table option. Its immutable-byte inventory includes `.btx`, `.remix` and `.ver` files. `level-layout.csv` retains the separate active-file audit for the LevelDB batch.

For a fresh build, install the liburing development headers and select the pinned author revision above. Run the following command from the manuscript project directory, supplying the same `client.o` generated by `build_client.py` for the RocksDB and LevelDB arms. The adapter uses the author's native compaction primitive to finish the last memtable before reads. The command builds both `disco_get` and `remix_get`, and records library and executable hashes in `rebuilt.json`.

```sh
python3 experiments/point/link_remix.py --build-engine /path/to/disco \
  /new/peer-binaries/disco.so /path/to/client.o /new/peer-binaries
```

The DiscoDB campaign has its own load permutations, read counts and run order. Its [fixture manifest](disco-fixtures.json) covers the held-out cache screen, the three-engine formal runs and the physical Bloom sensitivity. The [screen](disco-screen.json) selected zero cache for both domains. Use `replay.py disco-screen` and `replay.py disco-formal` as for the other suites. Supply a binary directory containing `route_get`, `upstream_get` and `disco_get`. Each worker must match the archived hit, miss and request-digest counts. The runner also checks SST identity and the Disco index footer.

For the [physical Bloom comparison](disco-bloom-pairs.csv), repeat the peer build in a separate new directory with `--table-bloom`. This applies the single [builder-option change](disco-bloom.patch) to a private copy of the author's file and produces `disco_bloom_get`. Run `replay.py disco-bloom` with that directory. The replay reads each data file's footer to check that its table filter occupies physical space.

# Native YCSB-C multi-field workloads

This artifact uses the local YCSB-C checkout at commit `785b78126f609a224bc8132450fd172f9d6c9978`. The workload definitions, core generator, text-key encoder, and closed-loop transaction dispatcher come from this checkout. The build copies the sources, replaces the shared request and payload random generators with per-worker, seeded generators, and links identical client and generator objects into both executables. The binding implements the YCSB row operations on the `index` column family. Its read operation reports missing records and materializes all ten named fields. A per-key striped lock serializes the single-field read–modify–write within this one-process client. Each stored value concatenates the ten 100-byte fields in field-number order. The native generator fills each field with one repeated random printable character. Compression is disabled.

| Parameter | Value |
|---|---|
| Population and keys | 1,000,000 records, 32-byte native text keys beginning with `user`, hashed insertion order and decimal zero padding |
| Requests | Eight closed-loop workers, scrambled Zipf with exponent 0.99 |
| C | 16,777,216 reads |
| B | 8,388,608 operations, 95% reads and 5% single-field updates |
| A | 4,194,304 operations, 50% reads and 50% single-field updates |
| Warm-up | Load sequential logical IDs with one client, drain, close, reopen, issue 524,288 read-only requests in the measurement process |
| Pairing | (load seed, request seed) = (7207, 8231), (7237, 8263), (7253, 8291). Each worker uses request seed × 65,537 + worker ID. The warm-up always uses base seed 11. See `run.py` for arm and workload order. |
| Resource limits | One fresh cgroup per fixture from load through verification, 2 GiB including file cache and client, swap disabled, CPUs 0–15 |
| Common engine settings | mmap reads, WAL enabled, asynchronous writes, no compression, 4 MiB memtable and target SST, 4 background jobs, 4 KiB blocks |
| RouteLSM | Frozen restart-4 library, fanout 4, three non-bottom stages, hash keys 31/47/59/71, no data-block cache |
| Upstream RocksDB 8.1.1 | Leveled compaction, Bloom 10 bits/key. Settings inherited from the compact-record experiment. C uses restart 4 and 64 MiB LRU. B uses restart 16 and no LRU. A uses restart 16 and 64 MiB LRU. |

The timed interval begins after all workers finish initializing their generators and ends when the last worker joins. It includes key and payload generation, response decoding, update serialization, latency collection and a compact per-stripe log of successful updates. The second throughput denominator includes the final synchronous flush and wait for background work to quiesce. Read and update P99s use ceiling-rounded 1 µs histogram bins. Each pair must produce the same per-worker digest of keys, operations and new field payloads, and the same operation counts. After draining, the client reopens the database, independently regenerates the initial field values, applies logged updates in stripe commit order, and checks every byte of every row. It checks unique row count, an empty default column family and an absent-key read. Post-run scanning and oracle construction occur outside both timed intervals.

The native text keys, 1,000-byte rows, larger memory budget and single-field updates jointly define this profile. Between-profile comparisons with the binary-key/80-byte experiment describe sensitivity to the combined workload change. The C, B and A ratios each compare engines under a single profile.

The earlier compact-record data are in `compact-pairs.csv`. They use the same native dispatcher with one 80-byte field, a binary 32-byte key, a 256 MiB cap and 1,048,576 warm reads. C has six independent paired seeds, including three previously reserved confirmation seeds at restart 4 on both engines. B and A have three pairs each. The source column identifies the original CSV under `build/route-tune-ycsb/`. The multi-field measurements below use entirely new load and request seeds.

The [compact-record bindings, generator patch and 24 measured fixtures](compact/fixtures.json) preserve both original drivers. The small-record benchmark overrides the input specification's size, population and operation count at run time. Its generator uses a binary hashed ID followed by the original ID. The ten-field generator retains the fork's padded text encoding. To replay one compact-record pair with the original executables from the repository root, use the following command. Omitting the mix and seed runs all 12 pairs. To build from source, use `compact/build.py --help` with the [patched RouteLSM and upstream source trees](../locality/README.md) and this YCSB-C checkout. Pass the resulting directory as `--binaries`. Each run records both the measured and replay executable hashes.

```sh
python3 paper/experiments/ycsb/compact/replay.py --binaries build/route-tune-ycsb \
  --out build/compact-c-replay --mix C --read-seed 131
```

Run from the storage repository root with the frozen engine builds in `build/`, Linux cgroup v2 and a user systemd manager with memory delegation.

```sh
python3 paper/experiments/ycsb/build.py --ycsb /home/jx/YCSB-C --out build/ycsb-reproduction/bin
python3 paper/experiments/ycsb/run.py --build build/ycsb-reproduction/bin --out build/ycsb-reproduction/bin/cells
python3 -B paper/experiments/ycsb/report.py --out build/ycsb-reproduction/bin/cells --dest build/ycsb-reproduction/data
```

The compiler flags for the frozen engine objects are in `compiler.json`. For other build layouts, specify `--route-src`, `--route-include`, `--route-lib`, `--rocksdb-src`, and `--rocksdb-lib` when building. The first three select the frozen RouteLSM source, its restart-option header overlay and its static library. The last two select the official RocksDB source and its static library. Both binaries use the host's native instruction set. The original upstream release SHA is `6a436150417120a3f9732d65a2a5c2b8d19b60fc`; the RouteLSM source is `f31cb6c1bb335a772f1ff25fb133deb66c751995` with the restart-option overlay. The YCSB-C source checkout is available at [HUSTJiang/YCSB-C](https://github.com/HUSTJiang/YCSB-C).

The runner writes its complete configuration before the first load. The archived batch is in `build/route-ycsb-dec12-v2/formal02/`. Its `all.csv` contains every arm, `paired.csv` contains one row per workload/seed pair and each fixture retains its inputs, raw output, memory counters and exit status. The package includes these observations as `field-windows.csv` and `field-pairs.csv`, with client, generator, source and executable hashes in `field-provenance.json`. Each reported P99 has an associated right-censoring bit. A rounded bin of 2,000 represents true latency strictly greater than 1,999 µs. For C the update count is zero and the update P99 cell is inapplicable.

In the first batch, the RouteLSM A run at load/request seeds 7237/8263 completed its transactions, drained, reopened and checked all rows, then reached the histograms' last bin while printing read P99. The original reporter stopped before writing the remaining statistics and trace digests. Both original outputs and exit records are in `field-first-attempt.json`. The reporting correction removes the post-verification error on the last bin and preserves the measured loop and original binning. Four previously verified pairs enter the dataset unchanged. Both arms of the affected pair were rerun from empty databases with the same seeds, followed by the remaining scheduled pairs. The per-arm executable hashes distinguish the reporting versions.

Memory peaks span the whole cgroup lifetime, including post-run verification. Per-update physical I/O divides total process I/O during the measured interval and subsequent drain by successful updates in that interval. This normalization includes concurrent read transactions, WAL traffic and background work.

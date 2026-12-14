# Common-client YCSB C

This experiment compares RouteLSM, RocksDB 8.1.1 (`upstream`), DiscoDB
and the RemixDB mode of the Disco authors' implementation. It uses one
compiled [YCSB-C client](client.cc) and the [point adapters](../point/README.md).
The other [compact C experiment](../ycsb/README.md) used a different binding.
In particular, the client here checks all 80 bytes during every timed read.
Pair systems only within this experiment.
The [separate B/A study](mixed/README.md) uses the same engine adapters for
whole-field updates and records both foreground and drained rates.

## Protocol

* Each run starts in an empty directory. One thread inserts 1,000,000
  sequential logical IDs through `Client::DoInsert`. The compact generator
  encodes each ID as a 32-byte binary key containing its hash and the ID.
  Each value contains 80 copies of a single pseudorandom printable character.
  The four load seeds vary the values. The insertion order is fixed.
* After a flush and drain, a new process reopens the database. It regenerates
  one expected character per ID without fetching data. Eight closed-loop
  threads perform 1,048,576 warm reads in total, then eight fresh threads
  perform 16,000,000 timed `Client::DoTransaction` operations using the same
  scrambled Zipfian distribution. The request RNG seed is the phase seed
  times 65,537 plus the worker index. The warm seed is 11. The measured
  seeds are 17011, 17041, 17077 and 17107.
* The clock starts after all generators and worker handles have been initialized
  and ends after the last join. It includes the dispatcher, key generation,
  full-value check, field materialization and per-request timing.
  P99 is the first ceiling-rounded microsecond bin with cumulative frequency
  at least 99% across all eight workers. Bin 2,000 collects latencies over
  1,999 microseconds. A P99 in this bin invalidates the uncensored report.
  Outside the clock, the client checks all 1,000,000 loaded keys and values
  again. The runner checks response counts, load fingerprints, per-worker
  request digests and SHA-256 inventories of immutable files. It also checks
  physical format flags in each DiscoDB and RemixDB index footer.
* The four engine orders cyclically rotate so each engine occupies each
  position once. The experimental unit is a four-way set with the same
  load and request seeds. Each set has four independently built databases.
  For each comparison, take the median of the four within-set ratios.
  The reported ranges are sample extrema. Absolute rates are separate
  medians, in transactions per second.
* Each arm uses a fresh Linux cgroup v2 scope with a 256 MiB cap from load
  through verification, including client, oracle, engine and charged file
  pages. Swap is disabled. The CPU pool is 0–15. All four engines use
  4 MiB memtables, WAL, no compression and zero data-block cache. The two
  RocksDB variants use mmap, 4 KiB blocks and restart interval four. The
  upstream adapter enables a 10-bit Bloom filter. Both variants use the
  point client's eight background jobs and eight write buffers. DiscoDB
  and RemixDB share the same author library, B-tree file format, tags and
  8 MiB WAL budget. The `dbits` flag is one for DiscoDB and zero for RemixDB.
  No cache selection was performed on these request seeds. These fixed
  settings do not establish an optimum for every engine.

## Reproduction

Use Linux, a user systemd manager with delegated memory limits, Python
3.11 or later, GCC with C++17 support and the gflags and liburing development
headers. From the manuscript project directory, prepare the [two static
libraries](../engine/README.md), the [Disco authors' checkout](https://github.com/SheldonZhong/disco/tree/a2c6e0fa6c1c2ab12c590a5dceef98265d3006b6)
and [YCSB-C checkout](https://github.com/HUSTJiang/YCSB-C/tree/785b78126f609a224bc8132450fd172f9d6c9978).
Supply absolute paths for the two checkouts. The build checks their revisions
and verifies the patched generator against the compact experiment digests.
Use new directories. The linked executables reference the built library
through its absolute path.

```sh
study=experiments/peers
root="$PWD/reproduction"
python3 -B "$study/build.py" --build "$root/build" --out "$root/peer-bin" \
  --disco /path/to/disco --ycsb /path/to/YCSB-C
python3 -B "$study/run.py" "$root/peer-bin" "$root/peer-smoke" --smoke
python3 -B "$study/run.py" "$root/peer-bin" "$root/peer-run"
python3 -B "$study/report.py" --raw "$root/peer-run" --out "$root/peer-results"
```

The runner writes the seed schedule, options, binary hashes and build
provenance before the first load. The archived [evidence](evidence.json)
contains that protocol, both process logs from each arm, termination status,
memory events, inventory digests and the measured histograms. To recheck
the response streams and reproduce [the individual windows](windows.csv)
and [the paired comparisons](pairs.csv) without running the engines, use
the following command in the manuscript project directory.

```sh
python3 -B experiments/peers/report.py --evidence experiments/peers/evidence.json \
  --out reproduction/peer-check
cmp experiments/peers/windows.csv reproduction/peer-check/windows.csv
cmp experiments/peers/pairs.csv reproduction/peer-check/pairs.csv
```

To verify the archived C, B and A observations and the digests of all
packaged client sources in place, run `python3 -B experiments/peers/check.py`.
This command recomputes both sets of CSVs in memory and confirms that the
reporters reject a one-worker mismatch even when its log hash is updated.

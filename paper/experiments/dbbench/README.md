# Four-engine db_bench readrandom

This experiment asks how the miss fraction changes the ranking of full-value Gets. It uses the same [storage adapters as compact YCSB](../peers/README.md), including the Disco authors' B-tree configurations of DiscoDB and RemixDB. The [native two-engine experiment](../tuning/results/confirmation_pairs.csv) uses different validation, loading and cache settings. Ratios belong to one experiment at a time.

## Driver and scope

The [builder](build.py) starts from the two SHA-256-checked db_bench sources used for the [native experiments](../point/README.md). The RouteLSM executable uses the fork's driver and library. The other three use a single upstream driver object. A private specialization of Benchmark::Run opens the assigned adapter, warms every key and calls RunBenchmark on ReadRandom. This preserves the worker barrier, seed offsets, Duration loop, key generator, stats collection and histogram. The adapter replaces the column-family Get. The single-database selection still consumes one random draw before the draw that selects the key. [The binding](binding.h) requires the correct presence status and compares all ten 64-bit words on every hit. This is a readrandom-only driver. Use the registered arguments through [run.py](run.py).

* Each set has four fresh databases. Within a set, the [common loader](../point/e2_client.cc) uses the same shuffle of a million sequential IDs and the same deterministic 80-byte values. A 32-byte key starts with its eight-byte little-endian ID, padded with ASCII zeroes. Load ends with a flush and drain. The load process uses CPUs 0–15.
* All four bindings use 4 MiB memtables, WAL and no dedicated data-block cache. Both RocksDB variants use mmap, 4 KiB blocks and restart interval four. Upstream uses a 10-bit/key Bloom filter. The authors' artifact uses tags, a B-tree layout and an 8 MiB WAL budget. We verify index flags and the absence of table Bloom filters on disk. [The earlier Bloom sensitivity study](../point/disco-bloom-pairs.csv) used a different full-value client.
* A separate systemd scope per engine and load caps memory at 256 MiB with zero swap, covering file pages from load onward. Each of four new read processes reopens the database, verifies all loaded values in ID order and then runs eight workers on CPUs 0–7. Each issues 2 million requests. Uniform draws from domains of 1,000,000, 1,111,111, 2,000,000 and 10,000,000 IDs target 0%, 10%, 50% and 90% misses. The same random draws are mapped to different domains. The [independent oracle](../tuning/hit_oracle.cc) replays the two draws per operation and provides expected hit counts per worker.
* We rotate engine order and domain order by one position for each new set. Engines in the same set use the same domain order. The four points within a database share its files, the initial random seeds and the cgroup. Every immutable file must retain its SHA-256 digest through all four windows. The runner checks the total and per-worker response and byte counts. It also compares per-worker digests of IDs and presence flags across the four engines.
* Throughput comes from the aggregate db_bench clock. The client's microsecond histogram tracks intervals between operation completions within a worker. P99 is interpolated within bins. The unrounded rates are reported by the driver as integer operations/s. Elapsed seconds are printed to three decimal places. Do not recompute QPS by dividing by the rounded durations. Each plotted median and observed range summarizes four loads per engine. A paired speedup is the median of four ratios formed within the same load and request seeds.

## Reproduction

Run from the manuscript directory. First use the [engine preparation](../engine/README.md) and [four-engine build](../peers/README.md) instructions. Leave the adapter directory and the linked shared library in place. Use fresh destinations for both the small functional check and the formal run. Only the formal run enters the paper. Keep other timing campaigns idle.

```sh
root="$PWD/reproduction"
study=experiments/dbbench
python3 -B "$study/build.py" --build "$root/build" --adapters "$root/peer-bin" --out "$root/db-bin"
python3 -B "$study/run.py" "$root/db-bin" "$root/db-smoke" --smoke
python3 -B "$study/run.py" "$root/db-bin" "$root/db-run"
python3 -B "$study/report.py" --raw "$root/db-run" --out "$root/db-results"
```

The [archived evidence](evidence.json) includes the registration, build digests, portable invocation records, inventories, per-worker counts and raw histograms. The [windows](windows.csv) contain rates, P99, hits, digests, cumulative memory peaks and immutable bytes. The [paired table](pairs.csv) groups the four engines by load, request seed and nominal miss percentage. To regenerate both tables in a temporary directory and compare them byte for byte with the distributed copies, run `python3 -B experiments/dbbench/report.py`. This offline check requires only Python 3.11 or later.

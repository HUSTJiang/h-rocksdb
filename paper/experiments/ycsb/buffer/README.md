# Write buffer sensitivity on ten-field YCSB B

This controlled test changes the configured memtable size from 4 to 16 MiB in both engines. It repeats the [ten-field B experiment](../README.md) with fresh seeds and a fresh database for each combination. It measures a finite burst of updates following a new load. The experiment changes the buffer at database creation and on each reopen, so the starting layouts can differ. The measurement includes any background work triggered by the transaction stream and, for the inclusive rate, the final synchronous flush and wait for each engine's normal background work to finish.

## Results

Across three new load/request seeds, a larger buffer improved foreground throughput for both engines in every comparison. The median paired gain was 15.6% for RouteLSM and 10.9% for RocksDB. After charging the drain, RouteLSM's 16/4 MiB ratio ranged from 0.760 to 2.075 with a median of 1.067. RocksDB's ranged from 0.687 to 1.061 with a median of 0.863. RouteLSM trailed RocksDB after drain at both sizes on every seed.

| Write buffer | Foreground Mtxn/s, R / U | Inclusive Mtxn/s, R / U | Paired foreground R/U [range] | Paired inclusive R/U [range] | Read P99 µs, R / U | Update P99 µs, R / U |
|---|---|---|---|---|---|---|
| 4 MiB | 1.332 / 1.620 | 0.695 / 1.610 | 0.818 [0.600, 1.136] | 0.428 [0.285, 0.572] | 95 / 10 | 152 / 42 |
| 16 MiB | 1.600 / 1.791 | 0.803 / 1.400 | 0.893 [0.625, 0.951] | 0.558 [0.377, 0.889] | 9 / 9 | 41 / 38 |

RouteLSM's median flush count during the transaction run fell from 115 to 28. Compaction input fell from 2.565 to 1.485 GiB. The 4 MiB runs included two or three bottom merges during load and one or two in the transaction run through drain. With 16 MiB there were none during load and exactly one in each transaction run through drain. Several consecutive bottom merges under continued updates would be needed to assess sustained throughput.

## Fixed settings and pairing

* One million 32-byte padded text keys with ten 100-byte fields share a route. One writer loads sequential logical IDs in the native client's hashed key encoding. Load seeds vary initial values. The program flushes, drains and reopens each database before a 524,288-read warm-up.
* Eight closed-loop clients issue 8,388,608 scrambled Zipfian transactions in total. Reads return all fields. Updates change one field using a shared striped-lock protocol and a whole-row Get and Put. The ten-field binding overrides the specification's record count, operation count, key length, field count and field width. Operation choices, keys and payloads use per-worker random streams. The fork's field chooser uses its default random seed in each worker.
* Each process runs in a fresh cgroup v2 limited to 2 GiB, including charged file pages, on CPUs 0–15 with swap disabled. Both engines use 4 KiB blocks, a 4 MiB target file size, at most three write buffers, four background jobs, mmap, asynchronous WAL and no compression or data-block cache. Block restart intervals stay at 4 for RouteLSM and 16 for RocksDB. The configured file target is a splitting policy. Some upper-stage files may be larger.
* R denotes RouteLSM, U denotes RocksDB 8.1.1, and the number is the buffer size in MiB. The runner registers the complete plan before launching a database. It compares per-worker trace digests and read and update counts across all four arms. Each run reopens the database and verifies every byte of every field of all one million rows against the committed updates, plus row counts, an absent key and the empty default column family.

| Load seed | Request seed | Execution order |
|---:|---:|---|
| 7411 | 8431 | R4, U4, R16, U16 |
| 7451 | 8461 | U16, R16, U4, R4 |
| 7499 | 8501 | U4, R4, U16, R16 |

## Reproduction

The [builder](build_buffer.py) stages an isolated copy of the original ten-field binding and exposes one switch in the engine wrapper. It reads back the write buffer and file target on all opens. It also logs per-open durations and the RouteLSM coordinator counters at close. The original workload client, transaction code and full-row verification are unchanged. The same executable runs both buffer sizes for each engine.

Run these commands from the repository root with the [frozen engine builds and YCSB-C checkout](../README.md). Use an empty build destination. The builder accepts the source and library overrides from the original builder. The runner uses a user systemd manager with memory delegation. The lock serializes cooperating test campaigns. Completed fixtures can be reused by rerunning the same command with the same plan.

```sh
study=paper/experiments/ycsb/buffer
run=build/route-buffer-replay
python3 -B "$study/build_buffer.py" --out "$run/bin" --ycsb "$HOME/YCSB-C"
python3 -B "$study/run_buffer.py" --build "$run/bin" --out "$run/run" --plan-only
flock -x build/route-measure-dec12.lock python3 -B "$study/run_buffer.py" --build "$run/bin" --out "$run/run"
python3 -B "$study/report_buffer.py" --build "$run/bin" --out "$run/run" --dest "$run/results"
```

To check the distributed results directly, run `python3 -B paper/experiments/ycsb/buffer/report_buffer.py` from the repository root. Python 3.11 or newer suffices.

## Reading the measurements

[Observations](results/observations.json) include each run's portable configuration, raw output and exit record. [Provenance](results/provenance.json) includes source, object, library and executable hashes. [Windows](results/windows.csv) report foreground and inclusive rates per database. The client records `seconds` for transactions and `inclusive_seconds` for transactions through drain. Their difference is `drain_s`. The operation-specific P99s are rounded up in microseconds, with censoring flags for the final bin above 1,999 µs. Process I/O counts include concurrent background activity.

Each database has three open-to-close lifetimes. `load_s` covers the load and its drain. `run_with_warmup_s` includes reopening, warm-up, transactions, flush and drain. `verify_s` covers the verification reopen, oracle, checks and close. `scope_s` measures the executable invocation through exit, including startup and all three lifetimes. The two performance denominators exclude load, warm-up and verification.

The RouteLSM counters cover the second lifetime, including drain. `scatter_jobs` counts jobs across upper stages and `sink_jobs` jobs merging into a bottom route. `input_sst` and `output_sst` sum file sizes at installation. They measure compaction file volume. The separate process I/O counters describe storage traffic. Blank cells identify unavailable counters on RocksDB. The raw logs preserve separate load and verification counts.

[Pairs](results/pairs.csv) divide R by U at each size within seed. The report also divides 16 MiB by 4 MiB within each seed and engine. It summarizes the three ratios by their median and observed range. Absolute rates and latencies use per-engine medians. These fresh loads form a separate batch from the original ten-field table.

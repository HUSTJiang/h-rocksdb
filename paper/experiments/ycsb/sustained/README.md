# Longer ten-field YCSB B runs

[One-second traces](results/history.pdf) · [Per database](results/windows.csv) · [Paired ratios](results/pairs.csv) · [Per second](results/seconds.csv) · [Storage activity](results/pressure.csv) · [Original logs and build IDs](results/evidence.json.gz)

## Question and scope

Does the buffer effect seen in the [short test](../buffer/README.md) persist across repeated bottom merges? The first experiment used 8,388,608 transactions per fresh database. Each 16 MiB RouteLSM database completed only one bottom-merge job during transactions and drain. We ran a separate [sizing check](pilot.py) with the short-test executable at 16 MiB. It completed one bottom job over 33,554,432 transactions plus drain (load/request seeds 7517/8543). We then registered **67,108,864** transactions per database, eight times the original window. The sizing check and the small client checks contribute no formal observations.

Each formal load/request pair has four new databases. R and U indicate RouteLSM and upstream RocksDB 8.1.1, and the number indicates the write buffer in MiB. The order is fixed before measurement. The runner acquires a shared file lock before each database, excluding other timed runs. Neither clock includes waiting for that lock. Each process runs on CPUs 0–15 in a fresh 2 GiB cgroup v2 scope with swap disabled. The charge includes the client, the database and file pages. The same reader configuration and binary apply to both buffer sizes within an engine.

| Load | Request | Order |
|---:|---:|---|
| 7591 | 8623 | R16, U16, R4, U4 |
| 7607 | 8633 | U4, R4, U16, R16 |
| 7621 | 8647 | R4, U4, R16, U16 |

Each arm loads one million 32-byte native text keys with ten 100-byte fields. Their common prefix uses a single route. All arms load in sequential logical ID order through the same native hash encoding. Load uses one writer and ends with flush and drain. The runner reopens, warms 524,288 reads, then releases eight closed-loop clients. B uses scrambled Zipfian access with a target of 95% reads and 5% single-field changes. An update reads the whole row under a striped lock, replaces a single field and writes the whole row back. As in the short experiment, the SST file target is 4 MiB in both systems. Restart intervals are 4 and 16 for R and U respectively. Both use mmap, no compression and no dedicated block cache. The larger buffer also changes the layout entering the measured window.

A worker hashes operation, key and any field and payload choice. All eight input digests, the read counts and the update counts must match across each set. The checker reopens after drain, reconstructs the expected values in each database's own commit order and checks all ten fields of every row. Load, warm-up and final verification are outside the reported transaction clocks. Inclusive time includes the synchronous final flush and background drain. We raise the common drain timeout from three to ten minutes. No trial runs concurrently with another timed database.

After five completed databases, the runner exited with status 143 while processing load 7607, R4. The transaction reopen had occurred. No result, histogram set or exit record was present for that arm. We checked that the child process had exited, preserved its incomplete directory and repeated just this database from an empty directory with identical seeds and settings. The archive keeps the diagnostic separately. Only complete matched arms enter the tables. Rerunning the command with the same protocol verifies existing completed configurations and continues at the next arm. The optional limit chooses the first N arms of the same registered order.

## Measured results

Across 12 databases, all 805,306,368 timed transactions passed the checks above. The table gives medians over three independent loads. Throughput is in millions of transactions per second. Each P99 is the median of the individual operation P99s.

| Engine | Buffer MiB | Foreground | Through drain | Drain s | Read P99 µs | Update P99 µs |
|---|---:|---:|---:|---:|---:|---:|
| RouteLSM | 4 | 0.638 | 0.314 | 108.374 | 176 | 269 |
| RouteLSM | 16 | 1.161 | 1.112 | 2.548 | 127 | 170 |
| RocksDB | 4 | 1.464 | 1.444 | 0.641 | 11 | 43 |
| RocksDB | 16 | 1.798 | 1.783 | 0.481 | 9 | 40 |

Within each load/request pair, changing RouteLSM from 4 to 16 MiB raised foreground throughput by a median factor of 1.713 [1.464, 3.408] and throughput through drain by 3.147 [2.809, 6.978]. The corresponding RocksDB factors were 1.246 [1.014, 1.679] and 1.247 [0.891, 1.701]. At 16 MiB, RouteLSM delivered 0.636 [0.553, 0.777] of RocksDB's foreground rate and 0.617 [0.595, 0.764] through drain. RocksDB won all six same-buffer comparisons under both clocks.

At 4 MiB each RouteLSM run completed 14–15 bottom jobs. Even after the first sample during drain, we observed 7–8 more such completions and 7.43–8.47 GiB of additional logical compaction input at installation. At 16 MiB there were 3–4 bottom jobs in total, one after the first drain sample. Median flush counts fell from 907 to 219 and median total compaction input from 18.567 to 6.686 GiB. A larger buffer changes both the load layout and subsequent maintenance. This finite burst spans multiple merges but does not establish a steady-state rate.

Individual traces differ. For instance, the within-run association between process read rate and throughput at 4 MiB changed sign across the three RouteLSM runs. At load 7607, 4 MiB, the 99.9th percentile exceeded the histogram ceiling for RouteLSM reads and updates and for RocksDB updates. The archive retains the number of operations above the ceiling and marks each censored percentile.

## Reading the counters

The [builder](build_long.py) generates the measured binding from the short-test sources. It adds one-second histograms and a sampler thread. The clock starts before sampler creation and worker release. A transaction is assigned to the half-open interval containing its completion timestamp. Each worker accumulates local read and update histograms. We merge them after timing and recheck each run's P99 against its original full histogram. Bucket values are whole microseconds rounded up, with 2000 denoting strictly more than 1,999 µs. P99.9 uses the same nearest-rank rule. Thread coordination, histogram updates and sampler work can change absolute rates relative to the earlier client. All buffer comparisons here use the same instrumentation.

* Each row in the seconds table starts at the indicated integer second. A final partial interval records its actual foreground duration. Empty operation cells after foreground completion represent drain. The throughput curves plot complete foreground seconds only. Measured rates in the windows table include the last partial interval.
* The sampler collects cumulative Linux process storage bytes and flow-control properties at roughly one-second intervals through drain. The actual elapsed time of each snapshot is in sample_s. In the chart, the lower curves divide the byte increments by the actual sampling interval and place the rate at its midpoint. These bytes cover foreground and background activity. A sample at stopped=1 observes the RocksDB write-stop flag at that instant. Short stalls between samples can go undetected.
* RouteLSM reports cumulative flush, upper-only and bottom-merge job counters. The frozen coordinator increments sink_job_count after executing a job that includes a bottom merge, before version installation. A triangle marks the first sample at which the counter increased. Several jobs could finish within one interval. The last fraction of a second can lack a sample. The exact end-of-run totals are in windows.csv. The sinks_seen field is the count through the last foreground sample. The sink_jobs field extends through drain. Compaction input and output SST bytes sum logical file sizes at installation. These engine-specific columns are blank for RocksDB.
* The drain_min columns subtract the first sample scheduled strictly after the foreground stop and collected by the drain endpoint from the totals at close. This omits up to the first sampling interval of drain. With no such sample, zero is the conservative lower bound. A job can start during foreground work and finish during drain. No timestamps for individual installations are inferred.
* For each second database open, the archive retains flush completion records and write-stop and write-delay warnings from the engine log, along with the full local log's digest. The logged_flushes count is cross-checked against RouteLSM's counter. stop_imm_warnings counts messages about waiting for immutable memtables. Repeated warnings need not represent distinct pauses. A warning count alone gives no duration.
* The activity table is exploratory. Within a run it correlates transactions completed per full foreground second with the process read rate in the associated sampling interval. Spearman correlations use average ranks for ties. The interior variant drops the first and last full seconds. Low and high columns show medians for the bottom and top floor(n/4) seconds ranked by read rate, with ties ordered by time. These summaries describe contemporaneous activity without isolating a cause. Seconds in one run share the same database and are serially dependent. We use a fresh load as the replicate.

The two engines start each trace at worker release in separate runs. Their request streams agree within each worker. Identical wall-clock positions need not correspond to identical logical requests. Independent per-engine medians describe absolute rates. Ratio columns compare the named numerator and denominator within each matched seed pair.

## Reproduction

Run the offline checks from the repository root with Python 3.11 or newer. Plotting also uses Matplotlib.

~~~sh
study=paper/experiments/ycsb/sustained
python3 -B "$study/report_long.py"
python3 -B "$study/plot_long.py"
~~~

For new experiments, prepare the [frozen engines and YCSB-C checkout](../README.md). Use an empty destination and a user systemd manager with delegated memory control. All timed campaigns must use the same lock file. The short-test executable is only needed for the sizing check. Keep both the short and long build directories and all database logs until export. Use the same YCSB-C source. The runner also exposes a separate four-arm A configuration at the original 4,194,304 operations. This option is for future measurement. The new results here cover B only.

~~~sh
study=paper/experiments/ycsb/sustained
run=build/long-b-replay
lock="$PWD/build/route-measure-dec12.lock"
python3 -B "$study/../buffer/build_buffer.py" --out "$run/short" --ycsb "$HOME/YCSB-C"
flock -x "$lock" systemd-run --user --scope --quiet -p MemoryMax=2G -p MemorySwapMax=0 \
  taskset -c 0-15 python3 -B "$study/pilot.py" "$run/short" "$run/sizing"
python3 -B "$study/build_long.py" --out "$run/bin" --ycsb "$HOME/YCSB-C"
python3 -B "$study/run_long.py" --build "$run/bin" --out "$run/B" --lock "$lock" --limit 0
python3 -B "$study/run_long.py" --build "$run/bin" --out "$run/B" --lock "$lock"
python3 -B "$study/report_long.py" --build "$run/bin" --run-b "$run/B" --pilot "$run/sizing" --dest "$run/results"
python3 -B "$study/plot_long.py" --data "$run/results" --output "$run/results/history.pdf"
~~~

The sizing check used the [short-test build](../buffer/results/provenance.json). The verifier checks the sizing executable hash as well as the long-client source, run matrix, engine options, per-worker stream digests, operation counts, memory events and complete recalculation of the CSVs.

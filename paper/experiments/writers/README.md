# What limits single-field YCSB B?

[Timing and performance plots](writers.pdf) · [Independent latency bounds](../btails/README.md) · [Results by experiment](#measurements) · [Reproduction](#reproduction)

The [previous crossed test](../targeted/README.md#independent-two-factor-test-on-b) combined a 1 KiB block target with a whole-key Bloom filter at 2% of each 4 MiB memtable. It brought the median P99 for reads down to 4 µs, matching DiscoDB. The corresponding update P99s were 24.5 and 6 µs. A percentile alone cannot determine how many worker seconds either type of request occupies.

We set the combination as the reference (base) for four new experiments. Each uses four **new** load and request pairs. Each configuration, including RemixDB and DiscoDB, starts from an independent load under a 256 MiB cgroup with swap off, eight workers on CPUs 0–15, no data-block cache and the original asynchronous WAL policy. We use the same 1M 32-byte hashed keys, 80-byte fields, 1,048,576 warm reads and 8,388,608 timed transactions as the [compact B study](../peers/mixed/README.md). A read checks field shape during a concurrent replacement of the same key, otherwise all bytes. After final flush and drain, a reopen verifies all one million fields against the oracle. Counts and digests must agree for each worker within a load. Every reported ratio is formed within a pair. Brackets denote observed extrema across four pairs. Absolute medians can come from different pairs.

## Measurements

| Experiment | Question | Windows | Paired ratios | Raw records |
|---|---|---|---|---|
| trace | Which parts of a Put consume time? | [16 with probes](trace_windows.csv) | [diagnostics](trace_pairs.csv) | [trace](trace.json.gz) |
| plain | Do serial insertion or changes to waiting help? | [24 original-client runs](plain_windows.csv) | [comparison](plain_pairs.csv) | [plain](plain.json.gz) |
| memory | Does key bucketing help after controlling for serial insertion and the key transform? | [24 original-client runs](memory_windows.csv) | [comparison](memory_pairs.csv) | [memory](memory.json.gz) |
| calls | How much time do the read and update transactions occupy with identical outer timers? | [16 with client timers](calls_windows.csv) | [diagnostics](calls_pairs.csv) | [calls](calls.json.gz) |

Use plain and memory for performance claims. These use the original mixed common.o for every engine, the same RouteLSM library and the two previously checked author binaries. All probes are absent. The timing clients are used for separate diagnostics. Each setting remains fixed from load through reopen. The plain and memory schedules reverse each of two orders. The calls schedule rotates all four positions. No results are pooled across schedules.

### Mechanics of the controls

* **base** uses ordered writes, the original adaptive waiting policy, restart interval four and a skip list supporting concurrent insertion. Every configuration retains the original WAL acknowledgment path in its own engine. The two author modes can stage writes in user space. These comparisons do not establish equivalent crash durability.
* **serial** sets allow_concurrent_memtable_write to false. A group leader inserts the entire batch. Write grouping and WAL remain enabled. **yield0** sets write_thread_max_yield_usec to zero, retaining the initial short spin before blocking. The reference limit is 100 µs. **serial0** combines both changes. Reducing the yield budget need not reduce waiting.
* **identity** adds NewNoopTransform to serial on the index column family, using the entire user key as its prefix. **hash** changes only this arm's skip list to NewHashLinkListRepFactory with 32,768 buckets and a threshold of 32 entries to switch a bucket to a skip list. The implementation needs a prefix transform and serial insertion. The hash-to-identity comparison isolates the representation. The hash-to-base ratio also includes both prerequisites. The implementation's full iterator reconstructs an ordered view for flushing. This can shift work to the background. The Bloom filter, 4 MiB write buffer, target file size, lookup projection, SST format, sequence checks and payloads are unchanged.
* The foreground clock stops at the last client join. The inclusive clock also covers the final flush and drain. RouteLSM's logged flush CPU time sums the engine's per-thread CPU clock over the flush routines in the transaction process. The second engine log spans warm-up, transactions and drain. Load and verification have their own logs. We match each timing line to its completed job. These CPU times exclude other background work, may overlap with foreground requests and cannot be added to elapsed time. The sum of elapsed flush durations is also distinct from the final drain. The archive includes relevant log lines and fingerprints of the original files along with the persisted settings from both retained OPTIONS files.

A separate [visibility regression](validation/README.md) uses the actual adapter and library from memory. For each of the four RouteLSM configurations it exercises repeated overwrites, point deletion, recreation, pinned snapshots across flushes, total-order traversal and three normal reopens. This is a single-client regression. The hash setting is not evaluated for arbitrary range workloads, process crashes or other prefix semantics.

### Reading the timers

The client accumulates the actual duration of each DoTransaction in nanoseconds before rounding it into the original histogram. A new worker is used in each phase. We retain the sum and maximum for each operation type and separately account for all observations exceeding 1,999 µs. The [checker](report_b.py) verifies that the exact sums, maxima and totals beyond the histogram limit agree with their bins. Read and update shares divide these sums by eight times the common foreground elapsed time. Residual time includes loop work outside transactions, timer overhead and uneven worker completion. These are elapsed worker times. They are not CPU utilization.

The calls experiment links precisely the same timer object into all four arms and does not enable engine counters. The get and put columns time calls to the storage adapters inside the transaction. A contended oracle stripe requires releasing the engine handle, waiting and reacquiring a handle. That interval appears in retry_ns per update, outside the Put. For an engine with foreground duration T, the column read_budget_vs_engine divides RouteLSM's summed read transaction time by 8T. Above one, even free updates and zero residual time would not suffice if all read durations stayed fixed. Changing write behavior may itself affect the duration of reads.

The trace experiment additionally uses [link-time wrappers](probes.cc) around three functions in the unchanged RouteLSM archive. JoinBatchGroup includes queueing, active coordination and, for some followers, work performed on their behalf. CompleteParallelMemTableWriter includes the end-of-group rendezvous. We count groups on return from EnterAsBatchGroupLeader. The sum of group sizes must equal the update count. We require one join per update. Each grouped writer in concurrent mode participates in completion, while singleton and serial groups skip it.

In trace only, PerfContext is set to count mode for reads and timed mode during Put. The WAL interval includes leader-side grouping of records, checksumming and submission, amortized over all updates. It is not a per-request device latency. The memtable interval includes dispatch to parallel writers where applicable. We avoid adding nested pre/post or internal wait counters. Durations can overlap across threads. The figure weights the breakdown by the number of Puts. Text reports the median of the four per-window means. Performance comparisons exclude this instrumented client. The trace archive includes the two author modes as checks of stream identity, without internal probes. Cross-engine ratios of elapsed calls should use the calls study.

### Reproduction

From the extracted manuscript directory, recheck the archived data with Python 3.11 or newer. Plotting also needs Matplotlib.

~~~sh
python3 -B experiments/writers/report_b.py
python3 -B experiments/writers/validation/validate.py
python3 -B experiments/writers/plot_writers.py --check
~~~

For new runs, first follow the [targeted study](../targeted/README.md), including the factorial registration step. Its generated adapter and compiled libraries are the inputs here. Run these commands in the repository root using fresh directories. The command below assumes that the targeted replay lives in build/targeted-replay. Link-time probes require the same Linux, GNU linker and RocksDB C++ symbols. The builder verifies its input hashes. All runners use the same exclusive measurement lock.

~~~sh
s=paper/experiments/writers
w=build/route-write-b
python3 -B "$s/build.py" --cross build/targeted-replay/cross
for stage in trace plain
do
    python3 -B "$s/run_b.py" register --stage "$stage" --out "$w/$stage"
    python3 -B "$s/run_b.py" run --out "$w/$stage"
done
python3 -B "$s/buckets.py" register
python3 -B "$s/buckets.py" run
python3 -B "$s/calls.py" register
python3 -B "$s/calls.py" run
python3 -B "$s/report_b.py" --collect "$w" --dest "$w/recomputed"
~~~

The first two schedules were registered together. The bucket test was registered after inspecting initial internal timings, and the common-clock diagnostic after the first bucket run. Each schedule was fixed before its own measurements. Runners may interleave across schedules between databases, always measuring one engine at a time. A fresh replication can run the schedules sequentially. If interrupted, inspect any partial directory before continuing with the same registered inputs.

One launch of the fifteenth plain arm (load 82373, serial0) stopped during initial loading with exit status 143. No load completion or timed client log was present. The first 14 completed databases were retained. We verified that no process remained, kept the partial database separately, and restarted this arm from an empty directory using the same registration. Its [incomplete loader output](interrupted.txt) is excluded from all totals.

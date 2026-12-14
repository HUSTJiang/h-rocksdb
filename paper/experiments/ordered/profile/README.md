# CPU accounting for full-order iterators during epoch flushes

This diagnostic uses instrumented copies of the compact YCSB B binaries. The measurements describe CPU charged to the flushing thread. Keep them separate from the uninstrumented throughput, latency and memory comparisons in the parent experiments.

## Design

[diagnose.py](diagnose.py) verifies the [parent archives](../build_ordered.py), copies each variant's hash memtable source, inserts [probe.h](probe.h) and replaces just that object in a copy of the archive. It links the original adapter, loader and mixed client objects. [single.py](single.py) links the same two probe objects against the corresponding [single-construction builds](../single/build_single.py). All use the same index settings. The hash variant creates a temporary ordered skip list. The sorted variant materializes a vector of pointers to records and sorts the pointers.

Four new load/request seed pairs use one million 32-byte keys with 80-byte values. Eight workers issue 1,048,576 warm reads and 8,388,608 B requests. A fresh cgroup covers load through verification following a clean reopen, with CPUs 0–15, 256 MiB and no swap. Each database runs under the same exclusive measurement lock. The initial hash and sorted pair alternates order across seeds. Two follow-up registrations reuse those seeds with one construction per table. Their schedules interleave under the lock. This gives matched request streams across all four variants but leaves the follow-ups without a counterbalanced four-way order.

In the original epoch path, FlushJob::WriteLevel0Table creates an iterator and the epoch builder creates a second one for the same memtable. Only the second feeds the epoch merge. The [single-construction patch](../single/flush.patch) skips the first for epoch flushes. The native SST builder still opens its own iterators.

## Accounting

* The probe reads CLOCK_THREAD_CPUTIME_ID at entry to GetIterator and after constructing its return object. It records one line per call. Hash totals include temporary arena and skip-list allocation, bucket traversal and insertion. Sorted totals include allocation, a bucket walk with vector growth, and sorting. Nested clocks separate the walk and std::sort. The difference between their sum and the total includes setup and clock overhead.
* The probe logs a wall timestamp and Linux thread ID after the CPU sample. The auditor joins every call exactly once to the same thread between its first memtable-start line and the job's CPU report. It checks successful epoch output and flush completion for each job. The order within each job identifies the earlier unused construction and the consumed one. Duplicate constructions must see the same numbers of versions. Unique entries must sum to the load size or to the client's successful updates.
* The native Linux flush clock also measures thread CPU. The residual subtracts total construction CPU from the native microsecond counter per job. It includes all other work between the native timestamps, logging overhead and clock rounding. The experiment cannot assign this residual to a particular subsystem. Durations summed over flush jobs are CPU costs. Concurrent flushes can overlap.
* Maximum vector capacity counts pointer slots per iterator. Multiplying by eight gives bytes for that backing array on this build. This excludes the records, temporary allocations during growth, allocator metadata and simultaneous iterators. It cannot determine peak RSS. Blank CSV cells identify measurements unavailable for the skip list.
* The auditor checks the engine option readbacks, the 1,000,000-row verification, worker counts and request digests, complete probe attribution and CPU bounds. [diagnostics.json.gz](diagnostics.json.gz) preserves the registrations, fingerprints, client logs with probe samples, file inventories and engine log excerpts. [cpu.csv](cpu.csv) reports one row per database and phase. The run phase includes the final drain. Warm-up is read-only, and no flushes occur on the verification reopen.

## Captured results

CPU columns below are medians in milliseconds across four seeds, computed independently for each column. Counts total all four seeds. Each B variant handles the same 1,677,289 updates in 68 flush jobs. During load, some jobs group more than one memtable. The 152 loaded memtables per variant therefore correspond to 145–150 jobs.

| Phase | Variant | Calls | Entry visits | Walk | Sort | GetIterator | Native flush | Residual |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| Load | hash | 304 | 8,000,000 | — | — | 2144.1 | 3259.4 | 1115.3 |
| Load | sorted | 304 | 8,000,000 | 108.2 | 1600.3 | 1712.8 | 2899.6 | 1168.2 |
| Load | hash_once | 152 | 4,000,000 | — | — | 1531.2 | 2793.8 | 1262.6 |
| Load | sorted_once | 152 | 4,000,000 | 61.8 | 985.0 | 1046.9 | 2466.1 | 1406.7 |
| B | hash | 136 | 3,354,578 | — | — | 705.9 | 1042.0 | 335.2 |
| B | sorted | 136 | 3,354,578 | 58.1 | 691.3 | 749.4 | 1030.0 | 282.6 |
| B | hash_once | 68 | 1,677,289 | — | — | 367.6 | 803.5 | 432.2 |
| B | sorted_once | 68 | 1,677,289 | 31.4 | 397.4 | 428.9 | 800.9 | 373.0 |

Removing the unused construction reduced native flush CPU in every B pair. The median paired single/double CPU ratio was 0.765 for hash (range 0.708–0.917) and 0.795 for sorted (0.700–0.858). With one construction per table, sorting reduced iterator CPU during load, with a median sorted/hash ratio of 0.711. During B the same ratio rose to 1.170 (1.055–1.384), and the native flush CPU ratio was 1.008 (0.914–1.158). These are ratios within a seed before taking medians. Per-iterator vector capacity reached 32,768 pointer slots or 256 KiB in both phases.

For example, seed 86411 in sorted_once produced the following excerpt from the native and probe streams. The thread spent 28.519499 ms building the iterator out of 57.339 ms in the flush job. The remaining 28.819501 ms includes all other measured flush work.

~~~text
2026/12/12-15:20:59.936370 3263931 [db/flush_job.cc:1035] [index] [JOB 3] Flushing memtable with next log file: 194
ITER us=1797060059964907 tid=3263931 vec=1 entries=25991 capacity=32768 visit_ns=2565955 sort_ns=25951065 total_ns=28519499
2026/12/12-15:20:59.995919 3263931 [db/flush_job.cc:1362] [index] [JOB 3] Flush lasted 59569 microseconds, and 57339 cpu microseconds.
~~~

## Replay

From the manuscript directory, use Python 3.11 or newer and a system timezone database to verify the captured evidence and regenerate the printed summaries. To compare against the two original registrations as well, append `--registrations /path/to/build/route-ordered`.

~~~sh
python3 -B experiments/ordered/profile/audit.py
~~~

For a fresh run, first build the parent ordered and single variants, preserving their build manifests and objects. This Linux replay uses the original machine's CPU assignments and user systemd scopes. Choose a new output directory. Each registration hashes its sources and plans in advance. The runs acquire the common lock separately for every database. The commands serialize the three registrations for convenience. The captured follow-ups started while the initial pairs were running. Individual database measurements were always exclusive.

~~~sh
root=/path/to/build
out="$root/route-ordered/profile-replay"
lock="$root/route-measure-dec12.lock"
p=experiments/ordered/profile
taskset -c 16-19 python3 -B "$p/diagnose.py" register --root "$root" --out "$out/experiment"
taskset -c 16-19 python3 -B "$p/diagnose.py" run --out "$out/experiment" --lock "$lock"
for arm in sorted_once hash_once
do
  taskset -c 16-19 python3 -B "$p/single.py" register --root "$root" \
    --original "$out/experiment" --arm "$arm" --out "$out/$arm"
  taskset -c 16-19 python3 -B "$p/single.py" run --out "$out/$arm" --lock "$lock"
done
taskset -c 16-19 python3 -B "$p/audit.py" --collect "$out" --dest "$out/report" --timezone Asia/Shanghai
~~~

The timezone argument must match the local timestamps in the RocksDB logs. It only affects the event join. All CPU durations use the thread clock.

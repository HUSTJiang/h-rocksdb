# How many ordered views does a flush need?

[Throughput and flush costs](compare.pdf) · [Compact C](../read_c/README.md) · [Internal timing](profile/README.md) · [Iterator regression](validation/README.md) · [Snapshot regression](single/validation/README.md)

A point lookup can use a single hash bucket. A flush needs a stream ordered by internal key, including older versions and deletions. The original HashLinkList implementation builds a temporary skip list on each request for a full iterator. The generic FlushJob allocated one before dispatching to RouteLSM. The epoch writer then allocated its own iterator, which provided the actual records. An unused arena iterator could also retain auxiliary allocations because the generic path never consumed or destroyed it.

Two changes address different costs.

* The [flush patch](single/flush.patch) constructs the generic point and range iterators only for the native SST builder. EpochFlushContext::BuildAndStage already opens both kinds of iterators. The native path, memtable statistics, snapshot sequence, range fragmentation, publication and wait conditions remain unchanged.
* The [ordering experiment](ordered.patch) collects pointers to records from linked lists and promoted skip-list buckets after MarkReadOnly. It sorts by the original comparator and implements Seek and SeekForPrev by lower and upper bound. Each iterator owns its pointer array. The pinned table owns the records. No sorted array is shared or cached. Mutable tables retain their original iterator. This patch does not change the SST format or point lookup.

## What to compare

Every reported throughput uses the uninstrumented client. Each arm uses an independent database, one million 32-byte hashed keys and one 80-byte field. The client issues 1,048,576 warm reads followed by scrambled Zipfian YCSB B with 5% whole-field replacements. Eight workers run on CPUs 0–15 in an exclusive measurement schedule. Each database has its own 256 MiB cgroup, with swap disabled from load through final verification. We check worker counts and digests within each pair, all one million final fields on reopen, immutable file inventories, actual settings and all logged flush completions. Logging retains the original asynchronous WAL policy of each engine. The author modes can buffer writes in user space. These results cannot establish equivalent crash durability.

The RouteLSM controls use 1 KiB blocks, restart interval four, a 4 MiB write buffer and a whole-key Bloom filter at 2%. The hash arms serialize insertions, use an identity prefix and 32,768 buckets, and promote a chain above 32 entries. Only the first short experiment also includes the previous non-hash reference (base). The two research engines use the previous [author modes](../peers/mixed/README.md). All performance runs retain the original client and loader objects. Each experiment has four fresh matched seeds per length. A short window has 8,388,608 timed transactions, a long window has 33,554,432. The long tests compare RouteLSM variants only. No cross-campaign division is valid.

| Study | Databases | Comparisons and raw evidence |
|---|---:|---|
| Ordering only | 28 | [Windows](windows.csv), [pairs](pairs.csv), [evidence](evidence.json.gz). Both arms still build two views. The short test also includes base and the two author modes. |
| Construction count and ordering | 32 | [Windows](single/windows.csv), [pairs](single/pairs.csv), [evidence](single/evidence.json.gz). The short test crosses both factors and repeats the peers. The long test compares the combined change against the original. |
| Order with one construction | 8 | [Windows](single/confirm_windows.csv), [pairs](single/confirm_pairs.csv), [evidence](single/confirm_evidence.json.gz). New long-window pairs hold construction count fixed. |
| Independent CPU diagnostics | 16 | [Timing details](profile/README.md). Diagnostic times never enter the throughput ratios. |

In the crossed study, hash means temporary skip list and sorted means sorted pointers. The suffix specifies how many times the view is constructed. All four implementations use a hash memtable. Comparing hash_once to hash_twice isolates the duplicate work. Comparing sorted_once to hash_once isolates sorting under one construction. The two-change contrast cannot establish either individual effect.

The first study used the frozen library with only hash_linklist_rep.cc recompiled in both arms. The crossed study also recompiles flush_job.cc on both sides. Every changed object is built using GCC 13.3 and the same options within a study. The subsequent snapshot fix is verified separately and was absent during timing. Neither workload uses explicit snapshots or range deletions. The cross was registered after inspecting initial ordering results and the independent confirmation after seeing short-window results. Reversed pairs balance average execution position. Runs from different schedules can alternate under the shared lock. The long runs overlap a repository test build pinned to separate physical cores on the same socket. Resource sharing can affect absolute times.

The denominator of foreground throughput is client wall time. The inclusive clock also covers the final flush and background drain. Flush CPU sums thread time in logged flush jobs from warm-up through drain. It excludes the initial load, final verification, other compactions and unlogged work. Reported intervals are observed extrema across four paired ratios. The two per-engine medians can come from different pairs.

## Decision

We retain one temporary skip list for each hash memtable during the epoch flush. Removing duplicate construction reduces the logged flush CPU in every short pair. The median reduction is 19.5% for skip lists. Foreground throughput improves on two of four pairs. Sorting the pointers after the freeze uses 0.967 [0.883, 1.143] times the throughput of a single skip list on short B and 0.997 [0.898, 1.138] times on the independent long confirmation. We keep the pointer sort as a reproducible experiment. The comparison figure shows the two-change long test in panel d. Use the separate confirmation CSV for the representation-only effect.

## Replay

In the extracted manuscript, use Python 3.11 or later. The last command also needs Matplotlib.

~~~sh
python3 -B experiments/ordered/report_ordered.py
python3 -B experiments/ordered/single/report_single.py
python3 -B experiments/ordered/profile/audit.py --match-paper
python3 -B experiments/ordered/validation/verify.py
python3 -B experiments/ordered/single/validation/verify.py
python3 -B experiments/ordered/plot_compare.py --check
~~~

For live replication, prepare the frozen library and build the [writer experiment](../writers/README.md) through the registration of the memory study. Its memory/bin/adapter.o and writer metadata are required. Use fresh output paths. From the repository root run the following commands. The first builder applies ordered.patch to a temporary copy of the frozen source. The second applies flush.patch to another copy. Do not apply either patch directly to the prebuilt input tree.

~~~sh
s=paper/experiments/ordered
w=build/route-ordered
python3 -B "$s/build_ordered.py"
python3 -B "$s/run_ordered.py" register
python3 -B "$s/run_ordered.py" run
python3 -B "$s/report_ordered.py" --collect "$w/b" --memory build/route-write-b/memory/registration.json --dest "$w/recomputed"
python3 -B "$s/single/build_single.py"
python3 -B "$s/single/run_single.py" register
python3 -B "$s/single/run_single.py" run
python3 -B "$s/single/confirm.py" register
python3 -B "$s/single/confirm.py" run
python3 -B "$s/single/report_single.py" --collect "$w" --parent "$w/recomputed/evidence.json.gz" --dest "$w/recomputed/single"
~~~

Runners require Linux user scopes, a delegated memory controller and the pinned CPU set. A successful database is marked complete only after verification. A partial directory stops the runner and must be reviewed before reusing the same registration. For an independent build, point the reporters at the corresponding recomputed parent evidence. The stored binary fingerprints describe the original build.

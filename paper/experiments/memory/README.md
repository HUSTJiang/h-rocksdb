# Read-time memory on fixed SSTs

The [earlier native control](../tuning/results/large_memory_pairs.csv) fixes memory before loading. The new control holds the file image constant while varying the memory available to serve reads. It uses the six earlier 4 GiB databases, three per engine, each with ten million 32-byte keys and 256-byte values. Earlier and new results share these databases. The limits within a database are repeated measures.

## Experimental unit and timers

* The [schedule](run.py) rotates the 1, 2, 3 and 4 GiB limits across three load seeds and alternates engine order. Request seeds 37131, 37243 and 37321 are new. The two engines use the same key sequence for a pair, repeated across budgets. Each point has three independent load pairs. Pair speedups within each load before computing a median.
* Stage a private byte copy of each closed database outside all measured scopes. Only its SSTs are shared by hard links across sequential trials. The manifest, WAL and other mutable files are copied afresh for every reopen. Evict only the private file pages using per-file fsync and POSIX_FADV_DONTNEED. Each trial enters a new cgroup v2 with zero swap, reads all SSTs sequentially in filename order and verifies their SHA-256 digests. Require process storage reads of at least 99% of SST bytes during this pass. Check the inventory before and after the native run. Every scope includes the orchestrator, reader, memory-mapped pages and other charged file pages.
* This file pass primes the page cache without a database scan. The process subsequently opens the database, preloads readers and issues 200,000 uniform successful Gets per worker on cores 0–7. The native driver checks counts and returned bytes per thread. Both engines have zero block cache. Restart intervals are 4 and 16 for RouteLSM and RocksDB. These measurements have their own warm-up and 1.6M request window, separate from the full-scan 3.2M controls.
* The two snapshots in [counters.h](counters.h) surround the worker release and completion barriers. The differences give process-wide CPU time, major and minor faults, and Linux read_bytes. That counter measures storage reads attributed to this process. It does not count all device activity. CPU time includes kernel work and concurrent threads in the native process. No statistics collection runs inside the measured Get. P99 uses the native completion histogram.

The [raw evidence](evidence.json) includes flags, binary and SST hashes, stdout, priming counters and worker checks. See [individual windows](windows.csv), [pairs](pairs.csv) and [excluded diagnostics](diagnostics.json). In a preliminary check copying database files inside the cgroup charged both source and destination pages. Only the separate-copy protocol above contributes measurements. A parser failure after the first 3 GiB window led to a complete restart under the same schedule.

## Reproduction

Verify the archived measurements offline from the manuscript directory.

~~~sh
python3 -B experiments/memory/report.py
~~~

For new timings, start in the repository root. Recreate the 4 GiB load fixtures using [the native protocol](../README.md#repeating-the-parameter-search), retaining the database directories. Build from the same two engine trees. The driver checks its pre-instrumentation source against the native study. Use a fresh directory, the same machine topology and a user session with cgroup v2 memory control.

~~~sh
dir=build/memory-replay
src=paper/experiments/memory
python3 -B "$src/build.py" --out "$dir/bin" --build build
python3 -B "$src/run.py" register --binaries "$dir/bin" --source build/route-search-replay/data/large_memory --out "$dir/data"
python3 -B "$src/run.py" run --out "$dir/data"
python3 -B "$src/report.py" --collect "$dir/data" --dest "$dir/results"
~~~

Independent loads can produce different file counts and sizes. During new collection the checker tests consistency against the local parent inventories. Offline validation of the bundled run also matches the published upstream inventories. If a run stops between trials, resume with the run command. Inspect and retain any incomplete trial directory separately before restarting it.

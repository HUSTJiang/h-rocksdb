# Removing an owner after compaction

The main paper asks whether a class that loses its owner can be removed without rereading the remaining files. This directory records an independent comparison using the [measured source tree](../../engine). Its results belong to the maintenance experiment. The earlier throughput series use conservative markers. The current integration branch also implements the suffix test.

## What the reader sees

Each seed drives two schedules on 32,000 keys with 16-byte keys and 256-byte values. Both use four ordered partitions, 22-bit classes and two cycles of overwrites and deletions. An eager schedule runs work as soon as it becomes eligible. The interleaved schedule permits later flushes to commit between selection and installation. Each database yields 51 views covering the initial state, 32 flushes, 16 completed compactions, drain and reopen. A checkpoint pins one physical view for all three policies.

* **Marker** keeps an unresolved entry when the former owner leaves the upper files and the new outputs supply no replacement.
* **Suffix** applies [the owner update](suffix.patch). It permits erasure only when coverage is complete, the input owners are proven, the projection is clean and the input files form an order-preserving suffix at installation. The first output for each class claims it only while its owner still names a removed input. A class still pointing to an input after this pass has neither a retained earlier occurrence nor an output occurrence. No later file survives. Other cases retain the conservative handling.
* **Mask** stores all positions in [64 sorted shards](positions.h). The top six bits select a shard and a 32-bit row holds the remaining 16 bits and a 16-bit file mask. This is a local comparison of information and storage costs. It does not implement a published external engine.

[The replay](update.inc) supplies the same loaded capsule views to all three editors. An edit timer charges index construction and maintenance on the calling thread. It excludes common capsule I/O, SST construction and publication. The peak counts allocations charged to each projection arena. Temporary containers outside that arena and the rest of the engine are excluded. Both orderings of the schedules and all six editor orders rotate across seeds. The counters `suffixes` and `erased` describe the instrumented suffix editor and are repeated on the other rows of the same checkpoint. Count them once per database. The cumulative `retired` column counts lookups returning a marker over all checkpoints, including repeated visits.

[The oracle](oracle.inc) checks every owner against physical key locations for 34,048 identities per view, including 2,048 negatives. A routed candidate can precede the actual first occurrence. It must never skip it. The suffix replica must return exactly the installed projection's answer and position. The original database driver also checks records against its value oracle. The [reader pass](query.inc) uses an interposed projection lookup in the engine's Get path, with the in-file direct shortcut disabled. Queries to upper values, bottom values, deleted keys and never-inserted keys use separate pools at a post-compaction view. A full-count pass measures upper probes. A second pass times 256 repetitions of each pool with thread CPU time. All arms include the same dispatch. These are warm single-reader costs.

## Replay

From the project containing the paper and its reconstructed build directories, use a new directory for the benchmark binary and raw results. The build script checks source digests, applies the patch to a private copy and links it ahead of the storage archive. The runner checks the CPU and memory limits of each systemd scope. Every run records the hash of the complete log. The audit checks the exact job matrix, disjoint wall intervals, checkpoint coverage, schedules and per-pool execution orders.

~~~bash
d=paper/experiments/research/suffix
python3 -B "$d/check.py"
w=build/route-triptych/local-suffix
mkdir -p "$w"
python3 -B "$d/build.py" build/route-paper-worktree build/route-restart-candidate/librocksdb.a "$w/bin"
python3 -B "$d/run.py" "$w/bin" "$w/raw"
python3 -B "$d/check.py" --raw "$w/raw" --dest "$w/report"
~~~

The offline command reconstructs [maintenance.csv](maintenance.csv), [reads.csv](reads.csv) and [summary.json](summary.json) from [evidence.json.gz](evidence.json.gz). Compute paired ratios before taking the median. The original three-seed comparison and the separate rebuild costs remain in [the data directory](../../data) and the [supplement](../../controls.pdf).

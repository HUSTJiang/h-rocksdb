# Reading a mapped frame in place

We isolate one source of CPU work on the 10%-miss db_bench workload. The frozen reader copies each mapped data frame into a scratch buffer before checking its CRC and searching for the requested key. The [candidate](borrow.patch) can search a read-only mapping directly during a synchronous latest-point lookup. A successful Get still copies the selected 80-byte value into caller-owned storage. The four-engine comparison uses the frozen reader throughout. This separate paired experiment covers only RouteLSM.

On four fresh loads, the median within-pair throughput ratio was **0.987** (range 0.971–1.014). The candidate was faster on one load. Its median P99 ratio was 1.014 (0.996–1.026). Separate instrumented replays, including warm-up, avoided copying 6,850,652 of 6,880,586 mapped point frames (99.56%), totaling 28,641,088,698 frame bytes. Removing most of those copies gave no consistent throughput improvement in this setting.

## Safety conditions and checks

* The private build replaces only table/epoch_slab/read_table.cc.o. A constructor records the default Env and FileSystem identities, mmap permission, and absence of direct reads. The only call enabling borrowing is GetLatestPoint, which rejects a snapshot, a timestamp, a restricted read tier or a range-deletion extent. The pinned Version retains the resident table reader and therefore the mapping until lookup completes. The fixture uses Linux and immutable files. A filesystem returning transient read buffers or an external process changing mapped files would violate the lifetime assumptions.
* The candidate requires scratch space sufficient for the frame, a full-length result outside that scratch space, and an uncompressed data trailer. Other reads follow the original code, including metadata reads, the general point reader, iterator paths and buffered I/O. The experiment leaves checksum verification enabled. A matching key must still pass sequence, type and callback checks. PinSelf copies the returned value before the local block view expires. The patch requires a new review before use with a different file implementation, asynchronous consumption or changes to reader pinning.
* [The independent test](ownership.cc) creates a separate private database for each reader and access mode. It verifies 4,096 historical values, updates, deletions, absent keys, 16,384 latest reads, and the lifetime of a retained value across close and reopen. After the second close it changes one byte of a newly created test SST and requires CRC rejection. These files are isolated from every measurement. [Results](tests.json) cover both ordinary and both instrumented builds in mmap and buffered modes. The candidate instrumented build borrows 8,194 frames with mmap enabled and zero in buffered mode. Each instrumented build requests CRC verification for all 8,194 frames in both modes, including the damaged frame.
* We compiled the same translation unit for each reader with [identical flags](../point/native-build.json) under GCC 13.3.0. The other 369 objects in the measured base archive were compiled with GCC 11.4.0. The recompiled control archive and reader match the frozen library and four-engine db_bench RouteLSM executable byte for byte. The distributed [builder](build.py) reproduced all four measured reader object, archive and executable hashes. Local builds using different compiler versions or paths may have different hashes.

## Pairing and interpretation

Four new pairs of load and request seeds are registered in [run.py](run.py). Each pair uses one fresh database. An exclusive lock covers the entire pair from first load through all reads. A new cgroup per pair enforces 256 MiB with zero swap, including file pages from the load onward. The loader, oracle and readers use CPUs 0–7. The common unmodified loader writes and drains one million keys. Readers open the same files in separate processes. The file names, lengths and SHA-256 digests must agree after every window. These checks and the full warm-up keep the study focused on warm reads. The two arms share a page cache and each pair is one observation.

Each ordinary reader first verifies all one million keys in ID order, then runs eight workers issuing two million Gets each from a domain of 1,111,111 keys. The [binding](../dbbench/binding.h) checks presence and all ten words of every hit against the value derived from the key and load seed. The runner checks the independently replayed hit counts, per-worker response bytes and request digests. Both arms use 32-byte keys, 80-byte values, mmap, no compression, no block cache, 4 KiB data blocks and restart interval four. Reader order alternates across pairs. The [paired table](pairs.csv) gives the uninstrumented throughput and interpolated worker P99 from the original histograms. Its peak is the cumulative cgroup peak through the second timed reader. Ratios divide the candidate by the control within a pair. Rates are the db_bench integer reports.

The [copy](copy-audit.patch) and [candidate](borrow-audit.patch) counter builds follow both timing windows on the same files. Each repeats the full warm-up and an 800,000-request replay with the same seeds. The [frame census](audit.csv) includes both warm-up and replay. It counts scratch-buffer data frames across both the general and latest-point readers. A result pointing outside the provided buffer identifies a mapping under the default POSIX file implementation used here. Mapped frames ineligible for borrowing still go through the original copy path. Frame bytes include the trailer. Only the census builds contain counter increments. Their clocks are excluded from all performance comparisons. Frame counts do not measure physical device I/O, CPU cycles or the byte count of a 16-million-request window.

## Reproduce

From the manuscript directory, prepare the [engine](../engine/README.md), [adapter](../peers/README.md) and [db_bench binaries](../dbbench/README.md). Use a Linux host with GNU patch, taskset, flock and delegated cgroup v2 memory controls through systemd. Use a fresh destination for each stage. Share the lock path with any concurrent timing campaigns.

~~~sh
root="$PWD/reproduction"
tree="$root/build/route-paper-worktree"
base="$root/build/route-restart-candidate/librocksdb.a"
study=experiments/borrow
python3 -B "$study/build.py" --tree "$tree" --base "$base" \
    --adapters "$root/peer-bin" --bench "$root/db-bin" --out "$root/readers"
python3 -B "$study/test.py" --tree "$tree" --readers "$root/readers" --out "$root/functional"
python3 -B "$study/run.py" "$root/readers" "$root/db-bin" "$root/paired" "$root/measure.lock"
python3 -B "$study/report.py" --raw "$root/paired" --tests "$root/functional/tests.json" \
    --bench "$root/db-bin" --out "$root/paired-tables"
~~~

For an offline check using Python 3.11 or later, run the command below. It verifies the tests against the measured archives, checks reader and helper digests, and reconstructs both tables from [the archived registration, inventories, invocation records, per-worker counts and histograms](evidence.json). The portable commands substitute a placeholder for the database path.

~~~sh
python3 -B experiments/borrow/report.py
~~~

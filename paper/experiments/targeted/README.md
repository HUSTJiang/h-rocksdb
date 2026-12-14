# Full-value reads at 10% misses and single-field YCSB B

Two independent tests examine workloads where the earlier four-engine comparison left room for improvement. The settings are fixed before the four additional request pairs. The original four-engine bars and the five-load native confirmation remain unchanged. Each configuration uses a fresh database and runs from load onward with its own 256 MiB limit and no swap. Keep one timed engine active at once.

## Configurations

* Both tests include the RouteLSM control (4 KiB data blocks, restart interval four, no memtable filter or write pipelining) and fresh runs of the same two author configurations, RemixDB and DiscoDB. The candidate adapter changes settings at open only. Every run retains checksums, full-value retrieval, asynchronous WAL, 4 MiB write buffers, 4 MiB target files and zero data-block cache. The full database comparison against the host engine remains in the main figures.
* The read test reuses [the adapted db_bench readrandom loop](../dbbench/README.md). The domain has 1,111,111 IDs for 1M inserted keys. Eight workers issue 16M total requests. Every hit returns all 80 bytes. The block1k arm changes only the RouteLSM data-block target to 1 KiB. The restart1 arm additionally shortens its restart interval to one. Compare the latter with block1k to measure the incremental change. All other arms retain their file formats. Smaller blocks change checksummed bytes, index size, packing and search work together. The comparison does not identify a unique cause.
* The [single-field mixed client](../peers/mixed/README.md) issues a 1,048,576-read warm-up and 8,388,608 transactions with 5% updates. The bloom arm enables whole-key memtable filtering with a size ratio of 0.02, about 82 KiB per 4 MiB memtable before rounding. The pipeline arm separately enables RocksDB's pipelined write path. It retains the default sequence-number and WAL settings. Neither arm changes the on-disk data-block target. We check every final field after reopening. The two clocks end at client completion and at the end of flush and drain. Author-mode and RocksDB write acknowledgment paths differ even when WAL is enabled.
* The [registered schedule](execute.py) rotates the five arms through four starting positions, alternates workload order, and reverses the B order. Load and request seeds repeat across tests. The workloads use different generators and fresh databases. Do not pool these results with one another or with any earlier campaign. All candidates and the observed ranges belong in the comparison.

The [window table](windows.csv) gives clock rates, operation P99s, immutable-file sizes and charged memory peaks. For the B rows found counts successful reads. The [pair table](pairs.csv) divides each RouteLSM arm by its control and by each peer within the same seed. The [compressed records](evidence.json.gz) include all input digests and measurements. Build IDs for the original clients identify their object and executable provenance. In the combined experiment the candidate object supersedes the original RouteLSM adapter for every RouteLSM arm.

## Reproduction

Run the offline report from the manuscript directory.

~~~sh
python3 -B experiments/targeted/report.py
~~~

For timing, first build the [single-field C client](../peers/README.md), [mixed client](../peers/mixed/README.md) and [readrandom driver](../dbbench/README.md). Keep the object files and shared library in place. A fresh replay can use the following paths from the repository root.

~~~sh
driver=paper/experiments/targeted
out=build/targeted-replay
python3 -B "$driver/build.py" --root build --peers build/route-peer-c/bin --mixed build/route-peer-mixed/bin2 --bench build/route-evaluation/bench1 --out "$out/bin"
python3 -B "$driver/execute.py" register --bin "$out/bin" --out "$out/data"
python3 -B "$driver/execute.py" run --out "$out/data"
python3 -B "$driver/report.py" --collect "$out/data" --dest "$out/results"
~~~

The build links the original client objects and changes only the RouteLSM adapter. It validates the base adapter and archive hashes. The runner checks effective settings on open, inventory stability for reads, and full final contents for updates. The offline report checks each arm, including worker-level key and status digests for readrandom and worker-level operation, key and payload digests for B.

## Independent two-factor test on B

The first exploratory samples prompted a second study testing whether the effects of shrinking the data block and filtering the memtable transfer to B in combination. We fixed four additional pairs and six arms per pair before this study. Each pair includes the two author modes and the four RouteLSM combinations of a 1 or 4 KiB target with whole-key memtable filtering on or off. Restart interval four, non-pipelined writes, 4 MiB buffers and the original WAL settings apply throughout the RouteLSM runs. Every other aspect of loading, validation, memory and timing matches the first B experiment. Two reversed sequences balance the mean measurement position. The four new sets are analyzed separately.

The [archive](factorial.json.gz), [windows](factorial_windows.csv) and [ratios](factorial_pairs.csv) retain all 24 runs. Each denominator column names the configuration used in the same load. For example, the block1k column for the both row gives the incremental effect of the filter at 1 KiB. The inclusive clock adds the final flush and drain. All 24 runs reopen and verify every row. To verify offline, run `python3 -B experiments/targeted/check_factorial.py` in the manuscript directory.

After building the first variants, run the following from the repository root, with driver and out as set above.

~~~sh
python3 -B "$driver/factorial.py" register --bin "$out/bin" --out "$out/cross"
python3 -B "$driver/factorial.py" run --out "$out/cross"
python3 -B "$driver/check_factorial.py" --collect "$out/cross" --dest "$out/cross-results"
~~~

## Scheduling interruptions

In the archived runs the first queue was restarted twice while waiting for the host lock. The second queue was restarted after four databases. No incomplete trial contributed a measurement. In each case we confirmed the previous process had exited, retained the finished windows and resumed with the original schedule. Registration, input digests and raw per-arm results are preserved in the two archives.

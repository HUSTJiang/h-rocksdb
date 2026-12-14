# Does a smaller data block improve compact YCSB C?

The earlier [block-size screen](../targeted/README.md) and single-field B study motivated this separate test. We fixed the 1 KiB candidate and the 4 KiB control before collecting four additional sets of loads. We ran both alongside the two peer configurations, RemixDB and DiscoDB, on each new stream. All four arms use the same [full-value C client](../peers/client.cc). The control and candidate use the same parameterized RouteLSM executable. The data-block target alone changes between them. We keep the restart interval at four and disable whole-key memtable filtering and pipelined writes. The setting applies at creation and reopen. A smaller block can change packing, index size and lookup cost simultaneously. This experiment does not isolate the cost of a single file probe or establish an optimal setting.

## Results

| Configuration | Million transactions/s | Read P95 / P99 / P99.9 (µs) | Immutable MiB |
|---|---:|---:|---:|
| RouteLSM, 4 KiB | 4.181 | 3 / 3 / 8 | 123.40 |
| RouteLSM, 1 KiB | 5.250 | 2 / 3 / 6.5 | 125.33 |
| RemixDB | 3.838 | 3 / 4 / 8 | 115.41 |
| DiscoDB | 4.582 | 3 / 3 / 6 | 119.55 |

These are per-configuration medians. The paired 1 KiB / 4 KiB throughput ratio was 1.261 [1.241, 1.268], at a 1.56% increase in immutable bytes. The 4 KiB control trailed DiscoDB on all four new streams, with a paired median of 0.905. The 1 KiB variant led on all four with a median of 1.135 [1.115, 1.224]. It reached 1.384 [1.342, 1.403] relative to RemixDB. The peers retained their original settings, so the scope is sensitivity to RouteLSM's data-block target on these warm reads. The original comparison remains a separate experiment. This result alone gives no estimate of how a different cache budget, record width or update fraction would change the ranking.

## Procedure

The [registered plan](execute_c.py) uses four new load/request pairs. The order rotates across arms so that each occupies each position once and follows each other arm once across the four sets. Each fresh database runs in its own 256 MiB cgroup v2, including the loader, reader, reference data and charged file pages. Swap is disabled. Every timed arm holds one shared advisory lock from before its cgroup starts until the final verification and inventory checks complete. Workers run in the CPU 0–15 pool.

As in the [original C protocol](../peers/README.md), one writer loads one million sequential IDs as hashed 32-byte binary keys and single 80-byte fields. A separate process reopens the flushed and drained database. Eight workers perform 1,048,576 warm reads and then 16 million measured scrambled Zipfian transactions (θ = 0.99). Each timed call checks the returned bytes and materializes the field. A full pass verifies all one million keys after timing. The immutable file inventory must be unchanged after the measured read process. The 4 MiB write buffers, asynchronous WAL policy, zero dedicated data-block caches, author B-tree formats and index settings match the earlier campaign. The CPU and memory settings remain fixed for all four measurements of a seed pair.

The [archived evidence](evidence.json.gz) contains the registered plan, normalized commands, process results and histograms, inventory hashes and file sizes. The [window table](windows.csv) reports foreground transactions/s, nearest-rank per-call latency percentiles from ceiling-microsecond histograms, overflow counts, peak charged memory and immutable bytes. The [paired table](pairs.csv) compares throughputs within each seed pair. The file totals count SSTs for RouteLSM and the author engines' immutable data, index and version files. They exclude WAL and transient files. A relative change is the median of the paired ratios. The observed range spans all four pairs.

## Reproduction

Verify the archived results from the manuscript directory with `python3 -B experiments/read_c/report_c.py`. This rechecks the C worker traces, client build and source digests, adapter settings, author index flags, inventories and archived CSVs. It also tests rejection of altered restart settings, a changed worker identifier and an incomplete final verification.

For new measurements, prepare the binaries from the [targeted build](../targeted/README.md), including the full-value measurement clients. Set `variants` to the directory containing `trials.json` and `candidate.cc`. Use a fresh output directory. Run the following from the source repository.

~~~sh
variants=build/targeted-replay/bin
study=paper/experiments/read_c
out=build/read-c-replay
python3 -B "$study/execute_c.py" register --bin "$variants" --out "$out/formal"
python3 -B "$study/execute_c.py" run --bin "$variants" --out "$out/formal" --lock build/route-measure-dec12.lock
python3 -B "$study/report_c.py" --raw "$out/formal" --out "$out/results"
~~~

If a scheduling process stops between arms, rerun the same `run` command when it has exited. It skips already completed databases and refuses partially written ones. The supplied archive is checked against the measured binary fingerprints. Rebuilds can differ in toolchain or executable paths. The fresh report validates its own registered binaries, workload, seeds and sources.

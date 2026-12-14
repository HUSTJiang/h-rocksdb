# Experiments for the RouteLSM manuscript

The primary comparison uses one million 32-byte keys and 80-byte values, eight readers, and a 256 MiB cgroup v2 budget from load onward. The budget includes charged filesystem pages and the client. Each corresponding engine receives the same logical request stream. Tables report the median throughput of each engine and the median of ratios formed within a load/read-seed pair. A range spans observed pairs. High-miss workloads and controlled placements identify mechanisms at stated operating points. The [machine and toolchain record](data/environment.json) distinguishes host memory from the enforced process limits.

| Measurement | Records and interpretation |
|---|---|
| Full-value comparisons, Figures 6 and 7 | [Paired rates](review_ratios.csv), [measured windows](matched/windows.csv), [checks](matched/check.py) and [four-profile charts](../figures/plot_review.py). Six fresh sets per workload. The original and starred profiles appear together on [supplement page 8](controls.pdf#page=8). |
| Single-client scan alternatives | [D/E/F data](extended/scans/windows.csv) and [order checks](extended/scans/proof.py). The cursor lifetime and file grouping vary independently. |
| Ten million keys, Figure 11 | [Large database](scale/README.md), [full-value point reads](../figures/scale_points.pdf) and [YCSB](../figures/scale_ycsb.pdf). The 4 MiB write buffers stay fixed. These loads use 80-byte values, unlike the historical 256-byte native runs. |
| Ordering the frozen memtable | [Whole engine](heads/windows.csv), [ordering and traversal](heads/README.md) and [independent trials](heads/stream/bins/README.md). Ordering CPU excludes file I/O. |
| Search continuation | [72 paired comparisons](research/continuation/windows.csv) on identical databases, with execution order reversed across loads. |
| Recovery and maintenance | [Log submission at process exit](wal/exit_prefixes.csv), [reconstructed checkout](engine/integration/README.md), [maintenance checks](costs/legacy.py) and [interruption records](interruptions/README.md). |
| Headline native db_bench and single-field YCSB C | [Held-out pairs](tuning/results/confirmation_pairs.csv). Use the 16-million-operation rows at **eight** threads, 1M records, 80-byte values and 256 MiB. Five matched loads per workload. The shorter windows on the same files share their request prefixes. |
| Native db_bench, Figure 5 | [Zero-based paired throughput ratios](../figures/dbbench_native.pdf), [exact values](native_results.csv) and [source checks](../figures/plot_native.py). The two 1 GiB rows use separate campaigns. |
| Original four-engine db_bench | [Adapted readrandom, code and data](dbbench/README.md). The common loader and full-value checks apply to RocksDB, RemixDB, DiscoDB and RouteLSM. Each of four sets supplies four miss fractions on the same immutable files. |
| Original four-engine single-field YCSB | [C](peers/README.md) and [B/A](peers/mixed/README.md) use the same four adapters. C checks all returned bytes. B/A track concurrent writes and report foreground and inclusive rates. The [cross-engine summary](four_engine_summary.csv) gives within-set medians and ranges across four loads. |
| Targeted read and update controls | [10% misses and single-field B](targeted/README.md). Four new seed pairs, three RouteLSM parameter choices per workload and both research systems. [Per-arm results](targeted/windows.csv) and [paired comparisons](targeted/pairs.csv). A [second test](targeted/factorial_pairs.csv) crosses block size with the filter on B. |
| Single-field B time and writer controls | [Latency bounds on 44 earlier windows](btails/README.md) and [80 new windows](writers/README.md) separate engine probes, an identical client timer, write scheduling and memtable representation. [Diagnostic figure](writers/writers.pdf). |
| Single-field C block size | [Four fresh sets](read_c/README.md) directly compare 4 and 1 KiB blocks with fixed restart spacing and the two research systems. |
| Single-field B ordered flush | [Design, registered inputs and commands](ordered/README.md), [supplemental comparison](ordered/compare.pdf), [CPU diagnostics](ordered/profile/README.md), [snapshot counterexample and repair](ordered/single/validation/README.md). |
| Copy cost on the latest-value path | [Reader patch, tests and measurements](borrow/README.md). Four fixed-file, order-reversed comparisons of two readers with CRC and full-key checks. Counter replays have shorter windows. The patch is an experiment. All other measurements use the original implementation. |
| Single-client YCSB D, E and F | [Protocols, ordered scans and verification](extended/README.md), [measurements](extended/windows.csv), [paired rates](extended/pairs.csv) and [tail distributions](extended/latency.pdf). D advances the insertion frontier. E checks all returned rows. F times both the Get and Put. These are separate from the eight-client workloads. |
| Ten-field B through repeated compactions | [Long protocol](ycsb/sustained/README.md), [throughput and drain by database](ycsb/sustained/results/windows.csv), [one-second data](ycsb/sustained/results/seconds.csv) and [time series](ycsb/sustained/results/history.pdf). Each database receives 67,108,864 transactions. |
| Native read-time budget | [Reusing the 4 GiB load images](memory/README.md), [storage counters](memory/windows.csv) and [paired rates](memory/pairs.csv). Each of the six databases has four read-time limits. Only the memory budget varies within that database. |
| Fixed-capacity source selection | [Static directory study](research/README.md). The production projection and an independently implemented four-slot directory receive the same hash material. Distinct keys and repeated versions have separate [census rows](research/census.csv), including overflow outcomes. This is a mechanism comparison only. |
| Ten-field B write buffers | [4 and 16 MiB per engine](ycsb/buffer/README.md) with a 4 MiB target file size. Three fresh sets of four databases, with counts of installed compactions. |
| Earlier small-record db_bench and YCSB C/B/A | [Independent load pairs](data/small_record_pairs.csv). Uniform hits and C have six pairs each. High misses, B and A have three. The YCSB binding reads or replaces a single field. |
| Earlier db_bench concurrency and shared-client Get | [Protocol, client and raw windows](point/README.md). The native driver reports its own throughput and read P99. The shared client checks all returned value bytes. Use seed pairs within the identified campaign for LevelDB, upstream RocksDB and RemixDB. |
| Earlier full-value DiscoDB comparison | [Three paired seeds and both request domains](data/disco_full_get.csv). This campaign uses 28 million successful-domain or 56 million expanded-domain requests per engine and seed. [Physical Bloom controls](point/disco-bloom-pairs.csv) and [exact fixtures](point/disco-fixtures.json) are available for the same author implementation. |
| Reader build sensitivity | [Three matched reader comparisons](point/reader-build-pairs.csv) hold RouteLSM SST bytes fixed, rotate three readers and use held-out request seeds. [Raw windows](point/reader-build-windows.csv) include checksums and absolute rates. |
| Resource and workload selection | [Candidate configurations](tuning/results/configurations.csv), [five-load confirmation pairs](tuning/results/confirmation_pairs.csv) and [parameter plots](tuning/results/parameter_search.pdf) cover uniform hits, 90% misses and small-record YCSB C. The [study record](tuning/results/study.json) preserves both selection decisions. [All engine windows](tuning/results/all_windows.csv) include the other tested cache capacities. The [ten-million-record control](tuning/results/large_memory_pairs.csv) repeats three load/read seeds at 1 and 4 GiB. The [thread control](tuning/results/uniform_threads_pairs.csv) uses three additional paired seeds and the same native readers at all four thread counts. |
| Ten-field YCSB-C | [Client, protocol and measurements](ycsb/README.md). Native text keys, 1,000-byte rows, one-field updates and a 2 GiB budget change together. Both read and update latency include the synchronous client call. The inclusive rate also charges final flush and compaction drain. |
| Source attribution on identical files | [Uniform-hit and high-miss effects](data/dbbench_ablation.csv) and [YCSB C effects](data/ycsb_ablation.csv). Each effect compares query-side switches on the same files with the projection resident. |
| Natural lookup positions and filter probes | [Paired diagnostic counts](data/natural_paths.csv) for Figure 1. Each workload has three loads with 2,048 paired samples per load. File position refers to the first upper file containing the complete key in canonical traversal. |
| Directory representation | [Maintenance](data/owner_maintenance.csv) and [point reads](data/owner_reads.csv). The all-position mask and first-source directory see the same evidence and files. |
| Rebuilding after partial compaction | [CPU costs and break-even estimates](data/rebuild_cpu.csv). Each estimate uses one frozen view and one request class. Blank cells indicate a nonpositive saving per query. |
| Population, value width and locality | [Working-set pairs](data/working_set.csv) report SST size, read P99 and process storage bytes per Get under a common 256 MiB limit. [All windows and load outcomes](data/working_set_trials.json) include the unpaired RocksDB read windows and the failed RouteLSM load. The [runners and source versions](locality/README.md) cover this matrix and the encoding experiment. |
| Load under the 256 MiB limit | [Single eight-million-record load](data/load_boundary.json) includes the systemd out-of-memory result for RouteLSM and the completed upstream load. A paired read rate is unavailable for this load. |
| Key encoding | [Paired streams and geometry](data/key_encoding.csv). The same numeric ID streams use three different 32-byte encodings. A separate replay of every loaded key measures candidate and route counts. |
| Original ten-million-record native db_bench | [Driver](native_large.py) and [paired results](data/large_dbbench.csv). A writer loads 32-byte keys and 256-byte values. Each engine starts with a private 1 GiB budget and reads uniformly with eight workers after a full warm-up scan. |
| March 2020 Twitter cache addresses | [Six per-window count series](data/twitter_addresses.csv) and [sample metadata and checksums](data/twitter_samples.json). GET/GETS addresses were replayed in file order after preloading every distinct read key. |
| Recovery with live retirement markers | [Six manifest cut points](data/manifest_recovery.csv). Each row also records the file view, sequence number and checked point outcomes. |

## Tail latency

The [per-window latency table](four_engine_latency.csv) reports P50, P99 and P99.9 separately for the four-engine db_bench Get and the single-field YCSB operations. The two timers have different semantics. The former interpolates between histogram boundaries for successive completions. The latter rounds each transaction latency up to the next microsecond. Its final bin counts observations strictly above 1,999 µs. Empty counts in the db_bench rows are inapplicable. The [B and A tail curves](ycsb_tail.pdf) show the median of the four per-load fractions exceeding each integer threshold from 1 to 1,999 µs. The vertical scale begins at 0.001%. These curves summarize distributions without pooling transactions across loads. Every point comes from the archived histograms. To regenerate the table and plot with Matplotlib, run `python3 -B experiments/tails.py --write` from the manuscript directory.

## Checking the reported results

From the manuscript directory, run `python3 -B experiments/verify_results.py` with Python 3.12 and the [pinned plotting environment](../requirements.txt). This command re-parses the archived db_bench and YCSB evidence, checks the published paired tables and verifies the headline statistics in main.tex. For the two-engine read confirmation, the source of truth is the full per-seed table under tuning/results. The four-engine summary uses only the original four-way readrandom and C/B/A sets. D/E/F, the two parameter tests and the fixed-file measurements have their own tables. The two tables have different operations in their timed loops. No ratio in the summary joins them.

Only the native db_bench figure contains the historical ten-million-record campaign. Both one-GiB observations are retained. Each of the three additional pairs in the thread plot supplies all four reader counts, each at 16 million operations. The old [concurrency study](point/README.md) varied the operation count. Earlier LevelDB 1.23 results refer to the original engine. This artifact contains no LevelDB implementation of source navigation.

## Reproduction

The [engine source instructions](engine/README.md) reconstruct RouteLSM from public RocksDB 8.1.1 and verify 1,291 build inputs. The [point](point/README.md), [YCSB-C](ycsb/README.md) and [locality](locality/README.md) directories identify the measured drivers, seeds, memory controls and validation steps. Place experiment databases on an ext4/NVMe volume and run timed campaigns serially on a common host. Different hardware and kernel cache behavior can substantially change absolute rates.

In the original repository layout the following commands register the large native experiment and then execute it. Supply a fresh output directory for an independent repetition. Registration checks both measured executable hashes and takes the common options from the native fixture manifest. Each run issues 3.2 million timed Gets per engine and verifies every worker's hit and byte counts.

~~~sh
python3 paper/experiments/native_large.py register --out build/route-large-replay
python3 paper/experiments/native_large.py run --out build/route-large-replay
~~~

The [recorded protocol](data/large_protocol.json) includes the measured binary and driver digests. The [six raw windows](data/large_windows.csv) contain the exact elapsed times. With binaries from `point/build_native.py`, pass their directory as `--binaries` at registration. This replay option records both local and measured executable digests. The executed load, warm-up, read and validation routines are identical for both registrations.

The [table generator](study_tables.py) verifies all rows of the additional YCSB and parameter tables against archived data. Full-size supporting charts are available for [concurrency and P99](../figures/dbbench_threads.pdf), [the short buffer experiment](../figures/ycsb_buffer.pdf), [the overlap sweeps](../figures/candidate_navigation.pdf) and [working set and locality](../figures/working_set.pdf). The paper retains the two full-width main comparisons, places both probe sweeps in one column and combines native read concurrency with fixed-file memory sensitivity.

The result figures can be regenerated from the included data with Python and Matplotlib. Run the following command in the Overleaf project directory.

~~~sh
python3 figures/plot_evaluation.py all
~~~

The Twitter replay uses clusters 017 and 052 from Juncheng Yang, Yao Yue and K. V. Rashmi. The artifact contains derived counts and source identifiers. [Trace release](https://github.com/twitter/cache-trace) · [OSDI paper](https://www.usenix.org/conference/osdi20/presentation/yang) · [CC BY 4.0 license](https://creativecommons.org/licenses/by/4.0/)

## Repeating the parameter search

Run from the storage repository root with the engine trees and static libraries described above. The parameter search uses the same local YCSB-C revision, request generator and compact-row binding as the compact C runs. Its binary accepts intermediate and larger RocksDB LRU capacities. The native drivers retain the study's key generator and per-worker response counters. With independently rebuilt native executables, supply their directory with `--native-binaries` at registration. Each registered run uses a fresh output directory.

```sh
study=paper/experiments/tuning
run=build/route-search-replay
python3 "$study/build_client.py" --out "$run/client" --engines build --ycsb /path/to/YCSB-C
c++ -std=c++17 -O2 "$study/hit_oracle.cc" -o "$run/hit_oracle"
python3 "$study/sweep.py" register --client "$run/client" --oracle "$run/hit_oracle" --out "$run/data"
python3 "$study/large_memory.py" register --out "$run/data"
for phase in screen tune
do
    python3 "$study/sweep.py" "$phase" --out "$run/data" || exit 1
    python3 "$study/analyze.py" "$phase" --out "$run/data" || exit 1
done
python3 "$study/uniform_threads.py" register --out "$run/data"
python3 "$study/sweep.py" confirm --out "$run/data"
python3 "$study/analyze.py" confirm --out "$run/data"
python3 "$study/large_memory.py" run --out "$run/data"
python3 "$study/uniform_threads.py" run --out "$run/data"
python3 "$study/report.py" --out "$run/data" --dest "$run/summary"
python3 "$study/plot.py" --data "$run/summary"
```

RocksDB is ranked by its absolute throughput within each tested resource setting. Among the tested alternatives, the common configuration maximizes the smaller of its relative gains on successful native lookups and on YCSB C. The miss-heavy domain has its own ranking. Read count, latency and ratio refer to the timed window. The memory peak is cumulative from load within its fixture. The 4-million and 16-million-operation confirmation windows share a database and request prefix.

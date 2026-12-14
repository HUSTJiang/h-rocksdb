# Does the key encoding determine which compactions dominate?

This factorial comparison keeps the native YCSB key bytes, value representation, file target and requests fixed. It varies the write-buffer size and the placement of boundaries. All six configurations at a given workload and duration start with independent loads of the same seed pairs.

## Design

* The database contains one million records. A key contains `user` and a 28-character zero-padded decimal representation of a hashed 64-bit ID. Ten fields each have 100 bytes. A read materializes all fields. A single-field update reads and replaces the row under the same striped lock in each binding.
* `u` denotes upstream RocksDB. `r` uses the RouteLSM prefix map. `s` partitions the unsigned ID domain into 16 equal intervals at the original bytewise encodings of the multiples of 2⁶⁰. The suffix gives the write-buffer size in MiB. All variants use 4 MiB file targets and zero block cache. B and A use restart intervals 16 for upstream and 4 for RouteLSM. Read-only C uses 4 for both.
* [boundaries.h](boundaries.h) constructs the split vector before loading. [splits.patch](splits.patch) applies the same persisted map to key lookup, compaction and interval clipping. [config.cc](config.cc) checks the map and reopen behavior. The [repository API](../../engine/integration/README.md) additionally validates the comparator, inputs and serialized representation. Existing databases retain their original boundaries.
* Each fresh 2 GiB cgroup covers loading, the timed process and verification after reopening. Swap is off. Eight clients run after 524,288 warm reads. Foreground time ends when the last client finishes. Inclusive time also includes the final flush and a wait for the engine to drain. CPU time for a standalone projection rebuild belongs to a different experiment.
* Short C, B and A windows contain 16,777,216, 8,388,608 and 4,194,304 transactions. Check [windows.csv](windows.csv) for absolute rates and [pairs.csv](pairs.csv) for within-seed ratios. C has only the 16 MiB treatment. The two update workloads each have the complete two-by-three matrix. No pairing crosses window lengths.
* [report_routes.py](report_routes.py) verifies the registered build and schedule, request digests, counts, histograms, database validation and all 16 route counts. The prefix layout populates route 7 only. The domain layout has 62,312–62,652 records per route. The variable `sink_jobs` counts completed bottom compactions. It does not measure how many ran concurrently.

## Reading the result

For short B with 16 MiB buffers the paired foreground rate of the split layout is 1.865 times the prefix rate. Charging drain gives 1.688 times the prefix rate and 0.943 times RocksDB. The split layout wins one of four through-drain comparisons against RocksDB at that size. With 64 MiB the latter median is 1.035, with two wins. For short A with 16 MiB, splitting changes the median read P99 from 743 to 25 microseconds and the drain from 28.53 to 2.55 seconds. The same layout change on read-only C gives a ratio of 1.046 with a range of 0.953–1.102. This separates benefits under updates from changes to read-only search.

## Reproduction

Check the distributed archives without access to a database from the manuscript project root.

~~~bash
python3 -B experiments/ycsb/routes/report_routes.py
python3 -B figures/plot_partitions.py --check
~~~

For a fresh run use the [ten-field generator](../README.md), the upstream archive and the single-construction RouteLSM archive from the [flush validation](../../ordered/single/validation/README.md). Set `root` to the build directory prepared there, `client` to the YCSB-C checkout and `out` to a new working directory on ext4. The runner needs the Linux user systemd manager. Choose a shared lock path for all experiments on that host.

~~~bash
p=experiments/ycsb/routes
mkdir -p "$out"
python3 -B "$p/build_routes.py" --root "$root" --base "$root/route-ordered/single-validation/checked/fixed/hash_once/librocksdb.a" --ycsb "$client" --out "$out/bin"
python3 -B "$p/run_routes.py" register --bin "$out/bin" --out "$out/short"
python3 -B "$p/run_routes.py" run --out "$out/short" --lock "$out/measure.lock"
python3 -B "$p/report_routes.py" --rebuilt --raw "$out/short" --dest "$out/short-report"
~~~

Use `--progress` for incomplete runs. The distributed [interruption records](../../interruptions) preserve discarded attempts. Only complete loads enter a report.

# ArceKV and the leveled policy of the same build

We use the authors' [on-disk dev revision](https://github.com/NTU-Siqiang-Group/ArceKV/tree/39086d62bd24d595d3e5ea11a9c12edc54c829b7). The [PVLDB paper](https://www.vldb.org/pvldb/vol19/p958-liu.pdf) studies workload-driven compaction, including dynamic workloads. Our comparison asks how a policy supplied with the target mix performs on a bulk load followed by one request mix. It does not measure controller adaptation to an unknown sequence of workloads.

## What differs

* `level` selects standard leveled compaction in the same RocksDB 11.2.0 tree. `arce` selects the authors' dynamic controller. The two policies share a binary, adapter, compiler flags, background job limit of one, hash memtable and block settings. The distinction between these modes is independent of the upstream RocksDB 8.1.1 comparison. The charts label this control RocksDB 11.
* We declare the intended post-load workload to the controller before the first insert. The physical load still issues only inserts. We refresh the parameters from run metadata just before the final load flush and supply the same mix again on reopen. C and Get runs use a window of 37,449 reads. The ratio-based setter otherwise assigns an all-zero vector when updates have zero weight. The API for count-based inputs preserves the read-only mix. The controller's point-read input includes misses. A listener counts completed jobs. We check the authors' picker messages in the engine logs for each Arce database, along with final run counts and controller parameters. A decision may leave the layout unchanged.
* Clients still issue one operation per request. Both policies use 1 KiB blocks, restart interval four, a 4 MiB write buffer, 32,768 hash buckets and a whole-key memtable filter using 2% of that buffer. Compression and data-block caching are off. The table Bloom filter uses ten bits/key. WAL submission is automatic with sync disabled. The filesystem, key bytes, values, request generator and 256 MiB cap are shared across the six profiles. All use eight workers. The other four profiles use the [previously measured binaries](../matched) without rebuilding.
* A private shared library exposes only the seven functions of [the common adapter](../point/adapter.h). The C++ symbols from the new tree remain local. This lets the original 8.1.1 benchmark loop and the same YCSB client objects call another RocksDB version. We check hashes of all client objects and every reused executable. The policy pair controls for the newer code base. Cross-engine results also reflect different scheduling policies, background parallelism and compiler versions.

## Why a source guard is required

The unmodified dev tree loaded 300,000 rows and completed the hit-only stream. It then terminated on the 10% miss stream. The log and the failing frame are in [unmodified.json.gz](preflight/unmodified.json.gz). When no file survives key-range and Bloom checks, [MergeIteratorBuilder::Finish](https://github.com/NTU-Siqiang-Group/ArceKV/blob/39086d62bd24d595d3e5ea11a9c12edc54c829b7/table/merging_iterator.cc#L1741) can return a null pointer. The [original lookup](https://github.com/NTU-Siqiang-Group/ArceKV/blob/39086d62bd24d595d3e5ea11a9c12edc54c829b7/db/version_set.cc#L3004) seeks it unconditionally.

[empty.patch](empty.patch) guards seek, iteration and iterator-status access. The existing finalization logic still handles an absent key, merges and returned status. The guard changes neither file selection nor compaction. [build_arce.py](build_arce.py) compiles a separate copy of that translation unit using the same CMake command and links it before the original archive. The checkout and static library remain unchanged. Both 11.2 policies use this build. The comparison uses point Gets and Puts only. It makes no claim about the behavior of Arce range deletions.

The [same-file replay](preflight/same_files.log) checked all loaded records, then completed 262,144 requests with 236,063 hits. Its CPU mask differed from the timed experiments. Its rates are excluded. [Eight fresh pilot databases](preflight/patched.json.gz) then exercised both policies under the normal resource limits. The checks compare the eight worker counts and returned bytes against the identical miss stream. None of these pilots is part of a reported median.

## Why the forecast starts at creation

The [authors' interface](https://github.com/NTU-Siqiang-Group/ArceKV/blob/39086d62bd24d595d3e5ea11a9c12edc54c829b7/README.md#enable-arce-dynamic-compaction) separates the declared mix from the request stream. We initially declared a pure update window during loading. This worked at 300,000 keys. At one million keys the dynamic controller stopped writes at 17 runs. The last flush made 18, and the [action chosen](preflight/load_only.json.gz) still had no compaction. The [reward calculation](https://github.com/NTU-Siqiang-Group/ArceKV/blob/39086d62bd24d595d3e5ea11a9c12edc54c829b7/include/rocksdb/arce_dynamic_compaction.h) assigns no read benefit to any action under an all-update forecast. The [write-stop threshold](https://github.com/NTU-Siqiang-Group/ArceKV/blob/39086d62bd24d595d3e5ea11a9c12edc54c829b7/db/column_family.cc#L1049) still applies. We ended the stalled process after 225 seconds without another logged flush. Both that incomplete database and the one completed upstream database were set aside.

The [earlier registration](preflight/load_only.py.txt) and [binding](preflight/load_only.cc.txt) are preserved. We changed only the timing of the forecast in the binding. This gives Arce advance knowledge of the workload. No engine parameter or table rule was adjusted per seed. We ran [another eight pilot databases](preflight/target.json.gz) with a full million records before starting all six profiles from scratch on new seed pairs.

## Schedule and checks

Six independent load/request pairs per workload follow a six-treatment Williams design. Each profile occupies each execution position once, and each ordered pair occurs once at adjacent positions. The four miss fractions within a given load reuse and check the same files. C, B and A have separate loads. The [driver](run_arce.py) registers 144 databases yielding 252 windows. The [report](report_arce.py) replays the commands, traces, histograms and controller checks. In the decision table, `db_actions` is the count for the whole database, repeated on each open row. Count it once per tag.

~~~bash
python3 -B experiments/arce/preflight/check.py
python3 -B experiments/arce/report_arce.py
python3 -B figures/plot_arce.py --check
~~~

For a fresh measurement, first prepare the [matched binaries](../matched) and their client objects. From the workspace containing the build directories, set `ex` to this package's experiments directory. The example uses CMake with Unix Makefiles, GCC 13.3, OpenMP, gflags, ext4 and a systemd user manager. Use fresh output directories.

~~~bash
project=build/route-baselines/arce-39086d62
git clone --branch dev --single-branch https://github.com/NTU-Siqiang-Group/ArceKV.git "$project/src"
git -C "$project/src" checkout --detach 39086d62bd24d595d3e5ea11a9c12edc54c829b7
python3 -B "$ex/arce/build_arce.py" --compile
out=build/route-triptych/my-arce
python3 -B "$ex/arce/run_arce.py" register --out "$out"
python3 -B "$ex/interruptions/resume.py" arce --out "$out" --rebuilt
python3 -B "$ex/arce/report_arce.py" --rebuilt --dest "$out-report"
~~~

The default runner checks the recorded library identities when it audits a registered study. For a separately rebuilt experiment pass the rebuilt flag through the shared runner as described in [the replication guide](../README.md). Pilot and abandoned runs remain outside the result matrix.

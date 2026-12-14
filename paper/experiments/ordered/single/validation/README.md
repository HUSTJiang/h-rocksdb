# Range visibility during an epoch flush

[The archive](results.json.gz) contains the program output, error stream, exit status, archive and object digests, compiler flags and benchmark build manifest. These are deterministic correctness checks with one foreground client. The performance experiment used the original libraries.

## Counterexample

A point already resides in an SST. A subsequent half-open range deletion covers it and a snapshot is taken before the next flush. In the frozen engine, a Get or batched MultiGet at that snapshot can return the old point. The same read at the latest sequence succeeds in hiding the point. Once the range deletion is flushed, the snapshot lookup also hides it.

The historical lookup in EpochEngine::GetFromOrderedSources obtains a covering sequence number from the mutable and immutable memtables. It then initializes the covering sequence for the SST search to zero. The [patch for f31cb6c](snapshot.patch) carries the visible memtable sequence into the persisted tombstone check. It leaves the snapshot and point-sequence comparisons in place.

All four original archives and their unchanged engine rebuilds reproduced the same error in the epoch index. Each affected database produced 256 stale Get results and 256 stale keys in batched MultiGet. Those counts include repeated reads of the same keys at two stages. All tests passed after the isolated fix. The two changes under performance study had no effect on which keys failed in this test.

| State of the unflushed range deletions | Wrong keys per API in each affected database |
|---|---:|
| Range-only mutable memtable, snapshot 2 | 65 |
| Range-only immutable memtable, snapshot 2 | 65 |
| Mixed mutable memtable, snapshot 3 | 63 |
| Mixed immutable memtable, snapshot 3 | 63 |

## Coverage

[The fixture](ranges.cc) checks four combinations of hash iteration (the existing representation or sorted pointers after freezing) and epoch iterator construction (with or without the redundant initial materialization). Each uses the original benchmark archive, a rebuild replacing only the unmodified epoch engine object, and a rebuild replacing that object with its patched counterpart. The two rebuilds use identical flags. The archived historical object differs from the clean rebuild. Keeping both controls isolates the source change.

Each of the twelve binaries runs three fresh databases.

* The benchmark adapter opens a native skip-list default column family and a managed hash index. It checks the index table format, whole-key filter, 1 KiB blocks, restart interval four and serialized memtable writes.
* With epochs disabled, both default and index use native hash memtables.
* With epochs enabled and only the default hash column family present, the epoch engine stays absent. The fixture checks the selected engine and memtable factories on every open.

Each column family receives 32-byte binary keys, 80-byte values, 64 overwrites of one existing key, two point deletes and nine range deletes. The schedule covers adjacent and overlapping intervals, both ends of the keyspace, full deletion and reinsertion. A background pause and asynchronous flush hold the frozen state for inspection. The test checks one pending immutable memtable and an empty active table before proceeding. Each database has five snapshots and two normal reopens. A snapshot iterator remains pinned across a mixed flush.

For each binary, the three databases together exercise 53,970 Get calls (37,265 at explicit snapshots), 53,970 keys in 210 MultiGet calls, 430 total-order walks with 83,280 visited rows and 16,340 Seek or SeekForPrev operations. A map oracle checks the exact key, value, order, status and deletion boundaries. Mismatches from point reads are recorded before returning exit code 3, so later states including post-flush snapshots and clean reopens are checked too. A separate [Python oracle](verify.py) reconstructs the visible revisions, byte digest and every expected failure. The checks do not cover crash recovery, concurrent writers, or exhaustive scheduling.

## Replay

Run from the repository root with Python 3.11 or later. An offline success means that all eight original or unmodified counterexamples were reproduced exactly in the captured logs, and that the other 28 histories passed.

~~~sh
suite=paper/experiments/ordered/single/validation
python3 -B "$suite/verify.py"
~~~

A live replay needs the frozen worktree, generated adapter and adjusted headers, four libraries from [build_single.py](../build_single.py), a fresh output directory, CPUs 16–19 and the common experiment lock. The runner verifies library members, rebuilds only the epoch object for both controlled comparisons, and holds the lock across the functional tests. The optional registration argument checks the complete benchmark manifest.

~~~sh
suite=paper/experiments/ordered/single/validation
out=build/route-ordered/single-validation/replay
taskset -c 16-19 python3 -B "$suite/run.py" --out "$out"
python3 -B "$suite/verify.py" --archive "$out/results.json.gz" \
  --registration build/route-ordered/single/registration.json
~~~

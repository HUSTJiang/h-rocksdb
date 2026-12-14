# Visibility regression for compact B memtable configurations

This non-timed test covers the RouteLSM index column family with the [registered memory-table arms](../buckets.py). It compiles [check.cc](check.cc) against the exact generated adapter and frozen static library. Each arm uses a fresh database with 1 KiB data blocks, restart interval four, whole-key memtable Bloom filtering at a ratio of 0.02, 4 MiB write buffers and asynchronous WAL. The open routine checks the actual policy. The harness checks that WAL and read checksums remain enabled.

| Arm | Representation | Concurrent memtable writes | Prefix transform |
|---|---|---|---|
| base | SkipList | enabled | none |
| serial | SkipList | disabled | none |
| identity | SkipList | disabled | identity |
| hash | HashLinkList | disabled | identity |

## Workload and checks

* Insert 512 deterministic 32-byte binary keys with 80-byte values. Hold a snapshot. Overwrite key 7 consecutively 64 times, reading the latest and original values after each Put. This exercises a hot key beyond the configured 32-entry threshold in the hash arm.
* Delete every third key, key 7 and one never-inserted key. Take a second snapshot with key 7 absent. While both snapshots are live, check the current view and both historical views before and after each flush. Repeat over four deterministic update/delete rounds, each restoring key 7. Retain the first snapshot through all five flushes.
* Release the snapshots and reopen. Change another subset, delete key 7 and perform a clean close and reopen without an explicit flush. Restore the deleted key, flush and reopen once more. Verify all live rows and absences at each checkpoint. None of the snapshots crosses a close.
* Each full view includes 520 point probes and one forward scan with total_order_seek enabled. The oracle is an ordered map of expected keys and all 80 value bytes. A missing key requires a genuine NotFound result. Each scan must return the exact sequence without extra rows or an iterator error.

[Captured output](validation.json) includes the policy readbacks and artifact hashes. Per arm the expected totals are 2,348 puts, 583 point deletes, 17,808 Gets including 10,464 snapshot Gets, 34 scans covering 14,197 rows, six flush-and-drain calls and three reopens after the initial open. These are single-client regression checks. They do not establish crash durability, data-race freedom or coverage of every version-retirement path.

## Replay

From the manuscript directory, the offline check uses Python 3.11 or newer. It recomputes the operation and scan counts independently, checks source identities and readbacks and, when available, compares the adapter and engine hashes to the companion memory experiment.

~~~sh
python3 -B experiments/writers/validation/validate.py
~~~

To rerun the engine test, first generate the memory experiment with the [writer harness](../buckets.py) using its register command. Set the following paths to the engine build root and the registered memory experiment. The memory directory must still contain registration.json and bin/adapter.cc. Select an unused output directory. The runner builds the checker, then obtains the common timing lock separately for each arm and leaves its observations in the output directory. Set the CPU list to available physical cores on a different host.

~~~sh
python3 -B experiments/writers/validation/validate.py \
  --root /path/to/build --memory /path/to/build/route-write-b/memory \
  --out /path/to/build/validation-replay --cpus 16-19 \
  --lock /path/to/build/route-measure-dec12.lock
~~~

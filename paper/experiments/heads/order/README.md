# What an ordered iterator costs

This experiment holds the input to the memtable fixed. It measures thread CPU for constructing a frozen iterator and walking it once. It excludes building the SSTables, writing them, the WAL, compaction, scheduling and read traffic. Allocation and insertion, destruction and the arena counter are reported separately. The arena counter excludes temporary vectors allocated on the heap.

## Inputs and reference

[The harness](replay.cc) produces 49,152 encoded records per stream. With a one-million-key domain, each of the eight original YCSB B generators contributes its first 6,144 updates in round-robin order. The 32-byte keys and 80-byte values use the compact client. A second input replaces the leading eight bytes by `common::` while retaining the same number of distinct user keys. A third stream shuffles 49,152 unique IDs. These inputs model a frozen buffer. They do not replay the concurrent insertion order observed in a particular database.

Each arm sees identical input bytes, a fresh arena and 65,536 buckets. We rotate the order three times for each of six seeds. The unit of comparison is the median per seed, so there are six paired observations per workload. The 162 table builds are technical repetitions over 18 inputs. [Evidence](evidence.json) contains all individual timings, input hashes, digests of expected ordered rows and the compilation manifest. The executable checks every byte against reference order in both directions outside the timed walk. A separate run tests 163,840 rows and 327,680 seeks with embedded zeroes, short keys, long shared prefixes, point tombstones and out-of-order inserts.

## Three ways to emit the same versions

* **Hash** uses RocksDB's hash-linked list and constructs one temporary skip list for all entries.
* **Heads** keeps a chain of internal versions per distinct key. It sorts the distinct heads by their leading eight bytes and the engine comparator, then materializes pointers to all versions in order.
* **Split** changes only the ordering function. [split_order.h](split_order.h) partitions at the highest varying bits, using the second eight bytes if the first word is constant. Sorting within each bin resolves the remaining differences. Even a complete prefix tie falls back to internal order. No revisions are discarded.

| Input | Distinct keys | Hash (ms) | Heads (ms) | Split (ms) | Split / Heads, median [min, max] |
| --- | ---: | ---: | ---: | ---: | ---: |
| Shuffled unique keys | 49,152 | 28.153 | 5.406 | 3.970 | 0.722 [0.696, 0.772] |
| Updates from B | 20,911 | 14.190 | 3.320 | 2.728 | 0.817 [0.726, 0.831] |
| Same updates with a common prefix | 20,911 | 14.024 | 8.827 | 2.903 | 0.332 [0.312, 0.363] |

The full-sort version spends more time breaking ties on the common prefix. Using the next word restores much of the benefit. [Per-seed times](seeds.csv) and [paired ratios](pairs.csv) include insertion, the ordered walk and destruction. The [database study](../confirm) tests a separately compiled implementation in actual flushes. Differences in the CPU of an isolated iterator cannot determine how a client waiting for a Put experiences the change.

## Check and replay

From the manuscript root, use the first command to verify the archive. For new timings run the remaining commands from the workspace with the [frozen engine](../../engine), its restart-interval library and the [same client objects](../../peers). Set `ex` to the extracted experiments directory.

~~~bash
python3 -B experiments/heads/order/report.py
work=build/route-triptych/my-order
python3 -B "$ex/heads/order/build.py" build --work "$work"
taskset -c 2 python3 -B "$ex/heads/order/build.py" measure --work "$work"
python3 -B "$ex/heads/order/report.py" --raw "$work" --dest "$work-report" --rebuilt
python3 -B "$ex/heads/order/report.py" --dest "$work-report" --rebuilt
~~~

# From a mutable hash table to ordered SSTables

The hash representation is an optional memtable factory. The projection also works with skip lists. A faster in-memory sort can have a small effect on an end-to-end update workload when file construction, background work or log submission dominates. The measurements below time those operations separately.

## How to follow a key

A bucket points at the newest revision of each distinct user key through a chain of collisions. An insertion compares complete user keys. Once they agree it orders revisions by the sequence component used by the memtable comparator. Replacing a head publishes a new pointer while preserving the links already held by readers. An out-of-order insertion can instead extend the middle of a revision chain.

After the memtable becomes read-only, the iterator collects one head per key. For large arrays it partitions on the varying high bits of the leading eight key bytes and sorts within each partition. If all leading words agree, it uses the following word. Ties, including short and zero-padded keys, go to the internal comparator. The forward flush emits the newest version followed by older revisions for that key. It prefetches the head eight keys ahead at key transitions.

A seek or reverse step creates a revision array and preserves the exact current position. A mutable iterator creates this array at construction. The implementation assumes bytewise keys, serial ordered insertion and immutable value bytes. The factory checks these options and the bucket array size. See the [integration tests](../engine/integration/README.md) for the checkout version.

## Which comparison to use

| Question | Paired data | Unit and scope |
| --- | --- | --- |
| Is the iterator built twice? | [Call counts](../ordered/profile/cpu.csv) and [independent timing](../ordered/single/pairs.csv) | The partitioned flush used to construct an iterator it never consumed. Each revised job builds a single iterator. |
| Can we sort one item per user key? | [Head sorting](order/README.md) and [whole-engine windows](windows.csv) | The first experiment isolates construction, point reads and ordering. The second includes buffer turnover, compaction and the WAL. |
| Does embedding the bucket link help? | [In-memory trials](links/seeds.csv) | The reference keeps a separate bucket node. |
| Can an ordered walk avoid a second array? | [Walk trials](stream/seeds.csv) and [full flush trials](stream/flush/flushes.csv) | The three arms use a revision array, walk the frozen chains directly, or additionally prefetch eight heads ahead. |

Each walk study rotates three methods across three positions within each of six seeds. A seed contributes one median. Each trial performs 49,152 inserts and 262,144 point lookups. The three inputs are unique keys, an update stream drawn from B, and the same updates under a shared eight-byte prefix.

The [flush test](stream/flush/flush.cc) loads a fresh 16 MiB memtable and retains a snapshot halfway through the inserts. The 72 timed calls cover two engines, two input distributions, three variants and six seeds. Twelve pilot calls are separate. Each timed call builds exactly one iterator. Revisions are checked at the snapshot and latest sequence after flush, then at the latest sequence again after reopen. There are 6,346,248 checked results in the measured runs.

For the update stream, directly following chains and prefetching saves a 384 KiB revision array (49,152 pointers of eight bytes). It still needs the head array, bucket storage and allocator bookkeeping. The measured ordering CPU ratio to the materialized array is 0.703. The blocking RouteLSM flush takes 0.860 [0.579, 1.622] of the reference elapsed time. The full-call range includes slowdowns.

## Checking the evidence

Run the following in the manuscript directory. No database is opened by these reports.

~~~sh
python3 -B experiments/heads/links/report.py
python3 -B experiments/heads/stream/report_stream.py
python3 -B experiments/heads/stream/flush/report_flush.py
python3 -B experiments/iteration_text.py
python3 -B figures/plot_iteration.py --check
~~~

The [linked-head builder](links/build.py) and [walk builder](stream/measure.py) use `build`, `test`, then `measure`. The [full-flush harness](stream/flush/run.py) uses `build`, `pilot`, then `measure`. Run each sequence against a new work directory. The [reporter](stream/flush/report_flush.py) accepts `--raw` and `--dest` for exporting a separate archive. A local rebuild may also require `--rebuilt` for executable provenance.

The [follow-up trials](stream/bins/README.md) repeat the comparison with independent ordering and full-flush measurements.

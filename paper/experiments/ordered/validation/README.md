# Visibility and iterator regression for ordered hash flushes

[Captured checks](results.json) cover the two static libraries used for compact B. Both use `NewHashLinkListRepFactory` with the identity transform. The [patch](../ordered.patch) selects a vector of sorted entry pointers for full-order iterators created after `MarkReadOnly()`. The checks run outside benchmark timing.

## What the two programs test

[iterate.cc](iterate.cc) directly creates six fixtures under both bytewise and reverse bytewise comparators. The fixtures cover an empty table, a singleton, binary and variable-length keys including an empty user key, eight buckets populated with 0/1/2/12/31/32/33/66 records, 97 versions of a single key including tombstones, and a 32,768-bucket sparse table. With a conversion threshold of 32, inserting the 33rd record promotes that bucket from a linked list to a skip list.

The reference orders unencoded user keys and then descending sequence numbers. For equal user keys and sequences, the memtable comparator ignores the type byte. Such ties are tested as lookup targets. Inserted user/sequence pairs are unique. Linear searches determine expected positions. Each valid position must reference the original allocation and match all encoded key and value bytes.

For each table the test opens heap and arena iterators before and after freezing, walks in both directions, crosses boundaries, seeks again and changes direction. Seek and SeekForPrev each receive three forms of a target, using just an internal key, an internal key plus a pre-encoded key, or a pre-encoded key and an empty slice. Another iterator retains its position while the others move. A mutable iterator also survives the freeze and seeks again.

Per archive, 12 tables contain 3,560 records. The harness opens 72 iterators, executes 96 full walks, issues 128,592 calls each to Seek and SeekForPrev and checks 798,380 positions. A delegating comparator counts calls during reverse walks after SeekToLast. Only the frozen iterator in the patched library records zero comparisons. Positive counts can vary with skip-list heights. This is a path check, independent of elapsed time.

[check.cc](../../writers/validation/check.cc) exercises a fresh RouteLSM index database per archive. It uses the [writer regression](../../writers/validation/README.md) with the generated hash adapter, 1 KiB blocks, whole-key memtable Bloom, serialized memtable writes, asynchronous WAL and checksum verification. Both archives pass 2,348 puts, 583 point deletes, 17,808 Gets including 10,464 snapshot Gets, and 34 total-order scans of 14,197 live rows. Two snapshots span five flushes, including a snapshot taken after a hot key was deleted. There are six flush-and-drain calls overall and three clean reopens. These deterministic single-client checks leave concurrent schedules, crash durability and exhaustive memory safety untested.

## Replay

From the manuscript directory, verify the saved report with Python 3.11 or newer. This checks bundled input hashes, exit statuses, iterator coverage, comparison counts, database policy readbacks and the original hash regression output. Pass `--registration` with an ordered B registration file to also check the two archive hashes, adapter and patch against that experiment.

~~~sh
python3 -B experiments/ordered/validation/verify.py
~~~

For a live replay, first prepare the writer experiment and [build both archives](../build_ordered.py) as in the ordered experiment. Keep the build manifest, frozen worktree, generated headers, memory registration and adapter in the build tree. Use a fresh output directory. The runner checks archive identities, compiles both programs, acquires the common lock for the four single-process checks and saves a separate results.json. Adjust the CPU list to match the host.

~~~sh
root=/path/to/build
python3 -B experiments/ordered/validation/verify.py \
  --root "$root" --memory "$root/route-write-b/memory" \
  --bin "$root/route-ordered/bin" --registration "$root/route-ordered/b/registration.json" \
  --out "$root/route-ordered/validation/replay" --cpus 16-19 \
  --lock "$root/route-measure-dec12.lock"
~~~

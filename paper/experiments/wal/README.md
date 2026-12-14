# Update completion and read visibility

The tests on page 21 of the extended draft’s supplement answer three different questions. A client may receive a successful Put before log bytes leave the process. A subsequent Get should still see the completed update. Draining before reporting throughput charges work outside the foreground loop. Each question has a separate measurement below.

## What survived a process exit?

[The prefix table](exit_prefixes.csv) has 70 histories. Each starts from an empty database with one thread inserting distinct keys. The process exits without closing the engine after 1, 509, 513, 2,049, 16,387, 65,537 or 130,001 successful Puts. A fresh process checks every key and value. The recovered records form a prefix at all seven cuts.

* The [RocksDB and RouteLSM checks](reopen.py) cover automatic submission, automatic submission through a mapped WAL, and manual submission. The automatic cases recovered all completed writes. Manual submission left a missing suffix at every cut.
* The [RemixDB and DiscoDB checks](peers_exit.py) use the authors' shared [source tree](https://github.com/SheldonZhong/disco) at revision `a2c6e0fa6c1c2ab12c590a5dceef98265d3006b6`. Each unmodified default API lost a suffix at all seven cuts. A separate client called `remixdb_sync` once just before exit and recovered every record.
* The [recovery regression](recovery/repair.py) separates an earlier RouteLSM replay issue from these policies. Several recovery flushes could replace metadata for preceding spills. The corrected path retains every spill's edit in the same manifest batch. Use the measured binary identities for historical results.

These process terminations keep the OS and storage device running. They cannot establish power-loss durability.

## What did a reader see after a completed update?

The [per-update wrapper](sync/commit.cc) sets `WriteOptions::sync` in the RocksDB variants. In the two research modes it calls `remixdb_sync` after a successful Put while the writer still owns the key's stripe. The mixed client [tracks a version and a busy bit per key](../peers/mixed/client.cc). It checks all 80 bytes against the most recently completed write if the oracle is unchanged and idle across the Get. The overlap case still checks length and form. Each complete run also checks the entire database after reopen.

The first synchronized DiscoDB pilot stopped on a value mismatch. The [instrumented retry](sync/loglimit/build_limit.py) leaves the assertion enabled and prints diagnostic fields on failure. One DiscoDB Get and two RemixDB Gets failed. All three read a uniform 80-byte value equal to the initial load. The immediate retry returned the same first byte. Each oracle remained stable from before the first Get to after the retry. Both processes stopped before they could contribute timing observations.

| Engine | Key ID | Completed version | Expected byte | Initial and observed byte | Writer, offset | Reader, offset |
| --- | ---: | ---: | ---: | ---: | --- | --- |
| DiscoDB | 758010 | 1 | 34 | 76 | 2, 8058 | 3, 7802 |
| RemixDB | 736392 | 3 | 122 | 64 | 5, 6019 | 4, 7504 |
| RemixDB | 63704 | 1 | 87 | 121 | 3, 3696 | 3, 7411 |

The [generator replay](sync/loglimit/replay.cc) regenerates the initial load and the complete streams for eight workers without opening an engine. [Its checker](sync/loglimit/failure_replay.py) matches load and per-worker digests to completed controls. Offsets are zero-based within each worker. They cannot order events across workers. The last row has both operations in the same worker. The oracle and the exact matching request streams provide independent checks on the reported bytes.

### Why the comparison uses a different log limit

Both affected pilots use 4 MiB memtables, an 8 MiB WAL limit and an explicit synchronization after every update. The final compaction event in each diagnostic trace deferred its only partition. The [compaction selection](https://github.com/SheldonZhong/disco/blob/a2c6e0fa6c1c2ab12c590a5dceef98265d3006b6/msstz.c#L974-L985) skips harvesting when every partition is deferred. The [reinsertion loop](https://github.com/SheldonZhong/disco/blob/a2c6e0fa6c1c2ab12c590a5dceef98265d3006b6/xdb.c#L426-L440) relies on a per-partition flag. This is a hypothesis about the observed build and trace. The tests below vary configuration without patching the engine source.

* Keep the 8 MiB limit. The [compaction control](sync/loglimit/accept.py) changes one setting, `msstz_cfg_default.pages_accept = 0`, to accept nonempty partitions. Both clients completed the same 262,144 requests, including 13,165 synchronized updates and all read and final-value checks.
* Keep normal merging. The [log-size control](sync/loglimit/screen.py) increases the limit to 64 MiB and runs a longer window of 2,097,152 requests. Both research clients passed. Window length changes here, so the first control is the closer comparison.

### Does a single worker reproduce the behavior?

The [single-worker client](sync/loglimit/visibility.cc) creates a fresh database of 262,144 distinct 32-byte keys with 80-byte values, drains, closes, reopens and verifies the initial contents. It synchronizes each of 2,304 updates to 1,536 keys with a 4 MiB memtable. Each read checks all 80 bytes. The client reads the updated keys once before drain and again after draining and reopening the database. Each row below gives the number of correct latest values out of 1,536. Each mode uses one separate database per engine. There are no rates in this experiment.

| WAL and policy | DiscoDB live | DiscoDB reopened | RemixDB live | RemixDB reopened |
| --- | ---: | ---: | ---: | ---: |
| 8 MiB, synchronize each update | 257 | 257 | 257 | 257 |
| 8 MiB, synchronize each update and accept every nonempty merge | 1,536 | 1,536 | 1,536 | 1,536 |
| 64 MiB, synchronize each update | 1,536 | 1,536 | 1,536 | 1,536 |
| 8 MiB, synchronize after the last update | 1,536 | 1,536 | 1,536 | 1,536 |

The 1,279 discrepancies in each affected read pass were the exact initial 80-byte values. The [eight raw histories](sync/loglimit/visibility.json.gz) show a fully deferred merge when the log reached 8,388,608 bytes with 196,608 bytes in the memtable. The three controls all passed. This experiment uses the same shared library and the same opening settings as the diagnostic pilots. The results concern this revision, API and configuration. The test has no concurrent clients and provides no measurement of failure prevalence in applications.

### Four-engine timing

A separate [32-run comparison](sync/loglimit/windows.csv) uses four additional paired loads and 2,097,152 YCSB B transactions. The clients alternate normal completion and synchronization after each update. The two research engines use a common 64 MiB WAL limit in both timed modes. The four engines have the same 256 MiB total memory budget, 4 MiB write buffers and eight workers. Foreground and through-drain rates are reported separately. The experiment measures the cost of the chosen APIs, including any internal batching. It does not require each completed Put to correspond to a separate physical flush.

## Offline checks

Run the following from the directory containing `main.tex`.

~~~sh
python3 -B experiments/wal/reopen.py
python3 -B experiments/wal/peers_exit.py
python3 -B experiments/wal/sync/build_sync.py check
python3 -B experiments/wal/sync/loglimit/build_limit.py audit
python3 -B experiments/wal/sync/loglimit/screen.py
python3 -B experiments/wal/sync/loglimit/accept.py
python3 -B experiments/wal/sync/loglimit/failure_replay.py
python3 -B experiments/wal/sync/loglimit/visibility.py
python3 -B experiments/wal/sync/loglimit/report_limit.py
python3 -B experiments/durability_text.py
~~~

The [original comparison](windows.csv) covers asynchronous WAL policies. The [per-update runs](sync/loglimit/pairs.csv) use new seeds. The [pilot archive](sync/loglimit/screen.json.gz), [compaction control](sync/loglimit/accept.json.gz) and [reconstructed requests](sync/loglimit/traces.json.gz) remain outside both rate tables.

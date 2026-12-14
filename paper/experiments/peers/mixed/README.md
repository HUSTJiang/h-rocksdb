# Four-engine compact YCSB B and A

These two workloads form a separate experiment from [C](../README.md).
Their loader, adapters, engine settings, generator object and resource limits
are identical to C. They use a new timed binding and four new seed pairs.
The per-key synchronization and additional verification here affect the
throughput of mixed transactions. The earlier [two-engine compact study](../../ycsb/README.md)
used different readers, operation counts and checks.

## Workloads and clocks

Each engine and workload starts from a separate, freshly loaded database of
one million 32-byte binary keys and single 80-byte fields. A and B share
load and request seeds within each set. Each engine runs in every order
position once per workload. B and A alternate the first workload in each set.
An eight-worker read-only prewarm of 1,048,576 requests precedes measurement
in the same process. Eight new workers then issue the native YCSB-C
transactions with scrambled Zipfian keys. Workload B runs 8,388,608
transactions with a target 95% read share. A runs 4,194,304 at 50% reads.
An update replaces all 80 bytes in one Put. No read–modify–write is needed
when the row has only one field.

The foreground clock starts after worker initialization and ends when all
workers have joined. The second clock starts at the same instant and also
includes the final flush and wait for background work. The four adapters
use the same drain functions they use at load time. For the two author
engines the adapter joins their background thread, compacts any residual
memtable and restarts the thread. Neither time includes the subsequent
close, reopen and full verification. All four engines use WAL with asynchronous
writes. The foreground and drained clocks do not measure crash durability.

## Checking the mixed streams

The native generator fills the 80 bytes with one random printable character.
Each worker hashes operation type, logical key ID and the update character.
The reporter requires identical per-worker input digests and operation counts
across engines. A 32,768-stripe lock serializes only writers sharing a stripe.
For each logical ID the client tracks the expected character, a writer flag
and a monotonically increasing version in one atomic word.

Every read returns and materializes all 80 bytes. When the version is stable
and no writer is active, the client compares every byte with the expected
character. Reads that overlap a write to that same ID can see a different
version. They must still return a complete field of 80 identical printable
bytes. The `overlap_reads` column reports how often the latter check applied.
After draining, the client closes and reopens the database, then compares
all one million fields to their expected final bytes. Different schedules can
legitimately order concurrent updates differently. Each arm is checked against
its own completion order.

## Superseded run and lock handling

The [diagnostic archive](diagnostics.json) retains the first four completed
B arms and one interrupted RemixDB A run. In that attempt a worker could
block on a contested client lock while retaining an engine reference.
In the authors' implementation, a compaction can wait for all references
to acknowledge a new memtable view. The lock holder may itself need
compaction to free up space. The final snapshot showed a busy compaction
thread, a worker waiting on a futex and a stationary version-37 log.
The experimenter stopped this client with SIGTERM. Its exit status was
−15 and its cgroup reported zero OOM kills.

The corrected client first attempts to acquire the writer lock without
blocking. On contention it releases the worker reference, waits for the
lock and then reacquires a reference. Each of the four bindings uses this
rule. A full-size RemixDB A preflight with separate seeds (46, 47) reached
the final drain, reopened and checked all one million rows. The archive
includes this check and the client diff. The analysis excludes the
preflight and the entire first attempt. The final run rebuilt every arm,
including the four successful B arms, with the same corrected client
and the originally scheduled formal seeds.

## Reproduction and data

First follow the [C build instructions](../README.md). Keep the C binary
directory intact. Run from the manuscript project directory with new output
directories on the same class of Linux host.

```sh
study=experiments/peers/mixed
root="$PWD/reproduction"
python3 -B "$study/build.py" --build "$root/build" --peers "$root/peer-bin" --out "$root/mix-bin"
python3 -B "$study/suite.py" "$root/peer-bin" "$root/mix-bin" "$root/mix-smoke" --smoke
python3 -B "$study/suite.py" "$root/peer-bin" "$root/mix-bin" "$root/mix-check-a" --contention-check
python3 -B "$study/suite.py" "$root/peer-bin" "$root/mix-bin" "$root/mix-run"
python3 -B "$study/report.py" --raw "$root/mix-run" --out "$root/mix-results"
```

The [evidence file](evidence.json) preserves the registration, executable
and input hashes, engine logs, histograms, worker digests and status counters.
The raw logs combine buffered client output with the adapter's unbuffered
messages. The reopen message sometimes falls within a histogram token.
After checking the original log hash, the reporter matches and removes
exactly the two complete open messages, then requires every histogram
total to equal the corresponding operation count.
[Individual windows](windows.csv) report `qps` and `drained_qps` in transactions
per second. The two seconds columns both start at the worker release.
`p99_us` is the read P99 and `update_p99_us` the update P99, calculated
separately from all observations in each window with ceiling-rounded microsecond
bins. A value of 2,000 indicates a right-censored observation greater than
1,999 microseconds. The `read_censored` and `update_censored` fields flag
such percentiles. `reads_over_1999_us` and `updates_over_1999_us` count
individual transactions that reached this last bin. Even when P99 is
uncensored, these counts can reveal rarer delays. Their exact latencies
cannot be recovered. In [each paired row](pairs.csv), `route_X` and
`drained_route_X` divide RouteLSM's rate by engine X's under the same
clock, workload and pair of seeds. The two clocks share one execution.
To replay the checks without running the engines, use the following commands.

```sh
python3 -B experiments/peers/mixed/report.py --evidence experiments/peers/mixed/evidence.json \
  --out reproduction/mix-check
cmp experiments/peers/mixed/windows.csv reproduction/mix-check/windows.csv
cmp experiments/peers/mixed/pairs.csv reproduction/mix-check/pairs.csv
```

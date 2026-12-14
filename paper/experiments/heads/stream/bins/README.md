# How to order the frozen heads

The reference in **both** comparisons is the [streaming cursor](../ahead.patch)
that prefetches the next head eight keys ahead while emitting versions.
All arms sort the same distinct keys and stream their chains. Ratios are
candidate time divided by the reference time within the same input.
Smaller is faster. Each cell shows the median and range across six
different seeds. The [thread CPU test](../measure.py) times construction
of an ordered iterator and one forward walk. The [database test](../flush/flush.cc)
times one blocking Flush, including file construction. Its CPU counter
covers the process. The two types of measurement have different scopes.

## Initial comparison

[Gather](gather.patch) touches heads in batches of 16 nonempty buckets
before following their chains. This uses a temporary stack array of 16
pointers. [Bins](bins.patch) keeps that change and also adjusts the
in-place sort. The latter includes carrying a displaced head through
each cycle and using narrower bin cursors.

[Walks](seeds.csv) · [Walk ratios](pairs.csv) · [Blocking flushes](flush/flushes.csv) · [Flush ratios](flush/pairs.csv)

| Input | Change | Order CPU | RouteLSM CPU | RouteLSM wall | RocksDB CPU | RocksDB wall |
|---|---|---:|---:|---:|---:|---:|
| distinct | gather | 0.982 [0.959, 0.997] | 0.981 [0.662, 1.287] | 0.936 [0.557, 1.286] | 0.987 [0.896, 1.580] | 1.005 [0.488, 1.398] |
| distinct | bins | 0.855 [0.845, 0.865] | 0.967 [0.766, 1.510] | 0.945 [0.583, 1.483] | 0.964 [0.718, 1.695] | 0.976 [0.321, 1.728] |
| updates | gather | 1.034 [0.962, 1.119] | 1.029 [0.534, 1.389] | 1.036 [0.288, 1.401] | 1.119 [0.525, 1.830] | 1.080 [0.568, 1.698] |
| updates | bins | 0.974 [0.910, 1.026] | 0.941 [0.574, 1.818] | 0.964 [0.207, 1.701] | 1.119 [0.534, 1.305] | 1.118 [0.585, 1.231] |
| prefix | gather | 0.999 [0.994, 1.031] | — | — | — | — |
| prefix | bins | 0.955 [0.942, 1.000] | — | — | — | — |

## Independent comparison

The second comparison removes the batch prefetch. A [cycle](cycle.patch)
moves the next misplaced head into a local variable. Each step finalizes
one slot in the destination bin. The displaced head becomes the next
one to place. Once its destination is the bin that started the cycle,
the head fills the remaining hole. The algorithm sorts within each bin
using the original comparator.

[Compact](bins.patch) adds twice as many bins for the same temporary
cursor storage on this 64-bit platform. Each bin has two 32-bit cursors.
Their upper bound is the number of distinct heads. Arrays beyond that
limit use the comparison sort. Small inputs also use comparison sorting
and equal prefixes are resolved with the engine's internal comparator.
The peak cursor array is 64 KiB. The arena counters exclude all temporary
vectors. None of these changes modifies insertion, lookup or the file format.

[Walks](confirm/seeds.csv) · [Walk ratios](confirm/pairs.csv) · [Blocking flushes](confirm/flush/flushes.csv) · [Flush ratios](confirm/flush/pairs.csv)

| Input | Change | Order CPU | RouteLSM CPU | RouteLSM wall | RocksDB CPU | RocksDB wall |
|---|---|---:|---:|---:|---:|---:|
| distinct | cycle | 0.970 [0.951, 1.036] | 1.058 [0.739, 1.424] | 1.036 [0.753, 1.364] | 1.282 [0.612, 1.642] | 1.204 [0.703, 1.626] |
| distinct | compact | 0.872 [0.825, 0.882] | 0.790 [0.635, 1.728] | 0.826 [0.710, 1.500] | 0.884 [0.577, 1.724] | 0.956 [0.670, 1.539] |
| updates | cycle | 1.022 [0.966, 1.116] | 1.207 [0.833, 1.847] | 1.207 [0.830, 1.594] | 0.996 [0.611, 1.379] | 0.980 [0.302, 1.260] |
| updates | compact | 0.930 [0.882, 0.975] | 1.140 [0.722, 1.953] | 1.126 [0.795, 1.621] | 1.262 [0.752, 1.593] | 1.108 [0.473, 1.379] |
| prefix | cycle | 0.993 [0.888, 1.112] | — | — | — | — |
| prefix | compact | 0.934 [0.897, 1.047] | — | — | — | — |

## Checks and commands

Both comparisons use the [same input generator](../../order/README.md)
and fresh seeds. Each walk comparison has 162 timed builds and 42,467,328
post-timing point checks. The seed median includes three rotations per
method. Each database comparison has 72 measured Flush calls plus 12
pilot calls excluded from the ratios. A snapshot halfway through the
49,152 writes, the latest state after flush and the state after reopening
are each compared to a reference map. One iterator is constructed per
flush. No arm builds the full revision array. These measurements cannot
predict foreground YCSB performance by themselves.

From the directory containing the paper, run the following offline checks.

~~~sh
python3 -B experiments/heads/stream/bins/compare_bins.py
python3 -B experiments/heads/stream/bins/flush_bins.py
python3 -B experiments/heads/stream/bins/confirm.py
python3 -B experiments/heads/stream/bins/summary.py
~~~

For new runs, use a separate copy and the build inputs of the
[original ordered traversal](../../README.md). At the repository root
invoke the first two programs with the argument `build`, then use
`measure` and `archive` for the first. Use `pilot`, `measure` and
`archive` for the second. The third program takes `build`, `measure`
and `archive` and includes both kinds of trial. Each measurement holds
the same experiment lock. Archiving writes the tables in the experimental
copy. The verifier checks the baseline identity against the preceding
comparison and verifies that seeds differ.

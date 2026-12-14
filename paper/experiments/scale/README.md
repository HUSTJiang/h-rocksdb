# Ten million records under a 2 GiB limit

[Full-value db_bench point reads](../../figures/scale_points.pdf) and
[YCSB C and B](../../figures/scale_ycsb.pdf) share four engine profiles.
Eight clients request 80-byte values with 32-byte keys. A star marks the
1 KiB block target and filtered hash memtable. Both starred engines used
this configuration before this run. Each point-read window and C has 16
million requests. B has 8,388,608 transactions with 5% updates. Percentages in the YCSB chart
give the update fraction. C and B use a scrambled Zipfian distribution. Unstarred 4 KiB runs and YCSB A
are separate experiments at one million records.

## Throughput

Rates are medians in millions of Gets or transactions per second for
RouteLSM*. Ratios divide rates for the same load and request seeds
before taking the median and range. The charts compare RouteLSM* with the fastest peer on each load.
The last column counts runs that exceeded all three peers. Whiskers in the charts show observed ranges.
The B chart's horizontal marks charge the final drain to its elapsed time.

| Request | Rate | / RocksDB* | / RemixDB | / DiscoDB | Wins |
|---|---:|---:|---:|---:|---:|
| 0% misses | 3.979 | 1.481 [1.192, 1.499] | 1.745 [1.409, 1.926] | 1.175 [1.089, 1.473] | 4/4 |
| 10% misses | 4.188 | 1.460 [1.304, 1.656] | 1.777 [1.651, 2.233] | 1.351 [1.171, 1.461] | 4/4 |
| 50% misses | 5.853 | 1.437 [1.346, 1.562] | 2.615 [2.356, 3.095] | 1.961 [1.649, 2.088] | 4/4 |
| 90% misses | 10.783 | 1.634 [1.420, 1.878] | 4.873 [4.293, 5.945] | 3.516 [2.825, 4.556] | 4/4 |
| YCSB C | 4.396 | 1.730 [1.579, 1.894] | 1.568 [1.480, 1.601] | 1.226 [1.193, 1.395] | 4/4 |
| YCSB B | 3.649 | 1.314 [1.265, 1.430] | 3.750 [3.554, 4.349] | 3.965 [3.780, 4.477] | 4/4 |
| YCSB B through drain | 3.351 | 1.483 [1.239, 1.824] | 4.595 [4.303, 5.366] | 4.829 [4.160, 5.671] | 4/4 |

## Median per-run P99 in microseconds

| Engine | 10% misses | C reads | B reads | B updates |
|---|---:|---:|---:|---:|
| RocksDB* | 4.18 | 6 | 7 | 22 |
| RemixDB | 5.98 | 6 | 8 | 8.5 |
| DiscoDB | 3.885 | 4.5 | 7 | 8 |
| RouteLSM* | 3.4 | 3 | 4 | 21.5 |

RouteLSM* sustains the highest throughput on B. Its updates take longer
at P99 than those of both ordered indexes. The ranking applies to these
memory and buffer settings. The one-million and ten-million runs have
different seeds, memory per record and file layouts.

## Reproduction

Run the commands below from the paper directory after installing
[the plotting dependencies](../../requirements.txt). The
[plan and logs](evidence.json.gz) regenerate the [96 windows](windows.csv)
and [all pair directions](pairs.csv). The [load and request schedule](run_scale.py)
rotates the order of the engines and the miss rates.

    python3 -B experiments/scale/report_scale.py
    python3 -B figures/plot_sensitivity.py --large-only --check
    python3 -B experiments/sensitivity_text.py --print guide

See the [runner](run_scale.py) for the load protocol and the
[maintenance analysis](maintenance.py) for the compaction counters.

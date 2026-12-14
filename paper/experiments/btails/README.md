# Can faster updates alone close the compact YCSB B gap?

The [first tuning archive](../targeted/evidence.json.gz) and [factorial archive](../targeted/factorial.json.gz) contain 44 B windows with eight client threads. We recheck their original schedules, stream digests, logs, settings and throughput tables. Each comparison uses the same seeds within one study. The [window data](windows.csv) contain per-operation latency percentiles and bounds. The [paired results](bounds.csv) compare each RouteLSM variant with both research systems.

## What is measured

The [mixed client](../peers/mixed/client.cc) starts a common monotonic foreground timer immediately before releasing eight workers and stops after joining them. It records this elapsed time T and a second time through drain in integer nanoseconds. Each worker samples a transaction from immediately before `DoTransaction` to its return, including generation, checking and any waiting. The program exports pooled read and update histograms. It does not export the two sums of transaction durations or worker end times. Each request generates a single histogram entry. An update replaces one 80-byte field.

Define C = 8T, the combined elapsed time available across eight client slots. The pooled sums of read and update durations R and U obey R + U ≤ C because each worker performs transactions serially. The residual C − R − U covers timer boundaries, histogram bookkeeping, scheduling gaps outside calls and unequal worker completion times. Waiting inside a transaction is included in that operation. All quantities here are elapsed client time. They cannot identify CPU demand, concurrent background work or lock contention separately.

Each integer-microsecond bin k from 1 to 1,999 represents integer nanoseconds from 1,000(k − 1) + 1 through 1,000k. Zero denotes zero nanoseconds. Bin 2,000 includes **every sample above 1,999 µs**. Its lower endpoint is 1,999,001 ns. It has no histogram upper endpoint. For each operation class, `min_ns` sums lower endpoints, `max_finite_ns` sums upper endpoints of finite bins only, and `max_ns` uses C minus the opposite class's lower bound, additionally capped by the finite-bin sum if the class has no overflow. Bounds on different quantities need not hold with equality simultaneously. Quantiles use nearest rank and the upper endpoint of the selected bin. Every exported P50, P95, P99 and P99.9 lies below the overflow bin.

## Two conditional checks

For the same number of transactions and workers, let P be the peer's observed 8T. These are necessary conditions on foreground elapsed time. Final drain is separate.

1. **Hold the sum of read durations fixed.** Even granting free updates, free non-transaction work and perfect balance, the available P must cover at least the sum of read-bin lower endpoints L. If L > P, the read sum would have to fall by at least 1 − P/L to match the peer. A zero lower bound cannot establish that matching the peer is feasible.
2. **Also hold the residual fixed.** Waiving all direct update durations leaves C − U. If C minus the update upper bound still exceeds P, this more restrictive scenario cannot match the peer. For a window with overflows, `required_censored_mean_ns` is the minimum average duration the censored updates would have to contribute to cover C − P, giving every finite update its largest possible value. It is a necessary threshold under the fixed-residual assumption, not an observed mean. Blank cells have no censored updates.

In practice, changing updates can change read latency, cache residency and worker imbalance. Either assumption can fail. The bounds do not predict an actual update optimization or attribute the gap to a specific engine component.

## Factorial observations

| Variant | Read P50 / P95 / P99 / P99.9 (µs) | Update P50 / P95 / P99 / P99.9 (µs) | Reads / updates above 1,999 µs |
|---|---|---|---|
| RouteLSM control | 2 / 5 / 5.5 / 11 | 8.5 / 17 / 23.5 / 44 | 3 / 0 |
| RouteLSM 1 KiB | 2 / 4 / 5 / 9 | 8 / 17 / 22.5 / 47.5 | 13 / 8 |
| RouteLSM memtable filter | 2 / 4 / 4 / 9 | 9 / 18 / 25 / 54.5 | 11 / 64 |
| RouteLSM both | 2 / 3 / 4 / 8 | 9 / 18 / 24.5 / 56 | 5 / 64 |
| RemixDB | 1 / 4 / 5 / 9 | 2 / 3 / 7 / 31.5 | 98 / 195 |
| DiscoDB | 1 / 3 / 4 / 7 | 2 / 2 / 6 / 28 | 57 / 189 |

Percentiles are medians of four per-window quantiles. Counts sum across those windows. RouteLSM's control read lower bound exceeds the matched DiscoDB budget in every pair. Even with free updates and perfect balance, the minimum required read-time reduction has a median of 16.6% and ranges from 15.1% to 22.7%.

With both settings enabled, the read-only bound cannot decide any pair. If residual time is fixed, even removing all direct update time is insufficient against either research system on three of four pairs. In the remaining pair (load 61001), 64 updates overflowed. Their mean would need to reach at least 59.48 ms against DiscoDB or 36.81 ms against RemixDB under that assumption. The archived histogram cannot resolve either duration.

To recompute and compare the two CSV files from the manuscript directory, run `python3 -B experiments/btails/report.py`. Append `--write` to regenerate them. No engine, network access or plotting package is required.

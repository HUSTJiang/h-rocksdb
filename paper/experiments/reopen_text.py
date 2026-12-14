"""Generate fixed-file contrasts from complete, trace-matched blocks only."""
import argparse
from statistics import median

from paired import D, M, R, U, Paired, fixed, fmt, read, require, substitute, verify

NAMES = {U: "RocksDB*", M: "RemixDB", D: "DiscoDB", R: "RouteLSM*"}
TASKS = ("10", "C", "B")
CAPS = ("1024", "2048")
SOURCE = "scale/reopen/windows.csv"


def observations(rows=None):
    rows = read(SOURCE) if rows is None else rows
    require(len(rows) == 96, "four loads, four engines, three tasks and two budgets")
    data = {cap: Paired([r for r in rows if r["budget_mib"] == cap],
                        dict.fromkeys(TASKS, 4), tuple(NAMES)) for cap in CAPS}
    for t in TASKS:
        for engine in NAMES:
            lo, hi = [g.rows(t, engine) for g in data.values()]
            for x, y in zip(lo, hi, strict=True):
                require(all(x[k] == y[k] for k in ("source", "load", "read", "inventory",
                                                    "initial_bytes", "reads", "updates")),
                        "the paired runs must share files and requests")
    return data


def tail(g, t, a, key="read_p99"):
    vals = [r[key] for r in g.rows(t, a)]
    lower = median(2000 if s == ">1999" else float(s) for s in vals)
    return (r"$\geq$" if 2*vals.count(">1999") >= len(vals) else "") + fixed(lower)


def main(data):
    lo, hi = data.values()
    return substitute(r"""
We also hold files fixed in the four-engine test. On the
same ten-million-key images at 1 and 2\,GiB, RouteLSM*/DiscoDB
throughput ratios are @DL@ and @DH@ for 10\% misses, @CL@
and @CH@ for C, and @BL@ and @BH@ for B. The B ratios include
drain. The supplement (page~24) separates CPU time from
storage traffic for each engine.
""", dict(DL=lo.ratio("10", R, D), DH=hi.ratio("10", R, D),
          CL=lo.ratio("C", R, D), CH=hi.ratio("C", R, D),
          BL=lo.ratio("B", R, D, "inclusive_qps"),
          BH=hi.ratio("B", R, D, "inclusive_qps")))


def extra(data):
    rows = []
    for cap, g in data.items():
        if rows:
            rows.append(r"\midrule")
        for engine, title in NAMES.items():
            nums = [title, str(int(cap)//1024), tail(g, "10", engine),
                    tail(g, "C", engine), tail(g, "B", engine),
                    tail(g, "B", engine, "update_p99"), g.rate("B", engine),
                    g.rate("B", engine, "inclusive_qps"),
                    fmt(g.mid("B", engine, "written_B"), 1)]
            rows.append(" & ".join(nums) + r"\\")
    lo, hi = data.values()
    return substitute(r"""
\heading{__}{How much does file residency affect the comparison?}

For each engine we copy the same ten-million-key database into
fresh directories for 1 and 2\,GiB, alternating budget order across
loads. We check for zero resident pages in each copy, then read
the files inside the new cgroup and verify their hashes against
the originals. We open, warm and time each copy. All four engines replay the same requests
with eight workers. We pair four loads per workload.

\chart{figures/dbbench_reopen.pdf}{Uniform \code{db\_bench}, 10\% misses.
Each window contains 4,194,304 Gets after verifying all ten million
records. Bars show medians and whiskers show ranges.}

\chart{figures/ycsb_reopen.pdf}{Single-field YCSB. Fresh copies of
the same files serve C and B. We warm with 1,048,576 transactions
and measure 4,194,304 for C or 8,388,608 for B. All three panels
include drain for B.}

\begingroup\small\centering
\captionof{table}{Median P99 in $\mu$s and YCSB B rates in millions of
transactions/s. Write traffic is bytes per transaction through drain.}
\begin{tabular*}{\linewidth}{@{\extracolsep{\fill}}lrrrrrrrr@{}}
\toprule
& Limit & \multicolumn{4}{c}{P99 by operation} & \multicolumn{3}{c}{YCSB B} \\
\cmidrule(lr){3-6}\cmidrule(l){7-9}
Engine & GiB & Get & C read & B read & B update & Foreground & Drain & Written \\
\midrule
@ROWS@
\bottomrule
\end{tabular*}
\par\endgroup

\lead{Accounting.}
We sample Linux \code{/proc/self/io} and process CPU time around
each window. They include work by background threads. Read and write
counters measure bytes attributed to the process by the kernel.
They exclude cache hits on reads and do not measure device amplification.
A zero read count can therefore accompany a successful lookup.
On B, the RouteLSM*/DiscoDB ratios including drain are @B1@ at
1\,GiB and @B2@ at 2\,GiB. These runs reuse files from page~13 with
new request seeds and are analyzed separately.
""", dict(ROWS="\n".join(rows), B1=lo.ratio("B", R, D, "inclusive_qps", True),
          B2=hi.ratio("B", R, D, "inclusive_qps", True)))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--print", choices=("main", "extra"), dest="piece")
    args = parser.parse_args()
    data = observations()
    if args.piece:
        print(main(data) if args.piece == "main" else extra(data))
    else:
        verify({"main.tex": {"budget reopens": main(data)},
                "experiments/controls.tex": {"reopens": extra(data).split("\n", 1)[1]}})
        print("Verified all 96 fixed-file windows and budget pairs.")

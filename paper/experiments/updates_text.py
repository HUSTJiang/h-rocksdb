"""Verify the fixed write-path comparison and its separate CPU accounting."""
import argparse
from paired import D, M, PLUS, fmt, modified, substitute, verify

P, Q, _, _, R, U = PLUS

def update_text(data):
    return substitute(r"""
\paragraph{A dedicated writer.}
One thread collects pending requests in queue order and
submits them as a batch. It remains the leader across batches. Each client waits for its
batch. The writer shares the same 16 CPUs as the clients
and background workers.

We add this writer, version chains and an 8\,MiB buffer to
both starred configurations (+). On B, RouteLSM+ processes
@PLUS@ million transactions/s, $@BASE@\times$ RouteLSM*'s
rate and $@ROCK@\times$ RocksDB+'s. Relative to DiscoDB,
the paired ratios are @D@ before drain and @I@ after charging
drain. Quadrupling the request count changes the latter ratio
to @L@. Pages~8 and~17 of the supplement separate the CPU
cost of this configuration from throughput.
""", dict(PLUS=data.rate("B", P), BASE=data.ratio("B", P, R),
          ROCK=data.ratio("B", P, Q), D=data.ratio("B", P, D),
          I=data.ratio("B", P, D, "inclusive_qps"),
          L=data.ratio("B4", P, D, "inclusive_qps")))


def comparison(data):
    def cell(t, a, field):
        return fmt(data.mid(t, a, field), 2)

    def line(t, label):
        metrics = [cell(t, a, "lifecycle_cpu_s") for a in (U, Q, M, D, R, P)]
        writer = [cell(t, x, "group_size") for x in (Q, P)]
        return " & ".join([label, *metrics, *writer]) + r"\\"

    table = "\n".join(line(t, label) for t, label in
                      (("B", "B, 8.4M"), ("B4", "B, 33.6M"), ("A", "A, 4.2M")))
    return substitute(r"""
\heading{__}{What the update configuration changes on other workloads}

Each engine keeps its configuration from load through reopen. The plus
configuration doubles the write buffer to 8\,MiB and the bucket count
to 65,536. It orders the distinct heads at flush and submits batches
from one writer thread. Both configurations use a whole-key Bloom filter
and regular WAL writes. The client, load policy, CPU set and memory limit
stay fixed. Each task has six new load and request pairs. Execution order
balances both position and predecessor.

\chart{figures/dbbench_write_path.pdf}{Full-value \code{db\_bench}.
The order of the four miss fractions varies by load. The ratios above
the bars compare RouteLSM+ with DiscoDB. Whiskers span loads.}

\chart{figures/ycsb_write_path.pdf}{Single-field YCSB. The shorter B
also appears in the paper. Ticks in the first panel include drain.
Ratios compare RouteLSM+ with DiscoDB before drain.}

\begin{center}
\captionof{table}{Median total child CPU seconds per database and
Puts per issued batch. U, M, D and R denote RocksDB, RemixDB,
DiscoDB and RouteLSM. Only the two plus configurations use the writer.}
\small
\begin{tabular*}{.93\linewidth}{@{\extracolsep{\fill}}lrrrrrrrr@{}}
\toprule
 & \multicolumn{6}{c}{CPU seconds, all phases} & \multicolumn{2}{c}{Puts / batch}\\
\cmidrule(lr){2-7}\cmidrule(l){8-9}
Task & U* & U+ & M & D & R* & R+ & U+ & R+\\
\midrule
@TABLE@
\bottomrule
\end{tabular*}
\end{center}

\lead{Accounting for extra work.}
CPU time includes user and system time for loading, warmup, measured
requests, drain and verification. It includes waiting clients that
spin and the writer thread. Batch size counts only the timed updates.
The paired ratio of RouteLSM+ to RouteLSM* on B is @FG@ for
foreground throughput and @CPU@ for total CPU time.

\lead{Read controls.}
With 10\% misses the paired RouteLSM+/RouteLSM* ratio is @TEN@.
On C it is @C@ and on A it is @A@. These comparisons include
differences in flush boundaries created by the loader.
""", dict(TABLE=table, FG=data.ratio("B", P, R, span=True),
          CPU=data.ratio("B", P, R, "lifecycle_cpu_s", span=True),
          TEN=data.ratio("10", P, R, span=True), C=data.ratio("C", P, R, span=True),
          A=data.ratio("A", P, R, span=True)))


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--print", choices=("main", "extra"), dest="piece")
    args = p.parse_args()
    rows = modified()
    if args.piece:
        print((update_text if args.piece == "main" else comparison)(rows))
    else:
        verify({"main.tex": {"writer": update_text(rows)},
                "experiments/controls.tex": {"cpu": comparison(rows).split("\n", 1)[1]}})
        print("Verified the writer comparison, CPU totals, group sizes and read controls.")

"""Generate the point-read and transaction comparisons from complete paired sets."""
import argparse
import math
from statistics import median

from paired import (D, M, R, U, original, fmt, substitute,
                    systems, verify)


def matched_page(base):
    tags = [("0", r"All hits"), ("10", r"10\% misses"),
            ("C", "YCSB C"), ("B", "YCSB B"), ("A", "YCSB A")]

    def row(t, label):
        cells = [(R, "route"), (U, "upstream"), ("route", D), (R, D), (R, M)]
        ratios = [base.ratio(t, a, b) for a, b in cells]
        return " & ".join([label, *ratios]) + r"\\"

    lines = "\n".join(row(t, title) for t, title in tags)
    return substitute(r"""
\heading{__}{Changing the same settings in both engines}

The native comparison holds the two engines close to their original
configurations. Here we ask how much of the difference from the two
ordered indexes depends on that choice. We cross the original (4\,KiB,
skip list) and starred (1\,KiB, filtered hash table) configurations with
both engines. The starred configuration also serializes insertion.
Six fresh sets reverse the order of execution in adjacent pairs.
These seeds are separate from the comparison that includes ArceKV.

\chart{figures/dbbench_all.pdf}{Full-value \code{db\_bench}. Within each
load the domains share the same immutable files. Whiskers span six
loads. The ratios above the bars compare RouteLSM* with DiscoDB.}

\chart{figures/ycsb_all.pdf}{Full-value YCSB C, B and A with independent
loads. The ticks include drain. Both RocksDB variants submit WAL bytes
automatically. The ratios above the bars refer to foreground rates.}

\begin{center}
\captionof{table}{How the choice of configuration affects foreground
throughput relative to the original engine and to each ordered index.
R, U, M and D denote RouteLSM, RocksDB, RemixDB and DiscoDB, respectively.
Entries are medians of within-set ratios.}
\small
\begin{tabular*}{.90\linewidth}{@{\extracolsep{\fill}}lrrrrr@{}}
\toprule
Workload & R*/R & U*/U & R/D & R*/D & R*/M\\
\midrule
@LINES@
\bottomrule
\end{tabular*}
\end{center}

\lead{Reading the ratios.}
The first two columns quantify the effect of changing the profile,
including the change in file layout. The next two keep DiscoDB fixed.
At 50\% and 90\% misses, even the original configuration delivers
$@MISS50@\times$ and $@MISS90@\times$ DiscoDB's rate.
On C the starred configuration exceeds both ordered indexes on
@CWINS@ of six loads. On B the R*/D ratio becomes @BINC@ after drain.

\lead{When a write returns.}
Two additional settings keep WAL records in a userspace buffer
until explicit submission or buffer turnover. The median foreground
ratios to automatic submission on B are @RMAN@ for RouteLSM* and
@UMAN@ for RocksDB*. These runs use the same update streams.
We exclude them from the plots because the process-exit checks find
a shorter recovered prefix.
""", dict(LINES=lines, MISS50=base.ratio("50", "route", D),
          MISS90=base.ratio("90", "route", D), CWINS=base.wins("C", R, [M, D]),
          BINC=base.ratio("B", R, D, "inclusive_qps"),
          RMAN=base.ratio("B", "route_buffered", R),
          UMAN=base.ratio("B", "upstream_buffered", U)))


PEERS = (U,"level","arce",M,D)


def fastest(data, task):
    """Use all alternatives on each matched stream, even when the winner varies."""
    return fmt(median(data.fastest_ratios(task,R,PEERS)))


def db_text(main, base):
    return substitute(r"""
\paragraph{Full-value comparison.}
\label{sec:disco}
Figure~\ref{fig:peer-db} shows how misses affect all six systems.
With one miss in ten, RouteLSM* serves @RTEN@ million Gets/s.
This is $@UTEN@\times$ the rate of RocksDB* and
$@DTENR@\times$ that of DiscoDB. Read P99 is @RP99@\,$\mu$s
for RouteLSM*, @UP99@\,$\mu$s for RocksDB* and
@DP99@\,$\mu$s for DiscoDB.

An absent class can rule out all upper files. A hit still
requires a block lookup and a key check. For each load, we
divide RouteLSM* throughput by the best of the other five
rates. The median ratio is @HIT@ on hits, @TEN@ at 10\% misses, @HALF@ at
50\% and @HEAVY@ at 90\%. In a separate paired test, switching to the starred settings
changes the all-hit throughput ratio to DiscoDB from @OLD@ to
@NEW@ (supplement, page~7).

The adapters retain the \code{readrandom} barrier, generator,
timer and histogram. A common loader shuffles IDs and derives
values from each ID and seed. We check every key before timing
and every returned byte during timing. We replay the draws,
match worker digests and rotate miss fractions on the same files.
""", dict(RTEN=main.rate("10",R), UTEN=main.ratio("10",R,U),
          DTENR=main.ratio("10",R,D),
          UP99=fmt(main.mid("10",U,"read_p99"),3).rstrip("0").rstrip("."),
          RP99=fmt(main.mid("10",R,"read_p99"),3).rstrip("0").rstrip("."),
          DP99=fmt(main.mid("10",D,"read_p99"),3).rstrip("0").rstrip("."),
          HIT=fastest(main,"0"), TEN=fastest(main,"10"),
          HALF=fastest(main,"50"), HEAVY=fastest(main,"90"),
          OLD=base.ratio("0","route",D), NEW=base.ratio("0",R,D)))


def ycsb_text(main, base):
    def overlap(t):
        return f"{math.ceil(main.overlap(t)*100)/100:.2f}"

    return substitute(r"""
\paragraph{How updates change the ranking.}
Figure~\ref{fig:peer-ycsb} compares the six systems on
full-value requests. On C, RouteLSM* serves @RC@ million
transactions/s, $@UC@\times$ RocksDB*'s rate and
$@AC@\times$ ArceKV's. It achieves $@CFAST@\times$ the
fastest alternative. With independent seeds, switching to
the starred configuration changes the paired ratio to
DiscoDB from @OLD@ to @NEW@.

Adding 5\% updates changes where requests spend time. On B the
read P99s of RouteLSM* and DiscoDB are @RREAD@ and
@DREAD@\,$\mu$s, but their update P99s are @RPUT@ and
@DPUT@\,$\mu$s. RouteLSM* achieves $@UB@\times$ RocksDB*'s
foreground rate. Relative to RemixDB and DiscoDB the ratios
are @MB@ and @DB@ before drain and @MBI@ and @DBI@ including
drain. Section~\ref{sec:target} examines this update cost.
On A the ratio to the fastest alternative is @AFAST@.

We load hashed keys in ID order for each workload and run
16.0, 8.4 and 4.2 million transactions on C, B and A. A striped lock orders writes to a key. We check
values against the latest completed writes. During overlapping
updates of the same key we check format and length (at most
@OB@\% of reads on B and @OA@\% on A). We verify every final value after reopen.
""", dict(RC=main.rate("C",R), UC=main.ratio("C",R,U), AC=main.ratio("C",R,"arce"),
          CFAST=fastest(main,"C"),
          OLD=base.ratio("C","route",D),NEW=base.ratio("C",R,D),
          UB=main.ratio("B",R,U), MB=main.ratio("B",R,M), DB=main.ratio("B",R,D),
          MBI=main.ratio("B",R,M,"inclusive_qps"), DBI=main.ratio("B",R,D,"inclusive_qps"),
          RREAD=main.tail("B",R), DREAD=main.tail("B",D),
          RPUT=main.tail("B",R,"update_p99"), DPUT=main.tail("B",D,"update_p99"),
          AFAST=fastest(main,"A"), OB=overlap("B"), OA=overlap("A")))


def parts():
    base = original()
    main = systems()
    return {"matched": matched_page(base), "db": db_text(main, base),
            "ycsb": ycsb_text(main, base)}


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--print", dest="piece", choices=("matched", "db", "ycsb"))
    args = p.parse_args()
    if args.piece == "matched":
        print(matched_page(original()))
    elif args.piece:
        print(parts()[args.piece])
    else:
        chunks = parts()
        control = chunks.pop("matched")
        # The running count in the heading changes when a supplement page is added.
        verify({"main.tex": chunks, "experiments/controls.tex": {
                "matched": control.split("\n", 1)[1]}})
        print("Verified the complete-system and profile comparisons.")

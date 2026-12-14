"""Pair the two key distributions, keeping the larger database in a separate sample."""
import argparse
from statistics import median
from paired import Paired, SUPPORT, POINTS, R, U, M, D, fmt, original, read, require, substitute, verify

TITLES=(("upstream","RocksDB"),(U,"RocksDB*"),(M,"RemixDB"),(D,"DiscoDB"),
        ("route","RouteLSM"),(R,"RouteLSM*"))
FIELDS=(*POINTS,"C","B")


def studies():
    skew=original()
    uniform=Paired(read("uniform/windows.csv"),dict.fromkeys("CBA",6),SUPPORT)
    large=Paired(read("scale/windows.csv"),dict.fromkeys(FIELDS,4),(R,U,M,D))
    for t in "CBA":
        require(skew.groups[t][R].keys()==uniform.groups[t][R].keys(),"shared seeds")
    for t in FIELDS:
        require(set(skew.groups[t][R]).isdisjoint(large.groups[t][R]),"independent sizes")
    return skew,uniform,large


def large_guide(g):
    lines=[]
    for t in FIELDS:
        item=t+"% misses" if t in POINTS else "YCSB "+t
        metrics=[(item,"qps")]
        if t=="B":
            metrics.append(("YCSB B through drain","inclusive_qps"))
        for label,field in metrics:
            row=[label, g.rate(t,R,field)]
            row.extend(g.ratio(t,R,other,field,True) for other in (U,M,D))
            row.append(f"{g.wins(t,R,(U,M,D),field)}/4")
            lines.append("| "+" | ".join(row)+" |")
    latency=[]
    for a,name in ((U,"RocksDB*"),(M,"RemixDB"),(D,"DiscoDB"),(R,"RouteLSM*")):
        latency.append("| "+" | ".join([name,g.tail("10",a),g.tail("C",a),g.tail("B",a),
                                         g.tail("B",a,"update_p99")])+" |")
    return substitute("""# Ten million records under a 2 GiB limit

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
@ROWS@

## Median per-run P99 in microseconds

| Engine | 10% misses | C reads | B reads | B updates |
|---|---:|---:|---:|---:|
@P99@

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
""",dict(ROWS="\n".join(lines),P99="\n".join(latency)))


def highlight(g):
    def change(t):
        ratios=g.fastest_ratios(t,R,(U,M,D))
        require(len(ratios)==4 and min(ratios)>1, "four paired wins at ten million keys")
        return fmt(100*(median(ratios)-1),1)
    return substitute(r"""At ten million keys with 2\,GiB of memory and 4\,MiB write
buffers, \sys outperforms the fastest of RocksDB, RemixDB
and DiscoDB on each load.
Median gains are @TEN@\% at 10\% misses, @C@\% on YCSB~C
and @B@\% on YCSB~B.""", dict(TEN=change("10"), C=change("C"), B=change("B")))


def main(z,u,g):
    return substitute(r"""
\begin{figure*}[t]
\centering
\includegraphics[width=.985\textwidth]{figures/distribution.pdf}
\caption{Full-value YCSB with different access distributions.
The 1M groups share six seeds and a 256\,MiB budget. The 10M
groups use four new loads and 2\,GiB. Bars and whiskers give
foreground medians and ranges. Horizontal marks include drain.}
\Description{Throughput on C, B and A for uniform and scrambled
Zipfian requests. A larger database changes the ranking on B.}
\label{fig:popularity}
\end{figure*}

\paragraph{Key popularity.}
With a million keys, changing B from scrambled Zipfian
to uniform requests shifts the RouteLSM*/DiscoDB ratio
from @ZB@ to @UB@ (Figure~\ref{fig:popularity}).
At ten million keys, still with 80-byte values, the
ratio under skew reaches @GB@. DiscoDB writes more data
in compaction over the same number of B transactions.
RouteLSM* also leads in all four loads on C and at
10\% misses (supplement, page~13).
""",dict(UB=u.ratio("B",R,D,span=True), ZB=z.ratio("B",R,D),
         GB=g.ratio("B",R,D,span=True)))


def tail_line(u,k):
    """Every read contributes to the histogram, including the final bin."""
    fractions=[]
    censored=0
    for r in u.rows("A",k):
        n,total=int(r["read_overflow"]),int(r["reads"])
        require(0<=n<=total and (100*n>total)==(r["read_p99"]==">1999"),"tail bound")
        fractions.append(100*n/total)
        censored+=100*n>total
    return fmt(median(fractions)), fmt(max(fractions)), str(censored)


def extra(z,u,g):
    lines=[]
    for k,label in TITLES:
        items=[label, u.rate("C",k),u.rate("B",k),u.rate("B",k,"inclusive_qps"),
               u.rate("A",k),u.rate("A",k,"inclusive_qps"),*tail_line(u,k)]
        lines.append(" & ".join(items)+r"\\")
    scale=[]
    for k,name in ((U,"RocksDB*"),(M,"RemixDB"),(D,"DiscoDB"),(R,"RouteLSM*")):
        fields=[name,g.rate("C",k),g.tail("C",k),g.rate("B",k),g.rate("B",k,"inclusive_qps"),
                g.tail("B",k),g.tail("B",k,"update_p99")]
        scale.append(" & ".join(fields)+r"\\")
    return substitute(r"""
\heading{__}{Key popularity and database size}
\lead{Changing the request distribution.}
The 1M runs compare scrambled Zipfian requests with uniform
requests using the same six load and request seeds. The uniform
key generator uses a separate seeded stream per worker. The sampled
keys change across distributions. Within each distribution, we check
the per-worker request digests across engines. Each database has its
own 256\,MiB budget and eight clients.

\begingroup\small\centering
\captionof{table}{Uniform requests at 1M keys. Rates are millions
of transactions/s before (FG) and after (Incl.) charging drain.
For each A run we compute the percentage of reads taking more than
1,999\,$\mu$s. The last columns show its median, maximum and the number
of runs with P99 beyond the histogram's last exact bin.}
\begin{tabular*}{.98\linewidth}{@{\extracolsep{\fill}}lrrrrrrrr@{}}
\toprule
 & C & \multicolumn{2}{c}{B} & \multicolumn{2}{c}{A} &
 \multicolumn{3}{c}{A, slow reads}\\
\cmidrule(lr){3-4}\cmidrule(lr){5-6}\cmidrule(lr){7-9}
System & FG & FG & Incl. & FG & Incl. & Median (\%) & Max (\%) & Runs\\
\midrule
@LINES@
\bottomrule
\end{tabular*}
\par\endgroup

\lead{Changing the database and memory budget.}
The 10M experiments use 32-byte keys, 80-byte values,
1\,KiB block targets in both starred systems and no application
data-block cache. We make 16 million full-value requests per read
window and 8,388,608 transactions on B. The budget per record falls
by 20\%. No pair crosses the two database sizes.

\chart{figures/scale_points.pdf}{Adapted \code{db\_bench} on ten million
records under 2\,GiB. The horizontal labels give nominal miss rates.
The four engines use the same four load and request pairs. Numbers above
the bars compare RouteLSM* with each load's fastest peer.}

\begingroup\small\centering
\captionof{table}{Scrambled Zipfian requests with ten million records.
Rates are millions of transactions/s. P99s are in $\mu$s. The
throughput comparison appears in Figure~12 of the paper.}
\begin{tabular*}{\linewidth}{@{\extracolsep{\fill}}lrrrrrr@{}}
\toprule
& \multicolumn{2}{c}{C} & \multicolumn{4}{c}{B}\\
\cmidrule(lr){2-3}\cmidrule(l){4-7}
System & Rate & Read P99 & FG & Incl. & Read P99 & Update P99\\
\midrule
@SCALE@
\bottomrule
\end{tabular*}
\par\endgroup

\lead{Point reads and updates.}
At 10\% misses RouteLSM* serves @TEN@ million Gets/s, with paired
ratios of @U@ to RocksDB* and @M@ to RemixDB.
At the same size with skewed requests, the paired ratios to DiscoDB
are @C@ on C and @B@ on B. Including drain gives @I@ on B.
""",dict(SCALE="\n".join(scale),LINES="\n".join(lines),TEN=g.rate("10",R),U=g.ratio("10",R,U),
         M=g.ratio("10",R,M), C=g.ratio("C",R,D,span=True),B=g.ratio("B",R,D,span=True),
         I=g.ratio("B",R,D,"inclusive_qps",True)))


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--print",choices=("main","extra","intro","guide"),dest="part")
    a=p.parse_args()
    if a.part in ("intro","guide"):
        build=large_guide if a.part=="guide" else highlight
        print(build(Paired(read("scale/windows.csv"),dict.fromkeys(FIELDS,4),(R,U,M,D))))
        raise SystemExit(0)
    groups=studies()
    chunks={"main":main(*groups),"extra":extra(*groups)}
    if a.part:
        print(chunks[a.part])
    else:
        verify({"experiments/scale/README.md":{"10M comparison":large_guide(groups[2])},
               "main.tex":{"scale and distribution":chunks["main"],"large reads":highlight(groups[2])},
               "experiments/controls.tex":{"uniform and scale":chunks["extra"].split("\n",1)[1]}})
        print("Matched seeds across distributions, independent scales and bounded tails verified.")

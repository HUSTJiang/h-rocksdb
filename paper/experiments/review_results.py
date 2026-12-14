"""Reconstruct the full-value comparisons from the completed matched studies."""
from statistics import median
import csv,io,argparse
from paired import R,U,M,D,MAIN,ROOT,Paired,POINTS,original,fmt,substitute,read,require,verify
from heads_text import profile
from sensitivity_text import highlight,large_guide
from systems_text import matched_page

def fastest(g,t):
    return fmt(median(g.fastest_ratios(t,R,(U,M,D))))

def db_text(g):
    return substitute(r"""
\paragraph{Full-value comparison.}
\label{sec:disco}
At 10\% misses RouteLSM* serves @R@ million Gets/s
(Figure~\ref{fig:peer-db}). Its paired throughput ratios to
RocksDB*, RemixDB and DiscoDB are @U@, @M@ and @D@.
Read P99 is @RP@\,$\mu$s for RouteLSM*, @UP@\,$\mu$s
for RocksDB* and @DP@\,$\mu$s for DiscoDB.

As the miss fraction rises, the projection rules out more
upper files without fetching a block. We divide RouteLSM*'s
rate by the fastest competing rate on each load.
The median ratios are @ZERO@ on hits, @TEN@ at 10\% misses,
@FIFTY@ at 50\% and @NINETY@ at 90\%. On the same streams,
the change from the original to the starred settings moves
the all-hit ratio to DiscoDB from @OLD@ to @NEW@
(supplement, page~8).

The adapters retain the \code{readrandom} generator, timer
and histogram. A common loader shuffles IDs. Each worker
checks every byte of every returned value. We replay the
draws, match worker digests and rotate the four miss
fractions on the same files.
""",dict(R=g.rate("10",R),U=g.ratio("10",R,U),M=g.ratio("10",R,M),D=g.ratio("10",R,D),
         RP=g.tail("10",R),UP=g.tail("10",U),DP=g.tail("10",D),ZERO=fastest(g,"0"),
         TEN=fastest(g,"10"),FIFTY=fastest(g,"50"),NINETY=fastest(g,"90"),
         OLD=g.ratio("0","route",D),NEW=g.ratio("0",R,D)))

def ycsb_text(g):
    return substitute(r"""
\paragraph{How updates change the ranking.}
Figure~\ref{fig:peer-ycsb} compares full-value requests.
On C, RouteLSM* serves @C@ million transactions/s, with
paired ratios of @U@, @M@ and @D@ to RocksDB*, RemixDB
and DiscoDB. In the original configuration, the ratio to
DiscoDB was @OLD@.

With 5\% updates on B the read P99s of RouteLSM* and
DiscoDB are @RP@ and @DP@\,$\mu$s, but their update P99s
are @RW@ and @DW@\,$\mu$s. RouteLSM* achieves
$@UB@\times$ RocksDB*'s foreground rate. Relative to RemixDB
and DiscoDB its ratios are @MB@ and @DB@ before drain,
@MI@ and @DI@ after charging drain. On A, the foreground
ratio to the fastest peer is @A@. Section~\ref{sec:target}
examines the remaining costs of updates.

We load hashed keys in ID order and run 16.0, 8.4 and
4.2 million transactions on C, B and A. A striped lock
orders writes to a key. We check values against completed
writes. Reads overlapping a write to the same key check
format and length (at most @OB@\% of reads on B and @OA@\%
on A). We verify every final value after reopen.
""",dict(C=g.rate("C",R),U=g.ratio("C",R,U),M=g.ratio("C",R,M),D=g.ratio("C",R,D),
         OLD=g.ratio("C","route",D),RP=g.tail("B",R),DP=g.tail("B",D),
         RW=g.tail("B",R,"update_p99"),DW=g.tail("B",D,"update_p99"),
         UB=g.ratio("B",R,U),MB=g.ratio("B",R,M),DB=g.ratio("B",R,D),
         MI=g.ratio("B",R,M,"inclusive_qps"),DI=g.ratio("B",R,D,"inclusive_qps"),
         A=fastest(g,"A"),OB=fmt(g.overlap("B"),2),OA=fmt(g.overlap("A"),2)))

def matched(g):
    return matched_page(g).replace("These seeds are separate from the comparison that includes ArceKV.",
                                "The starred groups also appear in Figures~6 and~7.")

def large(g):
    return substitute(r"""
\begin{figure*}[t]
\centering
\includegraphics[width=.985\textwidth]{figures/scale_ycsb.pdf}
\caption{Ten million keys under 2\,GiB. YCSB C and B use the
same profiles and update shares as Figure~\ref{fig:peer-ycsb}.
Whiskers span four loads. Ratios use the fastest peer per
load. Horizontal marks on B charge the final drain.}
\Description{On the larger database RouteLSM* leads in C and
B throughput. Both ordered indexes retain shorter update tails.}
\label{fig:large}
\end{figure*}

\paragraph{Scaling full-value requests.}
We repeat the four-engine comparison on ten million 80-byte
values and four new loads per workload. The budget rises to
2\,GiB, giving 20\% less memory per record. With 10\% misses
RouteLSM* serves @TEN@ million Gets/s (supplement, page~10).
On C and B it reaches @C@ and @B@ million transactions/s
(Figure~\ref{fig:large}). Relative to each load's fastest peer,
the paired foreground ratios are @FC@ and @FB@.
Including drain on B gives @FI@.

The ranking on B changes with scale. At the fixed 4\,MiB
write buffer, the two ordered indexes rewrite more data in
compaction. Their updates still have lower P99. The two
database sizes use different loads and memory per record,
so this comparison cannot isolate the effect of key count.
""",dict(TEN=g.rate("10",R),C=g.rate("C",R),B=g.rate("B",R),FC=fastest(g,"C"),
         FB=fastest(g,"B"),FI=fmt(median(g.fastest_ratios("B",R,(U,M,D),"inclusive_qps")))))

def big_page(g):
    rows=[]
    for k,title in ((U,"RocksDB*"),(M,"RemixDB"),(D,"DiscoDB"),(R,"RouteLSM*")):
        values=[title,g.rate("10",k),g.tail("10",k),g.rate("C",k),g.tail("C",k),
                g.rate("B",k),g.rate("B",k,"inclusive_qps"),g.tail("B",k),g.tail("B",k,"update_p99")]
        rows.append(" & ".join(values)+r"\\")
    work=Paired(read("scale/maintenance.csv"),{"matched":6,"scale":4},(R,U,M,D))
    def amount(t,k):
        return fmt(work.mid(t,k,"peer_sst_bytes")/2**20,1)
    return substitute(r"""
\heading{__}{Full-value requests on ten million records}
\lead{A separate set of databases.}
We retain the 32-byte keys, 80-byte values, eight clients and 4\,MiB write buffers
from the one-million-key comparison. Each engine runs once in each of the four
positions. The miss fractions rotate within a load. Each point-read window
and C use 16 million requests. B uses 8,388,608 transactions on a fresh load.
C and B use scrambled Zipfian requests. The engine and all charged file pages
share a 2\,GiB limit from the load onward.

\chart{figures/scale_points.pdf}{Full-value \code{db\_bench} on ten million keys.
Heights are medians, whiskers are ranges and labels compare RouteLSM* with the
fastest peer on each of the four matched loads.}

\lead{Point queries.}
At 10\% misses, RouteLSM*'s paired throughput ratios to RocksDB*, RemixDB and
DiscoDB are @U@, @M@ and @D@. Changes in throughput and P99 can differ because
one measures all completed requests and the other captures the slowest percentile.

\begingroup\small\centering
\captionof{table}{Get and transaction rates in millions/s. Read and update P99s in
$\mu$s. On B, FG uses the foreground interval and Incl. includes drain.}
\begin{tabular*}{\linewidth}{@{\extracolsep{\fill}}lrrrrrrrr@{}}
\toprule
& \multicolumn{2}{c}{10\% misses} & \multicolumn{2}{c}{C} & \multicolumn{4}{c}{B}\\
\cmidrule(lr){2-3}\cmidrule(lr){4-5}\cmidrule(l){6-9}
Engine & Rate & P99 & Rate & P99 & FG & Incl. & Read P99 & Update P99\\
\midrule
@ROWS@
\bottomrule
\end{tabular*}
\par\endgroup

\lead{Why the update results require care.}
Over the same number of B transactions, RemixDB's median SST bytes
written in compaction rise from @MS@ to @ML@\,MiB and DiscoDB's from @DS@
to @DL@\,MiB. These totals come from the engines' logs. They do not measure
device traffic. Buffers, log thresholds, update locality and the fraction
of the database resident in memory all matter to this comparison.

\lead{Pairing.}
Rate ratios to DiscoDB are @CD@ on C and @BD@ on B. On B the ratio to
the fastest peer in each load is @BEST@. The two quantities differ when
the fastest alternative changes. Each range spans complete loads.
""",dict(ROWS="\n".join(rows),U=g.ratio("10",R,U),M=g.ratio("10",R,M),D=g.ratio("10",R,D),
         MS=amount("matched",M),ML=amount("scale",M),DS=amount("matched",D),DL=amount("scale",D),
         CD=g.ratio("C",R,D,span=True),BD=g.ratio("B",R,D,span=True),BEST=fastest(g,"B")))

def head_effect(p):
    return substitute(r"""
To include interference with background work, we also run B
with a 4\,MiB write buffer in both settings. Replacing the
temporary skip list with a comparison sort of distinct heads
changes flush CPU by a factor of @CPU@ and foreground throughput
by @FG@. Only part of the flush lies on the foreground path.
""",dict(CPU=p.ratio("B","route_group4","route_hash4","flush_cpu_us"),
         FG=p.ratio("B","route_group4","route_hash4",span=True)))

def ranks(all_data):
    out=io.StringIO()
    writer=csv.writer(out,lineterminator="\n")
    writer.writerow(["records","task","metric","denominator","pairs","wins","route_mops",
                     "median_ratio","min_ratio","max_ratio","omit_one_min","omit_one_max"])
    for n,g in all_data:
        for t in MAIN:
            if t not in g.groups:
                continue
            for f in (["qps","inclusive_qps"] if t in ("B","A") else ["qps"]):
                for k in (U,M,D,"fastest"):
                    ratios=g.fastest_ratios(t,R,(U,M,D),f) if k=="fastest" else g.ratios(t,R,k,f)
                    drop=[median(ratios[:i]+ratios[i+1:]) for i in range(len(ratios))]
                    writer.writerow([n,t,f,k,len(ratios),sum(v>1 for v in ratios),g.rate(t,R,f),
                                     *[fmt(x,6) for x in [median(ratios),min(ratios),max(ratios),min(drop),max(drop)]]])
    return out.getvalue()

if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--write",action="store_true")
    a=p.parse_args()
    m=original()
    g=Paired(read("scale/windows.csv"),dict.fromkeys((*POINTS,"C","B"),4),(R,U,M,D))
    data=ranks([(1000000,m),(10000000,g)])
    path=ROOT/"review_ratios.csv"
    if a.write:
        path.write_text(data)
    else:
        require(path.read_text()==data,"all matched denominators")
        verify({"main.tex":{"db":db_text(m),"transactions":ycsb_text(m),
                           "large":large(g),"abstracted result":highlight(g),"heads":head_effect(profile())},
                "experiments/controls.tex":{"matched":matched(m).split("\n",1)[1],
                                           "scale":big_page(g).split("\n",1)[1]},
                "experiments/scale/README.md":{"ten million keys":large_guide(g)}})
        print("Verified the full-value comparisons and omission of each individual load.")

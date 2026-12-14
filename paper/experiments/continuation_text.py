"""Typeset the verified, within-database restart-vs-resume comparison."""
import argparse
from collections import defaultdict
from statistics import median
from paired import fmt, interval, number, read, require, substitute, verify


def render(rows=None):
    if rows is None:
        rows=read("research/continuation/windows.csv")
    groups=defaultdict(list)
    for r in rows:
        groups[tuple(int(r[k]) for k in ("files","bits","misses"))].append(r)
    seeds={r["seed"] for r in rows}
    require(len(seeds)==6 and len(groups)==12,"files, width and domain")
    display=[]
    for files in (3,8):
        for width in (18,22):
            for m in (0,10,90):
                sample=groups[files,width,m]
                require(len(sample)==6 and {r["seed"] for r in sample}==seeds
                        and sum(r["first"]=="resume" for r in sample)==3,
                        "balanced execution within each database")
                def avg_count(k):
                    return median(number(r[k])/number(r["queries"]) for r in sample)
                fields=[str(files) if not m else "",str(width) if not m else "",str(m),
                        fmt(100*avg_count("shortened"),2),fmt(avg_count("restart_files")),
                        fmt(avg_count("resume_files")),
                        interval([number(r["speedup"]) for r in sample])]
                display.append(" & ".join(fields)+r"\\")
            display.append(r"\addlinespace[2pt]")

    def stats(bits):
        g=groups[8,bits,90]
        return (fmt(100*median(1-number(r["attempts_ratio"]) for r in g),1),
                fmt(median(number(r["speedup"]) for r in g)))

    low,rl=stats(18)
    standard,rs=stats(22)
    main=substitute(r"""
\paragraph{Where should a search resume?}
When the owner holds only a colliding key, we can skip all
earlier files even after the owner fails to answer. On eight
files with 90\% misses, continuing at the next file reduces
upper probes by @STD@\% at 22 bits and @LOW@\% at 18 bits.
The paired throughput ratios are @RS@ and @RL@, respectively
(supplement, page~13).
""",dict(STD=standard,LOW=low,RS=rs,RL=rl))
    extra=substitute(r"""
\heading{__}{Where to continue after an owner miss}
\lead{Does the lower bound still help after a collision?}
Let $S_1,\ldots,S_n$ be the files in search order and $S_j$ the
first file containing a member of the requested class. If $S_j$
cannot answer the query, an implementation can restart the search
at $S_1$, omitting $S_j$. However, none of $S_1,\ldots,S_{j-1}$
contains the class. Continuing at $S_{j+1}$ saves $j-1$ probes.
Both rules check the bottom range if required. An untrusted
entry gives neither rule permission to skip files.

\lead{Frozen layout.}
We split 300,000 distinct keys evenly among three or eight
overlapping files in one partition. Each file receives its own
flush. The keys are 32 bytes, the values 80 bytes and the block
target 1\,KiB. We stop compaction and pin the same file set for
each comparison. The two class widths use the same input keys and
request streams on separate databases. The shorter width induces
more collisions. An early owner can coincide with the very first
file, leaving nothing to skip.

\begingroup\small\centering
\captionof{table}{An upper probe counts a file considered before
filtering. Shorter gives the percentage of requests that save at
least one probe. The next two columns give probes per request.
The final column reports the paired ratio of throughput with
continuation to throughput with restart. Entries are medians over
six loads, with ranges in brackets.}
\begin{tabular*}{.98\linewidth}{@{\extracolsep{\fill}}rrrrrrr@{}}
\toprule
Files & Bits & Miss (\%) & Shorter (\%) & Restart & Resume & Throughput ratio\\
\midrule
@VALUES@
\bottomrule
\end{tabular*}
\par\endgroup

\lead{Checking every probe count.}
We build an independent first-file map from the generated keys.
For each rule we trace 65,536 requests per load and miss fraction.
The oracle knows which file holds the requested key, or that the
key is absent. It predicts the complete probe count from that
position, the first file of the class and the trust decision.
Every count agrees, including on absent keys whose class exists.
Both rules return the same checked values.

\lead{Measuring the two rules.}
Eight workers issue 4,194,304 requests per timed pass with the
trace disabled. Each request checks the outcome and all returned
bytes. The two passes use the same generator and per-thread draws.
Both rules run first three times per cell. We rotate the miss fractions.
The process has 256\,MiB and no swap. The database contains no
bottom keys or range deletions. This isolates the work saved on
upper files. The full-engine comparisons use restart.
""",dict(VALUES="\n".join(display[:-1])))
    return dict(main=main,extra=extra)


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--print",dest="part",choices=("main","extra"))
    part=p.parse_args().part
    output=render()
    if part:
        print(output[part])
    else:
        verify({"main.tex":{"continuation":output["main"]},
                "experiments/controls.tex":{"continuation":output["extra"].split("\n",1)[1]}})
        print("Verified continuation counts and throughput in 72 matched windows.")

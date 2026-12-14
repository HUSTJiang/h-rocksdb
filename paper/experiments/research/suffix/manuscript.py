"""Typeset the three-way maintenance comparison using the measured checkpoints."""
import argparse
import gzip
import json
from pathlib import Path
from statistics import median
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import check
import run

ORDERS = ("eager", "interleaved")
ARMS = ("marker","suffix","mask")
TOP = r"""\begin{table}[t]
\centering\small
\caption{Space and CPU for a single owner with markers (M), an
owner with the suffix test (S), and a mask of all positions (P).
Each entry is a median over six loads. Reads use one fixed
post-compaction view per load and schedule.}
\label{tab:ownership}
\begin{tabular*}{\linewidth}{@{\extracolsep{\fill}}lrrrrrr@{}}
\toprule
 & \multicolumn{3}{c}{Eager} & \multicolumn{3}{c}{Interleaved}\\
\cmidrule(lr){2-4}\cmidrule(l){5-7}
Measure & M & S & P & M & S & P\\
\midrule"""
END = r"""\bottomrule
\end{tabular*}
\end{table}"""


def statement(cost, reads, partial=False):
    def choose(kind, arm, pool=None):
        rows = {r["seed"]:r for r in (reads if pool else cost)
                if r["schedule"]==kind and r["arm"]==arm and r.get("pool")==pool}
        check.require(bool(rows) and (partial or set(rows)==set(run.SEEDS)), "seed coverage")
        return [rows[k] for k in sorted(rows)]

    def samples(kind, arm, key, pool=None):
        def value(x):
            if key == "probes":
                return x["probes"]/x["n"]
            if key == "ns":
                return x["cpu_ns"]/x["n"]/x["repetitions"]
            if key == "peak":
                return x[key]/1024
            if key == "cpu_ns":
                return x[key]/1e6
            return x[key]
        return [value(x) for x in choose(kind, arm, pool)]

    def ratio(kind, key, ref, pool=None):
        a = samples(kind,"suffix",key,pool)
        b = samples(kind,ref,key,pool)
        return [x/y for x,y in zip(a,b,strict=True)]

    def row(title,fmt,key,pool=None):
        values = [format(median(samples(k,a,key,pool)),fmt) for k in ORDERS for a in ARMS]
        return title + " & " + " & ".join(values) + r"\\"

    table = "\n".join([TOP, row("Peak (KiB)",".1f","peak"),
            row("Edit CPU (ms)",".2f","cpu_ns"),
            r"\midrule",r"\multicolumn{7}{@{}l}{Mean upper files probed per Get}\\",
            row("Upper hit",".3f","probes","upper_value"),
            row("Bottom hit",".4f","probes","bottom_value"),
            row("Deleted",".3f","probes","deleted"),
            row("Never present",".3f","probes","missing"),
            r"\midrule", row("Bottom (ns)",".0f","ns","bottom_value"), END])

    for name,num in zip(ORDERS,(35,25)):
        check.require(all(r["checkpoint"]==num and r["n"]==2048 for r in reads
                    if r["schedule"]==name),"same read checkpoint")
        for p in check.POOLS:
            for m in ("probes","clean"):
                check.require(samples(name,"suffix",m,p)==samples(name,"mask",m,p),
                              "different routed counts in this test")
    check.require(all(x["checks"]==51*34048 and
                  (x["arm"]=="marker" or x["retired"]==0) for x in cost),"oracle coverage")
    k = "interleaved"
    check.require(all(x==0 for x in samples("eager","suffix","erased")) and
                  all(x==10 for x in samples(k,"suffix","suffixes")),"suffix opportunities")
    check.require(all(x==3 for x in samples(k,"marker","probes","bottom_value")),"marker baseline")
    erased = samples(k,"suffix","erased")
    ns = ratio(k,"ns","marker","bottom_value")
    body = r"""
\paragraph{Is the first occurrence enough after compaction?}
We compare three policies on the same files. Our original
implementation leaves a marker when the owner disappears
without a replacement. The second uses the suffix test
(Section~\ref{sec:updates}). The third records all upper
positions in a 16-bit mask per class, using 64 sorted
copy-on-write shards. The mask can also tell a reader
which files it can skip after probing the first one.

We run two cycles of updates and deletions on 32,000 keys in
four routes, with 16-byte keys and 256-byte values. At each of
51 checkpoints we compare all three policies with the physical
locations of 34,048 keys. Each edit consumes the same capsule
views. We measure peak index allocation and editor CPU,
excluding shared file I/O and SST construction. For the reader
comparison we vary the index in the same Get path, with the
in-file shortcut off.

With eager compaction, the suffix rule clears no entries
(Table~\ref{tab:ownership}). Interleaving flushes with
compaction gives ten eligible edits per load. Clearing
@LO@--@HI@ entries cuts upper probes per bottom hit from
3.000 to @PROBES@. The corresponding reader CPU time is
@READER@\% of the cost with markers.
The suffix rule matches the mask's probe count in all four
query pools on both schedules. This equivalence need not
hold if an older file survives.

Relative to the mask, a single owner with the suffix test
saves @SPACE1@\% and @SPACE2@\% of peak space on the two
schedules. It costs $@CPU1@\times$ and $@CPU2@\times$
as much CPU time to maintain. The compact representation
trades more expensive edits for a smaller resident index.
"""
    fields = dict(LO=f"{min(erased):,}",HI=f"{max(erased):,}",READER=f"{100*median(ns):.1f}",
                  PROBES=f"{median(samples(k,'suffix','probes','bottom_value')):.4f}")
    for i,name in enumerate(ORDERS,1):
        fields["SPACE"+str(i)] = f"{100*(1-median(ratio(name,'peak','mask'))):.1f}"
        fields["CPU"+str(i)] = f"{median(ratio(name,'cpu_ns','mask')):.2f}"
    for token,v in fields.items():
        check.require(body.count("@"+token+"@")==1,"format field")
        body = body.replace("@"+token+"@",v)
    return table+"\n"+body.strip()


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--print", action="store_true",dest="emit")
    a = p.parse_args()
    cost, reads = check.audit(json.loads(gzip.decompress((HERE/"evidence.json.gz").read_bytes())))
    result = statement(cost, reads)
    if a.emit:
        print(result)
    else:
        check.require(result in (HERE.parents[2]/"main.tex").read_text(),"owner comparison in main.tex")
        print("Verified three-way space, edit, probe and reader comparisons.")


if __name__=="__main__":
    main()

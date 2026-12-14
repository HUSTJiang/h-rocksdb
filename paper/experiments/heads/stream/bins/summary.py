"""Report the paired sort and database outcomes in the guide and the supplement."""
import argparse
import sys
from pathlib import Path

HERE=Path(__file__).resolve().parent
EX=HERE.parents[2]
sys.path.insert(0,str(EX))
from paired import Paired, read, require, substitute

BASE="heads/stream/bins"
INPUTS=("distinct","updates","prefix")
ORDERS=(("",("ahead","gather","bins")),("/confirm",("ahead","cycle","compact")))


def comparisons():
    seen=set()
    results=[]
    for directory,names in ORDERS:
        root=BASE+directory
        micro=read(root+"/seeds.csv")
        runs=read(root+"/flush/flushes.csv")
        for rows in (micro,runs):
            seeds={r["seed"] for r in rows}
            require(len(seeds)==6 and not seen.intersection(seeds),"fresh inputs for each comparison")
            seen.update(seeds)
        walk=Paired(micro,dict.fromkeys(INPUTS,6),names,("workload","arm","seed","query_sum"))
        tasks=[e+"_"+t for e in ("route","upstream") for t in INPUTS[:2]]
        for r in runs:
            r["kind"]=r["engine"]+"_"+r["workload"]
            require(int(r["iterators"])==1 and int(r["rows"])==0,"one streaming cursor")
        db=Paired(runs,dict.fromkeys(tasks,6),names,("kind","arm","seed","digest"))
        results.append((names,walk,db))
    return results


def appendix(results):
    _,trial,_=results[0]
    _,walk,db=results[1]
    return substitute(r"""
\lead{Partitioning the heads.}
Prefetching groups of 16 nonempty buckets takes @G@ of the
ordering CPU on B. On new inputs we instead carry one displaced
head through a permutation cycle and double the bin count with
32-bit cursors. Relative to Prefetch, ordering CPU ratios are
@D@ on distinct keys and @B@ on updates. The \sys flush time
ratio on updates is @F@.
""",dict(G=trial.ratio("updates","gather","ahead","order_ns"),
         D=walk.ratio("distinct","compact","ahead","order_ns"),
         B=walk.ratio("updates","compact","ahead","order_ns"),
         F=db.ratio("route_updates","compact","ahead","wall_ns",True)))


def guide(results):
    tables=[]
    for (names,walk,db),(directory,_) in zip(results,ORDERS,strict=True):
        ref=names[0]
        base=directory.lstrip("/")+"/" if directory else ""
        lines=[f"[Walks]({base}seeds.csv) · [Walk ratios]({base}pairs.csv) · "
               f"[Blocking flushes]({base}flush/flushes.csv) · [Flush ratios]({base}flush/pairs.csv)",
               "", "| Input | Change | Order CPU | RouteLSM CPU | RouteLSM wall | RocksDB CPU | RocksDB wall |",
               "|---|---|---:|---:|---:|---:|---:|"]
        for t in INPUTS:
            for arm in names[1:]:
                row=[t,arm,walk.ratio(t,arm,ref,"order_ns",True)]
                for e in ("route","upstream"):
                    for f in ("cpu_ns","wall_ns"):
                        row.append(db.ratio(e+"_"+t,arm,ref,f,True) if t!="prefix" else "—")
                lines.append("| "+" | ".join(row)+" |")
        tables.append("\n".join(lines))
    return """# How to order the frozen heads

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

"""+tables[0]+"""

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

"""+tables[1]+"""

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
"""


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    a=p.add_mutually_exclusive_group()
    a.add_argument("--write", action="store_true")
    a.add_argument("--print",action="store_true",dest="show")
    args=p.parse_args()
    data=comparisons()
    if args.show:
        print(appendix(data))
    elif args.write:
        (HERE/"README.md").write_text(guide(data))
    else:
        require((HERE/"README.md").read_text()==guide(data),"sort comparisons")
        print("Verified separate CPU and wall-time ratios for both bucket comparisons.")

"""Report independent changes to chain navigation and immutable iteration."""
import argparse

from paired import Paired, fmt, read, require, substitute, verify

WORK=("distinct","updates","prefix")
LINK=("split","tagged","linked")
WALK=("linked","cursor","ahead")


def history():
    results=[]
    seen=set()
    for trial,arms in (("links",LINK),("stream",WALK)):
        rows=read(f"heads/{trial}/seeds.csv")
        p=Paired(rows,dict.fromkeys(WORK,6),arms,("workload","arm","seed","query_sum"))
        seeds={r["seed"] for r in rows}
        require(len(seeds)==6 and not seen.intersection(seeds),"independent replays")
        seen.update(seeds)
        for t in WORK:
            for name in ("distinct","hits"):
                require(all(p.vals(t,a,name)==p.vals(t,arms[0],name) for a in arms),"matched data")
        results.append(p)
    return results


def full():
    rows=read("heads/stream/flush/flushes.csv")
    tasks=("route_distinct","route_updates","upstream_distinct","upstream_updates")
    for r in rows:
        r["set"]=r["engine"]+"_"+r["workload"]
        require(int(r["records"])==49152 and int(r["iterators"])==1,"one table")
        require(int(r["rows"])==(393216 if r["arm"]=="linked" else 0),"pointer array")
    p=Paired(rows,dict.fromkeys(tasks,6),WALK,("set","arm","seed","digest"))
    for t in tasks:
        require(all(p.vals(t,a,"heads")==p.vals(t,"linked","heads") for a in WALK),"same keys")
    return p


def partial():
    link,walk=history()
    return substitute(r"""
\heading{__}{From individual versions to a full flush}

\lead{Why compare just the sequence?}
Once two complete user keys match, the memtable comparator orders
versions by sequence. Using the full eight-byte tag here would also compare
record types. In a discarded variant, a value and a deletion at one sequence
then changed places. We check ties, insertion out of sequence and concurrent
publication against a reference order before timing each implementation.

\lead{Removing an indirection.}
In the first two panels, a bucket initially points to a separate node for
each key. We first specialize sequence comparison and then move the
bucket link into the newest version. During replacement, the new version
inherits the previous head's link to the next key. A reader that still
holds the old head can finish following its links. One thread inserts
and several can read. With updates drawn from B, the direct head takes
@GET@ of the original Get CPU time and @ARENA@ of the arena space.

\chart{figures/iteration.pdf}{Thread CPU time. Points give medians and
whiskers span six seeds. Each seed rotates three methods through three
positions and contributes its median. Construction includes the bucket
array and 49,152 inserts. We then time 262,144 point queries. Panel (c)
uses fresh seeds and includes both ordering and forward traversal.
The prefix case replaces the first eight bytes of every B key with
the same string.}

\lead{Deferring the revision array.}
After the last insert, a forward scan can walk directly from each sorted
head along its older versions. A seek by key or reverse step builds the
array on demand. A mutable iterator still captures all rows when created.
On B updates, streaming takes @STREAM@ of the direct head's ordering
time. Prefetching the head eight distinct keys ahead brings the ratio
to @AHEAD@. With only unique keys the latter ratio is @UNIQUE@.
Each ratio pairs the same inputs within its own experiment.
""",dict(GET=link.ratio("updates","linked","split","lookup_ns",True),
         ARENA=link.ratio("updates","linked","split","arena"),
         STREAM=walk.ratio("updates","cursor","linked","order_ns"),
         AHEAD=walk.ratio("updates","ahead","linked","order_ns",True),
         UNIQUE=walk.ratio("distinct","ahead","linked","order_ns")))


def complete(p):
    lines=[]
    for engine,title in (("route","RouteLSM"),("upstream","RocksDB")):
        for case,name in (("distinct","Unique"),("updates","B updates")):
            t=engine+"_"+case
            row=[title,name,fmt(p.mid(t,"linked","heads")/1024,1)]
            row.extend(fmt(p.mid(t,a,"wall_ns")/1e6,2) for a in WALK)
            row.append(p.ratio(t,"ahead","linked","wall_ns",True))
            lines.append(" & ".join(row)+r"\\")
    return substitute(r"""
\lead{Does the file writer use this path?}
We load a fresh 16\,MiB memtable, take a snapshot halfway through
49,152 inserts and time one blocking \code{Flush}. The API call includes
writing SSTables. Each of the 72 calls creates one ordered iterator.
The direct head reserves 384\,KiB for revision pointers. Neither streaming
variant allocates this array. All three retain the head array during sorting.
These capacity counts exclude allocator overhead and other engine memory.

\begin{center}
\small
\begin{tabular*}{.99\linewidth}{@{\extracolsep{\fill}}llrrrrr@{}}
\toprule
& & Head array & \multicolumn{3}{c}{Flush time (ms)} & Prefetch / direct \\
\cmidrule(lr){4-6}
Engine & Input & (KiB) & Direct & Stream & Prefetch & Median [range] \\
\midrule
@LINES@
\bottomrule
\end{tabular*}
\captionof{table}{Wall time for six matched loads. We check all visible
keys and values at the snapshot and latest sequence after each flush
and recheck the latest state after reopen.}
\end{center}
""",dict(LINES="\n".join(lines)))


def main():
    _,walk=history()
    p=full()
    return substitute(r"""
Streaming revisions from sorted heads and prefetching eight
heads ahead saves a 384\,KiB pointer array on this input.
Relative to materializing the array, ordering takes @CPU@ of
the CPU time. With file construction and I/O included, the
paired elapsed-time ratio for a blocking \code{Flush} in \sys
is @WALL@. The improvement in ordering does not consistently
shorten the entire flush (supplement, page~11).
""", dict(CPU=walk.ratio("updates","ahead","linked","order_ns"),
          WALL=p.ratio("route_updates","ahead","linked","wall_ns",True)))


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--print",dest="part",choices=("history","extra","main"))
    a=p.parse_args()
    body=partial()
    if a.part!="history":
        body+="\n\n"+complete(full())
    if a.part:
        print(main() if a.part=="main" else body)
    else:
        verify({"main.tex":{"streaming flush":main()},
                "experiments/controls.tex":{"iteration and flush":body.split("\n",1)[1]}})
        print("Verified chain traversal and explicit flush measurements.")

"""Recompute the single-client comparisons, pairing on the load and request seeds."""
import argparse

from paired import Paired, fmt, read, require, substitute, verify

SOURCES = (
    ("RocksDB", "upstream"), ("RocksDB*", "upstream_small"),
    ("RocksDB*, mapped WAL", "upstream_mapped"),
    ("RemixDB", "remix"), ("DiscoDB", "disco"),
    (r"\sys", "route"), ("RouteLSM*", "route_small"),
    ("RouteLSM*, mapped WAL", "route_mapped"))
RANGES = (("RocksDB", "upstream"), ("RemixDB", "remix"), ("DiscoDB", "disco"),
          (r"\sys", "route"), (r"\sys with grouped files", "route_group"))
P = [v for _,v in SOURCES]
E = [v+s for _,v in RANGES for s in ("", "_reuse")]
N = {"D":2097152,"E":65536,"F":1048576}


def observations(rows=None, sizes=None):
    data = read("extended/scans/windows.csv") if rows is None else rows
    s = Paired(data, dict.fromkeys("DEF",4) if sizes is None else sizes,
               {"D":P,"E":E,"F":P}, ("workload","arm","load","read"))
    for t in N:
        for a,g in s.groups[t].items():
            for key,item in g.items():
                baseline = s.groups[t]["route"][key]
                require(int(item["ops"])==N[t] and item["digest"]==baseline["digest"],
                        "workload or returned values")
                if t=="E":
                    count=int(item["opens"])
                    require(0<count<=int(item["scans"]), "cursor lifetime")
                    ref = "route_reuse" if a.endswith("_reuse") else "route"
                    require(count==int(s.groups[t][ref][key]["opens"]), "identical cursor rules")
                else:
                    require(int(item["opens"])==0,"scan outside E")
    return s


def short(s):
    return substitute(r"""
In four fresh E trials we place files with disjoint key spans
behind a common iterator. Files that share a key retain their
relative search order. Opening a new cursor per scan, grouping
changes throughput by a factor of @GAIN@ and scan P99 from
@BEFORE@ to @AFTER@\,$\mu$s. Reusing that cursor until the
next insert gives @REUSE@ of DiscoDB's rate under the same
reuse policy (supplement, page~9).
""", dict(GAIN=s.ratio("E","route_group","route",span=True),
          BEFORE=s.tail("E","route","p99_us"), AFTER=s.tail("E","route_group","p99_us"),
          REUSE=s.ratio("E","route_group_reuse","disco_reuse")))


def tables(s):
    def measurements(task,arm):
        return [fmt(s.mid(task,arm,f)/1000,1) for f in ("qps","drained_qps")]+[
               s.tail(task,arm,"p99_us"),s.tail(task,arm,"update_p99_us")]
    def table_row(items):
        return " & ".join(items)+r"\\"
    ranges = [table_row([label,*measurements("E",arm),*measurements("E",arm+"_reuse"),
                         s.ratio("E",arm+"_reuse",arm,span=True)]) for label,arm in RANGES]
    point = [table_row([label,*measurements("D",arm),*measurements("F",arm)])
             for label,arm in SOURCES]
    return "\n".join(ranges), "\n".join(point)


def extra(s):
    ranges,point=tables(s)
    return substitute(r"""
\heading{__}{What limits scans, inserts and read--modify--write?}
\lead{Two costs of a short scan.}
On YCSB E, a request names a start key and a row count. Opening
the iterator and positioning each of its children can dominate
reading the rows. We vary the set of children and the lifetime of
the cursor independently. All engines run one client with 262,144
warm reads and 65,536 timed transactions on a fresh database.
Four seed pairs control the order, values and lengths of the scans.

\lead{Grouping files.}
We walk files in their original precedence order. Each file goes
into the first group after the last group with an intersecting
user-key interval. This includes equal endpoints. One lazy child
per group needs at most one open file at a time. The implementation
retains the ordinary merge for unsupported read options, range
tombstone files and plans needing over 32 groups. A separate check
exercises 35,000 seeks per implementation across seven passes,
including historical reads.

\lead{Cursor lifetime.}
A fresh cursor opens on every scan. In reuse mode a new cursor
opens on the first scan after an insert and each scan seeks anew.
The client releases the cursor before writing. The median number of
opens drops from @FRESH@ to @REUSED@. Every engine returns the
same ordered key and value streams on each pair.

\begingroup\small\centering
\captionof{table}{YCSB E. Rates are thousands of transactions/s,
measured in the foreground (FG) and through drain (Incl.).
S and I are scan and insert P99 in $\mu$s. The last column compares
foreground rates within each pair. Brackets give the observed range.}
\begin{tabular*}{\linewidth}{@{\extracolsep{\fill}}lrrrrrrrrl@{}}
\toprule
 & \multicolumn{4}{c}{Fresh cursor} & \multicolumn{4}{c}{Reuse between inserts}&\\
\cmidrule(lr){2-5}\cmidrule(lr){6-9}
System & FG & Incl. & S & I & FG & Incl. & S & I & Reuse/fresh [range]\\
\midrule
@E@
\bottomrule
\end{tabular*}
\par\endgroup

\lead{Separating the changes.}
With a new cursor, grouping gives @GROUP@ of ordinary \sys throughput.
On grouped files the further change from reuse gives @MORE@.
A cheaper merge still has to identify the next key in order.
The point index supplies no successor relation.

\begingroup\small\centering
\captionof{table}{Single-client D and F on four new pairs each.
R denotes read P99 and W denotes insert or read--modify--write P99
in $\mu$s. Rates have the same units as above. Stars denote
the common small-block profile. Ordinary and mapped logs both
use automatic submission.}
\begin{tabular*}{.96\linewidth}{@{\extracolsep{\fill}}lrrrrrrrr@{}}
\toprule
&\multicolumn{4}{c}{D, 2,097,152 transactions}&\multicolumn{4}{c}{F, 1,048,576 transactions}\\
\cmidrule(lr){2-5}\cmidrule(lr){6-9}
System & FG & Incl. & R & W & FG & Incl. & R & W\\
\midrule
@POINT@
\bottomrule
\end{tabular*}
\par\endgroup

\lead{Update frequency.}
D inserts on 5\% of transactions. F issues a read followed by
a replacement on 50\%. On RouteLSM*, switching to a mapped WAL
gives @D@ of regular-log throughput on D and @F@ on F.
The client times both operations of a read--modify--write together.
The update is uncontented because the client runs alone.
""", dict(FRESH=f'{s.mid("E","route","opens"):,}'.removesuffix(".0"),
          REUSED=f'{s.mid("E","route_reuse","opens"):,}'.removesuffix(".0"),
          E=ranges, POINT=point, GROUP=s.ratio("E","route_group","route",span=True),
          MORE=s.ratio("E","route_group_reuse","route_group",span=True),
          D=s.ratio("D","route_mapped","route_small",span=True),
          F=s.ratio("F","route_mapped","route_small",span=True)))


if __name__=="__main__":
    a=argparse.ArgumentParser(description=__doc__)
    a.add_argument("--print",dest="part",choices=("main","extra"))
    args=a.parse_args()
    sample=observations()
    items={"main":short(sample),"extra":extra(sample)}
    if args.part:
        print(items[args.part])
    else:
        verify({"main.tex":{"scans":items["main"]},
                "experiments/controls.tex":{"cursor":items["extra"].split("\n",1)[1]}})
        print("Verified D, E and F comparisons on disjoint sets of loaded databases.")

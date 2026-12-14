"""Matched full-value throughput and sensitivity to omitting any single load."""
import argparse
import csv
import io
from statistics import median

import buffers_text as buffers
import systems_text as systems
from paired import D, M, R, ROOT, U, MAIN, POINTS, Paired, fmt, read, require

FASTEST = "fastest_peer"
GROUPS = ("arce", "reader/buffers", "scale")
ORDER = {
    "arce": (R, *systems.PEERS),
    "reader/buffers": (buffers.R, buffers.U, M, D),
    "scale": (R, U, M, D)
}
TITLES = {
    "arce": "1M keys, six systems and 4 MiB write buffers",
    "reader/buffers": "1M keys, four systems and 16 MiB write buffers",
    "scale": "10M keys, four systems and 4 MiB write buffers"
}


def load(name):
    if name == "reader/buffers":
        return buffers.measurements()
    if name == "arce":
        return systems.systems()
    return Paired(read("scale/windows.csv"), dict.fromkeys((*POINTS,"C","B"), 4), ORDER[name])


def measures(data, name):
    origin,*peers=ORDER[name]
    tasks = [t for t in (*MAIN,"B4") if t in data.groups]
    for t in tasks:
        metrics=["qps"]
        if t in ("B","B4","A"):
            metrics.append("inclusive_qps")
        for field in metrics:
            rates={a:data.vals(t,a,field) for a in ORDER[name]}
            rates[FASTEST]=[max(rates[a][i] for a in peers) for i in range(len(rates[origin]))]
            for b in [FASTEST,*peers]:
                ratios=[r/q for r,q in zip(rates[origin],rates[b],strict=True)]
                n=len(ratios)
                require(n>=3 and min(ratios)>0, "rates or count")
                omitted=[median(ratios[:i]+ratios[i+1:]) for i in range(n)]
                if b!=FASTEST:
                    require(ratios==data.ratios(t,origin,b,field),"pairing")
                else:
                    require(ratios==data.fastest_ratios(t,origin,peers,field),"per-load maximum")
                    require(sum(x>1 for x in ratios)==data.wins(t,origin,peers,field),"leader")
                    if name=="arce" and field=="qps":
                        require(fmt(median(ratios))==systems.fastest(data,t),"manuscript maximum")
                yield dict(study=name, task=t, field=field, numerator=origin, denominator=b,
                           pairs=n, wins=sum(x>1 for x in ratios), ties=ratios.count(1.),
                           median_rate=median(rates[origin]), median_peer_rate=median(rates[b]),
                           median_ratio=median(ratios), minimum=min(ratios), maximum=max(ratios),
                           omit_min=min(omitted), omit_max=max(omitted))


def guide(tables):
    parts=["""# Does one load determine the result?

Each row compares RouteLSM with the fastest other system **on that
same load and request stream**. The leader can change from one seed
to the next. A win requires a higher rate than every peer. Ratios are
formed within pairs before taking the median.

To check sensitivity, omit one complete matched set at a time and
recalculate the median. The final column spans these medians. A range
crossing 1 means that the ranking by median can depend on which run
is omitted. These are descriptive ranges. They do not estimate confidence
intervals. Several miss fractions use the same files, so we never pool
observations across rows.

The [CSV](stability.csv) also lists each individual denominator, ties,
and absolute rates in operations/s. Run
`python3 -B experiments/stability.py` from the paper directory to check
both files. The six-system and 10M experiments use the starred readers.
For 16 MiB we compare Route 16 with RocksDB 16, RemixDB and DiscoDB.
The two additional RouteLSM configurations in the buffer study isolate
specific design changes and do not compete as separate baselines.

The first four rows of each study use the full-value db_bench client.
C, B and A use single-field YCSB. B4 quadruples the number of B
transactions on separate databases. The through-drain rows charge the
final wait for pending work to the measured interval."""]
    for name,rows in tables.items():
        entries=[f"## {TITLES[name]}\n\n[All measured windows]({name}/windows.csv)\n",
                 "| Task | Timing | Wins | Median | Pair range | Omit one load |",
                 "|---|---|---:|---:|---:|---:|"]
        for r in rows:
            if r["denominator"]!=FASTEST:
                continue
            task=r["task"]
            if task in POINTS:
                task+="% misses"
            f="Foreground" if r["field"]=="qps" else "Through drain"
            def span(low,high):
                return f'{r[low]:.3f}–{r[high]:.3f}'
            entries.append(f'| {task} | {f} | {r["wins"]}/{r["pairs"]} | {r["median_ratio"]:.3f} | '
                           f'{span("minimum","maximum")} | {span("omit_min","omit_max")} |')
        parts.append("\n".join(entries))
    return "\n\n".join(parts)+"\n"


def csv_table(tables):
    out=io.StringIO()
    rows=[r for group in tables.values() for r in group]
    writer=csv.DictWriter(out,fieldnames=list(rows[0]),lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
    return out.getvalue()


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    action=parser.add_mutually_exclusive_group()
    action.add_argument("--write",action="store_true")
    action.add_argument("--show",choices=GROUPS)
    args=parser.parse_args()
    tables={n:list(measures(load(n),n)) for n in ([args.show] if args.show else GROUPS)}
    if args.show:
        print(guide(tables))
    else:
        for name,content in (("stability.csv",csv_table(tables)),("STABILITY.md",guide(tables))):
            if args.write:
                (ROOT/name).write_text(content)
            else:
                require((ROOT/name).read_text()==content,name)
        print("Verified pairwise rates, fastest competitors and all leave-one-load-out medians.")

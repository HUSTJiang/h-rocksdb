"""Check engine identities, filtered writes, request streams and every returned value."""
import argparse
from collections import Counter, defaultdict
from copy import deepcopy
import gzip
import json
from pathlib import Path
from statistics import median

from build_filter import HERE, sha, require, check as validate, lineage
import run_filter as run
from report_database import collect
from report_combo import metrics, check


def verify(data, partial=False, measured=True):
    p=data["plan"]
    b=p["build"]
    pilot=p["smoke"]
    cells=list(run.cells(pilot))
    require(p["cells"]==cells and p["drivers"]==run.drivers() and
            p["env"]==run.execute.ENV and p["settings"]==run.settings(pilot) and
            p["specs"]=={k:sha(run.execute.suite.spec(k)) for k in "CBA"},"registration")
    lineage(b,measured)
    if measured:
        proof=check.read(HERE/"checks.json")
        require(sha(HERE/"checks.json")==p["tests"] and proof["build"]==b,"validation")
        validate(proof)
    base=b["parent"]["parent"]["parent"]["base"]["input"]
    check.check_build(dict(p,build=base,cells=list(check.schedule(pilot)),
                           settings=dict(p["settings"],ops=check.OPS),drivers=check.drivers()),measured)
    if not pilot:
        require(len({c["load"] for c in cells})==len({c["read"] for c in cells})==12,"seed sets")
        for task in run.TASKS:
            g=[c for c in cells if c["workload"]==task]
            ranks=Counter((c["arm"],c["position"]) for c in g)
            adjacent=Counter((a["arm"],b["arm"]) for a,b in zip(g,g[1:]) if a["load"]==b["load"])
            require(len(ranks)==36 and len(adjacent)==30 and
                    set(ranks.values())==set(adjacent.values())=={1},"order balance")
    records=data["records"]
    require(set(records)=={c["tag"] for c in cells[:len(records)]},"prefix")
    if not partial:
        require(len(records)==len(cells),"database count")
    rows,pairs,streams=[],[],{}
    cfg=p["settings"]
    by=defaultdict(dict)
    for c in cells[:len(records)]:
        d=deepcopy(records[c["tag"]])
        require(d["program"]==b["programs"][run.mode(c)][c["engine"]+"_mix"],"linked executable")
        meta,writes=metrics(c,d,cfg["records"])
        (row,sig),=check.ycsb_window(c,d,cfg["records"],cfg["warm"])
        t=row["task"]
        key=(t,c["load"],c["read"])
        require(t==c["workload"] and streams.setdefault(key,sig)==sig,"matched requests")
        require(writes is None or writes==row["updates"],"writer count")
        row.update(meta)
        by[key][c["arm"]]=row
        rows.append(row)
    for (t,load,read),group in by.items():
        if not partial:
            require(set(group)==({"route_once","upstream_once"} if pilot else set(run.ARMS)),"arms")
        for a,u in group.items():
            for b,v in group.items():
                if a==b:
                    continue
                entry=dict(task=t,load=load,read=read,numerator=a,denominator=b)
                for field in (*check.KEYS,"lifecycle_cpu_s","writer_cpu_ns","group_size"):
                    entry[field]=u[field]/v[field] if v[field] and u[field]!="" else ""
                pairs.append(entry)
    return rows,pairs


def describe(rows,pairs):
    for t in run.TASKS:
        for a,b in (("route_once","route_both"),("upstream_once","upstream_both"),
                    ("route_once","remix"),("route_once","disco")):
            for f in ("qps","inclusive_qps","update_p99","lifecycle_cpu_s"):
                values=[p[f] for p in pairs if (p["task"],p["numerator"],p["denominator"])==(t,a,b)]
                if values:
                    print(t,a,b,f,len(values),f"{median(values):.4f} [{min(values):.4f},{max(values):.4f}]")
    print(len(rows),"verified windows")


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--raw",type=Path)
    parser.add_argument("--dest",type=Path,default=HERE)
    parser.add_argument("--progress",action="store_true")
    parser.add_argument("--rebuilt",action="store_true")
    a=parser.parse_args()
    path=a.dest/"evidence.json.gz"
    data=collect(a.raw,a.progress) if a.raw else json.loads(gzip.decompress(path.read_bytes()))
    rows,pairs=verify(data,a.progress,not a.rebuilt)
    describe(rows,pairs)
    if not a.progress and not data["plan"]["smoke"]:
        if a.raw:
            a.dest.mkdir(parents=True,exist_ok=True)
            path.write_bytes(gzip.compress(json.dumps(data).encode(),mtime=0))
        for name,records in (("windows.csv",rows),("pairs.csv",pairs)):
            f=a.dest/name
            if a.raw:
                f.write_text(check.table(records))
            require(f.read_text()==check.table(records),name)

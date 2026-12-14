"""Verify matched 16 MiB engine budgets and the paired memtable filter experiment."""
import argparse
from collections import Counter, defaultdict
from copy import deepcopy
import gzip
import json
from pathlib import Path
from statistics import median

from build_buffers import banners, capacity, HERE, EX, audit, lineage, sha, require
import run_buffers as run
from report_combo import metrics, check, TASKS

DEST = HERE


def collect(root, partial):
    p = check.read(root/"plan.json")
    del p["bin"]
    records={}
    for c in p["cells"]:
        src = root/c["tag"]/"record.json"
        if not partial or src.exists():
            records[c["tag"]] = check.read(src)
    return dict(plan=p, records=records)


def setup(p, measured):
    pilot=p["smoke"]
    b=p["build"]
    cells=list(run.schedule(pilot))
    require(p["cells"]==cells and p["drivers"]==run.drivers() and
            p["env"]==run.execute.ENV and p["settings"]==run.settings(pilot) and
            p["specs"]=={k:sha(run.execute.suite.spec(k)) for k in "CBA"},"schedule")
    lineage(b,measured)
    if measured:
        proof=check.read(HERE/"checks.json")
        require(sha(HERE/"checks.json")==p["tests"] and proof["build"]==b,"validation")
        audit(proof)
    base=b["parent"]["reader"]["parent"]["parent"]["base"]["input"]
    check.check_build(dict(p,build=base,cells=list(check.schedule(pilot)),
                           settings=dict(p["settings"],ops=check.OPS),drivers=check.drivers()),measured)
    if not pilot:
        require(len({c["load"] for c in cells})==len({c["read"] for c in cells})==30,"seed sets")
        for t in run.OPS:
            group=[c for c in cells if c["study"]==t]
            orders=Counter((c["arm"],c["position"]) for c in group)
            prev=Counter((x["arm"],y["arm"]) for x,y in zip(group,group[1:]) if x["load"]==y["load"])
            require(len(orders)==36 and len(prev)==30 and
                    set(orders.values())==set(prev.values())=={1},"balanced positions")


def verify(data, partial=False, measured=True):
    p=data["plan"]
    setup(p,measured)
    records=data["records"]
    require(set(records)=={c["tag"] for c in p["cells"][:len(records)]},"prefix")
    if not partial:
        require(len(records)==len(p["cells"]),"load count")
    rows, pairs, streams = [], [], {}
    groups=defaultdict(dict)
    cfg=p["settings"]
    for c in p["cells"][:len(records)]:
        item=deepcopy(records[c["tag"]])
        programs=p["build"]["binaries"]
        require(item.pop("selected")=={k:v for k,v in programs.items() if
                                       k.startswith(c["engine"]+"_")},"engine choice")
        meta,writes=metrics(c,item,cfg["records"])
        # These two readers yield windows lazily. Parse their open/reopen
        # records before restoring the original client configuration.
        with banners():
            if c["workload"]=="db":
                series=list(check.db_windows(c,item,cfg["records"]))
            elif c["workload"]=="C":
                series=list(check.ycsb_window(c,item,cfg["records"],cfg["warm"]))
            else:
                series=[capacity.bounded.mixed_window(c,item,cfg["records"],cfg["warm"])]
        for row,sig in series:
            if c["study"]=="B4":
                row["task"]="B4"
            k=row["task"],c["load"],c["read"]
            require(streams.setdefault(k,sig)==sig,"same per-worker requests")
            require(writes is None or writes==row["updates"],"one completion per update")
            row.update(meta)
            groups[k][c["arm"]]=row
            rows.append(row)
    for (t,load,read), group in groups.items():
        if not partial:
            require(set(group)==(run.pilot_arms(t if t in run.OPS else "db")
                    if p["smoke"] else set(run.PROFILES)),"arm set")
        for a,u in group.items():
            for b,v in group.items():
                if a==b:
                    continue
                r=dict(task=t,load=load,read=read,numerator=a,denominator=b)
                for f in (*check.KEYS,"lifecycle_cpu_s"):
                    r[f]=capacity.bounded.ratio(u[f],v[f])
                pairs.append(r)
    if not partial:
        require(len(rows)==(25 if p["smoke"] else 288),"trial count")
    return rows,pairs


def describe(rows,pairs):
    print("task", *run.PROFILES)
    for t in TASKS:
        values=[]
        for k in run.PROFILES:
            v=[r["qps"]/1e6 for r in rows if r["arm"]==k and r["task"]==t]
            values.append(f"{median(v):.3f}" if v else "-")
        print(t,*values)
        for f in (("qps","inclusive_qps") if t in ("B","B4","A") else ("qps",)):
            for den in ("route_filtered8","route_filtered16","upstream_plain16","remix","disco"):
                obs=[r[f] for r in pairs if r["task"]==t and
                     (r["numerator"],r["denominator"])==("route_plain16",den)]
                if obs:
                    print(t,den,f,len(obs),f"{median(obs):.3f} [{min(obs):.3f}, {max(obs):.3f}]")
    print(len(rows),"checked windows")


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--raw",type=Path)
    parser.add_argument("--dest",type=Path,default=DEST)
    parser.add_argument("--progress",action="store_true")
    parser.add_argument("--rebuilt",action="store_true")
    a=parser.parse_args()
    path=a.dest/"evidence.json.gz"
    data=collect(a.raw,a.progress) if a.raw else json.loads(gzip.decompress(path.read_bytes()))
    rows,pairs=verify(data,a.progress,not a.rebuilt)
    describe(rows,pairs)
    if not a.progress and not data["plan"]["smoke"]:
        if a.raw:
            a.dest.mkdir(parents=True, exist_ok=True)
            path.write_bytes(gzip.compress(json.dumps(data).encode(),mtime=0))
        for name,group in (("windows.csv",rows),("pairs.csv",pairs)):
            f=a.dest/name
            if a.raw:
                f.write_text(check.table(group))
            else:
                require(f.read_text()==check.table(group),name)

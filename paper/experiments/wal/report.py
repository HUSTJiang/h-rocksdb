"""Validate the actual file implementations, commands, data and worker streams."""
import argparse
from collections import defaultdict
from copy import deepcopy
import gzip
import json
import re
from statistics import median
import struct
import sys
from pathlib import Path

HERE=Path(__file__).resolve().parent
EX=HERE.parent
sys.path.insert(0,str(EX))
sys.path.insert(0,str(EX/"matched"))
from wal import run
from matched import check
from wal.build import require, sha, sources


def group(data,partial=False,original=True):
    plan=data["plan"]
    build=plan["build"]
    smoke=plan["smoke"]
    require(plan["cells"]==list(run.schedule(smoke)) and plan["settings"]==run.settings(smoke)
        and plan["drivers"]==run.drivers() and build["sources"]==sources()
        and plan["env"]==run.execute.ENV and plan["specs"]=={
            k:sha(run.execute.suite.spec(k)) for k in "CBA"},"registration")
    parent=build["input"]
    if original:
        path=EX/"matched/evidence.json.gz"
        if path.is_file():
            require(json.loads(gzip.decompress(path.read_bytes()))["plan"]["build"]==parent,
                    "matched library and client")
        check.check_build(dict(drivers=run.execute.drivers(),env=plan["env"],smoke=False,
                  cells=list(run.execute.schedule()),build=parent,specs=plan["specs"],
                  settings=dict(run.execute.SETTINGS,ops=run.execute.OPS)),True)
    for name in ("remix_get","disco_get","remix_mix","disco_mix","disco.so"):
        require(build["binaries"][name]==parent["binaries"][name], "author builds")
    require(build["compiler"]==parent["compiler"],"compiler")
    rows, comparisons, traces = [], [], {}
    by_group=defaultdict(dict)
    if not partial:
        require(set(data["records"])=={c["tag"] for c in plan["cells"]},"load count")
    for c in plan["cells"]:
        if c["tag"] not in data["records"] and partial:
            continue
        item=deepcopy(data["records"][c["tag"]])
        maps={}
        if c["engine"] in ("route","upstream"):
            for phase,opens in (("load",1),("run",2)):
                # Client stderr can split a histogram line. Check the raw hash
                # before stripping the exact log implementation reports.
                meta=item["metadata"][phase]
                require(check.digest(item[phase])==meta["log_sha256"],"raw log")
                expr=r"logfs mapped=(\d+) opened=(\d+)\n"
                counts=re.findall(expr,item[phase])
                require(len(counts)==opens and all(int(m)==int(c["mapped"]) and int(n)>0
                                                  for m,n in counts),"WAL behavior")
                maps[phase+"_wals"]=int(counts[0][1])
                item[phase]=re.sub(expr,"",item[phase])
                meta["log_sha256"]=check.digest(item[phase])
        else:
            require(set(item["footers"])=={k for k in item["run_files"] if k.endswith(".btx")},"files")
            for tail in item["footers"].values():
                _,_,_,keys,_,bloom,leaf=struct.unpack("<7I",bytes.fromhex(tail))
                require(keys and bloom==leaf==0,"table filters")
        (r,trace),=check.ycsb_window(c,item,plan["settings"]["records"],plan["settings"]["warm"])
        k=(c["study"],c["load"],c["read"])
        require(traces.setdefault(k,trace)==trace,"trace")
        r.update(task=k[0],load_wals=maps.get("load_wals",""),run_wals=maps.get("run_wals",""))
        rows.append(r)
        by_group[k][c["arm"]]=r
    for (task,load,read),g in by_group.items():
        if not partial:
            require(set(g)==set(run.ARMS),"paired coverage")
        for a in g:
            for b in g:
                if a==b:
                    continue
                comparisons.append(dict(task=task,load=load,read=read,numerator=a,denominator=b,
                                   **{key:g[a][key]/g[b][key] for key in check.KEYS}))
    return rows,comparisons


def describe(rows,pairs):
    for task in run.OPS:
        for arm in run.ARMS:
            sel=[r for r in rows if r["task"]==task and r["arm"]==arm]
            if sel:
                print(task,arm,len(sel),*[f"{median(r[k] for r in sel)/d:.3f}" for k,d in
                      zip(check.KEYS,(1e6,1e6,1,1))])
        for a,b in (("route_mapped","route_auto"),("upstream_mapped","upstream_auto"),
                    ("route_mapped","upstream_mapped"),("route_mapped","remix"),("route_mapped","disco")):
            for k in ("qps","inclusive_qps"):
                x=[p[k] for p in pairs if (p["task"],p["numerator"],p["denominator"])==(task,a,b)]
                if x:
                    print(task,a,b,k,f"{median(x):.4f} [{min(x):.4f}, {max(x):.4f}]",sum(v>1 for v in x))
    print(len(rows),"validated windows")


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--raw",type=Path)
    p.add_argument("--progress",action="store_true")
    p.add_argument("--rebuilt",action="store_true")
    p.add_argument("--dest",type=Path,default=HERE)
    a=p.parse_args()
    file=a.dest/"evidence.json.gz"
    data=check.collect(a.raw,a.progress) if a.raw else json.loads(gzip.decompress(file.read_bytes()))
    rows,pairs=group(data,a.progress,not a.rebuilt)
    describe(rows,pairs)
    if not (a.progress or data["plan"]["smoke"]):
        if a.raw:
            a.dest.mkdir(exist_ok=True,parents=True)
            file.write_bytes(gzip.compress(json.dumps(data).encode(),mtime=0))
        for name,series in (("windows.csv",rows),("pairs.csv",pairs)):
            if a.raw:
                (a.dest/name).write_text(check.table(series))
            else:
                require((a.dest/name).read_text()==check.table(series),name)

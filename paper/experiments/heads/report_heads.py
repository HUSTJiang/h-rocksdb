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
import run_heads as run
from build_heads import require,sha,inputs
from matched import check


def collect(root,partial):
    raw=check.collect(root,partial)
    for item in raw["records"].values():
        c=item["cell"]
        if c["engine"]!="route":
            continue
        logs=[]
        for f in (root/c["tag"]/"db").iterdir():
            if (f.name.startswith("rocksdb-") and f.name.endswith(".log")) or f.name.startswith("LOG"):
                lines=f.read_text().splitlines()
                logs.append(dict(first=lines[0].split()[0],sha=sha(f),events=[
                    line for line in lines if "Flush lasted " in line or '"event": "flush_finished"' in line]))
        item["logs"]=sorted(logs,key=lambda x:x["first"])
    return raw


def flush(r):
    if r["cell"]["engine"]!="route":
        return dict(flush_count="",flush_cpu_us="",flush_sum_us="")
    logs=r["logs"]
    require(len(logs)==3 and logs[0]["events"] and not logs[2]["events"] and
            logs[0]["first"]<logs[1]["first"]<logs[2]["first"],"engine log order")
    timings,done={},[]
    for line in logs[1]["events"]:
        if "Flush lasted " in line:
            m=re.search(r"\[index\] \[JOB (\d+)\] Flush lasted (\d+) microseconds, and (\d+) cpu microseconds",line)
            require(m,"flush text")
            j,wall,cpu=map(int,m.groups())
            require(j not in timings and wall and cpu,"job timing")
            timings[j]=(wall,cpu)
        else:
            event=json.loads(line.split("EVENT_LOG_v1 ")[-1])
            require(event["event"]=="flush_finished","flush event")
            done.append(event["job"])
    require(timings and sorted(timings)==sorted(done),"missing flush completion")
    return dict(flush_count=len(timings),flush_cpu_us=sum(cpu for _,cpu in timings.values()),
                flush_sum_us=sum(wall for wall,_ in timings.values()))


def group(data,partial=False,original=True):
    plan=data["plan"]
    build=plan["build"]
    smoke=plan["smoke"]
    require(plan["cells"]==list(run.schedule(smoke)) and plan["settings"]==run.settings(smoke)
        and plan["drivers"]==run.drivers() and build["sources"]==inputs()
        and plan["env"]==run.execute.ENV and plan["specs"]=={
            k:sha(run.execute.suite.spec(k)) for k in "CBA"},"registration")
    parent=build["base"]
    if original and not smoke:
        fixed=json.loads((HERE/"checks.json").read_text())
        require(fixed["build"]==build,"validation and timed binary")
        require(build["recovery"]==json.loads((EX/"wal/recovery.json").read_text())["build"]["repair"],
                "same recovery repair")
        path=EX/"wal/evidence.json.gz"
        if path.exists():
            require(json.loads(gzip.decompress(path.read_bytes()))["plan"]["build"]==parent,"base")
    require(build["libraries"]==dict(route=build["recovery"]["library"],
            upstream=parent["input"]["libraries"]["upstream"]),"libraries")
    for name in ("remix_get","disco_get","remix_mix","disco_mix","disco.so"):
        require(build["binaries"][name]==parent["binaries"][name], "author builds")
    require(build["compiler"]==parent["compiler"],"compiler")
    return validate_windows(data,partial,run.ARMS)


def validate_windows(data,partial,arms,annotate=None):
    plan=data["plan"]
    rows, comparisons, traces = [], [], {}
    by_group=defaultdict(dict)
    if not partial:
        require(set(data["records"])=={c["tag"] for c in plan["cells"]},"load count")
    for c in plan["cells"]:
        if c["tag"] not in data["records"] and partial:
            continue
        item=deepcopy(data["records"][c["tag"]])
        maps=annotate(item,c) if annotate else {}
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
        r.update(task=k[0],**flush(item),load_wals=maps.get("load_wals",""),run_wals=maps.get("run_wals",""))
        if annotate:
            r.update(groups=maps["groups"], group_size=maps["group_size"])
        rows.append(r)
        by_group[k][c["arm"]]=r
    for (task,load,read),g in by_group.items():
        if not partial:
            require(set(g)==set(arms[task]),"paired coverage")
        for a in g:
            for b in g:
                if a==b:
                    continue
                comparisons.append(dict(task=task,load=load,read=read,numerator=a,denominator=b,
                                   **{key:g[a][key]/g[b][key] for key in check.KEYS}))
    return rows,comparisons


def describe(rows,pairs):
    for task in run.OPS:
        for arm in run.ARMS[task]:
            sel=[r for r in rows if r["task"]==task and r["arm"]==arm]
            if sel:
                print(task,arm,len(sel),*[f"{median(r[k] for r in sel)/d:.3f}" for k,d in
                      zip(check.KEYS,(1e6,1e6,1,1))],
                      *[f"{median(r[k] for r in sel)/d:.3f}" for k,d in
                         [("flush_count",1),("flush_cpu_us",1e6)] if sel[0][k]!=""])
        for a,b in [("route_group4","route_hash4"),("route_group8","route_group4"),
                    ("route_group16","route_group4"),("route_group8m","route_group8"),
                    ("route_group8m","route_hash8m"),("route_group8m","upstream_group8m"),
                    ("route_group8m","remix"),("route_group8m","disco")]:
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
    data=collect(a.raw,a.progress) if a.raw else json.loads(gzip.decompress(file.read_bytes()))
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

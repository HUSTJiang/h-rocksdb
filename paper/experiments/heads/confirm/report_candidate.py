"""Audit per-file turnover, memtable selection, histories, clocks and streams."""
import argparse
import gzip
import json
from pathlib import Path
from statistics import median
import sys

import run_candidate as run
from build_candidate import EX, HERE, require, sha, sources as inputs
sys.path.insert(0,str(EX/"heads"))
from heads.report_heads import collect,validate_windows
from matched import check


def group(data,partial=False,original=True):
    plan=data["plan"]
    build=plan["build"]
    smoke=plan["smoke"]
    require(plan["cells"]==list(run.schedule(smoke)) and plan["settings"]==run.settings(smoke)
        and plan["drivers"]==run.drivers() and build["sources"]==inputs()
        and plan["env"]==run.execute.ENV and plan["specs"]=={
            k:sha(run.execute.suite.spec(k)) for k in "CBA"},"registration")
    parent=build["base"]
    if original:
        fixed=json.loads((HERE/"checks.json").read_text())
        require(fixed["build"]==build,"validation and timed binary")
        require(parent==json.loads((HERE.parent/"checks.json").read_text())["build"],"parent")
    for name in ("remix_get","disco_get","remix_mix","disco_mix","disco.so"):
        require(build["binaries"][name]==parent["binaries"][name], "author builds")
    require(build["compiler"]==parent["compiler"],"compiler")
    if not smoke:
        for task in run.OPS:
            order=[[c["arm"] for c in plan["cells"] if c["study"]==task and c["position"]==pos]
                   for pos in range(1,7)]
            require(all(set(col)==set(run.PROFILES) for col in order),"position balance")
            after={(a,b) for left,right in zip(order,order[1:]) for a,b in zip(left,right)}
            require(len(after)==30,"carryover balance")
    return validate_windows(data,partial,run.ARMS)


def describe(rows,pairs):
    for task in run.OPS:
        for arm in run.ARMS[task]:
            sel=[r for r in rows if r["task"]==task and r["arm"]==arm]
            if sel:
                print(task,arm,len(sel),*[f"{median(r[k] for r in sel)/d:.3f}" for k,d in
                      zip(check.KEYS,(1e6,1e6,1,1))],
                      *[f"{median(r[k] for r in sel)/d:.3f}" for k,d in
                         [("flush_count",1),("flush_cpu_us",1e6)] if sel[0][k]!=""])
        for a,b in [("route_split8m",k) for k in run.PROFILES if k!="route_split8m"]:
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

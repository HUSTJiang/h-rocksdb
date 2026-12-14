"""Ten million records under 2 GiB. Reuse the fixed profile and the exact clients."""
import argparse
import json
import os
from pathlib import Path
import sys

HERE=Path(__file__).resolve().parent
EX=HERE.parent
sys.path[:0]=[str(EX/"matched"),str(EX)]
import execute as base
from execute import sha,write,require
from interruptions.resume import run as resume
import workers

SEEDS=[(231013,241013),(231043,241037),(231079,241069),(231103,241103)]
ARMS=("route_small","disco","upstream_small","remix")
WILLIAMS=((0,1,3,2),(2,3,1,0),(1,2,0,3),(3,0,2,1))
OPS={k:base.OPS[k] for k in ("db","C","B")}


def schedule(pilot):
    for i,(load,read) in enumerate([(3203,3209)] if pilot else SEEDS):
        tests=list(OPS)
        for task in (tests if pilot else tests[i%3:]+tests[:i%3]):
            t=tests.index(task)
            offset=1000*t
            for j,index in enumerate(WILLIAMS[(i+t)%4],1):
                arm=ARMS[index]
                e,_,mode=arm.partition("_")
                yield dict(tag=f"{task}-{load+offset}-{arm}",engine=e,arm=arm,
                      workload=task,policy=mode or "original",order=j,position=j,
                      load=load+offset,read=read+offset,
                      misses=[base.dbbench.MISSES[x] for x in WILLIAMS[i]] if task=="db" else [],
                      ops=262144 if pilot else OPS[task])


def settings(pilot):
    return dict(base.SETTINGS,records=100000 if pilot else 10000000,
                warm=32768 if pilot else 1048576,budget_mib=2048,ops=OPS)


def sources():
    workers.verify(base)
    return base.drivers()|{str(f.relative_to(EX)):sha(f) for f in (HERE/"run_scale.py",HERE/"workers.py")}


def register(out,b,pilot):
    build=json.loads((b/"build.json").read_text())
    require(build["script"]==sha(EX/"matched/build.py") and build["source"]==sha(b/"adapter.cc")
            and all(sha(b/k)==v for k,v in build["binaries"].items()),"build")
    out.mkdir(parents=True)
    write(out/"plan.json",dict(created=base.datetime.now(base.timezone.utc).isoformat(),smoke=pilot,
          bin=str(b),build=build,drivers=sources(),cells=list(schedule(pilot)),settings=settings(pilot),
          env=base.ENV,specs={k:sha(base.suite.spec(k)) for k in "CBA"}))


def execute(out,lock,i):
    p=json.loads((out/"plan.json").read_text())
    require(p["cells"]==list(schedule(p["smoke"])) and p["drivers"]==sources()
            and p["settings"]==settings(p["smoke"]),"inputs")
    if i is None:
        resume("scale",out,lock)
        return
    c=p["cells"][i]
    bins=Path(p["bin"])
    files=p["build"]["binaries"]
    os.environ["MATCHED_POLICY"]=c["policy"]
    cfg=dict(p["settings"],ops=c["ops"])
    if c["workload"]=="db":
        workers.readrandom(bins,out/c["tag"],dict(build=dict(binaries=files,adapters=files),
                    records=cfg["records"],ops=c["ops"]),c)
    elif c["workload"]=="C":
        workers.readonly(bins,out,dict(settings=cfg,build=dict(files=files,
                  sources={"ycsb/compact/workloadc.spec":p["specs"]["C"]})),c)
    else:
        workers.mixed(bins,bins,out,dict(settings=cfg,specs=p["specs"],
                  build=dict(files=files,loaded_with=dict(files=files))),c)


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("action",choices=("register","run"))
    p.add_argument("--out",type=Path,required=True)
    p.add_argument("--bin",type=Path,default=Path("build/route-triptych/matched-bin"))
    p.add_argument("--pilot",action="store_true")
    p.add_argument("--lock",type=Path,default=Path("build/route-measure-dec12.lock"))
    p.add_argument("--cell",type=int)
    a=p.parse_args()
    if a.action=="register":
        register(a.out.resolve(),a.bin.resolve(),a.pilot)
    else:
        execute(a.out.resolve(),a.lock,a.cell)

"""Confirm the partitioned hash iterator at 8 MiB with automatic WAL submission."""
import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path

from build_candidate import HERE, EX, require, sha, sources as inputs, write
from matched import execute

from interruptions.resume import run as resume

PROFILES=("route_group8m","disco","route_split8","upstream_split8m","remix","route_split8m")
OPS={"B":8388608,"B4":33554432,"A":4194304}
ARMS=dict.fromkeys(OPS,PROFILES)
SEEDS=[(271021,281017),(271043,281039),(271079,281063),
       (271091,281111),(271129,281137),(271157,281161)]
# Williams design over the six arms in each workload.
ROWS=tuple(tuple((v+i)%6 for v in (0,1,5,2,4,3)) for i in (0,3,1,4,2,5))


def schedule(pilot):
    for i,(base,request) in enumerate([(4559,4567)] if pilot else SEEDS):
        tasks=list(OPS)
        for study in (["B"] if pilot else tasks[i%3:]+tasks[:i%3]):
            t=tasks.index(study)
            names=[PROFILES[(a+2*t)%6] for a in ROWS[i]]
            load,read=base+t*1000,request+t*1000
            for pos,name in enumerate(names,1):
                engine,_,mode=name.partition("_")
                yield dict(tag=f"{study}-{load}-{name}",engine=engine,arm=name,
                      position=pos,study=study,workload=study[0],ops=262144 if pilot else OPS[study],
                      load=load,read=read,policy="small" if mode else "original",
                      mib=8 if mode else 4,mapped=mode.endswith("m"),
                      style="split" if mode.startswith("split") else "group")


def drivers():
    return execute.drivers()|inputs()|{"heads/confirm/run_candidate.py":sha(HERE/"run_candidate.py")}


def settings(pilot):
    cfg=dict(execute.SETTINGS,ops=OPS)
    if pilot:
        cfg.update(records=100000,warm=32768)
    return cfg


def register(out,b,pilot):
    build=json.loads((b/"build.json").read_text())
    require(inputs()==build["sources"] and sha(b/"adapter.cc")==build["adapter"]
            and all(sha(b/k)==v for k,v in build["binaries"].items()),"build manifest")
    require(json.loads((HERE/"checks.json").read_text())["build"]==build,"test the actual build first")
    out.mkdir(parents=True)
    write(out/"plan.json",dict(created=datetime.now(timezone.utc).isoformat(),smoke=pilot,
          bin=str(b),build=build,drivers=drivers(),cells=list(schedule(pilot)),settings=settings(pilot),
          env=execute.ENV,specs={k:sha(execute.suite.spec(k)) for k in "CBA"}))


def run(out,lock,index):
    p=json.loads((out/"plan.json").read_text())
    require(p["cells"]==list(schedule(p["smoke"])) and p["drivers"]==drivers(),"registration")
    if index is not None:
        c=p["cells"][index]
        os.environ.update(LOG_MMAP=str(int(c["mapped"])),HEAD_STYLE=c["style"],HEAD_SIZE=str(c["mib"]))
        execute.measure(out,p,c)
        return
    resume("confirmhash",out,lock)


if __name__=="__main__":
    a=argparse.ArgumentParser(description=__doc__)
    a.add_argument("action",choices=("register","run"))
    a.add_argument("--out",type=Path,required=True)
    a.add_argument("--bin",type=Path,default=Path("build/route-triptych/confirmhash-bin"))
    a.add_argument("--pilot",action="store_true")
    a.add_argument("--lock",type=Path,default=Path("build/route-measure-dec12.lock"))
    a.add_argument("--cell",type=int)
    p=a.parse_args()
    if p.action=="register":
        register(p.out.resolve(),p.bin.resolve(),p.pilot)
    else:
        run(p.out.resolve(),p.lock,p.cell)

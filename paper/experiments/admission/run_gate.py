"""Submit only the Puts already waiting at the end of the preceding batch."""
import argparse
import json
import os
from pathlib import Path
import sys

from build_gate import HERE,EX,sha,require,write,sources
from matched import execute
from interruptions.resume import run as resume

SEEDS=[(191017,201019),(191041,201041),(191071,201071),(191107,201113)]
# No buffering across acknowledged writes. 4, 8, 16 = write buffer MiB.
# q = queue, h = hash without queue, g = grouped keys with queue, m = mapped log.
B=("route_h4","remix","upstream_q8m","route_q4","route_q8m","route_q16m",
   "route_h8m","disco","upstream_h8m","route_g8m","route_q8","upstream_q4")
AB=("route_h8m","upstream_q8m","remix","route_q8m","disco","upstream_h8m")
ARMS={"B":B,"B4":AB,"A":AB}
OPS={"B":8388608,"B4":33554432,"A":4194304}


def schedule(pilot):
    for i,(seed,request) in enumerate([(1181,1193)] if pilot else SEEDS):
        for t,study in enumerate(["B"] if pilot else ARMS):
            # First two sets reverse engine order. Second pair also rotates it.
            names=ARMS[study]
            j=(i//2*3+t)%len(names)
            names=names[j:]+names[:j]
            if (i+t)%2:
                names=names[::-1]
            for pos,name in enumerate(names,1):
                engine,_,mode=name.partition("_")
                load,read=seed+t*1000,request+t*1000
                yield dict(tag=f"{study}-{load}-{name}",engine=engine,arm=name,load=load,read=read,
                     study=study,workload=study[0],position=pos,ops=262144 if pilot else OPS[study],
                     policy="small" if mode else "original",
                     mib=int("".join(c for c in mode if c.isdigit()) or 4),mapped=mode.endswith("m"),
                     style="group" if mode.startswith("g") else "hash",gate=mode.startswith(("q","g")))


def settings(pilot):
    cfg=dict(execute.SETTINGS,ops=OPS)
    if pilot:
        cfg.update(records=100000,warm=32768)
    return cfg


def drivers():
    return execute.drivers()|sources()|{"admission/run_gate.py":sha(HERE/"run_gate.py")}


def register(out,b,pilot):
    build=json.loads((b/"build.json").read_text())
    require(sources()==build["sources"] and sha(b/"adapter.cc")==build["adapter"] and
            all(sha(b/k)==v for k,v in build["binaries"].items()),"build")
    out.mkdir(parents=True)
    write(out/"plan.json",dict(created=execute.datetime.now(execute.timezone.utc).isoformat(),smoke=pilot,
          bin=str(b),build=build,drivers=drivers(),cells=list(schedule(pilot)),settings=settings(pilot),
          env=execute.ENV,specs={k:sha(execute.suite.spec(k)) for k in "CBA"}))


def run(out,lock,cell):
    plan=json.loads((out/"plan.json").read_text())
    require(plan["cells"]==list(schedule(plan["smoke"])) and plan["drivers"]==drivers(),"inputs")
    if cell is None:
        resume("gate",out,lock)
        return
    c=plan["cells"][cell]
    os.environ.update(LOG_MMAP=str(int(c["mapped"])),HEAD_STYLE=c["style"],HEAD_SIZE=str(c["mib"]),
                      PUT_QUEUE=str(int(c["gate"])))
    execute.measure(out,plan,c)


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("action",choices=("register","run"))
    p.add_argument("--out",type=Path,required=True)
    p.add_argument("--bin",type=Path,default=Path("build/route-triptych/gate-bin"))
    p.add_argument("--pilot",action="store_true")
    p.add_argument("--lock",type=Path,default=Path("build/route-measure-dec12.lock"))
    p.add_argument("--cell",type=int)
    a=p.parse_args()
    if a.action=="register":
        register(a.out.resolve(),a.bin.resolve(),a.pilot)
    else:
        run(a.out.resolve(),a.lock,a.cell)

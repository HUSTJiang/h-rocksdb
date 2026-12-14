"""Compare six profiles on fresh, balanced orders and identical request streams."""
import argparse
import json
import os
from pathlib import Path
from build_arce import HERE,EX,REV,LIB,sources,sha,require,write,base
from interruptions.resume import run as resume

SEEDS=((291017,301011),(291041,301031),(291071,301071),
       (291111,301119),(291149,301157),(291191,301193))
ARMS=("upstream_small","arce","disco","level","remix","route_small")
# Williams design for six treatments. Adjacent rows are reverses.
ROWS=tuple(tuple((v+i)%6 for v in (0,1,5,2,4,3)) for i in (0,3,1,4,2,5))
OPS=base.OPS
BANNER="E2 index=BlockBasedTable mmap=1 bloom_native=10 cache_mib=0 wb_mib=4 wal=1 sync=0"


def expect():
    for module in (base.dbbench,base.peers,base.suite):
        module.EXPECTED["arce"]=BANNER


def settings(pilot):
    return dict(base.SETTINGS,ops=OPS) | (dict(records=1000000,warm=65536) if pilot else {})


def drivers():
    return base.drivers()|sources()|{"arce/run_arce.py":sha(HERE/"run_arce.py")}


def schedule(pilot):
    for i,(seed,req) in enumerate([(4211,4229)] if pilot else SEEDS):
        tasks=list(OPS)
        for task in tasks[i%4:]+tasks[:i%4]:
            t=tasks.index(task)
            delta=1000*t
            domain=base.dbbench.MISSES[::(-1 if i>=4 else 1)]
            domain=domain[i%4:]+domain[:i%4]
            arms=[ARMS[(idx+t)%6] for idx in ROWS[i]]
            if pilot:
                arms=["arce","level"]
            for j,arm in enumerate(arms,1):
                eng,_,mode=arm.partition("_")
                if eng in ("arce","level"):
                    eng,mode="arce",arm
                yield dict(tag=f"{task}-{seed+delta}-{arm}",engine=eng,arm=arm,
                           workload=task,policy=mode or "original",order=j,position=j,
                           load=seed+delta,read=req+delta,misses=domain if task=="db" else [],
                           ops=262144 if pilot else OPS[task])


def register(out,b,pilot):
    build=json.loads((b/"build.json").read_text())
    require(build["revision"]==REV and build["source"]==sources() and
            all(sha(b/k)==v for k,v in build["binaries"].items()),"build")
    out.mkdir(parents=True)
    write(out/"plan.json",dict(created=base.datetime.now(base.timezone.utc).isoformat(),smoke=pilot,
          bin=str(b),build=build,drivers=drivers(),cells=list(schedule(pilot)),settings=settings(pilot),
          env=base.ENV,specs={k:sha(base.suite.spec(k)) for k in "CBA"}))


def execute(out,lock,i):
    p=json.loads((out/"plan.json").read_text())
    require(p["cells"]==list(schedule(p["smoke"])) and p["drivers"]==drivers()
            and p["settings"]==settings(p["smoke"]),"inputs")
    if i is None:
        resume("arce",out,lock)
        return
    c=p["cells"][i]
    if c["engine"]=="arce":
        require(sha(Path(p["bin"])/LIB)==p["build"]["binaries"][LIB],"engine bridge")
        os.environ["ARCE_TASK"]=c["workload"]
        expect()
    base.measure(out,p,c)


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("action",choices=("register","run"))
    p.add_argument("--out",type=Path,required=True)
    p.add_argument("--bin",type=Path,default=Path("build/route-triptych/arce-bin"))
    p.add_argument("--pilot",action="store_true")
    p.add_argument("--lock",type=Path,default=Path("build/route-measure-dec12.lock"))
    p.add_argument("--cell",type=int)
    a=p.parse_args()
    if a.action=="register":
        register(a.out.resolve(),a.bin.resolve(),a.pilot)
    else:
        execute(a.out.resolve(),a.lock,a.cell)

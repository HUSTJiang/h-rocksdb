"""Single-field B and A. Identical clients, fixed placement and automatic WAL."""
import argparse
from datetime import datetime, timezone
import fcntl
import json
import os
from pathlib import Path
import subprocess as sp
import sys

from build_heads import HERE, EX, require, sha, inputs, write
from matched import execute

B=("route_hash4","upstream_group8m","route_group4","disco","route_group8",
   "upstream_hash8m","route_hash8m","remix","route_group8m","route_group16")
LONG=("route_hash4","disco","route_group4","upstream_group8m",
      "remix","route_group8m","route_hash8m","route_group8")
A=("upstream_hash4","route_hash4","disco","route_group4","upstream_group8m",
   "route_hash8m","remix","route_group8m")
OPS={"B":8388608,"B4":33554432,"A":4194304}
ARMS=dict(B=B,B4=LONG,A=A)
SEEDS=[(151007,161011),(151037,161039),(151057,161069),
       (151091,161093),(151121,161113),(151163,161159)]


def schedule(pilot):
    for i,(base,request) in enumerate([(1997,2011)] if pilot else SEEDS):
        tasks=list(OPS)
        for study in (["B"] if pilot else tasks[i%3:]+tasks[:i%3]):
            if i>=4 and study!="B":
                continue
            t=tasks.index(study)
            names=ARMS[study]
            rotation=(i//2*3+t)%len(names)
            names=names[rotation:]+names[:rotation]
            if (i+t)%2:
                names=names[::-1]
            load,read=base+t*1000,request+t*1000
            for pos,name in enumerate(names,1):
                engine,_,mode=name.partition("_")
                width=int("".join(c for c in mode if c.isdigit()) or 4)
                yield dict(tag=f"{study}-{load}-{name}",engine=engine,arm=name,
                      position=pos,study=study,workload=study[0],ops=262144 if pilot else OPS[study],
                      load=load,read=read,policy="small" if mode else "original",
                      mib=width,mapped=mode.endswith("m"),style="group" if "group" in mode else "hash")


def drivers():
    return execute.drivers()|inputs()|{"heads/run_heads.py":sha(HERE/"run_heads.py")}


def settings(pilot):
    cfg=dict(execute.SETTINGS,ops=OPS)
    if pilot:
        cfg.update(records=100000,warm=32768)
    return cfg


def register(out,b,pilot):
    build=json.loads((b/"build.json").read_text())
    require(inputs()==build["sources"] and sha(b/"adapter.cc")==build["adapter"]
            and all(sha(b/k)==v for k,v in build["binaries"].items()),"build manifest")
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
    for i,c in enumerate(p["cells"]):
        if (out/c["tag"]/"complete.json").is_file():
            continue
        with lock.open("a") as f:
            fcntl.flock(f,fcntl.LOCK_EX)
            if (out/c["tag"]).exists():
                raise ValueError("interrupted run")
            print(datetime.now().isoformat(),i+1,c["tag"],flush=True)
            sp.run(["systemd-run","--user","--quiet","--scope","-p","MemoryMax=256M",
                    "-p","MemorySwapMax=0","taskset","-c","0-15",sys.executable,"-B",
                    HERE/"run_heads.py","run","--out",out,"--cell",str(i)],check=True)
    print("complete",len(p["cells"]))


if __name__=="__main__":
    a=argparse.ArgumentParser(description=__doc__)
    a.add_argument("action",choices=("register","run"))
    a.add_argument("--out",type=Path,required=True)
    a.add_argument("--bin",type=Path,default=Path("build/route-triptych/heads-bin"))
    a.add_argument("--pilot",action="store_true")
    a.add_argument("--lock",type=Path,default=Path("build/route-measure-dec12.lock"))
    a.add_argument("--cell",type=int)
    p=a.parse_args()
    if p.action=="register":
        register(p.out.resolve(),p.bin.resolve(),p.pilot)
    else:
        run(p.out.resolve(),p.lock,p.cell)

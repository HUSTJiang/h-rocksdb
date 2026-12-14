"""Matched automatic WAL variants. Every database uses the same locked input profile."""
import argparse
from datetime import datetime,timezone
import fcntl
import json
import os
from pathlib import Path
import subprocess as sp
import sys

HERE = Path(__file__).resolve().parent
EX = HERE.parent
sys.path.insert(0,str(EX))
from wal.build import require, sha, sources, write
from matched import execute

ARMS = ("route_auto","remix","upstream_mapped","route_mapped","disco","upstream_auto")
STREAMS = [(96103,106103),(96131,106129),(96149,106153),
           (96181,106187),(96211,106219),(96233,106241)]
OPS = {"B":8388608, "B4":33554432, "A":4194304}


def schedule(smoke):
    for i,(load,read) in enumerate([(1211,1301)] if smoke else STREAMS):
        tasks = ["B"] if smoke else list(OPS)
        for label in (tasks[i%3:]+tasks[:i%3]):
            if label == "A" and i>=4:
                continue
            t=list(OPS).index(label)
            j=(i//2+2*t)%len(ARMS)
            names=ARMS[j:]+ARMS[:j]
            if (i+t)%2:
                names=names[::-1]
            for pos,name in enumerate(names,1):
                engine,_,mode=name.partition("_")
                yield dict(tag=f"{label}-{load+1000*t}-{name}",workload=label[0],
                    study=label,arm=name,engine=engine,load=load+1000*t,read=read+1000*t,
                    policy="small" if mode else "original",mapped=mode=="mapped",position=pos,
                    ops=262144 if smoke else OPS[label])


def drivers():
    return execute.drivers()|{"wal/run.py":sha(HERE/"run.py")}


def settings(smoke):
    cfg=dict(execute.SETTINGS,ops=OPS)
    if smoke:
        cfg.update(records=100000,warm=32768)
    return cfg


def register(out,b,smoke):
    info=json.loads((b/"build.json").read_bytes())
    require(info["sources"]==sources() and info["adapter"]==sha(b/"adapter.cc")
            and all(sha(b/k)==h for k,h in info["binaries"].items()),"build")
    out.mkdir(parents=True)
    write(out/"plan.json",dict(created=datetime.now(timezone.utc).isoformat(),smoke=smoke,
          bin=str(b),build=info,drivers=drivers(),cells=list(schedule(smoke)),settings=settings(smoke),
          env=execute.ENV,specs={k:sha(execute.suite.spec(k)) for k in "CBA"}))


def run(out,lock,index):
    p=json.loads((out/"plan.json").read_text())
    require(p["drivers"]==drivers() and p["cells"]==list(schedule(p["smoke"])),"registered plan")
    if index is not None:
        c=p["cells"][index]
        os.environ["LOG_MMAP"]=str(int(c["mapped"]))
        execute.measure(out,p,c)
        return
    for j,c in enumerate(p["cells"]):
        with lock.open("a") as stream:
            fcntl.flock(stream,fcntl.LOCK_EX)
            if (out/c["tag"]).exists():
                require((out/c["tag"]/"complete.json").is_file(),"interrupted database")
                continue
            print(datetime.now().isoformat(),j+1,c["tag"],flush=True)
            sp.run(["systemd-run","--user","--scope","--quiet","-p","MemoryMax=256M",
                    "-p","MemorySwapMax=0","taskset","-c","0-15",sys.executable,"-B",
                    HERE/"run.py","run","--out",out,"--cell",str(j)],check=True)
    print("complete",len(p["cells"]))


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("action",choices=("register","run"))
    p.add_argument("--bin",type=Path,default=Path("build/route-triptych/wal-bin"))
    p.add_argument("--out",type=Path,required=True)
    p.add_argument("--lock",type=Path,default=Path("build/route-measure-dec12.lock"))
    p.add_argument("--cell",type=int)
    p.add_argument("--smoke",action="store_true")
    a=p.parse_args()
    if a.action=="register":
        register(a.out.resolve(),a.bin.resolve(),a.smoke)
    else:
        run(a.out.resolve(),a.lock.resolve(),a.cell)

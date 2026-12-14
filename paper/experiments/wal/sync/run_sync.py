"""Compare default acknowledgment and synchronization per Put on fresh loads."""
import argparse
from datetime import datetime, timezone
import fcntl
import os
from pathlib import Path
import subprocess as sp
import sys

import build_sync as b
from build_sync import HERE, EX, W, ENGINES, base, check, require, sha, write
import run_capacity as parent

SEEDS=((861013,871039),(861043,871067),(861071,871097),(861107,871123))
SETTINGS=dict(records=1000000,budget_mib=256,warm=parent.WARM,threads=8,cpus="0-15",
              swap_mib=0,mib=4)


def schedule(pilot):
    for i,(load,read) in enumerate([(851023,851053)] if pilot else SEEDS):
        for pos,index in enumerate(parent.ROWS[i]):
            e=ENGINES[index]
            modes=(True,) if pilot else (False,True)[::(-1 if (i+index)%2 else 1)]
            for j,sync in enumerate(modes):
                order=pos*len(modes)+j+1
                a=e+("_sync" if sync else "_default")
                yield dict(tag=f"B-{load}-{a}",engine=e,arm=a,load=load,read=read,
                           study="B",workload="B",ops=262144 if pilot else 2097152,
                           policy="original" if e in ("disco","remix") else "small",
                           mib=4,budget_mib=256,records=SETTINGS["records"],
                           sync=sync,position=order,order=order)


def drivers():
    return b.sources()|parent.drivers()|{"wal/sync/run_sync.py":sha(HERE/"run_sync.py")}


def register(root,directory,pilot):
    build=check.read(directory/"build.json")
    proof=check.read(directory/"checks.json")
    b.audit(proof,False)
    require(proof["build"]==build and all(sha(directory/k)==h for k,h in
            build["binaries"].items()),"validated programs")
    root.mkdir(parents=True)
    write(root/"plan.json",dict(created=datetime.now(timezone.utc).isoformat(),bin=str(directory),
          build=build,checks=sha(directory/"checks.json"),smoke=pilot,cells=list(schedule(pilot)),
          settings=SETTINGS,drivers=drivers(),env=base.ENV,
          specs={k:sha(base.suite.spec(k)) for k in "CBA"}))


def run(root,lock,index):
    p=check.read(root/"plan.json")
    require(p["cells"]==list(schedule(p["smoke"])) and p["drivers"]==drivers() and
            p["settings"]==SETTINGS and p["env"]==base.ENV,"registered inputs")
    if index is not None:
        c=p["cells"][index]
        os.environ.update(b.environment(c["engine"],c["sync"]))
        parent.measure(root,p,c)
        return
    gap=False
    for c in p["cells"]:
        d=root/c["tag"]
        if (d/"record.json").is_file():
            require(not gap and check.read(d/"record.json")["metadata"],"incomplete prefix")
        else:
            gap=True
            require(not d.exists(),"inspect interrupted cell "+c["tag"])
    for i,c in enumerate(p["cells"]):
        d=root/c["tag"]
        if (d/"record.json").is_file():
            continue
        with lock.open("a") as f:
            fcntl.flock(f,fcntl.LOCK_EX)
            require(not d.exists(),"overlapping run")
            print(datetime.now(timezone.utc).isoformat(),i+1,c["tag"],flush=True)
            sp.run(["systemd-run","--user","--scope","--quiet","-p","MemoryMax=256M",
                    "-p","MemorySwapMax=0","taskset","-c","0-15",sys.executable,"-B",
                    HERE/"run_sync.py","run","--raw",root,"--cell",str(i)],check=True)
    print("complete",len(p["cells"]))


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("action",choices=("register","run"))
    p.add_argument("--raw",type=Path,required=True)
    p.add_argument("--bin",type=Path,default=W/"sync-bin")
    p.add_argument("--pilot",action="store_true")
    p.add_argument("--lock",type=Path,default=Path("build/route-measure-dec12.lock"))
    p.add_argument("--cell",type=int)
    a=p.parse_args()
    if a.action=="register":
        register(a.raw.resolve(),a.bin.resolve(),a.pilot)
    else:
        run(a.raw.resolve(),a.lock,a.cell)

"""Fresh, serial experiments with the native 32-byte key in every condition."""
import argparse
from datetime import datetime,timezone
import fcntl
import json
import os
from pathlib import Path
import subprocess as sp
import sys
from build_routes import HERE, YCSB, sha, source_ids
from run import require, save
import run as base

SEEDS=[(111017,121019),(111049,121051),(111071,121079),(111109,121123)]
LAYOUTS={"r":"default","s":"domain","u":"upstream"}
ARMS=["s16","u64","r16","r64","s64","u16"]


def stage(pilot):
    # The pilot verifies the binding only. Use the same subjects in all
    # formal B/A sets and a separate read-only 16 MiB control.
    for i,(load,request) in enumerate([(1021,1031)] if pilot else SEEDS):
        order=["B","A","C"]
        order=order[i%3:]+order[:i%3]
        for work in (["B"] if pilot else order):
            t="BAC".index(work)
            delta=1000*t
            arms=[a for a in ARMS if work!="C" or a.endswith("16")]
            j=(i//2+2*t)%len(arms)
            arms=arms[j:]+arms[:j]
            if (i+t)%2:
                arms=arms[::-1]
            for pos,arm in enumerate(arms,1):
                yield dict(tag=f"{work}-{load+delta}-{arm}",arm=arm,position=pos,phase=work,
                           engine="upstream" if arm[0]=="u" else "route",load_seed=load+delta,
                           request_seed=request+delta,layout=LAYOUTS[arm[0]],write_buffer_mib=int(arm[1:]),
                           target_file_mib=4,cache_mib=0,restart=16 if arm[0]=="u" and work!="C" else 4,
                           records=100000 if pilot else 1000000,warm=32768 if pilot else 524288,
                           operations=524288 if pilot else base.OPS[work],threads=8,memory=2<<30)


def drivers():
    return source_ids()|{"run.py":sha(YCSB/"run.py"),"routes/run_routes.py":sha(HERE/"run_routes.py")}


def register(root,b,pilot):
    build=json.loads((b/"build.json").read_text())
    require(build["sources"]==source_ids() and all(sha(b/k)==v["executable"]
            for k,v in build["engines"].items()),"libraries")
    root.mkdir(parents=True)
    save(root/"protocol.json",dict(created=datetime.now(timezone.utc).isoformat(),bin=str(b),
         build=build,drivers=drivers(),pilot=pilot,cells=list(stage(pilot))))


def run(root,lock,index):
    p=json.loads((root/"protocol.json").read_text())
    require(p["drivers"]==drivers() and p["cells"]==list(stage(p["pilot"])),"inputs")
    if index is not None:
        c=p["cells"][index]
        b=Path(p["bin"])
        require(sha(b/("workload"+c["phase"].lower()+".spec"))==p["build"]["specs"][c["phase"]],"spec")
        os.environ.update(YCSB_BUFFER_MIB=str(c["write_buffer_mib"]),YCSB_SPLITS=c["layout"])
        if p["pilot"]:
            base.N,base.WARM,base.OPS[c["phase"]]=c["records"],c["warm"],c["operations"]
        base.scope(dict(c,build=str(b),out=str(root/c["tag"]),sha=p["build"]["engines"][c["engine"]]["executable"]))
        return
    for j,c in enumerate(p["cells"]):
        with lock.open("a") as fd:
            fcntl.flock(fd,fcntl.LOCK_EX)
            d=root/c["tag"]
            if d.exists():
                require((d/"result.json").is_file(),"incomplete run")
                continue
            print(datetime.now().isoformat(),j+1,c["tag"],flush=True)
            sp.run(["systemd-run","--user","--quiet","--scope","-p","MemoryMax=2G","-p","MemorySwapMax=0",
                    "taskset","-c","0-15",sys.executable,"-B",HERE/"run_routes.py","run",
                    "--out",root,"--cell",str(j)],check=True)
    print("complete",len(p["cells"]))


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("action",choices=("register","run"))
    p.add_argument("--bin",type=Path,default=Path("build/route-triptych/routes-bin"))
    p.add_argument("--out",type=Path,required=True)
    p.add_argument("--pilot",action="store_true")
    p.add_argument("--lock",type=Path,default=Path("build/route-measure-dec12.lock"))
    p.add_argument("--cell",type=int)
    a=p.parse_args()
    if a.action=="register":
        register(a.out.resolve(),a.bin.resolve(),a.pilot)
    else:
        run(a.out.resolve(),a.lock.resolve(),a.cell)

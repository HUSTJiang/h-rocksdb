"""Hold key bytes, row format and engine fixed. Extend the two update streams."""
import argparse
from datetime import datetime,timezone
import fcntl
import gzip
import json
import os
from pathlib import Path
import subprocess as sp
import sys

HERE=Path(__file__).resolve().parent
sys.path.insert(0,str(HERE.parent))
from run_routes import ARMS, LAYOUTS, YCSB, base, drivers, require, save, sha, source_ids
from report_routes import collect, check, table, report

SEEDS=[(171017,181019),(171041,181039),(171071,181081),(171101,181121)]
OPS=dict(B=67108864,A=8388608)


def schedule(pilot=False):
    require(not pilot,"use the short-run fixture")
    for i,(lo,rd) in enumerate(SEEDS):
        for phase in ("AB" if i%2 else "BA"):
            t=int(phase=="A")
            load,read=lo+1000*t,rd+1000*t
            j=(i//2+2*t)%len(ARMS)
            arms=ARMS[j:]+ARMS[:j]
            if (i+t)%2:
                arms=arms[::-1]
            for pos,arm in enumerate(arms,1):
                yield dict(tag=f"{phase}-{load}-{arm}",arm=arm,position=pos,phase=phase,
                       engine="upstream" if arm[0]=="u" else "route",load_seed=load,request_seed=read,
                       layout=LAYOUTS[arm[0]],write_buffer_mib=int(arm[1:]),target_file_mib=4,
                       cache_mib=0,restart=16 if arm[0]=="u" else 4,
                       records=1000000,warm=524288,operations=OPS[phase],threads=8,memory=2<<30)


def identity():
    return drivers()|{"routes/long/long_routes.py":sha(HERE/"long_routes.py")}


def register(root,b):
    info=json.loads((b/"build.json").read_bytes())
    require(info["sources"]==source_ids() and all(sha(b/k)==v["executable"]
            for k,v in info["engines"].items()),"engines")
    root.mkdir(parents=True)
    save(root/"protocol.json",dict(created=datetime.now(timezone.utc).isoformat(),bin=str(b),
         build=info,drivers=identity(),pilot=False,cells=list(schedule())))


def run(root,lock,index):
    p=json.loads((root/"protocol.json").read_text())
    require(p["drivers"]==identity() and p["cells"]==list(schedule()),"protocol")
    if index is not None:
        c=p["cells"][index]
        b=Path(p["bin"])
        phase=c["phase"]
        require(sha(b/f"workload{phase.lower()}.spec")==p["build"]["specs"][phase],"spec")
        os.environ.update(YCSB_BUFFER_MIB=str(c["write_buffer_mib"]),YCSB_SPLITS=c["layout"])
        base.OPS[phase]=c["operations"]
        base.scope(dict(c,build=str(b),out=str(root/c["tag"]),
                        sha=p["build"]["engines"][c["engine"]]["executable"]))
        return
    for i,c in enumerate(p["cells"]):
        if (root/c["tag"]/"result.json").is_file():
            continue
        with lock.open("a") as f:
            fcntl.flock(f,fcntl.LOCK_EX)
            require(not (root/c["tag"]).exists(),"incomplete cell")
            print(datetime.now().isoformat(),i+1,c["tag"],flush=True)
            sp.run(["systemd-run","--user","--scope","--quiet","-p","MemoryMax=2G",
                "-p","MemorySwapMax=0","taskset","-c","0-15",sys.executable,"-B",
                HERE/"long_routes.py","run","--raw",root,"--cell",str(i)],check=True)
    print("complete",len(p["cells"]))


def audit(raw,partial,dest,rebuilt):
    path=dest/"evidence.json.gz"
    data=collect(raw,partial) if raw else json.loads(gzip.decompress(path.read_bytes()))
    w,pairs=check(data,partial,not rebuilt,design=schedule,provenance=identity)
    short=HERE.parent/"evidence.json.gz"
    if not rebuilt and short.exists():
        parent=json.loads(gzip.decompress(short.read_bytes()))["plan"]
        require(parent["build"]==data["plan"]["build"],"same short-run binaries")
        require(not {c["load_seed"] for c in parent["cells"]} &
                    {c["load_seed"] for c in data["plan"]["cells"]},"independent loads")
    report(w,pairs)
    if not partial:
        if raw:
            dest.mkdir(exist_ok=True,parents=True)
            path.write_bytes(gzip.compress(json.dumps(data).encode(),mtime=0))
        for name,obs in (("windows.csv",w),("pairs.csv",pairs)):
            if raw:
                (dest/name).write_text(table(obs))
            else:
                require((dest/name).read_text()==table(obs),name)


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("action",choices=("register","run","check"),nargs="?",default="check")
    p.add_argument("--raw",type=Path)
    p.add_argument("--bin",type=Path,default=Path("build/route-triptych/routes-bin"))
    p.add_argument("--lock",type=Path,default=Path("build/route-measure-dec12.lock"))
    p.add_argument("--cell",type=int)
    p.add_argument("--dest",type=Path,default=HERE)
    p.add_argument("--progress",action="store_true")
    p.add_argument("--rebuilt",action="store_true")
    a=p.parse_args()
    if a.action=="register":
        register(a.raw.resolve(),a.bin.resolve())
    elif a.action=="run":
        run(a.raw.resolve(),a.lock,a.cell)
    else:
        audit(a.raw,a.progress,a.dest,a.rebuilt)

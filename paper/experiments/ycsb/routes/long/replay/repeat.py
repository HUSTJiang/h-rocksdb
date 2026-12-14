"""Sensitivity repeat of all six long-A configurations on load 172071.

The original raw run is retained. An independent exit validation issued
synchronous writes on the device during part of its first configuration.
This replay neither replaces nor pools observations with the original block.
"""
import argparse
from datetime import datetime, timezone
import fcntl
import gzip
import json
import os
from pathlib import Path
import subprocess as sp
import sys

HERE=Path(__file__).resolve().parent
sys.path.insert(0,str(HERE.parent))
import long_routes as study
from long_routes import require, sha, save, source_ids, YCSB, base, report, table


def schedule(pilot=False):
    return [c for c in study.schedule(pilot) if c["phase"]=="A" and c["load_seed"]==172071]


def identity():
    return study.identity()|{"routes/long/replay/repeat.py":sha(HERE/"repeat.py")}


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
                HERE/"repeat.py","run","--raw",root,"--cell",str(i)],check=True)
    print("complete",len(p["cells"]))


def audit(raw,partial,dest,rebuilt):
    archive=dest/"evidence.json.gz"
    data=study.collect(raw,partial) if raw else json.loads(gzip.decompress(archive.read_bytes()))
    rows,pairs=study.check(data,partial,not rebuilt,design=schedule,provenance=identity)
    require(len(schedule())==6 and (partial or len(rows)==6),"all configurations")
    if not rebuilt and not partial:
        f=HERE.parent/"evidence.json.gz"
        if f.is_file():
            prior=json.loads(gzip.decompress(f.read_bytes()))
        else:
            require(raw,"original evidence")
            prior=study.collect(raw.parent/"routes-long",True)
        require(prior["plan"]["build"]==data["plan"]["build"],"same binaries")
        original,_=study.check(prior,True,True,design=study.schedule,provenance=study.identity)
        index={r["arm"]:r for r in original if r["load_seed"]==172071 and r["phase"]=="A"}
        for r in rows:
            if r["arm"] not in index:
                require(raw and not f.is_file(),"missing original trace")
                continue
            old=index[r["arm"]]
            require(all(old[k]==r[k] for k in ("read","update","trace_sha256")),"same requests")
    report(rows,pairs)
    if not partial:
        if raw:
            dest.mkdir(exist_ok=True,parents=True)
            archive.write_bytes(gzip.compress(json.dumps(data).encode(),mtime=0))
        for name,obs in (("windows.csv",rows),("pairs.csv",pairs)):
            if raw:
                (dest/name).write_text(table(obs))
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

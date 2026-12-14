"""Registered comparison on single-field YCSB B with automatic WAL submission."""
from datetime import datetime, timezone
import argparse
import fcntl
import json
import os
from pathlib import Path
import subprocess as sp
import sys
from build_pages import HERE, EX, ARMS, audit, policy, sources, sha, write, require
from run_combo import ROWS, usage, execute

SEEDS = [(811013,821019), (811033,821049), (811063,821069),
         (811097,821107), (811127,821143), (811163,821183)]
PROFILES = ("route_file","disco","upstream_ahead","route_ahead","remix","route_map")


def schedule(smoke):
    for i,(load,read) in enumerate([(8243,8321)] if smoke else SEEDS):
        for j,k in enumerate(ROWS[i],1):
            arm = PROFILES[k]
            engine,_,kind = arm.partition("_")
            cell = dict(tag=f"B-{load}-{arm}",arm=arm,engine=engine,study="B",workload="B",
                        load=load,read=read,position=j,order=j,misses=[],
                        policy="small" if kind else "original",ops=262144 if smoke else 8388608)
            if kind:
                require(arm in ARMS,"arm")
                cell.update(style="split",mib=8,gate=True)
            yield cell


def settings(smoke):
    cfg = dict(execute.SETTINGS,ops=execute.OPS)
    if smoke:
        cfg.update(records=100000,warm=32768)
    return cfg


def inputs():
    return execute.drivers() | sources() | {str(f.relative_to(EX)):sha(f)
            for f in (HERE/"run_pages.py", EX/"combined/run_combo.py")}


def register(out, b, smoke):
    v = json.loads((b/"checks.json").read_bytes())
    audit(v,False)
    build = v["build"]
    require(all(sha(b/k)==h for k,h in build["binaries"].items()),"validation binaries")
    out.mkdir(parents=True)
    write(out/"plan.json",dict(created=datetime.now(timezone.utc).isoformat(), smoke=smoke,
          build=build, tests=sha(b/"checks.json"), bin=str(b), cells=list(schedule(smoke)),
          drivers=inputs(), settings=settings(smoke),env=execute.ENV,
          specs={k:sha(execute.suite.spec(k)) for k in "CBA"}))


def run(out,lock,index):
    p = json.loads((out/"plan.json").read_bytes())
    require(p["drivers"]==inputs() and p["cells"]==list(schedule(p["smoke"]))
            and p["settings"]==settings(p["smoke"]),"registration")
    if index is not None:
        c = p["cells"][index]
        if c["arm"] in ARMS:
            os.environ.update(policy(c["arm"].split("_")[1]))
        start = usage()
        execute.measure(out,p,c)
        write(out/c["tag"]/"process.json",dict(before=start,after=usage()))
        return
    for i,c in enumerate(p["cells"]):
        path = out/c["tag"]
        if (path/"process.json").is_file():
            continue
        with lock.open("a") as f:
            fcntl.flock(f,fcntl.LOCK_EX)
            require(not path.exists(),"interrupted or duplicate "+c["tag"])
            print(datetime.now(timezone.utc).isoformat(),i+1,c["tag"],flush=True)
            sp.run(["systemd-run","--user","--scope","--quiet","-p","MemoryMax=256M",
                    "-p","MemorySwapMax=0","taskset","-c","0-15",sys.executable,"-B",
                    HERE/"run_pages.py","run","--out",out,"--cell",str(i)],check=True)
    print("complete",len(p["cells"]),flush=True)


if __name__=="__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("action",choices=("register","run"))
    p.add_argument("--out",type=Path,required=True)
    p.add_argument("--bin",type=Path,default=Path("build/route-triptych/pages-bin"))
    p.add_argument("--pilot",action="store_true")
    p.add_argument("--lock",type=Path,default=Path("build/route-measure-dec12.lock"))
    p.add_argument("--cell",type=int)
    a = p.parse_args()
    if a.action=="register":
        register(a.out.resolve(),a.bin.resolve(),a.pilot)
    else:
        run(a.out.resolve(),a.lock,a.cell)

"""Register a fresh six-arm B/A trial. Both hosts use automatic, regular WAL writes."""
import argparse
from datetime import datetime, timezone
import fcntl
import os
from pathlib import Path
import subprocess as sp
import sys
import tempfile

from build_filter import MODES, EX, HERE, WORK, check, db, require, sha, sources, write
from run_database import common, execute, usage, ROWS, OPS, settings as original

ARMS=("route_both","disco","upstream_once","route_once","remix","upstream_both")
SEEDS=((451021,461021),(451037,461041),(451057,461069),
       (451097,461099),(451133,461123),(451171,461143))
TASKS=("B","A")


def cells(pilot):
    for i,(n,r) in enumerate([(5107,5119)] if pilot else SEEDS):
        for task in TASKS[::1 if i%2==0 else -1]:
            t=TASKS.index(task)
            load,read=n+1000*t,r+1000*t
            for j,k in enumerate(ROWS[i],1):
                a=ARMS[(k+t)%6]
                e,_,m=a.partition("_")
                if pilot and a not in ("route_once","upstream_once"):
                    continue
                c=dict(tag=f"{task}-{load}-{a}",engine=e,workload=task,arm=a,load=load,read=read,
                       position=j,order=j,misses=[],policy="small" if m else "original",
                       ops=262144 if pilot else OPS[task])
                if m:
                    c.update(style="linked",mib=8,gate=True)
                yield c


def mode(c):
    return c["arm"].partition("_")[2] or "both"


def settings(pilot):
    return dict(original(pilot),ops={k:OPS[k] for k in TASKS})


def drivers():
    return sources() | {"heads/bloom/run_filter.py":sha(HERE/"run_filter.py")}


def register(raw, directory, pilot):
    b=common.read(directory/"build.json")
    require(all(sha(directory/m/k)==h for m in MODES for k,h in b["programs"][m].items()),"inputs")
    proof=common.read(directory/"checks.json")
    require(proof["build"]==b,"validation build")
    check(proof,False)
    raw.mkdir(parents=True)
    write(raw/"plan.json",dict(created=datetime.now(timezone.utc).isoformat(),bin=str(directory),
          build=b,smoke=pilot,cells=list(cells(pilot)),settings=settings(pilot),drivers=drivers(),
          tests=sha(directory/"checks.json"),env=execute.ENV,
          specs={k:sha(execute.suite.spec(k)) for k in "CBA"}))


def measure(root,p,c):
    directory=Path(p["bin"])/mode(c)
    files=p["build"]["programs"][mode(c)]
    require(all(sha(directory/k)==h for k,h in files.items()),"client identity")
    if c["policy"]=="small":
        os.environ.update(db.policy("linked"))
    tag=c["tag"]
    out=root/tag
    out.mkdir()
    with tempfile.TemporaryDirectory(dir=out,prefix="trial-") as d:
        tmp=Path(d)
        try:
            before=usage()
            execute.measure(tmp,dict(p,bin=str(directory),build=dict(binaries=files)),c)
            after=usage()
            entry=common.collect_cell(tmp,c)
            entry["cpu"]=dict(before=before,after=after)
            entry["program"]=files[c["engine"]+"_mix"]
            write(out/"record.json",entry)
        except BaseException:
            if (tmp/tag).is_dir():
                (tmp/tag).rename(out/"failed")
            raise


def run(root,lock,index):
    p=common.read(root/"plan.json")
    require(p["cells"]==list(cells(p["smoke"])) and p["drivers"]==drivers() and
            p["settings"]==settings(p["smoke"]) and p["env"]==execute.ENV,"registered inputs")
    if index is not None:
        measure(root,p,p["cells"][index])
        return
    gap=False
    for c in p["cells"]:
        directory=root/c["tag"]
        if (directory/"record.json").is_file():
            require(not gap and common.read(directory/"record.json")["cpu"],"prefix")
        else:
            gap=True
            require(not directory.exists(),"inspect interrupted database "+c["tag"])
    for i,c in enumerate(p["cells"]):
        directory=root/c["tag"]
        if (directory/"record.json").is_file():
            continue
        with lock.open("a") as f:
            fcntl.flock(f,fcntl.LOCK_EX)
            require(not directory.exists(),"overlap")
            print(datetime.now(timezone.utc).isoformat(),i+1,c["tag"],flush=True)
            sp.run(["systemd-run","--user","--scope","--quiet","-p","MemoryMax=256M",
                    "-p","MemorySwapMax=0","taskset","-c","0-15",sys.executable,"-B",
                    HERE/"run_filter.py","run","--raw",root,"--cell",str(i)],check=True)
    print("complete",len(p["cells"]))


if __name__=="__main__":
    a=argparse.ArgumentParser(description=__doc__)
    a.add_argument("action",choices=("register","run"))
    a.add_argument("--raw",type=Path,required=True)
    a.add_argument("--bin",type=Path,default=WORK/"bloom-bin")
    a.add_argument("--pilot",action="store_true")
    a.add_argument("--lock",type=Path,default=Path("build/route-measure-dec12.lock"))
    a.add_argument("--cell",type=int)
    p=a.parse_args()
    if p.action=="register":
        register(p.raw.resolve(),p.bin.resolve(),p.pilot)
    else:
        run(p.raw.resolve(),p.lock,p.cell)

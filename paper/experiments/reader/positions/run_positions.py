"""Register one fixed reader and writer profile across five independent tasks."""
import argparse
from datetime import datetime, timezone
import fcntl
import json
import os
from pathlib import Path
import subprocess as sp
import sys
import tempfile

from build_positions import EX, HERE, VARIANTS, audit, policy, require, sources, sha, write
from report_combo import check as common
from run_combo import execute, settings, usage, OPS, ROWS

PROFILES = ("route_stream","disco","upstream_stream","route_reuse","remix","route_linked")
SEEDS = ((811037,831071),(811063,831097),(811111,831133),
         (811153,831181),(811213,831227),(811253,831277))


def pilot_arms(task):
    if task in ("B","db"):
        return {"route_reuse","route_stream","upstream_stream"}
    return set() if task=="B4" else {"route_reuse"}


def variant(c):
    return c["arm"].partition("_")[2] or "linked"


def schedule(pilot):
    tasks = list(OPS)
    for i,(ls,rs) in enumerate([(801073,821077)] if pilot else SEEDS):
        for task in tasks[i%5:]+tasks[:i%5]:
            j=tasks.index(task)
            load,read=ls+j*1000,rs+j*1000
            misses=execute.dbbench.MISSES[::(-1 if i>=4 else 1)]
            misses=misses[i%4:]+misses[:i%4]
            for pos,k in enumerate(ROWS[i],1):
                a=PROFILES[(k+j)%6]
                if pilot and a not in pilot_arms(task):
                    continue
                engine, _, mode = a.partition("_")
                c = dict(tag=f"{task}-{load}-{a}",study=task,arm=a,engine=engine,
                         workload=task[0] if task!="db" else "db",load=load,read=read,
                         position=pos,order=pos,policy="small" if mode else "original",
                         misses=misses if task=="db" else [],ops=262144 if pilot else OPS[task])
                if mode:
                    c.update(style=policy("linked")["HEAD_STYLE"],mib=8,gate=True)
                yield c


def drivers():
    return execute.drivers() | sources() | {
        str(p.relative_to(EX)):sha(p) for p in (HERE/"run_positions.py", EX/"combined/run_combo.py",
                                                 EX/"matched/check.py", EX/"combined/report_combo.py")}


def register(root, directory, pilot):
    b=common.read(directory/"build.json")
    require(all(sha(directory/v/k)==h for v in VARIANTS for k,h in b["binaries"][v].items()),
            "programs")
    tests=common.read(directory/"checks.json")
    require(tests["build"]==b,"validation run")
    audit(tests, False)
    root.mkdir(parents=True)
    write(root/"plan.json",dict(created=datetime.now(timezone.utc).isoformat(),smoke=pilot,
          bin=str(directory),build=b,tests=sha(directory/"checks.json"),cells=list(schedule(pilot)),
          settings=settings(pilot), drivers=drivers(),env=execute.ENV,
          specs={k:sha(execute.suite.spec(k)) for k in "CBA"}))


def measure(root, plan, c):
    directory=Path(plan["bin"])/variant(c)
    programs=plan["build"]["binaries"][variant(c)]
    require(all(sha(directory/name)==v for name,v in programs.items()),"selected programs")
    if c["policy"]=="small":
        os.environ.update(policy("linked"))
    out=root/c["tag"]
    out.mkdir()
    # The database lives until all client checks and file inventories have
    # finished. Archive the same per-cell payload as the other new runs before
    # the temporary directory releases space. Preserve failures separately.
    with tempfile.TemporaryDirectory(dir=out,prefix="trial-") as d:
        scratch=Path(d)
        try:
            before=usage()
            execute.measure(scratch,dict(plan,bin=str(directory),build=dict(binaries=programs)),c)
            after=usage()
            data=common.collect_cell(scratch,c)
            data["cpu"]=dict(before=before,after=after)
            data["selected"]={k:v for k,v in programs.items() if k.startswith(c["engine"]+"_")}
            write(out/"record.json",data)
        except BaseException:
            if (scratch/c["tag"]).is_dir():
                (scratch/c["tag"]).rename(out/"failed")
            raise


def run(root, lock, index):
    p=common.read(root/"plan.json")
    require(p["cells"]==list(schedule(p["smoke"])) and p["drivers"]==drivers() and
            p["settings"]==settings(p["smoke"]) and p["env"]==execute.ENV,"registered inputs")
    if index is not None:
        measure(root,p,p["cells"][index])
        return
    blocked=False
    for i,c in enumerate(p["cells"]):
        target=root/c["tag"]
        if (target/"record.json").exists():
            require(not blocked and common.read(target/"record.json")["cpu"],"non-prefix result")
        else:
            blocked=True
            require(not target.exists(),"inspect interrupted cell "+c["tag"])
    for i,c in enumerate(p["cells"]):
        target=root/c["tag"]
        if (target/"record.json").exists():
            continue
        with lock.open("a") as f:
            fcntl.flock(f, fcntl.LOCK_EX)
            require(not target.exists(),"overlapping run")
            print(datetime.now(timezone.utc).isoformat(),i+1,c["tag"],flush=True)
            sp.run(["systemd-run","--user","--scope","--quiet","-p","MemoryMax=256M",
                    "-p","MemorySwapMax=0","taskset","-c","0-15",sys.executable,"-B",
                    HERE/"run_positions.py","run","--raw",root,"--cell",str(i)],check=True)
    print("complete",len(p["cells"]))


if __name__=="__main__":
    a=argparse.ArgumentParser(description=__doc__)
    a.add_argument("action", choices=("register","run"))
    a.add_argument("--raw",type=Path,required=True)
    a.add_argument("--bin",type=Path,default=Path("build/route-triptych/positions-bin"))
    a.add_argument("--pilot",action="store_true")
    a.add_argument("--lock",type=Path,default=Path("build/route-measure-dec12.lock"))
    a.add_argument("--cell",type=int)
    p=a.parse_args()
    if p.action=="register":
        register(p.raw.resolve(),p.bin.resolve(),p.pilot)
    else:
        run(p.raw.resolve(),p.lock,p.cell)

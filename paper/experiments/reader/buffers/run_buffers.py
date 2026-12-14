"""Register six configurations with two matched 16 MiB read and write controls."""
import argparse
from datetime import datetime, timezone
import fcntl
import json
import os
from pathlib import Path
import subprocess as sp
import sys
import tempfile

from build_buffers import EX, HERE, banners, audit, policy, require, sources, sha, write
from report_combo import check as common
from run_combo import execute, settings, usage, OPS, ROWS

PROFILES=("route_filtered8","disco","route_plain16","remix","route_filtered16","upstream_plain16")
SEEDS=((921041,941047),(921079,941099),(921127,941131),
       (921173,941191),(921223,941231),(921263,941287))


def pilot_arms(task):
    if task=="B":
        return set(PROFILES)
    if task=="db":
        return {"route_plain16","upstream_plain16","remix","disco"}
    if task=="C":
        return {"remix","disco"}
    return {"route_filtered16"} if task=="A" else set()


def schedule(pilot):
    tasks = list(OPS)
    for i,(ls,rs) in enumerate([(911013,931025)] if pilot else SEEDS):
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
                    c.update(style="linked-off" if mode=="plain16" else "linked-on",
                             mib=int(policy(mode)["HEAD_SIZE"]),gate=True)
                else:
                    c.update(mib=16)
                yield c


def drivers():
    return execute.drivers() | sources() | {
        str(p.relative_to(EX)):sha(p) for p in (HERE/"run_buffers.py", EX/"combined/run_combo.py",
                                                 EX/"matched/check.py", EX/"combined/report_combo.py")}


def register(root, directory, pilot):
    b=common.read(directory/"build.json")
    require(all(sha(directory/k)==h for k,h in b["binaries"].items()),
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
    directory=Path(plan["bin"])
    programs=plan["build"]["binaries"]
    require(all(sha(directory/name)==v for name,v in programs.items()),"selected programs")
    if c["policy"]=="small":
        os.environ.update(policy(c["arm"].split("_")[1]))
    out=root/c["tag"]
    out.mkdir()
    # The database lives until all client checks and file inventories have
    # finished. Archive the same per-cell payload as the other new runs before
    # the temporary directory releases space. Preserve failures separately.
    with tempfile.TemporaryDirectory(dir=out,prefix="trial-") as d:
        scratch=Path(d)
        try:
            before=usage()
            with banners():
                execute.measure(scratch,plan,c)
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
                    HERE/"run_buffers.py","run","--raw",root,"--cell",str(i)],check=True)
    print("complete",len(p["cells"]))


if __name__=="__main__":
    a=argparse.ArgumentParser(description=__doc__)
    a.add_argument("action", choices=("register","run"))
    a.add_argument("--raw",type=Path,required=True)
    a.add_argument("--bin",type=Path,default=Path("build/route-triptych/buffers-bin"))
    a.add_argument("--pilot",action="store_true")
    a.add_argument("--lock",type=Path,default=Path("build/route-measure-dec12.lock"))
    a.add_argument("--cell",type=int)
    p=a.parse_args()
    if p.action=="register":
        register(p.raw.resolve(),p.bin.resolve(),p.pilot)
    else:
        run(p.raw.resolve(),p.lock,p.cell)

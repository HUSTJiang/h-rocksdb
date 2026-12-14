"""Pair each uniform A trace at two load-to-reopen memory budgets."""
import argparse
from datetime import datetime, timezone
import fcntl
import json
import os
from pathlib import Path
import re
import subprocess as sp
import sys
import tempfile

from build_pressure import HERE, EX, W, require, sha, sources, write
import run_uniform as uniform
from matched import check
from peers.run import ENV, EXPECTED, inventory

SEEDS = ((471037,481043),(471067,481049),(471071,481093),(471089,481121))
ARMS = ("upstream_small","disco","route_small","remix")
ROWS = ((0,1,3,2),(1,2,0,3),(2,3,1,0),(3,0,2,1))
BUDGETS = (256,512)


def cells(pilot):
    for i,(load,read) in enumerate([(6203,6247)] if pilot else SEEDS):
        for j,num in enumerate(ROWS[i]):
            arm=ARMS[num]
            engine,_,mode=arm.partition("_")
            # Every engine sees both budget orders twice. Each engine occupies
            # each position among the four paired trials once.
            for k,m in enumerate(BUDGETS[::1 if (i+num)%2==0 else -1]):
                if pilot and m != (256 if num%2 else 512):
                    continue
                yield dict(tag=f"A-{load}-{arm}-{m}",workload="A",arm=arm,engine=engine,
                           position=2*j+k+1,load=load,read=read,order=2*j+k+1,
                           policy=mode or "original",budget_mib=m,ops=262144 if pilot else 4194304)


def drivers():
    return uniform.drivers() | sources() | {str(f.relative_to(EX)):sha(f) for f in
          (HERE/"run_pressure.py",EX/"uniform/bounded.py",EX/"matched/check.py")}


def settings(pilot):
    return dict(uniform.settings(pilot),budget_mib=list(BUDGETS),ops={"A":4194304})


def register(raw,directory,pilot):
    b=check.read(directory/"build.json")
    require(all(sha(directory/k)==h for k,h in b["binaries"].items()) and b["sources"]==sources(),
            "client inputs")
    raw.mkdir(parents=True)
    write(raw/"plan.json",dict(created=datetime.now(timezone.utc).isoformat(),bin=str(directory),
          build=b,smoke=pilot,cells=list(cells(pilot)),settings=settings(pilot),drivers=drivers(),
          env=ENV,specs=uniform.specs()))


def stats(group):
    data=dict(line.split() for line in (group/"memory.stat").read_text().splitlines())
    return {k:int(data[k]) for k in
            ("file","anon","pgmajfault","workingset_refault_file","pgscan","pgsteal")}


def arm(tmp,p,c):
    group=Path("/sys/fs/cgroup")/Path("/proc/self/cgroup").read_text().strip().split("::")[1].lstrip("/")
    limits={"budget":int((group/"memory.max").read_text()),"swap":int((group/"memory.swap.max").read_text()),
            "cpus":sorted(os.sched_getaffinity(0))}
    require(limits==dict(budget=c["budget_mib"]<<20,swap=0,cpus=list(range(16))),"resource limits")
    cfg=p["settings"]
    bindir=Path(p["bin"])
    engine=c["engine"]
    require(sha(bindir/"disco.so")==p["build"]["binaries"]["disco.so"],"peer")
    directory=tmp/c["tag"]
    directory.mkdir()
    db=directory/"db"
    metadata={}
    snapshots={"before":stats(group)}
    for phase,work,kind in (("load","C","get"),("run","A","mix")):
        binary=bindir/(engine+"_"+kind)
        spec=uniform.HERE/("workload"+work.lower()+".spec")
        require(sha(binary)==p["build"]["binaries"][binary.name] and sha(spec)==p["specs"][work],
                "binary and spec")
        args=[binary]+(["load"] if phase=="load" else [])+[db,spec,cfg["records"],c["load"],
              c["read"],cfg["warm"],c["ops"]]
        write(directory/(phase+".args.json"),list(map(str,args)))
        log=directory/(phase+".log")
        with log.open("x") as f:
            status=sp.run(list(map(str,args)),stdout=f,stderr=sp.STDOUT,
                          env=os.environ|ENV|{"MATCHED_POLICY":c["policy"]}).returncode
        snapshots[phase]=stats(group)
        events=dict(line.split() for line in (group/"memory.events").read_text().splitlines())
        meta=dict(status=status,memory_events=events,peak=int((group/"memory.peak").read_text()),
                  log_sha256=sha(log))
        require(not status and int(events["oom_kill"])==0,log)
        text=log.read_text()
        require(EXPECTED[engine] in text,"engine")
        match=re.search(r"oracle=(\d+) rows=(\d+)",text)
        require(match and int(match[2])==cfg["records"],log)
        if engine in ("remix","disco"):
            require("drained=1 mt_bytes=0" in text,log)
        if phase=="load":
            oracle=match[1]
        else:
            require(oracle==match[1] and f'verified={cfg["records"]}\n' in text,log)
        files=inventory(db,engine)
        inv=directory/(phase+".inventory.json")
        write(inv,files)
        meta.update(inventory_sha256=sha(inv),immutable_bytes=sum(e["bytes"] for e in files.values()))
        metadata[phase]=meta
    write(directory/"complete.json",dict(cell=c,oracle=oracle,metadata=metadata,
                                         limits=limits,memory=snapshots))
    return check.collect_cell(tmp,c)


def measure(raw,p,c):
    out=raw/c["tag"]
    out.mkdir()
    with tempfile.TemporaryDirectory(dir=out,prefix="trial-") as d:
        tmp=Path(d)
        try:
            write(out/"record.json",arm(tmp,p,c))
        except BaseException:
            if (tmp/c["tag"]).is_dir():
                (tmp/c["tag"]).rename(out/"failed")
            raise


def run(raw,lock,index):
    p=check.read(raw/"plan.json")
    require(p["cells"]==list(cells(p["smoke"])) and p["drivers"]==drivers() and
            p["settings"]==settings(p["smoke"]) and p["specs"]==uniform.specs() and
            p["env"]==ENV,"registered inputs")
    if index is not None:
        measure(raw,p,p["cells"][index])
        return
    gap=False
    for c in p["cells"]:
        folder=raw/c["tag"]
        if (folder/"record.json").is_file():
            require(not gap and check.read(folder/"record.json")["cell"]==c,"prefix")
        else:
            gap=True
            require(not folder.exists(),"inspect interrupted cell "+c["tag"])
    for i,c in enumerate(p["cells"]):
        directory=raw/c["tag"]
        if (directory/"record.json").is_file():
            continue
        with lock.open("a") as f:
            fcntl.flock(f,fcntl.LOCK_EX)
            require(not directory.exists(),"overlap")
            print(datetime.now(timezone.utc).isoformat(),i+1,c["tag"],flush=True)
            sp.run(["systemd-run","--user","--scope","--quiet","-p",f'MemoryMax={c["budget_mib"]}M',
                    "-p","MemorySwapMax=0","taskset","-c","0-15",sys.executable,"-B",
                    HERE/"run_pressure.py","run","--raw",raw,"--cell",str(i)],check=True)
    print("complete",len(p["cells"]))


if __name__=="__main__":
    a=argparse.ArgumentParser(description=__doc__)
    a.add_argument("action",choices=("register","run"))
    a.add_argument("--raw",type=Path,required=True)
    a.add_argument("--bin",type=Path,default=W/"pressure-bin")
    a.add_argument("--pilot",action="store_true")
    a.add_argument("--lock",type=Path,default=Path("build/route-measure-dec12.lock"))
    a.add_argument("--cell",type=int)
    p=a.parse_args()
    if p.action=="register":
        register(p.raw.resolve(),p.bin.resolve(),p.pilot)
    else:
        run(p.raw.resolve(),p.lock,p.cell)

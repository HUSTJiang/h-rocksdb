"""Cross engine and buffer capacity in separate small B, large B and extended B runs."""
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

from build_capacity import (HERE,W,EX,base,scale,check,require,sha,write,banners,
                            WIDTHS,ENGINES,sources)

SEEDS=((611017,621047),(611041,621089),(611087,621113),(611123,621173))
TASKS={"small":(1000000,256,8388608),"large":(10000000,2048,8388608),
       "extended":(10000000,2048,33554432)}
PILOT={"small":(1000000,256,262144)}
ROWS=((0,1,3,2),(1,2,0,3),(2,3,1,0),(3,0,2,1))
WARM=1048576


def schedule(pilot):
    studies=PILOT if pilot else TASKS
    for i,(n,r) in enumerate([(510013,521079)] if pilot else SEEDS):
        tasks=list(studies)
        for t in tasks[i%len(tasks):]+tasks[:i%len(tasks)]:
            k=tasks.index(t)
            size,budget,ops=studies[t]
            load,read=n+1000*k,r+1000*k
            for j,num in enumerate(ROWS[(i+k)%4]):
                e=ENGINES[num]
                widths=WIDTHS[::1 if (i+num+k)%2==0 else -1] if not pilot else (32,)
                for pos,m in enumerate(widths):
                    a=e+"_"+str(m)
                    p=j*len(widths)+pos+1
                    yield dict(tag=f"{t}-{load}-{a}",study=t,engine=e,arm=a,position=p,order=p,
                               workload="B",load=load,read=read,mib=m,ops=ops,records=size,
                               budget_mib=budget,policy="small" if e in ("route","upstream") else "original")


def drivers():
    return sources()|{"scale/capacity/run_capacity.py":sha(HERE/"run_capacity.py")}


def settings(pilot):
    return dict(sizes={k:list(v) for k,v in (PILOT if pilot else TASKS).items()},
                widths=[32] if pilot else list(WIDTHS),warm=WARM,threads=8,cpus="0-15",
                swap_mib=0,limit_ns=1999000)


def register(root,directory,pilot):
    b=check.read(directory/"build.json")
    require(b["sources"]==sources() and all(sha(directory/k)==h for k,h in b["binaries"].items()),
            "original programs")
    root.mkdir(parents=True)
    write(root/"plan.json",dict(created=datetime.now(timezone.utc).isoformat(),bin=str(directory),
          smoke=pilot,build=b,cells=list(schedule(pilot)),settings=settings(pilot),drivers=drivers(),
          env=base.ENV,specs={k:sha(base.suite.spec(k)) for k in "CBA"}))


def events(directory,peer):
    # Keep complete matching lines and hashes for each log. Sorting by the
    # last modification follows three successive opens with no overlap.
    out=[]
    for f in sorted(directory.iterdir(),key=lambda p:p.stat().st_mtime_ns):
        if peer:
            if not f.name.startswith("log-"):
                continue
            pattern=r"\b(?:msstz_destroy hv|xdb_do_comp times-ms|msstz_open time) "
        else:
            if not (f.name.startswith("LOG") or (f.name.startswith("rocksdb-")
                                                 and f.name.endswith(".log"))):
                continue
            pattern=r'EVENT_LOG_v1 .*"event": "flush_finished"'
        lines=[s for s in f.read_text(errors="replace").splitlines() if re.search(pattern,s)]
        out.append(dict(name=f.name,mtime=f.stat().st_mtime_ns,sha=sha(f),entries=lines))
    return out


def measure(root,p,c):
    d=Path(p["bin"])
    files=p["build"]["binaries"]
    require(all(sha(d/k)==h for k,h in files.items()),"program identity")
    os.environ.update(MATCHED_POLICY=c["policy"],CAPACITY_MIB=str(c["mib"]))
    # The original 256 MiB module imports the same banner table under
    # a second module name. Set it explicitly in this single-cell process.
    base.suite.EXPECTED=base.peers.EXPECTED
    cfg=dict(records=c["records"],warm=WARM)
    fn=base.suite.arm if c["budget_mib"]==256 else scale.workers.mixed
    out=root/c["tag"]
    out.mkdir()
    with tempfile.TemporaryDirectory(dir=out,prefix="trial-") as td:
        scratch=Path(td)
        try:
            with banners(c["mib"]):
                fn(d,d,scratch,dict(settings=cfg,specs=p["specs"],
                   build=dict(files=files,loaded_with=dict(files=files))),c)
            data=check.collect_cell(scratch,c)
            data["events"]=events(scratch/c["tag"]/"db",c["engine"] in ("disco","remix"))
            write(out/"record.json",data)
        except BaseException:
            if (scratch/c["tag"]).exists():
                (scratch/c["tag"]).rename(out/"failed")
            raise


def run(root,lock,index):
    p=check.read(root/"plan.json")
    require(p["cells"]==list(schedule(p["smoke"])) and p["drivers"]==drivers() and
            p["settings"]==settings(p["smoke"]) and p["env"]==base.ENV,"registered inputs")
    if index is not None:
        measure(root,p,p["cells"][index])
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
            sp.run(["systemd-run","--user","--scope","--quiet","-p",f'MemoryMax={c["budget_mib"]}M',
                    "-p","MemorySwapMax=0","taskset","-c","0-15",sys.executable,"-B",
                    HERE/"run_capacity.py","run","--raw",root,"--cell",str(i)],check=True)
    print("complete",len(p["cells"]))


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("action",choices=("register","run"))
    p.add_argument("--raw",type=Path,required=True)
    p.add_argument("--bin",type=Path,default=W/"capacity-bin")
    p.add_argument("--pilot",action="store_true")
    p.add_argument("--lock",type=Path,default=Path("build/route-measure-dec12.lock"))
    p.add_argument("--cell",type=int)
    a=p.parse_args()
    if a.action=="register":
        register(a.raw.resolve(),a.bin.resolve(),a.pilot)
    else:
        run(a.raw.resolve(),a.lock,a.cell)

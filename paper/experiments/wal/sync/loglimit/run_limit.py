"""Reproduce the 8 MiB pilot condition and test 64 MiB peer WALs on fresh loads."""
import argparse
from datetime import datetime, timezone
import fcntl
from pathlib import Path
import os
import subprocess as sp
import sys
import tempfile

import build_limit as b
from build_limit import HERE, SYNC, W, EX, PEERS, WAL, shared, check, base, require, sha, write
import run_sync as prior
import run_capacity as parent

SETTINGS=prior.SETTINGS|dict(peer_wal_mib=64)


def schedule(pilot):
    if not pilot:
        for c in prior.schedule(False):
            yield dict(c,wal_mib=64)
        return
    for e,w in (("disco",8),("disco",64),("remix",64),("remix",8)):
        c=next(c for c in prior.schedule(True) if c["engine"]==e)
        yield dict(c,tag=c["tag"]+f"-wal{w}",wal_mib=w,
                   ops=262144 if w==8 else 2097152)


def drivers():
    return prior.drivers()|b.sources()|{"wal/sync/loglimit/run_limit.py":sha(HERE/"run_limit.py")}


def register(root,directory,pilot):
    build=check.read(directory/"build.json")
    proof=check.read(directory/"checks.json")
    b.verify(proof,False)
    require(proof["build"]==build and all(sha(directory/width/k)==h
            for width,v in build["profiles"].items() for k,h in v["binaries"].items()),"validated programs")
    root.mkdir(parents=True)
    write(root/"plan.json",dict(created=datetime.now(timezone.utc).isoformat(),bin=str(directory),
          build=build,checks=sha(directory/"checks.json"),smoke=pilot,cells=list(schedule(pilot)),
          settings=SETTINGS,drivers=drivers(),env=base.ENV,
          specs={k:sha(base.suite.spec(k)) for k in "CBA"}))


def failed(directory):
    reports=[]
    for f in sorted((directory/"db").glob("log-*"),key=lambda f:f.stat().st_mtime_ns):
        reports.append(dict(sha=sha(f),lines=[s for s in f.read_text().splitlines() if
                           "msstz_comp_reject reject size" in s or "xdb_do_comp mtsz" in s]))
    return dict(load=(directory/"load.log").read_text(),run=(directory/"run.log").read_text(),
                metadata={k:check.read(directory/(k+".status.json")) for k in ("load","run")},
                rejected=reports)


def observe(root,p,c):
    w=c["wal_mib"]
    directory=Path(p["bin"])/str(w)
    programs=p["build"]["profiles"][str(w)]["binaries"]
    require(all(sha(directory/n)==h for n,h in programs.items()),"selected binaries")
    os.environ.update(shared.environment(c["engine"],c["sync"]))
    base.suite.EXPECTED=base.peers.EXPECTED
    cfg=dict(records=c["records"],warm=parent.WARM)
    out=root/c["tag"]
    out.mkdir()
    with tempfile.TemporaryDirectory(dir=out,prefix="trial-") as td:
        scratch=Path(td)
        work=scratch/c["tag"]
        try:
            with b.banners(w):
                base.suite.arm(directory,directory,scratch,dict(settings=cfg,specs=p["specs"],
                           build=dict(files=programs,loaded_with=dict(files=programs))),c)
            data=check.collect_cell(scratch,c)
            data["events"]=parent.events(work/"db",c["engine"] in PEERS)
        except BaseException:
            if not work.exists():
                raise
            failed_dir=out/"failed"
            work.rename(failed_dir)
            if not p["smoke"] or not (failed_dir/"run.status.json").exists():
                raise
            data=failed(failed_dir)
            if ("failed: read verification" not in data["run"] or
                    data["metadata"]["run"]["status"]!=-6):
                raise
            # Preserve the diagnostic, never use a failed cell as timing data.
            print(c["tag"],"FAILED READ CHECK",flush=True)
        write(out/"record.json",data)


def run(root,lock,index):
    p=check.read(root/"plan.json")
    require(p["cells"]==list(schedule(p["smoke"])) and p["drivers"]==drivers() and
            p["settings"]==SETTINGS and p["env"]==base.ENV,"registered inputs")
    if index is not None:
        observe(root,p,p["cells"][index])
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
                    HERE/"run_limit.py","run","--raw",root,"--cell",str(i)],check=True)
    print("complete",len(p["cells"]))


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("action",choices=("register","run"))
    p.add_argument("--raw",type=Path,required=True)
    p.add_argument("--bin",type=Path,default=W/"limit-bin")
    p.add_argument("--pilot",action="store_true")
    p.add_argument("--lock",type=Path,default=Path("build/route-measure-dec12.lock"))
    p.add_argument("--cell",type=int)
    a=p.parse_args()
    if a.action=="register":
        register(a.raw.resolve(),a.bin.resolve(),a.pilot)
    else:
        run(a.raw.resolve(),a.lock,a.cell)

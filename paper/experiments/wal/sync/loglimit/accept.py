"""Isolate compaction deferral on two 8 MiB WAL checks. No performance claims."""
import argparse
from datetime import datetime, timezone
import fcntl
import gzip
import json
from pathlib import Path
import re
import subprocess as sp
import sys

import run_limit as run
from run_limit import HERE, EX, base, check, sha, write, require, b
from report_limit import bounded, durations, logs, mismatch, normalize


def source(e):
    return b.edits(b.code(e,8),[("  (void)create;", """  (void)create;
  msstz_cfg_default.pages_accept = 0;""")])


def drivers():
    return run.drivers() | {k:sha(HERE/k) for k in ("accept.py","replay.cc")}


def tasks():
    return [c for c in run.schedule(True) if c["wal_mib"]==8]


def create(work,root):
    ctl=work/"limit-bin"
    parent=work/"sync-bin"
    core=work.parent/"route-peer-c/bin"
    m=check.read(ctl/"build.json")
    b.lineage(m,False)
    require(sha(ctl/"mix.o")==m["object"] and
            sha(core/"core_workload.o")==m["parent"]["parent"]["core"] and
            sha(core/"common.o")==m["parent"]["parent"]["loader"],"original objects")
    out=root/"bin"
    path=out/"8"
    path.mkdir(parents=True)
    original=m["profiles"]["8"]["binaries"]
    binaries={k:v for k,v in original.items() if k.split("_")[0] not in b.PEERS}
    for k in binaries:
        (path/k).symlink_to(ctl/"8"/k)
    inputs={}
    for e in b.PEERS:
        code=path/(e+".c")
        code.write_text(source(e))
        inputs[e]=sha(code)
        obj=path/(e+".o")
        sp.run(["gcc","-std=gnu11","-O3","-DNDEBUG","-march=native","-fPIC",
                "-I",(core/"author").resolve(),"-I",EX/"point","-c",code,"-o",obj],check=True)
        commit=parent/(e+".o")
        require(sha(commit)==m["parent"]["objects"][commit.name],"original commit policy")
        for kind,items in (("get",[core/"common.o"]),("mix",[ctl/"mix.o",core/"core_workload.o",commit])):
            f=path/(e+"_"+kind)
            sp.run(["g++","-pthread",*items,obj,core/"disco.so","-o",f],check=True)
            binaries[f.name]=sha(f)
    sp.run(["c++","-std=c++17","-O3","-march=native","-pthread","-DNDEBUG",
            "-I",core,HERE/"replay.cc",core/"core_workload.o","-o",out/"replay"],check=True)
    build=dict(parent=m,source=inputs,replay=sha(out/"replay"),profiles={"8":dict(binaries=binaries)})
    write(root/"plan.json",dict(created=datetime.now(timezone.utc).isoformat(),bin=str(out),
        build=build,drivers=drivers(),smoke=True,cells=tasks(),settings=run.SETTINGS,env=base.ENV,
        specs={k:sha(base.suite.spec(k)) for k in "CBA"}))


def verify_plan(p):
    m=p["build"]
    require(p["drivers"]==drivers() and p["cells"]==tasks() and p["smoke"] and
            p["settings"]==run.SETTINGS and p["env"]==base.ENV and
            p["specs"]=={k:sha(base.suite.spec(k)) for k in "CBA"},"diagnostic protocol")
    b.lineage(m["parent"],False)
    require(m["source"]=={e:check.digest(source(e)) for e in b.PEERS},"only one option")
    old=m["parent"]["profiles"]["8"]["binaries"]
    new=m["profiles"]["8"]["binaries"]
    require(new["disco.so"]==old["disco.so"] and
            all(k in old and v!=old[k] for k,v in new.items() if k.split("_")[0] in b.PEERS),
            "same shared library, different adapter")


def execute(root,lock,index):
    p=check.read(root/"plan.json")
    verify_plan(p)
    if index is not None:
        c=tasks()[index]
        original=run.parent.events

        def extended(directory,peer):
            files=original(directory,peer)
            for f in files:
                f["decisions"]=[line for line in (directory/f["name"]).read_text().splitlines()
                                if "msstz_comp_reject reject size " in line]
            return files

        run.parent.events=extended
        run.observe(root,p,c)
        return
    for i,c in enumerate(tasks()):
        d=root/c["tag"]
        if (d/"record.json").exists():
            continue
        with lock.open("a") as f:
            fcntl.flock(f,fcntl.LOCK_EX)
            require(not d.exists(),"check incomplete run")
            print(datetime.now(timezone.utc).isoformat(),i+1,c["tag"],flush=True)
            sp.run(["systemd-run","--user","--scope","--quiet","-p","MemoryMax=256M",
                    "-p","MemorySwapMax=0","taskset","-c","0-15",sys.executable,"-B",
                    HERE/"accept.py","run","--raw",root,"--cell",str(i)],check=True)


def collect(root):
    p=check.read(root/"plan.json")
    verify_plan(p)
    binary=root/"bin/replay"
    require(sha(binary)==p["build"]["replay"],"generator")
    c=tasks()[0]
    # The instrumented 8 MiB DiscoDB run reported this key. Recreate
    # every request for it in all eight worker streams, including the
    # unexecuted suffixes, to cross-check against the two completed runs.
    args=[binary,base.suite.spec("B"),c["records"],c["load"],c["read"],c["ops"],758010]
    return dict(plan=p,replay=sp.check_output(list(map(str,args)),text=True),
                rows=[check.read(root/c["tag"]/"record.json") for c in tasks()])


def oracle(d,screen):
    replay=d["replay"]
    (digest,)=re.findall(r"oracle=(\d+) rows=1000000",replay)
    clients=[line for line in replay.splitlines() if line.startswith("timed worker=")]
    require(len(set(clients))==8 and "initial id=758010 byte=76" in replay and
            "request worker=3 position=7802 byte=0" in replay and
            "request worker=2 position=8058 byte=34" in replay,"key-specific trace")
    controls=screen["first"]["records"]
    for item in controls.values():
        require(all(line in item["run"] for line in clients) and
                "oracle="+digest in item["load"],"identical generator output on storage-free replay")
    c=tasks()[0]
    failure=screen["larger"]["records"][c["tag"]]
    mismatch(c,failure)
    line="check_error id=758010 before=546 after=546 end=546 overlap=0 byte=76 uniform=1 retry=1 next=76 reads=7388 writes=414"
    require(line in failure["run"] and "oracle="+digest in failure["load"],"original and expected values")
    require(546&255==34 and 546>>9==1 and 7388+414==7802,"completed version and worker offset")
    for record in (screen["aborted"],failure):
        lines=record["rejected"][-1]["lines"]
        require(any(re.search(r"msstz_comp_reject reject size ([1-9]\d*)/\1 np 1/1",s)
                    for s in lines),"one deferred partition")
    print("Recreated the load and 8 worker digests. Expected byte 34, read byte 76 twice.")


def audit(d,screen=None):
    p=d["plan"]
    verify_plan(p)
    if screen:
        require(p["build"]["parent"]==screen["larger"]["plan"]["build"],"same peer release")
        oracle(d,screen)
    for c,item in zip(tasks(),d["rows"],strict=True):
        if "rejected" in item:
            mismatch(c,item)
            print(c["engine"],"failed the pages_accept=0 control")
            continue
        data,n=normalize(c,item)
        with b.banners(8):
            row,sig=bounded.mixed_window(c,data,c["records"],run.parent.WARM)
            text=check.strip_banner(data["run"],c,2)
        require(n==row["updates"] and all(s in data["run"] for s in d["replay"].splitlines()
                        if s.startswith(("timed ","oracle="))),"checks on the original stream")
        row["engine"]=c["engine"]
        durations(text,row,sig[-1])
        logs(data,row,True)
        lines=[s for f in data["events"] for s in f["decisions"]]
        require(lines and all("reject size 0/" in s for s in lines),"nonempty partitions accepted")
        print(c["engine"],n,"syncs and all value checks passed with pages_accept=0")


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("action",choices=("register","run","check"),nargs="?",default="check")
    p.add_argument("--work",type=Path,default=b.W)
    p.add_argument("--raw",type=Path)
    p.add_argument("--lock",type=Path,default=Path("build/route-measure-dec12.lock"))
    p.add_argument("--cell",type=int)
    p.add_argument("--dest",type=Path,default=HERE)
    a=p.parse_args()
    out=a.dest/"accept.json.gz"
    if a.action=="register":
        create(a.work.resolve(),a.raw.resolve())
        verify_plan(check.read(a.raw/"plan.json"))
    elif a.action=="run":
        execute(a.raw.resolve(),a.lock,a.cell)
    elif a.raw:
        d=collect(a.raw.resolve())
        audit(d)
        out.write_bytes(gzip.compress(json.dumps(d).encode(),mtime=0))
    else:
        audit(json.loads(gzip.decompress(out.read_bytes())),
              json.loads(gzip.decompress((HERE/"screen.json.gz").read_bytes())))

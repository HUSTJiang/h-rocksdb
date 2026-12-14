"""Check single-worker update visibility under four log/merge configurations."""
import argparse
from datetime import datetime, timezone
import fcntl
import gzip
import json
import os
from pathlib import Path
import re
import subprocess as sp
import tempfile

import accept
from accept import HERE, EX, check, require, sha, b, write

# No timings from these histories enter a performance measurement.
VARIANTS = (("small",8,"each"), ("accept",8,"each"),
            ("large",64,"each"), ("final",8,"end"))
ENGINES = ("disco", "remix")


def schedule():
    for e in ENGINES:
        for mode, size, policy in VARIANTS:
            yield dict(engine=e,mode=mode,wal_mib=size,policy=policy,
                       tag=e+"-"+mode,program=e+"-"+("small" if mode=="final" else mode))


def source(c):
    e=c["engine"]
    return accept.source(e) if c["mode"]=="accept" else b.code(e,c["wal_mib"])


def inputs():
    return {f.name:sha(f) for f in (HERE/"visibility.cc",HERE/"visibility.py",
                                   EX/"point/adapter.h",HERE/"accept.py",HERE/"build_limit.py")}


def expected():
    plan=json.loads(gzip.decompress((HERE/"accept.json.gz").read_bytes()))["plan"]
    accept.verify_plan(plan)
    return plan["build"]["profiles"]["8"]["binaries"]["disco.so"]


def prepare(root, core):
    library=core/"disco.so"
    require(sha(library)==expected(),"the measured author library")
    root.mkdir(parents=True)
    bins={}
    obj=root/"test.o"
    sp.run(["g++","-O2","-std=c++17","-I",EX/"point","-c",HERE/"visibility.cc","-o",obj],check=True)
    for c in schedule():
        name=c["program"]
        if name in bins:
            continue
        path=root/(name+".c")
        path.write_text(source(c))
        code=root/(name+".o")
        sp.run(["gcc","-O3","-DNDEBUG","-std=gnu11","-fPIC","-march=native",
                "-I",core/"author","-I",EX/"point","-c",path,"-o",code],check=True)
        prog=root/name
        sp.run(["g++","-pthread",obj,code,library,"-o",prog],check=True)
        bins[name]=dict(source=sha(path),exe=sha(prog))
    write(root/"plan.json",dict(created=datetime.now(timezone.utc).isoformat(),
          cells=list(schedule()),library=sha(library),binaries=bins,inputs=inputs()))


def validate(p):
    require(p["cells"]==list(schedule()) and p["library"]==expected() and
            p["inputs"]==inputs(),"registered cases, library and test")
    for c in schedule():
        require(p["binaries"][c["program"]]["source"]==check.digest(source(c)),
                "matching adapter")


def run(root, core, lock):
    p=check.read(root/"plan.json")
    validate(p)
    require(sha(core/"disco.so")==p["library"],"library")
    with lock.open("a") as mutex:
        fcntl.flock(mutex,fcntl.LOCK_EX)
        for c in schedule():
            path=root/(c["tag"]+".json")
            if path.exists():
                continue
            program=root/c["program"]
            require(sha(program)==p["binaries"][c["program"]]["exe"],"program")
            with tempfile.TemporaryDirectory(dir=root) as tmp:
                env=os.environ|accept.base.ENV|dict(CAPACITY_MIB="4", E2_DISCO_BLOOM="0",
                                                   E2_DISCO_CACHE="0")
                proc=sp.run(["taskset","-c","0-15",program,tmp,c["policy"]],
                            capture_output=True,env=env,text=True,timeout=240)
                if proc.returncode:
                    raise RuntimeError((proc.returncode,proc.stderr[-600:]))
                lines=[line for f in sorted(Path(tmp).glob("log-*"))
                       for line in f.read_text(errors="replace").splitlines()
                       if "msstz_comp_reject reject size" in line or "xdb_do_comp mtsz" in line]
                write(path,dict(tag=c["tag"],status=proc.returncode,output=proc.stdout,
                                stderr=proc.stderr,events=lines))
                print(c["tag"],proc.stdout.strip().splitlines()[-1],flush=True)


def audit(data):
    validate(data["plan"])
    result={}
    for c,d in zip(schedule(),data["rows"],strict=True):
        name=c["tag"]
        require(d["status"]==0 and name==d["tag"] and
                d["stderr"].count("mt_mib=4 wal_mib="+str(c["wal_mib"])+"\n")==3 and
                d["stderr"].count("drained=1 mt_bytes=0")==2,"settings and drain "+name)
        require("phase=loaded current=262144 initial=0 other=0\n" in d["output"] and
                "updates=2304 syncs="+("1" if c["policy"]=="end" else "2304")+"\n" in d["output"],
                "checked baseline, updates and sync schedule")
        counts=re.findall(r"phase=(live|reopened) current=(\d+) initial=(\d+) other=(\d+)",
                          d["output"])
        require([t for t,*_ in counts]==["live","reopened"] and
                all(sum(map(int,x))==1536 for t,*x in counts),"all updated keys")
        decisions=[v for v in d["events"] if "reject size" in v]
        require(decisions,"compaction events")
        deferred=sum(bool(re.search(r"reject size ([1-9]\d*)/\1 np 1/1",line)) for line in decisions)
        result[name]=dict(live=int(counts[0][1]),reopened=int(counts[1][1]),
                          deferred=deferred)
        print(name,counts,"fully deferred",deferred)
    return result


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("action",choices=("prepare","run","export","check"),nargs="?",default="check")
    p.add_argument("--core",type=Path,default=Path("build/route-peer-c/bin"))
    p.add_argument("--raw",type=Path)
    p.add_argument("--lock",type=Path,default=Path("build/route-measure-dec12.lock"))
    p.add_argument("--dest",type=Path,default=HERE)
    a=p.parse_args()
    if a.action=="prepare":
        prepare(a.raw.resolve(),a.core.resolve())
    elif a.action=="run":
        run(a.raw.resolve(),a.core.resolve(),a.lock)
    else:
        f=a.dest/"visibility.json.gz"
        if a.action=="export":
            d=dict(plan=check.read(a.raw/"plan.json"),rows=[
                check.read(a.raw/(c["tag"]+".json")) for c in schedule()])
            audit(d)
            f.write_bytes(gzip.compress(json.dumps(d).encode(),mtime=0))
        else:
            audit(json.loads(gzip.decompress(f.read_bytes())))

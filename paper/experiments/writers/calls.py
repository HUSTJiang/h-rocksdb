"""Apply the exact same elapsed-time client object to all four arms."""
import argparse
from datetime import datetime,timezone
from pathlib import Path
import fcntl
import json
import os
import subprocess as sp
import sys
from run_b import CFG, EX, HERE, inputs, require, sha, suite, write
from buckets import sources as bucket_sources


def sources():
    return {**bucket_sources(),"writers/calls.py":sha(HERE/"calls.py")}


def schedule():
    names=("base","hash","disco","remix")
    for i,(load,read) in enumerate(((83101,93103),(83137,93139),(83177,93179),(83203,93223))):
        for j,name in enumerate(names[i:]+names[:i],1):
            engine=name if name in ("remix","disco") else "route"
            yield dict(tag=f"calls-{load}-{name}",arm=name,engine=engine,workload="B",
                       variant="both" if engine=="route" else engine,position=j,
                       ops=CFG["ops"],load=load,read=read)


def register(args):
    out=args.out.resolve()
    prev=args.work.resolve()
    peers=args.peers.resolve()
    lib=args.root.resolve()/"route-restart-candidate/librocksdb.a"
    b0=prev/"memory/bin"
    plan=json.loads((prev/"memory/registration.json").read_text())
    meta=plan["binaries"]
    require(meta["adapter"]==sha(b0/"adapter.cc") and meta["input_library"]==sha(lib)
            and meta["generator"]==sha(peers/"core_workload.o"),"inputs")
    require(meta["diagnostic_client"]==sha(prev/"bin/client.cc"),"timer source")
    out.mkdir(parents=True)
    b=out/"bin"
    b.mkdir()
    for f in ("disco.so","remix_get","disco_get","route_get"):
        require(sha(b0/f)==meta["files"][f],f)
        (b/f).symlink_to(b0/f)
    for name in ("route","remix","disco"):
        dep=([b0/"adapter.o",lib,"-ldl","-lgflags","-lrt"] if name=="route" else
             ([peers/"remix_open.o"] if name=="remix" else []) + [peers/"disco.so"])
        sp.run(["g++","-pthread",prev/"bin/timer.o",peers/"core_workload.o",*dep,
                "-o",b/(name+"_mix")],check=True)
    author=json.loads((prev/"bin/trace/meta.json").read_text())
    files={name:sha(b/name) for name in meta["files"]}
    require(all(files[f]==author["files"][f] for f in ("disco_mix","remix_mix")),"author adapters")
    meta.update(stage="calls",files=files,timer=sha(prev/"bin/timer.o"),adapter_object=sha(b0/"adapter.o"))
    write(out/"registration.json",dict(registered=datetime.now(timezone.utc).isoformat(),stage="calls",
        bin=str(b),binaries=meta,cells=list(schedule()),settings=CFG,
        specs={k:sha(suite.spec(k)) for k in "CB"},drivers=sources()))


def run(args):
    out=args.out.resolve()
    plan=json.loads((out/"registration.json").read_text())
    require(list(schedule())==plan["cells"] and sources()==plan["drivers"],"protocol")
    if args.cell is not None:
        c=plan["cells"][args.cell]
        os.environ.update(WRITER_POLICY=c["arm"],ROUTE_TRIAL=c["variant"])
        files=plan["binaries"]["files"]
        plan["build"]=dict(files=files,loaded_with=dict(files=files))
        suite.arm(out/"bin",out/"bin",out,plan,c)
        return
    for j,c in enumerate(plan["cells"]):
        folder=out/c["tag"]
        if folder.exists():
            require((folder/"complete.json").is_file(),"Review incomplete cell")
            continue
        with args.lock.open("a") as stream:
            fcntl.flock(stream,fcntl.LOCK_EX)
            print(datetime.now().isoformat(),c["tag"],flush=True)
            sp.run(["systemd-run","--user","--scope","--quiet","-p","MemoryMax=256M",
                    "-p","MemorySwapMax=0","taskset","-c","0-15",sys.executable,"-B",
                    HERE/"calls.py","run","--out",out,"--cell",str(j)],check=True)
    print("complete",len(plan["cells"]))


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action",choices=["register","run"])
    for name,path in [("root","build"),("peers","build/route-peer-c/bin"),("work","build/route-write-b"),
                      ("out","build/route-write-b/calls"),("lock","build/route-measure-dec12.lock")]:
        parser.add_argument("--"+name,type=Path,default=Path(path))
    parser.add_argument("--cell",type=int)
    a=parser.parse_args()
    (register if a.action=="register" else run)(a)

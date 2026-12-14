"""Additional control for whole-key memtable bucketing on compact B."""
import argparse
from datetime import datetime, timezone
import fcntl
import json
import os
from pathlib import Path
import subprocess as sp
import sys
from run_b import CFG, EX, HERE, inputs, require, sha, suite, write

SEEDS=((82501,92503),(82529,92531),(82561,92573),(82609,92623))
ARMS=("base","serial","remix","hash","identity","disco")


def schedule():
    for i,(load,read) in enumerate(SEEDS):
        shift=(i//2)*2
        names=ARMS[shift:]+ARMS[:shift]
        for j,name in enumerate(names[::-1] if i%2 else names,1):
            engine=name if name in ("remix","disco") else "route"
            yield dict(tag=f"memory-{load}-{name}",arm=name,engine=engine,workload="B",
                       variant="both" if engine=="route" else engine,position=j,ops=CFG["ops"],
                       load=load,read=read)


def sources():
    return {**inputs(),"writers/buckets.py":sha(HERE/"buckets.py")}


def register(args):
    root,previous,out=args.root.resolve(),args.bin.resolve(),args.out.resolve()
    peers,mixed=args.peers.resolve(),args.mixed.resolve()
    meta=json.loads((previous/"plain/meta.json").read_text())
    require(sha(previous/"adapter.cc")==meta["adapter"] and
            sha(mixed/"common.o")==meta["client"] and
            sha(peers/"common.o")==json.loads((peers/"build.json").read_text())["files"]["common.o"],
            "adapter or clients")
    lib=root/"route-restart-candidate/librocksdb.a"
    require(sha(lib)==meta["input_library"],"engine archive")
    code=(previous/"adapter.cc").read_text()
    code='#include "rocksdb/slice_transform.h"\n#include "rocksdb/memtablerep.h"\n'+code
    code=code.replace("  const bool serial =",'''  const bool hashed=!std::strcmp(policy,"hash");
  const bool transform=hashed || !std::strcmp(policy,"identity");
  const bool serial = transform ||''')
    code=code.replace("  rk::RouteReadTableOptions table;",'''  if (transform) o.prefix_extractor.reset(rk::NewNoopTransform());
  if (hashed) o.memtable_factory.reset(rk::NewHashLinkListRepFactory(32768,0,4096,false,32));
  rk::RouteReadTableOptions table;''')
    code=code.replace("  return store.release();",r'''  const auto* factory=actual.memtable_factory->Name();
  if (std::strcmp(factory,hashed ? "HashLinkListRepFactory":"SkipListFactory") ||
      bool(actual.prefix_extractor) != transform ||
      (transform && std::strcmp(actual.prefix_extractor->Name(),"rocksdb.Noop"))) std::abort();
  std::fprintf(stderr,"representation=%s whole_transform=%d\n",factory,int(transform));
  return store.release();''')
    require("NewHashLinkListRepFactory" in code and "representation=" in code,"factory")
    out.mkdir(parents=True)
    b=out/"bin"
    b.mkdir()
    src=b/"adapter.cc"
    src.write_text(code)
    tree=root/"route-paper-worktree"
    abi=[x for x in json.loads((EX/"ycsb/compiler.json").read_text())["compile"] if x.startswith("-D") and x!="-DNDEBUG"]
    sp.run(["g++","-O3","-DNDEBUG","-std=c++17","-pthread","-march=native","-I",peers,
           "-I",EX/"point","-I",HERE,*abi,"-DROUTE","-fno-rtti","-fno-omit-frame-pointer",
           "-momit-leaf-frame-pointer","-fno-builtin-memcmp","-I",lib.parent/"src/include",
           "-I",tree,"-I",tree/"include","-c",src,"-o",b/"adapter.o"],check=True)
    for s,p in (("get",peers),("mix",mixed)):
        sp.run(["g++","-pthread",p/"common.o",b/"adapter.o",lib,"-ldl","-lgflags","-lrt",
                "-o",b/("route_"+s)],check=True)
    for name,digest in meta["files"].items():
        if not name.startswith("route_"):
            require(sha(previous/"plain"/name)==digest,name)
            (b/name).symlink_to(previous/"plain"/name)
    meta.update(stage="memory",adapter=sha(src),files={name:sha(b/name) for name in meta["files"]})
    write(out/"registration.json",dict(registered=datetime.now(timezone.utc).isoformat(),stage="memory",
        bin=str(b),binaries=meta,cells=list(schedule()),settings=CFG,
        specs={k:sha(suite.spec(k)) for k in "CB"},drivers=sources()))


def run(args):
    out=args.out.resolve()
    plan=json.loads((out/"registration.json").read_text())
    require(plan["cells"]==list(schedule()) and plan["drivers"]==sources(),"protocol")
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
                    HERE/"buckets.py","run","--out",out,"--cell",str(j)],check=True)
    print("complete",len(plan["cells"]))


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action",choices=["register","run"])
    for name,path in [("root","build"),("peers","build/route-peer-c/bin"),("mixed","build/route-peer-mixed/bin2"),
                     ("bin","build/route-write-b/bin"),("out","build/route-write-b/memory"),
                     ("lock","build/route-measure-dec12.lock")]:
        parser.add_argument("--"+name,type=Path,default=Path(path))
    parser.add_argument("--cell",type=int)
    a=parser.parse_args()
    (register if a.action=="register" else run)(a)

"""Relink peer clients at different WAL limits, retaining the same workload and check."""
import argparse
from contextlib import contextmanager
from pathlib import Path
import re
import subprocess as sp
import sys

HERE=Path(__file__).resolve().parent
SYNC=HERE.parent
sys.path.insert(0,str(SYNC))
import build_sync as shared
from build_sync import cap, check, EX, sha, digest, require, write, edits, base, W, ENGINES

WAL=(8,64)
PEERS=("disco","remix")


def sources():
    return shared.sources() | {"wal/sync/loglimit/build_limit.py":sha(HERE/"build_limit.py")}


def client():
    # The original assertion remains mandatory. Only failed reads enter
    # the diagnostic path and no result from such a run may be used.
    return edits(shared.inputs()["mix.cc"],[(
        "    check(row[0] >= 33 && row[0] <= 126 && !std::memcmp(row, expected, sizeof(row)),",
        r'''    const bool consistent = row[0] >= 33 && row[0] <= 126 &&
                            !std::memcmp(row, expected, sizeof(row));
    if (!consistent) {
      unsigned char again[80]{};
      const int rc = e2_get(worker_, bytes(key), again);
      const uint64_t end = oracle_.state[id].load();
      unsigned uniform = 1;
      for (unsigned i=1;i<80;++i) uniform &= unsigned(row[i]==row[0]);
      std::fprintf(stderr,
         "check_error id=%lu before=%lu after=%lu end=%lu overlap=%d byte=%u uniform=%u retry=%d next=%u reads=%lu writes=%lu\n",
         uint64_t(id),before,after,end,int(overlap),unsigned(row[0]),uniform,rc,
         unsigned(again[0]),sample.reads,sample.writes);
    }
    check(consistent,''')])


def code(e,w):
    return edits(cap.peer(e),[(".wal_size_mb = 2*buffer_mib();",f".wal_size_mb = {w};")])


@contextmanager
def banners(w):
    require(w in WAL,"submitted log limit")
    with cap.banners(4):
        for e in PEERS:
            key=base.peers.EXPECTED[e]
            require("wal_mib=8" in key,"initial WAL size")
            base.peers.EXPECTED[e]=key.replace("wal_mib=8",f"wal_mib={w}")
        yield


def build(root,parent,out):
    orig=check.read(parent/"build.json")
    shared.verify(orig,False)
    require(all(sha(parent/k)==h for k,h in {**orig["binaries"],**orig["objects"]}.items()),
            "original synchronous programs")
    out.mkdir(parents=True)
    core=root/"route-peer-c/bin"
    require(sha(core/"common.o")==orig["parent"]["loader"] and
            sha(core/"core_workload.o")==orig["parent"]["core"],"same client and generator")
    src=out/"mix.cc"
    src.write_text(client())
    obj=out/"mix.o"
    sp.run(["g++","-std=c++17","-O3","-DNDEBUG","-march=native","-pthread",
            "-I",core,"-I",EX/"point","-c",src,"-o",obj],check=True)
    meta=dict(parent=orig,sources=sources(),client=sha(src),object=sha(obj),profiles={})
    for w in WAL:
        folder=out/str(w)
        folder.mkdir()
        bins={k:v for k,v in orig["binaries"].items() if k.split("_")[0] not in PEERS}
        for k in bins:
            (folder/k).symlink_to(parent/k)
        item=dict(binaries=bins,source={},adapters={})
        for e in PEERS:
            f=folder/(e+".c")
            f.write_text(code(e,w))
            item["source"][e]=sha(f)
            o=folder/(e+".o")
            sp.run(["gcc","-std=gnu11","-O3","-DNDEBUG","-march=native","-fPIC",
                    "-I",(core/"author").resolve(),"-I",EX/"point","-c",f,"-o",o],check=True)
            item["adapters"][e]=sha(o)
            commit=parent/(e+".o")
            for kind,items in (("get",[core/"common.o"]),
                               ("mix",[obj,core/"core_workload.o",commit]),
                               ("exit",[parent/"exit.o",commit])):
                f=folder/(e+"_"+kind)
                sp.run(["g++","-pthread",*items,o,core/"disco.so","-o",f],check=True)
                bins[f.name]=sha(f)
        meta["profiles"][str(w)]=item
    lineage(meta,False)
    write(out/"build.json",meta)


def lineage(meta,original=True):
    orig=meta["parent"]
    shared.verify(orig,original)
    require(meta["sources"]==sources() and meta["client"]==digest(client()),"client")
    if original:
        require(orig==check.read(SYNC/"checks.json")["build"],"same synchronization API")
    for w in WAL:
        item=meta["profiles"][str(w)]
        require(item["source"]=={e:digest(code(e,w)) for e in PEERS},"only peer WAL changes")
        b=item["binaries"]
        require(set(b)==set(orig["binaries"]) and
                all(v==b[k] for k,v in orig["binaries"].items() if k.split("_")[0] not in PEERS),
                "unchanged hosts and shared library")
    for e in PEERS:
        for kind in ("get","mix","exit"):
            require(len({p["binaries"][e+"_"+kind] for p in meta["profiles"].values()})==2,
                    "separate WAL limits")


def validate(out):
    m=check.read(out/"build.json")
    lineage(m,False)
    data=dict(build=m,results={})
    for w in WAL:
        d=out/str(w)
        results=shared.proof(m["profiles"][str(w)],d)
        data["results"][str(w)]=results["cases"]
    verify(data,False)
    write(out/"checks.json",data)


def verify(data,original=True):
    lineage(data["build"],original)
    for w in WAL:
        with banners(w):
            for row,(n,e) in zip(data["results"][str(w)],
                    ((n,e) for n in shared.COUNTS for e in ENGINES),strict=True):
                put,read=row["put"],row["read"]
                require(row["engine"]==e and row["acknowledged"]==n and
                        (put["status"],read["status"])==(85,0) and
                        all(base.peers.EXPECTED[e] in x["log"] for x in (put,read)) and
                        f"per_update=1 completions={n}\n" in put["log"] and
                        f"acked={n} shared=0\n" in put["log"] and
                        f"recovered={n} missing=0\n" in read["log"],"prefix, opens, sync")
    print("Checked both log limits at 1, 513 and 2,049 synchronized Puts.")


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("step",choices=("build","validate","audit"))
    p.add_argument("--out",type=Path,default=W/"limit-bin")
    p.add_argument("--root",type=Path,default=Path("build"))
    p.add_argument("--parent",type=Path,default=W/"sync-bin")
    a=p.parse_args()
    if a.step=="build":
        build(a.root.resolve(),a.parent.resolve(),a.out.resolve())
    elif a.step=="validate":
        validate(a.out.resolve())
    else:
        verify(check.read(HERE/"checks.json"))

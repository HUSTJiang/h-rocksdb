"""Build a second client for uniform A with finer bins above 1,999 us."""
import argparse
import json
from pathlib import Path
import subprocess as sp
import sys

HERE = Path(__file__).resolve().parent
W = Path("build/route-triptych")
sys.path.insert(0,str(HERE.parent))
import build_uniform as original
from build_uniform import EX, sha, require, write


def source():
    s = original.client("mix")
    edits = [
        ('#include "adapter.h"', '#include "adapter.h"\n#include "overflow.h"'),
        ('Hist latency[2]{};', 'Hist latency[2]{};\n  long_tail::Tail tail[2]{};'),
        ('++sample.latency[sample.last][std::min<int64_t>(2000, (ns + 999) / 1000)];',
         '''const auto us = (ns + 999) / 1000;
        ++sample.latency[sample.last][std::min<int64_t>(2000, us)];
        if (us >= 2000) ++sample.tail[sample.last][long_tail::bin(us)];'''),
        ('const auto t0 = Clock::now();',
         'const auto usage = long_tail::snapshot();\n  const auto t0 = Clock::now();'),
        ('const auto t2 = Clock::now();',
         'const auto t2 = Clock::now();\n  if (measured) long_tail::report(usage);'),
        ('Hist total{};', '''long_tail::Tail tail{};
      for (const auto& s : samples)
        for (size_t i = 0; i < tail.size(); ++i) tail[i] += s.tail[type][i];
      long_tail::histogram(tail, type);
      Hist total{};''')]
    for old,new in edits:
        require(s.count(old)==1,"timing boundary or original client changed")
        s=s.replace(old,new)
    return s


def sources():
    return original.sources() | {str(p.relative_to(EX)):sha(p) for p in
                                 (HERE/"build_pressure.py",HERE/"overflow.h")}


def build(out,inputs,root,lib):
    u=json.loads((inputs/"build.json").read_bytes())
    base=u["parent"]
    matched,peers=inputs.parent/"matched-bin",root/"route-peer-c/bin"
    libs=dict(route=lib,upstream=root/"route-baselines/rocksdb-8.1.1-6a436150/build/librocksdb.a")
    require(u["sources"]==original.sources() and
            all(sha(inputs/k)==v for k,v in u["binaries"].items()) and
            sha(inputs/"core.o")==u["objects"]["core"] and
            {e:sha(p) for e,p in libs.items()}==base["libraries"],"original objects")
    require(sha(peers/"remix_open.o")==u["remix_open"] and
            sha(peers/"disco.so")==u["binaries"]["disco.so"],"peer inputs")
    out.mkdir(parents=True)
    src=out/"mix.cc"
    obj=out/"mix.o"
    src.write_text(source())
    sp.run(["g++","-std=c++17","-O3","-DNDEBUG","-march=native","-pthread",
            "-I",HERE,"-I",inputs,"-I",EX/"point","-c",src,"-o",obj],check=True)
    b=dict(parent=u,generated=sha(src),client=sha(obj),sources=sources(),binaries={})
    for f,h in u["binaries"].items():
        if not f.endswith("_mix"):
            (out/f).symlink_to(inputs/f)
            b["binaries"][f]=h
            continue
        e=f.split("_")[0]
        if e in libs:
            adapter=matched/(e+".o")
            require(sha(adapter)==base["adapters"][e],"engine adapter")
            files=[adapter,libs[e],"-ldl","-lgflags","-lrt"]
        else:
            files=[peers/"disco.so"]
            if e=="remix":
                files.insert(0,peers/"remix_open.o")
        sp.run(["g++","-pthread",obj,inputs/"core.o",*files,"-o",out/f],check=True)
        b["binaries"][f]=sha(out/f)
    write(out/"build.json",b)
    print("Four clients, identical uniform generators, engine adapters and loaders.")


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--bin",type=Path,default=W/"pressure-bin")
    p.add_argument("--uniform",type=Path,default=W/"uniform-bin")
    p.add_argument("--root",type=Path,default=Path("build"))
    p.add_argument("--library",type=Path,default=Path("build/route-ordered/single-validation/checked/fixed/hash_once/librocksdb.a"))
    a=p.parse_args()
    build(a.bin.resolve(),a.uniform.resolve(),a.root.resolve(),a.library.resolve())

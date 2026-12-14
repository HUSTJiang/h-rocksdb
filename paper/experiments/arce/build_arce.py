"""Build both on-disk Arce 11.2 policies with one documented empty-iterator guard."""
from pathlib import Path
import argparse
import json
import shlex
import subprocess as sp
import sys

HERE=Path(__file__).resolve().parent
EX=HERE.parent
sys.path[:0]=[str(EX/"matched"),str(EX)]
from peers.run import sha,write,require
import execute as base

REV="39086d62bd24d595d3e5ea11a9c12edc54c829b7"
CONFIG=("-DCMAKE_BUILD_TYPE=Release -DPORTABLE=OFF -DROCKSDB_BUILD_SHARED=OFF "
        "-DWITH_OPENMP=ON -DWITH_LIBURING=OFF -DWITH_TESTS=OFF -DWITH_BENCHMARK_TOOLS=OFF "
        "-DWITH_CORE_TOOLS=OFF -DWITH_TRACE_TOOLS=OFF -DWITH_TOOLS=OFF -DWITH_GFLAGS=ON "
        "-DFAIL_ON_WARNINGS=OFF -DCMAKE_POSITION_INDEPENDENT_CODE=ON "
        "-DCMAKE_EXPORT_COMPILE_COMMANDS=ON").split()
LIB="libarce_compare.so"


def sources():
    return {str(p.relative_to(EX)):sha(p) for p in
            (HERE/"adapter.cc",HERE/"build_arce.py",HERE/"empty.patch",HERE/"export.map",EX/"point/adapter.h")}


def out(*cmd):
    return sp.check_output(cmd,text=True).strip()


def build(root,project,matched,bench,peers,mixed,dest,compile,jobs):
    src=project/"src"
    folder=project/"build"
    require(out("git","-C",src,"rev-parse","HEAD")==REV,"author revision")
    require(not out("git","-C",src,"status","--porcelain","--untracked-files=no"),"modified engine")
    if compile:
        sp.run(["cmake","-S",src,"-B",folder,*CONFIG],check=True)
        sp.run(["cmake","--build",folder,"--target","rocksdb","--parallel",str(jobs)],check=True)
    f=folder/"CMakeFiles/rocksdb.dir/flags.make"
    lines=dict(x.split(" = ",1) for x in f.read_text().splitlines() if " = " in x)
    flags=shlex.split(lines["CXX_FLAGS"])+shlex.split(lines["CXX_DEFINES"])
    require(all(k in flags for k in ("-fPIC","-DNDEBUG","-fopenmp","-O3")),"compiler settings")
    lib=folder/"librocksdb.a"
    stock=root/"route-baselines/rocksdb-8.1.1-6a436150/build/librocksdb.a"
    parent=json.loads((matched/"build.json").read_text())
    require(sha(stock)==parent["libraries"]["upstream"],"db_bench driver dependency")
    dest.mkdir(parents=True)
    report=dict(revision=REV,config=CONFIG,flags=flags,source=sources(),baseline=parent,
                library=sha(lib),compiler=out("g++","-dumpfullversion"),binaries={},objects={})
    for name,h in parent["binaries"].items():
        require(sha(matched/name)==h,"parent "+name)
        (dest/name).symlink_to(matched/name)
        report["binaries"][name]=h
    # Override just the original archive member in the shared object link.
    # The author's checkout, compilation commands and static archive are unchanged.
    version=src/"db/version_set.cc"
    changed=dest/"version_set.cc"
    unit=dest/"version_set.cc.o"
    sp.run(["patch","--fuzz=0","--batch","-o",changed,version,"-i",HERE/"empty.patch"],check=True)
    commands=json.loads((folder/"compile_commands.json").read_text())
    entry,=[e for e in commands if Path(e["file"]).resolve()==version]
    original=shlex.split(entry["command"])
    require(original[-4]=="-o" and original[-2]=="-c" and original[-1]==str(version),
            "unexpected version_set compile command")
    sp.run([*original[:-4],"-o",unit,"-c",changed],cwd=entry["directory"],check=True)
    report["empty_guard"]=dict(original=sha(version),patched=sha(changed),object=sha(unit),
                               patch=sha(HERE/"empty.patch"))
    obj=dest/"adapter.o"
    sp.run(["g++",*flags,"-I",src/"include","-I",EX/"point","-c",HERE/"adapter.cc","-o",obj],check=True)
    report["adapter"]=sha(obj)
    # Keep the new engine's C++ symbols local, so the stock 8.1 db_bench
    # driver in the executable cannot resolve them to an incompatible ABI.
    sp.run(["g++","-fopenmp","-pthread","-shared",obj,unit,lib,"-ldl","-lgflags","-lrt",
            "-Wl,-z,defs","-Wl,--version-script="+str(HERE/"export.map"),"-Wl,-soname,"+LIB,
            "-o",dest/LIB],check=True)
    exports=sorted(line.split()[-1] for line in out("nm","-D","--defined-only",dest/LIB).splitlines())
    require(exports==sorted("e2_"+c for c in ("open","close","thread","unthread","put","get","drain")),
            "unexpected ABI exports")
    report["exports"]=exports
    report["binaries"][LIB]=sha(dest/LIB)
    for suffix,objects in {
            "get":[peers/"common.o"],"mix":[mixed/"common.o"],"load":[bench/"loader.o"],
            "read":[bench/"upstream"/(n+".o") for n in ("db_bench","simulated_hybrid_file_system",
                                                       "db_bench_tool")]}.items():
        hashes=[sha(o) for o in objects]
        require(hashes==parent["clients"]["upstream_"+suffix],"common client "+suffix)
        report["objects"][suffix]=hashes
        name="arce_"+suffix
        sp.run(["g++","-pthread",*objects,dest/LIB,*([stock] if suffix=="read" else []),
                "-ldl","-lgflags","-lrt","-Wl,-rpath,$ORIGIN","-o",dest/name],check=True)
        require(str(dest/LIB) in out("ldd",dest/name),"runtime library")
        report["binaries"][name]=sha(dest/name)
    write(dest/"build.json",report)


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    for arg,default in [
        ("root","build"),("project","build/route-baselines/arce-39086d62"),
        ("matched","build/route-triptych/matched-bin"),("bench","build/route-evaluation/bench1"),
        ("peers","build/route-peer-c/bin"),("mixed","build/route-peer-mixed/bin2"),
        ("dest","build/route-triptych/arce-bin")]:
        p.add_argument("--"+arg,type=Path,default=Path(default))
    p.add_argument("--compile",action="store_true")
    p.add_argument("--jobs",type=int,default=4)
    args=vars(p.parse_args())
    build(**{k:v.resolve() if isinstance(v,Path) else v for k,v in args.items()})

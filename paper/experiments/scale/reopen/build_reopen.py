"""Add Linux I/O and CPU counters around the registered large-database clients."""
import argparse
from pathlib import Path
from string import Template
import subprocess as sp
import sys

HERE = Path(__file__).resolve().parent
EX = HERE.parents[1]
sys.path.insert(0,str(HERE.parent))
import run_scale as large
from run_scale import base, sha, write, require
from matched import check
from peers.report import histogram
sys.path.insert(0,str(EX/"uniform"))
import bounded

W = Path("build/route-triptych")
ROOT = Path("build")
CLIENTS = {"C":EX/"peers/client.cc", "B":EX/"peers/mixed/client.cc"}
ROUTE = "route-ordered/single-validation/checked/fixed/hash_once/librocksdb.a"
STOCK = "route-baselines/rocksdb-8.1.1-6a436150"


def sources():
    files = [*CLIENTS.values(), HERE/"build_reopen.py", HERE/"cost.h",
             EX/"dbbench/binding.h", EX/"point/native-build.json",
             EX/"point/adapter.h", EX/"dbbench/build.py"]
    return large.sources() | {str(p.relative_to(EX)):sha(p) for p in files}


def monitored(text,kind):
    if kind=="C":
        start, end = "  auto begin = Clock::now();\n  start = true;", "  require(ops_cnt[ycsbc::READ].load() - previous"
        finish = '  if (!std::strcmp(name, "timed")) cost.Finish();\n'
    elif kind=="B":
        start, end = "  const auto t0 = Clock::now();", '  const char* label = measured ? "timed" : "warm";'
        finish = "  if (measured) cost.Finish();\n"
    else:
        start, end = "    shared.start = true;", "    // Stats for some threads can be excluded."
        finish = "    cost.Finish();\n"
    require(text.count(start)==text.count(end)==1,"measurement boundaries "+kind)
    return text.replace(start,start[:len(start)-len(start.lstrip())]+"const IntervalCost cost;\n"+start).replace(end,finish+end)


def build(root,work,out):
    bins=work/"matched-bin"
    old=check.read(bins/"build.json")
    bench=root/"route-evaluation/bench1"
    core=root/"route-peer-c/bin"
    drivers=check.read(bench/"build.json")
    info=check.read(core/"build.json")
    stock=root/STOCK
    libs={"route":root/ROUTE,"upstream":stock/"build/librocksdb.a"}
    require(old==check.read(work/"scale/plan.json")["build"] and
            old["libraries"]=={k:sha(path) for k,path in libs.items()} and
            old["adapters"]=={k:sha(bins/(k+".o")) for k in libs},"identical engines")
    shared = {x:sha(core/x) for x in ("disco.so","remix_open.o","core_workload.o")}
    require(all(drivers["adapters"][k]==shared[k] for k in ("disco.so","remix_open.o"))
            and shared["disco.so"]==old["binaries"]["disco.so"],"unchanged peers")
    out.mkdir(parents=True)
    common=out/"reference.o"
    sp.run(["g++","-r",core/"client.o",core/"core_workload.o","-o",common],check=True)
    require(sha(common)==info["files"]["common.o"]==old["clients"]["route_get"][0],
            "same request generator")
    profile=dict(previous=old,shared=shared,inputs=sources(),counters={},tools={},binaries={})
    extra=["-include",HERE/"cost.h","-I",EX/"point"]
    clients={}
    for kind,src in CLIENTS.items():
        name=out/(kind+".cc")
        name.write_text(monitored(src.read_text(),kind))
        profile["counters"][kind]=sha(name)
        obj=out/(kind+".o")
        sp.run(["g++","-std=c++17","-O3","-DNDEBUG","-march=native","-pthread",
                "-I",core,*extra,"-c",name,"-o",obj],check=True)
        clients[kind]=[obj,core/"core_workload.o"]
    spec=check.read(EX/"point/native-build.json")
    for key,tree in (("route",root/"route-paper-worktree"),("upstream",stock/"src")):
        tool=bench/key/"db_bench_tool.cc"
        require(sha(tool)==drivers["drivers"][key],"db_bench source")
        path=out/(key+".cc")
        path.write_text(monitored(tool.read_text(),"db"))
        profile["tools"][key]=dict(original=sha(tool),monitored=sha(path))
        obj=out/(key+".o")
        cmd=[Template(s).substitute(EXACT_SOURCE_ROOT=tree,OBJECT=obj,SOURCE=path)
             for s in spec["compile_args"]]
        sp.run([*cmd,*extra,"-I",EX/"dbbench"],check=True)
        parts=[bench/key/(s+".o") for s in ("db_bench","simulated_hybrid_file_system")]
        require([sha(x) for x in parts]==old["clients"][key+"_read"][:2],"unchanged harness")
        clients[key]=parts+[obj]
    (out/"disco.so").symlink_to(core/"disco.so")
    (out/"oracle").symlink_to(bins/"oracle")
    for engine in ("route","upstream","disco","remix"):
        stockkey=engine if engine in libs else "upstream"
        engine_objects=([bins/(engine+".o")] if engine in libs else
                        ([core/"remix_open.o"] if engine=="remix" else [])+[core/"disco.so"])
        for kind,suffix in ((stockkey,"read"),("C","get"),("B","mix")):
            name=engine+"_"+suffix
            parts=[libs[stockkey],"-ldl","-lgflags","-lrt"] if kind==stockkey or engine in libs else []
            sp.run(["g++","-pthread",*clients[kind],*engine_objects,*parts,"-o",out/name],check=True)
            profile["binaries"][name]=sha(out/name)
    for k in ("oracle","disco.so"):
        profile["binaries"][k]=sha(out/k)
    verify(profile)
    write(out/"build.json",profile)


def verify(d):
    p=d["previous"]
    require(d["inputs"]==sources() and d["counters"]=={
        t:check.digest(monitored(s.read_text(),t)) for t,s in CLIENTS.items()},"source hashes")
    binaries=d["binaries"]
    expect={e+"_"+s for e in ("route","upstream","disco","remix") for s in ("get","mix","read")}
    require(set(binaries)==expect|{"oracle","disco.so"} and
            all(binaries[n]!=p["binaries"][n] for n in expect) and
            all(binaries[n]==p["binaries"][n] for n in ("oracle","disco.so")),"client linkage")
    require(set(d["tools"])=={"route","upstream"} and
            all(t["original"]!=t["monitored"] for t in d["tools"].values()),"db_bench observers")


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--build",type=Path,default=ROOT)
    parser.add_argument("--work",type=Path,default=W)
    parser.add_argument("--out",type=Path,default=W/"reopen-bin")
    a=parser.parse_args()
    build(a.build.resolve(),a.work.resolve(),a.out.resolve())

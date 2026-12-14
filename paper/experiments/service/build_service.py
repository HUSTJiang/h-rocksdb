"""Link unmodified compact clients to the RocksDB dedicated writer experiment."""
import argparse
import json
from pathlib import Path
import subprocess as sp
import sys

HERE=Path(__file__).resolve().parent
EX=HERE.parent
sys.path.insert(0,str(EX))
from admission.build_gate import adapt as previous, sources as shared
from heads.build_heads import inputs as parent_inputs
from peers.run import require,sha,write


def sources():
    return shared()|{str(p.relative_to(EX)):sha(p) for p in (
        HERE/"service_queue.h",HERE/"build_service.py",HERE/"stress.cc",EX/"admission/concurrent.cc")}


def adapt(src):
    text=previous(src).replace('put_queue.h','service_queue.h').replace('PutQueue<','ServiceQueue<')
    text=text.replace('  ~Store() {',r'''  ~Store() {
    queue.Stop();
    std::fprintf(stderr,"writer cpu_ns=%llu\n",(unsigned long long)queue.CpuNs());''')
    require(text.count("ServiceQueue<")==text.count("writer cpu_ns")==1,"service")
    return text


def build(root,source,repaired,out):
    out.mkdir(parents=True,exist_ok=True)
    require(not any(out.iterdir()),"build needs an empty destination")
    parent=json.loads((source/"build.json").read_text())
    require(parent["sources"]==parent_inputs() and sha(source/"adapter.cc")==parent["adapter"],"parent")
    adapter=out/"adapter.cc"
    adapter.write_text(adapt((source/"adapter.cc").read_text()))
    client=root/"route-peer-c/bin"
    mixed=root/"route-peer-mixed/bin2"
    flags=json.loads((EX/"ycsb/compiler.json").read_text())["compile"]
    stock=root/"route-baselines/rocksdb-8.1.1-6a436150"
    info=dict(sources=sources(),base=parent,adapter=sha(adapter),objects={},binaries={},
              compiler=sp.check_output(["g++","-dumpfullversion"],text=True).strip())
    sp.run(["g++","-O2","-pthread","-std=c++17","-Wall","-Wextra","-Werror",
            HERE/"stress.cc","-o",out/"stress"],check=True)
    info["binaries"]["stress"]=sha(out/"stress")
    for engine in ("route","upstream"):
        tree,lib,extra=(root/"route-paper-worktree",repaired/"librocksdb.a",
                ["-DROUTE","-I",root/"route-restart-candidate/src/include"]) if engine=="route" else (
                stock/"src",stock/"build/librocksdb.a",[])
        require(sha(lib)==parent["libraries"][engine],"archive")
        obj=out/(engine+".o")
        opts=[*flags,"-std=c++17","-I",client,"-I",EX/"point","-I",HERE,"-I",EX/"wal",
              "-I",EX/"heads",*extra,"-I",tree,"-I",tree/"include"]
        sp.run([*opts,"-c",adapter,"-o",obj],check=True)
        info["objects"][engine]=sha(obj)
        for suf,inp in {"get":client/"common.o","mix":mixed/"common.o","exit":EX/"admission/concurrent.cc"}.items():
            name=engine+"_"+suf
            if suf!="exit":
                require([sha(inp)]==parent["base"]["input"]["clients"][name],"original client")
            sp.run(["g++","-std=c++17","-O2","-pthread","-I",EX/"point",inp,obj,
                    lib,"-ldl","-lgflags","-lrt","-o",out/name],check=True)
            info["binaries"][name]=sha(out/name)
        print(engine,"linked",flush=True)
    for name in ("remix_get","disco_get","remix_mix","disco_mix","disco.so"):
        require(sha(source/name)==parent["binaries"][name],"authors")
        (out/name).symlink_to(source/name)
        info["binaries"][name]=sha(out/name)
    write(out/"build.json",info)


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--root",type=Path,default=Path("build"))
    p.add_argument("--source",type=Path,default=Path("build/route-triptych/heads-bin"))
    p.add_argument("--repaired",type=Path,default=Path("build/route-triptych/recovery-bin"))
    p.add_argument("--out",type=Path,default=Path("build/route-triptych/service-bin"))
    build(**{k:v.resolve() for k,v in vars(p.parse_args()).items()})

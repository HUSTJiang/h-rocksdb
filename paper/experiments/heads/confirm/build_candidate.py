"""Bind the versioned hash memtable on both engines, retaining the previous factory as a control."""
import argparse
import json
from pathlib import Path
import subprocess as sp
import sys

HERE=Path(__file__).resolve().parent
EX=HERE.parents[1]
sys.path.insert(0,str(EX))
from heads.build_heads import inputs as parent_inputs
from peers.run import require,sha,write


def sources():
    return parent_inputs()|{str(p.relative_to(EX)):sha(p) for p in (
        HERE/"build_candidate.py",HERE/"versioned_hash_memtable.cc",
        HERE/"rocksdb/versioned_hash_memtable.h")}


def adapt(src):
    result = '#include "versioned_hash_memtable.cc"\n' + src
    result = result.replace('  if (!heads && std::strcmp(style,"hash")) std::abort();',
             '''  const bool split = !std::strcmp(style,"split");
  if (!split && !heads) std::abort();''')
    result = result.replace("    if (heads) {", "    if (!split) {")
    result = result.replace(
        "o.memtable_factory.reset(rk::NewHashLinkListRepFactory(buckets,0,4096,false,32));",
        """o.memtable_factory=rk::NewVersionedHashMemTableFactory(buckets);
      if (!checked(o.memtable_factory->ValidateOptions(o,o))) std::abort();""")
    result = result.replace('"HashLinkListRepFactory"', '"VersionedHashMemTable"')
    require(result.count("NewVersionedHashMemTableFactory")==1
            and result.count("VersionedHashMemTable")==2 and "if (!split && !heads)" in result,
            "ordering selection")
    return result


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
    ranges = out/"ranges.cc"
    case = (source/"ranges.cc").read_text()
    case = case.replace("new rk::version_heads::Factory(32768)",
                        "new rk::versioned_hash::Factory(32768)")
    case = case.replace("VersionHeadsFactory","VersionedHashMemTable")
    ranges.write_text(case)
    info["ranges"]=sha(ranges)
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
        for suf,inp in {"get":client/"common.o","mix":mixed/"common.o","exit":EX/"wal/exit.cc"}.items():
            name=engine+"_"+suf
            if suf!="exit":
                require([sha(inp)]==parent["base"]["input"]["clients"][name],"original client")
            sp.run(["g++","-std=c++17","-O2","-pthread","-I",EX/"point",inp,obj,
                    lib,"-ldl","-lgflags","-lrt","-o",out/name],check=True)
            info["binaries"][name]=sha(out/name)
        if engine=="route":
            sp.run([*opts,ranges,lib,"-ldl","-lgflags","-lrt","-o",out/"ranges"],check=True)
            info["binaries"]["ranges"]=sha(out/"ranges")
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
    p.add_argument("--out",type=Path,default=Path("build/route-triptych/confirmhash-bin"))
    build(**{k:v.resolve() for k,v in vars(p.parse_args()).items()})

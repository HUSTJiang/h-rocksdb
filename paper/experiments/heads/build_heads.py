"""Bind the exact same two MemTableRep choices to RouteLSM and RocksDB."""
import argparse
import json
from pathlib import Path
import subprocess as sp
import sys

HERE=Path(__file__).resolve().parent
EX=HERE.parent
sys.path.insert(0,str(EX))
from peers.run import require, sha, write


def inputs():
    return {str(p.relative_to(EX)):sha(p) for p in (
        HERE/"version_heads.h",HERE/"build_heads.py",EX/"ordered/single/validation/ranges.cc",
        EX/"wal/log_fs.h",EX/"wal/exit.cc",EX/"wal/recovery/repair.patch",EX/"ycsb/compiler.json")}


def bind(original):
    code='#include "db/memtable.h"\n#include "version_heads.h"\n'+original
    # Native-only range fixtures construct Store directly without the WAL wrapper.
    code=code.replace("    fs->Report();","    if (fs) fs->Report();")
    code=code.replace('  rk::Options o;', '''  if (!tuned || buffered) std::abort();
  const char* style = std::getenv("HEAD_STYLE");
  const char* width = std::getenv("HEAD_SIZE");
  if (!style || !width) std::abort();
  const bool heads = !std::strcmp(style,"group");
  if (!heads && std::strcmp(style,"hash")) std::abort();
  const size_t mib = std::strtoull(width,nullptr,10);
  if (mib!=4 && mib!=8 && mib!=16) std::abort();
  const size_t buckets=mib*8192;
  rk::Options o;''')
    code=code.replace("o.write_buffer_size=o.target_file_size_base=4U<<20;",
                      "o.write_buffer_size=mib<<20;\n  o.target_file_size_base=4U<<20;")
    code=code.replace("o.memtable_factory.reset(rk::NewHashLinkListRepFactory(32768,0,4096,false,32));",
              '''if (heads) {
      o.memtable_factory.reset(new rk::version_heads::Factory(buckets));
      if (!checked(o.memtable_factory->ValidateOptions(o,o))) std::abort();
    } else {
      o.memtable_factory.reset(rk::NewHashLinkListRepFactory(buckets,0,4096,false,32));
    }''')
    code=code.replace("actual.write_buffer_size!=(4U<<20)","actual.write_buffer_size!=(mib<<20)")
    code=code.replace('tuned ? "HashLinkListRepFactory" : "SkipListFactory"',
                      'heads ? "VersionHeadsFactory" : "HashLinkListRepFactory"')
    code=code.replace('wb_mib=4 wal=1 sync=0','wb_mib=%zu wal=1 sync=0')
    code=code.replace('table_factory->Name());','table_factory->Name(),mib);')
    code=code.replace('  return store.release();',
               r'''  std::fprintf(stderr,"mem=%s buckets=%zu size=%zu\n",style,buckets,mib);
  return store.release();''')
    require(code.count("new rk::version_heads::Factory")==1 and code.count("mib<<20")==2
            and code.count("HEAD_SIZE")==1 and code.count("Name(),mib")==1,"binding")
    return code


def build(root, source, repaired, out):
    out.mkdir(parents=True)
    base=json.loads((source/"build.json").read_text())
    recovery=json.loads((repaired/"build.json").read_text())
    require(sha(source/"adapter.cc")==base["adapter"] and recovery["input"]==base["input"],"input")
    client=root/"route-peer-c/bin"
    mixed=root/"route-peer-mixed/bin2"
    adapter=out/"adapter.cc"
    adapter.write_text(bind((source/"adapter.cc").read_text()))
    # Change only memory selection in the earlier MVCC and range fixture.
    text=(EX/"ordered/single/validation/ranges.cc").read_text()
    text=text.replace("rk::NewHashLinkListRepFactory(32768,0,4096,false,32)",
                      "new rk::version_heads::Factory(32768)")
    text=text.replace('hashed?"HashLinkListRepFactory"', 'hashed?"VersionHeadsFactory"')
    (out/"ranges.cc").write_text(text)
    flags=json.loads((EX/"ycsb/compiler.json").read_text())["compile"]
    stock=root/"route-baselines/rocksdb-8.1.1-6a436150"
    info=dict(sources=inputs(),base=base,recovery=recovery["repair"],adapter=sha(adapter),
         ranges=sha(out/"ranges.cc"),objects={},binaries={},libraries={},
         compiler=sp.check_output(["g++","-dumpfullversion"],text=True).strip())
    for engine in ("route","upstream"):
        tree,lib,extra=(root/"route-paper-worktree",repaired/"librocksdb.a",
                ["-DROUTE","-I",root/"route-restart-candidate/src/include"]) if engine=="route" else (
                stock/"src",stock/"build/librocksdb.a",[])
        require(sha(lib)==(recovery["repair"]["library"] if engine=="route" else
                            base["input"]["libraries"]["upstream"]),"archive")
        info["libraries"][engine]=sha(lib)
        obj=out/(engine+".o")
        opts=[*flags,"-std=c++17","-I",client,"-I",EX/"point","-I",HERE,"-I",EX/"wal",
              *extra,"-I",tree,"-I",tree/"include"]
        sp.run([*opts,"-c",adapter,"-o",obj],check=True)
        info["objects"][engine]=sha(obj)
        link=[lib,"-ldl","-lgflags","-lrt"]
        for suffix,inp in {"get":client/"common.o","mix":mixed/"common.o","exit":EX/"wal/exit.cc"}.items():
            name=engine+"_"+suffix
            if suffix!="exit":
                require([sha(inp)]==base["input"]["clients"][name],"unmodified client")
            sp.run(["g++","-std=c++17","-O2","-pthread","-I",EX/"point",inp,obj,
                    *link,"-o",out/name],check=True)
            info["binaries"][name]=sha(out/name)
        if engine=="route":
            sp.run([*opts,out/"ranges.cc",*link,"-o",out/"ranges"],check=True)
            info["binaries"]["ranges"]=sha(out/"ranges")
        print(engine,"linked",flush=True)
    for name in ("remix_get","disco_get","remix_mix","disco_mix","disco.so"):
        require(sha(source/name)==base["binaries"][name],"authors")
        (out/name).symlink_to(source/name)
        info["binaries"][name]=sha(out/name)
    write(out/"build.json",info)


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--root",type=Path,default=Path("build"))
    p.add_argument("--source",type=Path,default=Path("build/route-triptych/wal-bin"))
    p.add_argument("--repaired",type=Path,default=Path("build/route-triptych/recovery-bin"))
    p.add_argument("--out",type=Path,default=Path("build/route-triptych/heads-bin"))
    build(**{k:v.resolve() for k,v in vars(p.parse_args()).items()})

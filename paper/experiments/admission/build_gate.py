"""Link unmodified compact clients to the RocksDB Put queue experiment."""
import argparse
import json
from pathlib import Path
import subprocess as sp
import sys

HERE=Path(__file__).resolve().parent
EX=HERE.parent
sys.path.insert(0,str(EX))
from heads.build_heads import inputs as parent_inputs
from peers.run import require,sha,write


def sources():
    return parent_inputs()|{str(p.relative_to(EX)):sha(p) for p in (
        HERE/"put_queue.h",HERE/"build_gate.py",HERE/"stress.cc",HERE/"concurrent.cc")}


def adapt(src):
    s='#include "put_queue.h"\n#include "rocksdb/write_batch.h"\n'+src
    s=s.replace("struct Store {",'''struct Args { const unsigned char* key; const unsigned char* value; };

struct Store {
  bool combine = false;
  PutQueue<Args> queue;
  rk::WriteBatch batch{2048};''')
    s=s.replace('    delete db;',r'''    delete db;
    std::fprintf(stderr,"gate enabled=%d calls=%llu groups=%llu\n",int(combine),
                 (unsigned long long)queue.Calls(),(unsigned long long)queue.Groups());''')
    s=s.replace("  rk::Options o;",'''  auto* gate=std::getenv("PUT_QUEUE");
  if (!gate || (std::strcmp(gate,"1") && std::strcmp(gate,"0"))) std::abort();
  store->combine=*gate=='1';
  rk::Options o;''')
    s=s.replace("  return checked(w->store->db->Put(",'''  auto* d=w->store;
  if (d->combine) {
    bool success=d->queue.Put(Args{key,value},[&](auto visit) {
      auto* cf=d->index();
      auto& b=d->batch;
      b.Clear();
      bool ready=true;
      visit([&](const Args& a) {
        if (ready) ready=checked(b.Put(cf,rk::Slice((const char*)a.key,32),
                                            rk::Slice((const char*)a.value,80)));
      });
      return ready && checked(d->db->Write(w->write,&b));
    });
    return success?1:-1;
  }
  return checked(w->store->db->Put(''')
    require(s.count("PutQueue<Args>")==s.count("queue.Put(")==s.count("PUT_QUEUE")==1,"binding")
    return s


def build(root,source,repaired,out):
    out.mkdir(parents=True)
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
        for suf,inp in {"get":client/"common.o","mix":mixed/"common.o","exit":HERE/"concurrent.cc"}.items():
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
    p.add_argument("--out",type=Path,default=Path("build/route-triptych/gate-bin"))
    build(**{k:v.resolve() for k,v in vars(p.parse_args()).items()})

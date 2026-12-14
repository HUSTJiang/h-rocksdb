"""Change only the file options supplied to new append logs."""
import argparse
import json
from pathlib import Path
import subprocess as sp
import sys

HERE = Path(__file__).resolve().parent
EX = HERE.parent
sys.path.insert(0, str(EX))
from peers.run import require, sha, write


def sources():
    return {k:sha(HERE/k) for k in ("build.py","log_fs.h","exit.cc")}


def adapter(code):
    code = '#include "log_fs.h"\n' + code
    code = code.replace("struct Store {", """struct Store {
  std::shared_ptr<LogFS> fs;
  std::unique_ptr<rk::Env> environment;""")
    code = code.replace("    delete db;", "    delete db;\n    fs->Report();")
    code = code.replace("  rk::Options o;", """  const char* flag = std::getenv("LOG_MMAP");
  if (!flag || (std::strcmp(flag,"1") && std::strcmp(flag,"0"))) std::abort();
  store->fs=std::make_shared<LogFS>(*flag=='1');
  store->environment=rk::NewCompositeEnv(store->fs);
  rk::Options o;
  o.env=store->environment.get();""")
    require(code.count("LOG_MMAP")==1 and code.count("fs->Report()")==1, "adapter patch")
    return code


def build(root, source, dest, route_lib):
    dest.mkdir(parents=True)
    previous = json.loads((source/"build.json").read_text())
    require(sha(source/"adapter.cc")==previous["source"],"input binding")
    src=dest/"adapter.cc"
    src.write_text(adapter((source/"adapter.cc").read_text()))
    peers, mixed = root/"route-peer-c/bin", root/"route-peer-mixed/bin2"
    stock = root/"route-baselines/rocksdb-8.1.1-6a436150"
    flags=json.loads((EX/"ycsb/compiler.json").read_text())["compile"]
    abi=[x for x in flags if x.startswith("-D") and x!="-DNDEBUG"]
    files, objects = {},{}
    for engine in ("route", "upstream"):
        tree,lib,extra=(root/"route-paper-worktree",route_lib,
              ["-DROUTE","-I",root/"route-restart-candidate/src/include"]) if engine=="route" else (
              stock/"src",stock/"build/librocksdb.a",[])
        require(sha(lib)==previous["libraries"][engine],engine)
        obj=dest/(engine+".o")
        sp.run(["g++","-std=c++17","-O3","-march=native","-DNDEBUG","-pthread",
                "-I",peers,"-I",EX/"point","-I",HERE,*abi,*extra,"-fno-rtti","-fno-omit-frame-pointer",
                "-momit-leaf-frame-pointer","-fno-builtin-memcmp","-I",tree,"-I",tree/"include",
                "-c",src,"-o",obj],check=True)
        objects[engine]=sha(obj)
        for suffix,inp in {"get":peers/"common.o","mix":mixed/"common.o","exit":HERE/"exit.cc"}.items():
            name = engine+"_"+suffix
            if suffix != "exit":
                require([sha(inp)]==previous["clients"][name],name)
            sp.run(["g++","-std=c++17","-O2","-pthread","-I",EX/"point",inp,obj,lib,
                    "-ldl","-lgflags","-lrt","-o",dest/name],check=True)
            files[name]=sha(dest/name)
    for name in ("remix_get","disco_get","remix_mix","disco_mix","disco.so"):
        require(sha(source/name)==previous["binaries"][name],name)
        (dest/name).symlink_to(source/name)
        files[name]=sha(dest/name)
    write(dest/"build.json",dict(input=previous,adapter=sha(src),objects=objects,binaries=files,
          sources=sources(),compiler=sp.check_output(["g++","-dumpfullversion"],text=True).strip()))


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--root",type=Path,default=Path("build"))
    p.add_argument("--source",type=Path,default=Path("build/route-triptych/matched-bin"))
    p.add_argument("--dest",type=Path,default=Path("build/route-triptych/wal-bin"))
    p.add_argument("--route-lib",type=Path,default=Path("build/route-ordered/single-validation/checked/fixed/hash_once/librocksdb.a"))
    build(**{k:v.resolve() for k,v in vars(p.parse_args()).items()})

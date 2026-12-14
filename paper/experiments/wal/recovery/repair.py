"""Rebuild just WAL recovery and relink the fatal-exit test, leaving timed clients unchanged."""
import argparse
import gzip
import json
from pathlib import Path
import shutil
import subprocess as sp
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
import reopen
from build import require, sha, write

EX = HERE.parents[1]
FILE = Path("db/db_impl/db_impl_open.cc")


def sources():
    return {k:sha(HERE/k) for k in ("repair.py","repair.patch","regression.patch")}


def build(root, source, dest, parent):
    tree = root/"route-paper-worktree"
    original = json.loads((source/"build.json").read_text())
    require(sha(parent) == original["input"]["libraries"]["route"], "library")
    require(sha(source/"route.o")==original["objects"]["route"], "binding")
    require(sha(source/"upstream_exit")==original["binaries"]["upstream_exit"], "upstream")
    dest.mkdir(parents=True)
    lib = dest/"librocksdb.a"
    shutil.copyfile(parent,lib)
    src = dest/FILE
    obj = dest/(FILE.name+".o")
    src.parent.mkdir(parents=True)
    shutil.copyfile(tree/FILE,src)
    sp.run(["patch","--fuzz=0","-p1","-i",HERE/"repair.patch"],cwd=dest,check=True)
    flags = json.loads((EX/"ycsb/compiler.json").read_text())["compile"]
    sp.run([*flags,"-std=c++17","-I",tree,"-I",tree/"include",
            f"-fmacro-prefix-map={dest}/={tree}/","-c",src,"-o",obj],check=True)
    require(sp.check_output(["ar","t",lib],text=True).splitlines().count(obj.name)==1, "member")
    sp.run(["ar","rs",lib,obj],check=True)
    require(sp.check_output(["ar","p",lib,obj.name])==obj.read_bytes(), "archive")
    sp.run(["g++","-std=c++17","-O2","-pthread","-I",EX/"point",HERE.parent/"exit.cc",
            source/"route.o",lib,"-ldl","-lgflags","-lrt","-o",dest/"route_exit"],check=True)
    (dest/"upstream_exit").symlink_to(source/"upstream_exit")
    info=dict(original,repair=dict(sources=sources(),base=sha(tree/FILE),source=sha(src),
              object=sha(obj),library=sha(lib),parent=original["binaries"]["route_exit"]))
    info["binaries"]=dict(original["binaries"],route_exit=sha(dest/"route_exit"))
    write(dest/"build.json",info)


def check(before,after):
    reopen.check(dict(before,cells=before["cells"][:-1]),True)
    f=before["cells"][-1]
    require(len(before["cells"])==31 and (f["count"],f["mode"],f["engine"])==(65537,"auto","route")
            and f["put"]["status"]==85 and "acked=65537 shared=0" in f["put"]["log"]
            and f["read"]["status"]==6, "earlier build did not exhibit an interior gap")
    original=before["build"]
    info=after["build"]
    require(info["repair"]["sources"]==sources()
        and info["repair"]["parent"]==original["binaries"]["route_exit"]
        and info["binaries"]["route_exit"]!=original["binaries"]["route_exit"]
        and info["binaries"]["upstream_exit"]==original["binaries"]["upstream_exit"]
        and info["input"]==original["input"] and info["objects"]==original["objects"], "lineage")
    reopen.check(after)


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--root",type=Path,default=Path("build"))
    p.add_argument("--source",type=Path,default=Path("build/route-triptych/wal-bin"))
    p.add_argument("--parent",type=Path,default=Path("build/route-ordered/single-validation/checked/fixed/hash_once/librocksdb.a"))
    p.add_argument("--dest",type=Path)
    a=p.parse_args()
    if a.dest:
        build(a.root.resolve(),a.source.resolve(),a.dest.resolve(),a.parent.resolve())
    else:
        check(json.loads(gzip.decompress((HERE/"before.json.gz").read_bytes())),
              json.loads((HERE.parent/"recovery.json").read_bytes()))

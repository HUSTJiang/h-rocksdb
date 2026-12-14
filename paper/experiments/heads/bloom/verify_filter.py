"""Use the release objects to exercise serial and concurrent Bloom insertions."""
from pathlib import Path
import argparse
import json
import subprocess as sp
import tempfile

from build_filter import HERE, EX, ENGINES, WORK, sha, require, write, lineage


def verify(d, original=True):
    require(sha(HERE/"verify_filter.py")==d["test"] and sha(HERE/"verify_filter.cc")==d["source"],
            "validation sources")
    lines=[f"concurrent={a} whole={b} transform={t} checks=24606 readers=1 writers=4"
           for a in (0,1) for b in (0,1) for t in range(4)]
    for e in ENGINES:
        require(d[e]["stdout"].splitlines()==lines,"complete insertion matrix")
    if original:
        b=json.loads((HERE/"checks.json").read_bytes())["build"]
        for e in ENGINES:
            require(d[e]["object"]==b["objects"]["once"][e],"same memtable source")
    print("Two release objects passed 32 configurations and 787,392 point checks.")


def test(root,path,dest):
    flags=json.loads((EX/"ycsb/compiler.json").read_bytes())["compile"]
    b=json.loads((path/"build.json").read_bytes())
    lineage(b,False)
    d=dict(test=sha(HERE/"verify_filter.py"),source=sha(HERE/"verify_filter.cc"))
    for e in ENGINES:
        stock=root/"route-baselines/rocksdb-8.1.1-6a436150"
        if e=="route":
            src,lib=root/"route-paper-worktree",path.parent/"recovery-bin/librocksdb.a"
        else:
            src,lib=stock/"src",stock/"build/librocksdb.a"
        folder=path/"once"/e
        obj=folder/"memtable.cc.o"
        require(sha(obj)==b["objects"]["once"][e] and
                sha(folder/"db/memtable_bloom.h")==b["code"]["once"][e]["memtable_bloom.h"] and
                sha(lib)==b["parent"]["parent"]["parent"]["libraries"][e],"link inputs")
        out=folder/"verify_filter"
        sp.run([*flags,"-std=c++17","-I",folder,"-I",src,"-I",src/"include",HERE/"verify_filter.cc",
                obj,lib,"-ldl","-lgflags","-lrt","-o",out],check=True)
        with tempfile.TemporaryDirectory(dir=path) as tmp:
            result=sp.run([out,tmp],text=True,stdout=sp.PIPE,check=True)
        d[e]=dict(executable=sha(out),object=sha(obj),stdout=result.stdout)
    verify(d,False)
    write(dest,d)


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--run",action="store_true")
    p.add_argument("--bin",type=Path,default=WORK/"bloom-bin")
    p.add_argument("--root",type=Path,default=Path("build"))
    p.add_argument("--report",type=Path,default=HERE/"filter_tests.json")
    a=p.parse_args()
    if a.run:
        test(a.root,a.bin,a.report)
    else:
        verify(json.loads(a.report.read_bytes()))

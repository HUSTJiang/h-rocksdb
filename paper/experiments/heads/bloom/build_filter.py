"""Compile the before/after versions of the shared memtable filter from the same source."""
import argparse
import json
import os
from pathlib import Path
import re
import shutil
import subprocess as sp
import sys

HERE = Path(__file__).resolve().parent
EX = HERE.parents[1]
sys.path.insert(0, str(HERE.parent/"links"))
import build_database as db
from build_database import sha, write, require
from run_database import drivers as linked_sources

MODES = ("both","once")
ENGINES = ("route","upstream")
WORK = Path("build/route-triptych")
INPUT = {"route":"58f55f5706d7b58f946081a5ded1fa24c5c6d69077b0dfdc88b7c48af6cf8e09",
         "upstream":"e58a9b965d8063dc45942efe9511ee2731843fc1e1145acc48a43fe244dccee0"}


def sources():
    return linked_sources() | {str(p.relative_to(EX)):sha(p) for p in
        (HERE/"build_filter.py",HERE/"once.patch")}


def build(root, prev, dest):
    parent=json.loads((prev/"build.json").read_bytes())
    db.lineage(parent,False)
    require(parent["compiler"]==sp.check_output(["g++","-dumpfullversion"],text=True).strip(),"compiler")
    dest.mkdir(parents=True)
    flags=json.loads((EX/"ycsb/compiler.json").read_bytes())["compile"]
    loader = root/"route-peer-c/bin/common.o"
    src = root/"route-peer-mixed/bin2/common.o"
    upstream=root/"route-baselines/rocksdb-8.1.1-6a436150"
    b=dict(parent=parent, sources=sources(), input=INPUT, programs={}, code={}, objects={})
    for mode in MODES:
        path=dest/mode
        path.mkdir()
        b["code"][mode]={}
        b["objects"][mode]={}
        files = b["programs"][mode]={}
        for e in ENGINES:
            if e=="route":
                tree,lib=root/"route-paper-worktree",prev.parent/"recovery-bin/librocksdb.a"
                include=["-I",root/"route-restart-candidate/src/include"]
            else:
                tree,lib=upstream/"src",upstream/"build/librocksdb.a"
                include=[]
            obj=prev/(e+".o")
            require(sha(obj)==parent["objects"][e] and sha(lib)==parent["parent"]["parent"]["libraries"][e]
                    and [sha(loader)]==parent["parent"]["clients"][e+"_get"]
                    and [sha(src)]==parent["parent"]["clients"][e+"_mix"],"link inputs")
            require(sha(tree/"db/memtable.cc")==INPUT[e],"original source")
            work=path/e
            (work/"db").mkdir(parents=True)
            unit=work/"db/memtable.cc"
            shutil.copyfile(tree/"db/memtable.cc",unit)
            if mode=="once":
                sp.run(["patch","--batch","--forward","--fuzz=0","-p1","-i",HERE/"once.patch"],
                       cwd=work,check=True)
            out=work/"memtable.cc.o"
            # Use the same flags for the two memtable objects. Their objects
            # precede the archive, so the old member is never extracted.
            sp.run([*flags,"-std=c++17","-I",work,*include,"-I",tree,"-I",tree/"include",
                    "-c",unit,"-o",out],check=True)
            b["code"][mode][e]={p.name:sha(p) for p in (work/"db").iterdir() if not p.name.endswith(".orig")}
            b["objects"][mode][e]=sha(out)
            for suffix,client in (("get",loader),("mix",src),("exit",EX/"admission/concurrent.cc")):
                f=e+"_"+suffix
                sp.run(["g++","-std=c++17","-O2","-pthread","-I",EX/"point",client,obj,out,lib,
                        "-ldl","-lgflags","-lrt","-o",path/f],check=True)
                files[f]=sha(path/f)
            print(mode,e,"ready",flush=True)
        for f in ("disco_get","remix_get","disco_mix","remix_mix","disco.so","oracle"):
            require(sha(prev/f)==parent["binaries"][f],"peer or oracle")
            (path/f).symlink_to((prev/f).resolve())
            files[f]=parent["binaries"][f]
    write(dest/"build.json",b)


def lineage(b,original=True):
    db.lineage(b["parent"],original)
    require(b["input"]==INPUT and sources()==b["sources"],"sources")
    code=b["code"]
    require(code["once"]["route"]["memtable_bloom.h"]==code["once"]["upstream"]["memtable_bloom.h"],
            "shared filter helper")
    for e in ENGINES:
        require(code["both"][e]=={"memtable.cc":INPUT[e]} and
                code["once"][e]["memtable.cc"]!=INPUT[e] and b["objects"]["once"][e]!=b["objects"]["both"][e],
                "compiled change")
    f=b["programs"]
    common={"remix_get","disco_get","remix_mix","disco_mix","disco.so","oracle"}
    engines={e+"_"+client for e in ENGINES for client in ("exit","mix","get")}
    for mode in MODES:
        require(set(f[mode])==common|engines and
                all(f[mode][k]==b["parent"]["binaries"][k] for k in common),"unmodified references")
    require(all(f["both"][k]!=f["once"][k] for k in engines),"linked change")
    if original:
        require(b["parent"]==json.loads((db.HERE/"checks.json").read_bytes())["build"],
                "same version chains")


def check(proof,original=True):
    lineage(proof["build"],original)
    env=db.policy("linked")
    for (e,m),v in zip(((e,m) for e in ENGINES for m in MODES),proof["tests"],strict=True):
        require((v["engine"],v["mode"],v["options"])==(e,m,env),"engine and environment")
        for phase,code in (("put",85),("read",0)):
            rc,text=v[phase]
            require(rc==code and "mem=linked buckets=65536 size=8\n" in text and
                    "manual=0 hash=1\n" in text,"chain and WAL policy")
            if phase=="put":
                require("acked=131128 readback=131128 shared=0\n" in text,"acknowledged")
            else:
                require("recovered=131128\n" in text and "gate enabled=1 calls=0 groups=0\n" in text
                        and re.search(r"logfs mapped=0 opened=[1-9]\d*\n",text),"reopen")
    print("Both engines and both filter policies recovered 131,128 acknowledged updates each.")


def validate(path):
    b=json.loads((path/"build.json").read_bytes())
    lineage(b,False)
    require(all(sha(path/m/k)==h for m in MODES for k,h in b["programs"][m].items()),"binaries")
    proof=dict(build=b,tests=[])
    for e in ENGINES:
        for m in MODES:
            env=db.policy("linked")
            r=dict(engine=e,mode=m,options=env)
            for phase,rc in (("put",85),("read",0)):
                p=sp.run([path/m/(e+"_exit"),phase,path/(e+"-"+m)],
                         env=os.environ|env,capture_output=True,text=True)
                r[phase]=[p.returncode,p.stderr]
                require(p.returncode==rc,p.stderr[-500:])
            proof["tests"].append(r)
    check(proof,False)
    write(path/"checks.json",proof)


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("action",choices=("build","validate","check"))
    p.add_argument("--root",type=Path,default=Path("build"))
    p.add_argument("--linked",type=Path,default=WORK/"linked-bin")
    p.add_argument("--bin",type=Path,default=WORK/"bloom-bin")
    a=p.parse_args()
    if a.action=="build":
        build(a.root.resolve(),a.linked.resolve(),a.bin.resolve())
    elif a.action=="validate":
        validate(a.bin.resolve())
    else:
        check(json.loads((HERE/"checks.json").read_bytes()))

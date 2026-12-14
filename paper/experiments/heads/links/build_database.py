"""Build one adapter per engine with both of the tested chain layouts."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess as sp
import sys

HERE = Path(__file__).resolve().parent
EX = HERE.parents[1]
sys.path[:0] = [str(EX),str(EX/"combined")]
from heads.links import build as replay
from build_combo import sources as client_sources, sha, write, require
from verify_combo import policy as prior_policy

ARMS = ("plus","linked")
ENGINES = ("route","upstream")


def sources():
    return replay.sources() | client_sources() | {
        str(p.relative_to(EX)):sha(p) for p in (
            HERE/"build_database.py", EX/"combined/verify_combo.py", EX/"admission/concurrent.cc")}


def adapt(text):
    before = 'const bool heads = !std::strcmp(style,"split");'
    after = ('const bool linked = !std::strcmp(style,"linked");\n'
             '  const bool heads = linked || !std::strcmp(style,"split");')
    init = 'o.memtable_factory = rk::NewVersionedHashMemTableFactory(buckets);'
    factory = ('o.memtable_factory = linked ? rk::NewLinkedHashMemTableFactory(buckets) :\n'
               '                                     rk::NewVersionedHashMemTableFactory(buckets);')
    require(text.count(before)==text.count(init)==1,"adapter version")
    return '#include "linked.cc"\n'+text.replace(before,after).replace(init,factory)


def build(root, work, dest):
    base = work/"combined-bin"
    parent = json.loads((base/"build.json").read_text())
    require(parent["sources"]==client_sources() and sha(base/"adapter.cc")==parent["adapter"],
            "combined parent")
    dest.mkdir(parents=True)
    src = dest/"adapter.cc"
    src.write_text(adapt((base/"adapter.cc").read_text()))
    (dest/"linked.cc").write_text(replay.variant("linked"))
    flags = json.loads((EX/"ycsb/compiler.json").read_text())["compile"]
    peers, mix = root/"route-peer-c/bin", root/"route-peer-mixed/bin2"
    bench = root/"route-evaluation/bench1"
    stock = root/"route-baselines/rocksdb-8.1.1-6a436150"
    data = dict(parent=parent,sources=sources(),adapter=sha(src),linked=sha(dest/"linked.cc"),
                binaries={},objects={},compiler=sp.check_output(["g++","-dumpfullversion"],text=True).strip())
    for engine in ENGINES:
        if engine=="route":
            tree, lib = root/"route-paper-worktree", work/"recovery-bin/librocksdb.a"
            extra = ["-DROUTE","-I",root/"route-restart-candidate/src/include"]
        else:
            tree, lib, extra = stock/"src", stock/"build/librocksdb.a", []
        require(sha(lib)==parent["parent"]["libraries"][engine], "library")
        obj = dest/(engine+".o")
        sp.run([*flags,"-std=c++17","-I",peers,"-I",EX/"point",
                "-I",EX/"heads/confirm","-I",EX/"heads","-I",EX/"service","-I",EX/"wal",
                *extra,"-I",tree,"-I",tree/"include","-c",src,"-o",obj],check=True)
        data["objects"][engine] = sha(obj)
        files = dict(get=[peers/"common.o"], mix=[mix/"common.o"], load=[bench/"loader.o"],
                     read=[bench/engine/(n+".o") for n in
                           ("db_bench","simulated_hybrid_file_system","db_bench_tool")],
                     exit=[EX/"admission/concurrent.cc"])
        for kind, inputs in files.items():
            f = engine+"_"+kind
            if kind!="exit":
                require([sha(p) for p in inputs]==parent["clients"][f], "client objects")
            sp.run(["g++","-std=c++17","-O2","-pthread","-I",EX/"point",*inputs,obj,lib,
                    "-ldl","-lgflags","-lrt","-o",dest/f],check=True)
            data["binaries"][f] = sha(dest/f)
        print(engine,"built",flush=True)
    for f,h in parent["binaries"].items():
        if f not in data["binaries"]:
            require(sha(base/f)==h,f)
            (dest/f).symlink_to((base/f).resolve())
            data["binaries"][f]=h
    write(dest/"build.json",data)


def policy(kind):
    require(kind in ARMS, "profile")
    env = prior_policy("plus")
    if kind=="linked":
        env["HEAD_STYLE"]="linked"
    return env


def lineage(b, original):
    base=b["parent"]
    require(b["sources"]==sources() and b["compiler"]==base["compiler"] and
            b["linked"]==hashlib.sha256(replay.variant("linked").encode()).hexdigest(),
            "linked implementation")
    require(set(b["binaries"])==set(base["binaries"]) and all(
            (b["binaries"][n]!=h)==n.startswith(("route_","upstream_"))
            for n,h in base["binaries"].items()), "client identity")
    if original:
        other=json.loads((EX/"combined/checks.json").read_bytes())["build"]
        trial=json.loads((HERE/"evidence.json").read_bytes())["plan"]
        require(base==other and b["linked"]==trial["generated"]["linked.cc"],
                "same adapter parent and microbenchmark code")


def audit(data, original=True):
    lineage(data["build"], original)
    order=[(a,b) for a in ENGINES for b in ARMS]
    for (a,b),record in zip(order,data["tests"],strict=True):
        env=policy(b)
        require(record["engine"]==a and record["options"]==env,"case")
        for phase in ("put","read"):
            code,text=record[phase]
            require(code==(85 if phase=="put" else 0) and
                    f"mem={env['HEAD_STYLE']} buckets=65536 size=8\n" in text and
                    "manual=0 hash=1\n" in text,"memtable or WAL")
            if phase=="put":
                require("acked=131128 readback=131128 shared=0\n" in text,"acknowledged")
            else:
                require("recovered=131128\n" in text and
                        "gate enabled=1 calls=0 groups=0\n" in text and
                        re.search(r"logfs mapped=0 opened=[1-9]\d*\n",text),"reopen")
    print("Four concurrent exit histories recovered, regular WAL, 131128 Puts each.")


def validate(d):
    b=json.loads((d/"build.json").read_bytes())
    require(all(sha(d/k)==v for k,v in b["binaries"].items()),"binaries")
    tests=[]
    for a in ENGINES:
        for kind in ARMS:
            env=policy(kind)
            r=dict(engine=a,options=env)
            for phase in ("put","read"):
                v=sp.run([d/(a+"_exit"),phase,d/(a+"-"+kind)],
                         env=os.environ|env,capture_output=True,text=True)
                r[phase]=[v.returncode,v.stderr]
                if v.returncode!=(85 if phase=="put" else 0):
                    raise RuntimeError(v.stderr[-500:])
            tests.append(r)
    proof=dict(build=b,tests=tests)
    audit(proof,False)
    write(d/"checks.json",proof)


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("action",choices=("build","validate","audit"))
    p.add_argument("--root",type=Path,default=Path("build"))
    p.add_argument("--work",type=Path,default=Path("build/route-triptych"))
    p.add_argument("--bin",type=Path,default=Path("build/route-triptych/linked-bin"))
    a=p.parse_args()
    if a.action=="build":
        build(a.root.resolve(),a.work.resolve(),a.bin.resolve())
    elif a.action=="validate":
        validate(a.bin.resolve())
    else:
        audit(json.loads((HERE/"checks.json").read_bytes()))

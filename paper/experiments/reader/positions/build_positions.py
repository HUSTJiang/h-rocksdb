"""Relink fixed clients with a streaming memtable and optional exact position reuse."""
import argparse
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import shutil
import subprocess as sp
import sys

HERE=Path(__file__).resolve().parent
EX=HERE.parents[1]
sys.path.insert(0,str(EX))
from heads.stream import measure as stream
from heads.bloom import build_filter as filters
from reader import build_reader as reader
from build_database import require, sha, write, policy

VARIANTS=("linked","stream","reuse")
TESTS=(("route","linked"),("route","stream"),("route","reuse"),("upstream","stream"))
STORAGE=Path("table/epoch_slab")
POINT="read_table.cc"
WORK=Path("build/route-triptych")


def sources():
    return stream.sources() | filters.sources() | reader.sources() | {
        str(p.relative_to(EX)):sha(p) for p in
        (HERE/"build_positions.py",HERE/"positions.patch")}


def digest(s):
    return sha256(s.encode()).hexdigest()


def read(p):
    return json.loads(p.read_bytes())


def build(root,work,out):
    out.mkdir(parents=True)
    refs=work/"linked-bin"
    base=work/"reader-bin/both"
    once=work/"bloom-bin/once"
    inputs=read(refs/"build.json")
    frame=read(base.parent/"build.json")
    bloom=read(once.parent/"build.json")
    filters.lineage(bloom,False)
    reader.verify(frame,False)
    require(bloom["parent"]==inputs and inputs["parent"]==frame["parent"],"common clients")
    require(all(sha(refs/k)==v for k,v in inputs["binaries"].items()) and
            sha(refs/"adapter.cc")==inputs["adapter"],"adapter and base programs")
    for name in reader.FILES:
        require(sha(base/STORAGE/name)==frame["patches"]["both"][name],"frame source")
    flags=read(EX/"ycsb/compiler.json")["compile"]
    scan=out/"reuse"
    (scan/STORAGE).mkdir(parents=True)
    unit=scan/STORAGE/POINT
    shutil.copyfile(base/STORAGE/POINT,unit)
    sp.run(["patch","--batch","--fuzz=0","-p1","-i",HERE/"positions.patch"],cwd=scan,check=True)
    tree=root/"route-paper-worktree"
    hot=scan/(POINT+".o")
    sp.run([*flags,"-std=c++17","-I",scan,"-I",base,"-I",tree,"-I",tree/"include",
            f"-fmacro-prefix-map={scan}/={tree}/","-c",unit,"-o",hot],check=True)
    old=(refs/"adapter.cc").read_text()
    src=out/"adapter.cc"
    src.write_text(old.replace('#include "linked.cc"','#include "ahead.cc"')
                      .replace("NewLinkedHashMemTableFactory","NewAheadHashMemTableFactory"))
    (out/"ahead.cc").write_text(stream.variant("ahead"))
    require(src.read_text().count("NewAheadHashMemTableFactory")==1,"selected cursor")
    plan=dict(reader=frame,filter=bloom,sources=sources(),binaries={},adapters={},
              point=sha(unit),object=sha(hot),cursor=sha(out/"ahead.cc"),adapter=sha(src),
              compiler=sp.check_output(["c++","-dumpfullversion"],text=True).strip())
    peer=root/"route-peer-c/bin"
    mixed=root/"route-peer-mixed/bin2"
    bench=root/"route-evaluation/bench1"
    stock=root/"route-baselines/rocksdb-8.1.1-6a436150"
    for variant in VARIANTS:
        d=out/variant
        d.mkdir(exist_ok=True)
        plan["binaries"][variant]=dict(inputs["binaries"])
    for e in ("route","upstream"):
        engine,lib,extra=(tree,work/"recovery-bin/librocksdb.a",["-DROUTE","-I",
                         root/"route-restart-candidate/src/include"]) if e=="route" else (
                         stock/"src",stock/"build/librocksdb.a",[])
        require(sha(lib)==inputs["parent"]["parent"]["libraries"][e],"archive")
        obj=out/(e+".o")
        sp.run([*flags,"-std=c++17","-I",peer,"-I",EX/"point","-I",EX/"heads/confirm",
                "-I",EX/"heads","-I",EX/"service","-I",EX/"wal",*extra,
                "-I",engine,"-I",engine/"include","-c",src,"-o",obj],check=True)
        plan["adapters"][e]=sha(obj)
        clients=dict(get=[peer/"common.o"],mix=[mixed/"common.o"],load=[bench/"loader.o"],
                     read=[bench/e/(n+".o") for n in
                           ("db_bench","simulated_hybrid_file_system","db_bench_tool")],
                     exit=[EX/"admission/concurrent.cc"])
        mt=once/e/"memtable.cc.o"
        require(sha(mt)==bloom["objects"]["once"][e],"filter implementation")
        for variant in (("stream","reuse") if e=="route" else ("stream",)):
            d=out/variant
            objects=[obj,mt]
            if e=="route":
                for n in reader.FILES[::2]:
                    o=base/(n+".o")
                    require(sha(o)==frame["objects"]["both"][o.name],"reader")
                    objects.append(hot if n==POINT and variant=="reuse" else o)
            for role,files in clients.items():
                k=e+"_"+role
                if role!="exit":
                    require([sha(f) for f in files]==inputs["parent"]["clients"][k],"client objects")
                sp.run(["g++","-std=c++17","-O2","-pthread","-I",EX/"point",*files,*objects,
                        lib,"-ldl","-lgflags","-lrt","-o",d/k],check=True)
                plan["binaries"][variant][k]=sha(d/k)
            print(e,variant,flush=True)
    for variant in VARIANTS:
        for name,h in plan["binaries"][variant].items():
            f=out/variant/name
            if not f.exists():
                require(sha(refs/name)==h,"parent program")
                f.symlink_to(refs/name)
    lineage(plan,False)
    write(out/"build.json",plan)


def lineage(b,original=True):
    r=b["reader"]
    f=b["filter"]
    parent=f["parent"]
    reader.verify(r,original)
    filters.lineage(f,original)
    require(r["parent"]==parent["parent"] and b["sources"]==sources() and
            b["compiler"]==parent["compiler"]==r["compiler"],"shared client sources")
    require(b["cursor"]==digest(stream.variant("ahead")) and
            b["object"]!=r["objects"]["both"][POINT+".o"] and
            b["point"]!=r["patches"]["both"][POINT] and
            b["adapter"]!=parent["adapter"] and
            all(b["adapters"][e]!=h for e,h in parent["objects"].items()),"candidate changes")
    programs=b["binaries"]
    require(programs["linked"]==parent["binaries"] and set(programs)==set(VARIANTS),"parent")
    for name,h in programs["linked"].items():
        values={p[name] for p in programs.values()}
        require(len(values)==(3 if name.startswith("route_") else
                2 if name.startswith("upstream_") else 1),name)
    if original:
        require(f==read(filters.HERE/"checks.json")["build"] and
                r==read(reader.HERE/"checks.json")["build"] and
                b["cursor"]==read(stream.HERE/"evidence.json")["plan"]["generated"]["ahead.cc"],
                "same components")


def audit(proof,original=True):
    lineage(proof["build"],original)
    for (engine,mode),entry in zip(TESTS,proof["tests"],strict=True):
        require((entry["engine"],entry["mode"],entry["options"])==
                (engine,mode,policy("linked")),"reopen profile")
        for phase,code in (("put",85),("read",0)):
            rc,log=entry[phase]
            require(rc==code and "mem=linked buckets=65536 size=8\n" in log and
                    "manual=0 hash=1\n" in log,"memtable and WAL")
            if phase=="put":
                require("acked=131128 readback=131128 shared=0\n" in log,"Put visibility")
            else:
                require("recovered=131128\n" in log and "gate enabled=1 calls=0 groups=0\n" in log
                        and re.search(r"logfs mapped=0 opened=[1-9]\d*\n",log),"exit recovery")
    print("Four exit/reopen histories, 131128 acknowledged Puts each.")


def validate(path):
    b=read(path/"build.json")
    lineage(b,False)
    require(all(sha(path/v/k)==h for v in VARIANTS for k,h in b["binaries"][v].items()),"programs")
    proof=dict(build=b,tests=[])
    for e,m in TESTS:
        env=policy("linked")
        entry=dict(engine=e,mode=m,options=env)
        for phase,rc in (("put",85),("read",0)):
            p=sp.run([path/m/(e+"_exit"),phase,path/(e+"-"+m)],
                     env=os.environ|env,capture_output=True,text=True)
            entry[phase]=[p.returncode,p.stderr]
            require(p.returncode==rc,p.stderr[-500:])
        proof["tests"].append(entry)
    audit(proof,False)
    write(path/"checks.json",proof)


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("action",choices=("build","validate","audit"))
    p.add_argument("--root",type=Path,default=Path("build"))
    p.add_argument("--work",type=Path,default=WORK)
    p.add_argument("--bin",type=Path,default=WORK/"positions-bin")
    a=p.parse_args()
    if a.action=="build":
        build(a.root.resolve(),a.work.resolve(),a.bin.resolve())
    elif a.action=="validate":
        validate(a.bin.resolve())
    else:
        audit(read(HERE/"checks.json"))

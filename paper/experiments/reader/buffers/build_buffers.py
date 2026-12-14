"""Pair the streaming cursor with matched write-buffer limits on four stores."""
import argparse
from contextlib import contextmanager
import json
import os
from pathlib import Path
import re
import subprocess as sp
import sys

HERE=Path(__file__).resolve().parent
EX=HERE.parents[1]
sys.path.insert(0,str(EX/"reader/positions"))
import build_positions as pos
from build_positions import read, write, sha, digest, require, WORK
sys.path.insert(0,str(EX/"scale/capacity"))
import build_capacity as capacity

LIMITS=("filtered8","filtered16","plain16")
TESTS=(("route","filtered8"),("route","filtered16"),("route","plain16"),("upstream","plain16"))


def sources():
    return pos.sources() | capacity.sources() | {"reader/buffers/build_buffers.py":sha(HERE/"build_buffers.py")}


def policy(label):
    opts=pos.policy("linked")
    require(label in LIMITS,"buffer profile")
    opts.update(HEAD_SIZE="8" if label=="filtered8" else "16",
                USE_MEM_FILTER="0" if label=="plain16" else "1")
    return opts


def adapter(template):
    require(template.count(".02")==2,"Bloom configuration and check")
    src=template.replace(".02","(filter ? .02 : 0.)")
    return capacity.edits(src,[
        ("if (*flag != '0' || store->combine != heads || mib != (heads ? 8 : 4))",
         '''const char* setting = std::getenv("USE_MEM_FILTER");
  if (!setting || (std::strcmp(setting,"0") && std::strcmp(setting,"1"))) std::abort();
  bool filter = *setting=='1';
  if (*flag!='0' || !store->combine || !linked || (mib!=16 && !(mib==8 && filter)))'''),
        ('size=%zu\\n",style,buckets,mib);',
         'size=%zu\\n",filter ? "linked-on" : "linked-off",buckets,mib);')])


def peer(e):
    src=capacity.peer(e)
    return capacity.edits(src,[(capacity.WIDTH,"\nstatic size_t buffer_mib(void) { return 16; }\n")])


@contextmanager
def banners():
    # The original client imports the same module via two search paths.
    from report_combo import check
    from run_combo import execute
    tables=[check.peers.EXPECTED,execute.peers.EXPECTED,
            execute.dbbench.EXPECTED,execute.suite.EXPECTED]
    tables=list({id(t):t for t in tables}.values())
    originals=[t.copy() for t in tables]
    try:
        for t in tables:
            t["remix"]+=" mt_mib=16 wal_mib=32"
            t["disco"]=t["disco"].replace("mt_mib=4 wal_mib=8","mt_mib=16 wal_mib=32")
            require(t["disco"].count("mt_mib=16 wal_mib=32")==1,"peer open")
        yield
    finally:
        for t,saved in zip(tables,originals):
            t.update(saved)


def build(root,work,out):
    prior=work/"positions-bin"
    p=read(prior/"build.json")
    pos.lineage(p,False)
    proof=read(prior/"checks.json")
    require(proof["build"]==p and sha(prior/"adapter.cc")==p["adapter"] and
            sha(prior/"ahead.cc")==p["cursor"],"validated client and cursor")
    out.mkdir(parents=True)
    host=out/"adapter.cc"
    host.write_text(adapter((prior/"adapter.cc").read_text()))
    meta=dict(parent=p,sources=sources(),adapter=sha(host),peers={},objects={},binaries={})
    inputs=p["filter"]["parent"]["parent"]
    flags=read(EX/"ycsb/compiler.json")["compile"]
    core=root/"route-peer-c/bin"
    mixed=root/"route-peer-mixed/bin2"
    bench=root/"route-evaluation/bench1"
    stock=root/"route-baselines/rocksdb-8.1.1-6a436150"
    for e in capacity.ENGINES:
        tree,lib,extra=(root/"route-paper-worktree",work/"recovery-bin/librocksdb.a",
                        ["-DROUTE","-I",root/"route-restart-candidate/src/include"]) if e=="route" else (
                        stock/"src",stock/"build/librocksdb.a",[])
        host_engine=e if e=="route" else "upstream"
        require(sha(lib)==inputs["parent"]["libraries"][host_engine],"library")
        obj=out/(e+".o")
        parts=[obj]
        if e in ("route","upstream"):
            sp.run([*flags,"-std=c++17","-I",prior,"-I",core,"-I",EX/"point","-I",EX/"heads/confirm",
                   "-I",EX/"heads","-I",EX/"service","-I",EX/"wal",*extra,
                   "-I",tree,"-I",tree/"include","-c",host,"-o",obj],check=True)
            mt=work/"bloom-bin/once"/e/"memtable.cc.o"
            require(sha(mt)==p["filter"]["objects"]["once"][e],"Bloom implementation")
            parts.append(mt)
            if e=="route":
                for name in pos.reader.FILES[::2]:
                    unit=work/"reader-bin/both"/(name+".o")
                    require(sha(unit)==p["reader"]["objects"]["both"][unit.name],"file reader")
                    parts.append(unit)
        else:
            c=out/(e+".c")
            c.write_text(peer(e))
            meta["peers"][e]=sha(c)
            sp.run(["gcc","-std=gnu11","-O3","-DNDEBUG","-march=native","-fPIC","-I",
                   (core/"author").resolve(),"-I",EX/"point","-c",c,"-o",obj],check=True)
            require(sha(core/"disco.so")==p["binaries"]["stream"]["disco.so"],"author library")
            parts.append(core/"disco.so")
        meta["objects"][e]=sha(obj)
        clients=dict(get=[core/"common.o"],mix=[mixed/"common.o"],load=[bench/"loader.o"],
                     read=[bench/host_engine/(s+".o") for s in
                           ("db_bench","simulated_hybrid_file_system","db_bench_tool")])
        if e in ("route","upstream"):
            clients["exit"]=[EX/"admission/concurrent.cc"]
        for role,files in clients.items():
            name=e+"_"+role
            if role!="exit":
                require([sha(f) for f in files]==inputs["clients"][host_engine+"_"+role],"client objects")
            extra=[lib,"-ldl","-lgflags","-lrt"] if e in ("route","upstream") or role=="read" else []
            sp.run(["g++","-std=c++17","-O2","-pthread","-I",EX/"point",*files,*parts,
                    *extra,"-o",out/name],check=True)
            meta["binaries"][name]=sha(out/name)
        print(e,"linked",flush=True)
    for name in ("disco.so","oracle"):
        src=prior/"stream"/name
        require(sha(src)==p["binaries"]["stream"][name],"unchanged support")
        (out/name).symlink_to(src.resolve())
        meta["binaries"][name]=sha(src)
    lineage(meta,False)
    write(out/"build.json",meta)


def lineage(b,original=True):
    p=b["parent"]
    pos.lineage(p,original)
    require(b["sources"]==sources() and b["adapter"]!=p["adapter"] and
            b["peers"]=={n:digest(peer(n)) for n in ("remix","disco")},"buffer settings")
    ref=p["binaries"]["stream"]
    require(set(b["binaries"])==set(ref) and all((v==ref[k])==(k in ("disco.so","oracle"))
            for k,v in b["binaries"].items()),"program lineage")
    if original:
        require(p==read(pos.HERE/"checks.json")["build"],"stream controls")


def audit(proof,original=True):
    lineage(proof["build"],original)
    for (e,m),entry in zip(TESTS,proof["tests"],strict=True):
        opts=policy(m)
        width=int(opts["HEAD_SIZE"])
        state="off" if m=="plain16" else "on"
        require((entry["engine"],entry["mode"],entry["options"])==(e,m,opts),"reopen profile")
        for k,rc in (("put",85),("read",0)):
            code,log=entry[k]
            require(code==rc and f"mem=linked-{state} buckets={8192*width} size={width}\n" in log and
                    f"wb_mib={width} wal=1 sync=0\n" in log and "manual=0 hash=1\n" in log,"actual options")
            if k=="put":
                require("acked=131128 readback=131128 shared=0\n" in log,"read after update")
            else:
                require("recovered=131128\n" in log and "gate enabled=1 calls=0 groups=0\n" in log
                        and re.search(r"logfs mapped=0 opened=[1-9]\d*\n",log),"exit recovery")
    print("All four buffer configurations recovered 131,128 acknowledged Puts each.")


def validate(path):
    b=read(path/"build.json")
    lineage(b,False)
    require(all(sha(path/k)==v for k,v in b["binaries"].items()),"tested programs")
    proof=dict(build=b,tests=[])
    for e,m in TESTS:
        env=policy(m)
        entry=dict(engine=e,mode=m,options=env)
        for phase,rc in (("put",85),("read",0)):
            proc=sp.run([path/(e+"_exit"),phase,path/(e+"-"+m)],
                        env=os.environ|env,capture_output=True,text=True)
            entry[phase]=[proc.returncode,proc.stderr]
            require(proc.returncode==rc,proc.stderr[-500:])
        proof["tests"].append(entry)
    audit(proof,False)
    write(path/"checks.json",proof)


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action",choices=("build","validate","audit"))
    parser.add_argument("--root",type=Path,default=Path("build"))
    parser.add_argument("--work",type=Path,default=WORK)
    parser.add_argument("--bin",type=Path,default=WORK/"buffers-bin")
    a=parser.parse_args()
    if a.action=="build":
        build(a.root.resolve(),a.work.resolve(),a.bin.resolve())
    elif a.action=="validate":
        validate(a.bin.resolve())
    else:
        audit(read(HERE/"checks.json"))

"""Rebuild the same 8 MiB writer for ordinary, mapped and prefaulted WALs."""
import argparse
import json
import os
from pathlib import Path
import re
import subprocess as sp
import sys

HERE = Path(__file__).resolve().parent
EX = HERE.parent
sys.path[:0] = [str(EX/"reader"),str(EX/"combined"),str(EX)]
from build_reader import audit as check_reader, sources as reader_inputs
from build_combo import require, write, sha
from verify_combo import policy as previous

ORIGINS = {
    "route":"30383408c5bc87feb0d1e4bd1225aa35aaaa86bde5e85318089444c325eba8fe",
    "upstream":"79538be5d3c50f0367087eb138c0211f3e5716ce142f65b1415baab24c82ca63",
}
ARMS = ("route_file","route_map","route_ahead","upstream_ahead")


def policy(name):
    require(name in ("file","map","ahead"), "file policy")
    return previous("plus") | dict(LOG_MMAP=str(int(name!="file")),
                                   LOG_PREFAULT=str(int(name=="ahead")))


def sources():
    return reader_inputs() | {str(f.relative_to(EX)):sha(f)
            for f in (HERE/"log_pages.h", HERE/"build_pages.py")}


def inject(s, old, new):
    require(s.count(old)==1,"hook: "+old)
    return s.replace(old,new)


def hooks(s):
    s = inject(s,"    int munmap_status = munmap(base_, limit_ - base_);",
               "    log_pages::Unmapping(base_);\n    int munmap_status = munmap(base_, limit_ - base_);")
    return '#include "log_pages.h"\n'+inject(s,"  last_sync_ = base_;\n  return IOStatus::OK();",
        "  last_sync_ = base_;\n  log_pages::Mapped(filename_, base_, map_size_, page_size_);\n  return IOStatus::OK();")


def compile_all(root, work, out):
    prev = work/"reader-bin"
    combined = work/"combined-bin"
    out.mkdir(parents=True)
    parent = json.loads((prev/"checks.json").read_bytes())
    check_reader(parent,False)
    b = parent["build"]
    base = b["parent"]
    require(base["adapter"] == sha(combined/"adapter.cc"),"linked adapter")
    adapter = (combined/"adapter.cc").read_text()
    adapter = inject(adapter,"*flag != '0' || store->combine != heads || mib != (heads ? 8 : 4)",
            "!store->combine || !heads || mib != 8 || (log_pages::Active() && *flag != '1')")
    adapter = inject(adapter,"if (fs) fs->Report();","if (fs) { fs->Report(); log_pages::Report(); }")
    src = out/"adapter.cc"
    src.write_text('#include "log_pages.h"\n'+adapter)
    meta = dict(parent=b,sources=sources(),adapter=sha(src),env={},objects={},binaries={},
                clients={},compiler=sp.check_output(["g++","-dumpfullversion"],text=True).strip())
    flags = json.loads((EX/"ycsb/compiler.json").read_bytes())["compile"]
    stock = root/"route-baselines/rocksdb-8.1.1-6a436150"
    common = root/"route-peer-mixed/bin2/common.o"
    for engine in ORIGINS:
        dest = out/engine
        dest.mkdir()
        extra,objects = [],[]
        if engine=="route":
            tree,lib = root/"route-paper-worktree", work/"recovery-bin/librocksdb.a"
            extra = ["-DROUTE", "-I", prev/"suffix"]
            for unit,h in b["objects"]["suffix"].items():
                if unit=="route.o":
                    continue
                require(sha(prev/"suffix"/unit)==h,unit)
                objects.append(prev/"suffix"/unit)
            require(len(objects)==3,"suffix and reader")
        else:
            tree,lib = stock/"src",stock/"build/librocksdb.a"
        require(sha(lib)==base["parent"]["libraries"][engine],"engine library")
        io = tree/"env/io_posix.cc"
        require(sha(io)==ORIGINS[engine],"file implementation")
        source = dest/"io_posix.cc"
        source.write_text(hooks(io.read_text()))
        meta["env"][engine] = sha(source)
        meta["objects"][engine] = {}
        for f in (src,source):
            obj = dest/(f.stem+".o")
            sp.run([*flags,"-std=c++17","-I",HERE,"-I",EX/"point","-I",EX/"heads/confirm",
                    "-I",EX/"heads","-I",EX/"service","-I",EX/"wal",*extra,"-I",tree,
                    "-I",tree/"include","-c",f,"-o",obj],check=True)
            objects.append(obj)
            meta["objects"][engine][obj.name] = sha(obj)
        for role,f in (("mix",common),("get",root/"route-peer-c/bin/common.o"),
                       ("exit",EX/"admission/concurrent.cc")):
            name = engine+"_"+role
            if role in ("mix","get"):
                require([sha(f)]==base["clients"][name],"same client")
            meta["clients"][name] = sha(f)
            sp.run(["g++","-std=c++17","-O2","-pthread","-I",EX/"point",f,
                    *objects,lib,"-ldl","-lgflags","-lrt","-o",out/name],check=True)
            meta["binaries"][name] = sha(out/name)
    for name,h in base["binaries"].items():
        if name.startswith(("route_","upstream_")):
            continue
        require(sha(combined/name)==h,"peer "+name)
        (out/name).symlink_to(combined/name)
        meta["binaries"][name] = h
    write(out/"build.json",meta)


def audit(data, original=True):
    b = data["build"]
    require(b["sources"]==sources() and b["compiler"]==b["parent"]["compiler"],"source")
    if original:
        require(b["parent"]==json.loads((EX/"reader/checks.json").read_bytes())["build"],"reader")
    for engine in ORIGINS:
        require([b["clients"][engine+"_mix"]]==b["parent"]["parent"]["clients"][engine+"_mix"]
            and [b["clients"][engine+"_get"]]==b["parent"]["parent"]["clients"][engine+"_get"]
            and b["clients"][engine+"_exit"]==sha(EX/"admission/concurrent.cc"),"client")
    require(set(data["cases"])==set(ARMS),"engine cases")
    for arm in ARMS:
        engine,kind = arm.split("_")
        case = data["cases"][arm]
        cfg = policy(kind)
        require(case["env"]==cfg,"exit policy")
        ret,log = case["put"]
        s = re.search(r"acked=131128 readback=131128 shared=(\d+)\n",log)
        require(ret==85 and s and (int(s[1])>0)==(kind!="file") and "manual=0 hash=1" in log,
                "process-exit confirmation "+arm)
        ret,log = case["read"]
        require(ret==0 and "recovered=131128" in log and
                "prefault active="+cfg["LOG_PREFAULT"] in log and
                "logfs mapped="+cfg["LOG_MMAP"] in log,"recovery "+arm)
    print("Four automatic WAL profiles, 131128 acknowledged and recovered Puts per profile.")


def validate(out):
    b = json.loads((out/"build.json").read_bytes())
    require(all(sha(out/n)==h for n,h in b["binaries"].items()),"bin")
    tests = dict(build=b,cases={})
    for arm in ARMS:
        engine,kind = arm.split("_")
        cfg = policy(kind)
        record = dict(env=cfg)
        for phase in ("put","read"):
            p = sp.run([out/(engine+"_exit"),phase,out/("check-"+arm)],env=os.environ|cfg,
                       text=True,capture_output=True)
            record[phase] = [p.returncode,p.stderr]
            if p.returncode!=(85 if phase=="put" else 0):
                print(p.stderr[-1100:])
                raise ValueError(arm+" "+phase)
        tests["cases"][arm] = record
    write(out/"checks.json",tests)
    audit(tests,False)


if __name__=="__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("action",choices=("build","validate","audit"))
    p.add_argument("--root",type=Path,default=Path("build"))
    p.add_argument("--work",type=Path,default=Path("build/route-triptych"))
    p.add_argument("--out",type=Path,default=Path("build/route-triptych/pages-bin"))
    a = p.parse_args()
    if a.action=="build":
        compile_all(a.root.resolve(),a.work.resolve(),a.out.resolve())
    elif a.action=="validate":
        validate(a.out.resolve())
    else:
        audit(json.loads((HERE/"checks.json").read_bytes()))

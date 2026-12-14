"""Relink unchanged benchmark clients for the same-file and request-mix tests."""
import argparse
import json
import os
from pathlib import Path
import re
import shutil
import subprocess as sp
import sys

HERE = Path(__file__).resolve().parent
EX = HERE.parent
sys.path[:0] = [str(EX), str(EX/"combined")]
from build_combo import require, sha, write
from verify_combo import policy, audit as check_parent

PATCHES = [EX/"research/suffix/suffix.patch", HERE/"anchors.patch", HERE/"borrow.patch"]
FILES = ["read_source_projection.cc", "read_source_projection.h",
         "read_head_directory.cc", "read_head_directory.h", "read_table.cc"]
# All combinations with the new suffix rule use the unmodified client adapter
# except plain, which suppresses only the optional memtable Bloom filter.
VARIANTS = {"base":(), "suffix":(0,), "packed":(0,1), "mapped":(0,2),
            "both":(0,1,2), "plain":(0,1,2)}
CHECKS = ("put", "read")


def sources():
    return {str(k.relative_to(EX)):sha(k) for k in [
        *PATCHES, HERE/"build_reader.py", EX/"admission/concurrent.cc",
        EX/"combined/build_combo.py", EX/"combined/verify_combo.py",
        EX/"ycsb/compiler.json"]}


def compile_variants(root, work, out):
    out.mkdir(parents=True)
    common = work/"combined-bin"
    previous = json.loads((common/"checks.json").read_bytes())
    check_parent(previous, False)
    base = previous["build"]
    lib = work/"recovery-bin/librocksdb.a"
    tree = root/"route-paper-worktree"
    flags = json.loads((EX/"ycsb/compiler.json").read_bytes())["compile"]
    store = Path("table/epoch_slab")
    origins = json.loads((EX/"engine/source.json").read_bytes())["build_input_sha256"]
    require(all(origins[str(store/n)] == sha(tree/store/n) for n in FILES), "reader origin")
    require(sha(lib)==base["parent"]["libraries"]["route"] and
            sha(common/"route.o")==base["objects"]["route"] and
            sha(common/"adapter.cc")==base["adapter"] and
            all(sha(common/f)==digest for f,digest in base["binaries"].items()),"parent")
    meta = dict(parent=base, driver=sources(), patches={}, binaries={}, objects={},
                compiler=sp.check_output(["g++","-dumpfullversion"],text=True).strip(),
                library=sha(lib), inputs={n:sha(tree/store/n) for n in FILES})
    peers = root/"route-peer-c/bin"
    bench = root/"route-evaluation/bench1"
    clients = dict(get=[peers/"common.o"], mix=[root/"route-peer-mixed/bin2/common.o"],
                   load=[bench/"loader.o"], read=[bench/"route"/(f+".o") for f in
                   ("db_bench","simulated_hybrid_file_system","db_bench_tool")],
                   exit=[EX/"admission/concurrent.cc"])
    for role,files in clients.items():
        if role!="exit":
            require([sha(f) for f in files]==base["clients"]["route_"+role], role)
    # All tested code is rebuilt from the registered input files. Keep the
    # parent reader as one policy and relink each client with the same flags.
    for name, indices in VARIANTS.items():
        dest = out/name
        (dest/store).mkdir(parents=True)
        meta["binaries"][name] = dict(base["binaries"])
        meta["objects"][name] = {}
        for f in FILES:
            shutil.copyfile(tree/store/f,dest/store/f)
        for i in indices:
            sp.run(["patch","--batch","--fuzz=0","-p1","-i",PATCHES[i]],cwd=dest,check=True)
        meta["patches"][name] = {f:sha(dest/store/f) for f in FILES}
        for f in base["binaries"]:
            if name=="base" or not f.startswith("route_"):
                (dest/f).symlink_to(common/f)
        if name=="base":
            continue
        obj = common/"route.o"
        objects = []
        if name=="plain":
            src = (common/"adapter.cc").read_text()
            require(src.count(".02")==2, "memtable filter declaration")
            src = src.replace(".02","0.")
            unit = dest/"adapter.cc"
            unit.write_text(src)
            obj = dest/"route.o"
            sp.run([*flags,"-std=c++17","-I",peers,"-I",EX/"point","-I",EX/"heads/confirm",
                    "-I",EX/"heads","-I",EX/"service","-I",EX/"wal","-DROUTE",
                    "-I",dest,"-I",tree,"-I",tree/"include","-c",unit,"-o",obj],check=True)
            meta["adapter"] = sha(unit)
        meta["objects"][name]["route.o"] = sha(obj)
        # Recompile the reader with the matching class declarations in all
        # four cells, so the two factors do not switch compiler versions.
        for fn in (FILES[0], FILES[2], FILES[4]):
            o = dest/(fn+".o")
            sp.run([*flags,"-std=c++17","-I",dest,"-I",tree,"-I",tree/"include",
                    f"-fmacro-prefix-map={dest}/={tree}/","-c",dest/store/fn,"-o",o],check=True)
            objects.append(o)
            meta["objects"][name][o.name] = sha(o)
        for role,files in clients.items():
            f = "route_"+role
            sp.run(["g++","-std=c++17","-O2","-pthread","-I",EX/"point",*files,obj,*objects,
                    lib,"-ldl","-lgflags","-lrt","-o",dest/f],check=True)
            meta["binaries"][name][f] = sha(dest/f)
        print(name,"linked",flush=True)
    write(out/"build.json", meta)


def verify(meta, original=True):
    base = meta["parent"]
    if original:
        archive = json.loads((EX/"combined/checks.json").read_bytes())
        require(base==archive["build"],"prior suite")
        check_parent(archive)
    require(meta["driver"]==sources() and meta["library"]==base["parent"]["libraries"]["route"]
            and set(meta["binaries"])==set(VARIANTS) and
            meta["binaries"]["base"]==base["binaries"],"inputs")
    baseline = meta["inputs"]
    for arm, indices in VARIANTS.items():
        binaries = meta["binaries"][arm]
        expected = {n for i in indices for n in [FILES[:2],FILES[2:4],FILES[4:]][i]}
        changed = {n for n in FILES if baseline[n]!=meta["patches"][arm][n]}
        require(expected==changed and binaries.keys()==base["binaries"].keys(),arm)
        for name,value in binaries.items():
            if not name.startswith("route_"):
                require(value==base["binaries"][name],"peer")
        if arm!="base":
            require((meta["objects"][arm]["route.o"]==base["objects"]["route"]) ==
                    (arm!="plain"),"adapter")
    for left,right in (("suffix","packed"),("mapped","both")):
        a,b = (meta["patches"][k] for k in (left,right))
        require(all(a[f]==b[f] for f in (FILES[0],FILES[1],FILES[-1])),"frame factor")
    for left,right in (("packed","both"),("suffix","mapped")):
        a,b = (meta["patches"][k] for k in (left,right))
        require(all(a[f]==b[f] for f in FILES[:-1]),"map factor")
    require(meta["patches"]["both"]==meta["patches"]["plain"],"filter factor")


def audit(checks, original=True):
    verify(checks["build"],original)
    require(set(checks["cases"])==set(VARIANTS),"policies")
    for t in checks["cases"].values():
        for phase in CHECKS:
            status, log = t[phase]
            require(status==(85 if phase=="put" else 0) and
                    "mem=split buckets=65536 size=8\n" in log and
                    "manual=0 hash=1\n" in log,"exit test")
            if phase=="put":
                require("acked=131128 readback=131128 shared=0\n" in log,"ack")
            else:
                require("recovered=131128\n" in log and
                        "gate enabled=1 calls=0 groups=0\n" in log and
                        re.search(r"logfs mapped=0 opened=[1-9]\d*\n",log),"WAL recovery")
    print(len(VARIANTS), "exit/reopen histories, 131128 acknowledged updates each.")


def validate(out):
    meta = json.loads((out/"build.json").read_bytes())
    verify(meta,False)
    cases = {}
    for arm in VARIANTS:
        cases[arm] = {}
        for phase in CHECKS:
            p = sp.run([out/arm/"route_exit",phase,out/("recovery-"+arm)],
                       env=os.environ | policy("plus"),capture_output=True,text=True)
            cases[arm][phase] = [p.returncode,p.stderr]
    summary = dict(build=meta,cases=cases)
    audit(summary,False)
    write(out/"checks.json",summary)


if __name__=="__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("action",choices=("build","validate","audit"))
    p.add_argument("--root",type=Path,default=Path("build"))
    p.add_argument("--work",type=Path,default=Path("build/route-triptych"))
    p.add_argument("--out",type=Path,default=Path("build/route-triptych/reader-bin"))
    a = p.parse_args()
    if a.action=="build":
        compile_variants(a.root.resolve(),a.work.resolve(),a.out.resolve())
    elif a.action=="validate":
        validate(a.out.resolve())
    else:
        audit(json.loads((HERE/"checks.json").read_bytes()))


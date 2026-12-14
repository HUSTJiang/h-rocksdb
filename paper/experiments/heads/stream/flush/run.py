"""Measure the temporary iterator arrays and elapsed time of a blocking flush."""
import argparse
import csv
from datetime import datetime, timezone
import fcntl
import io
import json
from pathlib import Path
import subprocess as sp
import sys
import tempfile

HERE = Path(__file__).resolve().parent
sys.path.insert(0,str(HERE.parent))
import measure as replay
from measure import EX, W, ARMS, CONFIRM, sha, require

ENGINES = ("route","upstream")
SEEDS = (601013,601031,601061,601091,601117,601147)


def sources():
    return replay.sources() | {str(p.relative_to(EX)):sha(p) for p in
                               (HERE/"flush.cc", HERE/"run.py")}


def code():
    files = {"inputs.inc": replay.links.inputs()}
    for arm in ARMS:
        src = replay.variant(arm)
        reserve = "      rows_.reserve("
        require(src.count(reserve)==1, "expansion")
        i = src.index("\n",src.index(reserve))
        src = src[:i]+"\n      accounting::dense(rows_.capacity() * sizeof(rows_[0]));"+src[i:]
        line = reserve if arm=="linked" else "      count_ = rep.count_.load("
        head = "heads" if arm=="linked" else "heads_"
        require(src.count(line)==1,"construction")
        idx = src.index(line)
        src = (src[:idx]+f"      accounting::index({head}.capacity() * sizeof(Head));\n"+src[idx:])
        files[arm+".cc"] = src
    return files


def build(a):
    d, root = a.work.resolve(), a.root.resolve()
    d.mkdir(parents=True)
    files = code()
    for name,src in files.items():
        (d/name).write_text(src)
    flags = json.loads((EX/"ycsb/compiler.json").read_bytes())["compile"]
    stock = root/"route-baselines/rocksdb-8.1.1-6a436150"
    lib = dict(route=a.repair.resolve()/"librocksdb.a",upstream=stock/"build/librocksdb.a")
    client = root/"route-peer-c/bin"
    obj = client/"core_workload.o"
    cc = sp.check_output(["c++","-dumpfullversion"],text=True).strip()
    plan = dict(sources=sources(), generated={k:sha(d/k) for k in files},
                seeds=SEEDS, libraries={k:sha(p) for k,p in lib.items()},
                client=sha(obj), compiler=cc, binaries={})
    for engine in ENGINES:
        tree,extra = (root/"route-paper-worktree",
                      ["-DROUTE","-I",root/"route-restart-candidate/src/include"]) if engine=="route" else (
                         stock/"src",[])
        sp.run([*flags,"-std=c++17","-pthread","-iquote",d,"-I",client,"-I",CONFIRM,
                *extra,"-I",tree,"-I",tree/"include",HERE/"flush.cc",obj,lib[engine],
                "-ldl","-lgflags","-lrt","-o",d/engine],check=True)
        plan["binaries"][engine] = sha(d/engine)
    plan["created"] = datetime.now(timezone.utc).isoformat()
    (d/"plan.json").write_text(json.dumps(plan,indent=2)+"\n")


def schedule(seeds=SEEDS):
    for i,seed in enumerate(seeds):
        for j in range(2):
            # Reverse engine order on alternate seeds and alternate
            # traversal direction within each matched triplet.
            yield ENGINES[(i+j)%2], i, seed


def result(root, engine, seed):
    return root/f"{engine}-{seed}.csv"


def measure(a):
    d = a.work.resolve()
    p = json.loads((d/"plan.json").read_bytes())
    require(p["sources"]==sources() and p["seeds"]==list(SEEDS)
            and all(sha(d/k)==v for k,v in (p["binaries"] | p["generated"]).items()), "inputs")
    for engine,i,seed in schedule(SEEDS if a.action=="measure" else (701023,)):
        dest = result(d,engine,seed)
        if dest.is_file():
            require(len(list(csv.DictReader(dest.open())))==6,"truncated prior run")
            continue
        with a.lock.open("a") as f, tempfile.TemporaryDirectory(dir=d) as db:
            fcntl.flock(f,fcntl.LOCK_EX)
            out = sp.run(["taskset","-c","0-7",d/engine,W,str(seed),str(i),db],
                         text=True,stdout=sp.PIPE,check=True).stdout
            require(len(list(csv.DictReader(io.StringIO(out))))==6,"trial")
            dest.write_text(out)
            print(engine,seed,flush=True)


if __name__=="__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("action",choices=("build","pilot","measure"))
    p.add_argument("--root",type=Path,default=Path("build"))
    p.add_argument("--repair",type=Path,default=Path("build/route-triptych/recovery-bin"))
    p.add_argument("--work",type=Path,default=Path("build/route-triptych/flush-array"))
    p.add_argument("--lock",type=Path,default=Path("build/route-measure-dec12.lock"))
    a=p.parse_args()
    if a.action=="build":
        build(a)
    else:
        measure(a)

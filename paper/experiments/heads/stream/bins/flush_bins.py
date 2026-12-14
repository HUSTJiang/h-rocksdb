"""Compare the two bucket optimizations under a real blocking Flush, then reopen."""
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
FLUSH=HERE.parent/"flush"
sys.path.insert(0,str(FLUSH))
import compare_bins as replay
from compare_bins import EX, W, ARMS, CONFIRM, sha, require
import report_flush as report
from run import result, schedule

ENGINES = ("route","upstream")
SEEDS = (962011,962053,962081,962113,962141,962167)
PILOT = 962003


def sources():
    return replay.sources() | {str(p.relative_to(EX)):sha(p) for p in
                               (FLUSH/"flush.cc",FLUSH/"run.py",FLUSH/"report_flush.py",HERE/"flush_bins.py")}


def code():
    # Reuse the driver and checks from the earlier three-cursor comparison.
    # All arms stream version chains here, so no revision array may appear.
    driver=(FLUSH/"flush.cc").read_text()
    for old,new in zip(("ahead","cursor","linked"),reversed(ARMS),strict=True):
        require(driver.count(old)==2 and driver.count(old.title())==1,"arm binding")
        driver=driver.replace(old,new).replace(old.title(),new.title())
    driver=driver.replace("(arm ? 0 : total*8)","0").replace("(arm ? 0 : 1)","0")
    require("extra == 0" in driver and "expanded == 0" in driver,"forward path")
    files = {"inputs.inc": replay.previous.links.inputs(),"flush.cc":driver}
    for arm in ARMS:
        src = replay.variant(arm)
        reserve = "      rows_.reserve("
        require(src.count(reserve)==1, "expansion")
        i = src.index("\n",src.index(reserve))
        src = src[:i]+"\n      accounting::dense(rows_.capacity() * sizeof(rows_[0]));"+src[i:]
        line = "      count_ = rep.count_.load("
        head = "heads_"
        require(src.count(line)==1,"construction")
        idx = src.index(line)
        src = (src[:idx]+f"      accounting::index({head}.capacity() * sizeof(Head));\n"+src[idx:])
        files[arm+".cc"] = src
    exemplar=report.b.code()
    require(exemplar["ahead.cc"]==files["ahead.cc"],"frozen iterator baseline")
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
                *extra,"-I",tree,"-I",tree/"include",d/"flush.cc",obj,lib[engine],
                "-ldl","-lgflags","-lrt","-o",d/engine],check=True)
        plan["binaries"][engine] = sha(d/engine)
    plan["created"] = datetime.now(timezone.utc).isoformat()
    (d/"plan.json").write_text(json.dumps(plan,indent=2)+"\n")


def measure(a):
    d = a.work.resolve()
    p = json.loads((d/"plan.json").read_bytes())
    require(p["sources"]==sources() and p["seeds"]==list(SEEDS)
            and all(sha(d/k)==v for k,v in (p["binaries"] | p["generated"]).items()), "inputs")
    with a.lock.open("a") as f:
        fcntl.flock(f,fcntl.LOCK_EX)
        for engine,i,seed in schedule(SEEDS if a.action=="measure" else (PILOT,)):
            dest = result(d,engine,seed)
            if dest.is_file():
                require(len(list(csv.DictReader(dest.open())))==6,"truncated prior run")
                continue
            with tempfile.TemporaryDirectory(dir=d) as db:
                out = sp.run(["taskset","-c","0-7",d/engine,W,str(seed),str(i),db],
                             text=True,stdout=sp.PIPE,check=True).stdout
                require(len(list(csv.DictReader(io.StringIO(out))))==6,"trial")
                dest.write_text(out)
                print(engine,seed,flush=True)


def summarize(a):
    directory=HERE/"flush"
    path=directory/"evidence.json"
    module=sys.modules[__name__]
    data=report.load(a.work,module,PILOT) if a.action=="archive" else json.loads(path.read_bytes())
    rows,pairs=report.audit(data,a.rebuilt,module,PILOT,HERE/"evidence.json")
    if not a.rebuilt:
        parent=json.loads((FLUSH/"evidence.json").read_bytes())["plan"]
        require(not set(parent["seeds"]).intersection(SEEDS),"fresh flush streams")
        require(parent["generated"]["ahead.cc"]==data["plan"]["generated"]["ahead.cc"],
                "parent cursor")
    report.report(rows,pairs,module)
    if a.action=="archive":
        directory.mkdir(exist_ok=True)
        path.write_text(json.dumps(data,indent=2)+"\n")
    for label,records in (("flushes",rows),("pairs",pairs)):
        file=directory/(label+".csv")
        table=report.table(records)
        if a.action=="archive":
            file.write_text(table)
        require(file.read_text()==table,"measured flushes")


if __name__=="__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("action",nargs="?",default="check",choices=("build","pilot","measure","archive","check"))
    p.add_argument("--rebuilt",action="store_true")
    p.add_argument("--root",type=Path,default=Path("build"))
    p.add_argument("--repair",type=Path,default=Path("build/route-triptych/recovery-bin"))
    p.add_argument("--work",type=Path,default=Path("build/route-triptych/flush-bins"))
    p.add_argument("--lock",type=Path,default=Path("build/route-measure-dec12.lock"))
    a=p.parse_args()
    if a.action=="build":
        build(a)
    elif a.action in ("pilot","measure"):
        measure(a)
    else:
        summarize(a)

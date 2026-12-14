"""Ablate bucket prefetch and in-place cycle placement on matched frozen tables."""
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

HERE=Path(__file__).resolve().parent
sys.path.insert(0,str(HERE.parent))
import measure as previous
import report_stream as report
from measure import EX, CONFIRM, W, TAGS, sha, require, OUTPUT

ARMS=("ahead","gather","bins")
SEEDS=(951031,951071,951109,951139,951163,951193)


def sources():
    return previous.sources()|{str(p.relative_to(EX)):sha(p) for p in
        (HERE/"compare_bins.py",HERE/"gather.patch",HERE/"bins.patch",HERE.parent/"report_stream.py")}


def material(name):
    require(name in ARMS,"sort configuration")
    src=previous.material("ahead")
    for edit in ARMS[1:ARMS.index(name)+1]:
        with tempfile.TemporaryDirectory() as location:
            p=Path(location)/"versioned_hash_memtable.cc"
            p.write_text(src)
            src=sp.check_output(["patch","--batch","--fuzz=0","--silent","-o","-",
                                p,HERE/(edit+".patch")],text=True)
    return src


def variant(name):
    return (material(name).replace("namespace versioned_hash","namespace "+name)
            .replace("versioned_hash::",name+"::")
            .replace("NewVersionedHashMemTableFactory","New"+name.title()+"HashMemTableFactory"))


def generated():
    orig=previous.generated()
    trial=orig["trial.cc"]
    for old,new in zip(reversed(previous.ARMS),reversed(ARMS),strict=True):
        require(trial.count(old)==4,"includes, tests, labels and factory")
        trial=trial.replace(old,new)
    files={k+".cc":variant(k) for k in ARMS}
    require(files["ahead.cc"]==orig["ahead.cc"],"same cursor")
    return files|{"inputs.inc":orig["inputs.inc"],"trial.cc":trial}



def build(a):
    d=a.work.resolve()
    d.mkdir(parents=True)
    code=generated()
    for name,text in code.items():
        (d/name).write_text(text)
    driver=a.core/"core_workload.o"
    flags=json.loads((EX/"ycsb/compiler.json").read_text())["compile"]
    sp.run([*flags,"-std=c++17","-pthread","-iquote",HERE.parent,"-I",CONFIRM,"-I",a.core,
            "-I",a.src,"-I",a.src/"include",d/"trial.cc",driver,a.library,
            "-ldl","-lgflags","-lrt","-o",d/"trial"],check=True)
    meta=dict(sources=sources(),library=sha(a.library),client=sha(driver),
              compiler=sp.check_output(["g++","-dumpfullversion"],text=True).strip(),
              generated={f:sha(d/f) for f in code},binary=sha(d/"trial"),seeds=SEEDS,
              created=datetime.now(timezone.utc).isoformat())
    (d/"plan.json").write_text(json.dumps(meta,indent=2)+"\n")


def execute(a):
    d=a.work
    plan=json.loads((d/"plan.json").read_bytes())
    require(plan["sources"]==sources() and sha(d/"trial")==plan["binary"] and
            all(sha(d/k)==v for k,v in plan["generated"].items()),"registration")
    with a.lock.open("a") as f:
        fcntl.flock(f,fcntl.LOCK_EX)
        r=sp.run(["taskset","-c","0-4",d/"trial",W,"0","0"],capture_output=True,text=True)
        print(r.stderr,end="",flush=True)
        require(r.returncode==0 and r.stderr==OUTPUT and not r.stdout,"differential suite")
        proof=d/"correctness.txt"
        if proof.exists():
            require(proof.read_text()==r.stderr,"same oracle")
        else:
            proof.write_text(r.stderr)
        if a.action=="test":
            return
        for i,s in enumerate(SEEDS):
            dest=d/f"{s}.csv"
            if dest.exists():
                require(len(list(csv.DictReader(dest.open())))==27,"incomplete seed")
                continue
            cmd=["taskset","-c","2",d/"trial",W,str(s),str(i)]
            out=sp.run(cmd,check=True,capture_output=True,text=True)
            require(not out.stderr and len(list(csv.DictReader(io.StringIO(out.stdout))))==27,
                    "matrix")
            dest.write_text(out.stdout)
            print(s,flush=True)

def summarize(a):
    path=HERE/"evidence.json"
    module=sys.modules[__name__]
    data=report.gather(a.work,module) if a.action=="archive" else json.loads(path.read_bytes())
    rows,pairs=report.verify(data,a.rebuilt,module,HERE.parent/"evidence.json")
    for r in pairs:
        require(r["arena"]==1,"same arena footprint")
    report.describe(rows,pairs,module)
    if a.action=="archive":
        path.write_text(json.dumps(data,indent=2)+"\n")
    for name,group in (("seeds",rows),("pairs",pairs)):
        target=HERE/(name+".csv")
        text=report.table(group)
        if a.action=="archive":
            target.write_text(text)
        require(target.read_text()==text,"measurements")


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("action",nargs="?",default="check",choices=("build","test","measure","archive","check"))
    p.add_argument("--work",type=Path,default=Path("build/route-triptych/bins"))
    p.add_argument("--src",type=Path,default=Path("build/route-paper-worktree"))
    p.add_argument("--library",type=Path,default=Path("build/route-restart-candidate/librocksdb.a"))
    p.add_argument("--core",type=Path,default=Path("build/route-peer-c/bin"))
    p.add_argument("--lock",type=Path,default=Path("build/route-measure-dec12.lock"))
    p.add_argument("--rebuilt",action="store_true")
    a=p.parse_args()
    if a.action=="build":
        build(a)
    elif a.action in ("measure","test"):
        execute(a)
    else:
        summarize(a)

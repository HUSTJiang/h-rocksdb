"""Build the immutable iteration variants against the version-chain replay."""
import argparse
import csv
from datetime import datetime, timezone
import fcntl
import io
import json
from pathlib import Path
import subprocess as sp
import sys

HERE=Path(__file__).resolve().parent
sys.path.insert(0,str(HERE.parent/"links"))
import build as links
from build import EX, CONFIRM, W, TAGS, sha, require

ARMS=("linked","cursor","ahead")
SEEDS=(491039,491093,491117,491161,491219,491261)
OUTPUT=("rows=163840 seeks=327680\ncollisions=6448 snapshots=6208\n"
        "published=65536 snapshots=262144\nswitches=262 retained=259\n")*3


def sources():
    return links.sources()|{str(p.relative_to(EX)):sha(p) for p in
        (HERE/"measure.py",HERE/"motion.inc",HERE/"cursor.patch",HERE/"ahead.patch")}


def material(name):
    require(name in ARMS,"arm")
    src=sp.check_output(["patch","--batch","--fuzz=0","--silent","-o","-",
                         links.SOURCE,links.HERE/"linked.patch"],text=True)
    for edit in ARMS[1:ARMS.index(name)+1]:
        # Apply the next overlay without changing the measured tree.
        import tempfile
        with tempfile.TemporaryDirectory() as temp:
            old=Path(temp)/"old.cc"
            old.write_text(src)
            src=sp.check_output(["patch","--batch","--fuzz=0","--silent","-o","-",
                                 old,HERE/(edit+".patch")],text=True)
    return src


def variant(name):
    return (material(name).replace("namespace versioned_hash","namespace "+name)
            .replace("versioned_hash::",name+"::")
            .replace("NewVersionedHashMemTableFactory","New"+name.title()+"HashMemTableFactory"))


def generated():
    s=(links.HERE/"compare.cc").read_text()
    replace=[
        ('#include "base.cc"\n#include "tagged.cc"\n#include "linked.cc"',
         '#include "linked.cc"\n#include "cursor.cc"\n#include "ahead.cc"'),
        ('{"split","tagged","linked"}','{"linked","cursor","ahead"}'),
        ("for (const auto& row : oracle) expect(target.Contains(row.data()));",
         "target.MarkReadOnly();\n  for (const auto& row : oracle) expect(target.Contains(row.data()));"),
        ("template<class Rep>\nvoid verify_rep", '#include "motion.inc"\n\ntemplate<class Rep>\nvoid verify_rep'),
        ("concurrent_test<Rep>(cmp);", "concurrent_test<Rep>(cmp);\n  movement<Rep>(cmp);")]
    for old,new in replace:
        require(s.count(old)==1,"replay source")
        s=s.replace(old,new)
    for old,new in (("linked","ahead"),("tagged","cursor"),("versioned_hash","linked")):
        require(s.count("rk::"+old+"::Rep")==2,"variant names")
        s=s.replace("rk::"+old+"::Rep","rk::"+new+"::Rep")
    return {"inputs.inc":links.inputs(),"trial.cc":s}|{n+".cc":variant(n) for n in ARMS}


def build(a):
    d=a.work.resolve()
    d.mkdir(parents=True)
    code=generated()
    for name,text in code.items():
        (d/name).write_text(text)
    driver=a.core/"core_workload.o"
    flags=json.loads((EX/"ycsb/compiler.json").read_text())["compile"]
    sp.run([*flags,"-std=c++17","-pthread","-iquote",HERE,"-I",CONFIRM,"-I",a.core,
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


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("action",choices=("build","test","measure"))
    p.add_argument("--work",type=Path,default=Path("build/route-triptych/walk"))
    p.add_argument("--src",type=Path,default=Path("build/route-paper-worktree"))
    p.add_argument("--library",type=Path,default=Path("build/route-restart-candidate/librocksdb.a"))
    p.add_argument("--core",type=Path,default=Path("build/route-peer-c/bin"))
    p.add_argument("--lock",type=Path,default=Path("build/route-measure-dec12.lock"))
    a=p.parse_args()
    if a.action=="build":
        build(a)
    else:
        execute(a)

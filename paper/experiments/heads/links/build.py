"""Build an isolated comparison against the frozen version-chain implementation."""
import argparse
import csv
from datetime import datetime, timezone
import fcntl
import hashlib
import io
import json
from pathlib import Path
import subprocess as sp

HERE = Path(__file__).resolve().parent
EX = HERE.parents[1]
CONFIRM = HERE.parent/"confirm"
W = EX/"ycsb/compact/workloadb.spec"
INPUT = HERE.parent/"order/replay.cc"
SOURCE = CONFIRM/"versioned_hash_memtable.cc"
SEEDS = (411103,411127,411161,411209,411251,411287)
ARMS = ("split", "tagged", "linked")
TAGS = ("distinct", "updates", "prefix")
OUTPUT = ("rows=163840 seeks=327680\ncollisions=6448 snapshots=6208\n"
          "published=65536 snapshots=262144\n")*3


def require(test, msg):
    if not test:
        raise ValueError(msg)


def sha(file):
    with file.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def sources():
    return {str(p.relative_to(EX)): sha(p) for p in
            (W, SOURCE, CONFIRM/"rocksdb/versioned_hash_memtable.h", INPUT, HERE/"build.py",
             HERE/"linked.patch", HERE/"tagged.patch", HERE/"compare.cc", EX/"ycsb/compiler.json")}


def variant(name):
    # Use distinct symbols so the three implementations can share one process.
    require(name in ARMS, "arm")
    if name == "split":
        return SOURCE.read_text()
    text = sp.check_output(["patch", "--batch", "--fuzz=0", "--silent", "-o", "-",
                            SOURCE, HERE/(name+".patch")], text=True)
    return (text.replace("namespace versioned_hash", "namespace "+name)
            .replace("versioned_hash::", name+"::")
            .replace("NewVersionedHashMemTableFactory", "New"+name.title()+"HashMemTableFactory"))


def inputs():
    original = INPUT.read_text().split("int main(", 1)[0]
    return (original.replace('#include "version_heads.h"\n', '')
            .replace('#include "partition_heads.h"\n', '')
            .replace("void boundaries(", "template<class Rep>\nvoid boundaries(")
            .replace("rk::partition_heads::Rep target", "Rep target"))


def build(a):
    d = a.work
    d.mkdir(parents=True)
    (d/"inputs.inc").write_text(inputs())
    for name in ARMS:
        (d/("base.cc" if name=="split" else name+".cc")).write_text(variant(name))
    driver = a.core/"core_workload.o"
    flags = json.loads((EX/"ycsb/compiler.json").read_text())["compile"]
    cmd = [*flags, "-std=c++17", "-pthread", "-I", d, "-I", CONFIRM,
           "-I", a.core, "-I", a.src, "-I", a.src/"include",
           HERE/"compare.cc", driver, a.library, "-ldl", "-lgflags", "-lrt", "-o", d/"compare"]
    sp.run(cmd, check=True)
    meta = dict(sources=sources(), library=sha(a.library), client=sha(driver),
                compiler=sp.check_output(["g++","-dumpfullversion"], text=True).strip(),
                generated={f:sha(d/f) for f in ("inputs.inc","base.cc","tagged.cc","linked.cc")},
                binary=sha(d/"compare"),seeds=SEEDS,
                created=datetime.now(timezone.utc).isoformat())
    (d/"plan.json").write_text(json.dumps(meta, indent=2)+"\n")


def execute(a):
    d=a.work
    plan=json.loads((d/"plan.json").read_bytes())
    require(plan["sources"]==sources() and sha(d/"compare")==plan["binary"] and
            all(sha(d/k)==v for k,v in plan["generated"].items()),"registration")
    with a.lock.open("a") as f:
        fcntl.flock(f, fcntl.LOCK_EX)
        command=["taskset", "-c", "0-4", d/"compare", W, "0", "0"]
        outcome = sp.run(command, check=True, capture_output=True, text=True)
        print(outcome.stderr,end="",flush=True)
        require(outcome.stderr==OUTPUT and not outcome.stdout, "differential suite")
        proof = d/"correctness.txt"
        if proof.exists():
            require(proof.read_text()==outcome.stderr,"same oracle")
        else:
            proof.write_text(outcome.stderr)
        if a.action=="test":
            return
        for i,s in enumerate(SEEDS):
            dest=d/f"{s}.csv"
            if dest.exists():
                require(len(list(csv.DictReader(dest.open())))==27,"incomplete seed")
                continue
            command=["taskset", "-c","2", d/"compare", W, str(s), str(i)]
            out=sp.run(command,check=True,capture_output=True,text=True)
            require(not out.stderr and len(list(csv.DictReader(io.StringIO(out.stdout))))==27,
                    "matrix")
            dest.write_text(out.stdout)
            print(s,flush=True)


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("action",choices=("build","test","measure"))
    p.add_argument("--work",type=Path,default=Path("build/route-triptych/chain-bin"))
    p.add_argument("--src",type=Path,default=Path("build/route-paper-worktree"))
    p.add_argument("--library",type=Path,default=Path("build/route-restart-candidate/librocksdb.a"))
    p.add_argument("--core",type=Path,default=Path("build/route-peer-c/bin"))
    p.add_argument("--lock",type=Path,default=Path("build/route-measure-dec12.lock"))
    a=p.parse_args()
    if a.action=="build":
        build(a)
    else:
        execute(a)

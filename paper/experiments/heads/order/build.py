"""Build and replay the ordered-iterator test on fixed B write streams."""
import argparse
import csv
import hashlib
import io
import json
from pathlib import Path
import subprocess as sp

HERE = Path(__file__).resolve().parent
EX = HERE.parents[1]
WORKLOAD = EX / "ycsb/compact/workloadb.spec"
SEEDS = (251017, 251032, 251059, 251084, 251107, 251136)


def check(ok, message):
    if not ok:
        raise ValueError(message)


def sha(f):
    with f.open("rb") as fd:
        return hashlib.file_digest(fd, "sha256").hexdigest()


def inputs():
    return {str(p.relative_to(EX)): sha(p) for p in
            (WORKLOAD, HERE/"replay.cc", HERE/"build.py", HERE/"split_order.h",
             HERE.parent/"version_heads.h", EX/"ycsb/compiler.json")}


def variant():
    original = (HERE.parent/"version_heads.h").read_text()
    q = original.replace("namespace version_heads", "namespace partition_heads")
    q = '#include "split_order.h"\n' + q
    before = "std::sort(heads.begin(), heads.end(), [this](Head a, Head b) {"
    after = """split_order::Sort(heads, [](const Head& h) { return User(h.row->data()); },
          [this](Head a, Head b) {"""
    check(q.count(before) == 1, "original comparator")
    return q.replace(before, after)


def build(src, library, core, work):
    work.mkdir(parents=True, exist_ok=True)
    check(not (work/"plan.json").exists(), "new work directory required")
    hdr = work/"partition_heads.h"
    hdr.write_text(variant())
    flags = json.loads((EX/"ycsb/compiler.json").read_text())["compile"]
    cmd = [*flags, "-std=c++17", "-pthread", "-I", work, "-I", HERE, "-I", HERE.parent,
           "-I", core, "-I", src, "-I", src/"include", HERE/"replay.cc", core/"core_workload.o",
           library, "-ldl", "-lgflags", "-lrt", "-o", work/"replay"]
    sp.run(cmd, check=True)
    check_result = sp.run([work/"replay", WORKLOAD, "0"], check=True, text=True, capture_output=True)
    check("rows=163840 seeks=327680" in check_result.stderr, "ordering oracle")
    plan = dict(inputs=inputs(), client=sha(core/"core_workload.o"), library=sha(library),
                generated=sha(hdr), binary=sha(work/"replay"),
                compiler=sp.check_output(["g++","-dumpfullversion"], text=True).strip(),
                correctness=check_result.stderr, seeds=SEEDS, trace_size=49152)
    (work/"plan.json").write_text(json.dumps(plan, sort_keys=True, indent=2)+"\n")
    print(check_result.stderr.strip())


def measure(work):
    plan = json.loads((work/"plan.json").read_text())
    check(plan["inputs"] == inputs() and plan["binary"] == sha(work/"replay"), "build")
    check(plan["seeds"] == list(SEEDS), "seeds")
    for seed in SEEDS:
        target = work/f"{seed}.csv"
        if target.exists():
            continue
        result = sp.check_output([work/"replay", WORKLOAD, str(seed)], text=True)
        check(len(list(csv.DictReader(io.StringIO(result)))) == 27, "matrix")
        target.write_text(result)
        print(seed, flush=True)


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("action", choices=["build","measure"])
    p.add_argument("--src", type=Path, default=Path("build/route-paper-worktree"))
    p.add_argument("--library", type=Path, default=Path("build/route-restart-candidate/librocksdb.a"))
    p.add_argument("--core", type=Path, default=Path("build/route-peer-c/bin"))
    p.add_argument("--work", type=Path, default=Path("build/route-triptych/order"))
    a = p.parse_args()
    if a.action == "build":
        build(a.src, a.library, a.core, a.work)
    else:
        measure(a.work)

"""Reconstruct medians for each seed and pair only identical operation streams."""
import argparse
import csv
from datetime import datetime
from hashlib import sha256
import io
import gzip
import json
from pathlib import Path
from statistics import median

import measure as b

FIELDS = ("insert_ns","lookup_ns","order_ns","arena")
TOTAL, QUERIES = 49152, 262144


def table(rows):
    stream = io.StringIO(newline="")
    w = csv.DictWriter(stream, fieldnames=list(rows[0]), lineterminator="\n")
    w.writeheader()
    w.writerows(rows)
    return stream.getvalue()


def gather(root, b=b):
    plan = json.loads((root/"plan.json").read_bytes())
    b.require(b.sha(root/"trial") == plan["binary"], "binary")
    rows = []
    for seed in b.SEEDS:
        with (root/f"{seed}.csv").open(newline="") as f:
            rows.extend(csv.DictReader(f))
    return dict(plan=plan, tests=(root/"correctness.txt").read_text(), windows=rows)


def digest(text):
    return sha256(text.encode()).hexdigest()


def comparisons(b):
    first, second, third = b.ARMS
    return ((second,first),(third,second),(third,first))


def verify(data, rebuilt=False, b=b, previous=None):
    p = data["plan"]
    b.require(p["sources"] == b.sources() and p["seeds"] == list(b.SEEDS), "sources")
    expected = {k:digest(v) for k,v in b.generated().items()}
    b.require(p["generated"] == expected, "patch results")
    b.require(datetime.fromisoformat(p["created"]).tzinfo and len(p["binary"])==64, "registration")
    b.require(data["tests"] == b.OUTPUT, "concurrent publication and replay")
    if not rebuilt:
        previous = previous or b.HERE.parent/"links/evidence.json"
        parent = json.loads(previous.read_bytes())["plan"]
        ref = b.ARMS[0]+".cc"
        b.require(p["generated"][ref] == parent["generated"][ref] and
                  not set(p["seeds"]).intersection(parent["seeds"]),"unchanged baseline and fresh seeds")
        b.require(all(p[k] == parent[k] for k in ("library","client","compiler")), "shared inputs")
    src = iter(data["windows"])
    out, pairs = [], []
    signatures = set()
    for i, seed in enumerate(b.SEEDS):
        workload = {}
        for index in range(3):
            name = b.TAGS[(index+i)%3]
            ids = set()
            groups = {k:[] for k in b.ARMS}
            for rep in range(3):
                for pos in range(3):
                    j = (pos+rep+i)%3
                    arm = b.ARMS[2-j if i%2 else j]
                    d = next(src)
                    b.require((int(d["seed"]), d["workload"], int(d["cycle"]),
                              int(d["position"]), d["arm"]) == (seed, name, rep, pos, arm), "schedule")
                    b.require(int(d["records"])==TOTAL and min(int(d[k]) for k in FIELDS)>0,
                              "record count or time")
                    ids.add(tuple(int(d[k]) for k in ("distinct","digest","hits","check")))
                    groups[arm].append(d)
            b.require(len(ids)==1,"different inputs or answers")
            distinct, key, hits, answer = ids.pop()
            b.require(key and key not in signatures and 0 < answer <= TOTAL*hits, "stream")
            signatures.add(key)
            if name=="distinct":
                b.require((distinct, hits) == (TOTAL, QUERIES),"all hits")
            else:
                b.require(0 < distinct < TOTAL and 0 < hits < QUERIES, "mixed")
            workload[name] = distinct, hits, answer
            reduced = {}
            for k, trials in groups.items():
                b.require(sorted(int(d["position"]) for d in trials)==[0,1,2],"position balance")
                a = {f:median(int(d[f]) for d in trials) for f in FIELDS}
                reduced[k] = a
                out.append(dict(seed=seed, workload=name, arm=k, distinct=distinct, hits=hits,
                                query_sum=answer, **a))
            for lhs, rhs in comparisons(b):
                r = {k:reduced[lhs][k]/reduced[rhs][k] for k in FIELDS}
                pairs.append(dict(seed=seed,workload=name,numerator=lhs,denominator=rhs,**r))
        b.require(workload["updates"]==workload["prefix"],"same operations with common prefix")
    b.require(next(src, None) is None, "unexpected trial")
    return out, pairs


def describe(rows, pairs, b=b):
    print("162 builds and", 162*QUERIES, "post-timing point checks.")
    print("workload arm insert ns/op Get ns/op order ms arena KiB")
    for t in b.TAGS:
        for k in b.ARMS:
            group = [r for r in rows if r["workload"]==t and r["arm"]==k]
            print(t, k, *(f"{median(x[f] for x in group)/d:.2f}"
                         for f,d in zip(FIELDS,(TOTAL,QUERIES,1e6,1024),strict=True)))
        for a,z in comparisons(b):
            group = [r for r in pairs if (r["workload"],r["numerator"],r["denominator"])==(t,a,z)]
            print(t, a+"/"+z, *(f"{median(r[f] for r in group):.3f}" for f in FIELDS))


if __name__=="__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--raw",type=Path)
    p.add_argument("--dest",type=Path,default=b.HERE)
    p.add_argument("--rebuilt",action="store_true")
    args = p.parse_args()
    saved = args.dest/"evidence.json"
    data = gather(args.raw) if args.raw else json.loads(saved.read_bytes())
    rows, pairs = verify(data,args.rebuilt)
    describe(rows,pairs)
    if args.raw:
        args.dest.mkdir(parents=True,exist_ok=True)
        saved.write_text(json.dumps(data, indent=2)+"\n")
    for name, group in (("seeds", rows), ("pairs", pairs)):
        path = args.dest/(name+".csv")
        if args.raw:
            path.write_text(table(group))
        else:
            b.require(path.read_text()==table(group), name)

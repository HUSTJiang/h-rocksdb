"""Check input identity, within-seed replication, and paired thread CPU for ordered iteration."""
import argparse
import csv
import hashlib
import io
import json
from pathlib import Path
from statistics import median
from build import HERE, SEEDS, EX, inputs, variant, check

WORK = ("distinct","updates","prefix")
ARMS = ("hash","heads","split")
FIELDS = ("insert_ns","build_ns","walk_ns","destroy_ns","order_ns","arena")


def read(folder):
    meta=json.loads((folder/"plan.json").read_text())
    rows = []
    for seed in SEEDS:
        with (folder/f"{seed}.csv").open() as f:
            for r in csv.DictReader(f):
                check(int(r["seed"])==seed, "seed")
                rows.append(r)
    return dict(plan=meta,windows=rows)


def verify(data, rebuilt=False):
    meta=data["plan"]
    check(meta["inputs"]==inputs() and meta["seeds"]==list(SEEDS), "inputs")
    check(meta["generated"]==hashlib.sha256(variant().encode()).hexdigest(), "variant")
    check(meta["correctness"]=="rows=163840 seeks=327680\n", "boundaries")
    if not rebuilt:
        check(meta["library"]=="39f50d2d85c9970477532e26264857cb4a538de7aeb70596686a56a31b5a6024",
              "paper archive")
        check(meta["client"]=="802b841fbf0ed64fab9759e8cd193fa35f8d147ddbef58244d70ca12b1d0c5b1",
              "client generator")
    check(meta["trace_size"]==49152, "trace size")
    n=meta["trace_size"]
    results=[]
    stream=iter(data["windows"])
    for seed in SEEDS:
        population={}
        for i in range(3):
            work=WORK[(i+seed)%3]
            trials={k:[] for k in ARMS}
            digests=set()
            for cycle in range(3):
                for pos in range(3):
                    d=next(stream)
                    j=(pos+cycle+seed)%3
                    arm=ARMS[j if seed%2 else 2-j]
                    check((int(d["seed"]),d["workload"],int(d["round"]),int(d["position"]),d["arm"])
                          ==(seed,work,cycle,pos,arm),"order")
                    check(int(d["check"])==n*(n+1)//2 and int(d["records"])==n,"walk")
                    digests.add((int(d["distinct"]),int(d["digest"])))
                    times={k:int(d[k]) for k in FIELDS if k!="order_ns"}
                    check(min(times.values())>0, "clock or allocator")
                    times["order_ns"]=times["build_ns"]+times["walk_ns"]
                    trials[arm].append(times)
            check(len(digests)==1,"identical order")
            nd,signature=digests.pop()
            check((nd==n) if work=="distinct" else 1<nd<n, "workload")
            population[work]=nd
            for arm in ARMS:
                row=dict(seed=seed,workload=work,arm=arm,records=n,distinct=nd,digest=signature)
                for metric in FIELDS:
                    row[metric]=median(t[metric] for t in trials[arm])
                results.append(row)
        check(population["updates"]==population["prefix"],"key remapping")
    check(next(stream,None) is None,"extra data")
    return results


def table(rows):
    f=io.StringIO()
    w=csv.DictWriter(f,fieldnames=list(rows[0]),lineterminator="\n")
    w.writeheader()
    w.writerows(rows)
    return f.getvalue()


def ratios(rows):
    out=[]
    for s in SEEDS:
        for work in WORK:
            by={r["arm"]:r for r in rows if r["seed"]==s and r["workload"]==work}
            for num,den in [("heads","hash"),("split","hash"),("split","heads")]:
                row=dict(seed=s,workload=work,numerator=num,denominator=den)
                for metric in FIELDS:
                    row[metric]=by[num][metric]/by[den][metric]
                out.append(row)
    return out


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--raw",type=Path)
    p.add_argument("--dest",type=Path,default=HERE)
    p.add_argument("--rebuilt",action="store_true")
    a=p.parse_args()
    evidence=a.dest/"evidence.json"
    data=read(a.raw) if a.raw else json.loads(evidence.read_text())
    rows=verify(data,a.rebuilt)
    pairs=ratios(rows)
    if a.raw:
        a.dest.mkdir(exist_ok=True,parents=True)
        evidence.write_text(json.dumps(data,indent=2)+"\n")
    for name,group in (("seeds",rows),("pairs",pairs)):
        path=a.dest/(name+".csv")
        if a.raw:
            path.write_text(table(group))
        else:
            check(path.read_text()==table(group),name)
    for work in WORK:
        for arm in ARMS:
            t=[r for r in rows if r["workload"]==work and r["arm"]==arm]
            print(work,arm,median(r["distinct"] for r in t),
                  *(round(median(r[k] for r in t)/1e6,3) for k in FIELDS))
        for l,r in [("heads","hash"),("split","heads")]:
            v=[d["order_ns"] for d in pairs if (d["workload"],d["numerator"],d["denominator"])==(work,l,r)]
            print(l,r,*(round(x,4) for x in [median(v),min(v),max(v)]))
    print("Verified 162 builds over 18 streams, six independent seeds per workload.")


if __name__=="__main__":
    main()

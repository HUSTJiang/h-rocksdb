"""Audit the pilot and 72 explicit flushes, retaining each observed duration."""
import argparse
import csv
from datetime import datetime
from hashlib import sha256
import io
import json
from pathlib import Path
from statistics import median
import run as b

METRICS=("cpu_ns","wall_ns")
def comparisons(b):
    first,second,third=b.ARMS
    return ((second,first),(third,first),(third,second))


def load(root,b=b,pilot=701023):
    plan=json.loads((root/"plan.json").read_bytes())
    b.require(all(b.sha(root/name)==s for name,s in plan["binaries"].items()),"binary")
    rows=[]
    for seeds in ((pilot,),b.SEEDS):
        for engine,i,seed in b.schedule(seeds):
            with b.result(root,engine,seed).open(newline="") as f:
                for r in csv.DictReader(f):
                    rows.append(dict(engine=engine,**r))
    return dict(plan=plan,rows=rows)


def audit(e,rebuilt=False,b=b,pilot=701023,reference=None):
    p=e["plan"]
    b.require(p["sources"]==b.sources() and p["seeds"]==list(b.SEEDS),"sources")
    b.require(p["generated"]=={k:sha256(v.encode()).hexdigest() for k,v in b.code().items()},
              "instrumentation")
    b.require(datetime.fromisoformat(p["created"]).tzinfo and
              set(p["binaries"])==set(b.ENGINES) and
              all(len(s)==64 for s in p["binaries"].values()),"registration")
    if not rebuilt:
        core=json.loads((b.CONFIRM/"checks.json").read_bytes())["build"]["base"]
        reference=reference or b.HERE.parent/"evidence.json"
        micro=json.loads(reference.read_bytes())["plan"]
        b.require(p["libraries"]==core["libraries"] and
                  all(p[k]==micro[k] for k in ("compiler","client")) and
                  not set(b.SEEDS).intersection(micro["seeds"]),"same engines and generator")
    stream=iter(e["rows"])
    answer,metrics,ratios={},{},[]
    for seeds in ((pilot,),b.SEEDS):
        for engine,i,seed in b.schedule(seeds):
            for k in range(2):
                t=(i+k)%2
                w=("distinct","updates")[t]
                group={}
                for pos in range(3):
                    j=(pos+(i//2)+t)%3
                    arm=b.ARMS[2-j if i%2 else j]
                    r=next(stream)
                    b.require((r["engine"],int(r["seed"]),r["workload"],int(r["position"]),r["arm"])==
                              (engine,seed,w,pos,arm),"trial order")
                    info=tuple(int(r[n]) for n in ("digest","records","half","keys"))
                    digest,n,m,u=info
                    b.require(answer.setdefault((seed,w),info)==info and digest and
                              n==49152 and 0<m<=24576 and m<=u<=m+24576,"identical input")
                    b.require((m,u)==(n//2,n) if not t else u<n and m<n//2,"updates or load")
                    dense=int(arm=="linked")
                    b.require((int(r["iterators"]),int(r["heads"]),int(r["expansions"]),int(r["rows"]))==
                              (1,16*u,dense,dense*n*8),"on-flush allocations")
                    group[arm]=dict((v,int(r[v])) for v in METRICS)
                    b.require(min(group[arm].values())>0,"clock")
                    if seed!=pilot:
                        metrics.setdefault((engine,w,arm),[]).append(pos)
                if seed==pilot:
                    continue
                for x,y in comparisons(b):
                    ratios.append(dict(engine=engine,seed=seed,workload=w,numerator=x,denominator=y,
                                       **{v:group[x][v]/group[y][v] for v in METRICS}))
    b.require(next(stream,None) is None and len({v[0] for v in answer.values()})==14 and
              len(metrics)==12 and all(sorted(v)==[0,0,1,1,2,2] for v in metrics.values()),
              "distinct trials or position balance")
    return [r for r in e["rows"] if int(r["seed"])!=pilot],ratios


def table(rows):
    out=io.StringIO(newline="")
    f=csv.DictWriter(out,fieldnames=list(rows[0]),lineterminator="\n")
    f.writeheader()
    f.writerows(rows)
    return out.getvalue()


def report(rows,ratios,b=b):
    print(len(rows),"measured flushes and 12 pilot flushes")
    print(sum(2*int(r["keys"])+int(r["half"]) for r in rows),"rows checked after timed flushes")
    for engine in b.ENGINES:
        for w in ("distinct","updates"):
            for x,y in comparisons(b):
                values=[r for r in ratios if (r["engine"],r["workload"],r["numerator"],
                                               r["denominator"])==(engine,w,x,y)]
                print(engine,w,x+"/"+y,
                      *(f"{v} {median(r[v] for r in values):.3f} "
                        f"[{min(r[v] for r in values):.3f}, {max(r[v] for r in values):.3f}]"
                        for v in METRICS))


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--raw",type=Path)
    p.add_argument("--dest",type=Path,default=b.HERE)
    p.add_argument("--rebuilt",action="store_true")
    a=p.parse_args()
    saved=a.dest/"evidence.json"
    e=load(a.raw) if a.raw else json.loads(saved.read_bytes())
    rows,pairs=audit(e,a.rebuilt)
    report(rows,pairs)
    if a.raw:
        a.dest.mkdir(parents=True,exist_ok=True)
        saved.write_text(json.dumps(e,indent=2)+"\n")
    for name,group in (("flushes",rows),("pairs",pairs)):
        path=a.dest/(name+".csv")
        if a.raw:
            path.write_text(table(group))
        else:
            b.require(path.read_text()==table(group),name)

"""Recompute all arms and within-load contrasts in the second compact B study."""
import argparse
import gzip
import json
from pathlib import Path
from statistics import median
from factorial import ARMS, SEEDS, HERE, OPS, SETTINGS, sources, schedule, require, suite, sha
from targeted.report import collect, mixed_test, table


def summarize(evidence):
    plan = evidence["protocol"]
    require(plan["cells"]==list(schedule()) and len(evidence["data"])==24, "missing arm")
    require(plan["settings"]==dict(SETTINGS,ops=OPS["B"]) and plan["drivers"]==sources(), "methods")
    require(plan["specs"]=={k:sha(suite.spec(k)) for k in "CB"}, "workloads")
    windows, streams = [], {}
    for c, item in zip(plan["cells"],evidence["data"]):
        m, trace = mixed_test(c,item)
        require(streams.setdefault(c["load"],trace)==trace,"unmatched requests")
        windows.append({**{k:c[k] for k in ("load","read","variant","position","ops")},**m})
    pairs=[]
    for load,read in SEEDS:
        runs = {r["variant"]:r for r in windows if r["load"]==load}
        require(set(runs)==set(ARMS),"missing arm")
        for clock in ("qps","inclusive_qps"):
            for v in ARMS[:4]:
                rate = runs[v][clock]
                ratios = {k:rate/runs[k][clock] for k in ARMS if k!="both"}
                pairs.append(dict(load=load,read=read,clock=clock,variant=v,qps=rate,**ratios))
    return windows,pairs


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--collect",type=Path)
    p.add_argument("--dest",type=Path)
    args=p.parse_args()
    archive = "factorial.json.gz"
    raw = collect(args.collect) if args.collect else json.loads(gzip.decompress((HERE/archive).read_bytes()))
    windows,pairs=summarize(raw)
    if args.dest:
        args.dest.mkdir(parents=True)
        (args.dest/archive).write_bytes(gzip.compress(json.dumps(raw).encode(),mtime=0))
    for filename,rows in (("factorial_windows.csv",windows),("factorial_pairs.csv",pairs)):
        if args.dest:
            (args.dest/filename).write_text(table(rows))
        else:
            require((HERE/filename).read_text()==table(rows),filename)
    for clock in ("qps","inclusive_qps"):
        for arm in ARMS[:4]:
            group=[r for r in pairs if r["clock"]==clock and r["variant"]==arm]
            print("B",clock,arm,*(f'{k} {median(r[k] for r in group):.3f}' for k in ("control","remix","disco")))

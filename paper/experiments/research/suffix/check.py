"""Audit immutable checkpoint logs. Generate two extracts and the paper table."""
import argparse
import csv
import datetime as dt
import gzip
import hashlib
import io
import itertools
import json
from pathlib import Path
from statistics import median
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import run
import build

ARMS = ("marker", "suffix", "mask")
POOLS = ("bottom_value", "deleted", "missing", "upper_value")
PERM = ((0,1,2), (1,2,0), (2,0,1), (2,1,0), (0,2,1), (1,0,2))
COLS = "checkpoint phase arm edits cpu_ns peak live checks clean retired hints suffixes erased".split()
READS = "checkpoint pool arm slot n probes clean cpu_ns repetitions".split()


def require(ok, why):
    if not ok:
        raise ValueError(why)


def digest(data):
    return hashlib.sha256(data).hexdigest()


def raw_evidence(root):
    plan = json.loads((root/"plan.json").read_bytes())
    require({p.name for p in root.iterdir() if p.is_dir()} ==
            {r["tag"] for r in run.schedule()}, "incomplete schedule")
    results = []
    for job in run.schedule():
        tag = root/job["tag"]
        results.append(dict(record=json.loads((tag/"result.json").read_bytes()),
                            log=(tag/"raw.log").read_bytes().decode()))
    return dict(plan=plan, results=results)


def row(line, names):
    return {k: (v if k in ("phase", "pool") else int(v))
            for k,v in zip(names, line.split()[1:], strict=True)}


def parse(job, result):
    rec, log = result["record"], result["log"]
    require(rec["job"] == job and digest(log.encode()) == rec["sha256"], job)
    require(rec["cpu"] == list(range(8)) and rec["swap"] == 0 and
            rec["memory"] == 2**28 and rec["peak"] > 0 and
            not rec["events"]["oom"] and not rec["events"]["oom_kill"], "limits")
    lines = log.splitlines()
    docs = [json.loads(s) for s in lines if s.startswith("{")]
    edits = [row(s, COLS) for s in lines if s.startswith("edit ")]
    reads = [row(s, READS) for s in lines if s.startswith("read ")]
    require(len(lines) == len(docs)+len(edits)+len(reads), "unexpected output")
    layout, = [r for r in docs if r["kind"]=="m6_layout"]
    require(layout == dict(kind="m6_layout", seed=job["seed"], schedule=job["schedule"],
            base_keys=32000, cycles=2, query_pool=2048, seconds=0, fanout=4, height=2,
            routes=4, bits=22, profile=True), "unexpected layout")
    states = [r for r in docs if r["kind"]=="m6_state"]
    tasks = [r for r in docs if r["kind"]=="m6_task"]
    v = docs[-1]
    require(v["kind"]=="m6_validation" and v["completed_cycles"] == 2 and
            v["measured_tasks"] == len(tasks) == 16 and
            v["partial_tasks"] == sum(t["partial_routes"]>0 for t in tasks) > 0 and
            v["interleaved_flushes"] == sum(t["interleaved_flushes"] for t in tasks) and
            (v["interleaved_flushes"]>0) == (job["schedule"]=="interleaved") and
            all(v[k] for k in ("reopen_same_ssts", "all_values_checked",
                               "projection_sound","layout_checked","coordinator_idle")), "oracle")
    require(len(states)==51 and len(edits)==153 and len(reads)==12 and
            v["projection_checks"]==34048*51 and v["latest_get_checks"]>=32000*51,
            "incomplete checkpoints")
    require([r["phase"] for r in states].count("after_flush")==32 and
            [r["phase"] for r in states].count("after_task")==16 and
            states[0]["phase"]=="baseline" and states[-1]["phase"]=="after_reopen",
            "edit phases")
    for n,s in enumerate(states,1):
        require(s["checkpoint"]==n and s["queries"]==34048 and
                not s["false_clean_miss"] and not s["wrong_proven"] and
                s["exact_first"]+s["earlier_alias"]<=s["upper_member_keys"], "physical census")
        group = edits[3*n-3:3*n]
        require(len({r["edits"] for r in group})==1, "inputs")
        for arm,r in enumerate(group):
            require(r["phase"] == s["phase"] and r["checkpoint"]==n and r["arm"]==arm and
                    r["checks"] == n*34048 and r["peak"]>=r["live"]>0 and
                    r["clean"] + r["hints"] + r["retired"]<=r["checks"], "edit")
            if n>1:
                prev = edits[3*n-6+arm]
                require(all(r[k]>=prev[k] for k in ["edits","cpu_ns","peak","checks",
                            "clean","retired","hints","suffixes","erased"]), "counter reset")
        for name,key in (("clean_miss","clean"), ("hint","hints"), ("retired","retired")):
            require(group[1][key]==sum(z[name] for z in states[:n]), "engine/replay")
    require(len({r["checkpoint"] for r in reads})==1 and
            states[reads[0]["checkpoint"]-1]["phase"]=="after_task", "read window")
    fixed = {k:job[k] for k in ("seed","schedule")}
    out = []
    for i,pool in enumerate(POOLS):
        group = reads[3*i:3*i+3]
        require([r["pool"] for r in group]==[pool]*3 and
                [r["slot"] for r in group]==[0,1,2] and
                tuple(r["arm"] for r in group)==PERM[(i+job["order"])%6] and
                len({r["n"] for r in group})==1, "order")
        for r in group:
            require(0<=r["clean"]<=r["n"]<=2048 and r["n"]>0 and
                    0<=r["probes"]<=16*r["n"] and r["cpu_ns"]>0 and
                    r["repetitions"]==run.REPETITIONS, "reader")
            out.append({**fixed, **r, "arm":ARMS[r["arm"]]})
    cost = [{**fixed, "partial_tasks":v["partial_tasks"],
             "latest_checks":v["latest_get_checks"], **r, "arm":ARMS[r["arm"]]}
            for r in edits[-3:]]
    return cost,out


def audit(evidence):
    plan = evidence["plan"]
    meta = plan["build"]
    require(plan == run.spec(meta) and meta["inputs"] == build.hashes() and
            meta["flags"] == build.FLAGS, "driver/protocol")
    engine = json.loads((HERE.parents[1]/"engine/source.json").read_bytes())
    require(meta["source"] == {n:engine["build_input_sha256"][n] for n in build.SRC},
            "engine version")
    cost, reads = [], []
    last = None
    for job,result in zip(run.schedule(), evidence["results"], strict=True):
        t0,t1 = [dt.datetime.fromisoformat(result["record"][k]) for k in ("start","end")]
        require(t0<t1 and (last is None or last<t0), "overlapping cells")
        last = t1
        a,b = parse(job,result)
        cost.extend(a)
        reads.extend(b)
    for kind,pool in itertools.product(run.SCHEDULES, POOLS):
        orders = [[x["arm"] for x in reads if x["schedule"]==kind and
                   x["pool"]==pool and x["seed"]==seed] for seed in run.SEEDS]
        require(set(map(tuple,orders))==set(itertools.permutations(ARMS)), "balance")
    return cost,reads


def csv_bytes(rows):
    f = io.StringIO(newline="")
    w = csv.DictWriter(f, fieldnames=list(rows[0]), lineterminator="\n")
    w.writeheader()
    w.writerows(rows)
    return f.getvalue().encode()


def details(cost, reads):
    def extract(kind, arm, pool, col):
        rows = reads if pool else cost
        def value(x):
            if col=="ns":
                return x["cpu_ns"]/x["repetitions"]/x["n"]
            if col in ("probes","clean") and pool:
                return x[col]/x["n"]
            return x[col]
        data = {x["seed"]:value(x) for x in rows if x["schedule"]==kind and
                x["arm"]==arm and x.get("pool")==pool}
        return [data[k] for k in run.SEEDS]
    summary = {}
    for kind in run.SCHEDULES:
        def paired(pool, col, left, right):
            return [x/y for x,y in zip(extract(kind,left,pool,col),
                                       extract(kind,right,pool,col),strict=True)]
        stats = dict(edit_over_mask=paired(None,"cpu_ns","suffix","mask"),
                     peak_over_mask=paired(None,"peak","suffix","mask"),
                     edit_over_marker=paired(None,"cpu_ns","suffix","marker"),
                     erased=extract(kind,"suffix",None,"erased"),
                     unresolved=extract(kind,"suffix",None,"retired"))
        for pool in POOLS:
            d = {arm:dict(probes=extract(kind,arm,pool,"probes"),
                          ns=extract(kind,arm,pool,"ns")) for arm in ARMS}
            d["over_marker"] = paired(pool,"ns","suffix","marker")
            d["over_mask"] = paired(pool,"ns","suffix","mask")
            stats[pool] = d
        summary[kind] = stats
    return summary


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--raw",type=Path)
    p.add_argument("--dest",type=Path,default=HERE)
    a = p.parse_args()
    src = a.dest/"evidence.json.gz"
    evidence = raw_evidence(a.raw) if a.raw else json.loads(gzip.decompress(src.read_bytes()))
    cost, reads = audit(evidence)
    stats = details(cost, reads)
    exports = {"maintenance.csv":csv_bytes(cost),"reads.csv":csv_bytes(reads),
               "summary.json":(json.dumps(stats,sort_keys=True,indent=2)+"\n").encode()}
    if a.raw:
        a.dest.mkdir(exist_ok=True)
        src.write_bytes(gzip.compress(json.dumps(evidence,sort_keys=True).encode(),mtime=0))
    for file,data in exports.items():
        if a.raw:
            (a.dest/file).write_bytes(data)
        require(data == (a.dest/file).read_bytes(),file)
    for kind,st in stats.items():
        bottom = st["bottom_value"]
        print(kind,"bottom probes",*[round(median(bottom[arm]["probes"]),5) for arm in ARMS],
              "bottom CPU suffix/marker", round(median(bottom["over_marker"]),4))
    print("Verified", len(cost),"maintenance records and",len(reads),"reader measurements.")


if __name__=="__main__":
    main()

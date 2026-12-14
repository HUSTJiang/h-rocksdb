"""Verify helper work, writer acknowledgments and unmodified YCSB request streams."""
import argparse
from collections import Counter, defaultdict
from copy import deepcopy
import gzip
import json
from pathlib import Path
import re
from statistics import median

import run_pages as run
from build_pages import HERE, EX, ARMS, sha, require, audit, sources, policy
from report_combo import check, metrics as writers


def collect(raw,progress):
    p = check.read(raw/"plan.json")
    records = {}
    for c in p["cells"]:
        f = raw/c["tag"]/"process.json"
        if progress and not f.is_file():
            continue
        entry = check.collect_cell(raw,c)
        entry["cpu"] = check.read(f)
        records[c["tag"]] = entry
    return dict(plan=p,records=records)


def setup(p,original):
    pilot = p["smoke"]
    b = p["build"]
    require(p["drivers"]==run.inputs() and p["cells"]==list(run.schedule(pilot))
            and b["sources"]==sources(),"registration")
    if original:
        v = check.read(HERE/"checks.json")
        audit(v)
        require(b==v["build"] and p["tests"]==sha(HERE/"checks.json"),"exit checks")
    base = b["parent"]["parent"]["parent"]["base"]["input"]
    check.check_build(dict(p,build=base,drivers=check.drivers(),
                           cells=list(check.schedule(pilot))),original)
    for n,h in base["binaries"].items():
        if not n.startswith(("route_","upstream_")):
            require(b["binaries"][n]==h,"peer")
    if not pilot:
        rows = p["cells"]
        positions = Counter((c["arm"],c["position"]) for c in rows)
        neighbors = Counter((x["arm"],y["arm"]) for x,y in zip(rows,rows[1:])
                            if x["load"]==y["load"])
        require(len(positions)==36 and len(neighbors)==30 and
                set(positions.values())==set(neighbors.values())=={1},"balance")


def metrics(c,d,n):
    extra = dict(advised_regions="",advised_bytes="",advice_cpu_ns="")
    mapped = False
    if c["arm"] in ARMS:
        cfg = policy(c["arm"].split("_")[1])
        mapped = cfg["LOG_MMAP"]=="1"
        active = int(cfg["LOG_PREFAULT"])
        expr = r"prefault active=(\d) regions=(\d+) bytes=(\d+) cpu_ns=(\d+)\n"
        for phase,count in (("load",1),("run",2)):
            raw = d[phase]
            require(check.digest(raw)==d["metadata"][phase]["log_sha256"],"original log")
            traces = re.findall(expr,raw)
            require(len(traces)==count,"one record per DB close")
            for i,t in enumerate(traces):
                on,regions,size,cpu = map(int,t)
                require(on==active,"policy")
                if on and i==0:
                    require(regions>0 and (65536-4096)*regions<=size<1048576*regions
                            and size%4096==0 and cpu>0,"advice work")
                elif not on:
                    require(regions==size==cpu==0,"no advice")
                if phase=="run" and i==0:
                    extra.update(advised_regions=regions,advised_bytes=size,advice_cpu_ns=cpu)
            d[phase] = re.sub(expr,"",raw)
            d["metadata"][phase]["log_sha256"] = check.digest(d[phase])
    other,writes = writers(c,d,n,mapped=mapped)
    return other|extra,writes


def verify(data, partial=False, original=True):
    p = data["plan"]
    setup(p, original)
    cfg = p["settings"]
    records = data["records"]
    if not partial:
        require(set(records) == {c["tag"] for c in p["cells"]}, "all database lifetimes")
    rows, pairs, streams = [], [], {}
    by = defaultdict(dict)
    for c in p["cells"]:
        if partial and c["tag"] not in records:
            continue
        d = deepcopy(records[c["tag"]])
        costs, writes = metrics(c, d, cfg["records"])
        for row,sig in check.ycsb_window(c,d,cfg["records"],cfg["warm"]):
            key = (row["task"], c["load"], c["read"])
            require(streams.setdefault(key, sig) == sig, "per-worker stream " + c["tag"])
            require(writes is None or row["updates"] == writes, "one completion per update")
            row.update(costs)
            by[key][row["arm"]] = row
            rows.append(row)
    for (t,load,read), group in by.items():
        if not partial:
            require(set(group) == set(run.PROFILES), "paired group")
        for a,l in group.items():
            for b,r in group.items():
                if a == b:
                    continue
                x = dict(task=t,load=load,read=read,numerator=a,denominator=b)
                for f in (*check.KEYS, "lifecycle_cpu_s"):
                    x[f] = l[f]/r[f] if r[f] else ""
                pairs.append(x)
    if not partial:
        require(len(rows) == (6 if p["smoke"] else 36), "all windows")
    return rows, pairs


def describe(rows):
    print("task", *run.PROFILES)
    for t in ["B"]:
        if not any(r["task"] == t for r in rows):
            continue
        for metric, unit in (("qps",1e6), ("inclusive_qps",1e6), ("read_p99",1), ("update_p99",1)):
            values = [[r[metric] for r in rows if r["task"] == t and r["arm"] == k]
                      for k in run.PROFILES]
            print(t,metric,*[f"{median(g)/unit:.3f}" if g else "-" for g in values])
    print(len(rows), "validated windows")


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--raw", type=Path)
    p.add_argument("--progress", action="store_true")
    p.add_argument("--dest", type=Path, default=HERE)
    p.add_argument("--rebuilt", action="store_true")
    a = p.parse_args()
    corpus = a.dest / "evidence.json.gz"
    data = collect(a.raw, a.progress) if a.raw else json.loads(gzip.decompress(corpus.read_bytes()))
    rows, pairs = verify(data, a.progress, not a.rebuilt)
    describe(rows)
    if not a.progress and not data["plan"]["smoke"]:
        if a.raw:
            a.dest.mkdir(parents=True, exist_ok=True)
            corpus.write_bytes(gzip.compress(json.dumps(data).encode(), mtime=0))
        for fname,group in (("windows.csv",rows),("pairs.csv",pairs)):
            path = a.dest / fname
            if a.raw:
                path.write_text(check.table(group))
            else:
                require(path.read_text() == check.table(group), fname)

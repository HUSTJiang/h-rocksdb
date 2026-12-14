"""Audit all registered arms, WAL and queue policy, CPU and byte-level request checks."""
import argparse
from collections import Counter, defaultdict
from copy import deepcopy
import gzip
import json
from pathlib import Path
import re
from statistics import median
import struct
import sys
from build_combo import EX, HERE, sources, require, sha
import run_combo as run
sys.path.insert(0, str(EX / "matched"))
from matched import check
from verify_combo import audit

TASKS = ("0", "10", "50", "90", "C", "B", "B4", "A")


def collect(directory, partial):
    data = check.collect(directory, partial)
    for tag, d in data["records"].items():
        d["cpu"] = check.read(directory / tag / "process.json")
    return data


def setup(p, original):
    pilot = p["smoke"]
    b = p["build"]
    cells = list(run.schedule(pilot))
    require(p["cells"] == cells and p["settings"] == run.settings(pilot)
            and p["env"] == run.execute.ENV and b["sources"] == sources()
            and p["drivers"] == run.drivers() and p["specs"] == {
                k: sha(run.execute.suite.spec(k)) for k in "CBA"}, "registration")
    if original:
        tests = check.read(HERE / "checks.json")
        require(sha(HERE / "checks.json") == p["tests"] and b == tests["build"], "validation")
        audit(tests)
    base = b["parent"]["base"]["input"]
    require(base["clients"] == b["clients"] and all(
        b["binaries"][f] == digest for f,digest in base["binaries"].items()
        if not f.startswith(("route_", "upstream_"))), "shared clients and peers")
    check.check_build(dict(p, build=base, cells=list(check.schedule(pilot)),
                           settings=dict(p["settings"],ops=check.OPS), drivers=check.drivers()), original)
    if not pilot:
        for t in run.OPS:
            part = [c for c in cells if c["study"] == t]
            positions = Counter((c["arm"], c["position"]) for c in part)
            adjacent = Counter((a["arm"], b["arm"]) for a,b in zip(part,part[1:])
                               if a["load"] == b["load"])
            require(len(positions) == 36 and len(adjacent) == 30 and
                    set(positions.values()) == set(adjacent.values()) == {1}, "balance")
        require(len(set(c["load"] for c in cells)) == len(set(c["read"] for c in cells)) == 30,
                "separate load and request seeds")


def metrics(c, d, n, *, mapped=False):
    usage = d["cpu"]
    total = sum(usage["after"][k] - usage["before"][k] for k in ("user", "system"))
    require(total > 0, "child CPU time")
    m = dict(lifecycle_cpu_s=total, writer_cpu_ns="", groups="", group_size="")
    if c["engine"] in ("remix", "disco"):
        files = d["inventory"] if "inventory" in d else d["run_files"]
        require(set(d["footers"]) == {k for k in files if k.endswith(".btx")}, "index list")
        for tail in d["footers"].values():
            _, _, _, keys, _, bloom, leaf = struct.unpack("<7I", bytes.fromhex(tail))
            require(keys and bloom == leaf == 0, "unexpected table filter")
        return m, None
    point = c["workload"] == "db"
    mixed = c["workload"] in ("A", "B")
    writes = None
    for phase in (["load", *("miss"+str(v) for v in c["misses"])] if point else ["load","run"]):
        text = d[phase]["stderr"] if point else d[phase]
        if not point:
            require(check.digest(text) == d["metadata"][phase]["log_sha256"], "original log")
        expect = 2 if phase == "run" and mixed else 1
        expr = (r"writer cpu_ns=(\d+)\n", r"gate enabled=(\d) calls=(\d+) groups=(\d+)\n",
                rf"logfs mapped={int(mapped)} opened=[1-9]\d*\n")
        cpu, gates, logs = [re.findall(e, text) for e in expr]
        require(len(cpu) == len(gates) == len(logs) == expect, "opens and WAL type")
        for i, (ns, (on, calls, groups)) in enumerate(zip(cpu, gates, strict=True)):
            on, calls, groups, ns = map(int, (on, calls, groups, ns))
            active = c["gate"] and (phase == "load" or (expect == 2 and i == 0))
            require(on == int(c["gate"]), "writer profile")
            if not active:
                require(ns == calls == groups == 0, "inactive worker")
                continue
            require(0 < groups <= calls <= 8*groups and 0 < ns < total*1e9, "batch counts")
            if phase == "load":
                require(calls == groups == n, "sequential inserts")
            else:
                m.update(writer_cpu_ns=ns, groups=groups, group_size=calls/groups)
                writes = calls
        for pattern in expr:
            text = re.sub(pattern, "", text)
        if not point:
            d[phase] = text
            d["metadata"][phase]["log_sha256"] = check.digest(text)
    return m, writes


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
        series = (check.db_windows(c, d, cfg["records"]) if c["workload"] == "db" else
                  check.ycsb_window(c, d, cfg["records"], cfg["warm"]))
        for row, sig in series:
            if c["study"] == "B4":
                row["task"] = "B4"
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
        require(len(rows) == (48 if p["smoke"] else 288), "all windows")
    return rows, pairs


def describe(rows):
    print("task", *run.PROFILES)
    for t in TASKS:
        if not any(r["task"] == t for r in rows):
            continue
        for metric, unit in (("qps",1e6), ("inclusive_qps",1e6), ("read_p99",1), ("update_p99",1)):
            if t not in ("A","B","B4") and metric in ("inclusive_qps","update_p99"):
                continue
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

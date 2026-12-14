"""Replay the two-binary comparison of total-order memtable iterators."""
import argparse
from collections import defaultdict
import gzip
import json
from pathlib import Path
from statistics import median
from run_ordered import CFG, EX, HERE, drivers, require, schedule, sha, suite
from report_b import collect_suite, table, window


def analyze(data, memory):
    plan = data["protocol"]
    expected = list(schedule())
    require(expected == plan["cells"] and len(data["data"]) == len(expected), "schedule")
    require(plan["settings"] == CFG and plan["drivers"] == drivers() and
            plan["specs"] == {k:sha(suite.spec(k)) for k in "CB"}, "inputs")
    build = plan["binaries"]
    old = memory["binaries"]
    require(build["adapter_source"] == old["adapter"] and build["client"] == old["client"]
            and build["input_library"] == old["input_library"]
            and build["flags"] == json.loads((EX/"ycsb/compiler.json").read_text())["compile"]
            and build["patch"] == sha(HERE/"ordered.patch"), "compilation")
    left, right = [build["arms"][k] for k in ("hash", "sorted")]
    require(all(left[k] != right[k] for k in ("library", "obj", "source")), "identical variants")
    for key in old["files"]:
        a, b = left["files"][key], right["files"][key]
        require((a != b) if key.startswith("route_") else (a == b == old["files"][key]), key)
    rows, pairs, streams = [], [], {}
    groups = defaultdict(dict)
    for c, item in zip(expected, data["data"]):
        require(c["binary"] == ("sorted" if c["arm"] == "sorted" else "hash"), "build selection")
        policy = "hash" if c["arm"] == "sorted" else c["arm"]
        r, ident = window("memory", c, item, policy=policy)
        r["stage"] = c["duration"]
        key = c["load"], c["read"]
        require(streams.setdefault(key, ident) == ident, "different per-worker traces")
        rows.append(r)
        groups[key][c["arm"]] = r
    require(len(groups) == len({x[0] for x in streams.values()}) == 8, "seeds")
    for (load, read), group in groups.items():
        w = group["sorted"]
        for other in ("hash", "base", "remix", "disco"):
            if other not in group:
                continue
            ref = group[other]
            row = dict(stage=w["stage"], load=load, read=read, denominator=other)
            for col in ("qps", "inclusive_qps", "read_p99", "update_p99", "initial_bytes",
                        "final_bytes", "peak_bytes", "flush_count", "flush_cpu_us", "flush_sum_us"):
                row[col] = w[col]/ref[col] if ref[col] != "" else ""
            pairs.append(row)
    return rows, pairs


def describe(rows, pairs):
    for stage in ("short", "long"):
        for arm in ("base", "hash", "sorted", "remix", "disco"):
            group = [r for r in rows if r["arm"] == arm and r["stage"] == stage]
            if group:
                print(stage, arm, *[f"{k}={median(x[k] for x in group)/d:.4f}" for k,d in
                      (("qps",1e6),("inclusive_qps",1e6),("read_p99",1),("update_p99",1),
                       ("flush_cpu_us",1e6),("flush_count",1)) if group[0][k] != ""])
        for ref in ("hash", "base", "remix", "disco"):
            group = [p for p in pairs if p["stage"] == stage and p["denominator"] == ref]
            if not group:
                continue
            for k in ("qps", "inclusive_qps", "flush_cpu_us", "flush_sum_us", "read_p99", "update_p99"):
                vals = [p[k] for p in group if p[k] != ""]
                if vals:
                    print(stage, "sorted/"+ref, k, f"{median(vals):.4f} [{min(vals):.4f}, {max(vals):.4f}]",
                          sum(v > 1 for v in vals))


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--collect", type=Path)
    p.add_argument("--dest", type=Path, default=HERE)
    p.add_argument("--memory", type=Path, help="Registration of a fresh writer control")
    a = p.parse_args()
    data = (collect_suite(a.collect) if a.collect else
            json.loads(gzip.decompress((a.dest/"evidence.json.gz").read_bytes())))
    memory = (json.loads(a.memory.read_text()) if a.memory else
              json.loads(gzip.decompress((EX/"writers/memory.json.gz").read_bytes()))["protocol"])
    rows, pairs = analyze(data, memory)
    if a.collect:
        a.dest.mkdir(exist_ok=True, parents=True)
        (a.dest/"evidence.json.gz").write_bytes(gzip.compress(json.dumps(data).encode(), mtime=0))
    for name, records in (("windows.csv", rows), ("pairs.csv", pairs)):
        if a.collect:
            (a.dest/name).write_text(table(records))
        else:
            require((a.dest/name).read_text() == table(records), name)
    describe(rows, pairs)

"""Check raw compact B windows and derive within-stream contrasts."""
import argparse
from collections import defaultdict
import gzip
import json
from pathlib import Path
from statistics import median
import run_single
import confirm
from run_single import CFG, HERE, require, sha, suite
from report_b import collect_suite, table, window

CONTRASTS = {
    "short": (("hash_once", "hash_twice"), ("sorted_once", "sorted_twice"),
              ("sorted_twice", "hash_twice"), ("sorted_once", "hash_once"),
              ("sorted_once", "hash_twice"), ("hash_once", "remix"),
              ("hash_once", "disco"), ("sorted_once", "remix"), ("sorted_once", "disco")),
    "long": (("sorted_once","hash_twice"),),
    "confirm": (("sorted_once","hash_once"),),
}
FIELDS = ("qps", "inclusive_qps", "read_p99", "update_p99", "initial_bytes",
          "final_bytes", "peak_bytes", "flush_count", "flush_cpu_us", "flush_sum_us")


def analyze(data, study, parent):
    plan = data["protocol"]
    cells = list(study.schedule())
    require(plan["cells"] == cells and len(data["data"]) == len(cells), "schedule")
    require(plan["settings"] == CFG and plan["drivers"] == study.drivers()
            and plan["specs"] == {k:sha(suite.spec(k)) for k in "CB"}, "registration")
    first = json.loads(gzip.decompress(parent.read_bytes()))["protocol"]
    builds = plan["binaries"]
    require(builds["parent"] == first["binaries"] and builds["patch"] == sha(HERE/"flush.patch"),
            "parent builds")
    require(all(builds["branches"]["once"][k] != builds["branches"]["twice"][k]
                for k in ("obj", "source")), "identical objects")
    require(set(builds["arms"]) == set(run_single.ARMS) - {"remix","disco"}, "factorial arms")
    for name, branch in builds["arms"].items():
        require(name == branch["rep"] + "_" + branch["branch"], "variant identifier")
        for key, digest in builds["parent"]["arms"]["hash"]["files"].items():
            if not key.startswith("route_"):
                require(branch["files"][key] == digest, "author build")
    for key in ("route_get", "route_mix"):
        require(len({a["files"][key] for a in builds["arms"].values()}) == 4, key)
    rows, pairs, ids, groups = [], [], {}, defaultdict(dict)
    for c, item in zip(cells, data["data"]):
        r, trace = window("memory", c, item, policy="hash")
        key = c["duration"], c["load"], c["read"]
        r["stage"] = c["duration"]
        require(ids.setdefault(key, trace) == trace, "mismatched worker counts or digests")
        rows.append(r)
        groups[key][r["arm"]] = r
    require(len({v[0] for v in ids.values()}) == len(study.SEEDS) == len(groups), "distinct loads")
    for (stage, load, read), group in groups.items():
        for a, b in CONTRASTS[stage]:
            record = dict(stage=stage, load=load, read=read, numerator=a, denominator=b)
            for k in FIELDS:
                record[k] = group[a][k]/group[b][k] if group[b][k] != "" else ""
            pairs.append(record)
    return rows, pairs


def describe(rows, pairs):
    for stage in CONTRASTS:
        for arm in run_single.ARMS:
            g = [r for r in rows if r["stage"] == stage and r["arm"] == arm]
            if g:
                print(stage, arm, *[f"{k}={median(x[k] for x in g)/d:.4f}" for k,d in
                     (("qps",1e6),("inclusive_qps",1e6),("read_p99",1),("update_p99",1),
                      ("flush_cpu_us",1e6),("flush_count",1)) if g[0][k] != ""])
        for a, b in CONTRASTS[stage]:
            g = [r for r in pairs if (r["stage"],r["numerator"],r["denominator"]) == (stage,a,b)]
            if g:
                require(len(g) == 4, "not four pairs")
                for k in ("qps", "inclusive_qps", "flush_cpu_us"):
                    if g[0][k] != "":
                        v = [r[k] for r in g]
                        print(stage, a+"/"+b, k, f"{median(v):.5f} [{min(v):.5f}, {max(v):.5f}]",
                              sum(x>1 for x in v))


def report(study, raw, dest, parent):
    prefix = "confirm_" if study == confirm else ""
    archive = dest/(prefix+"evidence.json.gz")
    data = collect_suite(raw) if raw else json.loads(gzip.decompress(archive.read_bytes()))
    rows, pairs = analyze(data, study, parent)
    if raw:
        dest.mkdir(parents=True, exist_ok=True)
        archive.write_bytes(gzip.compress(json.dumps(data).encode(), mtime=0))
    for name, records in (("windows.csv",rows), ("pairs.csv",pairs)):
        path = dest/(prefix+name)
        if raw:
            path.write_text(table(records))
        else:
            require(path.read_text() == table(records), name)
    describe(rows, pairs)
    return data["protocol"]


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--collect", type=Path)
    p.add_argument("--dest", type=Path, default=HERE)
    p.add_argument("--only", choices=("cross","confirm"))
    p.add_argument("--parent", type=Path, default=HERE.parent/"evidence.json.gz")
    a = p.parse_args()
    studies = {}
    for name, driver, source in (("cross",run_single,"single"), ("confirm",confirm,"confirm")):
        if a.only is None or a.only == name:
            studies[name] = report(driver, a.collect/source if a.collect else None, a.dest, a.parent)
    if len(studies) == 2:
        require(studies["cross"]["binaries"] == studies["confirm"]["binaries"], "relink")
        require(not set(run_single.SEEDS) & set(confirm.SEEDS), "confirmation overlap")

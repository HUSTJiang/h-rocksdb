"""Run in isolation on one physical core or verify the stored raw outputs."""
import argparse
import csv
from datetime import datetime, timezone
import fcntl
import io
import json
from pathlib import Path
from statistics import median
import subprocess as sp
from build_lookup import HERE, require, sha, write

ARMS = ("rebuilt", "packed")
WIDTHS = (12, 16, 17, 19, 24, 30, 31)
SEEDS = (96103, 96121, 96137, 96149, 96157, 96167)


def capture(folder, lock):
    manifest = json.loads((folder/"build.json").read_text())
    for name in ARMS:
        for k,f in (("bench","bench"), ("library","librocksdb.a")):
            require(sha(folder/name/f) == manifest[name][k], f)
    results = dict(build=manifest, start=datetime.now(timezone.utc).isoformat(),
                   seed_order=SEEDS, cpu=2, driver=sha(HERE/"measure.py"), logs=[])
    write(folder/"plan.json", results)
    for i, seed in enumerate(SEEDS):
        with lock.open("a") as stream:
            fcntl.flock(stream, fcntl.LOCK_EX)
            for name in (ARMS if i%2 == 0 else ARMS[::-1]):
                output = sp.check_output(["taskset","-c","2",folder/name/"bench",str(seed)],text=True)
                results["logs"].append([name, output])
                print(name, seed, flush=True)
    write(folder/"result.json", results)
    return results


def check(result):
    builds = result["build"]
    for name in ("build_lookup.py","packed.patch","bench.cc"):
        require(builds[name] == sha(HERE/name), name)
    require(result["driver"] == sha(HERE/"measure.py") and list(result["seed_order"]) == list(SEEDS)
            and result["cpu"] == 2, "protocol")
    require(builds["rebuilt"]["original"] == builds["packed"]["original"] == builds["rebuilt"]["source"]
            and all(builds["rebuilt"][k] != builds["packed"][k] for k in ("object","source","library","bench")),
            "object isolation")
    rows = []
    logs = iter(result["logs"])
    require(len(result["logs"]) == len(SEEDS)*2, "completeness")
    for i, seed in enumerate(SEEDS):
        group = {}
        for arm in (ARMS if i%2 == 0 else ARMS[::-1]):
            name, output = next(logs)
            lines = output.splitlines()
            require(name == arm and len(lines) == 1+len(WIDTHS) and lines[0] == "checks 579688", arm)
            for width, line in zip(WIDTHS,lines[1:]):
                sid, size, count, total, memory, ns = map(int,line.split())
                require(sid == seed and size == width and count == 4*2**20 and ns > 0, "record")
                require(group.setdefault(size,(total,memory)) == (total,memory), "different lookup results")
                rows.append(dict(seed=sid, width=size, arm=arm, count=count, checksum=total,
                                 bytes=memory, ns=ns, ns_per_probe=ns/count))
    for width in WIDTHS:
        g = [r for r in rows if r["width"]==width]
        d = {(r["seed"],r["arm"]):r["ns_per_probe"] for r in g}
        ratios = [d[s,"rebuilt"]/d[s,"packed"] for s in SEEDS]
        print(width, *[f"{median(d[s,a] for s in SEEDS):.2f}" for a in ARMS],
              f"{median(ratios):.3f} [{min(ratios):.3f},{max(ratios):.3f}]")
    out = io.StringIO()
    writer = csv.DictWriter(out, fieldnames=rows[0], lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
    return out.getvalue()


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--lib", type=Path)
    p.add_argument("--lock", type=Path, default=Path("build/route-measure-dec12.lock"))
    p.add_argument("--dest", type=Path, default=HERE)
    a = p.parse_args()
    raw, table = a.dest/"raw.json", a.dest/"probes.csv"
    if a.lib:
        data = capture(a.lib, a.lock)
        values = check(data)
        a.dest.mkdir(exist_ok=True, parents=True)
        write(raw, data)
        table.write_text(values)
    else:
        require(table.read_text() == check(json.loads(raw.read_text())), "probe timings")

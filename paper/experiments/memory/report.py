"""Verify the unchanged-file control and reproduce both CSVs without a DB."""
import argparse
import csv
import io
import json
from pathlib import Path
import re
from statistics import median
from run import HERE, OPS, LOADS, READS, read_json, sha, schedule
from native_large import statistic


def require(value, message):
    if not value:
        raise ValueError(message)


def compact(rows):
    dest = io.StringIO()
    out = csv.DictWriter(dest, fieldnames=list(rows[0]), lineterminator="\n")
    out.writeheader()
    out.writerows(rows)
    return dest.getvalue()


def collect(folder):
    plan = read_json(folder/"protocol.json")
    rows = []
    for i in range(len(plan["schedule"])):
        r = read_json(folder/f"{i:02}"/"result.json")
        args = r["argv"]["command"]
        db = next(s.split("=",1)[1] for s in args if s.startswith("--db="))
        r["stdout"] = r["stdout"].replace(db, "{db}")
        args[3] = Path(args[3]).name
        r["argv"]["command"] = [s.replace(db,"{db}") for s in args]
        rows.append(r)
    for name in ("binaries","source"):
        del plan[name]
    return dict(protocol=plan, trials=rows)


def examine(cell, trial, fixture):
    args = trial["argv"]["command"]
    expected = dict(fixture["flags"], db="{db}", seed=cell["load"], num=10_000_000, key_size=32,
                    value_size=256, cache_size=0, block_restart_interval=fixture["restart"],
                    benchmarks="readrandom", use_existing_db=1, threads=8, reads=OPS//8,
                    paper_read_seed=cell["read"])
    cmd = ["taskset", "-c", "0-7", cell["engine"]+"_db_bench"] + [f"--{k}={v}" for k,v in expected.items()]
    require(args == cmd and trial["cpu"] == "0-7", "reader / flags")
    require(trial["input"] == cell and trial["peak"] > 0, "schedule")
    require(trial["events"]["oom_kill"] == trial["events"]["oom"] == 0, "memory")
    require(all(trial[k] == fixture[k] for k in ("sst_bytes","files")), "fixture")
    require(re.fullmatch("[0-9a-f]{64}", trial["sst_sha256"]), "SST fingerprint")
    log = trial["stdout"]
    qps, sec, n, end = statistic(log, "readrandom")
    tail = float(re.search(r"Percentiles:[^\n]*? P99: ([\d.]+)", log[end:])[1])
    metrics = trial["metrics"]
    require(n == OPS and qps == metrics["qps"] and sec == metrics["seconds"]
            and tail == metrics["p99_us"] and sec > 0, "db_bench measurement")
    require(metrics["warm_bytes"] >= .99*trial["sst_bytes"] and metrics["warm_seconds"]>0, "priming")
    audit = [f"point_audit tid={i} found={n//8} reads={n//8} bytes={288*(n//8)}" for i in range(8)]
    require(trial["worker_audit"] == audit and all(line in log for line in audit), "reads")
    phase, = re.findall(r"^phase=readrandom bytes=(\d+) major=(\d+) minor=(\d+) user_us=(\d+) sys_us=(\d+)$", log, re.M)
    size, major, minor, user, kernel = map(int, phase)
    return dict(**cell, qps=qps, seconds=sec, p99_us=tail,
                read_bytes=size, bytes_per_get=size/n, major=major, minor=minor,
                cpu_ns_per_get=(user+kernel)*1000/n, user_us=user, sys_us=kernel,
                warm_bytes=metrics["warm_bytes"], warm_seconds=metrics["warm_seconds"],
                peak=trial["peak"], sst_bytes=trial["sst_bytes"], files=trial["files"],
                sst_sha256=trial["sst_sha256"])


def summarize(data, check_published=True):
    p = data["protocol"]
    cells = list(schedule())
    require(p["schedule"] == cells and not p["smoke"] and len(data["trials"]) == len(cells) == 24,
            "incomplete control")
    require(p["runner"] == sha(HERE/"run.py") and p["build"]["counters"] == sha(HERE/"counters.h"),
            "source mismatch")
    original = read_json(HERE.parent/"point/native-build.json")["sources"]
    for name in ("route","upstream"):
        require(p["build"][name]["audited"] == original[name]["audited_tool_sha256"], "reader sources")
    with (HERE.parent/"tuning/results/large_memory_pairs.csv").open() as f:
        old = {int(r["load"]):r for r in csv.DictReader(f) if r["budget_mib"] == "4096"}
    windows, files = [], {}
    for cell, trial in zip(cells, data["trials"]):
        name = cell["engine"]
        load = cell["load"]
        fixture = p["fixtures"]["m4096-{engine}-s{load}".format(**cell)]
        require(fixture["restart"] == (4 if name=="route" else 16), "restart")
        if check_published:
            for field in ("sst_bytes","files"):
                require(fixture[field] == int(old[load][name+"_"+field]), "parent fixture")
        windows.append(examine(cell, trial, fixture))
        digest = trial["sst_sha256"]
        require(files.setdefault((load,name),digest)==digest, "file drift between budgets")
    require(len(set(files.values())) == 6, "repeated data")
    pairs = []
    for cap in (1024,2048,3072,4096):
        for load, read in zip(LOADS,READS):
            arms = {r["engine"]:r for r in windows if (r["load"],r["budget_mib"])==(load,cap)}
            pair = dict(load=load, read=read, budget_mib=cap, ops=OPS)
            for key in ("qps","p99_us","bytes_per_get","cpu_ns_per_get","major"):
                for e in ("route","upstream"):
                    pair[e+"_"+key] = arms[e][key]
            pair["ratio"] = pair["route_qps"]/pair["upstream_qps"]
            pairs.append(pair)
    return windows, pairs


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--collect", type=Path, help="New run. Independently generated SSTs can have different byte counts.")
    parser.add_argument("--dest", type=Path, help="Write evidence in a fresh folder")
    args = parser.parse_args()
    evidence = collect(args.collect) if args.collect else read_json(HERE/"evidence.json")
    windows, pairs = summarize(evidence, check_published=not args.collect)
    if args.dest:
        args.dest.mkdir(parents=True)
        (args.dest/"evidence.json").write_text(json.dumps(evidence,indent=2)+"\n")
    for name, rows in (("windows.csv", windows), ("pairs.csv", pairs)):
        table = compact(rows)
        if args.dest:
            (args.dest/name).write_text(table)
        else:
            require(table == (HERE/name).read_text(), name)
    for cap in (1024,2048,3072,4096):
        ratio = [r["ratio"] for r in pairs if r["budget_mib"]==cap]
        print(f"Same files, {cap} MiB: {median(ratio):.3f} [{min(ratio):.3f}, {max(ratio):.3f}]")

"""Recompute YCSB D/E/F measurements from the archived logs and reference traces."""
import argparse
import csv
import hashlib
import io
import json
from pathlib import Path
import re
from statistics import median

from suite import CONFIG, ENGINES, ENV, EXPECTED, OPS, SEEDS, require, schedule, sha, spec, write

HERE = Path(__file__).resolve().parent
COUNTS = ("reads", "scans", "inserts", "rmws", "rows", "requested", "latest", "new_reads")
MILLION = 1_000_000


def digest(text):
    return hashlib.sha256(text.encode()).hexdigest()


def read(path):
    return json.loads(path.read_text())


def collect_arm(root):
    arm = read(root / "complete.json")
    for phase in ("load", "run"):
        arm[phase] = (root / (phase + ".log")).read_text()
        arm[phase + "_inventory"] = read(root / (phase + ".inventory.json"))
    return arm


def collect(raw):
    protocol = read(raw / "protocol.json")
    arms = [collect_arm(raw / cell["tag"]) for cell in protocol["cells"]]
    return dict(protocol=protocol, data=arms)


def check_protocol(plan, replay):
    require(plan["settings"] == CONFIG and plan["environment"] == ENV, "settings")
    require(plan["cells"] == schedule(SEEDS, OPS), "order, counts or seeds")
    require(plan["runner_sha256"] == sha(HERE / "suite.py"), "runner")
    require(plan["common_sha256"] == sha(HERE.parent / "peers/run.py"), "common runner")
    require(plan["specs"] == {m: sha(spec(m)) for m in "CDEF"}, "specs")
    build = plan["build"]
    original = build["loaded_with"]
    require(original["peer"]["author_commit"] == "a2c6e0fa6c1c2ab12c590a5dceef98265d3006b6",
            "peer implementation")
    reference = read(HERE.parent / "peers/evidence.json")["protocol"]["build"]
    require(original["libraries"] == reference["libraries"] and original["sources"] == reference["sources"],
            "library or point source mismatch")
    require(build["adapter_inputs"]["core_workload.o"] == replay["generator_sha256"], "generator")
    for p in ("rocks_adapter.cc", "disco.so"):
        require(build["adapter_inputs"][p] == original["files"][p], "point adapter")
    for source, folder in ((build, HERE), (original, HERE.parent), (replay, HERE)):
        for p, expected in source["sources"].items():
            require(sha(folder / p) == expected, "source " + p)
    require(set(replay["traces"]) == {f"{mix}-{load}" for mix in OPS for load, _ in SEEDS},
            "replayed stream identifiers")
    require(len(set(t["digest"] for t in replay["traces"].values())) == len(OPS) * len(SEEDS),
            "repeated transaction stream")


def check_inventory(state, meta, engine):
    require(digest(json.dumps(state, indent=2) + "\n") == meta["inventory_sha256"], "inventory digest")
    require(sum(x["bytes"] for x in state.values()) == meta["immutable_bytes"] > 0, "storage bytes")
    suffixes = {Path(p).suffix for p in state}
    if engine in ("route", "upstream"):
        require(suffixes == {".sst"}, "RocksDB files")
    else:
        require({".btx", ".remix"} <= suffixes, "peer files")
        for p, f in state.items():
            if p.endswith(".remix"):
                require(f["runs"] > 0 and f["keys"] > 0 and f["tags"] == 1 and
                        f["dbits"] == int(engine == "disco"), "index configuration")


def phase(log, name, ops):
    fields = [*COUNTS, "digest", "ns", "drained_ns"]
    pattern = "^" + name + "".join(rf" {k}=(\d+)" for k in fields) + "$"
    rows = re.findall(pattern, log, re.M)
    require(len(rows) == 1, "missing or repeated " + name)
    row = dict(zip(fields, map(int, rows[0])))
    require(sum(row[k] for k in COUNTS[:4]) == ops and 0 < row["ns"] <= row["drained_ns"], name)
    return row


def latency(log, key, count):
    matches = re.findall(rf"^{key} histogram (.*)$", log, re.M)
    require(count > 0 and len(matches) == 1, "histogram")
    hist = [tuple(map(int, item.split(":"))) for item in matches[0].split()]
    require(sum(n for i, n in hist) == count and
            sorted(set(i for i, n in hist)) == [i for i, n in hist] and
            all(0 <= i <= MILLION and n > 0 for i, n in hist), "histogram totals")
    def quantile(permille):
        total = 0
        for us, n in hist:
            total += n
            if total * 1000 >= permille * count:
                require(us < MILLION, "quantile beyond histogram range")
                return us
    return dict(p50_us=quantile(500), p99_us=quantile(990), p99_9_us=quantile(999),
                over_1999_us=sum(n for us, n in hist if us > 1999),
                over_999999_us=sum(n for us, n in hist if us == MILLION))


def window(arm, cell, trace):
    require(cell == arm["cell"], "cell mismatch")
    engine, mix = cell["engine"], cell["workload"]
    meta = arm["metadata"]
    for p in ("load", "run"):
        m = meta[p]
        log = arm[p]
        require(m["status"] == 0 and digest(log) == m["log_sha256"], "log integrity")
        require(not int(m["memory_events"]["oom_kill"]) and not int(m["memory_events"]["oom"]), "OOM")
        require(log.count(EXPECTED[engine]) == (1 if p == "load" else 2), "adapter banner")
        if engine in ("disco", "remix"):
            require("drained=1 mt_bytes=0" in log, "drain")
        require(f"oracle={arm['oracle']} rows={CONFIG['records']}\n" in log, "initial row hash")
        check_inventory(arm[p + "_inventory"], m, engine)
    log = arm["run"]
    warm = phase(log, "warm", CONFIG["warm"])
    require(warm["reads"] == CONFIG["warm"] and not warm["new_reads"], "warmup")
    timed = phase(log, "timed", cell["ops"])
    match = re.search(r"^verified=(\d+) final_hash=(\d+)$", log, re.M)
    require(match and int(match[1]) == CONFIG["records"] + timed["inserts"], "reopen row count")
    measurements = {k: timed[k] for k in (*COUNTS, "digest")}
    require(dict(measurements, oracle=int(arm["oracle"]), final_hash=int(match[2])) == trace,
            "operation counts, checksums, frontier or ordered row counts disagree with reference")
    if mix == "D":
        require(timed["reads"] and timed["inserts"] and timed["new_reads"] and timed["latest"]
                and not timed["rmws"] and not timed["scans"], "latest")
    elif mix == "E":
        require(timed["inserts"] and 0 < timed["scans"] <= timed["rows"] <= timed["requested"] <=
                100 * timed["scans"] and not timed["rmws"] and not timed["reads"], "short ranges")
    else:
        require(mix == "F" and timed["reads"] and timed["rmws"] and not timed["scans"] and
                not timed["inserts"], "read-modify-write")
    left = latency(log, "read", timed["reads"] + timed["scans"])
    right = latency(log, "write", timed["rmws"] + timed["inserts"])
    return dict(engine=engine, workload=mix, load=cell["load"], read=cell["read"],
                position=cell["position"], ops=cell["ops"], seconds=timed["ns"] / 1e9,
                drained_seconds=timed["drained_ns"] / 1e9, qps=cell["ops"] * 1e9 / timed["ns"],
                drained_qps=cell["ops"] * 1e9 / timed["drained_ns"], **measurements, **left,
                **{"update_" + k: v for k, v in right.items()}, warm_digest=warm["digest"],
                verified=int(match[1]), final_hash=int(match[2]),
                initial_bytes=meta["load"]["immutable_bytes"], final_bytes=meta["run"]["immutable_bytes"],
                peak_bytes=meta["run"]["peak"])


def summarize(evidence, replay):
    plan = evidence["protocol"]
    check_protocol(plan, replay)
    require(len(evidence["data"]) == len(plan["cells"]), "missing arm")
    windows = []
    for cell, arm in zip(plan["cells"], evidence["data"]):
        trace = replay["traces"][f"{cell['workload']}-{cell['load']}"]
        windows.append(window(arm, cell, trace))
    require(len({w["warm_digest"] for w in windows}) == 1, "warmup mismatch")
    pairs = []
    for mix in OPS:
        for load, request in SEEDS:
            group = {r["engine"]: r for r in windows if r["workload"] == mix and r["load"] == load}
            pair = dict(workload=mix, load=load, read=request, ops=OPS[mix])
            for name in ("qps", "drained_qps", "p99_us", "update_p99_us"):
                pair.update({e + "_" + name: group[e][name] for e in ENGINES})
            for prefix in ("", "drained_"):
                rates = {e: group[e][prefix + "qps"] for e in ENGINES}
                pair.update({prefix + "route_" + e: rates["route"] / rates[e] for e in ENGINES[1:]})
            pairs.append(pair)
    return windows, pairs


def table(rows):
    buf = io.StringIO()
    writer = csv.DictWriter(buf, fieldnames=list(rows[0]), lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
    return buf.getvalue()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--raw", type=Path, help="Output of suite.py")
    parser.add_argument("--out", type=Path, help="Write a fresh archive from raw outputs")
    parser.add_argument("--replay", type=Path, default=HERE / "replay.json")
    args = parser.parse_args()
    if bool(args.raw) != bool(args.out):
        parser.error("--raw and --out must be supplied together")
    evidence = collect(args.raw) if args.raw else read(HERE / "evidence.json")
    windows, pairs = summarize(evidence, read(args.replay))
    if args.out:
        args.out.mkdir(parents=True, exist_ok=True)
        write(args.out / "evidence.json", evidence)
    for name, rows in [("windows.csv", windows), ("pairs.csv", pairs)]:
        if args.out:
            with (args.out / name).open("x", newline="") as f:
                f.write(table(rows))
        else:
            require((HERE / name).read_bytes() == table(rows).encode(), name)
    print(f"Verified {len(windows)} fresh D/E/F databases, {sum(r['ops'] for r in windows)} transactions")
    for mix in OPS:
        group = [r for r in pairs if r["workload"] == mix]
        for prefix in ("", "drained_"):
            for peer in ENGINES[1:]:
                ratios = [r[prefix + "route_" + peer] for r in group]
                print(f"{mix} {prefix}route_{peer} {median(ratios):.3f} "
                      f"[{min(ratios):.3f}, {max(ratios):.3f}] wins={sum(x > 1 for x in ratios)}/4")


if __name__ == "__main__":
    main()

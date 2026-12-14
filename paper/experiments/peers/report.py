"""Recheck all workers and latency histograms before making the paired tables."""
import argparse
import csv
import hashlib
import json
from pathlib import Path
import re

from run import ENGINES, EXPECTED, SEEDS, SETTINGS, require, sha, write


def collect(directory):
    protocol = json.loads((directory / "protocol.json").read_text())
    data = []
    for cell in protocol["cells"]:
        root = directory / cell["tag"]
        arm = json.loads((root / "complete.json").read_text())
        inventory = root / "inventory.json"
        require(sha(inventory) == arm["stable_inventory_sha256"], inventory)
        arm["immutable_bytes"] = sum(row["bytes"] for row in json.loads(inventory.read_text()).values())
        for phase in ("load", "run"):
            arm[phase] = (root / (phase + ".log")).read_text()
        data.append(arm)
    return dict(protocol=protocol, data=data)


def histogram(log, name, expected):
    """Return nonempty ceiling-microsecond bins and counts for a C phase."""
    match = re.search(rf"^{name} reads=(\d+) ns=(\d+) histogram (.*)$", log, re.M)
    require(match and int(match[1]) == expected and int(match[2]) > 0, "operation count")
    hist = [tuple(map(int, token.split(":"))) for token in match[3].split()]
    require(sum(n for i, n in hist) == expected and sorted(set(i for i, n in hist)) == [i for i, n in hist]
            and all(0 <= i <= 2000 and n > 0 for i, n in hist), "histogram")
    return hist


def phase(log, name, count):
    rows = re.findall(rf"^{name} worker=(\d+) reads=(\d+) digest=(\d+)$", log, re.M)
    require([(int(i), int(n)) for i, n, h in rows] ==
            [(i, count // 8) for i in range(8)], "missing worker")
    hist = histogram(log, name, count)
    ns = int(re.search(rf"^{name} reads=\d+ ns=(\d+) histogram ", log, re.M)[1])
    cumulative = 0
    for p99, n in hist:
        cumulative += n
        if cumulative * 100 >= 99 * count:
            break
    require(p99 < 2000, "censored P99")
    return ns, p99, rows


def summarize(evidence):
    protocol = evidence["protocol"]
    cfg = protocol["settings"]
    require(cfg == SETTINGS, "only full-size windows can enter the report")
    require(len(evidence["data"]) == len(protocol["cells"]) == 4 * len(SEEDS), "incomplete run")
    windows = []
    traces = {}
    for c, arm in zip(protocol["cells"], evidence["data"]):
        engine, key = c["engine"], (c["load"], c["read"])
        require(c == arm["cell"] and key in SEEDS and engine in ENGINES, c)
        for name in ("load", "run"):
            s = arm["metadata"][name]
            require(s["status"] == 0 and int(s["memory_events"]["oom_kill"]) == 0, c)
            require(hashlib.sha256(arm[name].encode()).hexdigest() == s["log_sha256"], c)
            require(EXPECTED[engine] in arm[name] and
                    f"oracle={arm['oracle']} rows={cfg['records']}\n" in arm[name], c)
        require(f"verified={cfg['records']}\n" in arm["run"], c)
        _, _, warm = phase(arm["run"], "warm", cfg["warm"])
        ns, p99, timed = phase(arm["run"], "timed", cfg["ops"])
        trace = (arm["oracle"], warm, timed)
        require(traces.setdefault(key, trace) == trace, "worker or value mismatch")
        windows.append(dict(engine=engine, load=c["load"], read=c["read"], position=c["position"],
                            ops=cfg["ops"], seconds=ns / 1e9, qps=cfg["ops"] * 1e9 / ns, p99_us=p99,
                            immutable_bytes=arm["immutable_bytes"], peak_bytes=arm["metadata"]["run"]["peak"]))
    require(len({t[0] for t in traces.values()}) == len(SEEDS), "duplicate payload seed")
    require(len({row[2] for t in traces.values() for row in t[2]}) == 8 * len(SEEDS),
            "duplicate timed request stream")
    pairs = []
    for i, (load, read) in enumerate(SEEDS):
        group = {r["engine"]: r for r in windows if (r["load"], r["read"]) == (load, read)}
        require(list(group) == list(ENGINES[i:] + ENGINES[:i]) and
                [r["position"] for r in group.values()] == [1, 2, 3, 4], "execution order")
        pair = dict(load=load, read=read, ops=cfg["ops"])
        for name in ("qps", "p99_us"):
            pair.update({e + "_" + name: group[e][name] for e in ENGINES})
        pair.update({"route_" + e: group["route"]["qps"] / group[e]["qps"] for e in ENGINES[1:]})
        pairs.append(pair)
    return windows, pairs


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--raw", type=Path, help="directory from run.py")
    source.add_argument("--evidence", type=Path, help="archived evidence.json")
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    evidence = collect(args.raw) if args.raw else json.loads(args.evidence.read_text())
    windows, pairs = summarize(evidence)
    args.out.mkdir(parents=True, exist_ok=True)
    if args.raw:
        write(args.out / "evidence.json", evidence)
    for name, rows in [("windows.csv", windows), ("pairs.csv", pairs)]:
        with (args.out / name).open("x", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=list(rows[0]), lineterminator="\n")
            writer.writeheader()
            writer.writerows(rows)


if __name__ == "__main__":
    main()

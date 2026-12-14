"""Audit the mixed-workload streams and make foreground and drained tables."""
import argparse
import csv
import hashlib
import json
from pathlib import Path
import re

from suite import ENGINES, EXPECTED, OPS, SEEDS, SETTINGS, require, schedule, sha, write


def collect(raw):
    protocol = json.loads((raw / "protocol.json").read_text())
    data = []
    for cell in protocol["cells"]:
        root = raw / cell["tag"]
        arm = json.loads((root / "complete.json").read_text())
        for name in ("load", "run"):
            file = root / (name + ".inventory.json")
            require(sha(file) == arm["metadata"][name]["inventory_sha256"], file)
            arm[name] = (root / (name + ".log")).read_text()
        data.append(arm)
    return dict(protocol=protocol, data=data)


def client_output(log, engine):
    # The raw file combines buffered stdout with unbuffered adapter stderr.
    # The second open can print its banner in the middle of a histogram bin.
    # Match both complete adapter strings before rejoining the stdout bytes.
    banner = EXPECTED[engine]
    if engine in ("route", "upstream"):
        banner += " wb_mib=4 wal=1 sync=0"
    banner += "\n"
    require(log.startswith(banner) and log.count(banner) == 2, "open and reopen banners")
    return log.replace(banner, "")


def histogram(log, name, expected):
    """Return nonempty read or write bins after client_output removes the banners."""
    match = re.search(rf"^{name} histogram (.*)$", log, re.M)
    require(match and expected > 0, "latency data")
    hist = [tuple(map(int, token.split(":"))) for token in match[1].split()]
    require(sum(n for i, n in hist) == expected and
            sorted(set(i for i, n in hist)) == [i for i, n in hist] and
            all(0 <= i <= 2000 and n > 0 for i, n in hist), "histogram")
    return hist


def latency(log, name, expected):
    hist = histogram(log, name, expected)
    cumulative = 0
    for p99, n in hist:
        cumulative += n
        if cumulative * 100 >= 99 * expected:
            return p99, hist[-1][1] if hist[-1][0] == 2000 else 0


def phase(log, name, count):
    totals = re.search(rf"^{name} reads=(\d+) writes=(\d+) ns=(\d+) drained_ns=(\d+)$", log, re.M)
    require(totals, "missing phase data")
    reads, writes, ns, drained_ns = map(int, totals.groups())
    require(reads + writes == count and 0 < ns <= drained_ns, "phase counts or clocks")
    pattern = rf"^{name} worker=(\d+) reads=(\d+) writes=(\d+) digest=(\d+) overlap=(\d+)$"
    workers = [tuple(map(int, r)) for r in re.findall(pattern, log, re.M)]
    require([r[0] for r in workers] == list(range(8)) and
            all(r[1] + r[2] == count // 8 and r[4] <= r[1] for r in workers) and
            sum(r[1] for r in workers) == reads and sum(r[2] for r in workers) == writes,
            "per-worker count")
    overlaps = sum(r[4] for r in workers)
    if name == "warm":
        require(writes == overlaps == 0, "warm read-only")
    return reads, writes, ns, drained_ns, overlaps, tuple(r[:4] for r in workers)


def summarize(evidence):
    protocol = evidence["protocol"]
    cfg = protocol["settings"]
    cells = schedule(SEEDS, OPS)
    require(cfg == dict(SETTINGS, ops=OPS) and protocol["cells"] == cells and
            len(evidence["data"]) == len(cells), "unexpected experimental design")
    windows, traces, fixtures = [], {}, {}
    for cell, arm in zip(cells, evidence["data"]):
        engine, mix = cell["engine"], cell["workload"]
        key = mix, cell["load"], cell["read"]
        require(cell == arm["cell"], cell)
        for phase_name in ("load", "run"):
            info, text = arm["metadata"][phase_name], arm[phase_name]
            require(info["status"] == 0 and int(info["memory_events"]["oom_kill"]) == 0, cell)
            require(hashlib.sha256(text.encode()).hexdigest() == info["log_sha256"], cell)
            require(EXPECTED[engine] in text and f"oracle={arm['oracle']} rows={cfg['records']}\n" in text, cell)
            if engine in ("disco", "remix"):
                require("drained=1 mt_bytes=0" in text, cell)
        log = client_output(arm["run"], engine)
        require(f"verified={cfg['records']}\n" in log, cell)
        warm = phase(log, "warm", cfg["warm"])[-1]
        reads, updates, ns, drained, overlaps, timed = phase(log, "timed", cell["ops"])
        require(abs(updates / cell["ops"] - {"A": .5, "B": .05}[mix]) < .01, "mix mismatch")
        require(fixtures.setdefault(cell["load"], arm["oracle"]) == arm["oracle"], "load mismatch")
        require(traces.setdefault(key, (warm, timed)) == (warm, timed), "worker stream mismatch")
        read_p99, read_tail = latency(log, "read", reads)
        update_p99, update_tail = latency(log, "write", updates)
        windows.append(dict(engine=engine, workload=mix, load=cell["load"], read=cell["read"],
                            position=cell["position"], ops=cell["ops"], reads=reads, updates=updates,
                            seconds=ns / 1e9, drained_seconds=drained / 1e9, qps=cell["ops"] * 1e9 / ns,
                            drained_qps=cell["ops"] * 1e9 / drained, p99_us=read_p99,
                            update_p99_us=update_p99, overlap_reads=overlaps,
                            read_censored=int(read_p99 == 2000), update_censored=int(update_p99 == 2000),
                            reads_over_1999_us=read_tail, updates_over_1999_us=update_tail,
                            initial_bytes=arm["metadata"]["load"]["immutable_bytes"],
                            final_bytes=arm["metadata"]["run"]["immutable_bytes"],
                            peak_bytes=arm["metadata"]["run"]["peak"]))
    require(len(set(fixtures.values())) == len(SEEDS), "repeated initial payload")
    require(len({r[3] for _, timed in traces.values() for r in timed}) == len(SEEDS) * 2 * 8,
            "duplicate timed trace")
    pairs = []
    for mix in ("B", "A"):
        for load, read in SEEDS:
            group = {r["engine"]: r for r in windows if r["workload"] == mix and r["load"] == load}
            pair = dict(workload=mix, load=load, read=read, ops=OPS[mix])
            for name in ("qps", "drained_qps", "p99_us", "update_p99_us"):
                pair.update({e + "_" + name: group[e][name] for e in ENGINES})
            for prefix in ("", "drained_"):
                rates = {e: group[e][prefix + "qps"] for e in ENGINES}
                pair.update({prefix + "route_" + e: rates["route"] / rates[e] for e in ENGINES[1:]})
            pairs.append(pair)
    return windows, pairs


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    inputs = parser.add_mutually_exclusive_group(required=True)
    inputs.add_argument("--raw", type=Path)
    inputs.add_argument("--evidence", type=Path)
    parser.add_argument("--out", required=True, type=Path)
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

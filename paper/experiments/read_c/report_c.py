"""Recompute all matched full-value YCSB C block-size observations offline."""
import argparse
import copy
import csv
import gzip
import hashlib
import io
import json
from pathlib import Path
from statistics import median

from execute_c import HERE, BASE, ARMS, SEEDS, SETTINGS, require, validate
from report import EXPECTED, collect as peer_collect, histogram, phase


def digest(s):
    return hashlib.sha256(s.encode()).hexdigest()


def collect(raw):
    evidence = peer_collect(raw)
    for arm in evidence["data"]:
        c = arm["cell"]
        directory = raw / c["tag"]
        arm["inventory"] = json.loads((directory / "inventory.json").read_text())
        for action in ("load", "run"):
            argv = json.loads((directory / (action + ".args.json")).read_text())
            require(Path(argv[2]) == directory / "db" and
                    Path(argv[3]) == BASE / "ycsb/compact/workloadc.spec", "path")
            arm[action + "_command"] = [Path(argv[0]).name, argv[1], c["tag"] + "/db",
                                       Path(argv[3]).name, *argv[4:]]
    return evidence


def compare_inputs(plan, measured):
    validate(plan)
    reference = json.loads((BASE / "peers/evidence.json").read_text())["protocol"]
    require(reference["settings"] == plan["settings"] and
            reference["environment"] == plan["environment"], "different C protocol")
    for field in (("ycsb", "sources", "compiler", "libraries") if measured else ("ycsb", "sources")):
        require(reference["build"][field] == plan["build"][field], "different " + field)
    for name, sha in reference["build"]["files"].items():
        if measured and name != "route_get":
            require(plan["build"]["files"][name] == sha, "different C object or peer")
    if measured:
        # The recorded trial reused the parameterized adapter from the first
        # tuning study. A rebuild may have different executable digests.
        with gzip.open(BASE / "targeted/evidence.json.gz", "rt") as f:
            trial = json.load(f)["protocol"]["build"]
        require(plan["candidate"] == trial["adapter"] and plan["adapter_object"] == trial["obj"]
                and plan["build"] == trial["mixed"]["loaded_with"], "candidate identity")


def inventory(arm):
    files = arm["inventory"]
    require(digest(json.dumps(files, indent=2) + "\n") == arm["stable_inventory_sha256"],
            "immutable file digest")
    total = sum(f["bytes"] for f in files.values())
    require(total == arm["immutable_bytes"] > 0, "immutable file size")
    suffixes = {Path(p).suffix for p in files}
    engine = arm["cell"]["engine"]
    if engine == "route":
        require(suffixes == {".sst"}, "SST inventory")
    else:
        require({".btx", ".remix"} <= suffixes, "author files")
        for p, f in files.items():
            if p.endswith(".remix"):
                require(f["runs"] > 0 and f["keys"] and f["tags"] == 1 and
                        f["dbits"] == int(engine == "disco"), "index flags")
    return total


def quantiles(bins, count):
    def rank(permille):
        cumulative = 0
        for us, n in bins:
            cumulative += n
            if cumulative * 1000 >= permille * count:
                require(us < 2000, "censored quantile")
                return us
    return dict(p50_us=rank(500), p95_us=rank(950), p99_us=rank(990), p99_9_us=rank(999),
                over_1999_us=sum(n for us, n in bins if us == 2000))


def window(c, arm):
    require(c == arm["cell"], "schedule mismatch")
    engine, variant = c["engine"], c["variant"]
    cfg = SETTINGS
    for name in ("load", "run"):
        log = arm[name]
        meta = arm["metadata"][name]
        require(digest(log) == meta["log_sha256"] and meta["status"] == 0, "phase status")
        require(not any(int(meta["memory_events"][k]) for k in ("oom", "oom_kill")), "OOM")
        require(log.count(EXPECTED[engine]) == 1 and
                f"oracle={arm['oracle']} rows={cfg['records']}\n" in log, "load or read validation")
        if engine == "route":
            block = 1024 if variant == "block1k" else 4096
            require(log.count(f"trial={variant} block={block} restart=4 bloom=0 pipe=0\n") == 1,
                    "block or restart")
        elif name == "load":
            require("drained=1 mt_bytes=0" in log, "author drain")
        require(arm[name + "_command"] == [engine + "_get", name, c["tag"] + "/db", "workloadc.spec",
                *map(str, (cfg["records"], c["load"], c["read"], cfg["warm"], cfg["ops"]))],
                "client command")
    log = arm["run"]
    require(f"verified={cfg['records']}\n" in log, "final audit")
    _, _, warm = phase(log, "warm", cfg["warm"])
    ns, p99, timed = phase(log, "timed", cfg["ops"])
    q = quantiles(histogram(log, "timed", cfg["ops"]), cfg["ops"])
    require(q["p99_us"] == p99, "P99")
    row = dict(load=c["load"], read=c["read"], variant=variant, position=c["position"],
               ops=cfg["ops"], seconds=ns/1e9, qps=cfg["ops"]*1e9/ns,
               **q, immutable_bytes=inventory(arm), peak_bytes=arm["metadata"]["run"]["peak"])
    return row, (arm["oracle"], warm, timed)


def summarize(evidence, measured=True):
    plan = evidence["protocol"]
    compare_inputs(plan, measured)
    require(len(plan["cells"]) == len(evidence["data"]) == len(SEEDS) * len(ARMS), "incomplete")
    windows, traces = [], {}
    for c, arm in zip(plan["cells"], evidence["data"]):
        row, trace = window(c, arm)
        require(traces.setdefault(c["load"], trace) == trace, "worker or oracle mismatch")
        windows.append(row)
    require(len({t[0] for t in traces.values()}) == len(SEEDS), "repeated load")
    require(len({r[2] for t in traces.values() for r in t[2]}) == len(SEEDS)*SETTINGS["threads"],
            "repeated request stream")
    pairs = []
    for load, read in SEEDS:
        g = {w["variant"]: w for w in windows if w["load"] == load}
        require(set(g) == set(ARMS), "missing arm")
        pair = dict(load=load, read=read, ops=SETTINGS["ops"])
        for col in ("qps", "p99_us", "immutable_bytes"):
            pair.update({arm + "_" + col: g[arm][col] for arm in ARMS})
        for variant in ("control", "block1k"):
            for other in ("control", "remix", "disco"):
                if variant != other:
                    pair[variant + "_" + other] = g[variant]["qps"] / g[other]["qps"]
        pair["block1k_control_bytes"] = g["block1k"]["immutable_bytes"] / g["control"]["immutable_bytes"]
        pairs.append(pair)
    return windows, pairs


def table(rows):
    buf = io.StringIO()
    writer = csv.DictWriter(buf, fieldnames=rows[0].keys(), lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
    return buf.getvalue()


def negative_tests(evidence):
    for old, new, reason in [("restart=4", "restart=1", "block or restart"),
                             ("timed worker=0", "timed worker=9", "missing worker"),
                             ("verified=1000000", "verified=999999", "final audit")]:
        arm = copy.deepcopy(evidence["data"][0])
        require(old in arm["run"], "mutation")
        arm["run"] = arm["run"].replace(old, new)
        arm["metadata"]["run"]["log_sha256"] = digest(arm["run"])
        try:
            window(arm["cell"], arm)
        except ValueError as err:
            require(reason in str(err), str(err))
        else:
            raise RuntimeError("accepted invalid " + old)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--raw", type=Path)
    parser.add_argument("--out", type=Path)
    args = parser.parse_args()
    if bool(args.raw) != bool(args.out):
        parser.error("pass both --raw and --out")
    if args.raw:
        evidence = collect(args.raw.resolve())
    else:
        with gzip.open(HERE / "evidence.json.gz", "rt") as f:
            evidence = json.load(f)
    windows, pairs = summarize(evidence, measured=not args.raw)
    negative_tests(evidence)
    if args.out:
        args.out.mkdir(parents=True, exist_ok=True)
        with (args.out / "evidence.json.gz").open("xb") as f:
            f.write(gzip.compress((json.dumps(evidence, indent=2) + "\n").encode(), mtime=0))
    for name, rows in (("windows.csv", windows), ("pairs.csv", pairs)):
        if args.out:
            with (args.out / name).open("xb") as f:
                f.write(table(rows).encode())
        else:
            require((HERE / name).read_bytes() == table(rows).encode(), name)
    print("Verified 16 independent loads, 256,000,000 C reads and 3 rejection tests.")
    for key in ("block1k_control", "control_remix", "control_disco", "block1k_remix",
                "block1k_disco", "block1k_control_bytes"):
        values = [p[key] for p in pairs]
        print(f"{key} {median(values):.4f} [{min(values):.4f}, {max(values):.4f}] "
              f"above_one={sum(v > 1 for v in values)}/4")
    for arm in ARMS:
        print(arm, *(f"{col} {median(w[col] for w in windows if w['variant'] == arm):.2f}"
                      for col in ("qps", "p50_us", "p95_us", "p99_us", "p99_9_us", "immutable_bytes")))


if __name__ == "__main__":
    main()

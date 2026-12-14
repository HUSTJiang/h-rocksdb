"""Archive the readrandom histograms, then regenerate paired tables offline."""
import argparse
import hashlib
import json
from pathlib import Path
import re
import tempfile

from run import ENGINES, ENV, EXPECTED, HERE, MISSES, SEEDS, export, read_json, require, save, sha, statistic


def digest(data):
    return hashlib.sha256(data.encode()).hexdigest()


def collect(raw):
    protocol = read_json(raw / "protocol.json")
    data = {}
    for cell in protocol["cells"]:
        root = raw / cell["tag"]
        steps = {}
        for phase in ["load", *(f"miss{m}" for m in MISSES)]:
            command = read_json(root / (phase + "-argv.json"))
            # Record relative executable names and omit the host's build path.
            command["command"][3] = Path(command["command"][3]).name
            command["command"] = [s.replace(str(root / "db"), "{db}") for s in command["command"]]
            steps[phase] = dict(**command, stdout=(root / (phase + ".log")).read_text(),
                                stderr=(root / (phase + ".stderr")).read_text())
        data[cell["tag"]] = dict(steps=steps, inventory=read_json(root / "inventory.json"),
                                 results=read_json(root / "results.json"))
    return dict(protocol=protocol, data=data)


def verify(evidence, out):
    plan = evidence["protocol"]
    require(plan["seeds"] == [list(s) for s in SEEDS] and len(plan["cells"]) == 16, "unexpected schedule")
    require((plan["records"], plan["ops"], plan["threads"], plan["budget_mib"], plan["swap_mib"],
             plan["cache_mib"], plan["restart"]) == (1000000, 16000000, 8, 256, 0, 0, 4), "fixture shape")
    require(sha(HERE / "run.py") == plan["runner_sha256"], "runner differs")
    for name, expected in plan["build"]["inputs"].items():
        directory = (HERE if name in {"binding.h", "build.py"} else
                     HERE.parent / ("tuning" if name == "hit_oracle.cc" else "point"))
        require(sha(directory / name) == expected, f"changed build source {name}")
    for name, expected in plan["helpers"].items():
        require(sha(HERE.parent / name) == expected, f"changed helper {name}")
    require(len(evidence["data"]) == 16, "unexpected fixture count")
    for index, cell in enumerate(plan["cells"]):
        i, j = divmod(index, 4)
        engine = ENGINES[(i+j) % 4]
        load, seed = SEEDS[i]
        tag = f"{load}-{engine}"
        require(cell == dict(engine=engine, load=load, read=seed, tag=tag, order=j+1,
                             misses=MISSES[i:] + MISSES[:i]), "unbalanced cell")
        fixture = evidence["data"][tag]
        steps = fixture["steps"]
        require(len(steps) == 5 and all(s["environment"] == ENV | {"PEER_RECORDS": "1000000"}
                and EXPECTED[engine] in s["stderr"] for s in steps.values()), "binding configuration")
        require(steps["load"]["command"] == ["taskset", "-c", "0-15", engine + "_load",
                "load", "{db}", "1000000", str(load)], "load settings")
        require(f"load_ok n=1000000 seed={load}" in steps["load"]["stdout"], "load")
        records = fixture["inventory"]
        inventory_hash = digest(json.dumps(records, indent=2) + "\n")
        if engine in ("remix", "disco"):
            indexes = [v for k, v in records.items() if k.endswith(".remix")]
            require(indexes and all((v["tags"], v["dbits"]) == (1, int(engine == "disco"))
                                    for v in indexes), "index mode")
        require(len(fixture["results"]) == 4, "incomplete cell")
        for position, row in enumerate(fixture["results"]):
            miss = cell["misses"][position]
            domain = round(100000000 / (100-miss))
            step = steps[f"miss{miss}"]
            require(step["command"][:4] == ["taskset", "-c", "0-7", engine + "_read"], "read binding")
            opts = dict(arg.split("=", 1) for arg in step["command"][4:])
            for k, v in dict(seed=load, paper_read_seed=seed, num=domain, benchmarks="readrandom",
                             key_size=32, value_size=80, threads=8, reads=2000000,
                             use_existing_db=1, histogram=1, reverse_key_bytes=1).items():
                require(opts["--" + k] == str(v), k)
            log = step["stdout"]
            require("verified_warm=1000000\n" in log and "Count: 16000000 " in log, "warm/histogram")
            qps, seconds, count, end = statistic(log, "readrandom")
            p99 = float(re.search(r"Percentiles:[^\n]*? P99: ([\d.]+)", log[end:])[1])
            audit = sorted(tuple(map(int, a)) for a in re.findall(
                r"point_audit tid=(\d+) found=(\d+) reads=(\d+) bytes=(\d+)", log))
            digests = sorted((int(t), h) for t, h in re.findall(r"request_digest tid=(\d+) hash=(\d+)", log))
            require([t for t, _ in digests] == [t for t, *_ in audit] == list(range(8)), "worker set")
            require(all(r == 2000000 and h * 112 == b for _, h, r, b in audit), "response bytes")
            hits = sum(h for _, h, _, _ in audit)
            require(count == 16000000 and abs(hits/count - (100-miss)/100) < .001, "request domain")
            require(0 < row["peak_bytes"] <= 256 << 20, "cgroup peak")
            require(row == dict(engine=engine, load=load, read=seed, engine_order=j+1, window=position+1,
                    miss=miss, domain=domain, ops=count, found=hits, qps=qps, seconds=seconds, p99_us=p99,
                    immutable_bytes=sum(f["bytes"] for f in records.values()), peak_bytes=row["peak_bytes"],
                    inventory_sha256=inventory_hash, log_sha256=digest(log),
                    worker_hashes=" ".join(h for _, h in digests)), "unexpected window")
        (out / tag).mkdir()
        save(out / tag / "results.json", fixture["results"])
    export(out, plan)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--raw", type=Path, help="completed run.py output to archive and check")
    p.add_argument("--out", type=Path, default=HERE, help="artifact directory to create or check")
    args = p.parse_args()
    if args.raw:
        args.out.mkdir(parents=True, exist_ok=True)
        evidence = collect(args.raw.resolve())
    else:
        evidence = read_json(args.out / "evidence.json")
    with tempfile.TemporaryDirectory() as tmp:
        verify(evidence, Path(tmp))
        for filename in ("pairs.csv", "windows.csv"):
            table = (Path(tmp) / filename).read_bytes()
            source = (args.raw or args.out) / filename
            require(table == source.read_bytes(), f"replay differs for {filename}")
            if args.raw:
                (args.out / filename).write_bytes(table)
    if args.raw:
        save(args.out / "evidence.json", evidence)
    print("Verified 64 readrandom windows and 16 paired rows.")


if __name__ == "__main__":
    main()

"""Fresh loads, paired readers and separate count-only replays."""
import argparse
from datetime import datetime, timezone
import os
from pathlib import Path
import re
import subprocess
import sys

HERE = Path(__file__).resolve().parent
SUITE = HERE.parent
sys.path.insert(0, str(SUITE))
from peers.run import ENV, EXPECTED, inventory, require
from tuning.worker import events, read_json, run, save, sha, statistic

SEEDS = [(64007, 74011), (64109, 74131), (64217, 74243), (64333, 74353)]
READERS = ["copy", "borrow"]
CONFIG = dict(records=1_000_000, domain=1_111_111, ops=16_000_000, threads=8,
              cpus="0-7", budget_mib=256, swap_mib=0, block=4096, restart=4)
SOURCES = ["borrow/run.py", "borrow/build.py", "borrow/borrow.patch",
           "borrow/copy-audit.patch", "borrow/borrow-audit.patch", "peers/run.py",
           "tuning/worker.py", "native_large.py", "dbbench/binding.h",
           "dbbench/build.py", "point/rocks_adapter.cc"]


def schedule():
    return [dict(load=s, read=t, order=READERS[::(1 if i % 2 == 0 else -1)])
            for i, (s, t) in enumerate(SEEDS)]


def flags(db, seed, read, total):
    opts = dict(db=db, benchmarks="readrandom", use_existing_db=1, threads=8,
                reads=total // 8, num=CONFIG["domain"], seed=seed, paper_read_seed=read,
                key_size=32, value_size=80, histogram=1, progress_reports=0,
                compression_type="none", reverse_key_bytes=1, cache_size=0, gaussdb_num_tables=0)
    return [f"--{k}={v}" for k, v in opts.items()]


def read_result(log, total, oracle):
    require("verified_warm=1000000\n" in log and EXPECTED["route"] in log, "warm-up or binding")
    qps, sec, count, end = statistic(log, "readrandom")
    require(count == total and qps > 0 and f"Count: {total} " in log, "operation count")
    p99 = float(re.search(r"Percentiles:[^\n]*? P99: ([\d.]+)", log[end:])[1])
    audit = sorted(tuple(map(int, a)) for a in re.findall(
        r"point_audit tid=(\d+) found=(\d+) reads=(\d+) bytes=(\d+)", log))
    require(len(oracle) == 8 and audit == [(i, h, count // 8, h * 112)
            for i, h in enumerate(oracle)], "hit or byte count")
    digests = sorted((int(t), h) for t, h in re.findall(r"request_digest tid=(\d+) hash=(\d+)", log))
    require([t for t, _ in digests] == list(range(8)), "worker set")
    return dict(ops=count, found=sum(oracle), qps=qps, seconds=sec, p99_us=p99,
                worker_hashes=" ".join(h for _, h in digests))


def binaries(root, bench):
    return {"load": bench / "route_load", "oracle": bench / "oracle",
            **{k: root / k / "route_read" for k in READERS + ["copy-audit", "borrow-audit"]}}


def frame_counts(log, label):
    found = re.findall(r"^FRAME_CENSUS (.+)$", log, re.M)
    require(len(found) == 1, "audit output")
    d = {p.split("=")[0]: int(p.split("=")[1]) for p in found[0].split()}
    require(d["total"] == d["mapped"] == d["verify"] and d["total"] >= CONFIG["records"], "mapping")
    require(d["bytes"] == d["mapped_bytes"] > 0, "mapped bytes")
    require((d["borrowed"] == d["borrowed_bytes"] == 0) if label == "copy-audit" else
            (0 < d["borrowed"] <= d["mapped"] and 0 < d["borrowed_bytes"] <= d["bytes"]), "borrow")
    return d


def arm(root, bench, path, index):
    group = Path("/sys/fs/cgroup") / Path("/proc/self/cgroup").read_text().strip().split("::")[1].lstrip("/")
    require(int((group / "memory.max").read_text()) == 256 << 20, "memory cap")
    require(int((group / "memory.swap.max").read_text()) == 0, "swap")
    require(os.sched_getaffinity(0) == set(range(8)), "CPU set")
    plan = read_json(path / "protocol.json")
    bins = binaries(root, bench)
    for name, binary in bins.items():
        require(sha(binary) == plan["binaries"][name], "binary changed")
    for name, digest in plan["sources"].items():
        require(sha(SUITE / name) == digest, name)
    cell = plan["cells"][index]
    load, read = cell["load"], cell["read"]
    folder = path / str(load)
    folder.mkdir()
    env = ENV | {"PEER_RECORDS": str(CONFIG["records"])}
    db = folder / "db"
    log = run(folder, group, "load", "0-7", bins["load"], ["load", db, CONFIG["records"], load], env)
    require(f"load_ok n=1000000 seed={load}" in log and EXPECTED["route"] in log, "load")
    before = inventory(db, "route")
    save(folder / "inventory.json", before)
    results = []
    for phase, total in [("", CONFIG["ops"]), ("-audit", 800_000)]:
        expected = list(map(int, subprocess.check_output(
            [bins["oracle"], str(CONFIG["records"]), str(CONFIG["domain"]),
             str(total // 8), "8", str(read)], text=True).split()))
        pair = []
        for name in cell["order"]:
            label = name + phase
            log = run(folder, group, label, "0-7", bins[label], flags(db, load, read, total), env)
            data = read_result(log, total, expected)
            require(inventory(db, "route") == before, "SST changed")
            require(not events(group)["oom"] and not events(group)["oom_kill"], "OOM")
            opts = max(db.glob("OPTIONS-*")).read_text()
            settings = ["allow_mmap_reads=true", "use_direct_reads=false", "manual_wal_flush=false",
                        "block_restart_interval=4", "block_size=4096"]
            for s in settings:
                require(re.search(r"^\s*" + s + "$", opts, re.M), s)
            row = dict(variant=label, data=data, oracle=expected, settings=settings,
                       peak=int((group / "memory.peak").read_text()), events=events(group),
                       inventory=sha(folder / "inventory.json"), swap=int((group / "memory.swap.current").read_text()))
            if phase:
                row["frames"] = frame_counts(log, label)
            else:
                require("FRAME_CENSUS" not in log, "instrumented primary reader")
            pair.append(row)
        require(pair[0]["data"]["worker_hashes"] == pair[1]["data"]["worker_hashes"], "unmatched streams")
        results.extend(pair)
        save(folder / "results.json", results)
        print(load, phase or "primary", [r["data"]["qps"] for r in pair], flush=True)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    for arg in ("readers", "bench", "out", "lock"):
        p.add_argument(arg, type=Path)
    p.add_argument("--cell", type=int, help=argparse.SUPPRESS)
    args = p.parse_args()
    root, bench, out, lock = (p.resolve() for p in (args.readers, args.bench, args.out, args.lock))
    if args.cell is not None:
        return arm(root, bench, out, args.cell)
    out.mkdir(parents=True)
    build = read_json(bench / "build.json")
    bins = binaries(root, bench)
    require(sha(bins["load"]) == build["binaries"]["route_load"], "wrong loader")
    require(sha(bins["oracle"]) == build["binaries"]["oracle"], "wrong oracle")
    plan = dict(registered=datetime.now(timezone.utc).isoformat(), cells=schedule(), config=CONFIG,
                binaries={n: sha(p) for n, p in bins.items()},
                sources={name: sha(SUITE / name) for name in SOURCES},
                base=build["libraries"]["route"], adapter=build["adapters"]["route.o"],
                compiles={k: read_json(root / k / "files.json") for k in bins if k not in ("load", "oracle")})
    save(out / "protocol.json", plan)
    for i, cell in enumerate(plan["cells"]):
        print("waiting for exclusive measurement", cell, flush=True)
        subprocess.run(["flock", lock, "systemd-run", "--user", "--quiet", "--scope",
                        "-p", "MemoryMax=256M", "-p", "MemorySwapMax=0", "taskset", "-c", "0-7",
                        sys.executable, "-B", __file__, root, bench, out, lock, "--cell", str(i)], check=True)


if __name__ == "__main__":
    main()

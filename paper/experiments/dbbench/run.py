"""Run a matched four-engine readrandom sweep with full-value validation."""
import argparse
import json
import os
from pathlib import Path
import re
import subprocess
import sys
from datetime import datetime, timezone

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
from peers.run import ENV, EXPECTED, inventory, require
from tuning.worker import events, read_json, run, save, sha, statistic, write_csv

ENGINES = ["upstream", "remix", "disco", "route"]
SEEDS = [(41011, 51031), (41113, 51137), (41227, 51241), (41333, 51347)]
MISSES = [0, 10, 50, 90]


def arm(bins, path, plan, cell):
    group = Path("/sys/fs/cgroup") / Path("/proc/self/cgroup").read_text().strip().split("::")[1].lstrip("/")
    require(int((group / "memory.max").read_text()) == 256 << 20, "memory ceiling")
    require(int((group / "memory.swap.max").read_text()) == 0, "swap ceiling")
    require(os.sched_getaffinity(0) == set(range(16)), "CPU set")
    path.mkdir()
    db = path / "db"
    n, ops = plan["records"], plan["ops"]
    engine, load, seed = cell["engine"], cell["load"], cell["read"]
    loader, reader = (bins / (engine + suffix) for suffix in ("_load", "_read"))
    for binary in (loader, reader, bins / "oracle"):
        require(sha(binary) == plan["build"]["binaries"][binary.name], "binary changed")
    if engine in ("disco", "remix"):
        libs = subprocess.check_output(["ldd", reader], text=True)
        so, = re.findall(r"(/\S+/disco\.so) ", libs)
        require(sha(Path(so)) == plan["build"]["adapters"]["disco.so"], "unexpected adapter")
    env = ENV | {"PEER_RECORDS": str(n)}
    log = run(path, group, "load", "0-15", loader, ["load", db, n, load], env)
    require(f"load_ok n={n} seed={load}" in log and EXPECTED[engine] in log, "load")
    if engine in ("disco", "remix"):
        require("drained=1 mt_bytes=0" in log, "flush")
    before = inventory(db, engine)
    save(path / "inventory.json", before)
    rows = []
    for position, miss in enumerate(cell["misses"], 1):
        domain = round(n * 100 / (100 - miss))
        options = dict(db=db, benchmarks="readrandom", use_existing_db=1, threads=8,
                       reads=ops // 8, num=domain, seed=load, paper_read_seed=seed,
                       key_size=32, value_size=80, histogram=1, progress_reports=0,
                       compression_type="none", reverse_key_bytes=1, cache_size=0)
        if engine == "route":
            options["gaussdb_num_tables"] = 0
        label = f"miss{miss}"
        log = run(path, group, label, "0-7", reader, [f"--{k}={v}" for k, v in options.items()], env)
        require(f"verified_warm={n}" in log and EXPECTED[engine] in log, "warm-up/binding")
        qps, sec, count, end = statistic(log, "readrandom")
        require(count == ops and qps > 0, "op count")
        p99 = float(re.search(r"Percentiles:[^\n]*? P99: ([\d.]+)", log[end:])[1])
        audit = sorted(tuple(map(int, a)) for a in re.findall(
            r"point_audit tid=(\d+) found=(\d+) reads=(\d+) bytes=(\d+)", log))
        expected = list(map(int, subprocess.check_output(
            [bins / "oracle", str(n), str(domain), str(ops // 8), "8", str(seed)], text=True).split()))
        require(audit == [(i, hits, ops // 8, hits * 112) for i, hits in enumerate(expected)], "hit or byte count")
        digests = sorted((int(t), h) for t, h in re.findall(r"request_digest tid=(\d+) hash=(\d+)", log))
        require([t for t, _ in digests] == list(range(8)), "request digests")
        require(inventory(db, engine) == before, "file change")
        memory = events(group)
        require(not memory["oom"] and not memory["oom_kill"], "out of memory")
        rows.append(dict(engine=engine, load=load, read=seed, engine_order=cell["order"],
                         window=position, miss=miss, domain=domain, ops=count, found=sum(expected),
                         qps=qps, seconds=sec, p99_us=p99, immutable_bytes=sum(f["bytes"] for f in before.values()),
                         peak_bytes=int((group / "memory.peak").read_text()), inventory_sha256=sha(path / "inventory.json"),
                         log_sha256=sha(path / (label + ".log")), worker_hashes=" ".join(h for _, h in digests)))
    save(path / "results.json", rows)


def export(path, plan):
    rows = [row for c in plan["cells"] for row in read_json(path / c["tag"] / "results.json")]
    pairs = []
    for miss in MISSES:
        for load, seed in plan["seeds"]:
            subset = [r for r in rows if (r["miss"], r["load"], r["read"]) == (miss, load, seed)]
            require(sorted(r["engine"] for r in subset) == sorted(ENGINES), "missing or duplicate arm")
            for key in ("ops", "domain", "found", "worker_hashes"):
                require(len({r[key] for r in subset}) == 1, f"{load} {miss} {key}")
            pair = dict(load=load, read=seed, miss=miss, ops=plan["ops"], found=subset[0]["found"])
            for metric in ("qps", "p99_us"):
                for name in ENGINES:
                    pair[f"{name}_{metric}"], = [r[metric] for r in subset if r["engine"] == name]
            for peer in ENGINES[:-1]:
                pair["route_" + peer] = pair["route_qps"] / pair[peer + "_qps"]
            pairs.append(pair)
    write_csv(path / "pairs.csv", pairs)
    write_csv(path / "windows.csv", rows)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("binaries", type=Path)
    p.add_argument("output", type=Path)
    p.add_argument("--smoke", action="store_true")
    p.add_argument("--cell", type=int, help=argparse.SUPPRESS)
    args = p.parse_args()
    bins, path = args.binaries.resolve(), args.output.resolve()
    if args.cell is not None:
        plan = read_json(path / "protocol.json")
        require(sha(HERE / "run.py") == plan["runner_sha256"], "changed runner")
        cell = plan["cells"][args.cell]
        arm(bins, path / cell["tag"], plan, cell)
        return
    path.mkdir(parents=True)
    seeds = [(73, 119)] if args.smoke else SEEDS
    cells = []
    for i, (load, seed) in enumerate(seeds):
        for j, engine in enumerate(ENGINES[i:] + ENGINES[:i], 1):
            cells.append(dict(engine=engine, tag=f"{load}-{engine}", load=load, read=seed,
                              order=j, misses=MISSES[i:] + MISSES[:i]))
    plan = dict(registered_utc=datetime.now(timezone.utc).isoformat(), seeds=seeds, cells=cells,
                records=100000 if args.smoke else 1000000, ops=80000 if args.smoke else 16000000,
                threads=8, budget_mib=256, swap_mib=0, cache_mib=0, restart=4, env=ENV,
                runner_sha256=sha(HERE / "run.py"), build=read_json(bins / "build.json"),
                helpers={s: sha(HERE.parent / s) for s in ["peers/run.py", "tuning/worker.py", "native_large.py"]})
    save(path / "protocol.json", plan)
    for i, cell in enumerate(cells):
        print(cell["tag"], flush=True)
        subprocess.run(["systemd-run", "--user", "--quiet", "--scope", "-p", "MemoryMax=256M",
                        "-p", "MemorySwapMax=0", "taskset", "-c", "0-15", sys.executable, "-B",
                        __file__, bins, path, "--cell", str(i)], check=True)
    export(path, plan)


if __name__ == "__main__":
    main()

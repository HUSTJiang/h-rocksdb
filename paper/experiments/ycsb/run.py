"""Run each native field workload in a new, memory-accounted scope."""
import argparse
import csv
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
from time import monotonic

HERE = Path(__file__).resolve().parent
BUILD = HERE.parents[2] / "build/route-ycsb-dec12"
SEEDS = [(7207, 8231), (7237, 8263), (7253, 8291)]
ORDERS = ["CBA", "BAC", "ACB"]
OPS = {"C": 16_777_216, "B": 8_388_608, "A": 4_194_304}
CACHE = {"C": 64, "B": 0, "A": 64}
CAP = 2 << 30
N, THREADS, WARM = 1_000_000, 8, 524_288


def require(ok, message):
    if not ok:
        raise RuntimeError(message)


def save(path, data):
    path.write_text(json.dumps(data, indent=2) + "\n")


def scope(cfg):
    out, build = Path(cfg["out"]), Path(cfg["build"])
    out.mkdir(exist_ok=False)
    save(out / "config.json", cfg)
    group = Path("/sys/fs/cgroup") / Path("/proc/self/cgroup").read_text().strip().split("::")[1].lstrip("/")
    require(int((group / "memory.max").read_text()) == CAP, "memory ceiling mismatch")
    require(int((group / "memory.swap.max").read_text()) == 0, "swap ceiling mismatch")
    require(os.sched_getaffinity(0) == set(range(16)), "CPU affinity mismatch")
    engine, phase = cfg["engine"], cfg["phase"]
    exe = build / engine
    with exe.open("rb") as f:
        require(hashlib.file_digest(f, "sha256").hexdigest() == cfg["sha"], "binary changed")
    cmd = list(map(str, [exe, out / "db", build / f"workload{phase.lower()}.spec", N,
                         OPS[phase], THREADS, WARM, cfg["load_seed"], cfg["request_seed"],
                         cfg["cache_mib"], cfg["restart"]]))
    with (out / "raw.log").open("x") as f:
        start = monotonic()
        proc = subprocess.run(cmd, stdout=f, stderr=subprocess.STDOUT)
    elapsed = monotonic() - start
    events = dict(line.split() for line in (group / "memory.events").read_text().splitlines())
    mem = dict(peak_bytes=int((group / "memory.peak").read_text()), oom=int(events["oom"]),
               oom_kill=int(events["oom_kill"]), swap_bytes=int((group / "memory.swap.current").read_text()))
    save(out / "exit.json", dict(code=proc.returncode, scope_seconds=elapsed, **mem))
    require(not proc.returncode and not mem["oom_kill"] and not mem["swap_bytes"], f"failed fixture {out}")
    lines = (out / "raw.log").read_text().splitlines()
    table = "RouteReadTable" if engine == "route" else "BlockBasedTable"
    require(lines.count(f"TABLE {table} restart={cfg['restart']} cache_mib={cfg['cache_mib']}") == 3, "table readback")
    row = dict(x.split("=") for x in next(l for l in lines if l.startswith("RESULT ")).split()[1:])
    row = {k: float(v) if "seconds" in k else int(v) for k, v in row.items()}
    require(row["records"] == N and row["read"] + row["update"] == OPS[phase], "record or operation count")
    require(abs(row["update"] / OPS[phase] - {"A": .5, "B": .05, "C": 0}[phase]) < .001, "operation mix")
    trace = [l.split()[1:] for l in lines if l.startswith("TRACE ")]
    require([int(w) for w, _ in trace] == list(range(THREADS)), "worker counts")
    result = dict(engine=engine, phase=phase, load_seed=cfg["load_seed"], request_seed=cfg["request_seed"],
                  qps=OPS[phase] / row["seconds"], inclusive_qps=OPS[phase] / row["inclusive_seconds"],
                  cache_mib=cfg["cache_mib"], restart=cfg["restart"], **row, **mem,
                  trace_sha256=hashlib.sha256(json.dumps(trace).encode()).hexdigest())
    save(out / "result.json", result)


def write_csv(path, rows):
    if rows:
        with path.open("w", newline="") as f:
            w = csv.DictWriter(f, list(rows[0]))
            w.writeheader()
            w.writerows(rows)


def collect(out):
    rows = [json.loads(p.read_text()) for p in sorted(out.glob("*/result.json"))]
    for row in rows:
        for op in ["read", "update"]:
            row[op + "_p99_right_censored"] = int(row[op + "_p99"] == 2000)
    write_csv(out / "all.csv", rows)
    paired = []
    for phase in "CBA":
        for load, request in SEEDS:
            both = {r["engine"]: r for r in rows if r["phase"] == phase and r["load_seed"] == load}
            if len(both) < 2:
                continue
            route, up = both["route"], both["upstream"]
            for key in ["trace_sha256", "read", "update", "records"]:
                require(route[key] == up[key], f"unpaired {phase} {load} {key}")
            row = dict(phase=phase, load_seed=load, request_seed=request,
                       ratio=route["qps"] / up["qps"], inclusive_ratio=route["inclusive_qps"] / up["inclusive_qps"])
            for k in ["qps", "inclusive_qps", "read_p99", "update_p99", "read_p99_right_censored",
                      "update_p99_right_censored", "peak_bytes", "initial_sst", "final_sst"]:
                row["route_" + k], row["upstream_" + k] = route[k], up[k]
            paired.append(row)
    write_csv(out / "paired.csv", paired)
    return len(paired)


def suite(build, out, reuse):
    build, out = build.resolve(), out.resolve()
    out.mkdir(parents=True, exist_ok=True)
    manifest = json.loads((build / "provenance.json").read_text())
    plan = []
    for i, (load, request) in enumerate(SEEDS):
        for phase in ORDERS[i]:
            route_first = (i + "CBA".index(phase)) % 2 == 0
            engines = ["route", "upstream"] if route_first else ["upstream", "route"]
            for name in engines:
                cfg = dict(build=str(build), out=str(out / f"{phase}-{load}-{name}"), phase=phase, engine=name,
                           load_seed=load, request_seed=request, sha=manifest["engines"][name]["executable"],
                           cache_mib=0 if name == "route" else CACHE[phase],
                           restart=4 if name == "route" or phase == "C" else 16,
                           operations=OPS[phase], warm=WARM, records=N, threads=THREADS, memory=CAP)
                # All successfully verified first-batch pairs remain in the dataset.
                # The mixed pair whose histogram reached its last bin is repeated on both arms.
                if reuse:
                    old = reuse / f"{phase}-{load}-{name}"
                    other = reuse / f"{phase}-{load}-{'route' if name == 'upstream' else 'upstream'}"
                    if (old / "result.json").is_file() and (other / "result.json").is_file():
                        cfg["reuse"] = str(old.resolve())
                plan.append(cfg)
    protocol = out / "protocol.json"
    if protocol.exists():
        require(json.loads(protocol.read_text()) == plan, "protocol changed at this destination")
    else:
        save(protocol, plan)
    for c in plan:
        folder = Path(c["out"])
        if (folder / "result.json").exists():
            require(json.loads((folder / "config.json").read_text()) == c, "resume mismatch")
            continue
        if "reuse" in c:
            import shutil
            previous = Path(c["reuse"])
            old = json.loads((previous / "config.json").read_text())
            for k in ["phase", "engine", "load_seed", "request_seed", "cache_mib", "restart", "operations",
                      "warm", "records", "threads", "memory"]:
                require(old[k] == c[k], f"reused fixture differs: {k}")
            folder.mkdir(exist_ok=False)
            save(folder / "config.json", c)
            shutil.copyfile(previous / "config.json", folder / "measured-config.json")
            for filename in ["result.json", "raw.log", "exit.json"]:
                shutil.copyfile(previous / filename, folder / filename)
            collect(out)
            continue
        print(c["phase"], c["load_seed"], c["engine"], flush=True)
        launch = subprocess.run(["systemd-run", "--user", "--scope", "--quiet", "-p", "MemoryMax=2G",
                                 "-p", "MemorySwapMax=0", "taskset", "-c", "0-15", sys.executable, __file__,
                                 "scope", json.dumps(c)])
        if launch.returncode:
            status = folder / "exit.json"
            if status.is_file() and json.loads(status.read_text())["oom_kill"]:
                print(f"Recorded memory-limit failure: {folder}", flush=True)
            else:
                raise RuntimeError(f"unclassified fixture failure: {folder}")
        collect(out)
    require(collect(out) == 9, "incomplete paired matrix")


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "scope":
        scope(json.loads(sys.argv[2]))
    else:
        p = argparse.ArgumentParser()
        p.add_argument("--build", type=Path, default=BUILD)
        p.add_argument("--out", type=Path, default=BUILD / "formal01")
        p.add_argument("--reuse", type=Path, help="Carry forward only complete, validated engine pairs")
        args = p.parse_args()
        suite(args.build, args.out, args.reuse)

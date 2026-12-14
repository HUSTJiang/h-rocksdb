"""Run the four compact mixed bindings in fresh load-to-reopen cgroups."""
import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re
import subprocess
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
from run import ENGINES, ENV, EXPECTED, SETTINGS, SPEC, inventory, require, sha, write

SEEDS = [(14009, 18013), (14033, 18043), (14071, 18077), (14099, 18119)]
OPS = {"B": 8_388_608, "A": 4_194_304}


def spec(workload):
    return SPEC.parent / ("workload" + workload.lower() + ".spec")


def schedule(seeds, ops):
    cells = []
    for i, (load, read) in enumerate(seeds):
        for mix in ("BA" if i % 2 == 0 else "AB"):
            order = ENGINES[i:] + ENGINES[:i]
            if mix == "A":
                order = order[::-1]
            for pos, engine in enumerate(order, start=1):
                cells.append(dict(tag=f"{mix}-{load}-{engine}", engine=engine, workload=mix, load=load,
                                  read=read, position=pos, ops=ops[mix]))
    return cells


def arm(peers, binaries, out, plan, cell):
    group = Path("/sys/fs/cgroup") / Path("/proc/self/cgroup").read_text().strip().split("::")[1].lstrip("/")
    require((group / "memory.max").read_text().strip() == str(256 << 20), "memory cap")
    require((group / "memory.swap.max").read_text().strip() == "0", "swap")
    require(os.sched_getaffinity(0) == set(range(16)), "cpu set")
    build = plan["build"]
    original = build["loaded_with"]["files"]
    engine, mix = cell["engine"], cell["workload"]
    loader, client = peers / (engine + "_get"), binaries / (engine + "_mix")
    require(sha(loader) == original[loader.name] and sha(client) == build["files"][client.name]
            and sha(peers / "disco.so") == original["disco.so"], "binary mismatch")
    require(all(sha(spec(k)) == plan["specs"][k] for k in ("C", mix)), "spec mismatch")
    cfg = plan["settings"]
    directory = out / cell["tag"]
    directory.mkdir()
    db = directory / "db"
    tail = [cfg["records"], cell["load"], cell["read"], cfg["warm"], cell["ops"]]
    commands = {"load": [loader, "load", db, SPEC, *tail], "run": [client, db, spec(mix), *tail]}
    metadata = {}
    for phase, args in commands.items():
        write(directory / (phase + ".args.json"), list(map(str, args)))
        log = directory / (phase + ".log")
        with log.open("x") as f:
            status = subprocess.run(list(map(str, args)), stdout=f, stderr=subprocess.STDOUT,
                                    env=os.environ | ENV).returncode
        events = dict(line.split() for line in (group / "memory.events").read_text().splitlines())
        metadata[phase] = dict(status=status, memory_events=events,
                               peak=int((group / "memory.peak").read_text()), log_sha256=sha(log))
        write(directory / (phase + ".status.json"), metadata[phase])
        require(status == 0 and int(events["oom_kill"]) == 0, log)
        text = log.read_text()
        require(EXPECTED[engine] in text, log)
        match = re.search(r"oracle=(\d+) rows=(\d+)", text)
        require(match and int(match[2]) == cfg["records"], log)
        if engine in ("disco", "remix"):
            require("drained=1 mt_bytes=0" in text, log)
        if phase == "load":
            oracle = match[1]
        else:
            require(oracle == match[1] and f"verified={cfg['records']}\n" in text, log)
        state = inventory(db, engine)
        path = directory / (phase + ".inventory.json")
        write(path, state)
        metadata[phase].update(inventory_sha256=sha(path), immutable_bytes=sum(e["bytes"] for e in state.values()))
    write(directory / "complete.json", dict(cell=cell, oracle=oracle, metadata=metadata))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("peers", type=Path)
    parser.add_argument("binaries", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--cell", type=int, help=argparse.SUPPRESS)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--smoke", action="store_true")
    mode.add_argument("--contention-check", action="store_true",
                      help="full-size RemixDB A preflight with separate seeds")
    args = parser.parse_args()
    peers, out, binaries = args.peers.resolve(), args.output.resolve(), args.binaries.resolve()
    if args.cell is not None:
        plan = json.loads((out / "protocol.json").read_text())
        require(sha(HERE / "suite.py") == plan["runner_sha256"] and
                sha(HERE.parent / "run.py") == plan["common_sha256"], "changed protocol")
        arm(peers, binaries, out, plan, plan["cells"][args.cell])
        return
    out.mkdir(parents=True)
    cfg = dict(SETTINGS, ops=OPS)
    seeds = SEEDS
    if args.smoke:
        cfg.update(records=100_000, warm=32768, ops=dict(A=131072, B=131072))
        seeds = [(44, 45)]
    cells = schedule(seeds, cfg["ops"])
    if args.contention_check:
        cells = [cell for cell in schedule([(46, 47)], OPS)
                 if cell["workload"] == "A" and cell["engine"] == "remix"]
    plan = dict(registered_utc=datetime.now(timezone.utc).isoformat(), settings=cfg, cells=cells,
                environment=ENV, runner_sha256=sha(HERE / "suite.py"), common_sha256=sha(HERE.parent / "run.py"),
                specs={m: sha(spec(m)) for m in "CBA"}, build=json.loads((binaries / "mixed.json").read_text()))
    write(out / "protocol.json", plan)
    for i, cell in enumerate(cells):
        print(cell["tag"], flush=True)
        subprocess.run(["systemd-run", "--user", "--quiet", "--scope",
                        "-p", "MemoryMax=256M", "-p", "MemorySwapMax=0",
                        "taskset", "-c", cfg["cpus"], sys.executable, "-B", __file__,
                        peers, binaries, out, "--cell", str(i)], check=True)


if __name__ == "__main__":
    main()

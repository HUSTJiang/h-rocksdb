"""Run the four single-client D/E/F bindings in fresh load-to-reopen cgroups."""
import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re
import subprocess
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "peers"))
from run import ENGINES, ENV, EXPECTED, SETTINGS, SPEC, inventory, require, sha, write

SEEDS = [(26003, 39019), (26029, 39043), (26053, 39079), (26083, 39089)]
OPS = {"D": 2_097_152, "E": 65_536, "F": 1_048_576}
CONFIG = dict(SETTINGS, ops=OPS, threads=1, warm=262144)


def spec(workload):
    return SPEC if workload == "C" else HERE / ("workload" + workload.lower() + ".spec")


def schedule(seeds, ops):
    cells = []
    for i, (load, read) in enumerate(seeds):
        mixes = "DEF"
        for mix in mixes[i % 3:] + mixes[:i % 3]:
            order = ENGINES[i:] + ENGINES[:i]
            if mix == "E":
                order = order[::-1]
            for pos, engine in enumerate(order, start=1):
                cells.append(dict(tag=f"{mix}-{load}-{engine}", engine=engine, workload=mix, load=load,
                                  read=read, position=pos, ops=ops[mix]))
    return cells


def arm(peers, binaries, out, plan, cell):
    group = Path("/sys/fs/cgroup") / Path("/proc/self/cgroup").read_text().strip().split("::")[1].lstrip("/")
    require((group / "memory.max").read_text().strip() == str(256 << 20), "memory cap")
    require((group / "memory.swap.max").read_text().strip() == "0", "swap")
    require(os.sched_getaffinity(0) == (set(range(16)) if plan["settings"]["cpus"] == "0-15" else set(range(24, 28))), "cpu set")
    build = plan["build"]
    original = build["loaded_with"]["files"]
    engine, mix = cell["engine"], cell["workload"]
    loader, client = peers / (engine + "_get"), binaries / (engine + "_def")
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
            final = re.search(r"verified=(\d+) final_hash=(\d+)", text)
            ins = re.search(r"timed .*? inserts=(\d+)", text)
            require(oracle == match[1] and final and ins and
                    int(final[1]) == cfg["records"] + int(ins[1]), log)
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
    parser.add_argument("--smoke", action="store_true")
    parser.add_argument("--lock", type=Path, required=True, help="Advisory lock shared with other timings")
    args = parser.parse_args()
    peers, out, binaries = args.peers.resolve(), args.output.resolve(), args.binaries.resolve()
    if args.cell is not None:
        plan = json.loads((out / "protocol.json").read_text())
        require(sha(HERE / "suite.py") == plan["runner_sha256"] and
                sha(HERE.parent / "peers/run.py") == plan["common_sha256"], "changed protocol")
        arm(peers, binaries, out, plan, plan["cells"][args.cell])
        return
    out.mkdir(parents=True)
    cfg = dict(CONFIG)
    seeds = SEEDS
    if args.smoke:
        cfg.update(records=64_000, warm=8192, cpus="24-27", ops=dict(D=32768, E=4096, F=32768))
        seeds = [(52, 61)]
    cells = schedule(seeds, cfg["ops"])
    plan = dict(registered_utc=datetime.now(timezone.utc).isoformat(), settings=cfg, cells=cells,
                environment=ENV, runner_sha256=sha(HERE / "suite.py"), common_sha256=sha(HERE.parent / "peers/run.py"),
                specs={m: sha(spec(m)) for m in "CDEF"}, build=json.loads((binaries / "extended.json").read_text()))
    write(out / "protocol.json", plan)
    for i, cell in enumerate(cells):
        print(datetime.now().isoformat(), cell["tag"], flush=True)
        subprocess.run(["flock", args.lock, "systemd-run", "--user", "--quiet", "--scope",
                        "-p", "MemoryMax=256M", "-p", "MemorySwapMax=0",
                        "taskset", "-c", cfg["cpus"], sys.executable, "-B", __file__,
                        peers, binaries, out, "--lock", args.lock, "--cell", str(i)], check=True)


if __name__ == "__main__":
    main()

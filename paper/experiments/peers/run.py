"""Register and run the compact, four-engine C experiment in serial order."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import struct
import subprocess
import sys
from datetime import datetime, timezone

HERE = Path(__file__).resolve().parent
SPEC = HERE.parent / "ycsb/compact/workloadc.spec"
ENGINES = ("route", "upstream", "disco", "remix")
SEEDS = [(13001, 17011), (13033, 17041), (13063, 17077), (13099, 17107)]
SETTINGS = dict(records=1_000_000, warm=1_048_576, ops=16_000_000, threads=8,
                fixed_warm_seed=11, cache_mib=0, restart_rocks=4, restart_route=4,
                budget_mib=256, swap_mib=0, cpus="0-15")
ENV = dict(E2_DISCO_CACHE="0", REMIX_CACHE_MIB="0", E2_DISCO_BLOOM="0")
EXPECTED = dict(route="E2 index=RouteReadTable mmap=1 bloom_native=10 cache_mib=0",
                upstream="E2 index=BlockBasedTable mmap=1 bloom_native=10 cache_mib=0",
                disco="disco dbits=1 bt_bloom=0 cache_mib=0 mt_mib=4 wal_mib=8",
                remix="registry=remixdb fs=bt suffix=.remix tags=1 dbits=0 cache_mib=0")


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def sha(p):
    with p.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def write(path, data):
    with path.open("x") as f:
        json.dump(data, f, indent=2)
        f.write("\n")


def inventory(db, engine):
    peers = engine in ("disco", "remix")
    files = {}
    for path in sorted(db.iterdir()):
        if path.suffix not in {".sst", ".remix", ".btx", ".ver"}:
            continue
        entry = dict(bytes=path.stat().st_size, sha256=sha(path))
        if path.suffix == ".remix":
            with path.open("rb") as f:
                f.seek(-288, 2)
                runs, keys, first, klen, last, llen, tags, dbits = struct.unpack("<6I2B", f.read(26))
            require(0 < runs <= 16 and runs == int(path.stem) % 100 and keys and
                    first + 32 == last and klen == llen == 32 and
                    (tags, dbits) == (1, int(engine == "disco")), path)
            entry.update(runs=runs, keys=keys, tags=tags, dbits=dbits)
        if path.suffix == ".btx":
            with path.open("rb") as f:
                f.seek(-28, 2)
                _, _, _, keys, _, bloom, leaf_bloom = struct.unpack("<7I", f.read(28))
            require(keys and bloom == leaf_bloom == 0, path)
        files[path.name] = entry
    expected = {".remix", ".btx"} if peers else {".sst"}
    require(expected <= {Path(p).suffix for p in files}, db)
    return files


def arm(binaries, target, plan, cell):
    group = Path("/sys/fs/cgroup") / Path("/proc/self/cgroup").read_text().strip().split("::")[1].lstrip("/")
    require((group / "memory.max").read_text().strip() == str(256 << 20), "memory cap")
    require((group / "memory.swap.max").read_text().strip() == "0", "swap")
    require(os.sched_getaffinity(0) == set(range(16)), "cpu set")
    engine = cell["engine"]
    cfg = plan["settings"]
    binary = binaries / (engine + "_get")
    files = plan["build"]["files"]
    require(sha(binary) == files[binary.name] and sha(binaries / "disco.so") == files["disco.so"],
            "client or library changed")
    require(sha(SPEC) == plan["build"]["sources"]["ycsb/compact/workloadc.spec"], "workload changed")
    out = target / cell["tag"]
    out.mkdir()
    db = out / "db"
    metadata = {}
    for phase in ("load", "run"):
        args = [binary, phase, db, SPEC, cfg["records"], cell["load"], cell["read"],
                cfg["warm"], cfg["ops"]]
        write(out / (phase + ".args.json"), list(map(str, args)))
        log = out / (phase + ".log")
        with log.open("x") as f:
            status = subprocess.run(list(map(str, args)), stdout=f, stderr=subprocess.STDOUT,
                                    env=os.environ | ENV).returncode
        events = dict(line.split() for line in (group / "memory.events").read_text().splitlines())
        metadata[phase] = dict(status=status, memory_events=events,
                               peak=int((group / "memory.peak").read_text()), log_sha256=sha(log))
        write(out / (phase + ".status.json"), metadata[phase])
        require(status == 0 and int(events["oom_kill"]) == 0, log)
        text = log.read_text()
        require(EXPECTED[engine] in text, log)
        match = re.search(r"oracle=(\d+) rows=(\d+)", text)
        require(match and int(match[2]) == cfg["records"], log)
        if phase == "load":
            oracle = match[1]
            if engine in ("disco", "remix"):
                require("drained=1 mt_bytes=0" in text, log)
            before = inventory(db, engine)
            write(out / "inventory.json", before)
        else:
            require(oracle == match[1] and f"verified={cfg['records']}\n" in text, log)
            require(inventory(db, engine) == before, "immutable file change")
    write(out / "complete.json", dict(cell=cell, oracle=oracle, metadata=metadata,
                                      stable_inventory_sha256=sha(out / "inventory.json")))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binaries", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--cell", type=int, help=argparse.SUPPRESS)
    parser.add_argument("--smoke", action="store_true", help="one small untabulated set")
    args = parser.parse_args()
    out, binaries = args.output.resolve(), args.binaries.resolve()
    if args.cell is not None:
        plan = json.loads((out / "protocol.json").read_text())
        require(sha(HERE / "run.py") == plan["runner_sha256"], "changed protocol")
        arm(binaries, out, plan, plan["cells"][args.cell])
        return
    out.mkdir(parents=True)
    cfg = dict(SETTINGS)
    seeds = SEEDS
    if args.smoke:
        cfg.update(records=100_000, warm=32768, ops=65536)
        seeds = [(42, 43)]
    cells = []
    for i, (load, read) in enumerate(seeds):
        for j, engine in enumerate(ENGINES[i:] + ENGINES[:i]):
            cells.append(dict(tag=f"{load}-{engine}", engine=engine, load=load, read=read, position=j+1))
    protocol = dict(registered_utc=datetime.now(timezone.utc).isoformat(), settings=cfg,
                    cells=cells, environment=ENV, runner_sha256=sha(HERE / "run.py"),
                    build=json.loads((binaries / "build.json").read_text()))
    write(out / "protocol.json", protocol)
    for i, cell in enumerate(cells):
        print(cell["tag"], flush=True)
        subprocess.run(["systemd-run", "--user", "--quiet", "--scope",
                        "-p", "MemoryMax=256M", "-p", "MemorySwapMax=0",
                        "taskset", "-c", cfg["cpus"], sys.executable, "-B", __file__,
                        binaries, out, "--cell", str(i)], check=True)


if __name__ == "__main__":
    main()

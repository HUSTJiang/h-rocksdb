"""Run the ten-million-record native db_bench comparison on frozen candidates."""

import argparse
import csv
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time


RECORDS = 10_000_000
KEY_BYTES = 32
VALUE_BYTES = 256
WORKERS = 8
GETS = 3_200_000
MEMORY_MIB = 1024
SEEDS = [(9929, 10037), (9941, 10039), (9973, 10061)]
ROOT = Path(__file__).resolve().parents[2]


def save(path, value):
    path.write_text(json.dumps(value, indent=2) + "\n")


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def prepare(raw, build, rebuilt=None):
    raw.mkdir(parents=True, exist_ok=False)
    libraries = {}
    point = Path(__file__).resolve().parent / "point" / "fixtures.json"
    native = json.loads(point.read_text())["native"]
    binaries = {"route": "route-restart-candidate/db_bench_audit",
                "upstream": "route-size-nov30/tools/upstream/db_bench_audit"}
    for engine, binary in binaries.items():
        fixture, = [r for r in native if r["tag"] == engine + "-7193"]
        load, = [s for s in fixture["steps"] if s["name"] == "load"]
        assert load["cpus"] == "0-15"
        exe = (rebuilt / (engine + "_db_bench")).resolve() if rebuilt else build / binary
        flags = dict(a.removeprefix("--").split("=", 1) for a in load["args"])
        for name in ["db", "writes", "threads", "num", "seed", "benchmarks"]:
            del flags[name]
        flags.update(key_size=str(KEY_BYTES), value_size=str(VALUE_BYTES))
        assert flags["cache_size"] == "0" and flags["mmap_read"] == "1"
        assert flags["block_restart_interval"] == ("4" if engine == "route" else "16")
        ref = fixture["measured_sha256"]
        actual = digest(exe)
        if rebuilt is None and actual != ref:
            raise ValueError(f"{engine} executable differs from its measured version")
        libraries[engine] = dict(binary=str(exe), sha256=actual, flags=flags)
        if rebuilt is not None:
            libraries[engine]["measured_sha256"] = ref
    save(raw / "protocol.json", dict(
        seeds=SEEDS, records=RECORDS, gets=GETS, value_bytes=VALUE_BYTES,
        key_bytes=KEY_BYTES, workers=WORKERS, memory_mib=MEMORY_MIB,
        swap_mib=0, engines=libraries, distribution="uniform, all hits",
        warmup="readtocache visits every record before timed readrandom",
        load="single writer, filluniquerandom, flush, waitforcompaction, levelstats",
        pairing="Independent load per engine/seed, engine order alternates.",
    ))


def statistic(log, name):
    m = re.search(r"\b" + name + r"\s+:\s+[\d.]+ micros/op (\d+) ops/sec "
                  r"([\d.]+) seconds (\d+) operations;", log)
    if not m:
        raise RuntimeError(f"No complete {name} window")
    return int(m[1]), float(m[2]), int(m[3]), m.end()


def execute(raw, engine, load, seed):
    protocol = json.loads((raw / "protocol.json").read_text())
    spec = protocol["engines"][engine]
    exe = Path(spec["binary"])
    assert digest(exe) == spec["sha256"]
    cg = Path("/sys/fs/cgroup") / Path("/proc/self/cgroup").read_text().strip().split("::")[1].lstrip("/")
    assert (cg / "memory.max").read_text().strip() == str(MEMORY_MIB * 1024**2)
    assert (cg / "memory.swap.max").read_text().strip() == "0"
    assert os.sched_getaffinity(0) == set(range(16))
    cell = raw / f"{engine}-{load}"
    cell.mkdir(exist_ok=False)
    flags = {**spec["flags"], "num": RECORDS, "db": cell / "db", "seed": load}

    def run(phase, cores, **options):
        args = ["taskset", "-c", cores, str(exe)]
        args.extend(f"--{k}={v}" for k, v in (flags | options).items())
        save(cell / f"{phase}.args.json", args)
        dest = cell / f"{phase}.log"
        with dest.open("x") as stream:
            result = subprocess.run(args, stdout=stream, stderr=subprocess.STDOUT)
        if result.returncode:
            events = dict(line.split() for line in (cg / "memory.events").read_text().splitlines())
            save(cell / "error.json", dict(phase=phase, exit=result.returncode, events=events))
            result.check_returncode()
        return dest.read_text()

    begin = time.monotonic()
    loaded = run("load", "0-15", threads=1, writes=RECORDS,
                 benchmarks="filluniquerandom,flush,waitforcompaction,levelstats")
    load_s = time.monotonic() - begin
    put_rate, _, n, _ = statistic(loaded, "filluniquerandom")
    assert n == RECORDS and re.search(r"waitforcompaction\([^\n]+\): finished", loaded)
    def inventory():
        return {p.name: [p.stat().st_size, p.stat().st_mtime_ns]
                for p in sorted((cell / "db").glob("*.sst"))}

    before = inventory()
    assert before
    save(cell / "inventory.json", before)
    text = run("read", "0-7", use_existing_db=1, threads=WORKERS, reads=GETS // WORKERS,
               paper_read_seed=seed, benchmarks="readtocache,readrandom")
    assert statistic(text, "readtocache")[2] == RECORDS
    qps, seconds, gets, end = statistic(text, "readrandom")
    assert GETS == gets and inventory() == before
    audits = re.findall(r"point_audit tid=(\d+) found=(\d+) reads=(\d+) bytes=(\d+)", text)
    ops = GETS // WORKERS
    assert sorted(tuple(map(int, a)) for a in audits) == [
        (t, ops, ops, ops * (KEY_BYTES + VALUE_BYTES)) for t in range(WORKERS)]
    events = dict(line.split() for line in (cg / "memory.events").read_text().splitlines())
    assert int(events["oom_kill"]) == 0
    p99 = float(re.search(r"Percentiles:[^\n]*? P99: ([\d.]+)", text[end:])[1])
    save(cell / "result.json", dict(
        engine=engine, load=load, read=seed, records=n, gets=gets, qps=qps,
        seconds=seconds, p99_us=p99, sst_bytes=sum(size for size, mtime in before.values()),
        files=len(before), ingest_qps=put_rate, load_drain_s=load_s,
        peak_bytes=int((cg / "memory.peak").read_text()), events=events,
    ))


def campaign(raw):
    all_rows = []
    failures = []
    for i, (load, seed) in enumerate(SEEDS):
        order = ("upstream", "route") if i % 2 else ("route", "upstream")
        for engine in order:
            cell = raw / f"{engine}-{load}"
            failure = cell / "confirmed-oom.json"
            if not (cell / "result.json").is_file() and not failure.exists():
                unit = f"routelsm-large-{engine}-{load}"
                command = ["systemd-run", "--user", "--scope", "--quiet", "--unit", unit,
                           "-p", f"MemoryMax={MEMORY_MIB}M", "-p", "MemorySwapMax=0",
                           "taskset", "-c", "0-15", sys.executable, __file__, "cell",
                           "--out", str(raw), "--engine", engine,
                           "--load", str(load), "--read", str(seed)]
                print(cell.name, flush=True)
                run = subprocess.run(command)
                if run.returncode:
                    why = subprocess.run(["systemctl", "--user", "show", unit + ".scope",
                                          "--property=Result,MemoryMax,MemorySwapMax,InvocationID"],
                                         capture_output=True, text=True)
                    error_file = cell / "error.json"
                    error = json.loads(error_file.read_text()) if error_file.exists() else {}
                    if "Result=oom-kill" not in why.stdout and int(error.get("events", {}).get("oom_kill", 0)) < 1:
                        run.check_returncode()
                    stage = "read" if (cell / "read.log").exists() else "load"
                    save(failure, dict(engine=engine, load=load, read=seed, phase=stage,
                                       scope=why.stdout, error=error))
            if failure.is_file():
                failures.append(json.loads(failure.read_text()))
                continue
            row = json.loads((cell / "result.json").read_text())
            assert (row["load"], row["read"], row["engine"]) == (load, seed, engine)
            all_rows.append(row)
    save(raw / "failures.json", failures)
    assert len(all_rows) + len(failures) == 2 * len(SEEDS)
    if not all_rows:
        return
    with (raw / "windows.csv").open("w", newline="") as stream:
        columns = [k for k in all_rows[0] if k != "events"]
        writer = csv.DictWriter(stream, columns, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(all_rows)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=["register", "run", "cell"])
    parser.add_argument("--out", type=Path, default=ROOT / "build/route-dec12/large")
    parser.add_argument("--build", type=Path, default=ROOT / "build")
    parser.add_argument("--binaries", type=Path, help="Register locally rebuilt route_db_bench and upstream_db_bench")
    parser.add_argument("--engine", choices=["route", "upstream"])
    parser.add_argument("--load", type=int)
    parser.add_argument("--read", type=int)
    options = parser.parse_args()
    output = options.out.resolve()
    if options.mode == "register":
        prepare(output, options.build.resolve(), options.binaries)
    elif options.mode == "run":
        campaign(output)
    else:
        execute(output, options.engine, options.load, options.read)

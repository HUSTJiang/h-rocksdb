"""Compare the two archived RouteLSM reader builds on identical, already loaded SSTs."""
import argparse
import csv
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys


HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
from native_large import statistic


SEEDS = [(7193, 11117), (7211, 11149), (7219, 11173)]
ORDERS = [("frozen", "upstream", "baseline"), ("baseline", "frozen", "upstream"),
          ("upstream", "baseline", "frozen")]
BINARIES = {"frozen": ("route-restart-candidate/db_bench_audit", "2b7e21caa2d75ddf6c8b40b3c4eef063daf6026bdb245a859ef1d8a910e75586"),
            "baseline": ("route-size-nov30/tools/fork/db_bench_audit", "9197768f4c8e0cf8d5d4c835aabbc152fb27a4b55fa0266e19e0ed81303e359b"),
            "upstream": ("route-size-nov30/tools/upstream/db_bench_audit", "367bd21e68c0c0c6575c46e2e43bd8457b36958cbf467f2ff3812182bb9bfbb1")}


def digest(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def write(path, data):
    path.write_text(json.dumps(data, indent=2) + "\n")


def ssts(db):
    return {f.name: digest(f) for f in sorted(db.glob("*.sst"))}


def register(out, fixtures, binaries, rebuilt=None):
    specs = json.loads((HERE / "fixtures.json").read_text())["native"]
    windows = []
    for i, (load, read) in enumerate(SEEDS):
        for variant in ORDERS[i]:
            engine = "upstream" if variant == "upstream" else "route"
            spec, = [r for r in specs if r["tag"] == f"{engine}-{load}"]
            step, = [r for r in spec["steps"] if r["name"].startswith("t8-")]
            if rebuilt is None:
                exe = binaries / BINARIES[variant][0]
                binary_sha = digest(exe)
                assert binary_sha == BINARIES[variant][1]
            else:
                names = {"frozen": "route_db_bench", "baseline": "baseline_route_db_bench",
                         "upstream": "upstream_db_bench"}
                exe = rebuilt / names[variant]
                binary_sha = digest(exe)
            flags = [f"--paper_read_seed={read}" if a.startswith("--paper_read_seed=") else a
                     for a in step["args"]]
            assert "--use_existing_db=1" in flags and "--benchmarks=readtocache,readrandom" in flags
            assert step["native_audit"] == [8, 3_000_000] and step["cpus"] == "0-7"
            source = fixtures / spec["tag"] / "db"
            assert source.is_dir()
            windows.append(dict(variant=variant, load=load, read=read, source=str(source),
                                binary=str(exe), sha256=binary_sha, flags=flags))
            if rebuilt is not None:
                windows[-1]["measured_sha256"] = BINARIES[variant][1]
    out.mkdir(parents=True, exist_ok=False)
    write(out / "protocol.json", windows)


def run_window(out, w):
    name = f"{w['variant']}-{w['load']}"
    cell = out / name
    cell.mkdir()
    cg = Path("/sys/fs/cgroup") / Path("/proc/self/cgroup").read_text().strip().split("::")[1].lstrip("/")
    assert (cg / "memory.max").read_text().strip() == str(256 * 2**20)
    assert (cg / "memory.swap.max").read_text().strip() == "0" and os.sched_getaffinity(0) == set(range(16))
    db = cell / "db"
    source = Path(w["source"])
    shutil.copytree(source, db)
    before = ssts(db)
    assert before and before == ssts(source)
    assert digest(Path(w["binary"])) == w["sha256"]
    args = ["taskset", "-c", "0-7", w["binary"], *[a.replace("{db}", str(db)) for a in w["flags"]]]
    with (cell / "read.log").open("x") as log:
        subprocess.run(args, stdout=log, stderr=subprocess.STDOUT, check=True)
    text = (cell / "read.log").read_text()
    assert statistic(text, "readtocache")[2] == 1_000_000
    qps, seconds, ops, end = statistic(text, "readrandom")
    audit = re.findall(r"point_audit tid=(\d+) found=(\d+) reads=(\d+) bytes=(\d+)", text)
    assert sorted(tuple(map(int, a)) for a in audit) == [(t, 3000000, 3000000, 336000000) for t in range(8)]
    assert ops == 24_000_000 and before == ssts(db)
    assert dict(l.split() for l in (cg / "memory.events").read_text().splitlines())["oom_kill"] == "0"
    p99 = float(re.search(r"Percentiles:[^\n]*? P99: ([\d.]+)", text[end:])[1])
    result = dict(variant=w["variant"], load=w["load"], read=w["read"], ops=ops,
                  qps=qps, seconds=seconds, p99_us=p99, files=len(before),
                  sst_sha256=hashlib.sha256(json.dumps(before, sort_keys=True).encode()).hexdigest(),
                  executable_sha256=w["sha256"])
    write(cell / "result.json", result)


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("mode", choices=["register", "run", "cell"])
    p.add_argument("--out", type=Path, required=True)
    p.add_argument("--fixtures", type=Path)
    p.add_argument("--build", type=Path)
    p.add_argument("--binaries", type=Path, help="Directory of independently rebuilt executables")
    p.add_argument("--index", type=int)
    args = p.parse_args()
    out = args.out.resolve()
    if args.mode == "register":
        if args.fixtures is None or (args.build is None) == (args.binaries is None):
            p.error("registration requires --fixtures and either --build or --binaries")
        register(out, args.fixtures.resolve(), args.build.resolve() if args.build else None,
                 args.binaries.resolve() if args.binaries else None)
    else:
        plans = json.loads((out / "protocol.json").read_text())
        if args.mode == "cell":
            run_window(out, plans[args.index])
        else:
            rows = []
            for i, w in enumerate(plans):
                tag = f"{w['variant']}-{w['load']}"
                print(tag, flush=True)
                result = out / tag / "result.json"
                if not result.exists():
                    subprocess.run(["systemd-run", "--user", "--scope", "--quiet", "-p", "MemoryMax=256M",
                                    "-p", "MemorySwapMax=0", "taskset", "-c", "0-15", sys.executable,
                                    __file__, "cell", "--out", str(out), "--index", str(i)], check=True)
                rows.append(json.loads(result.read_text()))
            for load, _ in SEEDS:
                matched = [r for r in rows if r["load"] == load and r["variant"] != "upstream"]
                assert len(matched) == 2 and len({r["sst_sha256"] for r in matched}) == 1
            with (out / "windows.csv").open("w", newline="") as f:
                writer = csv.DictWriter(f, fieldnames=rows[0])
                writer.writeheader()
                writer.writerows(rows)

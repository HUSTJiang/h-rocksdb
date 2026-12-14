"""Two targeted parameter tests. Match full-value clients and keep WAL and checksums."""
import argparse
import fcntl
from datetime import datetime, timezone
import os
from pathlib import Path
import sys
import subprocess

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
sys.path.insert(0, str(HERE.parent / "peers"))
from peers.run import sha, write, require, SETTINGS
from peers.mixed import suite
from dbbench import run as dbbench
from tuning.worker import read_json

SETS = [(53003, 63011), (53047, 63059), (53101, 63113), (53147, 63161)]
CONFIG = dict(hit10=("control", "block1k", "restart1", "disco", "remix"),
              B=("control", "bloom", "pipeline", "disco", "remix"))
OPS = {"hit10": 16_000_000, "B": 8_388_608}


def schedule():
    for i, (load, read) in enumerate(SETS):
        for test in (("hit10", "B") if i % 2 == 0 else ("B", "hit10")):
            arms = CONFIG[test]
            order = arms[i:] + arms[:i]
            if test == "B":
                order = order[::-1]
            for pos, name in enumerate(order, 1):
                engine = name if name in ("disco", "remix") else "route"
                yield dict(tag=f"{test}-{load}-{name}", engine=engine, workload=test, load=load,
                           read=read, position=pos, order=pos, variant=name, ops=OPS[test], misses=[10])


def capture(binaries, output):
    output.mkdir(parents=True, exist_ok=False)
    write(output/"registration.json", dict(created=datetime.now(timezone.utc).isoformat(),
         build=read_json(binaries/"trials.json"), bin=str(binaries), cells=list(schedule()),
         specs={k:sha(suite.spec(k)) for k in "CB"}, settings=dict(SETTINGS, ops=OPS),
         drivers={str(p.relative_to(HERE.parent)):sha(p) for p in [
            HERE/"execute.py", Path(suite.__file__), Path(dbbench.__file__), HERE.parent/"peers/run.py"]}))


def apply(plan, out, i):
    cell = plan["cells"][i]
    bins = Path(plan["bin"])
    for f, digest in plan["drivers"].items():
        require(sha(HERE.parent/f)==digest, "changed driver")
    os.environ["ROUTE_TRIAL"] = cell["variant"]
    if cell["workload"] == "B":
        suite.arm(bins, bins, out, dict(build=plan["build"]["mixed"], specs=plan["specs"],
                  settings=plan["settings"]), cell)
    else:
        dbbench.arm(bins, out/cell["tag"], dict(build=plan["build"]["native"],
                    records=plan["settings"]["records"], ops=cell["ops"]), cell)


def run(out, lock):
    plan = read_json(out / "registration.json")
    require(plan["cells"] == list(schedule()), "schedule")
    for i, cell in enumerate(plan["cells"]):
        folder = out / cell["tag"]
        if folder.exists():
            require((folder/("results.json" if cell["workload"] == "hit10" else "complete.json")).is_file(),
                    "Review interrupted arm before continuing")
            continue
        with lock.open("a") as stream:
            fcntl.flock(stream, fcntl.LOCK_EX)
            print(datetime.now().isoformat(), i, cell["tag"], flush=True)
            subprocess.run(["systemd-run", "--user", "--scope", "--quiet",
                            "-p", "MemoryMax=256M", "-p", "MemorySwapMax=0", "taskset", "-c", "0-15",
                            sys.executable, "-B", HERE/"execute.py", "measure", "--out", out,
                            "--cell", str(i)], check=True)
    print("Complete", len(plan["cells"]))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("register", "run", "measure"))
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--bin", type=Path)
    parser.add_argument("--lock", type=Path, default=Path("build/route-measure-dec12.lock"))
    parser.add_argument("--cell", type=int)
    a = parser.parse_args()
    out = a.out.resolve()
    if a.action == "register":
        capture(a.bin.resolve(), out)
    elif a.action == "measure":
        apply(read_json(out/"registration.json"), out, a.cell)
    else:
        run(out, a.lock.resolve())

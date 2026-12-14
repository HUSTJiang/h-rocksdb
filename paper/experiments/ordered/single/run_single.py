"""Fresh B pairs for the iterator count x representation experiment."""
import argparse
from datetime import datetime, timezone
import fcntl
import json
import os
from pathlib import Path
import subprocess
import sys
HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
import run_ordered
from run_ordered import CFG, EX, require, sha, suite, write

SEEDS = ((87013, 97019), (87037, 97049), (87061, 97073), (87083, 97099),
         (87107, 97111), (87139, 97147), (87157, 97169), (87179, 97187))
ARMS = ("hash_twice", "sorted_once", "disco", "sorted_twice", "hash_once", "remix")


def schedule():
    for i, (load, read) in enumerate(SEEDS):
        duration = "short" if i < 4 else "long"
        names = ARMS if i < 4 else ("hash_twice", "sorted_once")
        if i in (2, 3):
            names = names[3:] + names[:3]
        for j, name in enumerate(names[::-1] if i % 2 else names, 1):
            peer = name in ("remix", "disco")
            yield dict(tag=f"{duration}-{load}-{name}", arm=name, duration=duration,
                       engine=name if peer else "route", binary="hash_twice" if peer else name,
                       workload="B", variant=name if peer else "both", position=j,
                       ops=CFG["ops"] * (1 if i < 4 else 4), load=load, read=read)


def drivers():
    return {**run_ordered.drivers(), **{str(f.relative_to(EX)): sha(f) for f in (
        HERE/"run_single.py", HERE/"build_single.py", HERE/"flush.patch")}}


def register(out, b):
    meta = json.loads((b/"build.json").read_text())
    for name, arm in meta["arms"].items():
        require(all(sha(b/name/k) == v for k,v in arm["files"].items()), "binary hash")
        require(sha(b/name/"librocksdb.a") == arm["library"], "library hash")
    for name, branch in meta["branches"].items():
        require(sha(b/name/"db/flush_job.cc") == branch["source"], "flush source")
    out.mkdir(parents=True)
    write(out/"registration.json", dict(registered=datetime.now(timezone.utc).isoformat(),
          bin=str(b), binaries=meta, cells=list(schedule()), settings=CFG, drivers=drivers(),
          specs={k:sha(suite.spec(k)) for k in "CB"}))


def run(out, lock, index):
    plan = json.loads((out/"registration.json").read_text())
    require(plan["cells"] == list(schedule()) and plan["drivers"] == drivers()
            and plan["settings"] == CFG, "registration")
    if index is not None:
        c = plan["cells"][index]
        os.environ.update(WRITER_POLICY="hash", ROUTE_TRIAL=c["variant"])
        b = Path(plan["bin"])/c["binary"]
        files = plan["binaries"]["arms"][c["binary"]]["files"]
        plan["build"] = dict(files=files, loaded_with=dict(files=files))
        suite.arm(b, b, out, plan, c)
        return
    for j, c in enumerate(plan["cells"]):
        with lock.open("a") as stream:
            fcntl.flock(stream, fcntl.LOCK_EX)
            folder = out/c["tag"]
            if folder.exists():
                require((folder/"complete.json").is_file(), "Review incomplete cell")
                continue
            print(datetime.now().isoformat(), c["tag"], flush=True)
            subprocess.run(["systemd-run", "--user", "--scope", "--quiet", "-p", "MemoryMax=256M",
                            "-p", "MemorySwapMax=0", "taskset", "-c", "0-15", sys.executable, "-B",
                            HERE/"run_single.py", "run", "--out", out, "--cell", str(j)], check=True)
    print("complete", len(plan["cells"]))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["register", "run"])
    parser.add_argument("--bin", type=Path, default=Path("build/route-ordered/single_bin"))
    parser.add_argument("--out", type=Path, default=Path("build/route-ordered/single"))
    parser.add_argument("--lock", type=Path, default=Path("build/route-measure-dec12.lock"))
    parser.add_argument("--cell", type=int)
    args = parser.parse_args()
    if args.action == "register":
        register(args.out.resolve(), args.bin.resolve())
    else:
        run(args.out.resolve(), args.lock.resolve(), args.cell)

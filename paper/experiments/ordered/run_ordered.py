"""Register fresh compact YCSB B pairs, then run one database per exclusive lock."""
import argparse
from datetime import datetime, timezone
import fcntl
import json
import os
from pathlib import Path
import subprocess
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent/"writers"))
from run_b import CFG, EX, inputs, require, sha, suite, write

SEEDS = ((85201, 95203), (85237, 95239), (85261, 95273), (85297, 95311),
         (85313, 95327), (85349, 95353), (85363, 95369), (85381, 95389))
ARMS = ("hash", "remix", "base", "disco", "sorted")


def schedule():
    for i, (load, read) in enumerate(SEEDS):
        short = i < 4
        names = ARMS if short else ("hash", "sorted")
        if i in (2, 3):
            names = names[2:] + names[:2]
        duration = "short" if short else "long"
        for j, name in enumerate(names[::-1] if i % 2 else names, 1):
            engine = name if name in ("remix", "disco") else "route"
            yield dict(tag=f"{duration}-{load}-{name}", arm=name, engine=engine,
                       duration=duration, binary="sorted" if name == "sorted" else "hash",
                       workload="B", variant="both" if engine == "route" else engine,
                       position=j, ops=CFG["ops"] * (1 if short else 4), load=load, read=read)


def drivers():
    return {**inputs(), **{str(f.relative_to(EX)): sha(f) for f in (
        HERE/"run_ordered.py", HERE/"build_ordered.py", HERE/"ordered.patch", EX/"ycsb/compiler.json")}}


def register(out, b):
    meta = json.loads((b/"build.json").read_text())
    for name, arm in meta["arms"].items():
        require(all(sha(b/name/k) == v for k,v in arm["files"].items()), "binary hash")
        require(sha(b/name/"memtable/hash_linklist_rep.cc") == arm["source"], "source hash")
    out.mkdir(parents=True)
    write(out/"registration.json", dict(registered=datetime.now(timezone.utc).isoformat(),
        bin=str(b), binaries=meta, cells=list(schedule()), settings=CFG, drivers=drivers(),
        specs={k:sha(suite.spec(k)) for k in "CB"}))


def run(out, lock, index):
    plan = json.loads((out/"registration.json").read_text())
    require(plan["cells"] == list(schedule()) and drivers() == plan["drivers"]
            and plan["settings"] == CFG, "registered plan")
    if index is not None:
        c = plan["cells"][index]
        policy = "hash" if c["arm"] == "sorted" else c["arm"]
        os.environ.update(WRITER_POLICY=policy, ROUTE_TRIAL=c["variant"])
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
                            HERE/"run_ordered.py", "run", "--out", out, "--cell", str(j)], check=True)
    print("complete", len(plan["cells"]))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["register", "run"])
    parser.add_argument("--bin", type=Path, default=Path("build/route-ordered/bin"))
    parser.add_argument("--out", type=Path, default=Path("build/route-ordered/b"))
    parser.add_argument("--lock", type=Path, default=Path("build/route-measure-dec12.lock"))
    parser.add_argument("--cell", type=int)
    args = parser.parse_args()
    if args.action == "register":
        register(args.out.resolve(), args.bin.resolve())
    else:
        run(args.out.resolve(), args.lock.resolve(), args.cell)

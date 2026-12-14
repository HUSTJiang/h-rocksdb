"""Register matched YCSB-B loads before measuring any member of a study."""
import argparse
from datetime import datetime, timezone
import fcntl
import json
import os
from pathlib import Path
import subprocess
import sys

HERE = Path(__file__).resolve().parent
EX = HERE.parent
sys.path.insert(0, str(EX/"writers"))
from run_b import CFG, inputs, require, sha, suite, write


def schedule(plan):
    arms = list(plan["arms"])
    for i, (load, read) in enumerate(plan["seeds"]):
        offset = (i//2 * plan["stride"]) % len(arms)
        order = arms[offset:] + arms[:offset]
        for j, arm in enumerate(order[::-1] if i%2 else order, 1):
            engine = arm if arm in ("disco", "remix") else "route"
            settings = plan["arms"][arm]
            yield dict(tag=f"{load}-{arm}", arm=arm, engine=engine, position=j,
                       binary=settings.get("binary", "reference"), ops=plan["ops"],
                       workload="B", load=load, read=read,
                       settings={**plan["reference"], **settings} if engine == "route" else {})


def drivers():
    return {**inputs(), **{str(f.relative_to(EX)):sha(f) for f in (
        HERE/"run.py", HERE/"adapter.cc", HERE/"build.py", EX/"ycsb/compiler.json")}}


def register(spec, out, bin_root):
    plan = json.loads(spec.read_text())
    cells = list(schedule(plan))
    builds = {}
    for name in sorted({c["binary"] for c in cells}):
        d = bin_root/name
        meta = json.loads((d/"build.json").read_text())
        require(meta["name"] == name and meta["adapter"] == sha(HERE/"adapter.cc"), name)
        require(all(sha(d/k) == h for k,h in meta["files"].items()), "binary hashes")
        builds[name] = meta
    out.mkdir(parents=True)
    write(out/"registration.json", dict(registered=datetime.now(timezone.utc).isoformat(),
          bin=str(bin_root), binaries=builds, design=plan, cells=cells, drivers=drivers(),
          settings=dict(CFG, ops=plan["ops"]), specs={k:sha(suite.spec(k)) for k in "CB"}))


def run(out, lock, index):
    p = json.loads((out/"registration.json").read_text())
    require(p["cells"] == list(schedule(p["design"])) and drivers() == p["drivers"], "protocol")
    if index is not None:
        c = p["cells"][index]
        b = Path(p["bin"])/c["binary"]
        files = p["binaries"][c["binary"]]["files"]
        p["build"] = dict(files=files, loaded_with=dict(files=files))
        os.environ.update({"RL_"+k.upper():str(v) for k,v in c["settings"].items()})
        suite.arm(b, b, out, p, c)
        return
    for j, cell in enumerate(p["cells"]):
        with lock.open("a") as f:
            fcntl.flock(f, fcntl.LOCK_EX)
            folder = out/cell["tag"]
            if folder.exists():
                require((folder/"complete.json").is_file(), "Inspect incomplete window")
                continue
            print(datetime.now().isoformat(), cell["tag"], flush=True)
            subprocess.run(["systemd-run", "--user", "--scope", "--quiet", "-p", "MemoryMax=256M",
                    "-p", "MemorySwapMax=0", "taskset", "-c", "0-15", sys.executable, "-B",
                    HERE/"run.py", "run", "--out", out, "--cell", str(j)], check=True)
    print("complete", len(p["cells"]))


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("action", choices=("register","run"))
    p.add_argument("--spec", type=Path, default=HERE/"buffers.json")
    p.add_argument("--bin", type=Path, default=Path("build/route-triptych/bin"))
    p.add_argument("--lock", type=Path, default=Path("build/route-measure-dec12.lock"))
    p.add_argument("--out", type=Path, required=True)
    p.add_argument("--cell", type=int)
    a = p.parse_args()
    if a.action == "register":
        register(a.spec, a.out.resolve(), a.bin.resolve())
    else:
        run(a.out.resolve(), a.lock.resolve(), a.cell)

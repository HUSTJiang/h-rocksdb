"""Long, held-out comparison of the two single-construction policies."""
import argparse
from datetime import datetime, timezone
import fcntl
import json
import os
from pathlib import Path
import subprocess
import sys
import run_single as cross
from run_single import CFG, EX, HERE, require, sha, suite, write

SEEDS = ((87511,97517), (87523,97537), (87553,97561), (87583,97589))


def schedule():
    for i, (load, read) in enumerate(SEEDS):
        names = ("sorted_once", "hash_once")
        for pos, arm in enumerate(names if i in (0, 3) else names[::-1], 1):
            yield dict(tag=f"confirm-{load}-{arm}", arm=arm, duration="confirm",
                       binary=arm, engine="route", workload="B", variant="both",
                       position=pos, ops=CFG["ops"]*4, load=load, read=read)


def drivers():
    return {**cross.drivers(), "ordered/single/confirm.py":sha(HERE/"confirm.py")}


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("action",choices=("register","run"))
    p.add_argument("--out",type=Path,default=Path("build/route-ordered/confirm"))
    p.add_argument("--parent",type=Path,default=Path("build/route-ordered/single"))
    p.add_argument("--lock",type=Path,default=Path("build/route-measure-dec12.lock"))
    p.add_argument("--cell",type=int)
    a = p.parse_args()
    out = a.out.resolve()
    if a.action == "register":
        parent = json.loads((a.parent/"registration.json").read_text())
        require(parent["drivers"] == cross.drivers() and parent["cells"] == list(cross.schedule()),
                "parent design")
        out.mkdir(parents=True)
        write(out/"registration.json",dict(parent,registered=datetime.now(timezone.utc).isoformat(),
              cells=list(schedule()),drivers=drivers()))
        return
    plan = json.loads((out/"registration.json").read_text())
    require(plan["cells"] == list(schedule()) and plan["settings"] == CFG
            and plan["drivers"] == drivers(), "registration")
    if a.cell is not None:
        c = plan["cells"][a.cell]
        os.environ.update(WRITER_POLICY="hash", ROUTE_TRIAL="both")
        b = Path(plan["bin"])/c["binary"]
        files = plan["binaries"]["arms"][c["binary"]]["files"]
        plan["build"] = dict(files=files, loaded_with=dict(files=files))
        suite.arm(b, b, out, plan, c)
        return
    for j,c in enumerate(plan["cells"]):
        with a.lock.open("a") as stream:
            fcntl.flock(stream,fcntl.LOCK_EX)
            d = out/c["tag"]
            if d.exists():
                require((d/"complete.json").is_file(), "Review incomplete arm")
                continue
            print(datetime.now().isoformat(),c["tag"],flush=True)
            subprocess.run(["systemd-run","--user","--scope","--quiet","-p","MemoryMax=256M",
                           "-p","MemorySwapMax=0","taskset","-c","0-15",sys.executable,"-B",
                           HERE/"confirm.py","run","--out",out,"--cell",str(j)],check=True)
    print("complete",len(plan["cells"]))


if __name__ == "__main__":
    main()

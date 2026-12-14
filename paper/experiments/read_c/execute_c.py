"""Register and run a new compact YCSB C comparison with the existing client."""
import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import subprocess
import sys

HERE = Path(__file__).resolve().parent
BASE = HERE.parent
sys.path.insert(0, str(BASE / "peers"))
from run import SETTINGS, ENV, SEEDS as PREVIOUS, arm, write, sha, require

SEEDS = [(83501, 93501), (83529, 93529), (83561, 93561), (83601, 93601)]
ARMS = ("control", "block1k", "remix", "disco")


def schedule():
    # A balanced four-treatment design. Each ordered adjacent pair occurs once.
    for i, (load, read) in enumerate(SEEDS):
        for j, offset in enumerate((0, 1, 3, 2), start=1):
            name = ARMS[(i + offset) % 4]
            engine = "route" if name in ("control", "block1k") else name
            yield dict(tag=f"C-{load}-{name}", variant=name, engine=engine,
                       load=load, read=read, position=j)


def sources():
    return {str(p.relative_to(BASE)): sha(p) for p in
            (HERE / "execute_c.py", BASE / "peers/run.py", BASE / "targeted/build.py")}


def validate(plan):
    require(plan["drivers"] == sources() and plan["settings"] == SETTINGS
            and plan["environment"] == ENV and plan["cells"] == list(schedule()), "plan")
    require(not set(SEEDS).intersection(PREVIOUS), "prior seeds")
    for p, digest in plan["build"]["sources"].items():
        require(sha(BASE / p) == digest, "source " + p)
    require(plan["client"] == plan["build"]["files"]["common.o"], "YCSB-C common object")


def register(binaries, out):
    trial = json.loads((binaries / "trials.json").read_text())
    build = trial["mixed"]["loaded_with"]
    require(trial["build_script"] == sha(BASE / "targeted/build.py") and
            trial["adapter"] == sha(binaries / "candidate.cc"), "candidate")
    get, = [v for name, v in trial["client_objects"].items() if name.endswith("-get")]
    for name in ("route_get", "remix_get", "disco_get", "disco.so"):
        require(sha(binaries / name) == build["files"][name], name)
    plan = dict(created=datetime.now(timezone.utc).isoformat(), settings=SETTINGS, environment=ENV,
                cells=list(schedule()), drivers=sources(), build=build, client=get,
                candidate=trial["adapter"], adapter_object=trial["obj"])
    validate(plan)
    out.mkdir(parents=True)
    write(out / "protocol.json", plan)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("register", "run"))
    parser.add_argument("--bin", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--cell", type=int, help=argparse.SUPPRESS)
    parser.add_argument("--lock", type=Path, default=Path("build/route-measure-dec12.lock"))
    args = parser.parse_args()
    binaries, out = args.bin.resolve(), args.out.resolve()
    if args.action == "register":
        register(binaries, out)
        return
    plan = json.loads((out / "protocol.json").read_text())
    validate(plan)
    if args.cell is not None:
        c = plan["cells"][args.cell]
        os.environ["ROUTE_TRIAL"] = c["variant"]
        arm(binaries, out, plan, c)
        return
    for i, cell in enumerate(plan["cells"]):
        dest = out / cell["tag"]
        if dest.exists():
            require((dest / "complete.json").exists(), "partial database " + str(dest))
            continue
        print(datetime.now().isoformat(), "queued", i, cell["tag"], flush=True)
        subprocess.run(["flock", "-x", args.lock.resolve(), "systemd-run", "--user", "--quiet", "--scope",
                        "-p", "MemoryMax=256M", "-p", "MemorySwapMax=0",
                        "taskset", "-c", SETTINGS["cpus"], sys.executable, "-B", __file__,
                        "run", "--bin", binaries, "--out", out, "--cell", str(i)], check=True)
        print(datetime.now().isoformat(), "done", i, cell["tag"], flush=True)


if __name__ == "__main__":
    main()

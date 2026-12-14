"""Paired projection policies and a file mask in a single pinned reader."""
import argparse
import datetime as dt
import fcntl
import json
import os
from pathlib import Path
import subprocess as sp
import sys

HERE = Path(__file__).resolve().parent
import build

SEEDS = (611011, 611021, 611033, 611047, 611069, 611089)
SCHEDULES = ("interleaved", "eager")
REPETITIONS = 256


def schedule():
    return [dict(seed=seed, order=i, schedule=kind, tag=f"{kind}-{seed}")
            for i, seed in enumerate(SEEDS)
            for kind in SCHEDULES[::1 if i % 2 == 0 else -1]]


def spec(meta):
    return dict(build=meta, script=build.sha(HERE/"run.py"), keys=32000, cycles=2,
                repetitions=REPETITIONS, runs=schedule(), memory=256*1024**2,
                cpus=list(range(8)), swap=0)


def record(path, obj):
    with path.open("x") as stream:
        stream.write(json.dumps(obj, sort_keys=True, indent=2)+"\n")


def now():
    return dt.datetime.now(dt.timezone.utc).isoformat()


def meter(base, name):
    return (base/name).read_text().strip()


def once(path, exe, job, plan):
    group = Path("/sys/fs/cgroup") / Path("/proc/self/cgroup").read_text().strip().split("::")[1].lstrip("/")
    memory = int(meter(group, "memory.max"))
    swap = int(meter(group, "memory.swap.max"))
    cpus = sorted(os.sched_getaffinity(0))
    if (memory, swap, cpus) != (plan["memory"], plan["swap"], plan["cpus"]):
        raise ValueError("resource envelope")
    path.mkdir()
    args = [str(exe), "m6", str(path/"db"), str(plan["keys"]), str(job["seed"]),
            str(plan["cycles"]), job["schedule"], "0"]
    env = dict(os.environ, ROUTE_ORDER=str(job["order"]), ROUTE_REPETITIONS=str(REPETITIONS))
    start = now()
    with (path/"raw.log").open("x") as log:
        sp.run(args, env=env, check=True, stdout=log, stderr=sp.STDOUT)
    events = {k:int(v) for k, v in (s.split() for s in meter(group,"memory.events").splitlines())}
    if events["oom"] or events["oom_kill"]:
        raise RuntimeError("out of memory")
    record(path/"result.json", dict(job=job, cpu=cpus, memory=memory, swap=swap,
           peak=int(meter(group,"memory.peak")), events=events, start=start,
           end=now(), sha256=build.sha(path/"raw.log")))


def run(binary, raw, lock, index):
    exe = binary/"bench"
    meta = json.loads((binary/"build.json").read_bytes())
    if meta["bench"] != build.sha(exe) or meta["inputs"] != build.hashes():
        raise ValueError("rebuild the checkpoint benchmark")
    plan = spec(meta)
    if not raw.exists() and index is None:
        raw.mkdir()
        record(raw/"plan.json", plan)
    if json.loads((raw/"plan.json").read_bytes()) != plan:
        raise ValueError("protocol drift")
    if index is not None:
        job = schedule()[index]
        once(raw/job["tag"], exe, job, plan)
        return
    for i, job in enumerate(plan["runs"]):
        path = raw/job["tag"]
        if (path/"result.json").is_file():
            if build.sha(path/"raw.log") != json.loads((path/"result.json").read_bytes())["sha256"]:
                raise ValueError(job["tag"])
            continue
        if path.exists():
            raise RuntimeError("incomplete observation " + job["tag"])
        with lock.open("a") as f:
            fcntl.flock(f, fcntl.LOCK_EX)
            sp.run(["systemd-run","--user","--scope","--quiet","-p","MemoryMax=256M",
                    "-p","MemorySwapMax=0","taskset","-c","0-7",sys.executable,"-B",
                    HERE/"run.py",binary,raw,"--job",str(i)], check=True)
        print(now(), i+1, job["tag"], flush=True)


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("binary", type=Path)
    p.add_argument("raw", type=Path)
    p.add_argument("--lock", type=Path, default=Path("build/route-measure-dec12.lock"))
    p.add_argument("--job", type=int)
    a = p.parse_args()
    run(a.binary.resolve(), a.raw.resolve(), a.lock.resolve(), a.job)

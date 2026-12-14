"""Cross continuation policies on the same files and request streams."""
import argparse
import datetime as dt
import fcntl
import json
import os
from pathlib import Path
import subprocess as sp
import sys

HERE = Path(__file__).resolve().parent
import build_resume as build

SEEDS=(904021,904067,904099,904153,904181,904223)
SCENARIOS=((3,18),(8,22),(3,22),(8,18))


def schedule(pilot):
    cells=[]
    for i,seed in enumerate((899999,) if pilot else SEEDS):
        entries=SCENARIOS[i%4:]+SCENARIOS[:i%4]
        if i%2:
            entries=entries[::-1]
        for files,bits in entries:
            if pilot and (files,bits) not in ((3,18),(8,22)):
                continue
            cells.append(dict(seed=seed,files=files,bits=bits,order=i,
                              tag=f"{files}f-{seed}-b{bits}"))
    return cells


def spec(meta,pilot):
    return dict(build=meta,script=build.digest(HERE/"run_resume.py"),keys=300000,
                smoke=pilot,ops=262144 if pilot else 4194304,sample=65536,
                runs=schedule(pilot),memory=256*1024**2,cpus=list(range(16)),swap=0)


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
    args = [str(exe), str(path/"db"), *(str(job[k]) for k in ("seed","files","bits","order")),
            str(plan["ops"])]
    start = now()
    with (path/"raw.log").open("x") as log:
        sp.run(args, check=True, stdout=log, stderr=sp.STDOUT)
    events = {k:int(v) for k, v in (s.split() for s in meter(group,"memory.events").splitlines())}
    if events["oom"] or events["oom_kill"]:
        raise RuntimeError("out of memory")
    record(path/"result.json", dict(job=job, cpu=cpus, memory=memory, swap=swap,
           peak=int(meter(group,"memory.peak")), events=events, start=start,
           end=now(), sha256=build.digest(path/"raw.log")))


def run(binary, raw, lock, index, pilot):
    exe = binary/"resume"
    meta = json.loads((binary/"build.json").read_bytes())
    if meta["binary"] != build.digest(exe) or meta["inputs"] != build.sources():
        raise ValueError("rebuild the continuation benchmark")
    plan = spec(meta,pilot)
    if not raw.exists() and index is None:
        raw.mkdir()
        record(raw/"plan.json", plan)
    if json.loads((raw/"plan.json").read_bytes()) != plan:
        raise ValueError("protocol drift")
    if index is not None:
        job = plan["runs"][index]
        once(raw/job["tag"], exe, job, plan)
        return
    for i, job in enumerate(plan["runs"]):
        path = raw/job["tag"]
        if (path/"result.json").is_file():
            if build.digest(path/"raw.log") != json.loads((path/"result.json").read_bytes())["sha256"]:
                raise ValueError(job["tag"])
            continue
        if path.exists():
            raise RuntimeError("incomplete observation " + job["tag"])
        with lock.open("a") as f:
            fcntl.flock(f, fcntl.LOCK_EX)
            sp.run(["systemd-run","--user","--scope","--quiet","-p","MemoryMax=256M",
                    "-p","MemorySwapMax=0","taskset","-c","0-15",sys.executable,"-B",
                    HERE/"run_resume.py",binary,raw,"--job",str(i),*(["--pilot"] if pilot else [])], check=True)
        print(now(), i+1, job["tag"], flush=True)


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("binary", type=Path)
    p.add_argument("raw", type=Path)
    p.add_argument("--lock", type=Path, default=Path("build/route-measure-dec12.lock"))
    p.add_argument("--job", type=int)
    p.add_argument("--pilot", action="store_true")
    a = p.parse_args()
    run(a.binary.resolve(), a.raw.resolve(), a.lock.resolve(), a.job, a.pilot)

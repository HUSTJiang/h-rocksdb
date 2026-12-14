"""Register five independent tasks with identical profiles across tasks and new seeds."""
import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import resource

from build_combo import HERE, EX, sources, sha, require, write
from verify_combo import audit, policy
from interruptions.resume import run as resume
from matched import execute

SEEDS = [(311021, 321023), (311047, 321043), (311069, 321071),
         (311087, 321097), (311129, 321133), (311161, 321167)]
PROFILES = ("route_plus", "upstream_star", "remix", "route_star", "disco", "upstream_plus")
OPS = {"B": 8388608, "C": 16000000, "db": 16000000, "B4": 33554432, "A": 4194304}
ROWS = tuple(tuple((x+i) % 6 for x in (0, 1, 5, 2, 4, 3)) for i in (0, 3, 1, 4, 2, 5))


def schedule(pilot):
    tasks = list(OPS)
    for i, (ls, rs) in enumerate([(6299, 6311)] if pilot else SEEDS):
        for task in tasks[i%5:] + tasks[:i%5]:
            t = tasks.index(task)
            load, read = ls + 1000*t, rs + 1000*t
            misses = execute.dbbench.MISSES[::(-1 if i >= 4 else 1)]
            misses = misses[i%4:] + misses[:i%4]
            for pos, k in enumerate(ROWS[i], 1):
                arm = PROFILES[(k + t) % len(PROFILES)]
                engine, _, kind = arm.partition("_")
                c = dict(tag=f"{task}-{load}-{arm}", arm=arm, engine=engine, study=task,
                         workload=task[0] if task != "db" else "db", load=load, read=read,
                         position=pos, order=pos, policy="small" if kind else "original",
                         misses=misses if task=="db" else [], ops=262144 if pilot else OPS[task])
                if kind:
                    s = policy(kind)
                    c.update(style=s["HEAD_STYLE"], mib=int(s["HEAD_SIZE"]), gate=kind=="plus")
                yield c


def settings(pilot):
    return dict(execute.SETTINGS, ops=OPS) | (dict(records=100000, warm=32768) if pilot else {})


def drivers():
    return execute.drivers() | sources() | {
        str(p.relative_to(EX)): sha(p) for p in (HERE / "run_combo.py", HERE / "verify_combo.py")
    }


def register(out, b, pilot):
    build = json.loads((b / "build.json").read_text())
    require(all(sha(b / k) == v for k,v in build["binaries"].items())
            and sha(b / "adapter.cc") == build["adapter"], "files")
    checked = json.loads((b / "checks.json").read_text())
    require(checked["build"] == build, "validate this build first")
    audit(checked, False)
    out.mkdir(parents=True)
    write(out / "plan.json", dict(created=datetime.now(timezone.utc).isoformat(), smoke=pilot,
          bin=str(b), build=build, tests=sha(b / "checks.json"), cells=list(schedule(pilot)),
          settings=settings(pilot), drivers=drivers(), env=execute.ENV,
          specs={k:sha(execute.suite.spec(k)) for k in "CBA"}))


def usage():
    s = resource.getrusage(resource.RUSAGE_CHILDREN)
    return {"user": s.ru_utime, "system": s.ru_stime}


def run(out, lock, index):
    p = json.loads((out / "plan.json").read_text())
    require(p["drivers"] == drivers() and p["cells"] == list(schedule(p["smoke"]))
            and p["settings"] == settings(p["smoke"]), "registered conditions")
    if index is None:
        resume("combined", out, lock)
        return
    c = p["cells"][index]
    if "_" in c["arm"]:
        os.environ.update(policy(c["arm"].split("_")[1]))
    # The two readings include the loader, warmup, the timed phase, drain,
    # and verification. No changes to the clients or their measured windows.
    before = usage()
    execute.measure(out, p, c)
    write(out / c["tag"] / "process.json", dict(before=before, after=usage()))


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("action", choices=("register", "run"))
    p.add_argument("--out", type=Path, required=True)
    p.add_argument("--bin", type=Path, default=Path("build/route-triptych/combined-bin"))
    p.add_argument("--pilot", action="store_true")
    p.add_argument("--lock", type=Path, default=Path("build/route-measure-dec12.lock"))
    p.add_argument("--cell", type=int)
    a = p.parse_args()
    if a.action == "register":
        register(a.out.resolve(), a.bin.resolve(), a.pilot)
    else:
        run(a.out.resolve(), a.lock, a.cell)

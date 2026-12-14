"""A single locked profile over four readrandom domains and YCSB C/B/A."""
import argparse
from datetime import datetime, timezone
import fcntl
import json
import os
from pathlib import Path
import subprocess as sp
import sys

HERE = Path(__file__).resolve().parent
EX = HERE.parent
sys.path.insert(0, str(EX))
sys.path.insert(0, str(EX/"peers"))
from peers import run as peers
from peers.run import require, sha, write, SETTINGS, ENV
from peers.mixed import suite
from dbbench import run as dbbench

# Split the workloads over distinct loads. Reversing adjacent schedules
# balances mean position within each workload, even with eight arms.
SEEDS = [(91009,101011), (91033,101039), (91079,101081),
         (91121,101141), (91153,101159), (91183,101189)]
OPS = {"db":16_000_000,"C":16_000_000,"B":8_388_608,"A":4_194_304}
ORDER = ["route","upstream_small","remix","route_small","upstream","disco"]
MIXED = ["disco","route_small","upstream_buffered","route","remix",
         "upstream_small","route_buffered","upstream"]


def schedule(smoke=False):
    for i, (load, read) in enumerate([(941,947)] if smoke else SEEDS):
        work = list(OPS)
        work = work[i%4:] + work[:i%4]
        for task in work:
            delta = list(OPS).index(task)*1000
            names = MIXED if task in ("B","A") else ORDER
            pos = (i//2 + list(OPS).index(task)) % len(names)
            names = names[pos:] + names[:pos]
            if (i + int(task in ("C","A"))) % 2:
                names = names[::-1]
            miss = dbbench.MISSES
            if i >= 4:
                miss = miss[::-1]
            miss = miss[i%4:] + miss[:i%4]
            for j, name in enumerate(names, 1):
                engine, _, policy = name.partition("_")
                yield dict(tag=f"{task}-{load+delta}-{name}", arm=name, engine=engine, workload=task,
                           policy=policy or "original", load=load+delta, read=read+delta,
                           position=j, order=j, misses=miss if task=="db" else [],
                           ops=(80000 if smoke else OPS[task]))


def drivers():
    return {str(p.relative_to(EX)):sha(p) for p in (
        HERE/"execute.py", HERE/"build.py", Path(dbbench.__file__), Path(peers.__file__),
        Path(suite.__file__), EX/"tuning/worker.py", EX/"native_large.py",
        EX/"point/rocks_adapter.cc", EX/"peers/client.cc", EX/"peers/mixed/client.cc",
        EX/"dbbench/binding.h", EX/"dbbench/build.py", EX/"ycsb/compiler.json",
        EX/"ordered/single/flush.patch", EX/"ordered/single/validation/snapshot.patch")}


def register(out, b, smoke):
    build = json.loads((b/"build.json").read_text())
    require(build["script"] == sha(HERE/"build.py") and build["source"] == sha(b/"adapter.cc")
            and all(sha(b/k) == v for k,v in build["binaries"].items()),"build")
    out.mkdir(parents=True)
    settings = dict(SETTINGS, ops=OPS)
    if smoke:
        settings.update(records=100000, warm=32768)
    write(out/"plan.json",dict(created=datetime.now(timezone.utc).isoformat(), smoke=smoke,
          bin=str(b), build=build, cells=list(schedule(smoke)), drivers=drivers(),
          settings=settings, env=ENV, specs={k:sha(suite.spec(k)) for k in "CBA"}))


def measure(out, protocol, c):
    bins = Path(protocol["bin"])
    files = protocol["build"]["binaries"]
    os.environ["MATCHED_POLICY"] = c["policy"]
    cfg = dict(protocol["settings"], ops=c["ops"])
    if c["workload"] == "db":
        dbbench.arm(bins, out/c["tag"], dict(build=dict(binaries=files, adapters=files),
                    records=cfg["records"], ops=c["ops"]), c)
    elif c["workload"] == "C":
        peers.arm(bins, out, dict(settings=cfg, build=dict(files=files,
                  sources={"ycsb/compact/workloadc.spec":protocol["specs"]["C"]})), c)
    else:
        suite.arm(bins, bins, out, dict(settings=cfg, specs=protocol["specs"],
                  build=dict(files=files, loaded_with=dict(files=files))), c)


def run(out, lock, index, tags):
    p = json.loads((out/"plan.json").read_text())
    require(p["cells"] == list(schedule(p["smoke"])) and p["drivers"] == drivers(), "protocol")
    if index is not None:
        measure(out,p,p["cells"][index])
        return
    for j,c in enumerate(p["cells"]):
        if tags and c["tag"] not in tags:
            continue
        with lock.open("a") as stream:
            fcntl.flock(stream, fcntl.LOCK_EX)
            folder = out/c["tag"]
            if folder.exists():
                file = "results.json" if c["workload"] == "db" else "complete.json"
                require((folder/file).is_file(),"check interrupted measurement")
                continue
            print(datetime.now().isoformat(), j+1, c["tag"], flush=True)
            sp.run(["systemd-run","--user","--scope","--quiet","-p","MemoryMax=256M",
                    "-p","MemorySwapMax=0","taskset","-c","0-15",sys.executable,"-B",
                    HERE/"execute.py","run","--out",out,"--cell",str(j)], check=True)
    print("complete", len(tags or p["cells"]))


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("action",choices=("register","run"))
    p.add_argument("--out",type=Path,required=True)
    p.add_argument("--bin",type=Path,default=Path("build/route-triptych/matched-bin"))
    p.add_argument("--lock",type=Path,default=Path("build/route-measure-dec12.lock"))
    p.add_argument("--smoke",action="store_true")
    p.add_argument("--check-tags",nargs="*")
    p.add_argument("--cell",type=int)
    a=p.parse_args()
    if a.action == "register":
        register(a.out.resolve(),a.bin.resolve(),a.smoke)
    else:
        run(a.out.resolve(),a.lock.resolve(),a.cell,a.check_tags)

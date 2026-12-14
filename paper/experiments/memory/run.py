"""Memory limits on exact copies of the original 4 GiB native fixtures."""
import argparse
from datetime import datetime, timezone
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
import time

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "tuning"))
from worker import run as invoke, sha, read_json, save, events, inventory
from native_large import statistic

LOADS = (22111, 22229, 22307)
READS = (37131, 37243, 37321)
OPS = 1_600_000


def schedule(smoke=False):
    for i, (load, read) in enumerate(zip(LOADS, READS)):
        budgets = [3, 1, 4, 2]
        if smoke and i:
            return
        for j, cap in enumerate([4] if smoke else budgets[i:] + budgets[:i]):
            engines = ["route", "upstream"]
            for engine in (engines[::-1] if (i + cap) % 2 else engines):
                yield dict(load=load, read=37457 if smoke else read, budget_mib=1024 * cap,
                           position=j + 1, engine=engine, ops=80_000 if smoke else OPS)


def prepare(source, binaries, out, smoke):
    out.mkdir(parents=True, exist_ok=False)
    schedule_rows = list(schedule(smoke))
    plans = {}
    for row in schedule_rows:
        key = "m4096-{engine}-s{load}".format(**row)
        if key in plans:
            continue
        fixture = source / key
        spec = read_json(fixture / "plan.json")
        old, = read_json(fixture / "windows.json")
        if not (fixture/"completed.json").is_file() or spec["records"] != 10_000_000 or \
           spec["value_bytes"] != 256 or old["found"] != 3_200_000 or old["load"] != row["load"] or \
           old["engine"] != row["engine"] or old["budget_mib"] != 4096:
            raise ValueError(f"Incomplete source {fixture}")
        files = inventory(fixture / "db")
        if len(files) != old["files"] or sum(t[0] for t in files.values()) != old["sst_bytes"]:
            raise ValueError("Source inventory differs")
        plans[key] = dict(flags=spec["base_flags"], restart=spec["restart"],
                          sst_bytes=old["sst_bytes"], files=old["files"], previous_read=old["read"])
    save(out/"protocol.json", dict(
        registered=datetime.now(timezone.utc).isoformat(), smoke=smoke, schedule=schedule_rows,
        source=str(source), binaries=str(binaries), fixtures=plans,
        build=read_json(binaries/"manifest.json"), runner=sha(HERE/"run.py"),
        policy="One private copy per fixture. Read and hash each SST in filename order in a fresh scope before opening with 8 readers and no block cache. Process CPU, read bytes and faults sampled separately between each release and completion barrier. Pair within load and cap."))


def sst_id(db, dest=None):
    """Hash contents in a canonical order. No hard links or reflinks."""
    all_hash = hashlib.sha256()
    for p in sorted(db.iterdir()):
        if not p.is_file():
            raise ValueError("Expected a flat fixture directory")
        if dest is None:
            if p.suffix != ".sst":
                continue
            digest = sha(p)
        else:
            h = hashlib.sha256()
            with p.open("rb") as r, (dest/p.name).open("xb") as w:
                while data := r.read(1024*1024):
                    h.update(data)
                    w.write(data)
                w.flush()

            if p.suffix != ".sst":
                continue
            digest = h.hexdigest()
        all_hash.update(f"{p.name} {p.stat().st_size} {digest}\n".encode())
    return all_hash.hexdigest()


def stage_copy(proto, key, out):
    # Original files never enter the measured scope. Only private copies are
    # advised away. sync and evict before issuing a new memory budget.
    clone = out / key
    source = Path(proto["source"]) / key / "db"
    if not clone.exists():
        clone.mkdir()
        fingerprint = sst_id(source, clone)
        (clone / "fixture.sha256").write_text(fingerprint)
    if not (clone / "fixture.sha256").is_file():
        raise RuntimeError("Incomplete private copy")
    for path in clone.glob("*.sst"):
        with path.open("rb") as f:
            os.fsync(f.fileno())
            os.posix_fadvise(f.fileno(), 0, 0, os.POSIX_FADV_DONTNEED)


def read_bytes():
    return int(re.search(r"^read_bytes: (\d+)", Path("/proc/self/io").read_text(), re.M)[1])


def measure(folder):
    proto = read_json(folder.parent/"protocol.json")
    r = proto["schedule"][int(folder.name)]
    key = "m4096-{engine}-s{load}".format(**r)
    src = folder.parent / key
    plan = proto["fixtures"][key]
    binary = Path(proto["binaries"]) / (r["engine"]+"_db_bench")
    cg = Path("/sys/fs/cgroup") / Path("/proc/self/cgroup").read_text().strip().split("::")[1].lstrip("/")
    assert os.sched_getaffinity(0) == set(range(16))
    assert int((cg/"memory.max").read_text()) == r["budget_mib"] * 2**20
    assert int((cg/"memory.swap.max").read_text()) == 0
    assert sha(binary) == proto["build"][r["engine"]]["binary"]
    with tempfile.TemporaryDirectory(dir=folder) as tmp:
        db = Path(tmp)
        for p in src.iterdir():
            if p.suffix == ".sst":
                os.link(p, db / p.name)
            elif p.name != "fixture.sha256":
                shutil.copyfile(p, db / p.name)
        pre = read_bytes()
        begin = time.monotonic()
        digest = sst_id(db)
        warm_s = time.monotonic() - begin
        warm_bytes = read_bytes() - pre
        assert digest == (src / "fixture.sha256").read_text()
        assert warm_bytes >= plan["sst_bytes"] * .99, (warm_bytes, plan["sst_bytes"])
        before = inventory(db)
        assert len(before) == plan["files"] and sum(x[0] for x in before.values()) == plan["sst_bytes"]
        flags = dict(plan["flags"], db=str(db), seed=r["load"], num=10_000_000, key_size=32,
                     value_size=256, cache_size=0, block_restart_interval=plan["restart"])
        flags.update(benchmarks="readrandom", use_existing_db=1, threads=8,
                     reads=r["ops"] // 8, paper_read_seed=r["read"])
        log = invoke(folder, cg, "native", "0-7", binary, [f"--{k}={v}" for k,v in flags.items()])
        qps, sec, ops, end = statistic(log, "readrandom")
        assert ops == r["ops"]
        p99 = float(re.search(r"Percentiles:[^\n]*? P99: ([\d.]+)", log[end:])[1])
        metrics = dict(qps=qps, seconds=sec, p99_us=p99, warm_seconds=warm_s, warm_bytes=warm_bytes)
        peak = int((cg/"memory.peak").read_text())
        assert inventory(db) == before and not events(cg)["oom_kill"]
        assert inventory(db) == before
        raw = (folder/"native.log").read_text()
        audit = re.findall(r"point_audit tid=\d+ found=\d+ reads=\d+ bytes=\d+",
                           raw + "\n" + (folder/"native.stderr").read_text())
        n = ops // 8
        assert sorted(audit) == [f"point_audit tid={i} found={n} reads={n} bytes={288*n}" for i in range(8)]
        assert len(re.findall(r"^phase=readrandom", raw, re.M)) == 1
        save(folder/"result.json", dict(input=r, cpu="0-7", peak=peak, events=events(cg),
             sst_sha256=digest, sst_bytes=plan["sst_bytes"], files=len(before), metrics=metrics,
             stdout=raw, worker_audit=sorted(audit), argv=read_json(folder/"native-argv.json")))


def run(out, lock):
    proto = read_json(out/"protocol.json")
    if sha(HERE/"run.py") != proto["runner"] or not __debug__:
        raise RuntimeError("Run the registered driver with checks enabled")
    for i, r in enumerate(proto["schedule"]):
        folder = out / f"{i:02}"
        if (folder/"result.json").exists():
            continue
        folder.mkdir()
        cmd = ["systemd-run", "--user", "--scope", "--quiet",
               "-p", f"MemoryMax={r['budget_mib']}M", "-p", "MemorySwapMax=0",
               "taskset", "-c", "0-15", sys.executable, "-B", HERE/"run.py",
               "measure", "--out", folder]
        with lock.open("a") as guard:
            fcntl.flock(guard, fcntl.LOCK_EX)
            start = time.monotonic()
            print(datetime.now().isoformat(), i, r, flush=True)
            stage_copy(proto, "m4096-{engine}-s{load}".format(**r), out)
            with (folder/"scope.log").open("x") as logfile:
                subprocess.run(cmd, stdout=logfile, stderr=subprocess.STDOUT, check=True)
            print("done", i, round(time.monotonic()-start, 1),
                  read_json(folder/"result.json")["metrics"]["qps"], flush=True)
    print("Finished", len(proto["schedule"]))


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("action", choices=("register", "run", "measure"))
    p.add_argument("--out", type=Path, required=True)
    p.add_argument("--source", type=Path, default=Path("build/route-config-dec12/run/large_memory"))
    p.add_argument("--binaries", type=Path, default=Path("build/route-followup/readers"))
    p.add_argument("--smoke", action="store_true")
    p.add_argument("--lock", type=Path, default=Path("build/route-measure-dec12.lock"))
    a = p.parse_args()
    if a.action == "register":
        prepare(a.source.resolve(), a.binaries.resolve(), a.out.resolve(), a.smoke)
    elif a.action == "run":
        run(a.out.resolve(), a.lock.resolve())
    else:
        measure(a.out.resolve())

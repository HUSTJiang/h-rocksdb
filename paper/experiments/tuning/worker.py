"""Execute one fresh database in its assigned cgroup, validating each timed window."""
import argparse
import csv
import hashlib
import json
import os
from pathlib import Path
import re
import resource
import subprocess
import sys
import time


HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
from native_large import statistic


def read_json(path):
    return json.loads(path.read_text())


def save(path, value):
    tmp = path.with_suffix(".new")
    tmp.write_text(json.dumps(value, indent=2) + "\n")
    tmp.replace(path)


def sha(path):
    with path.open("rb") as file:
        return hashlib.file_digest(file, "sha256").hexdigest()


def write_csv(path, rows):
    if not rows:
        return
    keys = list(dict.fromkeys(k for row in rows for k in row))
    with path.open("w", newline="") as stream:
        writer = csv.DictWriter(stream, keys)
        writer.writeheader()
        writer.writerows(rows)


def inventory(db):
    return {f.name: (f.stat().st_size, f.stat().st_mtime_ns) for f in db.glob("*.sst")}


def events(group):
    return {k: int(v) for k, v in (line.split() for line in (group / "memory.events").read_text().splitlines())}


def run(folder, cg, label, cpu, binary, args, env=None):
    cmd = ["taskset", "-c", cpu, str(binary), *map(str, args)]
    save(folder / (label + "-argv.json"), {"command": cmd, "environment": env or {}})
    logfile = folder / (label + ".log")
    errors = folder / (label + ".stderr")
    with logfile.open("x") as log, errors.open("x") as err:
        process = subprocess.run(cmd, stdout=log, stderr=err, env=os.environ | (env or {}))
    if process.returncode:
        save(folder / "error.json", {"phase": label, "status": process.returncode, "events": events(cg)})
        process.check_returncode()
    return logfile.read_text()+"\n"+errors.read_text()


def native(folder, group, spec, flags, test, seed, oracle):
    n, t, total, cache, kind = (spec["records"], test["threads"], test["operations"],
                                 test["cache_mib"], test["workload"])
    per = total // t
    assert per * t == total
    domain = n * (10 if kind == "miss90" else 1)
    label = test["label"]
    options = flags | dict(benchmarks="readtocache,readrandom", use_existing_db=1, num=domain,
                           cache_size=cache * 2**20, threads=t, reads=per, paper_read_seed=seed)
    log = run(folder, group, label, f"0-{t-1}", spec["binary"], [f"--{k}={v}" for k,v in options.items()])
    assert statistic(log, "readtocache")[2] == n
    qps, sec, operations, end = statistic(log, "readrandom")
    assert operations == total
    expected = [per] * t if domain == n else list(map(int, subprocess.check_output(
        [oracle, str(n), str(domain), str(per), str(t), str(seed)], text=True).split()))
    audit = sorted(tuple(map(int, a)) for a in re.findall(
        r"point_audit tid=(\d+) found=(\d+) reads=(\d+) bytes=(\d+)", log))
    assert audit == [(i, hits, per, hits * (32 + spec["value_bytes"])) for i, hits in enumerate(expected)]
    if spec["engine"] == "upstream":
        db = Path(flags["db"])
        opts = max(db.glob("OPTIONS-*"), key=lambda f: f.name).read_text()
        assert re.search(r"^\s*allow_mmap_reads=true$", opts, re.M)
        for key, value in [("filter_policy", "bloomfilter:10:false"), ("block_restart_interval", spec["restart"]),
                           ("block_size", 4096), ("no_block_cache", "false" if cache else "true")]:
            assert re.search(r"^\s*"+key+"="+str(value)+"$", opts, re.M)
        if cache:
            assert re.search(r"^    capacity : "+str(cache*2**20)+"$", (db/"LOG").read_text(), re.M)
    else:
        assert "epoch engine=" in log and cache == 0
    p99 = float(re.search(r"Percentiles:[^\n]*? P99: ([\d.]+)", log[end:])[1])
    return dict(qps=qps, seconds=sec, p99_us=p99, found=sum(expected), audit=expected)


def fixture(log, n, engine, cache, restart):
    assert "cf=index table="+("RouteReadTable" if engine == "route" else "BlockBasedTable") in log
    assert f"block_bytes=4096 restart_interval={restart} native_cache_capacity={cache*2**20} mmap=1" in log
    m = re.search(r"verified=(\d+) fixture_digest=(\d+) default_rows=0 prefix16_min=(\d+) prefix16_max=(\d+)", log)
    assert m and int(m[1]) == n and int(m[3]) > 0 and int(m[4])-int(m[3]) < n/160
    return m[2]


def ycsb(folder, group, spec, db, test, seed, initial):
    n, t, ops, cache = spec["records"], test["threads"], test["operations"], test["cache_mib"]
    warm = max(1_048_576, min(4_194_304, n))
    assert warm % t == ops % t == 0
    env = dict(YCSB_CACHE_MIB=str(cache), YCSB_BLOCK_BYTES="4096", YCSB_MMAP="1",
               YCSB_RESTART=str(spec["restart"]), YCSB_PREWARM=str(warm))
    args = ["run", db, HERE.parent / "ycsb/compact/workloadc.spec", n, ops, t, seed, 32, spec["value_bytes"]]
    log = run(folder, group, test["label"], f"0-{t-1}", spec["binary"], args, env)
    after = fixture(log, n, spec["engine"], cache, spec["restart"])
    assert after == initial and f"same_process_warm_reads={warm}" in log
    stats = re.search(r"seconds=(\S+) process_read_bytes=(\d+) qps=(\S+) trace=(\d+) read=(\d+) "
                      r"p99_us=(\d+) over1999=(\d+) update=(\d+)", log)
    sec, physical, qps, trace, reads, p99, overflow, updates = stats.groups()
    workers = sorted(tuple(map(int, r)) for r in re.findall(
        r"worker=(\d+) trace=(\d+) read=(\d+) update=(\d+)", log))
    assert [(i, r, u) for i, _, r,u in workers] == [(i,ops//t,0) for i in range(t)]
    assert int(reads) == ops and int(updates) == 0
    return dict(qps=float(qps), seconds=float(sec), p99_us=int(p99), p99_censored=int(p99)==2000,
                found=ops, audit=workers, fixture=initial, trace=trace, process_read_bytes=int(physical),
                over1999=int(overflow), warm=warm)


def execute(plan):
    spec = read_json(plan)
    folder = plan.parent
    group = Path("/sys/fs/cgroup") / Path("/proc/self/cgroup").read_text().strip().split("::")[1].lstrip("/")
    assert (group/"memory.max").read_text().strip() == str(spec["budget_mib"] * 2**20)
    assert (group/"memory.swap.max").read_text().strip() == "0" and os.sched_getaffinity(0)==set(range(16))
    assert sha(Path(spec["binary"])) == spec["sha256"]
    db, n, load = folder / "db", spec["records"], spec["load"]
    begin = time.monotonic()
    if spec["driver"] == "native":
        flags = dict(spec["base_flags"], db=str(db), seed=load, num=n, key_size=32, value_size=spec["value_bytes"],
                     cache_size=0, block_restart_interval=spec["restart"])
        args = flags | dict(benchmarks="filluniquerandom,flush,waitforcompaction,levelstats", writes=n, threads=1)
        loaded = run(folder, group, "load", "0-15", spec["binary"], [f"--{k}={v}" for k,v in args.items()])
        assert statistic(loaded, "filluniquerandom")[2] == n and re.search(r"waitforcompaction\([^\n]+\): finished", loaded)
    else:
        env = dict(YCSB_CACHE_MIB="0", YCSB_BLOCK_BYTES="4096", YCSB_MMAP="1", YCSB_RESTART=str(spec["restart"]))
        args = ["load", db, HERE.parent/"ycsb/compact/workloadc.spec", n, n, 1, load, 32, spec["value_bytes"]]
        loaded = run(folder, group, "load", "0-15", spec["binary"], args, env)
        initial = fixture(loaded, n, spec["engine"], 0, spec["restart"])
    load_seconds = time.monotonic() - begin
    before = inventory(db)
    assert before
    result = []
    for test in spec["tests"]:
        # Each large-memory measurement launches one native child for open, full scan,
        # timed all-hit Gets and close. Sample the kernel outside that child's timer.
        usage = resource.getrusage(resource.RUSAGE_CHILDREN) if spec['stage'] == 'large_memory' else None
        if spec["driver"] == "native":
            metrics = native(folder, group, spec, flags, test, spec["read"], spec["oracle"])
        else:
            metrics = ycsb(folder, group, spec, db, test, spec["read"], initial)
        if usage is not None:
            after = resource.getrusage(resource.RUSAGE_CHILDREN)
            metrics['warm_read_input_blocks'] = after.ru_inblock - usage.ru_inblock
            metrics['warm_read_major_faults'] = after.ru_majflt - usage.ru_majflt
        assert inventory(db) == before and events(group)["oom_kill"] == 0
        memory = dict(line.split() for line in (group/"memory.stat").read_text().splitlines())
        row = {k: spec[k] for k in ("stage","engine","load","read","records","value_bytes","budget_mib","restart")}
        row.update(test, **metrics, sst_bytes=sum(n for n,_ in before.values()), files=len(before),
                   load_seconds=load_seconds, peak_bytes=int((group/"memory.peak").read_text()),
                   end_anon_bytes=int(memory["anon"]), end_file_bytes=int(memory["file"]))
        result.append(row)
        save(folder/"windows.json", result)
    save(folder/"completed.json", {"windows": len(result), "events": events(group)})


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("plan", type=Path)
    execute(p.parse_args().plan)

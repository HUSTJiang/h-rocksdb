"""Scale-only copies of the three launchers. Compare source before every run."""
import inspect
import os
from pathlib import Path
import re
import subprocess
from tuning.worker import events, run, save, statistic
from peers.run import SPEC, ENV, EXPECTED, inventory, require, sha, write
from peers.mixed.suite import spec


def verify(base):
    for f,g in [(readrandom,base.dbbench.arm),(readonly,base.peers.arm),(mixed,base.suite.arm)]:
        src=inspect.getsource(g).strip()
        require(src.count("256 << 20")==1,"memory setting")
        src=src.replace("def arm(","def "+f.__name__+"(").replace("256 << 20","2048 << 20")
        require(src==inspect.getsource(f).strip(),"only the cgroup limit may change")


def readrandom(bins, path, plan, cell):
    group = Path("/sys/fs/cgroup") / Path("/proc/self/cgroup").read_text().strip().split("::")[1].lstrip("/")
    require(int((group / "memory.max").read_text()) == 2048 << 20, "memory ceiling")
    require(int((group / "memory.swap.max").read_text()) == 0, "swap ceiling")
    require(os.sched_getaffinity(0) == set(range(16)), "CPU set")
    path.mkdir()
    db = path / "db"
    n, ops = plan["records"], plan["ops"]
    engine, load, seed = cell["engine"], cell["load"], cell["read"]
    loader, reader = (bins / (engine + suffix) for suffix in ("_load", "_read"))
    for binary in (loader, reader, bins / "oracle"):
        require(sha(binary) == plan["build"]["binaries"][binary.name], "binary changed")
    if engine in ("disco", "remix"):
        libs = subprocess.check_output(["ldd", reader], text=True)
        so, = re.findall(r"(/\S+/disco\.so) ", libs)
        require(sha(Path(so)) == plan["build"]["adapters"]["disco.so"], "unexpected adapter")
    env = ENV | {"PEER_RECORDS": str(n)}
    log = run(path, group, "load", "0-15", loader, ["load", db, n, load], env)
    require(f"load_ok n={n} seed={load}" in log and EXPECTED[engine] in log, "load")
    if engine in ("disco", "remix"):
        require("drained=1 mt_bytes=0" in log, "flush")
    before = inventory(db, engine)
    save(path / "inventory.json", before)
    rows = []
    for position, miss in enumerate(cell["misses"], 1):
        domain = round(n * 100 / (100 - miss))
        options = dict(db=db, benchmarks="readrandom", use_existing_db=1, threads=8,
                       reads=ops // 8, num=domain, seed=load, paper_read_seed=seed,
                       key_size=32, value_size=80, histogram=1, progress_reports=0,
                       compression_type="none", reverse_key_bytes=1, cache_size=0)
        if engine == "route":
            options["gaussdb_num_tables"] = 0
        label = f"miss{miss}"
        log = run(path, group, label, "0-7", reader, [f"--{k}={v}" for k, v in options.items()], env)
        require(f"verified_warm={n}" in log and EXPECTED[engine] in log, "warm-up/binding")
        qps, sec, count, end = statistic(log, "readrandom")
        require(count == ops and qps > 0, "op count")
        p99 = float(re.search(r"Percentiles:[^\n]*? P99: ([\d.]+)", log[end:])[1])
        audit = sorted(tuple(map(int, a)) for a in re.findall(
            r"point_audit tid=(\d+) found=(\d+) reads=(\d+) bytes=(\d+)", log))
        expected = list(map(int, subprocess.check_output(
            [bins / "oracle", str(n), str(domain), str(ops // 8), "8", str(seed)], text=True).split()))
        require(audit == [(i, hits, ops // 8, hits * 112) for i, hits in enumerate(expected)], "hit or byte count")
        digests = sorted((int(t), h) for t, h in re.findall(r"request_digest tid=(\d+) hash=(\d+)", log))
        require([t for t, _ in digests] == list(range(8)), "request digests")
        require(inventory(db, engine) == before, "file change")
        memory = events(group)
        require(not memory["oom"] and not memory["oom_kill"], "out of memory")
        rows.append(dict(engine=engine, load=load, read=seed, engine_order=cell["order"],
                         window=position, miss=miss, domain=domain, ops=count, found=sum(expected),
                         qps=qps, seconds=sec, p99_us=p99, immutable_bytes=sum(f["bytes"] for f in before.values()),
                         peak_bytes=int((group / "memory.peak").read_text()), inventory_sha256=sha(path / "inventory.json"),
                         log_sha256=sha(path / (label + ".log")), worker_hashes=" ".join(h for _, h in digests)))
    save(path / "results.json", rows)


def readonly(binaries, target, plan, cell):
    group = Path("/sys/fs/cgroup") / Path("/proc/self/cgroup").read_text().strip().split("::")[1].lstrip("/")
    require((group / "memory.max").read_text().strip() == str(2048 << 20), "memory cap")
    require((group / "memory.swap.max").read_text().strip() == "0", "swap")
    require(os.sched_getaffinity(0) == set(range(16)), "cpu set")
    engine = cell["engine"]
    cfg = plan["settings"]
    binary = binaries / (engine + "_get")
    files = plan["build"]["files"]
    require(sha(binary) == files[binary.name] and sha(binaries / "disco.so") == files["disco.so"],
            "client or library changed")
    require(sha(SPEC) == plan["build"]["sources"]["ycsb/compact/workloadc.spec"], "workload changed")
    out = target / cell["tag"]
    out.mkdir()
    db = out / "db"
    metadata = {}
    for phase in ("load", "run"):
        args = [binary, phase, db, SPEC, cfg["records"], cell["load"], cell["read"],
                cfg["warm"], cfg["ops"]]
        write(out / (phase + ".args.json"), list(map(str, args)))
        log = out / (phase + ".log")
        with log.open("x") as f:
            status = subprocess.run(list(map(str, args)), stdout=f, stderr=subprocess.STDOUT,
                                    env=os.environ | ENV).returncode
        events = dict(line.split() for line in (group / "memory.events").read_text().splitlines())
        metadata[phase] = dict(status=status, memory_events=events,
                               peak=int((group / "memory.peak").read_text()), log_sha256=sha(log))
        write(out / (phase + ".status.json"), metadata[phase])
        require(status == 0 and int(events["oom_kill"]) == 0, log)
        text = log.read_text()
        require(EXPECTED[engine] in text, log)
        match = re.search(r"oracle=(\d+) rows=(\d+)", text)
        require(match and int(match[2]) == cfg["records"], log)
        if phase == "load":
            oracle = match[1]
            if engine in ("disco", "remix"):
                require("drained=1 mt_bytes=0" in text, log)
            before = inventory(db, engine)
            write(out / "inventory.json", before)
        else:
            require(oracle == match[1] and f"verified={cfg['records']}\n" in text, log)
            require(inventory(db, engine) == before, "immutable file change")
    write(out / "complete.json", dict(cell=cell, oracle=oracle, metadata=metadata,
                                      stable_inventory_sha256=sha(out / "inventory.json")))


def mixed(peers, binaries, out, plan, cell):
    group = Path("/sys/fs/cgroup") / Path("/proc/self/cgroup").read_text().strip().split("::")[1].lstrip("/")
    require((group / "memory.max").read_text().strip() == str(2048 << 20), "memory cap")
    require((group / "memory.swap.max").read_text().strip() == "0", "swap")
    require(os.sched_getaffinity(0) == set(range(16)), "cpu set")
    build = plan["build"]
    original = build["loaded_with"]["files"]
    engine, mix = cell["engine"], cell["workload"]
    loader, client = peers / (engine + "_get"), binaries / (engine + "_mix")
    require(sha(loader) == original[loader.name] and sha(client) == build["files"][client.name]
            and sha(peers / "disco.so") == original["disco.so"], "binary mismatch")
    require(all(sha(spec(k)) == plan["specs"][k] for k in ("C", mix)), "spec mismatch")
    cfg = plan["settings"]
    directory = out / cell["tag"]
    directory.mkdir()
    db = directory / "db"
    tail = [cfg["records"], cell["load"], cell["read"], cfg["warm"], cell["ops"]]
    commands = {"load": [loader, "load", db, SPEC, *tail], "run": [client, db, spec(mix), *tail]}
    metadata = {}
    for phase, args in commands.items():
        write(directory / (phase + ".args.json"), list(map(str, args)))
        log = directory / (phase + ".log")
        with log.open("x") as f:
            status = subprocess.run(list(map(str, args)), stdout=f, stderr=subprocess.STDOUT,
                                    env=os.environ | ENV).returncode
        events = dict(line.split() for line in (group / "memory.events").read_text().splitlines())
        metadata[phase] = dict(status=status, memory_events=events,
                               peak=int((group / "memory.peak").read_text()), log_sha256=sha(log))
        write(directory / (phase + ".status.json"), metadata[phase])
        require(status == 0 and int(events["oom_kill"]) == 0, log)
        text = log.read_text()
        require(EXPECTED[engine] in text, log)
        match = re.search(r"oracle=(\d+) rows=(\d+)", text)
        require(match and int(match[2]) == cfg["records"], log)
        if engine in ("disco", "remix"):
            require("drained=1 mt_bytes=0" in text, log)
        if phase == "load":
            oracle = match[1]
        else:
            require(oracle == match[1] and f"verified={cfg['records']}\n" in text, log)
        state = inventory(db, engine)
        path = directory / (phase + ".inventory.json")
        write(path, state)
        metadata[phase].update(inventory_sha256=sha(path), immutable_bytes=sum(e["bytes"] for e in state.values()))
    write(directory / "complete.json", dict(cell=cell, oracle=oracle, metadata=metadata))

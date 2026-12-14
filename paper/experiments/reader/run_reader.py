"""One resampling unit per immutable file set or independently loaded B database."""
import argparse
from datetime import datetime, timezone
import fcntl
import json
import os
from pathlib import Path
import re
import subprocess as sp
import sys

from build_reader import HERE, EX, require, policy, sha, write, audit, sources
from run_combo import usage
from matched import execute as main
from tuning.worker import run as process, save, events, statistic

FIXED = ("suffix", "packed", "mapped", "both")
MIXED = ("route_base", "disco", "route_suffix", "route_both", "remix", "route_plain")
SEEDS = [(721013,731017), (721043,731033), (721069,731063), (721091,731083),
         (721123,731117), (721151,731147), (721181,731171), (721199,731207)]
OPS = dict(C=16000000, db=16000000, B=8388608)


def sequence(names, i):
    n = len(names)
    pattern = [0,1,3,2] if n==4 else [0,1,5,2,4,3]
    offsets = [0,2,1,3] if n==4 else [0,3,1,4,2,5]
    return [names[(v+offsets[i % n])%n] for v in pattern]


def schedule(smoke):
    for i,(ls,rs) in enumerate([(7243,7321)] if smoke else SEEDS):
        tasks = ["B","db","C"] if i%2==0 else ["C","db","B"]
        for task in tasks:
            if i>=6 and task=="B":
                continue
            t = ["B","db","C"].index(task)
            load, read = ls+1000*t, rs+1000*t
            ops = 262144 if smoke else OPS[task]
            if task=="B":
                for j,arm in enumerate(sequence(MIXED,i),1):
                    engine, _, kind = arm.partition("_")
                    cell = dict(tag=f"B-{load}-{arm}",arm=arm,engine=engine,study=task,
                                workload=task,load=load,read=read,ops=ops,position=j,order=j,
                                misses=[],policy="small" if kind else "original",
                                binary=kind or "base")
                    if kind:
                        cell.update(gate=True,mib=8,style="split")
                    yield cell
            else:
                domains = main.dbbench.MISSES[::1 if i<4 else -1]
                domains = domains[i%4:]+domains[:i%4]
                yield dict(tag=f"{task}-{load}",study=task,load=load,read=read,ops=ops,
                           workload=task,arms=sequence(FIXED,i),misses=domains if task=="db" else [])


def profile(job, position):
    arm = job["arms"][position-1]
    return dict(job,engine="route",policy="small",position=position,order=position,
                arm="route_"+arm,gate=True,mib=8,style="split",binary=arm)


def settings(smoke):
    return dict(main.SETTINGS,ops=OPS) | (dict(records=100000,warm=32768) if smoke else {})


def specs():
    return {k:sha(main.suite.spec(k)) for k in "CB"}


def drivers():
    return main.drivers() | sources() | {
        str(f.relative_to(EX)):sha(f) for f in [HERE/"run_reader.py",EX/"combined/run_combo.py",
                                               EX/"tuning/hit_oracle.cc"]}


def register(raw, binary, pilot):
    tested = json.loads((binary/"checks.json").read_bytes())
    audit(tested,False)
    for arm,files in tested["build"]["binaries"].items():
        require(all(sha(binary/arm/k)==v for k,v in files.items()),arm)
    raw.mkdir()
    write(raw/"plan.json",dict(created=datetime.now(timezone.utc).isoformat(),
          smoke=pilot,bin=str(binary),build=tested["build"],tests=sha(binary/"checks.json"),
          cells=list(schedule(pilot)),settings=settings(pilot),drivers=drivers(),
          env=main.ENV,specs=specs()))


def fixed_db(path, group, job, n, apps):
    # One physical load. All 16 reads reopen this same directory and verify
    # the entire key space before their timed window.
    db = path/"db"
    env = main.ENV | {"PEER_RECORDS":str(n)}
    load = apps/"base/route_load"
    out = process(path,group,"load","0-15",load,["load",db,n,job["load"]],env)
    require(f'load_ok n={n} seed={job["load"]}' in out,"load")
    before = main.peers.inventory(db,"route")
    save(path/"inventory.json",before)
    ops,seed = job["ops"],job["read"]
    hashes = {}
    for j,arm in enumerate(job["arms"],1):
        folder = path/arm
        folder.mkdir()
        rows = []
        for position,miss in enumerate(job["misses"],1):
            domain = round(n*100/(100-miss))
            options = dict(db=db,benchmarks="readrandom",use_existing_db=1,threads=8,
                           reads=ops//8,num=domain,seed=job["load"],paper_read_seed=seed,
                           key_size=32,value_size=80,histogram=1,progress_reports=0,
                           compression_type="none",reverse_key_bytes=1,cache_size=0,
                           gaussdb_num_tables=0)
            label = "miss"+str(miss)
            log = process(folder,group,label,"0-7",apps/arm/"route_read",
                          [f"--{k}={v}" for k,v in options.items()],env)
            require(f"verified_warm={n}" in log,"warmup")
            qps,sec,count,end = statistic(log,"readrandom")
            require(count==ops and qps>0,"ops")
            p99 = float(re.search(r"Percentiles:[^\n]*? P99: ([\d.]+)",log[end:])[1])
            pairs = sorted(tuple(map(int,a)) for a in re.findall(
                r"point_audit tid=(\d+) found=(\d+) reads=(\d+) bytes=(\d+)",log))
            expected = list(map(int,sp.check_output([apps/arm/"oracle",str(n),str(domain),
                                str(ops//8),"8",str(seed)],text=True).split()))
            require(pairs==[(i,h,ops//8,112*h) for i,h in enumerate(expected)],"hit oracle")
            digests = sorted((int(t),h) for t,h in re.findall(
                             r"request_digest tid=(\d+) hash=(\d+)",log))
            require([t for t,_ in digests]==list(range(8)) and
                    hashes.setdefault(miss,digests)==digests,"worker streams")
            require(main.peers.inventory(db,"route")==before,"changed files")
            memory = events(group)
            require(not memory["oom"] and not memory["oom_kill"],"memory")
            rows.append(dict(engine="route",load=job["load"],read=seed,engine_order=j,
                 window=position,miss=miss,domain=domain,ops=count,found=sum(expected),
                 qps=qps,seconds=sec,p99_us=p99,immutable_bytes=sum(f["bytes"] for f in before.values()),
                 peak_bytes=int((group/"memory.peak").read_text()),inventory_sha256=sha(path/"inventory.json"),
                 log_sha256=sha(folder/(label+".log")),worker_hashes=" ".join(h for _,h in digests)))
        save(folder/"results.json",rows)


def fixed_c(path, group, job, n, apps, warm):
    db = path/"db"
    for arm in ("base", *job["arms"]):
        phase = "load" if arm=="base" else "run"
        folder = path if arm=="base" else path/arm
        if arm!="base":
            folder.mkdir()
        args = [apps/arm/"route_get",phase,db,main.peers.SPEC,n,job["load"],job["read"],warm,job["ops"]]
        write(folder/(phase+".args.json"), list(map(str,args)))
        log = folder/(phase+".log")
        with log.open("x") as f:
            rc = sp.run(list(map(str,args)),stdout=f,stderr=sp.STDOUT,env=os.environ|main.ENV).returncode
        memory = dict(line.split() for line in (group/"memory.events").read_text().splitlines())
        write(folder/(phase+".status.json"),dict(status=rc,memory_events=memory,
              peak=int((group/"memory.peak").read_text()),log_sha256=sha(log)))
        require(rc==0 and int(memory["oom"])==0 and int(memory["oom_kill"])==0,log)
        txt = log.read_text()
        match = re.search(r"oracle=(\d+) rows=(\d+)",txt)
        require(match and int(match[2])==n,log)
        if arm=="base":
            oracle = match[1]
            before = main.peers.inventory(db,"route")
            write(path/"inventory.json",before)
        else:
            require(match[1]==oracle and f"verified={n}\n" in txt and
                    main.peers.inventory(db,"route")==before,"verification")


def measure(raw, p, job):
    apps = Path(p["bin"])
    path = raw/job["tag"]
    cfg = p["settings"]
    group = Path("/sys/fs/cgroup") / Path("/proc/self/cgroup").read_text().strip().split("::")[1].lstrip("/")
    require(int((group/"memory.max").read_text())==1<<28 and
            int((group/"memory.swap.max").read_text())==0 and
            os.sched_getaffinity(0)==set(range(16)),"scope")
    os.environ.update(policy("plus"))
    if job["study"]=="B":
        arm = job["binary"]
        b = p["build"]["binaries"][arm]
        start = usage()
        main.measure(raw,dict(p,bin=str(apps/arm),build=dict(binaries=b)),job)
        used = dict(before=start,after=usage())
    else:
        for arm in ("base",*job["arms"]):
            for f in ("route_load","route_read","route_get","oracle"):
                require(sha(apps/arm/f)==p["build"]["binaries"][arm][f],f)
        path.mkdir()
        if job["study"]=="db":
            fixed_db(path,group,job,cfg["records"],apps)
        else:
            fixed_c(path,group,job,cfg["records"],apps,cfg["warm"])
        used = {}
    write(path/"finished.json",dict(job=job,cpu=used,events=events(group),
          finished=datetime.now(timezone.utc).isoformat()))


def run(raw,lock,index):
    p = json.loads((raw/"plan.json").read_bytes())
    require(p["drivers"]==drivers() and p["specs"]==specs() and p["cells"]==list(schedule(p["smoke"]))
            and p["settings"]==settings(p["smoke"]),"design")
    if index is not None:
        measure(raw,p,p["cells"][index])
        return
    for i,job in enumerate(p["cells"]):
        path = raw/job["tag"]
        if (path/"finished.json").is_file():
            require(json.loads((path/"finished.json").read_bytes())["job"]==job,"record")
            continue
        with lock.open("a") as f:
            fcntl.flock(f,fcntl.LOCK_EX)
            require(not path.exists(),"incomplete observation "+job["tag"])
            print(datetime.now(timezone.utc).isoformat(),i+1,job["tag"],flush=True)
            sp.run(["systemd-run","--user","--scope","--quiet","-p","MemoryMax=256M",
                    "-p","MemorySwapMax=0","taskset","-c","0-15",sys.executable,"-B",
                    HERE/"run_reader.py","run","--raw",raw,"--job",str(i)],check=True)
    print("complete",len(p["cells"]),flush=True)


if __name__=="__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("action",choices=("register","run"))
    p.add_argument("--bin",type=Path,default=Path("build/route-triptych/reader-bin"))
    p.add_argument("--raw",type=Path,required=True)
    p.add_argument("--pilot",action="store_true")
    p.add_argument("--lock",type=Path,default=Path("build/route-measure-dec12.lock"))
    p.add_argument("--job",type=int)
    a = p.parse_args()
    if a.action=="register":
        register(a.raw.resolve(),a.bin.resolve(),a.pilot)
    else:
        run(a.raw.resolve(),a.lock,a.job)

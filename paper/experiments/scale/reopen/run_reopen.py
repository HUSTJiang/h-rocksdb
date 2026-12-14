"""Reopen 10M immutable files on separate copies under two memory budgets."""
import argparse
import ctypes
from datetime import datetime, timezone
import fcntl
import json
import mmap
import os
from pathlib import Path
import shutil
import subprocess as sp
import sys
import tempfile

import build_reopen as build
from build_reopen import HERE, W, base, check, sha, require, write, large

SIZES=(1024,2048)
OPS={"db":4194304, "C":4194304, "B":8388608}
READ=(1091051,1091081,1091123,1091157)
RECORDS=10000000
WARM=1048576
DOMAIN=round(RECORDS/0.9)
SETTINGS=dict(records=RECORDS, warm=WARM, threads=8, ops=OPS, swap_mib=0, budgets=list(SIZES),
              db_miss=10, cpus="0-15", db_cpus="0-7", warm_seed=11, automatic_wal=True)
PILOT={"db":set(large.ARMS),"C":{"route_small","remix"},"B":{"upstream_small","disco"}}


def schedule(pilot):
    for i,(seed,_) in enumerate(large.SEEDS[:1] if pilot else large.SEEDS):
        tasks=list(OPS)
        for task in tasks[i%3:]+tasks[:i%3]:
            t=tasks.index(task)
            load=seed+(1000 if task!="db" else 0)
            read=(1081013 if pilot else READ[i])+1000*t
            for pos,index in enumerate(large.WILLIAMS[(i+t)%4]):
                arm=large.ARMS[index]
                if pilot and arm not in PILOT[task]:
                    continue
                engine,_,mode=arm.partition("_")
                parent="db" if task=="db" else "C"
                start=f"{parent}-{load}-{arm}"
                order=SIZES if (i+index+t)%2==0 else SIZES[::-1]
                for j,cap in enumerate([1024] if pilot else order):
                    yield dict(tag=f"{task}-{load}-{arm}-{cap}", source=start, engine=engine,
                               arm=arm, workload=task, policy=mode or "original", load=load, read=read,
                               budget_mib=cap, position=2*pos+j+1, ops=262144 if pilot else OPS[task])


def drivers():
    return build.sources()|{"scale/reopen/run_reopen.py":sha(HERE/"run_reopen.py")}


def register(root,bins,inputs,pilot):
    info=check.read(bins/"build.json")
    build.verify(info)
    upstream=check.read(inputs/"plan.json")
    require(not upstream["smoke"] and upstream["build"]==info["previous"] and
            upstream["cells"]==list(large.schedule(False)),"source databases")
    cells=list(schedule(pilot))
    originals={}
    for name in sorted({c["source"] for c in cells}):
        src=inputs/name
        point=name.startswith("db-")
        require((src/("results.json" if point else "complete.json")).exists(),"closed database")
        item=dict(inventory=sha(src/"inventory.json"))
        if not point:
            item["oracle"]=check.read(src/"complete.json")["oracle"]
        originals[name]=item
    root.mkdir(parents=True)
    write(root/"plan.json",dict(created=datetime.now(timezone.utc).isoformat(),
          bin=str(bins),scale=str(inputs),parents=originals,build=info,smoke=pilot,cells=cells,
          settings=SETTINGS,drivers=drivers(),env=base.ENV,
          specs={k:sha(base.suite.spec(k)) for k in "CB"}))


def validate(p):
    require(p["cells"]==list(schedule(p["smoke"])) and p["settings"]==SETTINGS and
            p["drivers"]==drivers() and p["env"]==base.ENV and
            p["specs"]=={k:sha(base.suite.spec(k)) for k in "CB"},"registered parameters")
    build.verify(p["build"])


def resident(f):
    """Count pages already cached immediately before entering the new cgroup."""
    size=os.fstat(f.fileno()).st_size
    if not size:
        return 0
    pages=(size+mmap.PAGESIZE-1)//mmap.PAGESIZE
    flags=(ctypes.c_ubyte*pages)()
    with mmap.mmap(f.fileno(),0,access=mmap.ACCESS_COPY) as region:
        address=ctypes.addressof(ctypes.c_char.from_buffer(region))
        libc=ctypes.CDLL(None,use_errno=True)
        require(libc.mincore(ctypes.c_void_p(address),ctypes.c_size_t(size),flags)==0,
                "page accounting")
    return sum(v&1 for v in flags)


def clone(src, dest):
    # Only new temporary files receive the cache hint. Never open the
    # reference database in an engine or follow a link back to that database.
    dest.mkdir()
    copied={}
    for f in sorted(src.iterdir()):
        target=dest/f.name
        if f.is_symlink():
            link=f.readlink()
            require(not link.is_absolute() and link.parent==Path(".") and
                    f.resolve().parent==src.resolve(),"local peer link")
            target.symlink_to(link)
        else:
            require(f.is_file(),"closed file")
            shutil.copyfile(f,target)
            with target.open("rb") as stream:
                os.fsync(stream.fileno())
                for _ in range(3):
                    os.posix_fadvise(stream.fileno(),0,0,os.POSIX_FADV_DONTNEED)
                    count=resident(stream)
                    if not count:
                        break
                copied[f.name]=dict(bytes=target.stat().st_size,warm_pages=count)
    require(sum(v["warm_pages"] for v in copied.values())==0,"new copies not evicted")
    return copied


def args(c):
    task,e=c["workload"],c["engine"]
    if task=="db":
        command = ["taskset","-c","0-7",e+"_read","--db={db}","--benchmarks=readrandom",
                "--use_existing_db=1","--threads=8","--reads="+str(c["ops"]//8),
                "--num="+str(DOMAIN),"--seed="+str(c["load"]),"--paper_read_seed="+str(c["read"]),
                "--key_size=32","--value_size=80","--histogram=1","--progress_reports=0",
                "--compression_type=none","--reverse_key_bytes=1","--cache_size=0"]
        if e == "route":
            command.append("--gaussdb_num_tables=0")
        return command
    prog=[e+"_get","run"] if task=="C" else [e+"_mix"]
    return [*prog,"{db}",base.suite.spec(task).name,
            *map(str,(RECORDS,c["load"],c["read"],WARM,c["ops"]))]


def measure(p,c,path):
    db=path/"db"
    bins=Path(p["bin"])
    require(all(sha(bins/k)==v for k,v in p["build"]["binaries"].items()),"binaries")
    g=Path("/sys/fs/cgroup")/Path("/proc/self/cgroup").read_text().strip().split("::")[1].lstrip("/")
    limits=dict(cap=int((g/"memory.max").read_text()),swap=int((g/"memory.swap.max").read_text()),
                cpus=sorted(os.sched_getaffinity(0)))
    require(limits==dict(cap=c["budget_mib"]<<20,swap=0,cpus=list(range(16))),"resource limits")
    before=base.peers.inventory(db,c["engine"])
    require(check.digest(json.dumps(before,indent=2)+"\n")==p["parents"][c["source"]]["inventory"],
            "immutable files before open")
    call=args(c)
    resolved=call.copy()
    point=c["workload"]=="db"
    idx=3 if point else 0
    resolved[idx]=str(bins/call[idx])
    resolved=[a.replace("{db}",str(db)) for a in resolved]
    if not point:
        spec=base.suite.spec(c["workload"])
        resolved[resolved.index(spec.name)]=str(spec)
    env=base.ENV|dict(MATCHED_POLICY=c["policy"])
    if point:
        env["PEER_RECORDS"]=str(RECORDS)
    with (path/"output").open("x") as out, (path/"log").open("x") as err:
        result=sp.run(resolved,stdout=out,stderr=err,env=os.environ|env)
    events=dict(line.split() for line in (g/"memory.events").read_text().splitlines())
    require(result.returncode==0 and int(events["oom_kill"])==0,"successful run")
    after=base.peers.inventory(db,c["engine"])
    if c["workload"]!="B":
        require(before==after,"immutable read control")
    record=dict(limits=limits,call=call,env=env,events=events,status=result.returncode,
                before=before,after=after,peak=int((g/"memory.peak").read_text()))
    if point:
        oracle=[bins/"oracle",str(RECORDS),str(DOMAIN),str(c["ops"]//8),"8",str(c["read"])]
        record["expected"]=list(map(int,sp.check_output(oracle,text=True).split()))
    for name in ("output","log"):
        record[name]=(path/name).read_text()
        record[name+"_sha"]=sha(path/name)
    write(path/"completed.json",record)


def run(root,lock,index,path):
    p=check.read(root/"plan.json")
    validate(p)
    if index is not None:
        measure(p,p["cells"][index],path)
        return
    prefix=True
    for c in p["cells"]:
        out=root/c["tag"]
        if (out/"record.json").is_file():
            require(prefix,"out-of-order copy")
        else:
            require(not out.exists(),"inspect incomplete copy "+c["tag"])
            prefix=False
    for i,c in enumerate(p["cells"]):
        out=root/c["tag"]
        if (out/"record.json").is_file():
            continue
        with lock.open("a") as f:
            fcntl.flock(f,fcntl.LOCK_EX)
            out.mkdir()
            print(datetime.now(timezone.utc).isoformat(),i+1,c["tag"],flush=True)
            source=Path(p["scale"])/c["source"]
            require(sha(source/"inventory.json")==p["parents"][c["source"]]["inventory"],"original files")
            with tempfile.TemporaryDirectory(dir=out,prefix="copy-") as tmp:
                d=Path(tmp)
                try:
                    copied=clone(source/"db",d/"db")
                    write(d/"copies.json",copied)
                    sp.run(["systemd-run","--user","--scope","--quiet","-p",f"MemoryMax={c['budget_mib']}M",
                            "-p","MemorySwapMax=0","taskset","-c","0-15",sys.executable,"-B",
                            HERE/"run_reopen.py","run","--raw",root,"--cell",str(i),"--dir",d],check=True)
                    record=check.read(d/"completed.json")
                    record["copies"]=copied
                    write(out/"record.json",record)
                    from report_reopen import window
                    window(p,c,record)
                except BaseException:
                    for name in ("output","log","completed.json","copies.json"):
                        if (d/name).exists():
                            (d/name).rename(out/name)
                    raise


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action",choices=("register","run"))
    parser.add_argument("--raw",type=Path,required=True)
    parser.add_argument("--bin",type=Path,default=W/"reopen-bin")
    parser.add_argument("--inputs",type=Path,default=W/"scale")
    parser.add_argument("--pilot",action="store_true")
    parser.add_argument("--cell",type=int)
    parser.add_argument("--dir",type=Path)
    parser.add_argument("--lock",type=Path,default=Path("build/route-measure-dec12.lock"))
    a=parser.parse_args()
    if a.action=="register":
        register(a.raw.resolve(),a.bin.resolve(),a.inputs.resolve(),a.pilot)
    else:
        run(a.raw.resolve(),a.lock,a.cell,a.dir)

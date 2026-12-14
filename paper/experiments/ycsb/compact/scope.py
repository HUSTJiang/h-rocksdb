"""Load, validate, warm up and time YCSB inside one fixed memory cgroup."""
from pathlib import Path
import argparse
import hashlib
import json
import os
import re
import subprocess
import time

ROOT = Path(__file__).resolve().parent
COUNT = 1_000_000


def require(ok, message):
    if not ok:
        raise RuntimeError(message)


def run(out, binary, cmd, env, label, group):
    command = [str(binary), *map(str,cmd)]
    (out / (label+".args.json")).write_text(json.dumps(command))
    with (out / (label+".log")).open("x") as f:
        child=subprocess.Popen(command,env=env,stdout=f,stderr=subprocess.STDOUT)
        with (out / (label+".memory.jsonl")).open("x",buffering=1) as m:
            while child.poll() is None:
                try:
                    sst_maps=sum(line.rstrip().endswith(".sst") for line in Path(f"/proc/{child.pid}/maps").read_text().splitlines())
                except (FileNotFoundError,ProcessLookupError):
                    sst_maps=0
                print(json.dumps({"time":time.time(),"mapped_sst_regions":sst_maps, **{k:(group/k).read_text().strip() for k in
                       ("memory.current","memory.peak","memory.events","memory.swap.current")}}),file=m)
                try: child.wait(timeout=.5)
                except subprocess.TimeoutExpired: pass
    require(child.returncode==0,f"{label} exit {child.returncode} in {out}")
    return (out / (label+".log")).read_text()


def fixture_digest(log):
    match=re.search(r'verified=(\d+) fixture_digest=(\d+) default_rows=0 prefix16_min=(\d+) prefix16_max=(\d+)',log)
    require(match and int(match[1])==COUNT and int(match[3])>0 and int(match[4])-int(match[3])<COUNT/160,"bad fixture")
    return match[2]


def execute(config):
    out=Path(config["out"])
    out.mkdir(parents=True,exist_ok=False)
    (out/"config.json").write_text(json.dumps(config,indent=2))
    cg=Path("/sys/fs/cgroup") / Path("/proc/self/cgroup").read_text().strip().split("::")[1].lstrip("/")
    require((cg/"memory.max").read_text().strip()==str(256*1024**2),"wrong memory cap")
    require((cg/"memory.swap.max").read_text().strip()=="0","wrong swap cap")
    require(os.sched_getaffinity(0)==set(range(16)),"expected fixed pool of 16 cores")
    env=os.environ | {"YCSB_BLOCK_BYTES":str(config["block"]), "YCSB_CACHE_MIB":str(config["cache"]),
                       "YCSB_RESTART":str(config["restart"]),"YCSB_PREWARM":str(config["warm"]),
                       "YCSB_MMAP":str(config.get("mmap",0))}
    binary=ROOT/config["binary"]
    require(hashlib.sha256(binary.read_bytes()).hexdigest()==config["sha256"],"binary hash conflict")
    spec=lambda workload: str(ROOT/f"workload{workload.lower()}.spec")
    db=out/"db"
    load=run(out,binary,["load",db,spec("C"),COUNT,1048576,1,config["load"],32,80],env,"load",cg)
    require("cf=index table="+("RouteReadTable" if config["engine"]=="route" else "BlockBasedTable") in load, "wrong CF/table")
    require(f"block_bytes={config['block']} restart_interval={config['restart']} native_cache_capacity={config['cache']*2**20} mmap={config['mmap']}" in load, "options readback")
    initial=fixture_digest(load); results=[]
    for phase,threads,ops,seed in config["tests"]:
        tag=f"{phase}-t{threads}-s{seed}"
        text=run(out,binary,["run",db,spec(phase),COUNT,ops,threads,seed,32,80],env,tag,cg)
        require(f"same_process_warm_reads={config['warm']}" in text,"warmup mismatch")
        digest=fixture_digest(text)
        if phase=="C": require(initial==digest,"C changed data")
        m=re.search(r'seconds=(\S+) process_read_bytes=(\d+) qps=(\S+) trace=(\d+) read=(\d+) p99_us=(\d+) over1999=(\d+) update=(\d+) p99_us=(\d+) over1999=(\d+)',text)
        require(m,"missing timing")
        seconds,read_bytes,qps,trace,read,rp99,_,update,up99,_=m.groups()
        workers=sorted([list(map(int,x)) for x in re.findall(r'worker=(\d+) trace=(\d+) read=(\d+) update=(\d+)',text)])
        require([w[0] for w in workers]==list(range(threads)) and sum(w[2] for w in workers)==int(read)
                and sum(w[3] for w in workers)==int(update) and int(read)+int(update)==ops,"incorrect worker counts")
        require((phase=="C" and int(update)==0) or abs(int(update)/ops-({"A":.5,"B":.05}[phase]))<.01,"workload proportion")
        require(int(rp99)<2000 and int(up99)<2000,"P99 histogram overflow")
        drain=float(re.search(r'after_timing_drain_seconds=(\S+)',text)[1])
        wr=re.search(r'timed_write_bytes=(\d+) post_timing_write_bytes=(\d+) post_timing_read_bytes=(\d+)',text)
        require(wr,"missing process write counters")
        results.append(dict(phase=phase,threads=threads,ops=ops,seed=seed,qps=float(qps),seconds=float(seconds),
                       read=int(read),update=int(update),read_p99=int(rp99),update_p99=int(up99),read_bytes=int(read_bytes),
                       write_bytes=int(wr[1]),post_write_bytes=int(wr[2]),post_read_bytes=int(wr[3]),
                       post_drain=drain,fixture=initial,final_digest=digest,workers=workers,trace=trace))
        (out/"results.json").write_text(json.dumps(results,indent=2))
    events=dict(line.split() for line in (cg/"memory.events").read_text().splitlines())
    require(int(events['oom_kill'])==0,"scope OOM")


if __name__=="__main__":
    p=argparse.ArgumentParser()
    p.add_argument("config")
    execute(json.loads(p.parse_args().config))

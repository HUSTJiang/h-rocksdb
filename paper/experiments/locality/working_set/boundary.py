"""Run the fixed-budget pair matrix with the same full-value client on each engine."""
import json
from pathlib import Path
import subprocess
import sys

here = Path(__file__).resolve().parent
engine_tools = here.parent / "route-e3-scale-dec01"
sys.path.insert(0, str(engine_tools))
import run as scale

out = here / "boundary"
seeds = [(9113, 9281), (9151, 9293), (9181, 9311)]
# Values, records, uniform/hot operations per worker per timed segment, warm/worker.
cells = [(80, 1_000_000, [2_000_000, 2_000_000], 256_000),
         (80, 2_000_000, [750_000, 1_500_000], 160_000),
         (80, 3_000_000, [120_000, 700_000], 65_536),
         (256, 500_000, [2_000_000, 2_000_000], 256_000),
         (256, 4_000_000, [120_000, 150_000], 65_536)]

def protocol():
    return dict(seeds=seeds, cells=cells, threads=8, memory_mib=256, swap_mib=0,
                warm_and_timed="distribution-matched warmup; two separate fixed-count timed segments",
                hot="95 percent of requests to the first 1 percent of numeric IDs",
                comparisons="paired by load seed, read seed, value size, record count and distribution",
                failure="Record a cgroup-confirmed load OOM as unavailable throughput. Retain the peer.",
                executable_provenance=scale.read(engine_tools/"provenance.json"))

def run_batch():
    assert json.loads((out/"protocol.json").read_text()) == json.loads(json.dumps(protocol()))
    for idx,(load, read) in enumerate(seeds):
        for j,(v,n,ops,warm) in enumerate(cells):
            for e in (("route","upstream") if (idx+j)%2==0 else ("upstream","route")):
                tag=f"v{v}-n{n}-{e}-s{load}"
                scope=out/tag
                if (scope/"scope.json").exists() or (scope/"confirmed-oom.json").exists():
                    continue
                assert not scope.exists(), f"inspect incomplete cell {tag} before retry"
                cfg=dict(out=str(scope), n=n,v=v, engine=e,load=load,read=read,ops=ops,warm=warm,
                         order=["uniform","hot"] if (idx+j)%2==0 else ["hot","uniform"],
                         executable_sha256=protocol()["executable_provenance"][str(v)]["binaries"][e])
                name="route-dec12-"+tag
                command=["systemd-run","--user","--scope","--unit="+name,"--quiet",
                         "-p","MemoryMax=256M","-p","MemorySwapMax=0","taskset","-c","0-15",
                         sys.executable,str(engine_tools/"run.py"),"scope",json.dumps(cfg)]
                print(tag,flush=True)
                with (out/(tag+".log")).open("x") as fd:
                    result=subprocess.run(command,stdout=fd,stderr=subprocess.STDOUT)
                if result.returncode:
                    reason=subprocess.run(["systemctl","--user","show",name+".scope","--property=Result,InvocationID,MemoryMax,MemorySwapMax"],capture_output=True,text=True)
                    failures=list(scope.glob("*.failure.json"))
                    confirmed=("Result=oom-kill" in reason.stdout or any(int(scale.read(f).get("events",{}).get("oom_kill",0))>0 for f in failures))
                    if not confirmed:raise RuntimeError((tag,result.returncode,reason.stdout))
                    stage=max(scope.glob("*.mem.jsonl"),key=lambda f:f.stat().st_mtime_ns).name.split(".")[0]
                    fact=dict(phase=stage,events=dict(oom_kill=1),systemd=reason.stdout)
                    scale.dump(scope/"confirmed-oom.json",fact)
                    if not failures:scale.dump(scope/(stage+".failure.json"),fact)
            scale.summarize(out)
    scale.summarize(out)
    done=sum((out/f"v{v}-n{n}-{e}-s{l}"/"scope.json").exists() or
             (out/f"v{v}-n{n}-{e}-s{l}"/"confirmed-oom.json").exists()
             for v,n,_,_ in cells for l,_ in seeds for e in ("route","upstream"))
    assert done==30,done

if __name__=="__main__":
    if sys.argv[1]=="register":
        out.mkdir(exist_ok=False);scale.dump(out/"protocol.json",protocol())
    elif sys.argv[1]=="run":run_batch()

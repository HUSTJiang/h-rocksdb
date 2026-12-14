"""Run the B diagnostics and the separate uninstrumented comparison."""
import argparse
from datetime import datetime,timezone
import fcntl
import json
import os
from pathlib import Path
import subprocess
import sys
HERE=Path(__file__).resolve().parent
EX=HERE.parent
sys.path.insert(0,str(EX))
sys.path.insert(0,str(EX/"peers"))
from peers.run import require,sha,write,SETTINGS
from peers.mixed import suite

TRACES=((82117,92119),(82139,92147),(82171,92173),(82207,92213))
CONFIRM=((82301,92311),(82349,92353),(82373,92389),(82421,92419))
ARMS={"trace":("base","serial","remix","disco"),
      "plain":("base","yield0","disco","serial","serial0","remix")}
CFG=dict(SETTINGS,ops=8388608)


def schedule(stage):
    names=ARMS[stage]
    for i,(load,read) in enumerate(TRACES if stage=="trace" else CONFIRM):
        # Reversed pairs keep each system's mean position equal.
        shift=(i//2)*(1 if stage=="trace" else 2)
        order=names[shift:]+names[:shift]
        if i%2:
            order=order[::-1]
        for j,arm in enumerate(order,1):
            engine=arm if arm in ("disco","remix") else "route"
            yield dict(tag=f"{stage}-{load}-{arm}",arm=arm,engine=engine,workload="B",
                       variant="both" if engine=="route" else engine,position=j,ops=CFG["ops"],
                       load=load,read=read)


def inputs():
    return {str(f.relative_to(EX)):sha(f) for f in [HERE/"run_b.py",Path(suite.__file__),
            EX/"peers/run.py",EX/"peers/mixed/client.cc",HERE/"build.py",HERE/"probes.h",HERE/"probes.cc"]}


def register(binaries,out,stage):
    data=json.loads((binaries/"meta.json").read_text())
    require(data["stage"]==stage and all(sha(binaries/k)==v for k,v in data["files"].items()), "binary")
    out.mkdir(parents=True)
    write(out/"registration.json",dict(registered=datetime.now(timezone.utc).isoformat(),stage=stage,
          bin=str(binaries),binaries=data,cells=list(schedule(stage)),settings=CFG,
          specs={k:sha(suite.spec(k)) for k in "CB"},drivers=inputs()))


def run(out,lock,index):
    plan=json.loads((out/"registration.json").read_text())
    require(plan["cells"]==list(schedule(plan["stage"])) and inputs()==plan["drivers"],"protocol")
    if index is not None:
        c=plan["cells"][index]
        os.environ.update(WRITER_POLICY=c["arm"],ROUTE_TRIAL=c["variant"])
        bins=Path(plan["bin"])
        files=plan["binaries"]["files"]
        plan["build"]=dict(files=files,loaded_with=dict(files=files))
        suite.arm(bins,bins,out,plan,c)
        return
    for j,c in enumerate(plan["cells"]):
        p=out/c["tag"]
        if p.exists():
            require((p/"complete.json").is_file(), "Inspect unfinished arm")
            continue
        with lock.open("a") as stream:
            fcntl.flock(stream,fcntl.LOCK_EX)
            print(datetime.now().isoformat(),c["tag"],flush=True)
            subprocess.run(["systemd-run","--user","--scope","--quiet","-p","MemoryMax=256M",
                 "-p","MemorySwapMax=0","taskset","-c","0-15",sys.executable,"-B",HERE/"run_b.py",
                 "run","--out",out,"--cell",str(j)],check=True)
    print("complete",len(plan["cells"]))


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("action",choices=["register","run"])
    p.add_argument("--bin",type=Path,default=Path("build/route-write-b/bin"))
    p.add_argument("--stage",choices=list(ARMS))
    p.add_argument("--out",type=Path,required=True)
    p.add_argument("--lock",type=Path,default=Path("build/route-measure-dec12.lock"))
    p.add_argument("--cell",type=int)
    a=p.parse_args()
    if a.action=="register":
        register(a.bin.resolve()/a.stage,a.out.resolve(),a.stage)
    else:
        run(a.out.resolve(),a.lock.resolve(),a.cell)

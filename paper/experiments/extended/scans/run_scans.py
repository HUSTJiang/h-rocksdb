"""Run one standard foreground YCSB-C worker in fresh 256 MiB scopes."""
from datetime import datetime,timezone
import argparse
import fcntl
import json
import os
from pathlib import Path
import subprocess as sp
import sys

from build_scans import HERE,EXT,EX,libraries,require,sha,write,sources
sys.path.insert(0,str(EXT))
import suite as driver

SEEDS=[(131011,141023),(131041,141049),(131077,141079),(131111,141119)]
POINT=["route","disco","upstream_small","route_mapped","remix","upstream","route_small","upstream_mapped"]
SCAN=["route","remix_reuse","disco","upstream_reuse","route_group","remix",
      "route_reuse","disco_reuse","upstream","route_group_reuse"]


def schedule(pilot):
    for i,(n,r) in enumerate([(1553,1733)] if pilot else SEEDS):
        for t in ("E" if pilot else "EDF"[i%3:]+"EDF"[:i%3]):
            j="EDF".index(t)
            order=SCAN if t=="E" else POINT
            offset=3*(i//2)+j
            names=order[offset:]+order[:offset]
            load,read=n+j*1000,r+j*1000
            if (i+j)%2:
                names=names[::-1]
            for pos,name in enumerate(names,1):
                fields=name.split("_")
                engine=fields[0]
                policy="small" if "small" in fields or "mapped" in fields else "original"
                yield dict(tag=f"{t}-{load}-{name}",workload=t,engine=engine,arm=name,
                     load=load,read=read,position=pos,ops=8192 if pilot else driver.OPS[t],
                     policy=policy,version="group" if "group" in fields else "control",
                     view="reuse" if "reuse" in fields else "fresh",mapped="mapped" in fields)


def drivers():
    return {str(k.relative_to(EX)):sha(k) for k in (
            HERE/"run_scans.py",EXT/"suite.py",EX/"peers/run.py")}


def settings(pilot):
    return dict(driver.CONFIG,records=100000,warm=32768,ops={"E":8192}) if pilot else driver.CONFIG


def register(out,b,wal,pilot):
    result=json.loads((b/"build.json").read_text())
    require(result["sources"]==sources() and result["archives"]["sources"]==libraries.inputs() and
            all(sha(b/k)==v for k,v in result["files"].items()) and
            all(sha(b/arm/k)==v for arm,files in result["binaries"].items() for k,v in files.items()) and
            result["parent"]==json.loads((wal/"build.json").read_text()),"objects")
    out.mkdir(parents=True)
    cells=list(schedule(pilot))
    cfg=settings(pilot)
    write(out/"protocol.json",dict(build=result,bin=str(b),wal=str(wal),pilot=pilot,cells=cells,
          created=datetime.now(timezone.utc).isoformat(),environment=driver.ENV,drivers=drivers(),
          specs={k:sha(driver.spec(k)) for k in "CDEF"},settings=cfg))
    refs={}
    for c in cells:
        tag=c["workload"]+"-"+str(c["load"])
        if tag in refs:
            continue
        args=[b/"replay",driver.spec(c["workload"]),cfg["records"],c["load"],c["read"],c["ops"],c["workload"]]
        text=sp.check_output(list(map(str,args)),text=True)
        refs[tag]={k:int(v) for k,v in (s.split("=") for s in text.split())}
        print("reference",tag,refs[tag]["digest"],flush=True)
    write(out/"reference.json",refs)


def run(out,lock,index):
    p=json.loads((out/"protocol.json").read_text())
    require(p["cells"]==list(schedule(p["pilot"])) and drivers()==p["drivers"] and
            (out/"reference.json").is_file(),"registration")
    if index is not None:
        c=p["cells"][index]
        os.environ.update(LOG_MMAP=str(int(c["mapped"])),MATCHED_POLICY=c["policy"],SCAN_VIEW=c["view"])
        p["build"]=dict(files=p["build"]["binaries"][c["version"]],
                        loaded_with=dict(files=p["build"]["parent"]["binaries"]))
        driver.arm(Path(p["wal"]),Path(p["bin"])/c["version"],out,p,c)
        return
    for i,c in enumerate(p["cells"]):
        with lock.open("a") as f:
            fcntl.flock(f,fcntl.LOCK_EX)
            d=out/c["tag"]
            if d.exists():
                require((d/"complete.json").is_file(),"interrupted run")
                continue
            print(datetime.now().isoformat(),i+1,c["tag"],flush=True)
            sp.run(["systemd-run","--user","--scope","--quiet","-p","MemoryMax=256M",
                    "-p","MemorySwapMax=0","taskset","-c","0-15",sys.executable,"-B",
                    HERE/"run_scans.py","run","--out",out,"--cell",str(i)],check=True)
    print("complete",len(p["cells"]))


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("action",choices=("register","run"))
    p.add_argument("--bin",type=Path,default=Path("build/route-triptych/scan-bin"))
    p.add_argument("--wal",type=Path,default=Path("build/route-triptych/wal-bin"))
    p.add_argument("--out",type=Path,required=True)
    p.add_argument("--pilot",action="store_true")
    p.add_argument("--lock",type=Path,default=Path("build/route-measure-dec12.lock"))
    p.add_argument("--cell",type=int)
    a=p.parse_args()
    if a.action=="register":
        register(a.out.resolve(),a.bin.resolve(),a.wal.resolve(),a.pilot)
    else:
        run(a.out.resolve(),a.lock.resolve(),a.cell)

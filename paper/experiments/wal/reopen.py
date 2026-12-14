"""Stop only the fixture writer, without calling DB close or FlushWAL."""
import argparse
import fcntl
import json
import os
from pathlib import Path
import re
import subprocess as sp
from build import HERE, sources, sha, require, write

COUNTS = (1, 509, 513, 2049, 16387, 65537, 130001)
MODES = ("auto","mapped","buffered")


def check(data, partial=False):
    require(data["build"]["sources"]==sources() and data["fixture"]==sha(Path(__file__)), "build inputs")
    if not partial:
        require(len(data["cells"])==len(COUNTS)*len(MODES)*2, "recovery matrix")
    for i,r in enumerate(data["cells"]):
        n, mode, engine = COUNTS[i//6], MODES[i%3], ("route","upstream")[(i//3)%2]
        require((r["count"],r["mode"],r["engine"])==(n,mode,engine), "order")
        a,b = r["put"],r["read"]
        require(a["status"]==85 and b["status"]==0,"abnormal exit or reopening failed")
        seen = re.search(r"acked=(\d+) shared=(\d+)", a["log"])
        require(int(seen[1])==n and (int(seen[2])>0)==(mode=="mapped"),"mapping")
        require(f"manual={int(mode=='buffered')} hash=1" in a["log"]
                and "manual=0 hash=1" in b["log"] and "logfs mapped=0" in b["log"],"options")
        match=re.search(r"recovered=(\d+) missing=(\d+)",b["log"])
        got,loss = int(match[1]), int(match[2])
        require(got+loss==n and (mode=="buffered" or not loss),"lost acknowledged records")
    if not partial:
        for engine in ("route","upstream"):
            for mode in MODES:
                lost = [int(re.search(r"missing=(\d+)",r["read"]["log"])[1])
                        for r in data["cells"] if r["engine"]==engine and r["mode"]==mode]
                if mode=="buffered":
                    require(lost[0]==1,"buffered single record control")
                print(engine,mode,"missing",lost)


def run(b,root,lock):
    root.mkdir(parents=True)
    data=dict(build=json.loads((b/"build.json").read_bytes()), fixture=sha(Path(__file__)),cells=[])
    for n in COUNTS:
        for engine in ("route","upstream"):
            exe=b/(engine+"_exit")
            require(sha(exe)==data["build"]["binaries"][exe.name],"binary")
            for mode in MODES:
                d = root/f"{engine}-{mode}-{n}"
                r = dict(count=n, engine=engine, mode=mode)
                with lock.open("a") as f:
                    fcntl.flock(f,fcntl.LOCK_EX)
                    for phase in ("put","read"):
                        env=os.environ|dict(MATCHED_POLICY="buffered" if phase=="put" and mode=="buffered" else "small",
                                            LOG_MMAP=str(int(phase=="put" and mode=="mapped")))
                        cp=sp.run([exe,phase,d,str(n)],env=env,stdout=sp.PIPE,stderr=sp.STDOUT,text=True)
                        r[phase]=dict(status=cp.returncode,log=cp.stdout)
                        if cp.returncode != (85 if phase=="put" else 0):
                            break
                write(root/(d.name+".json"),r)
                data["cells"].append(r)
                check(data,True)
                print(d.name,r["read"]["log"].strip().splitlines()[-1],flush=True)
    check(data)
    write(root/"recovery.json",data)


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--bin",type=Path,default=Path("build/route-triptych/wal-bin"))
    p.add_argument("--lock",type=Path,default=Path("build/route-measure-dec12.lock"))
    p.add_argument("--out",type=Path)
    a=p.parse_args()
    if a.out:
        run(a.bin.resolve(),a.out.resolve(),a.lock)
    else:
        check(json.loads((HERE/"recovery.json").read_text()))

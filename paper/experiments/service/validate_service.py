"""Require the actual writer service to propagate completion and every acknowledged record."""
import argparse
import json
import os
import re
import subprocess as sp
from pathlib import Path
from build_service import HERE,sources,require,sha,write

CASES=[(e,w,m,s) for e in ("route","upstream") for w,m,s in
       ((4,0,"hash"),(8,0,"hash"),(8,1,"hash"),(8,1,"group"),(16,1,"hash"))]


def check(d):
    require(d["build"]["sources"]==sources(),"source checksums")
    require(len(d["cases"])==len(CASES),"exit coverage")
    results=d["stress"].splitlines()
    require(len(results)==6 and results[-1]=="wakeups=20","stress matrix")
    for t,result in zip([1,2,4,8,16],results):
        r={k:int(v) for k,v in [pair.split("=") for pair in result.split()]}
        require(r["workers"]==t and r["calls"]==t*30000 and
                r["calls"]>=r["groups"]>0 and 0<r["failures"]<r["calls"],"stress test")
    for cfg,r in zip(CASES,d["cases"]):
        e,w,m,s=cfg
        require(list(cfg)==r["config"] and r["put"]["status"]==85 and r["read"]["status"]==0,"completion")
        for phase in ("put","read"):
            log=r[phase]["stderr"]
            require(f"mem={s} buckets={w*8192} size={w}" in log and "manual=0 hash=1" in log,
                    "write options")
        found=re.search(r"acked=131128 readback=131128 shared=(\d+)",r["put"]["stderr"])
        require(found and bool(int(found[1]))==bool(m),"mapped WAL")
        require("recovered=131128" in r["read"]["stderr"] and "writer cpu_ns=0" in r["read"]["stderr"] and
                "gate enabled=1 calls=0 groups=0" in r["read"]["stderr"],"replay")
    print("Verified 930000 completion callbacks and 10 exits with 131128 acknowledged Puts each.")


def run(b,out):
    meta=json.loads((b/"build.json").read_text())
    require(all(sha(b/k)==v for k,v in meta["binaries"].items()),"binaries")
    out.mkdir(parents=True)
    data=dict(build=meta,stress=sp.check_output([b/"stress"],text=True),cases=[])
    for e,w,m,s in CASES:
        r=dict(config=[e,w,m,s])
        dest=out/f"{e}-{w}-{m}-{s}"
        for phase in ("put","read"):
            env=os.environ|dict(MATCHED_POLICY="small",HEAD_STYLE=s,HEAD_SIZE=str(w),PUT_QUEUE="1",
                                LOG_MMAP=str(m if phase=="put" else 0))
            p=sp.run([b/(e+"_exit"),phase,dest],capture_output=True,text=True,env=env)
            r[phase]=dict(status=p.returncode,stderr=p.stderr)
        data["cases"].append(r)
    write(out/"checks.json",data)
    check(data)


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--bin",type=Path,default=Path("build/route-triptych/service-bin"))
    p.add_argument("--out",type=Path)
    a=p.parse_args()
    if a.out:
        run(a.bin.resolve(),a.out.resolve())
    else:
        check(json.loads((HERE/"checks.json").read_text()))

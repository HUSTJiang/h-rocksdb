"""Validate both memory budgets and recover percentile brackets from the extra counters."""
import argparse
from collections import Counter, defaultdict
import gzip
import json
from pathlib import Path
import re
from statistics import median
import struct

import run_pressure as run
from run_pressure import HERE, ENV, require, check, uniform, sha
from build_pressure import sources, source
from bounded import mixed_window, CENSORED
from peers.mixed.report import histogram


def collect(root,partial):
    p=check.read(root/"plan.json")
    del p["bin"]
    records={}
    for c in p["cells"]:
        src=root/c["tag"]/"record.json"
        if not partial or src.exists():
            records[c["tag"]]=check.read(src)
    return dict(plan=p,records=records)


def bounds(i):
    if i<160:
        return 2000+i*50,2049+i*50
    if i<340:
        return 10000+(i-160)*500,10499+(i-160)*500
    if i<520:
        return 100000+(i-340)*5000,104999+(i-340)*5000
    require(i==520,"tail bin")
    return 1000000,""


def decode(text,name,total,rank,overflow):
    line,=re.findall(rf"^{name} overflow(.*)$",text,re.M)
    counts=[tuple(map(int,kv.split(":"))) for kv in line.split()]
    require(all(0<=i<=520 and v>0 for i,v in counts) and
            [i for i,v in counts]==sorted({i for i,v in counts}) and
            sum(n for i,n in counts)==overflow,"complete and ordered tail")
    samples=histogram(text,name,total)
    if rank!=CENSORED:
        return rank,rank
    low=sum(n for i,n in samples if i<2000)
    for i,n in counts:
        low+=n
        if low*100>=99*total:
            return bounds(i)
    raise ValueError("unobserved percentile")


def check_plan(p,original):
    u=p["build"]["parent"]
    b=p["build"]
    pilot=p["smoke"]
    require(p["env"]==ENV and p["drivers"]==run.drivers() and
            p["cells"]==list(run.cells(pilot)) and p["settings"]==run.settings(pilot) and
            p["specs"]==uniform.specs(),"design")
    require(b["sources"]==sources() and u["sources"]==uniform.sources() and
            b["generated"]==check.digest(source()) and b["client"]!=u["objects"]["mix"] and
            set(u["binaries"])==set(b["binaries"]),"clients")
    require(all((b["binaries"][n]!=h)==n.endswith("_mix") for n,h in u["binaries"].items()),
            "same base database loader")
    parent=HERE.parent/"evidence.json.gz"
    if original and parent.exists():
        require(json.loads(gzip.decompress(parent.read_bytes()))["plan"]["build"]==u,"uniform build")
    if not pilot:
        require(len(p["cells"])==32,"all pairs")
        for a in run.ARMS:
            rows=[c for c in p["cells"] if c["arm"]==a]
            require(sorted(c["position"] for c in rows)==list(range(1,9)) and
                    Counter(c["budget_mib"] for c in rows if c["position"]%2)=={256:2,512:2},
                    "budget order and position balance")


def verify(data,partial=False,original=True):
    p=data["plan"]
    check_plan(p,original)
    cfg=p["settings"]
    records=data["records"]
    require(set(records)=={c["tag"] for c in p["cells"][:len(records)]},"unbroken prefix")
    if not partial:
        require(len(records)==len(p["cells"]),"database count")
    rows,ratios,groups,streams=[],[],defaultdict(dict),{}
    for c in p["cells"][:len(records)]:
        item=records[c["tag"]]
        require(item["limits"]==dict(budget=c["budget_mib"]<<20,swap=0,cpus=list(range(16))),"limits")
        if c["engine"] in ("remix","disco"):
            require(set(item["footers"])=={k for k in item["run_files"] if k.endswith(".btx")},"index")
            for s in item["footers"].values():
                _,_,_,keys,_,bloom,leaf=struct.unpack("<7I",bytes.fromhex(s))
                require(keys and bloom==leaf==0,"peer filter")
        r,sig=mixed_window(c,item,cfg["records"],cfg["warm"])
        key=c["load"],c["read"]
        require(streams.setdefault(key,sig)==sig and len({q[-1] for q in sig[1]})==8,"worker streams")
        # stdout is block-buffered. Reopening on stderr can split a decimal
        # bin, so validate the two full banners and join the stdout fragments.
        # mixed_window checks the digest over the untouched bytes above.
        text=check.strip_banner(item["run"],c,2)
        for k,prefix,num in (("read","read","reads"),("write","update","updates")):
            lo,hi=decode(text,k,r[num],r[prefix+"_p99"],r[prefix+"_overflow"])
            r[prefix+"_lo"],r[prefix+"_hi"]=lo,hi
        usage,=re.findall(r"^through_drain major_faults=(\d+) input=(\d+) output=(\d+) user_us=(\d+) system_us=(\d+)$",text,re.M)
        r.update(zip(("major_faults","input_blocks","output_blocks","user_us","system_us"),map(int,usage)))
        require(r["user_us"]>0 and r["system_us"]>0,"resource counters")
        r["budget_mib"]=c["budget_mib"]
        r["slow_read_pct"]=100*r["read_overflow"]/r["reads"]
        r["peak_events"]=int(item["metadata"]["run"]["memory_events"]["max"])
        for k in ("workingset_refault_file","pgmajfault","pgsteal"):
            # These cgroup counters include warm-up, drain and database verification.
            r[k]=item["memory"]["run"][k]-item["memory"]["load"][k]
        rows.append(r)
        groups[(key,c["arm"])][c["budget_mib"]]=r
    for ((load,read),a),g in groups.items():
        if len(g)<2:
            continue
        x,y=g[512],g[256]
        entry=dict(load=load,read=read,arm=a,numerator=512,denominator=256)
        for k in ("qps","inclusive_qps","slow_read_pct","major_faults","input_blocks",
                  "user_us","system_us","workingset_refault_file"):
            entry[k]=x[k]/y[k] if y[k] else ""
        ratios.append(entry)
    if not partial and not p["smoke"]:
        require(len(rows)==32 and len(ratios)==16,"complete pairs")
    return rows,ratios


def describe(rows,pairs):
    print("arm budget Mops/s incl. slow% major_faults inputs refaults")
    for k in run.ARMS:
        for m in run.BUDGETS:
            s=[v for v in rows if v["arm"]==k and v["budget_mib"]==m]
            if s:
                print(k,m,*[f"{median(r[f] for r in s)/d:.4f}" for f,d in (
                    ("qps",1e6),("inclusive_qps",1e6),("slow_read_pct",1),("major_faults",1),
                    ("input_blocks",1),("workingset_refault_file",1))])
        z=[r["qps"] for r in pairs if r["arm"]==k]
        if z:
            print(k,len(z),f"512/256 {median(z):.4f} [{min(z):.4f}, {max(z):.4f}]")
    print(len(rows),"verified trials")


if __name__=="__main__":
    a=argparse.ArgumentParser(description=__doc__)
    a.add_argument("--raw",type=Path)
    a.add_argument("--dest",type=Path,default=HERE)
    a.add_argument("--progress",action="store_true")
    a.add_argument("--rebuilt",action="store_true")
    opts=a.parse_args()
    path=opts.dest/"evidence.json.gz"
    data=collect(opts.raw,opts.progress) if opts.raw else json.loads(gzip.decompress(path.read_bytes()))
    rows,pairs=verify(data,opts.progress,not opts.rebuilt)
    describe(rows,pairs)
    if not opts.progress and not data["plan"]["smoke"]:
        if opts.raw:
            opts.dest.mkdir(parents=True,exist_ok=True)
            path.write_bytes(gzip.compress(json.dumps(data).encode(),mtime=0))
        for name,items in (("windows.csv",rows),("pairs.csv",pairs)):
            f=opts.dest/name
            if opts.raw:
                f.write_text(check.table(items))
            require(f.read_text()==check.table(items),name)

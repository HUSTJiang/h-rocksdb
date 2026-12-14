"""Audit fixed-file reopens, request traces, histograms, process I/O and CPU."""
import argparse
from collections import Counter, defaultdict
import gzip
import json
from pathlib import Path
import re
from statistics import median

from build_reopen import EX, HERE, bounded, check, histogram, large, require
import run_reopen as r

ARMS=large.ARMS
KEYS=("qps","inclusive_qps","read_p99","update_p99","read_B","cpu_us")


def collect(root,partial):
    p=check.read(root/"plan.json")
    del p["bin"],p["scale"]
    records={}
    for c in p["cells"]:
        f=root/c["tag"]/"record.json"
        if not partial or f.exists():
            records[c["tag"]]=check.read(f)
    return dict(plan=p,records=records)


def cost(log,n):
    (v,)=re.findall(r"^interval_cost read=(\d+),(\d+) write=(\d+),(\d+) "
                    r"cpu_us=(\d+),(\d+) major=(\d+),(\d+)$",log,re.M)
    values=[int(b)-int(a) for a,b in zip(v[::2],v[1::2])]
    require(min(values)>=0 and values[2]>0,"monotone counters")
    return dict(zip(("read_B","written_B","cpu_us","major_faults"),(x/n for x in values)))


def read_phase(log,k,n):
    hist=histogram(log,k,n)
    workers=re.findall(rf"^{k} worker=(\d+) reads=(\d+) digest=(\d+)$",log,re.M)
    require([(int(i),int(a)) for i,a,_ in workers]==[(i,n//8) for i in range(8)],"worker counts")
    total=0
    for p,v in hist:
        total+=v
        if 100*total>=99*n:
            break
    ns=int(re.search(rf"^{k} reads=\d+ ns=(\d+) histogram ",log,re.M)[1])
    if p<=1999:
        require((ns,p,workers)==check.reads(log,k,n),"original C parser")
    return ns,p,dict(hist).get(2000,0),workers


def window(p,c,d):
    n,t,e=c["ops"],c["workload"],c["engine"]
    env=r.base.ENV|dict(MATCHED_POLICY=c["policy"])
    if t=="db":
        env["PEER_RECORDS"]=str(r.RECORDS)
    require(d["limits"]==dict(cap=c["budget_mib"]<<20,swap=0,cpus=list(range(16))) and
            d["call"]==r.args(c) and d["env"]==env and d["status"]==0 and
            int(d["events"]["oom_kill"])==0,"process or parameters")
    require(all(d[k+"_sha"]==check.digest(d[k]) for k in ("output","log")),"logs")
    parent=p["parents"][c["source"]]
    initial=check.inventory(d["before"],e,parent["inventory"])
    end=check.inventory(d["after"],e,check.digest(json.dumps(d["after"],indent=2)+"\n"))
    require(t=="B" or d["before"]==d["after"],"read-only files")
    require(all(not a["warm_pages"] for a in d["copies"].values()) and
            all(d["copies"][k]["bytes"]==v["bytes"] for k,v in d["before"].items()),
            "page-cache accounting")
    if e in ("remix","disco") and t=="B":
        require("drained=1 mt_bytes=0" in d["log"]+d["output"],"peer drain")
    check.strip_banner(d["log"],c,2 if t=="B" else 1)
    text=d["output"]
    rp=wp=rt=ut=overlap=""
    reads,writes=n,0
    if t=="db":
        require("verified_warm=10000000\n" in text,"checked warmup")
        rate,_,count,j=check.statistic(text,"readrandom")
        inc=rate
        rp=float(re.search(r"Percentiles:[^\n]*? P99: ([\d.]+)",text[j:])[1])
        audit=sorted(tuple(map(int,a)) for a in re.findall(
            r"point_audit tid=(\d+) found=(\d+) reads=(\d+) bytes=(\d+)",text))
        trace=sorted((int(i),h) for i,h in re.findall(r"request_digest tid=(\d+) hash=(\d+)",text))
        require(count==n and [i for i,h in trace]==list(range(8)) and len(d["expected"])==8 and
                audit==[(i,h,n//8,112*h) for i,h in enumerate(d["expected"])],"counts and value bytes")
        require(abs(sum(d["expected"])/n-.9)<(.01 if p["smoke"] else .001),"10% misses")
        if p["smoke"]:
            require(d["expected"]==check.short_hits(c["read"],n,r.RECORDS,r.DOMAIN),"independent oracle")
        signature=trace,audit
    else:
        require(f'oracle={parent["oracle"]} rows={r.RECORDS}\n' in text and
                f"verified={r.RECORDS}\n" in text,"complete verification")
        if t=="B":
            warm=check.mixed(text,"warm",r.WARM)[-1]
            reads,writes,ns,drain,overlap,trace=check.mixed(text,"timed",n)
            require(abs(writes/n-.05)<(.01 if p["smoke"] else .002),"update fraction")
            rp,rt=bounded.percentile(text,"read",reads)
            wp,ut=bounded.percentile(text,"write",writes)
        else:
            warm=read_phase(text,"warm",r.WARM)[-1]
            ns,rp,rt,trace=read_phase(text,"timed",n)
            drain=ns
        rate,inc=n*1e9/ns,n*1e9/drain
        signature=parent["oracle"],warm,trace
    row=check.row(c,"10" if t=="db" else t,initial,end,d["peak"],rate,inc,rp,wp,
                  reads,writes,overlap,rt,ut)
    if t!="db":
        for k in ("read_p99","update_p99"):
            if row[k]==2000:
                row[k]=bounded.CENSORED
    row.update(cost(d["log"],n))
    row.update(budget_mib=c["budget_mib"],source=c["source"],inventory=parent["inventory"])
    return row,signature


def audit(data,partial=False,measured=True):
    p=data["plan"]
    r.validate(p)
    cells=p["cells"]
    require(set(p["parents"])=={c["source"] for c in cells},"all source databases")
    full=not p["smoke"]
    if full:
        require(len(cells)==96 and len(p["parents"])==32,"four paired blocks, B reuses C files")
        for task in r.OPS:
            matches=[c for c in cells if c["workload"]==task]
            positions=Counter((c["arm"],(c["position"]-1)//2) for c in matches)
            direction=Counter((c["arm"],c["budget_mib"]) for c in matches if c["position"]%2)
            require(len(positions)==16 and set(positions.values())=={2} and
                    len(direction)==8 and set(direction.values())=={2},"balanced order")
    archive=HERE.parent/"evidence.json.gz"
    if measured and (archive.exists() or not partial and full):
        source=json.loads(gzip.decompress(archive.read_bytes()))
        require(p["build"]["previous"]==source["plan"]["build"],"same engine builds")
        for k,v in p["parents"].items():
            original=source["records"][k]
            require(check.digest(json.dumps(original["inventory"],indent=2)+"\n")==v["inventory"]
                    and v.get("oracle")==original.get("oracle"),"reference files and values")
    done=data["records"]
    require(list(done)==[c["tag"] for c in cells[:len(done)]] and
            (partial or len(done)==len(cells)),"complete prefix")
    rows,ratios,streams=[],[],{}
    samples=defaultdict(dict)
    for c in cells[:len(done)]:
        row,sig=window(p,c,done[c["tag"]])
        rows.append(row)
        key=row["task"],row["load"],row["read"]
        require(streams.setdefault(key,sig)==sig,"identical streams across budgets and systems")
        k=c["arm"],c["budget_mib"]
        require(k not in samples[key],"duplicate configuration")
        samples[key][k]=row
    for (t,load,read),g in samples.items():
        if full and not partial:
            require(len(g)==8,"complete block")
        for (a,m),x in g.items():
            for (b,n),y in g.items():
                if (a==b)==(m==n):
                    continue
                pair=dict(task=t,load=load,read=read,numerator=a,cap_a=m,denominator=b,cap_b=n)
                pair.update({f:bounded.ratio(x[f],y[f]) for f in KEYS})
                ratios.append(pair)
    return rows,ratios


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--raw",type=Path)
    parser.add_argument("--dest",type=Path,default=HERE)
    parser.add_argument("--progress",action="store_true")
    parser.add_argument("--rebuilt",action="store_true")
    a=parser.parse_args()
    file=a.dest/"evidence.json.gz"
    data=collect(a.raw,a.progress) if a.raw else json.loads(gzip.decompress(file.read_bytes()))
    rows,pairs=audit(data,a.progress,not a.rebuilt)
    print("task cap quantity",*ARMS)
    for t in ("10","C","B"):
        for n in r.SIZES:
            for key in ("qps","inclusive_qps","read_B","cpu_us"):
                if key=="inclusive_qps" and t!="B":
                    continue
                def show(arm):
                    v=[x[key] for x in rows if (x["task"],x["budget_mib"],x["arm"])==(t,n,arm)]
                    return f"{median(v):.3f}" if v else "-"
                print(t,n,key,*(show(arm) for arm in ARMS))
    print(len(rows),"verified reopens")
    if not a.progress and not data["plan"]["smoke"]:
        if a.raw:
            a.dest.mkdir(exist_ok=True,parents=True)
            file.write_bytes(gzip.compress(json.dumps(data).encode(),mtime=0))
        for name,items in (("windows",rows),("pairs",pairs)):
            path=a.dest/(name+".csv")
            if a.raw:
                path.write_text(check.table(items))
            require(path.read_text()==check.table(items),name)

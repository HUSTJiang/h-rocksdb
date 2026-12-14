"""Check the synchronized Put experiment before comparing any throughput."""
import argparse
from collections import Counter, defaultdict
from copy import deepcopy
import gzip
import json
from pathlib import Path
import re
from statistics import median

import run_sync as run
from run_sync import HERE, EX, ENGINES, b, base, check, require, sha
from build_capacity import bounded, banners
from report_capacity import collect, durations, logs


def configuration(p, original):
    d=p["build"]
    pilot=p["smoke"]
    cells=list(run.schedule(pilot))
    require(p["cells"]==cells and p["drivers"]==run.drivers() and
            p["settings"]==run.SETTINGS and p["env"]==base.ENV and
            p["specs"]=={k:sha(base.suite.spec(k)) for k in "CBA"},"sync plan")
    b.verify(d,original)
    if original:
        proof=check.read(HERE/"checks.json")
        require(sha(HERE/"checks.json")==p["checks"] and proof["build"]==d,"validated build")
        b.audit(proof)
        f=EX/"scale/capacity/evidence.json.gz"
        if f.is_file():
            archive=json.loads(gzip.decompress(f.read_bytes()))
            require(archive["plan"]["build"]==d["parent"],"same capacity clients")
    if not pilot:
        pos=Counter((c["arm"],(c["position"]-1)//2) for c in cells)
        order=Counter((c["arm"],c["position"]%2) for c in cells)
        require(len(pos)==32 and set(pos.values())=={1} and len(order)==16 and
                set(order.values())=={2},"paired order")


def normalize(c,record):
    # Check the complete input first. Present just the original adapter
    # banner to the generic parser on a copy, after checking the sync bit.
    item=deepcopy(record)
    meta=item["metadata"]["run"]
    text=item["run"]
    require(check.digest(text)==meta["log_sha256"],"original log")
    expr=r"per_update=(\d) completions=(\d+)\n"
    (flag,calls),=re.findall(expr,text)
    require(int(flag)==int(c["sync"]) and int(calls)>0,"mode and completed calls")
    text=re.sub(expr,"",text)
    if c["engine"] in ("route","upstream"):
        marker="wb_mib=4 wal=1 sync="+flag+"\n"
        require(text.count(marker)==2,"host write options")
        text=text.replace(marker,"wb_mib=4 wal=1 sync=0\n")
    meta["log_sha256"]=check.digest(text)
    item["run"]=text
    return item,int(calls)


def audit(e,partial=False,original=True):
    p=e["plan"]
    configuration(p,original)
    done=e["records"]
    require(list(done)==[c["tag"] for c in p["cells"][:len(done)]] and
            (partial or len(done)==len(p["cells"])),"completed prefix")
    rows=[]
    groups=defaultdict(dict)
    streams={}
    for c in p["cells"][:len(done)]:
        item,calls=normalize(c,done[c["tag"]])
        with banners(4):
            r,sig=bounded.mixed_window(c,item,c["records"],run.parent.WARM)
            text=check.strip_banner(item["run"],c,2)
        key=c["load"],c["read"]
        require(streams.setdefault(key,sig)==sig,"same per-worker operations")
        require(calls==r["updates"],"one completion per update")
        r.update(engine=c["engine"],sync=int(c["sync"]),completions=calls)
        durations(text,r,sig[-1])
        logs(item,r,p["smoke"])
        r.update(mean_update_us=r["write_ns"]/calls/1000,
                 slow_update_pct=100*r["update_overflow"]/calls)
        rows.append(r)
        groups[key][c["arm"]]=r
    pairs=[]
    for (n,q),group in groups.items():
        if not partial:
            require(len(group)==(4 if p["smoke"] else 8),"paired cells")
        for name,u in group.items():
            for den,v in group.items():
                if name==den:
                    continue
                d=dict(task="B",load=n,read=q,numerator=name,denominator=den)
                d.update({k:bounded.ratio(u[k],v[k]) for k in (*check.KEYS,"mean_update_us")})
                pairs.append(d)
    return rows,pairs


def describe(rows):
    for eng in ENGINES:
        for flag in (0,1):
            g=[r for r in rows if (r["engine"],r["sync"])==(eng,flag)]
            if g:
                print(eng,flag,len(g),*(f"{median(r[k] for r in g)/x:.3f}" for k,x in
                      (("qps",1e6),("inclusive_qps",1e6),("mean_update_us",1),
                       ("slow_update_pct",1),("elapsed_ns",1e9))))
    print(len(rows),"verified completion policies")


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--raw",type=Path)
    p.add_argument("--dest",type=Path,default=HERE)
    p.add_argument("--progress",action="store_true")
    p.add_argument("--rebuilt",action="store_true")
    a=p.parse_args()
    f=a.dest/"evidence.json.gz"
    data=collect(a.raw,a.progress) if a.raw else json.loads(gzip.decompress(f.read_bytes()))
    rows,pairs=audit(data,a.progress,not a.rebuilt)
    describe(rows)
    if not a.progress and not data["plan"]["smoke"]:
        if a.raw:
            a.dest.mkdir(exist_ok=True,parents=True)
            f.write_bytes(gzip.compress(json.dumps(data).encode(),mtime=0))
        for name,group in (("windows",rows),("pairs",pairs)):
            path=a.dest/(name+".csv")
            if a.raw:
                path.write_text(check.table(group))
            require(path.read_text()==check.table(group),name)

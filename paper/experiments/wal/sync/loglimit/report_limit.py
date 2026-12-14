"""Audit the synchronization screen (including mismatches) and the fresh paired study."""
import argparse
from collections import Counter, defaultdict
import gzip
import json
from pathlib import Path
import re
from statistics import median

import run_limit as run
from run_limit import HERE, EX, b, base, check, require, sha
from build_limit import ENGINES, PEERS
from build_capacity import bounded
from report_sync import normalize, describe
from report_capacity import collect, durations, logs


def configuration(p, original):
    cells=list(run.schedule(p["smoke"]))
    require(p["cells"]==cells and p["drivers"]==run.drivers() and
            p["settings"]==run.SETTINGS and p["env"]==base.ENV and
            p["specs"]=={k:sha(base.suite.spec(k)) for k in "CBA"},"protocol")
    b.lineage(p["build"],original)
    if original:
        proof=check.read(HERE/"checks.json")
        require(sha(HERE/"checks.json")==p["checks"] and proof["build"]==p["build"],"checked build")
        b.verify(proof)
    if not p["smoke"]:
        pos=Counter((c["arm"],(c["position"]-1)//2) for c in cells)
        order=Counter((c["arm"],c["position"]%2) for c in cells)
        require(len(pos)==32 and set(pos.values())=={1} and len(order)==16 and
                set(order.values())=={2},"balanced execution")


def mismatch(c,d,original=False):
    for phase,status in (("load",0),("run",-6)):
        info=d["metadata"][phase]
        require(check.digest(d[phase])==info["log_sha256"] and info["status"]==status and
                not int(info["memory_events"]["oom_kill"]),"failed verification log")
        with b.banners(c["wal_mib"]):
            require(base.peers.EXPECTED[c["engine"]] in d[phase],"actual limit")
    require("failed: read verification" in d["run"] and
            "verified=1000000" not in d["run"],"invalid values excluded")
    if not original:
        pat=r"check_error id=(\d+) before=(\d+) after=(\d+) end=(\d+) overlap=(\d) byte=(\d+) uniform=(\d) retry=(-?\d+) next=(\d+) reads=(\d+) writes=(\d+)"
        failures=re.findall(pat,d["run"])
        require(failures,"diagnostic missing")
        for t in failures:
            n,pre,post,end,overlap,ch,uniform,rc,new,nr,nw=map(int,t)
            require(n<c["records"] and overlap==int(pre!=post or bool(pre&256))
                    and (ch<33 or ch>126 or not uniform or (not overlap and ch!=(pre&255))),
                    "specific violation")
            print(c["tag"],"invalid read",n,pre,post,end,overlap,ch,uniform,rc,new,nr,nw)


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
        d=done[c["tag"]]
        if "rejected" in d:
            require(p["smoke"],"no failed timing observations")
            mismatch(c,d)
            continue
        item,calls=normalize(c,d)
        with b.banners(c["wal_mib"]):
            r,sig=bounded.mixed_window(c,item,c["records"],run.parent.WARM)
            text=check.strip_banner(item["run"],c,2)
        key=c["load"],c["read"],c["wal_mib"]
        require(streams.setdefault(key,sig)==sig,"same per-worker operations")
        require(calls==r["updates"],"one completion per update")
        r.update(engine=c["engine"],sync=int(c["sync"]),completions=calls)
        durations(text,r,sig[-1])
        logs(item,r,p["smoke"])
        r.update(mean_update_us=r["write_ns"]/calls/1000,
                 slow_update_pct=100*r["update_overflow"]/calls)
        rows.append(r)
        groups[key][c["arm"]]=r
    if p["smoke"]:
        return rows,[]
    pairs=[]
    for (n,q,w),group in groups.items():
        if not partial:
            require(len(group)==8 and w==64,"paired arms")
        for name,u in group.items():
            for den,v in group.items():
                if name==den:
                    continue
                d=dict(task="B",load=n,read=q,numerator=name,denominator=den)
                d.update({k:bounded.ratio(u[k],v[k]) for k in (*check.KEYS,"mean_update_us")})
                pairs.append(d)
    return rows,pairs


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
    if data["plan"]["smoke"]:
        print(len(rows),"complete pilot checks",len(data["records"])-len(rows),"verification failures")
    else:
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

"""Check the continuation experiment and reconstruct per-load file and rate ratios."""
import argparse
import csv
from datetime import datetime
import gzip
from hashlib import sha256
import io
import json
from pathlib import Path
from statistics import median

import run_resume as protocol
from build_resume import HERE, EX, ENGINE, sources, require


def read(path):
    return json.loads(path.read_bytes())


def collect(root, partial):
    plan = read(root/"plan.json")
    data = {}
    for c in plan["runs"]:
        d = root/c["tag"]
        if partial and not (d/"result.json").is_file():
            continue
        data[c["tag"]] = dict(record=read(d/"result.json"), text=(d/"raw.log").read_text())
    return dict(plan=plan,records=data)


def configuration(plan, original):
    info = plan["build"]
    require(plan == protocol.spec(info, plan["smoke"]) and info["inputs"] == sources(), "registration")
    frozen = read(EX/"engine/source.json")
    require(info["source"] == frozen["build_input_sha256"][str(ENGINE)] and
            info["header"] == frozen["build_input_sha256"]["include/rocksdb/route_read_table.h"],
            "original engine and restart interval")
    if original:
        library = read(EX/"wal/recovery.json")["build"]["repair"]["library"]
        require(info["library"] == library and info["compiler"]=="13.3.0" and
                info["patched"]=="c5d3642072e1ee352b17d64740a2e49582a84848d5adc920ce3c70c2afc697a6" and
                info["binary"]=="e33cf4303ae96cb7dbdb73a8230b210bd642c5b3ad2ece56ad1e3155e62d4967",
                "original binary")


def check(plan,cell,data):
    rec,text = data["record"],data["text"]
    require(rec["job"] == cell and
            all(rec[k] == plan[v] for k,v in (("cpu","cpus"),("memory","memory"),("swap","swap"))) and
            rec["sha256"]==sha256(text.encode()).hexdigest() and
            datetime.fromisoformat(rec["start"])<datetime.fromisoformat(rec["end"]) and
            rec["peak"]>0 and rec["events"]["oom"]==rec["events"]["oom_kill"]==0,
            "command, log and memory")
    lines = iter(text.splitlines())

    def line(tag):
        t,*fields=next(lines).split()
        require(t==tag,"ordered output "+t)
        return tuple(map(int,fields))

    seed,files,bits,order,size=line("loaded")
    require((seed,files,bits,order)==tuple(cell[k] for k in ("seed","files","bits","order"))
            and size>0,"frozen geometry")
    samples=plan["sample"]
    for j in range(3):
        miss=(0,10,90)[(j+order)%3]
        flags=((order+j)%2,(order+j+1)%2)
        trace={}
        for flag in flags:
            m,v,h,p,w,a,u,r,s,n,e,z=line("trace")
            require((m,v)==(miss,flag) and 0<=h<=samples and p+a+u==samples and
                    0<=r<=w<=p and 0<=a<=samples-h and 0<=u<=samples and
                    (not s if not flag else r<=s<=r*(files-1)) and
                    n==e and p+u<=n<=files*(p+u), "oracle-checked probes")
            trace[flag]=(h,p,w,a,u,r,z,s,n)
        h,p,w,a,u,r,z,s,n=trace[1]
        n0=trace[0][-1]
        require(trace[0]==(h,p,w,a,u,r,z,0,n0) and n0==n+s and n>0, "same trace and prefix")
        timed={}
        for flag in flags:
            m,v,ops,ns,hits,digest=line("time")
            require((m,v,ops)==(miss,flag,plan["ops"]) and ns>0 and 0<=hits<=ops
                    and abs(hits/ops-(1-miss/100))<.01,"timed stream")
            timed[v]=(ns,hits,digest)
        before,t_after=timed[0][0],timed[1][0]
        require(timed[0][1:]==timed[1][1:] and
                (miss!=0 or (h==samples and hits==ops)), "paired outcomes")
        yield dict(seed=seed, files=files, bits=bits, image_bytes=size, misses=miss,
                   first=("resume" if flags[0] else "restart"), queries=samples, hits=h,
                   proven=p, collisions=w, absent=a, unresolved=u, shortened=r,
                   skipped=s, restart_files=n0, resume_files=n, attempts_ratio=n/n0,
                   ops=ops, timed_hits=hits, restart_ns=before, resume_ns=t_after,
                   restart_qps=ops*1e9/before, resume_qps=ops*1e9/t_after,
                   speedup=before/t_after)
    require(list(lines)==["verified"],"completed database")


def audit(data,partial,original):
    plan=data["plan"]
    configuration(plan,original)
    cells=plan["runs"]
    d=data["records"]
    require(list(d)==[c["tag"] for c in cells[:len(d)]] and (partial or len(cells)==len(d)),
            "registered prefix")
    rows=[]
    for c in cells[:len(d)]:
        rows.extend(check(plan,c,d[c["tag"]]))
    return rows


def table(rows):
    f=io.StringIO()
    w=csv.DictWriter(f,fieldnames=list(rows[0]),lineterminator="\n")
    w.writeheader()
    w.writerows(rows)
    return f.getvalue()


def describe(rows):
    fields=("files","bits","misses")
    key=lambda r:tuple(r[k] for k in fields)
    for group in sorted(set(map(key,rows))):
        g=[r for r in rows if key(r)==group]
        ratios=[r["speedup"] for r in g]
        print(*group,len(g),*(f"{v:.4f}" for v in
              (median(r["attempts_ratio"] for r in g),median(ratios),min(ratios),max(ratios))))
    print(len(rows),"verified continuation pairs")


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--raw",type=Path)
    p.add_argument("--progress",action="store_true")
    p.add_argument("--rebuilt",action="store_true")
    p.add_argument("--dest",type=Path,default=HERE)
    a=p.parse_args()
    evidence=a.dest/"evidence.json.gz"
    data=collect(a.raw,a.progress) if a.raw else json.loads(gzip.decompress(evidence.read_bytes()))
    rows=audit(data,a.progress,not a.rebuilt)
    describe(rows)
    if not a.progress and not data["plan"]["smoke"]:
        target=a.dest/"windows.csv"
        if a.raw:
            a.dest.mkdir(parents=True,exist_ok=True)
            evidence.write_bytes(gzip.compress(json.dumps(data).encode(),mtime=0))
            target.write_text(table(rows))
        require(target.read_text()==table(rows),"continuation results")

"""Reconstruct rows from the actual native field logs and verify each partition census."""
import argparse
from collections import defaultdict
import csv
import gzip
from functools import lru_cache
import hashlib
import io
import json
from pathlib import Path
from statistics import median

from build_routes import HERE, YCSB, sha, source_ids, sources
from run_routes import require,stage,drivers


def table(rows):
    s=io.StringIO()
    csvout=csv.DictWriter(s,fieldnames=rows[0],lineterminator="\n")
    csvout.writeheader()
    csvout.writerows(rows)
    return s.getvalue()


def digest(t):
    return hashlib.sha256(t.encode()).hexdigest()


def read(path):
    return json.loads(path.read_bytes())


@lru_cache(None)
def census(n):
    out=[0]*16
    for i in range(n):
        h=0xcbf29ce484222325
        for octet in i.to_bytes(8,"little"):
            h=((h^octet)*1099511628211)&((1<<64)-1)
        out[h>>60]+=1
    return out


def collect(root,partial):
    p=read(root/"protocol.json")
    cells={}
    for c in p["cells"]:
        d=root.resolve()/c["tag"]
        if partial and not (d/"result.json").exists():
            continue
        require(read(d/"config.json")==dict(c,build=p["bin"],out=str(d),
                sha=p["build"]["engines"][c["engine"]]["executable"]),"command inputs")
        cells[c["tag"]]=dict(log=(d/"raw.log").read_text(),exit=read(d/"exit.json"),result=read(d/"result.json"))
    del p["bin"]
    return dict(plan=p,cells=cells)


def row(c,cell):
    log=cell["log"].splitlines()
    e=cell["exit"]
    require(e["code"]==e["oom"]==e["oom_kill"]==e["swap_bytes"]==0 and e["peak_bytes"]>0,"resource scope")
    route=c["engine"]=="route"
    name="RouteReadTable" if route else "BlockBasedTable"
    require(log.count(f"TABLE {name} restart={c['restart']} cache_mib=0")==3,"table")
    require(log.count(f"CONFIG {c['write_buffer_mib']<<20} {4<<20}")==3,"options")
    if route:
        require(log.count("PARTITION "+c["layout"])==3,"partition")
        hist,=([int(t) for t in l.split()[1:]] for l in log if l.startswith("ROUTES "))
        expected=census(c["records"]) if c["layout"]=="domain" else [0]*7+[c["records"]]+[0]*8
        require(hist==expected,"route census")
    def records(label):
        return [{k:(float(v) if "seconds" in k else int(v)) for k,v in
                 [token.split("=",1) for token in l.split()[1:]]}
                for l in log if l.startswith(label+" ")]
    result,=records("RESULT")
    t=c["operations"]
    require(result["records"]==c["records"] and result["read"]+result["update"]==t,"counts")
    require(0<result["seconds"]<=result["inclusive_seconds"]<=e["scope_seconds"],"clocks")
    require(abs(result["update"]/t-{"A":.5,"B":.05,"C":0}[c["phase"]])<.001,"mix")
    for idx,k in enumerate(("read","update")):
        bins,=([tuple(map(int,p.split(":"))) for p in l.split()[2:]]
               for l in log if l.startswith(f"LAT {idx}"))
        require(sum(v for t0,v in bins)==result[k] and [x for x,_ in bins]==sorted(set(x for x,_ in bins))
                and all(0<=x<=20000 and v>0 for x,v in bins),"histogram")
        total,q=0,0
        for q,v in bins:
            total+=v
            if total*100>=result[k]*99:
                break
        require(result[k+"_p99"]==q and q<20000,"P99 bin")
    trace=[l.split()[1:] for l in log if l.startswith("TRACE ")]
    require([int(i) for i,_ in trace]==list(range(8)),"threads")
    base={k:c[k] for k in ("engine","phase","load_seed","request_seed","cache_mib","restart")}
    mem={k:e[k] for k in ("oom","oom_kill","swap_bytes","peak_bytes")}
    out=dict(**base,**result,**mem,qps=t/result["seconds"],inclusive_qps=t/result["inclusive_seconds"],
             trace_sha256=digest(json.dumps(trace)))
    require(out==cell["result"],"results")
    jobs=records("EPOCH")
    require(len(jobs)==(3 if route else 0),"counters")
    out.update(arm=c["arm"],position=c["position"],layout=c["layout"],write_buffer_mib=c["write_buffer_mib"],
               routes=sum(x>0 for x in hist) if route else "",drain_s=result["inclusive_seconds"]-result["seconds"])
    for k in ("flushes","scatter_jobs","sink_jobs","input_sst","output_sst"):
        out["load_"+k]=jobs[0][k] if route else ""
        out[k]=jobs[1][k] if route else ""
    return out


def check(data,partial=False,original=True,design=stage,provenance=drivers):
    p=data["plan"]
    build=p["build"]
    client,engine=sources()
    require(build["sources"]==source_ids() and p["drivers"]==provenance() and p["cells"]==list(design(p["pilot"])),
            "protocol")
    require(build["harness"]=={"client.cc":digest(client),"engine.cc":digest(engine),"engine.h":sha(YCSB/"engine.h")}
            and build["config"]=="checked=90 bad_splits=5 config_mismatches=2\n","fixture")
    if original:
        provenance=read(YCSB/"field-provenance.json")["reported"]
        with gzip.open(YCSB.parent/"ordered/single/validation/results.json.gz","rt") as f:
            parent=json.load(f)["variants"]["hash_once/fixed"]["library"]
        require(build["parent"]==parent and build["engines"]["upstream"]["library"]==
                provenance["engines"]["upstream"]["library"],"archives")
        require(build["native_core"]==provenance["native_core"] and build["ycsb"]==provenance["ycsb"],"client")
    if not partial:
        require({c["tag"] for c in p["cells"]}==set(data["cells"]),"coverage")
    groups=defaultdict(dict)
    windows=[]
    pairs=[]
    for c in p["cells"]:
        if partial and c["tag"] not in data["cells"]:
            continue
        r=row(c,data["cells"][c["tag"]])
        windows.append(r)
        groups[(c["phase"],c["load_seed"],c["request_seed"])][r["arm"]]=r
    for (work,load,read_seed),g in groups.items():
        require(len({(v["read"],v["update"],v["trace_sha256"]) for v in g.values()})==1,"trace mismatch")
        for a in g:
            for b in g:
                if a==b:
                    continue
                pairs.append(dict(phase=work,load_seed=load,request_seed=read_seed,numerator=a,denominator=b,
                             **{k:g[a][k]/g[b][k] if g[b][k] and g[a][k]!="" else "" for k in
                             ("qps","inclusive_qps","read_p99","update_p99","drain_s","input_sst")}))
    return windows,pairs


def report(windows,pairs):
    for work in "BAC":
        for arm in ("u16","r16","s16","u64","r64","s64"):
            sel=[r for r in windows if r["phase"]==work and r["arm"]==arm]
            if not sel:
                continue
            print(work,arm,len(sel),*[f"{median(v[k] for v in sel)/d:.3f}" if sel[0][k]!="" else "-"
                   for k,d in zip(("qps","inclusive_qps","drain_s","read_p99","update_p99","input_sst","sink_jobs"),
                                  (1e6,1e6,1,1,1,1<<30,1))])
        for a,b in [("s16","r16"),("s16","u16"),("r16","u16"),("s64","r64"),("s64","u64"),("r64","u64")]:
            for key in ("qps","inclusive_qps"):
                vals=[p[key] for p in pairs if (p["phase"],p["numerator"],p["denominator"])==(work,a,b)]
                if vals:
                    print(work,a,b,key,f"{median(vals):.3f} [{min(vals):.3f}, {max(vals):.3f}]",sum(x>1 for x in vals))
    print(len(windows),"validated databases")


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--raw",type=Path)
    p.add_argument("--dest",type=Path,default=HERE)
    p.add_argument("--progress",action="store_true")
    p.add_argument("--rebuilt",action="store_true")
    a=p.parse_args()
    path=a.dest/"evidence.json.gz"
    data=collect(a.raw,a.progress) if a.raw else json.loads(gzip.decompress(path.read_bytes()))
    windows,pairs=check(data,a.progress,not a.rebuilt)
    report(windows,pairs)
    if not a.progress and not data["plan"]["pilot"]:
        if a.raw:
            a.dest.mkdir(parents=True,exist_ok=True)
            path.write_bytes(gzip.compress(json.dumps(data).encode(),mtime=0))
        for filename,rows in (("windows.csv",windows),("pairs.csv",pairs)):
            if a.raw:
                (a.dest/filename).write_text(table(rows))
            else:
                require((a.dest/filename).read_text()==table(rows),filename)

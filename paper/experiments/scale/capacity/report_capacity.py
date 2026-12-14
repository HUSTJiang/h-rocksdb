"""Audit the capacity controls, elapsed transaction sums and engine logs."""
import argparse
from collections import Counter,defaultdict
import gzip
import json
from pathlib import Path
import re
from statistics import median
import struct

import run_capacity as run
import build_capacity as b
from build_capacity import EX,HERE,ENGINES,WIDTHS,require,check,bounded,base
from peers.mixed.report import histogram
from matched.build import adapter


def collect(root,partial):
    p=check.read(root/"plan.json")
    del p["bin"]
    records={}
    for c in p["cells"]:
        f=root/c["tag"]/"record.json"
        if not partial or f.is_file():
            records[c["tag"]]=check.read(f)
    return dict(plan=p,records=records)


def setup(p,original):
    d=p["build"]
    pilot=p["smoke"]
    cells=list(run.schedule(pilot))
    require(p["cells"]==cells and p["drivers"]==run.drivers() and
            p["settings"]==run.settings(pilot) and p["env"]==base.ENV,"plan")
    require(d["sources"]==b.sources() and d["compiler"]==d["parent"]["compiler"] and
            d["loader"]==d["parent"]["clients"]["route_get"][0],"inputs")
    parent_src=adapter(b.edits((EX/"point/rocks_adapter.cc").read_text(),
                               [("b.block_restart_interval=16;","b.block_restart_interval=4;")]))
    require(b.digest(parent_src)==d["parent"]["source"] and
            b.digest(b.host(parent_src))==d["generated"]["adapter.cc"],"host adapter geometry")
    require(d["generated"]["mix.cc"]==b.digest(b.client()) and
            all(d["generated"][k+".c"]==b.digest(b.peer(k)) for k in ("disco","remix")),
            "timer and peer capacities")
    nominal=dict(base.SETTINGS,ops=base.OPS)
    if pilot:
        nominal.update(records=100000,warm=32768)
    check.check_build(dict(p,drivers=base.drivers(),cells=list(base.schedule(pilot)),
                           build=d["parent"],settings=nominal),original)
    files=d["binaries"]
    require(set(files)=={e+"_"+s for e in ENGINES for s in ("get","mix")}|{"disco.so"} and
            files["disco.so"]==d["parent"]["binaries"]["disco.so"],"author library")
    if original:
        parent=check.read(EX/"peers/mixed/evidence.json")["protocol"]["build"]
        require(d["core"]==parent["adapter_inputs"]["core_workload.o"],"generator")
    if not pilot:
        for t in run.TASKS:
            group=[c for c in cells if c["study"]==t]
            pos=Counter((c["arm"],(c["position"]-1)//2) for c in group)
            order=Counter((c["arm"],c["position"]%2) for c in group)
            require(len(pos)==32 and set(pos.values())=={1} and len(order)==16 and
                    set(order.values())=={2},"paired ordering")


def durations(text,r,trace):
    _,_,elapsed,drained,_,_=check.mixed(text,"timed",r["ops"])
    fields=re.findall(r"^durations worker=(\d+) op=(\d) ns=(\d+) tail_ns=(\d+) max_ns=(\d+) slow=(\d+)$",
                      text,re.M)
    rows=[tuple(map(int,d)) for d in fields]
    require([(v[0],v[1]) for v in rows]==[(j,k) for k in (0,1) for j in range(8)],"timers")
    require(all(rows[j][2]+rows[j+8][2]<=elapsed for j in range(8)),"worker clocks")
    r.update(elapsed_ns=elapsed,drained_ns=drained)
    sums=[]
    for op,(name,count,censored) in enumerate((("read",r["reads"],r["read_overflow"]),
                                               ("write",r["updates"],r["update_overflow"]))):
        times=rows[op*8:op*8+8]
        for j,_,total,tail,peak,n in times:
            calls=trace[j][op+1]
            require(peak<=total<=peak*calls and 0<=tail<=total and 0<=n<=calls and
                    tail>=1999001*n and (peak>1999000)==bool(n) and
                    (peak<=tail<=n*peak if n else tail==0),"worker interval totals")
        require(sum(v[-1] for v in times)==censored,"overflow requests")
        hist=histogram(text,name,count)
        lower=sum(max((k-1)*1000+1,0)*n for k,n in hist if k<2000)
        upper=sum(k*1000*n for k,n in hist if k<2000)
        total=sum(v[2] for v in times)
        tail=sum(v[3] for v in times)
        peak=max(v[4] for v in times)
        require(lower<=total-tail<=upper and min((peak+999)//1000,2000)==hist[-1][0],
                "reconcile histogram and uncapped nanoseconds")
        r[name+"_ns"]=total
        r[name+"_tail_ns"]=tail
        r[name+"_max_ns"]=peak
        sums.append((total,tail))
    r["slow_pct"]=100*sum(v for t,v in sums)/sum(t for t,v in sums)
    r["elapsed_share_pct"]=100*sum(v for t,v in sums)/(8*elapsed)


def logs(item,r,pilot):
    entries=item["events"]
    require(entries and [d["mtime"] for d in entries]==sorted(d["mtime"] for d in entries)
            and all(len(d["sha"])==64 for d in entries),"engine logs")
    r.update(flushes="",peer_compactions="",peer_comp_ns="",peer_sst_bytes="")
    if r["engine"] in ("route","upstream"):
        counts=[]
        for d in entries:
            events=[json.loads(s.split("EVENT_LOG_v1 ",1)[1]) for s in d["entries"]]
            require(all(e["event"]=="flush_finished" for e in events),"flush events")
            counts.append(len(events))
        if pilot and len(counts)!=3:
            return
        require(len(counts)==3 and min(counts[:2])>0 and not counts[2],"load, run, verification")
        r["flushes"]=counts[1]
    else:
        files=item["run_files"]
        require(set(item["footers"])=={f for f in files if f.endswith(".btx")},"B-tree files")
        for raw in item["footers"].values():
            _,_,_,n,_,bloom,leaf=struct.unpack("<7I",bytes.fromhex(raw))
            require(n and not bloom and not leaf,"no table or leaf Bloom")
        text="\n".join(x for d in entries for x in d["entries"])
        complete=[tuple(map(int,v)) for v in re.findall(
            r"msstz_destroy hv (\d+) comp_time (\d+) writes (\d+) reads (\d+)",text)]
        if pilot and len(complete)!=3:
            return
        require(len(complete)==3 and complete[1][0]==complete[2][0] and
                complete[2][1:]==(0,0,0),"three successive closes")
        versions=[]
        for phase in ("load","run"):
            v,=re.findall(r"drained=1 mt_bytes=0 head=(\d+)",item[phase])
            versions.append(int(v))
        require(tuple(versions)==(complete[0][0],complete[1][0]),"heads at drain")
        count=text.split("msstz_destroy hv ")[1].count("xdb_do_comp times-ms ")
        require(versions[1]-versions[0]==count and count>0,"compaction advances")
        r.update(peer_compactions=count,peer_comp_ns=complete[1][1],peer_sst_bytes=complete[1][2])


def audit(e,partial=False,original=True):
    p=e["plan"]
    setup(p,original)
    done=e["records"]
    require(list(done)==[c["tag"] for c in p["cells"][:len(done)]] and
            (partial or len(done)==len(p["cells"])),"completed prefix")
    rows=[]
    groups=defaultdict(dict)
    streams={}
    for c in p["cells"][:len(done)]:
        item=done[c["tag"]]
        with b.banners(c["mib"]):
            r,sig=bounded.mixed_window(c,item,c["records"],run.WARM)
            text=check.strip_banner(item["run"],c,2)
        key=c["study"],c["load"],c["read"]
        require(streams.setdefault(key,sig)==sig,"same worker streams")
        r.update(task=c["study"],engine=c["engine"],buffer=c["mib"],records=c["records"],
                 budget_mib=c["budget_mib"])
        durations(text,r,sig[-1])
        logs(item,r,p["smoke"])
        rows.append(r)
        groups[key][c["arm"]]=r
    pairs=[]
    for (task,n,q),group in groups.items():
        if not partial:
            require(len(group)==(4 if p["smoke"] else 8),"paired cells")
        for name,u in group.items():
            for den,v in group.items():
                if name==den:
                    continue
                d=dict(task=task,load=n,read=q,numerator=name,denominator=den)
                d.update({k:bounded.ratio(u[k],v[k]) for k in check.KEYS})
                pairs.append(d)
    return rows,pairs


def describe(rows):
    for task in run.TASKS:
        for e in ENGINES:
            for m in WIDTHS:
                g=[r for r in rows if (r["task"],r["engine"],r["buffer"])==(task,e,m)]
                if not g:
                    continue
                print(task,e,m,len(g),*(f"{median(r[k] for r in g)/x:.3f}" for k,x in
                      (("qps",1e6),("inclusive_qps",1e6),("slow_pct",1),("write_max_ns",1e6))))
    print(len(rows),"validated buffers")


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--raw",type=Path)
    p.add_argument("--dest",type=Path,default=HERE)
    p.add_argument("--progress",action="store_true")
    p.add_argument("--rebuilt",action="store_true")
    a=p.parse_args()
    file=a.dest/"evidence.json.gz"
    e=collect(a.raw,a.progress) if a.raw else json.loads(gzip.decompress(file.read_bytes()))
    rows,pairs=audit(e,a.progress,not a.rebuilt)
    describe(rows)
    if not a.progress and not e["plan"]["smoke"]:
        if a.raw:
            a.dest.mkdir(exist_ok=True,parents=True)
            file.write_bytes(gzip.compress(json.dumps(e).encode(),mtime=0))
        for name,group in (("windows",rows),("pairs",pairs)):
            f=a.dest/(name+".csv")
            if a.raw:
                f.write_text(check.table(group))
            else:
                require(f.read_text()==check.table(group),name)

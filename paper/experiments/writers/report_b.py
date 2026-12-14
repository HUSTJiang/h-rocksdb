"""Recover client elapsed time and validate the separate throughput tests."""
import argparse
from collections import Counter
import gzip
import json
from pathlib import Path
import re
from statistics import median
import sys
from run_b import HERE, EX, CFG, inputs, require, schedule, sha, suite, ARMS
import buckets
import calls
sys.path.insert(0,str(EX/"targeted"))
from targeted.report import collect, banner, inventory, digest, table, latency, phase, client_output
from peers.mixed.report import histogram
from peers.run import EXPECTED

STAGES=("trace","plain","memory","calls")
TIMED=("trace","calls")
COUNTERS=("txread txwrite get put read_tail write_tail read_max write_max collisions retry "
          "joins join_ns leaders single grouped complete complete_ns wal mem delay negative maybe").split()


def events(path):
    result=[]
    for file in sorted(path.glob("rocksdb-*.log")):
        text=file.read_text(errors="replace")
        rows=[s for s in text.splitlines() if ("Flush lasted " in s or '"event": "flush_finished"' in s)]
        result.append({"digest":sha(file),"events":rows})
    fields=("allow_concurrent_memtable_write","manual_wal_flush","enable_pipelined_write",
            "write_thread_max_yield_usec","write_thread_slow_yield_usec","unordered_write",
            "enable_write_thread_adaptive_yield","memtable_factory","write_buffer_size",
            "memtable_whole_key_filtering","memtable_prefix_bloom_size_ratio","prefix_extractor")
    options=[]
    for f in sorted(path.glob("OPTIONS-*")):
        s=f.read_text()
        require('[CFOptions "index"]' in s, "missing column family")
        header,default=s.split('[CFOptions "default"]',1)
        index=default.split('[CFOptions "index"]',1)[1]
        opts=dict(re.findall(r"^  (\w+)=(.+)$",header+index,re.M))
        options.append({"digest":sha(f),"values":{k:opts[k] for k in fields}})
    return dict(logs=result,options=options)


def collect_suite(path):
    evidence=collect(path)
    for c,item in zip(evidence["protocol"]["cells"],evidence["data"]):
        if c["engine"]=="route":
            item["engine_details"]=events(path/c["tag"]/"db")
    return evidence


def check_engine(c,item):
    if c["engine"]!="route":
        return dict(flush_count="",flush_cpu_us="",flush_sum_us="")
    data=item["engine_details"]
    require(len(data["options"])==2,"retained options")
    for entry in data["options"]:
        v=entry["values"]
        name=c["arm"]
        serial=name in ("serial","serial0","identity","hash")
        require(v["allow_concurrent_memtable_write"]==str(not serial).lower() and
                v["write_thread_max_yield_usec"]==("0" if name in ("serial0","yield0") else "100")
                and v["write_thread_slow_yield_usec"]=="3" and v["enable_write_thread_adaptive_yield"]=="true",
                "writer settings")
        require(v["manual_wal_flush"]==v["enable_pipelined_write"]==v["unordered_write"]=="false" and
                v["memtable_whole_key_filtering"]=="true" and int(v["write_buffer_size"])==4<<20 and
                float(v["memtable_prefix_bloom_size_ratio"])==.02,"flush and Bloom settings")
        require(v["prefix_extractor"]==("rocksdb.Noop" if name in ("hash","identity") else "nullptr"),
                "key transform")
        if name=="hash":
            require(all(x in v["memtable_factory"] for x in ("id=HashLinkListRepFactory;",
                    "threshold=32;","bucket_count=32768;")), "hash memory table")
        else:
            require(v["memtable_factory"]=="SkipListFactory", "skip list")
    logs=data["logs"]
    require(len(logs)==3 and logs[0]["events"] and not logs[2]["events"],"load, mixed and verification logs")
    records,done={},[]
    for s in logs[1]["events"]:
        if "Flush lasted " in s:
            j,m,cpu=map(int,re.search(r"\[index\] \[JOB (\d+)\] Flush lasted (\d+) microseconds, and (\d+) cpu microseconds",s).groups())
            require(j not in records and m>0 and cpu>0,"job timing")
            records[j]=m,cpu
        else:
            record=json.loads(s.split("EVENT_LOG_v1 ")[1])
            require(record["event"]=="flush_finished","event")
            done.append(record["job"])
    require(records and sorted(done)==sorted(records),"match all logged flushes")
    return dict(flush_count=len(done),flush_cpu_us=sum(v[1] for v in records.values()),
                flush_sum_us=sum(v[0] for v in records.values()))


def options(stage,c):
    if c["engine"]!="route":
        return ""
    name=c["arm"]
    parallel=int(name not in ("serial","serial0","identity","hash"))
    limit=0 if name in ("serial0","yield0") else 100
    s=banner("both")+f"policy={name} concurrent={parallel} yield={limit}\n"
    if stage in ("memory","calls"):
        factory="HashLinkListRepFactory" if name=="hash" else "SkipListFactory"
        s+=f"representation={factory} whole_transform={int(name in ('identity','hash'))}\n"
    return s


def trace(log,nr,nu,ns,c,stage):
    internal_mode=stage=="trace" and c["engine"]=="route"
    lines=re.findall(r"^trace worker=(\d+) (.*)$",log,re.M)
    require([int(i) for i,_ in lines]==list(range(8)), "trace workers")
    t=Counter()
    maxima=[0,0]
    for i,line in lines:
        parts=[field.split('=') for field in line.split()]
        require([k for k,v in parts]==COUNTERS and all(v.isdecimal() for k,v in parts),"trace schema")
        w={k:int(v) for k,v in parts}
        r,u=map(int,re.search(rf"^timed worker={i} reads=(\d+) writes=(\d+)",log,re.M).groups())
        require(w["get"]<=w["txread"] and w["put"]+w["retry"]<=w["txwrite"]
                and w["txread"]+w["txwrite"]<=ns and w["collisions"]<=u, "nested clocks")
        if internal_mode:
            require(w["joins"]==u and w["leaders"]>=w["single"] and w["negative"]>0
                    and w["maybe"]>0 and w["mem"]>0 and w["wal"]>0,"storage counters")
            require(w["join_ns"]+w["complete_ns"]+w["wal"]+w["mem"]<=w["put"],"overlap")
        else:
            require(all(w[k]==0 for k in COUNTERS[10:]),"unexpected engine counters")
        t.update(w)
        maxima=[max(maxima[j],w[k]) for j,k in enumerate(("read_max","write_max"))]
    if internal_mode:
        require(t["joins"]==t["grouped"]==nu and t["leaders"]<=nu,"grouped writes")
        require(t["complete"]==(nu-t["single"] if c["arm"]=="base" else 0),"completion")
    for j,(label,n) in enumerate((("read",nr),("write",nu))):
        hist=histogram(log,label,n)
        tail=t[label+"_tail"]
        overflow=sum(freq for b,freq in hist if b==2000)
        require(min(2000,(maxima[j]+999)//1000)==hist[-1][0],"max vs histogram")
        require(1999001*overflow<=tail<=maxima[j]*overflow,"censored time")
        lower=sum(max(0,1000*(b-1)+1)*freq for b,freq in hist if b<2000)
        upper=sum(b*1000*freq for b,freq in hist if b<2000)
        require(lower<=t["tx"+label]-tail<=upper,"duration vs histogram")
    result=dict(read_share=t["txread"]/(8*ns),update_share=t["txwrite"]/(8*ns),
                other_share=1-(t["txread"]+t["txwrite"])/(8*ns),
                read_ns=t["txread"]/nr,update_ns=t["txwrite"]/nu,
                get_ns=t["get"]/nr,put_ns=t["put"]/nu,retry_ns=t["retry"]/nu,
                retry_count=t["collisions"],read_max_ns=maxima[0],update_max_ns=maxima[1],
                slow_read_ns=t["read_tail"],slow_update_ns=t["write_tail"])
    internal=dict(groups=t["leaders"],single_groups=t["single"],
                  puts_per_group=nu/max(t["leaders"],1),complete=t["complete"],
                  join_ns=t["join_ns"]/nu,wal_ns=t["wal"]/nu,mem_ns=t["mem"]/nu,
                  completion_ns=t["complete_ns"]/nu,delay_ns=t["delay"]/nu,
                  filter_negative=t["negative"],filter_maybe=t["maybe"])
    if not internal_mode:
        internal={k:"" for k in internal}
    return {**result,**internal}


def window(stage,c,item,*,policy=None):
    engine=c["engine"]
    require(c==item["cell"], "schedule")
    sizes={}
    # A new engine binary can use an existing adapter policy.
    adapter=c if policy is None else dict(c,arm=policy)
    extra=options(stage,adapter)
    for name in ("load","run"):
        meta=item["metadata"][name]
        raw=item[name]
        require(meta["status"]==0 and meta["log_sha256"]==digest(raw)
                and int(meta["memory_events"]["oom_kill"])==0,"exit, log or OOM")
        require(EXPECTED[engine] in raw and f'oracle={item["oracle"]} rows=1000000\n' in raw, "engine")
        if extra:
            require(raw.count(extra)==(1 if name=="load" else 2),"adapter")
        else:
            require("drained=1 mt_bytes=0" in raw,"author drain")
        sizes[name]=inventory(item[name+"_inventory"],engine,meta["inventory_sha256"])
        require(sizes[name]==meta["immutable_bytes"],"files")
    log=client_output(item["run"].replace(extra,"") if extra else item["run"],engine)
    require("verified=1000000\n" in log,"final state")
    warm=phase(log,"warm",CFG["warm"])[-1]
    nr,nu,ns,drain,overlap,workers=phase(log,"timed",c["ops"])
    require(abs(nu/c["ops"]-.05)<.002, "mix")
    r99,rt=latency(log,"read",nr)
    u99,ut=latency(log,"write",nu)
    require(("trace worker=" in log)==(stage in TIMED), "probe mode")
    probes=trace(log,nr,nu,ns,c,stage) if stage in TIMED else {}
    result=dict(stage=stage,**{k:c[k] for k in ("load","read","arm","position","ops")},
                ns=ns,drained_ns=drain,qps=c["ops"]*1e9/ns,inclusive_qps=c["ops"]*1e9/drain,
                reads=nr,updates=nu,overlap=overlap,read_p99=r99,update_p99=u99,
                slow_reads=rt,slow_updates=ut,initial_bytes=sizes["load"],final_bytes=sizes["run"],
                peak_bytes=item["metadata"]["run"]["peak"],**probes)
    result.update(check_engine(adapter,item))
    return result,(item["oracle"],warm,workers)


def analyze(data,stage):
    p=data["protocol"]
    extra={"memory":buckets,"calls":calls}.get(stage)
    expected=list(extra.schedule() if extra else schedule(stage))
    require(p["stage"]==stage and p["cells"]==expected and p["settings"]==CFG and
            len(data["data"])==len(expected),"design")
    require(p["drivers"]==(extra.sources() if extra else inputs()),"driver hash")
    require(p["specs"]=={m:sha(suite.spec(m)) for m in "CB"},"workloads")
    require(p["binaries"]["stage"]==stage and all(p["binaries"]["sources"][f.name]==sha(f)
            for f in (EX/"peers/mixed/client.cc",HERE/"build.py",HERE/"probes.h",HERE/"probes.cc")),
            "build inputs")
    rows,streams=[],{}
    for c,item in zip(p["cells"],data["data"]):
        row,ident=window(stage,c,item)
        key=c["load"],c["read"]
        require(streams.setdefault(key,ident)==ident,"unmatched requests")
        rows.append(row)
    require(len(streams)==len({v[0] for v in streams.values()})==4,"independent loads")
    pairs=[]
    for load,read in streams:
        group={r["arm"]:r for r in rows if r["load"]==load}
        for name,w in group.items():
            if name in ("disco","remix"):
                continue
            row=dict(stage=stage,load=load,read=read,arm=name)
            for k in ("qps","inclusive_qps","read_p99","update_p99"):
                for other in group:
                    row[k+"_vs_"+other]=w[k]/group[other][k]
            if stage in TIMED:
                for e in ("remix","disco"):
                    row["read_budget_vs_"+e]=w["read_share"]*w["ns"]/group[e]["ns"]
                    row["get_ns_vs_"+e]=w["get_ns"]/group[e]["get_ns"]
            pairs.append(row)
    return rows,pairs


def report(data,stage,dest=None):
    windows,pairs=analyze(data,stage)
    if dest:
        dest.mkdir(exist_ok=True,parents=True)
        (dest/(stage+".json.gz")).write_bytes(gzip.compress(json.dumps(data).encode(),mtime=0))
    for filename,records in ((stage+"_windows.csv",windows),(stage+"_pairs.csv",pairs)):
        if dest:
            (dest/filename).write_text(table(records))
        else:
            require((HERE/filename).read_text()==table(records),filename)
    for arm in sorted({w["arm"] for w in windows}):
        group=[w for w in windows if w["arm"]==arm]
        fields=(("read_share","update_share","get_ns","put_ns") if stage in TIMED else
                ("qps","inclusive_qps","read_p99","update_p99"))
        print(stage,arm,*[f"{k}={median(w[k] for w in group):.4f}" for k in fields])


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--collect",type=Path)
    parser.add_argument("--dest",type=Path)
    parser.add_argument("--stage",choices=STAGES)
    a=parser.parse_args()
    require(bool(a.collect)==bool(a.dest),"supply both --collect and --dest")
    for stage in [a.stage] if a.stage else STAGES:
        data=collect_suite(a.collect/stage) if a.collect else json.loads(gzip.decompress((HERE/(stage+".json.gz")).read_bytes()))
        report(data,stage,a.dest)

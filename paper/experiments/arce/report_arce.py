"""Reproduce results and audit Arce controller activation, jobs and immutable files."""
import argparse
from collections import defaultdict
import gzip
import json
from pathlib import Path
import re
from statistics import median
import struct

from run_arce import HERE,EX,ARMS,base,expect,schedule,settings,drivers,require,sha,BANNER
from build_arce import REV,CONFIG,LIB,sources
from matched import check
from matched.check import db_windows,ycsb_window,KEYS,table


def collect(directory,partial):
    data=check.collect(directory,partial)
    for tag,item in data["records"].items():
        if not tag.endswith(("-arce","-level")):
            continue
        logs={}
        for file in sorted((directory/tag/"db").glob("LOG*")):
            lines=file.read_text(errors="replace").splitlines()
            logs[file.name]=dict(sha=sha(file),actions=[x for x in lines if
                                    "Arce dynamic selected action" in x])
        item["engine_logs"]=logs
    return data


def check_design(p,measured,previous=False):
    pilot=p["smoke"]
    planned=list(schedule(pilot))
    engine=sources()
    clients=drivers()
    cfg=settings(pilot)
    if previous:
        # The first load-only prediction made the picker prefer no action
        # at a write stop. Verify that experiment separately, with its own
        # archived driver, bin identities, pilot size, seeds and cell tags.
        archive=HERE/"preflight"
        engine["arce/adapter.cc"]=sha(archive/"load_only.cc.txt")
        clients.update(engine)
        clients["arce/run_arce.py"]=sha(archive/"load_only.py.txt")
        if pilot:
            cfg.update(records=300000)
        else:
            for c in planned:
                c["load"]-=40000
                c["read"]-=40000
                c["tag"]=f"{c['workload']}-{c['load']}-{c['arm']}"
    require(p["cells"]==planned and p["drivers"]==clients
            and p["settings"]==cfg and p["env"]==base.ENV,"registered inputs")
    b=p["build"]
    require(b["revision"]==REV and b["config"]==CONFIG and b["source"]==engine,"engine revision")
    baseline=b["baseline"]
    nominal=dict(base.SETTINGS,ops=base.OPS)
    if pilot:
        nominal.update(records=100000,warm=32768)
    check.check_build(dict(p,build=baseline,cells=list(base.schedule(pilot)),settings=nominal,
                           drivers=base.drivers()),measured)
    for name,h in baseline["binaries"].items():
        require(b["binaries"][name]==h,"baseline changed")
    require(set(b["exports"])=={"e2_"+k for k in ("open","close","thread","unthread","put","get","drain")},
            "ABI")
    for k in ("read","load","mix","get"):
        require(b["objects"][k]==baseline["clients"]["upstream_"+k],"client object")
    require({"-fPIC","-O3","-DNDEBUG","-fopenmp"}<=set(b["flags"]) and
            len(b["binaries"][LIB])==len(b["library"])==64,"build")
    frozen=EX/"matched/evidence.json.gz"
    if measured:
        detail=b["empty_guard"]
        require(detail["original"]=="f9d70e6879cbe646d8be42e2427f555080736c83ac8641dfb4f771dc7eac0396"
                and detail["patched"]=="7d17ea2515d6d5f3d2cc2c11fbe6ed96161c7f920fe98e1e602cea867ed9c753"
                and detail["patch"]==sha(HERE/"empty.patch") and len(detail["object"])==64,
                "empty-iterator guard")
        if not pilot:
            name="patched.json.gz" if previous else "target.json.gz"
            verified=json.loads(gzip.decompress((HERE/"preflight"/name).read_bytes()))
            require(verified["plan"]["build"]==b,"pilot and study binaries")
    if measured and frozen.is_file():
        require(baseline==json.loads(gzip.decompress(frozen.read_bytes()))["plan"]["build"],"lineage")


def diagnostic(c,stage):
    task,policy=c["workload"],c["arm"]
    up=dict(A=50,B=5).get(task,0)
    w=(4<<20)//112
    weights=(f"0,{w},{w*(100-up)//up}" if up else f"0,0,{w}") if policy=="arce" else "0,0,0"
    head=(f"v11 style={policy} task={task} load={int(stage=='load')} "
          f"reads={100-up} updates={up} weights={weights} ")
    pattern=re.compile(re.escape(head)+r"m=(\d+) c=(\d+) flush=(\d+) merge=(\d+) "
                       r"files=(\d+) runs=(\d+) labeled=(\d+)\n")
    return weights,pattern


def client_bytes(c,item):
    # On close the adapter writes its controller state to stderr. stdout
    # may still hold the end of a histogram bin. Remove the two validated
    # diagnostics on a copy so the common checker sees the joined digits.
    if c["workload"] not in ("A","B"):
        return item
    raw=item["run"]
    meta=item["metadata"]["run"]
    require(check.digest(raw)==meta["log_sha256"],"original process log")
    _,pattern=diagnostic(c,"run")
    joined,n=pattern.subn("",raw)
    require(n==2 and "v11 style=" not in joined,"close diagnostics")
    settings="setting=small block=1024 interval=4 manual=0 hash=1\n"
    require(joined.count(BANNER+"\n"+settings)==2,"both complete open records")
    joined=joined.replace(BANNER+"\n"+settings,BANNER+"\n")
    phase=dict(meta,log_sha256=check.digest(joined))
    return dict(item,run=joined,metadata=dict(item["metadata"],run=phase))


def inspect_policy(c,item):
    task,policy=c["workload"],c["arm"]
    count=0
    rows=[]
    for stage in (["load"]+["miss"+str(x) for x in c["misses"]] if task=="db" else ["load","run"]):
        text=item[stage]["stderr"] if task=="db" else item[stage]
        expected=2 if stage=="run" and task in ("A","B") else 1
        require(text.count(BANNER+"\nsetting=small block=1024 interval=4 manual=0 hash=1\n")==expected,
                "reader or WAL")
        weights,pattern=diagnostic(c,stage)
        states=pattern.findall(text)
        require(len(states)==expected,"model or phase "+c["tag"]+"/"+stage)
        for j,v in enumerate(states):
            m,cap,flush,merge,n,runs,labeled=map(int,v)
            require((m>0 and cap>0) if policy=="arce" else (m==cap==0),"active controller")
            require(n>=runs>0 and n>=labeled and
                    (flush>0)==(stage=="load" or (j==0 and expected==2)),"layout or phase")
            rows.append(dict(tag=c["tag"],task=task,load=c["load"],arm=policy,phase=stage,open=j,
                             weight=weights,M=m,c=cap,flushes=flush,merges=merge,files=n,
                             runs=runs,with_run_id=labeled))
            count+=1
    logs=item["engine_logs"]
    actions=[v for log in logs.values() for v in log["actions"]]
    require(logs and all(len(v["sha"])==64 for v in logs.values()),"engine logs")
    require(bool(actions)==(policy=="arce"),"dynamic picker "+c["tag"])
    for r in rows:
        r["db_actions"]=len(actions)
    require(len(logs)==count,"missing open logs")
    return rows


def jobs_table(data):
    return [r for c in data["plan"]["cells"] if c["tag"] in data["records"] and c["engine"]=="arce"
            for r in inspect_policy(c,data["records"][c["tag"]])]


def describe(rows,ratios):
    print("task",*ARMS)
    for t in ("0","10","50","90","C","B","A"):
        if not any(r["task"]==t for r in rows):
            continue
        for name,den in (("qps",1e6),("read_p99",1),("inclusive_qps",1e6),("update_p99",1)):
            if t not in ("A","B") and name in ("inclusive_qps","update_p99"):
                continue
            values=[[float(r[name])/den for r in rows if r["arm"]==a and r["task"]==t] for a in ARMS]
            print(t,name,*[f"{median(g):.3f}" if g else "-" for g in values])
    print(len(rows),"validated windows")


def aggregate(data, measured=True, partial=False, previous=False):
    p=data["plan"]
    check_design(p,measured,previous)
    expect()
    cfg=p["settings"]
    rows, ratios, refs = [],[],{}
    groups=defaultdict(dict)
    if not partial:
        require(set(data["records"]) == {c["tag"] for c in p["cells"]}, "total windows")
    for c in p["cells"]:
        if c["tag"] not in data["records"] and partial:
            continue
        d=data["records"][c["tag"]]
        if c["engine"]=="arce":
            inspect_policy(c,d)
            d=client_bytes(c,d)
        if c["engine"] in ("remix","disco"):
            files=d["inventory"] if "inventory" in d else d["run_files"]
            require(set(d["footers"])=={k for k in files if k.endswith(".btx")}, "index list")
            for tail in d["footers"].values():
                _,_,_,keys,_,bloom,leaf = struct.unpack("<7I", bytes.fromhex(tail))
                require(keys and bloom==leaf==0, "unexpected filter")
        if c["workload"]=="db":
            series=db_windows(c,d,cfg["records"])
        else:
            series=ycsb_window(c,d,cfg["records"],cfg["warm"])
        for rec, sig in series:
            k=(rec["task"],c["load"],c["read"])
            require(refs.setdefault(k,sig) == sig, "different worker streams "+c["tag"])
            groups[k][c["arm"]]=rec
            rows.append(rec)
    for (task,load,seed), group in groups.items():
        if not partial:
            require(set(group)==set(("arce","level") if p["smoke"] else ARMS), "paired group")
        for left in group:
            for right in group:
                if right == left:
                    continue
                entry=dict(task=task,load=load,read=seed,numerator=left,denominator=right)
                for name in KEYS:
                    entry[name]=group[left][name]/group[right][name] if group[right][name] else ""
                ratios.append(entry)
    return rows, ratios


if __name__=="__main__":
    arg=argparse.ArgumentParser(description=__doc__)
    arg.add_argument("--raw",type=Path)
    arg.add_argument("--dest",type=Path,default=HERE)
    arg.add_argument("--progress",action="store_true")
    arg.add_argument("--rebuilt",action="store_true")
    a=arg.parse_args()
    file=a.dest/"evidence.json.gz"
    data=collect(a.raw, a.progress) if a.raw else json.loads(gzip.decompress(file.read_bytes()))
    rows, ratios=aggregate(data, not a.rebuilt, a.progress)
    describe(rows,ratios)
    extra=jobs_table(data)
    if a.progress or data["plan"]["smoke"]:
        require(a.raw, "partial archives do not supply paper data")
    else:
        if a.raw:
            a.dest.mkdir(exist_ok=True, parents=True)
            file.write_bytes(gzip.compress(json.dumps(data).encode(),mtime=0))
        for name, records in (("windows.csv",rows),("pairs.csv",ratios),("decisions.csv",extra)):
            f=a.dest/name
            if a.raw:
                f.write_text(table(records))
            else:
                require(f.read_text()==table(records),name)

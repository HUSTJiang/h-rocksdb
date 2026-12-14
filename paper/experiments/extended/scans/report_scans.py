"""Check every engine against an independently materialized ordered key set."""
import argparse
from collections import defaultdict
import csv
import gzip
import io
import json
from pathlib import Path
import re
import struct
from statistics import median

from run_scans import (driver,settings,schedule,drivers,HERE,EXT,EX,sources,libraries,
                       require,sha,POINT,SCAN)
from build_scans import client_code,replay_code
from extended import report as previous

FIELDS=("qps","drained_qps","p99_us","update_p99_us")


def table(rows):
    s=io.StringIO()
    writer=csv.DictWriter(s,fieldnames=rows[0],lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
    return s.getvalue()


def collect(root,partial):
    plan=previous.read(root/"protocol.json")
    arms={}
    for c in plan["cells"]:
        d=root/c["tag"]
        if partial and not (d/"complete.json").exists():
            continue
        item=previous.collect_arm(d)
        for phase in ("load","run"):
            args=previous.read(d/(phase+".args.json"))
            item[phase+"_args"]=[Path(x).name if "/" in x else x for x in args]
        if c["engine"] in ("remix","disco"):
            item["footers"]={}
            for file in sorted((d/"db").glob("*.btx")):
                with file.open("rb") as f:
                    f.seek(-28,2)
                    item["footers"][file.name]=f.read().hex()
        arms[c["tag"]]=item
    del plan["bin"],plan["wal"]
    return dict(plan=plan,reference=previous.read(root/"reference.json"),arms=arms)


def check(data,partial=False,original=True):
    p=data["plan"]
    build=p["build"]
    cfg=p["settings"]
    require(cfg==settings(p["pilot"]) and p["cells"]==list(schedule(p["pilot"])) and
            p["drivers"]==drivers() and p["environment"]==driver.ENV and
            p["specs"]=={k:sha(driver.spec(k)) for k in "CDEF"},"protocol")
    require(build["sources"]==sources() and build["archives"]["sources"]==libraries.inputs()
            and build["files"]["client.cc"]==previous.digest(client_code())
            and build["files"]["replay.cc"]==previous.digest(replay_code()),"clients")
    require(build["archives"]["parent"]==build["parent"]["input"]["libraries"]["route"],"RouteLSM input")
    control,test=(build["archives"]["arms"][v] for v in ("control","group"))
    require(control["objects"]["slot"]==test["objects"]["slot"] and
            control["objects"]["group"]["prior"]==control["objects"]["group"]["source"]==
            test["objects"]["group"]["prior"]!=test["objects"]["group"]["source"],"iterator comparison")
    if original:
        reference=previous.read(EXT/"evidence.json")["protocol"]["build"]["adapter_inputs"]
        require(all(reference[k]==v for k,v in build["inputs"].items()),"author and generator objects")
        parent=EX/"wal/evidence.json.gz"
        if parent.is_file():
            require(build["parent"]==json.loads(gzip.decompress(parent.read_bytes()))["plan"]["build"],"WAL builds")
    expected={c["workload"]+"-"+str(c["load"]) for c in p["cells"]}
    require(set(data["reference"])==expected and
            len({x["digest"] for x in data["reference"].values()})==len(expected),"reference traces")
    if not partial:
        require(set(data["arms"])=={c["tag"] for c in p["cells"]},"cell count")
    rows,pairs=[],[]
    groups=defaultdict(dict)
    for c in p["cells"]:
        if partial and c["tag"] not in data["arms"]:
            continue
        subject=data["arms"][c["tag"]]
        engine=c["engine"]
        for phase in ("load","run"):
            args=([engine+"_get","load"] if phase=="load" else [engine+"_def"])
            args+=["db",driver.spec("C" if phase=="load" else c["workload"]).name,
                   *map(str,(cfg["records"],c["load"],c["read"],cfg["warm"],c["ops"]))]
            require(subject[phase+"_args"]==args,"command")
            if engine in ("upstream","route"):
                h=1 if c["policy"]=="small" else 0
                block=1024 if h else 4096
                flag=f"setting={c['policy']} block={block} interval=4 manual=0 hash={h}\n"
                num=1 if phase=="load" else 2
                impl=re.findall(r"logfs mapped=(\d+) opened=(\d+)\n",subject[phase])
                require(subject[phase].count(flag)==num and len(impl)==num and all(
                        int(m)==int(c["mapped"]) and int(k)>0 for m,k in impl),"binding and I/O")
        if engine in ("remix","disco"):
            require(set(subject["footers"])=={k for k in subject["run_inventory"] if k.endswith(".btx")},"files")
            for s in subject["footers"].values():
                _,_,_,keys,_,bloom,leaf=struct.unpack("<7I",bytes.fromhex(s))
                require(keys and bloom==leaf==0,"filter")
        t=dict(data["reference"][c["workload"]+"-"+str(c["load"])])
        blocks=t.pop("groups")
        opened,=re.findall(r"^view=(\w+) opens=(\d+)$",subject["run"],re.M)
        require(opened==(c["view"],str(t["scans"] if c["view"]=="fresh" else blocks)),"cursor lifetime")
        # The original verifier uses module-level constants for row and warm
        # counts. Replace them only during validation of the small pilot.
        old=previous.CONFIG
        try:
            previous.CONFIG=cfg
            row=previous.window(subject,c,t)
        finally:
            previous.CONFIG=old
        row.update(arm=c["arm"],opens=int(opened[1]),files=len(subject["load_inventory"]))
        rows.append(row)
        groups[(c["workload"],c["load"],c["read"])][c["arm"]]=row
    require(len({r["warm_digest"] for r in rows})<=1,"warm-up")
    for (mix,load,seed),g in groups.items():
        if not partial:
            require(set(g)==set(SCAN if mix=="E" else POINT),"comparison coverage")
        for a in g:
            for b in g:
                if a!=b:
                    pairs.append(dict(workload=mix,load=load,read=seed,numerator=a,denominator=b,
                                 **{k:g[a][k]/g[b][k] for k in FIELDS}))
    return rows,pairs


def describe(rows,pairs):
    for w in "EDF":
        for arm in (SCAN if w=="E" else POINT):
            sel=[r for r in rows if (r["workload"],r["arm"])==(w,arm)]
            if sel:
                print(w,arm,len(sel),*[f"{median(r[k] for r in sel)/d:.3f}"
                      for k,d in zip(FIELDS+("opens",),(1000,1000,1,1,1))])
        for a,b in ([("route_group","route"),("route_reuse","route"),
                     ("route_group_reuse","route_group"),("route_group_reuse","disco_reuse"),
                     ("route_group_reuse","remix_reuse"),("route_group_reuse","upstream_reuse")]
                    if w=="E" else [("route_small","route"),("route_mapped","route_small"),
                                    ("route_mapped","remix"),("route_mapped","disco"),
                                    ("route_mapped","upstream_mapped")]):
            vals=[p["qps"] for p in pairs if (p["workload"],p["numerator"],p["denominator"])==(w,a,b)]
            if vals:
                print(w,a,b,f"{median(vals):.4f} [{min(vals):.4f}, {max(vals):.4f}]",sum(x>1 for x in vals))
    print(len(rows),"validated windows")


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--raw",type=Path)
    p.add_argument("--dest",type=Path,default=HERE)
    p.add_argument("--progress",action="store_true")
    p.add_argument("--rebuilt",action="store_true")
    a=p.parse_args()
    path=a.dest/"evidence.json.gz"
    data=collect(a.raw,a.progress) if a.raw else json.loads(gzip.decompress(path.read_bytes()))
    rows,pairs=check(data,a.progress,not a.rebuilt)
    describe(rows,pairs)
    if not (a.progress or data["plan"]["pilot"]):
        if a.raw:
            a.dest.mkdir(parents=True,exist_ok=True)
            path.write_bytes(gzip.compress(json.dumps(data).encode(),mtime=0))
        for filename,obs in (("windows.csv",rows),("pairs.csv",pairs)):
            if a.raw:
                (a.dest/filename).write_text(table(obs))
            else:
                require((a.dest/filename).read_text()==table(obs),filename)

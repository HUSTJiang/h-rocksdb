"""Verify uniform request streams and rebuild paired throughput and tail tables."""
import argparse
from collections import defaultdict
import gzip
import json
from pathlib import Path
import struct
from run_uniform import HERE,EX,base,specs,drivers,settings,schedule,sources,sha,require
from build_uniform import client
from matched import check
from bounded import mixed_window, ratio, show


def verify(data,partial=False,measured=True):
    p=data["plan"]
    build=p["build"]
    smoke=p["smoke"]
    require(p["env"]==base.ENV and p["drivers"]==drivers() and p["cells"]==list(schedule(smoke))
        and p["requestdistribution"]=="uniform" and p["specs"]==specs()
        and p["settings"]==settings(smoke) and build["sources"]==sources(),"design")
    for kind in ("get","mix"):
        require(build["generated"][kind]==check.digest(client(kind)),"YCSB guard")
    parent=build["parent"]
    check.check_build(dict(smoke=smoke,build=parent,env=p["env"],drivers=base.drivers(),
        cells=list(base.schedule(smoke)),settings=dict(p["settings"],ops=base.OPS),
        specs={k:sha(base.suite.spec(k)) for k in "CBA"}),measured)
    require(build["binaries"]["disco.so"]==parent["binaries"]["disco.so"],"author library")
    if measured:
        mixed=check.read(EX/"peers/mixed/evidence.json")["protocol"]["build"]
        require(build["remix_open"]==mixed["adapter_inputs"]["remix_open.o"] and
           build["generated"]["core"]=="fc36fff3dd55ca632f27509b8c15204d18b46d91be12452d40582a7c359d9449",
           "peer wrapper or uniform generator")
    cfg=p["settings"]
    if not partial:
        require(set(data["records"])=={c["tag"] for c in p["cells"]},"complete design")
    rows,pairs,groups,streams=[],[],defaultdict(dict),{}
    for c in p["cells"]:
        if partial and c["tag"] not in data["records"]:
            continue
        d=data["records"][c["tag"]]
        if c["engine"] in ("remix","disco"):
            files=d["inventory"] if "inventory" in d else d["run_files"]
            require(set(d["footers"])=={k for k in files if k.endswith(".btx")},"index list")
            for tail in d["footers"].values():
                _,_,_,keys,_,bloom,leaf=struct.unpack("<7I",bytes.fromhex(tail))
                require(keys and bloom==leaf==0,"peer Bloom filter")
        rec,sig=mixed_window(c,d,cfg["records"],cfg["warm"])
        k=rec["task"],c["load"],c["read"]
        require(streams.setdefault(k,sig)==sig,"request or value stream mismatch")
        require(len({worker[-1] for worker in sig[1]})==cfg["threads"],"repeated warm stream")
        rows.append(rec)
        groups[k][c["arm"]]=rec
    require(len({int(w[-1]) for v in streams.values() for w in v[2]})==len(streams)*cfg["threads"],
            "reused timed worker stream")
    for (task,load,seed),group in groups.items():
        if not partial:
            require(set(group)==set(base.ORDER),"missing profile")
        for left in group:
            for right in group:
                if left==right:
                    continue
                rec=dict(task=task,load=load,read=seed,numerator=left,denominator=right)
                for metric in check.KEYS:
                    den=group[right][metric]
                    rec[metric]=ratio(group[left][metric],den)
                pairs.append(rec)
    return rows,pairs


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--raw",type=Path)
    p.add_argument("--dest",type=Path,default=HERE)
    p.add_argument("--progress",action="store_true")
    p.add_argument("--rebuilt",action="store_true")
    a=p.parse_args()
    file=a.dest/"evidence.json.gz"
    data=check.collect(a.raw,a.progress) if a.raw else json.loads(gzip.decompress(file.read_bytes()))
    rows,pairs=verify(data,a.progress,not a.rebuilt)
    show(rows,base.ORDER)
    if a.progress or data["plan"]["smoke"]:
        require(a.raw,"partial archives cannot supply paper data")
    else:
        if a.raw:
            a.dest.mkdir(exist_ok=True,parents=True)
            file.write_bytes(gzip.compress(json.dumps(data).encode(),mtime=0))
        for name,records in (("windows.csv",rows),("pairs.csv",pairs)):
            dest=a.dest/name
            if a.raw:
                dest.write_text(check.table(records))
            require(dest.read_text()==check.table(records),name)

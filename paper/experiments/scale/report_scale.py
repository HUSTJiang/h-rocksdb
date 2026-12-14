"""Recheck all large-scale reads, values, domains, seeds and engine settings."""
import argparse
from collections import defaultdict
import gzip
import json
from pathlib import Path
import struct
from run_scale import base,EX,HERE,schedule,settings,sources,require,ARMS
from matched.check import (check_build, db_windows, ycsb_window, KEYS,
                           collect, describe, table)


def validate(p,measured):
    smoke=p["smoke"]
    require(p["cells"]==list(schedule(smoke)) and p["drivers"]==sources()
            and p["settings"]==settings(smoke) and p["env"]==base.ENV,"registered design")
    nominal=dict(base.SETTINGS,ops=base.OPS)
    if smoke:
        nominal.update(records=100000,warm=32768)
    check_build(dict(p,drivers=base.drivers(),cells=list(base.schedule(smoke)),
                     settings=nominal),measured)
    other=EX/"matched/evidence.json.gz"
    if measured and other.is_file():
        previous=json.loads(gzip.decompress(other.read_bytes()))["plan"]
        require(previous["build"]==p["build"],"same engine binaries at both scales")


def aggregate(data, measured=True, partial=False):
    p=data["plan"]
    validate(p,measured)
    cfg=p["settings"]
    rows, ratios, refs = [],[],{}
    groups=defaultdict(dict)
    if not partial:
        require(set(data["records"]) == {c["tag"] for c in p["cells"]}, "total windows")
    for c in p["cells"]:
        if c["tag"] not in data["records"] and partial:
            continue
        d=data["records"][c["tag"]]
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
            require(set(group)==set(ARMS), "paired group")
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
    if a.progress or data["plan"]["smoke"]:
        require(a.raw, "partial archives do not supply paper data")
    else:
        if a.raw:
            a.dest.mkdir(exist_ok=True, parents=True)
            file.write_bytes(gzip.compress(json.dumps(data).encode(),mtime=0))
        for name, records in (("windows.csv",rows),("pairs.csv",ratios)):
            f=a.dest/name
            if a.raw:
                f.write_text(table(records))
            else:
                require(f.read_text()==table(records),name)

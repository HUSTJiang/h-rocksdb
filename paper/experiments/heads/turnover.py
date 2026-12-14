"""Account for retained SSTables and deletion events around each mixed window.

The difference between inventories excludes intermediate files, WAL and
metadata. It is not a measure of write amplification or physical IO.
"""
import argparse
import gzip
import json
from pathlib import Path
from statistics import median
import sys

HERE = Path(__file__).resolve().parent
EX = HERE.parent
sys.path[:0]=[str(EX/"matched"),str(EX)]
from matched import check
from peers.run import sha,require


def capture(directory):
    from report_heads import collect
    data = collect(directory, True)
    history={}
    for tag,r in data["records"].items():
        if r["cell"]["engine"]!="route":
            continue
        journal={}
        for log in (directory/tag/"db").iterdir():
            if (log.name.startswith("rocksdb-") and log.name.endswith(".log")) or log.name.startswith("LOG"):
                events=[]
                for line in log.read_text().splitlines():
                    if '"event": "table_file_deletion"' in line:
                        events.append(line.split("EVENT_LOG_v1 ")[1])
                journal[sha(log)]=events
        require(set(journal)=={f["sha"] for f in r["logs"]},"log audit")
        history[tag]=journal
    return data,history


def evaluate(data,history):
    require(set(history)=={k for k,v in data["records"].items() if v["cell"]["engine"]=="route"},
            "deletion coverage")
    rows=[]
    for c in data["plan"]["cells"]:
        tag=c["tag"]
        if tag not in data["records"] or c["engine"]!="route":
            continue
        item=data["records"][tag]
        require(c==item["cell"],"registered cell")
        logs=item["logs"]
        require(len(logs)==3 and set(history[tag])=={v["sha"] for v in logs},"log hashes")
        counts=[sum('"event": "flush_finished"' in e for e in l["events"]) for l in logs]
        require(counts[0] and counts[1] and not counts[2],"load, run and reopen")
        deleted=[]
        for log in logs[1:]:
            for line in history[tag][log["sha"]]:
                event=json.loads(line)
                require(event["event"]=="table_file_deletion","deletion")
                deleted.append(event["file_number"])
        files=[]
        for phase in ("load","run"):
            inv=item[phase+"_files"]
            check.inventory(inv,c["engine"],item["metadata"][phase]["inventory_sha256"])
            files.append({int(Path(k).stem):v for k,v in inv.items() if k.endswith(".sst")})
        a,b=files
        kept = a.keys() & b.keys()
        gone = a.keys()-b.keys()
        added = b.keys()-a.keys()
        removed=set(deleted)
        require(all(a[f]==b[f] for f in kept),"a retained file changed")
        require(not removed.intersection(b),"logged deletion of live file")
        size=lambda fs,keys:sum(fs[k]["bytes"] for k in keys)
        rows.append(dict(tag=tag,study=c["study"],load=c["load"],arm=c["arm"],
                         load_flushes=counts[0],run_flushes=counts[1],
                         before=len(a),after=len(b),retained=len(kept),removed=len(gone),new=len(added),
                         removed_in_log=len(gone & removed),deletions_in_log=len(removed),
                         before_bytes=size(a,a),retained_bytes=size(a,kept),removed_bytes=size(a,gone),
                         new_live_bytes=size(b,added),after_bytes=size(b,b)))
    return rows


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--raw",type=Path)
    p.add_argument("--progress",action="store_true")
    p.add_argument("--dest",type=Path,default=HERE)
    a=p.parse_args()
    events=a.dest/"deletions.json.gz"
    file=a.dest/"turnover.csv"
    if a.raw:
        data,h=capture(a.raw)
    else:
        data=json.loads(gzip.decompress((a.dest/"evidence.json.gz").read_bytes()))
        h=json.loads(gzip.decompress(events.read_bytes()))
    rows=evaluate(data,h)
    if not a.progress:
        require(not data["plan"]["smoke"] and set(data["records"])=={c["tag"] for c in data["plan"]["cells"]},
                "complete registration")
        if a.raw:
            require(data==json.loads(gzip.decompress((a.dest/"evidence.json.gz").read_bytes())),"evidence")
            events.write_bytes(gzip.compress(json.dumps(h,sort_keys=True).encode(),mtime=0))
            file.write_text(check.table(rows))
        require(file.read_text()==check.table(rows),"turnover")
    for t,k in dict.fromkeys((r["study"],r["arm"]) for r in rows):
        g=[r for r in rows if r["study"]==t and r["arm"]==k]
        print(t,k,len(g),*(f"{median(r[name] for r in g)/unit:g}" for name,unit in
              [("load_flushes",1),("run_flushes",1),("before",1),("retained",1),
               ("new_live_bytes",2**20),("deletions_in_log",1)]))
    print(len(rows),"inventories compared, absent deletion events",
          sum(r["removed"]-r["removed_in_log"] for r in rows))

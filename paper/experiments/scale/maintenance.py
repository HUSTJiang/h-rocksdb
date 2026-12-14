"""Match B-window log counters to both original four-MiB studies."""
import argparse
from collections import Counter
import gzip
import json
from pathlib import Path
from statistics import median
import sys

HERE=Path(__file__).resolve().parent
sys.path.insert(0,str(HERE/"capacity"))
from report_capacity import logs
from run_capacity import events
from build_capacity import EX, check, require

STUDIES={"matched":6,"scale":4}
ARMS=("route_small","upstream_small","remix","disco")


def include(c):
    return c["workload"]=="B" and c["arm"] in ARMS


def gather(root,partial):
    result={}
    for s in STUDIES:
        d=root/s
        for c in check.read(d/"plan.json")["cells"]:
            if not include(c):
                continue
            f=d/c["tag"]
            if partial and not (f/"complete.json").is_file():
                continue
            item=check.collect_cell(d,c)
            key=c["tag"]
            require(key not in result,"independent seeds")
            result[key]=dict(study=s,cell=c,log_digest=item["metadata"]["run"]["log_sha256"],
                             events=events(f/"db",c["engine"] in ("remix","disco")))
    return result


def summarize(hist,partial_root=None):
    rows=[]
    expected={}
    if not partial_root:
        for s in STUDIES:
            d=json.loads(gzip.decompress((EX/s/"evidence.json.gz").read_bytes()))
            for c in d["plan"]["cells"]:
                if include(c):
                    expected[c["tag"]]=s,d["records"][c["tag"]]
        require(set(hist)==set(expected) and len(hist)==4*sum(STUDIES.values()),"B coverage")
    for tag,v in hist.items():
        c=v["cell"]
        if partial_root:
            study=v["study"]
            record=check.collect_cell(partial_root/study,c)
        else:
            study,record=expected[tag]
        require(v["study"]==study and tag==c["tag"] and c==record["cell"] and include(c)
                and v["log_digest"]==record["metadata"]["run"]["log_sha256"]
                ==check.digest(record["run"]),"window identity")
        n=1000000 if study=="matched" else 10000000
        row,_=next(check.ycsb_window(c,record,n,1048576))
        row.update(task=study,engine=c["engine"])
        logs(dict(record,events=v["events"]),row,False)
        rows.append(row)
    for s,n in STUDIES.items():
        counts=Counter(r["arm"] for r in rows if r["task"]==s)
        if not partial_root:
            require(counts==dict.fromkeys(ARMS,n),"profiles")
        for k in ARMS:
            group=[r for r in rows if r["task"]==s and r["arm"]==k]
            if group:
                print(s,k,len(group),*(f"{median(r[f] for r in group)/v:.3f}" for f,v in
                      (("qps",1e6),("inclusive_qps",1e6),("flushes",1),("peer_compactions",1),
                       ("peer_comp_ns",1e9),("peer_sst_bytes",2**20)) if group[0][f]!=""))
    return rows


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--raw",type=Path,help="Common directory containing matched and scale")
    p.add_argument("--dest",type=Path,default=HERE)
    p.add_argument("--progress",action="store_true")
    a=p.parse_args()
    if a.progress and not a.raw:
        p.error("--progress needs --raw")
    file=a.dest/"maintenance.json.gz"
    hist=gather(a.raw,a.progress) if a.raw else json.loads(gzip.decompress(file.read_bytes()))
    rows=summarize(hist,a.raw if a.progress else None)
    if not a.progress:
        table=a.dest/"maintenance.csv"
        if a.raw:
            a.dest.mkdir(exist_ok=True,parents=True)
            file.write_bytes(gzip.compress(json.dumps(hist).encode(),mtime=0))
            table.write_text(check.table(rows))
        else:
            require(table.read_text()==check.table(rows),"maintenance data")

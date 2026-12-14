"""Verify the original failed pilot, its same-file replay and the patched eight-load preflight."""
import argparse
import gzip
import json
from pathlib import Path
import re
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0,str(HERE.parent))
from report_arce import collect, aggregate, jobs_table
from build_arce import sha, require, REV, sources


def guard(build):
    g = build["empty_guard"]
    require(g["original"]=="f9d70e6879cbe646d8be42e2427f555080736c83ac8641dfb4f771dc7eac0396" and
            g["patched"]=="7d17ea2515d6d5f3d2cc2c11fbe6ed96161c7f920fe98e1e602cea867ed9c753"
            and g["patch"]==sha(HERE.parent/"empty.patch") and len(g["object"])==64,
            "changed Arce lookup patch")


def original():
    d = json.loads(gzip.decompress((HERE/"unmodified.json.gz").read_bytes()))
    require(d["plan"]["build"]==d["build"] and d["build"]["revision"]==REV, "pilot build")
    before=sources()
    before["arce/adapter.cc"]=sha(HERE/"load_only.cc.txt")
    del before["arce/empty.patch"]
    before["arce/build_arce.py"]=sha(HERE/"original.py.txt")
    require(d["build"]["source"]==before,"adapter and original build")
    cell=d["plan"]["cells"][0]
    err=json.loads(d["logs"]["error.json"])
    require(cell["tag"]==d["tag"]=="db-4211-arce" and err["phase"]=="miss10" and
            err["status"]==-11 and err["events"]["oom_kill"]==0, "original pilot outcome")
    require("SIGSEGV" in d["trace"][0] and "Version::GetFromArce" in d["trace"][1],
            "failing call")
    require("verified_warm=300000" in d["logs"]["miss0.log"], "completed hit-only pass")
    return d


def replay(d, data):
    require(d["build"]["library"]==data["plan"]["build"]["library"], "author archive")
    log=(HERE/"same_files.log").read_text()
    require("verified_warm=300000" in log and "Count: 262144 " in log, "replayed request count")
    audit=lambda text: sorted(re.findall(r"point_audit tid=(\d+) found=(\d+) reads=(\d+) bytes=(\d+)",text))
    checks=audit(log)
    record=data["records"][d["tag"]]
    require(checks==audit(record["miss10"]["stdout"]) and len(checks)==8, "replayed stream")
    require(sum(int(r[2]) for r in checks)==262144 and
            all(int(r[3])==112*int(r[1]) for r in checks), "returned bytes")
    return sum(int(r[1]) for r in checks)


def check(data):
    prefer=data["plan"]
    require(prefer["smoke"] and len(prefer["cells"])==8, "preflight coverage")
    guard(prefer["build"])
    rows,_=aggregate(data,previous=True)
    jobs=jobs_table(data)
    require(len(rows)==14 and len(jobs)==26,"pilot windows and opens")
    found=replay(original(),data)
    print("Verified unmodified failure and repaired full-value replay,",found,"hits in 262144 Gets.")
    print("Verified 14 initial pilot windows and 26 opens.")
    failed=json.loads(gzip.decompress((HERE/"load_only.json.gz").read_bytes()))
    rows,pairs=aggregate(failed,partial=True,previous=True)
    require(len(rows)==4 and not pairs and set(failed["records"])=={"db-251017-upstream_small"},
            "initial control")
    stalled=failed["stalled"]
    log=stalled["LOG"]
    actions=[s for s in log.splitlines() if "dynamic selected action" in s]
    require("Stopping writes because we have 18 level-0 files" in log
            and "start_level=-1 target_level=-1" in actions[-1]
            and "total_runs=18" in actions[-1] and not stalled["load.log"],
            "incomplete bulk load")
    print("Verified the stalled pure-update forecast and the excluded control database.")


def target(data):
    p=data["plan"]
    require(p["smoke"] and p["settings"]["records"]==1000000, "target pilot size")
    guard(p["build"])
    rows,_=aggregate(data)
    jobs=jobs_table(data)
    require(len(rows)==14 and len(jobs)==26 and
            all(r["weight"].split(",")[-1]!="0" for r in jobs if r["arm"]=="arce"),
            "full-sized pilot")
    print("Verified 14 full-size target-mix pilot windows. All pilots remain separate.")


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--raw",type=Path)
    a=p.parse_args()
    check(json.loads(gzip.decompress((HERE/"patched.json.gz").read_bytes())))
    path=HERE/"target.json.gz"
    old=collect(a.raw,False) if a.raw else json.loads(gzip.decompress(path.read_bytes()))
    target(old)
    if a.raw:
        path.write_bytes(gzip.compress(json.dumps(old).encode(),mtime=0))

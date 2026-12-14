"""Verify worker streams, hashes, resource caps and counterbalanced read modes."""
import argparse
from collections import Counter, defaultdict
from copy import deepcopy
import gzip
import json
from pathlib import Path
import re
from statistics import median

from build_reader import HERE, EX, require, sha, audit
import run_reader as drive
from report_combo import metrics, check

LABELS = tuple("route_"+k for k in drive.FIXED)
BASE = "route_suffix"
TASKS = ("0","10","50","90","C","B")


def fixed_records(path, job):
    db = path/"db"
    inventory = check.read(path/"inventory.json")
    results = {}
    for j,arm in enumerate(job["arms"],1):
        entry = dict(inventory=inventory)
        child = path/arm
        if job["study"]=="db":
            entry["results"] = check.read(child/"results.json")
            for phase in ["load",*("miss"+str(k) for k in job["misses"])]:
                file = path if phase=="load" else child
                cmd = check.read(file/(phase+"-argv.json"))
                args = cmd["command"]
                name = Path(args[3])
                require(name.parent.name==("base" if phase=="load" else arm),"reader path")
                args[3] = name.name
                cmd["command"] = [s.replace(str(db),"{db}") for s in args]
                entry[phase] = dict(cmd,stdout=(file/(phase+".log")).read_text(),
                                    stderr=(file/(phase+".stderr")).read_text())
        else:
            entry["cell"] = drive.profile(job,j)
            entry["stable_inventory_sha256"] = sha(path/"inventory.json")
            entry["metadata"] = {}
            for phase in ("load","run"):
                file = path if phase=="load" else child
                args = check.read(file/(phase+".args.json"))
                require(Path(args[0]).parent.name==("base" if phase=="load" else arm)
                        and args[2]==str(db),"common C file set")
                entry[phase+"_cmd"] = [Path(s).name if "/" in s else s for s in args]
                entry[phase] = (file/(phase+".log")).read_text()
                entry["metadata"][phase] = check.read(file/(phase+".status.json"))
            entry["oracle"] = re.search(r"oracle=(\d+) rows=",entry["load"])[1]
        results[arm] = entry
    return results


def collect(raw, partial):
    # The client records absolute paths, even if the report is invoked
    # from the repository with a relative command line.
    raw = raw.resolve()
    p = check.read(raw/"plan.json")
    records = {}
    for job in p["cells"]:
        path = raw/job["tag"]
        if partial and not (path/"finished.json").is_file():
            continue
        finished = check.read(path/"finished.json")
        if job["study"]=="B":
            entry = check.collect_cell(raw,job)
            entry["cpu"] = finished["cpu"]
        else:
            entry = fixed_records(path,job)
        records[job["tag"]] = dict(finished=finished,data=entry)
    return dict(plan=p,records=records)


def setup(p, measured):
    require(p["drivers"]==drive.drivers() and p["specs"]==drive.specs() and
            p["cells"]==list(drive.schedule(p["smoke"])) and
            p["settings"]==drive.settings(p["smoke"]) and p["env"]==drive.main.ENV,"registered design")
    if measured:
        validated = check.read(HERE/"checks.json")
        require(sha(HERE/"checks.json")==p["tests"] and validated["build"]==p["build"],"validated reader")
        audit(validated)
    else:
        from build_reader import verify
        verify(p["build"],False)
    if p["smoke"]:
        return
    groups = defaultdict(list)
    for task in drive.OPS:
        orders = defaultdict(list)
        for job in p["cells"]:
            if job["study"]!=task:
                continue
            if task=="B":
                orders[job["load"]].append(job["arm"])
            else:
                orders[job["load"]] = job["arms"]
            groups[job["load"]].append((task,job["read"]))
        names = drive.MIXED if task=="B" else drive.FIXED
        v = 1 if task=="B" else 2
        require(len(orders)==len(names)*v and all(set(o)==set(names) for o in orders.values()),"blocks")
        pos = Counter((i,s) for seq in orders.values() for i,s in enumerate(seq))
        adj = Counter((x,y) for seq in orders.values() for x,y in zip(seq,seq[1:]))
        require(len(pos)==len(names)**2 and len(adj)==len(names)*(len(names)-1) and
                set(pos.values())==set(adj.values())=={v},"position and carryover balance")
    require(len(groups)==22 and len({seq[0][1] for seq in groups.values()})==22,"load/request seeds")


def check_gates(d,c,n):
    db = c["study"]=="db"
    phases = ["load",*("miss"+str(k) for k in c["misses"])] if db else ["load","run"]
    for phase in phases:
        txt = d[phase]["stderr"] if db else d[phase]
        count = n if phase=="load" else 0
        require(txt.count(f"gate enabled=1 calls={count} groups={count}\n")==1
                and len(re.findall(r"logfs mapped=0 opened=[1-9]\d*\n",txt))==1,
                "ordinary WAL and writes")
        times = re.findall(r"writer cpu_ns=(\d+)\n",txt)
        require(len(times)==1 and (int(times[0])>0)==bool(count),"writer CPU")


def verify(data,partial=False,measured=True):
    p = data["plan"]
    setup(p,measured)
    jobs = p["cells"]
    cfg = p["settings"]
    n = cfg["records"]
    records = data["records"]
    require(list(records)==[c["tag"] for c in jobs[:len(records)]] and
            (partial or len(records)==len(jobs)),"completed prefix")
    by = defaultdict(dict)
    streams = {}
    rows = []
    for job in jobs:
        if job["tag"] not in records:
            continue
        raw = records[job["tag"]]
        end = raw["finished"]
        require(end["job"]==job and not end["events"]["oom"] and
                not end["events"]["oom_kill"],"completed job")
        mixed = job["study"]=="B"
        if mixed:
            items = [(job,deepcopy(raw["data"]))]
        else:
            items = [(drive.profile(job,j),raw["data"][k]) for j,k in enumerate(job["arms"],1)]
            require(len(items)==len(raw["data"]) and
                    all(d["inventory"]==items[0][1]["inventory"] and d["load"]==items[0][1]["load"]
                        for c,d in items),"identical immutable input")
        for c,d in items:
            if mixed:
                require(d["cpu"]==end["cpu"],"process measurement")
                cpu,calls = metrics(c,d,n)
            else:
                check_gates(d,c,n)
                cpu = dict(lifecycle_cpu_s="",writer_cpu_ns="",groups="",group_size="")
                calls = None
            series = (check.db_windows(c,d,n) if c["study"]=="db" else
                      check.ycsb_window(c,d,n,cfg["warm"]))
            for row,sig in series:
                key = (row["task"],c["load"],c["read"])
                require(streams.setdefault(key,sig)==sig and row["arm"] not in by[key],
                        "different worker streams or duplicate")
                require(calls is None or calls==row["updates"],"acknowledgements")
                row.update(cpu)
                rows.append(row)
                by[key][row["arm"]] = row
    pairs = []
    for (task,load,read),g in by.items():
        if not partial:
            require(set(g)==set(drive.MIXED if task=="B" else LABELS),"paired profiles")
        for a,left in g.items():
            for b,right in g.items():
                if a!=b:
                    pairs.append(dict(task=task,load=load,read=read,numerator=a,denominator=b,
                           **{k:left[k]/right[k] if right[k] else "" for k in check.KEYS}))
    if not partial:
        require(len(rows)==(26 if p["smoke"] else 196),"reader windows")
    return rows,pairs


def describe(rows,pairs):
    for task in TASKS:
        cmp = [("route_both","route_base"),("route_plain","route_both"),
               ("route_both","disco"),("route_plain","disco")] if task=="B" else [
               ("route_packed",BASE),("route_mapped",BASE),("route_both",BASE)]
        for a,b in cmp:
            series = [row["qps"] for row in pairs if row["task"]==task and
                      row["numerator"]==a and row["denominator"]==b]
            if series:
                print(task,a,b,len(series),f"{median(series):.4f}",
                      f"[{min(series):.4f},{max(series):.4f}]")
    print(len(rows),"audited windows")


if __name__=="__main__":
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--raw",type=Path)
    ap.add_argument("--dest",type=Path,default=HERE)
    ap.add_argument("--progress",action="store_true")
    ap.add_argument("--rebuilt",action="store_true")
    a = ap.parse_args()
    path = a.dest/"evidence.json.gz"
    data = collect(a.raw,a.progress) if a.raw else json.loads(gzip.decompress(path.read_bytes()))
    rows,pairs = verify(data,a.progress,not a.rebuilt)
    describe(rows,pairs)
    if not a.progress and not data["plan"]["smoke"]:
        if a.raw:
            a.dest.mkdir(exist_ok=True,parents=True)
            path.write_bytes(gzip.compress(json.dumps(data).encode(),mtime=0))
        for name,part in (("windows.csv",rows),("pairs.csv",pairs)):
            f = a.dest/name
            if a.raw:
                f.write_text(check.table(part))
            require(f.read_text()==check.table(part),name)

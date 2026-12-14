"""Recompute the two focused comparisons from archived outputs."""
import argparse
import csv
import gzip
import hashlib
import io
import json
from pathlib import Path
import re
from statistics import median
import sys

from execute import HERE, OPS, SETS, CONFIG, schedule, read_json, sha, require, suite
from peers.run import EXPECTED
sys.path.insert(0, str(HERE.parent / "peers/mixed"))
from peers.mixed.report import client_output, latency, phase
from native_large import statistic


def digest(log):
    return hashlib.sha256(log.encode()).hexdigest()


def table(rows):
    data = io.StringIO()
    writer = csv.DictWriter(data, fieldnames=list(rows[0]), lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
    return data.getvalue()


def collect(path):
    registration = read_json(path/"registration.json")
    del registration["bin"]
    raw = []
    for c in registration["cells"]:
        d = path/c["tag"]
        if c["workload"] == "hit10":
            row, = read_json(d/"results.json")
            item = dict(row=row, stderr=(d/"miss10.stderr").read_text(),
                        stdout=(d/"miss10.log").read_text(), inventory=read_json(d/"inventory.json"),
                        load=(d/"load.log").read_text() + (d/"load.stderr").read_text(),
                        command=read_json(d/"miss10-argv.json")["command"])
            item["command"][3] = Path(item["command"][3]).name
            item["command"] = ["--db={db}" if s.startswith("--db=") else s for s in item["command"]]
        else:
            item = read_json(d/"complete.json")
            for name in ("load","run"):
                item[name] = (d/(name+".log")).read_text()
                item[name+"_inventory"] = read_json(d/(name+".inventory.json"))
        raw.append(item)
    return dict(protocol=registration, data=raw)


def banner(variant):
    small = int(variant in ("block1k","restart1","both"))
    restart = 1 if variant == "restart1" else 4
    return (f"trial={variant} block={1024 if small else 4096} restart={restart} "
            f"bloom={int(variant in ('bloom','both'))} pipe={int(variant == 'pipeline')}\n")


def inventory(records, engine, expected):
    require(records and digest(json.dumps(records,indent=2)+"\n") == expected, "inventory digest")
    if engine in ("disco", "remix"):
        indexes = [r for k,r in records.items() if k.endswith(".remix")]
        require(indexes and all(r["dbits"]==int(engine=="disco") and r["tags"]==1
                                for r in indexes), "author mode")
    return sum(r["bytes"] for r in records.values())


def read_test(c, item):
    row, log, engine = item["row"], item["stdout"], c["engine"]
    require(digest(log) == row["log_sha256"], "timed output")
    require("verified_warm=1000000\n" in log and "Count: 16000000 " in log, "warm-up or histogram")
    require(f'load_ok n=1000000 seed={c["load"]}' in item["load"], "load")
    for output in (item["load"],item["stderr"]):
        require(EXPECTED[engine] in output, "engine banner")
        if engine=="route":
            require(banner(c["variant"]) in output, "trial options")
    cmd = item["command"]
    require(cmd[:4] == ["taskset","-c","0-7", engine+"_read"], "command")
    flags = dict(x[2:].split("=",1) for x in cmd[4:])
    for name, value in dict(benchmarks="readrandom", seed=c["load"], paper_read_seed=c["read"],
                            threads=8, reads=2_000_000, num=1_111_111, key_size=32, value_size=80,
                            use_existing_db=1, histogram=1, reverse_key_bytes=1).items():
        require(flags[name]==str(value), name)
    qps, seconds, count, end = statistic(log,"readrandom")
    p99 = float(re.search(r"Percentiles:[^\n]*? P99: ([\d.]+)",log[end:])[1])
    require((qps,seconds,count,p99) == (row["qps"],row["seconds"],c["ops"],row["p99_us"]), "Get data")
    totals = sorted(tuple(map(int,t)) for t in re.findall(
        r"point_audit tid=(\d+) found=(\d+) reads=(\d+) bytes=(\d+)", log))
    hashes = sorted((int(t),h) for t,h in re.findall(r"request_digest tid=(\d+) hash=(\d+)",log))
    require([t for t,_ in hashes] == [r[0] for r in totals] == list(range(8)), "workers")
    require(all(n == 2_000_000 and b==h*112 for _,h,n,b in totals), "bytes")
    require(sum(r[1] for r in totals)==row["found"] and abs(row["found"]/count-.9)<.002, "domain")
    require(" ".join(h for _,h in hashes)==row["worker_hashes"],"request digest")
    size = inventory(item["inventory"],engine,row["inventory_sha256"])
    require(size == row["immutable_bytes"], "SST volume")
    return dict(qps=qps, p99_us=p99, update_p99_us="", inclusive_qps="", initial_bytes=size,
                final_bytes=size, peak_bytes=row["peak_bytes"], overlap_reads="", updates="",
                found=row["found"]), (totals,hashes)


def mixed_test(c, item):
    engine = c["engine"]
    require(item["cell"]==c, "mismatched arm")
    sizes = {}
    for stage in ("load","run"):
        meta = item["metadata"][stage]
        output = item[stage]
        require(digest(output)==meta["log_sha256"] and meta["status"]==0 and
                int(meta["memory_events"]["oom_kill"])==0, "mixed output")
        require(EXPECTED[engine] in output and f'oracle={item["oracle"]} rows=1000000\n' in output,
                "load verification")
        if engine=="route":
            require(output.count(banner(c["variant"]))==(1 if stage=="load" else 2), "options")
        if engine in ("disco","remix"):
            require("drained=1 mt_bytes=0" in output, "author drain")
        sizes[stage] = inventory(item[stage+"_inventory"],engine,meta["inventory_sha256"])
        require(sizes[stage] == meta["immutable_bytes"], "inventory bytes")
    log = client_output(item["run"].replace(banner(c["variant"]),""),engine)
    require("verified=1000000\n" in log, "final database")
    warm = phase(log,"warm",1_048_576)[-1]
    reads, writes, ns, full, overlap, trace = phase(log,"timed",c["ops"])
    require(abs(writes/c["ops"]-.05)<.002, "update fraction")
    return dict(qps=c["ops"]*1e9/ns, p99_us=latency(log,"read",reads)[0],
                update_p99_us=latency(log,"write",writes)[0],inclusive_qps=c["ops"]*1e9/full,
                initial_bytes=sizes["load"],final_bytes=sizes["run"],
                peak_bytes=item["metadata"]["run"]["peak"],overlap_reads=overlap,updates=writes,
                found=reads), (item["oracle"],warm,trace)


def summarize(data):
    plan = data["protocol"]
    require(plan["cells"] == list(schedule()) and len(data["data"])==40,"schedule")
    for name, expected in plan["drivers"].items():
        require(sha(HERE.parent/name)==expected, "driver")
    require(all(sha(suite.spec(k)) == v for k,v in plan["specs"].items()), "specs")
    require(plan["build"]["build_script"] == sha(HERE/"build.py"),"builder")
    windows, streams, pairs = [], {}, []
    for c, item in zip(plan["cells"], data["data"]):
        k = c["workload"], c["load"], c["read"]
        result, trace = (read_test if k[0]=="hit10" else mixed_test)(c,item)
        require(streams.setdefault(k,trace)==trace,"unpaired stream")
        windows.append({**{name:c[name] for name in ("workload","load","read","variant","position","ops")},
                        **result})
    for workload, arms in CONFIG.items():
        for load, read in SETS:
            match = {r["variant"]:r for r in windows if r["workload"]==workload and r["load"]==load}
            require(set(match)==set(arms), "missing variant")
            clocks = ("qps","inclusive_qps") if workload=="B" else ("qps",)
            for clock in clocks:
                for v in arms[:3]:
                    rate = match[v][clock]
                    pairs.append(dict(workload=workload,load=load,read=read,clock=clock,variant=v,qps=rate,
                                      **{peer:rate/match[peer][clock] for peer in ("control","remix","disco")}))
    return windows,pairs


if __name__=="__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--collect", type=Path)
    p.add_argument("--dest", type=Path)
    args = p.parse_args()
    evidence = collect(args.collect) if args.collect else json.loads(
        gzip.decompress((HERE/"evidence.json.gz").read_bytes()))
    windows,pairs = summarize(evidence)
    if args.dest:
        args.dest.mkdir(parents=True)
        (args.dest/"evidence.json.gz").write_bytes(gzip.compress(json.dumps(evidence).encode(),mtime=0))
    for name,rows in (("windows.csv",windows),("pairs.csv",pairs)):
        if args.dest:
            (args.dest/name).write_text(table(rows))
        else:
            require((HERE/name).read_text()==table(rows),name)
    for k in CONFIG:
        for variant in CONFIG[k][:3]:
            batch = [r for r in pairs if r["workload"]==k and r["clock"]=="qps" and r["variant"]==variant]
            print(k,variant,*(f'{median(r[col] for r in batch):.3f}' for col in ("control","remix","disco")))

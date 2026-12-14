"""Replay the matched comparison from the actual histograms and response audits."""
import argparse
from collections import defaultdict
from functools import lru_cache
import csv
import gzip
import hashlib
import io
import json
from pathlib import Path
import re
import struct
from statistics import median
import sys
from execute import HERE, EX, ENV, OPS, ORDER, MIXED, SETTINGS, peers, dbbench, suite, drivers, schedule, sha, require
from peers.report import phase as reads
sys.path.insert(0,str(EX/"peers/mixed"))
from peers.mixed.report import phase as mixed, latency
from native_large import statistic

TASKS = ("0","10","50","90","C","B","A")
KEYS = ("qps","inclusive_qps","read_p99","update_p99","initial_bytes","final_bytes")


def digest(x):
    return hashlib.sha256(x.encode()).hexdigest()


def table(rows):
    stream = io.StringIO()
    writer = csv.DictWriter(stream,fieldnames=rows[0],lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
    return stream.getvalue()


def read(file):
    return json.loads(file.read_bytes())


def collect_cell(root, c):
    d = root/c["tag"]
    data = {}
    if c["workload"] == "db":
        data.update(inventory=read(d/"inventory.json"), results=read(d/"results.json"))
        for label in ["load", *("miss"+str(m) for m in c["misses"])]:
            r = read(d/(label+"-argv.json"))
            r["command"][3] = Path(r["command"][3]).name
            r["command"] = [arg.replace(str(d/"db"), "{db}") for arg in r["command"]]
            data[label] = dict(**r, stdout=(d/(label+".log")).read_text(),
                               stderr=(d/(label+".stderr")).read_text())
    else:
        data = read(d/"complete.json")
        for phase in ("load","run"):
            data[phase] = (d/(phase+".log")).read_text()
            cmd = read(d/(phase+".args.json"))
            data[phase+"_cmd"] = [Path(a).name if "/" in a else a for a in cmd]
            if c["workload"] != "C":
                data[phase+"_files"] = read(d/(phase+".inventory.json"))
        if c["workload"] == "C":
            data["inventory"] = read(d/"inventory.json")
    if c["engine"] in ("remix", "disco"):
        # The loader checked all forms of Bloom at both inventories. Keep
        # footer bytes for an independent offline check of every final file.
        data["footers"] = {}
        for file in sorted((d/"db").glob("*.btx")):
            with file.open("rb") as f:
                f.seek(-28,2)
                data["footers"][file.name] = f.read().hex()
    return data


def check_build(p, measured):
    require(p["drivers"] == drivers() and p["env"] == ENV and
            p["cells"] == list(schedule(p["smoke"])), "registered schedule or inputs")
    spec = {k:sha(suite.spec(k)) for k in "CBA"}
    require(p["specs"] == spec, "workloads")
    build = p["build"]
    require(build["script"] == p["drivers"]["matched/build.py"], "builder")
    with gzip.open(EX/"ordered/single/validation/results.json.gz","rt") as f:
        v = json.load(f)["variants"]["hash_once/fixed"]
    client = read(EX/"peers/evidence.json")["protocol"]["build"]
    db = read(EX/"dbbench/evidence.json")["protocol"]["build"]
    mix = read(EX/"peers/mixed/evidence.json")["protocol"]["build"]
    require(build["author"] == db["author"], "author source")
    for suffix in ("get","load","mix"):
        require(build["clients"]["route_"+suffix] == build["clients"]["upstream_"+suffix],
                "different client objects")
    if measured:
        require(build["libraries"] == dict(route=v["library"],upstream=client["libraries"]["upstream"]),
                "measured library provenance")
        require(build["clients"]["route_get"] == [client["files"]["common.o"]] and
                build["input_adapter"] == client["files"]["rocks_adapter.cc"], "common C inputs")
        original = {**client["files"], **mix["files"], **db["binaries"]}
        for file, h in build["binaries"].items():
            if not file.startswith(("upstream_", "route_")):
                require(original[file] == h, "different peer executable")
    expected = dict(SETTINGS, ops=OPS)
    if p["smoke"]:
        expected.update(records=100_000, warm=32768)
    require(p["settings"] == expected, "settings")


def inventory(files, engine, h):
    require(digest(json.dumps(files,indent=2)+"\n") == h and files, "inventory hash")
    if engine in ("disco","remix"):
        names = [entry for k,entry in files.items() if k.endswith(".remix")]
        require(names and all((r["dbits"],r["tags"]) == (int(engine=="disco"),1) for r in names),
                "index mode")
        require(any(k.endswith(".btx") for k in files),"data files")
    else:
        require(all(k.endswith(".sst") for k in files), "SST metadata")
    return sum(f["bytes"] for f in files.values())


def strip_banner(text, c, opens=1):
    engine, policy = c["engine"], c["policy"]
    banner = peers.EXPECTED[engine]
    if engine in ("route","upstream"):
        block = 4096 if policy == "original" else 1024
        banner += f" wb_mib={c.get('mib',4)} wal=1 sync=0\n"
        banner += f"setting={policy} block={block} interval=4 manual={int(policy=='buffered')} hash={int(block==1024)}"
        if "style" in c:
            banner += f"\nmem={c['style']} buckets={8192*c['mib']} size={c['mib']}"
    require(text.count(banner+"\n") == opens, "configuration on open/reopen")
    return text.replace(banner+"\n","")


def row(c,task,initial,final,peak,qps,inc,rp,wp,reads,writes,overlap,slow_r,slow_w):
    require(qps >= inc > 0 and rp > 0 and peak > 0 and reads+writes == c["ops"], "rates or counts")
    return dict(task=task,load=c["load"],read=c["read"],arm=c["arm"],position=c["position"],
                ops=c["ops"],qps=qps,inclusive_qps=inc,read_p99=rp,update_p99=wp,
                reads=reads,updates=writes,overlaps=overlap,read_overflow=slow_r,
                update_overflow=slow_w,initial_bytes=initial,final_bytes=final,peak_bytes=peak)


@lru_cache(maxsize=128)
def short_hits(seed, ops, n, domain):
    """Replay std::mt19937_64 for short pilots, independently of the C++ oracle.

    db_bench consumes two draws per operation. Only the second draw
    selects the key, so the first need not be tempered.
    """
    expected = []
    mask = (1 << 64) - 1
    require(ops % 8 == 0, "worker partition")
    for tid in range(8):
        state = [seed + tid]
        for i in range(1, 312):
            x = state[-1]
            state.append((6364136223846793005 * (x ^ (x >> 62)) + i) & mask)
        hits = 0
        for j in range(2 * (ops // 8)):
            i = j % 312
            x = (state[i] & 0xffffffff80000000) | (state[(i + 1) % 312] & 0x7fffffff)
            y = state[(i + 156) % 312] ^ (x >> 1) ^ (0xb5026f5aa96619e9 if x & 1 else 0)
            state[i] = y
            if j & 1:
                y ^= (y >> 29) & 0x5555555555555555
                y ^= (y << 17) & 0x71d67fffeda60000
                y ^= (y << 37) & 0xfff7eee000000000
                y ^= y >> 43
                hits += (y % domain) < n
        expected.append(hits)
    return expected


def db_windows(c, d, n):
    engine, ops = c["engine"], c["ops"]
    require(d["load"]["command"] == ["taskset","-c","0-15",engine+"_load","load","{db}",str(n),str(c["load"])],
            "loader command")
    require(f'load_ok n={n} seed={c["load"]}' in d["load"]["stdout"], "verified load")
    for step in ("load",*("miss"+str(k) for k in c["misses"])):
        require(d[step]["environment"] == ENV | {"PEER_RECORDS":str(n)}, "reader environment")
        strip_banner(d[step]["stderr"],c)
    require(len(d["results"]) == 4, "domains")
    for i, r in enumerate(d["results"]):
        frac = c["misses"][i]
        step = d["miss"+str(frac)]
        domain = round(n*100/(100-frac))
        require(step["command"][:4] == ["taskset","-c","0-7",engine+"_read"], "read binding")
        flags = dict(arg[2:].split("=",1) for arg in step["command"][4:])
        for k,v in dict(db="{db}",seed=c["load"],paper_read_seed=c["read"],benchmarks="readrandom",
                        num=domain,key_size=32,value_size=80,threads=8,reads=ops//8,histogram=1,
                        reverse_key_bytes=1,use_existing_db=1,cache_size=0).items():
            require(flags[k] == str(v), "read option "+k)
        text = step["stdout"]
        require(f"verified_warm={n}\n" in text and f"Count: {ops} " in text,"warm-up or histogram")
        qps, secs, count, end = statistic(text,"readrandom")
        p99 = float(re.search(r"Percentiles:[^\n]*? P99: ([\d.]+)",text[end:])[1])
        audit = sorted(tuple(map(int,t)) for t in re.findall(
            r"point_audit tid=(\d+) found=(\d+) reads=(\d+) bytes=(\d+)",text))
        hashes = sorted((int(t),h) for t,h in re.findall(r"request_digest tid=(\d+) hash=(\d+)",text))
        require([j for j,_ in hashes] == [t for t,*_ in audit] == list(range(8)), "workers")
        require(all(l == ops//8 and b==h*112 for _,h,l,b in audit), "bytes or count")
        hits = sum(a[1] for a in audit)
        require(count == ops, "operation count")
        if ops <= 1 << 20:
            require([h for _,h,_,_ in audit] == short_hits(c["read"],ops,n,domain),
                    "per-worker oracle")
        else:
            require(abs(hits/count-(100-frac)/100) < (.01 if n<1e6 else .001), "hit ratio")
        size = inventory(d["inventory"],engine,r["inventory_sha256"])
        require(r == dict(engine=engine,load=c["load"],read=c["read"],engine_order=c["position"],window=i+1,
                miss=frac,domain=domain,ops=ops,found=hits,qps=qps,seconds=secs,p99_us=p99,
                immutable_bytes=size,peak_bytes=r["peak_bytes"],inventory_sha256=r["inventory_sha256"],
                log_sha256=digest(text),worker_hashes=" ".join(h for _,h in hashes)), "read row")
        yield row(c,str(frac),size,size,r["peak_bytes"],qps,qps,p99,"",ops,0,"","",""),(audit,hashes)


def ycsb_window(c,d,n,warm):
    engine, task = c["engine"], c["workload"]
    require(c == d["cell"], "binding")
    sizes, parsed = {}, {}
    for k in ("load","run"):
        meta, log = d["metadata"][k], d[k]
        require(meta["status"] == 0 and int(meta["memory_events"]["oom_kill"]) == 0
                and digest(log) == meta["log_sha256"], "process")
        mode = k == "run" and task != "C"
        cmd = [engine+"_mix"] if mode else [engine+"_get",k]
        cmd += ["db", "workload"+(task.lower() if mode else "c")+".spec",
                *map(str,(n,c["load"],c["read"],warm,c["ops"]))]
        require(d[k+"_cmd"] == cmd, "command")
        require(f'oracle={d["oracle"]} rows={n}\n' in log, "load digest")
        if engine in ("disco","remix") and (k=="load" or mode):
            require("drained=1 mt_bytes=0" in log, "drain")
        parsed[k] = strip_banner(log,c,2 if mode else 1)
        sizes[k] = (inventory(d["inventory"],engine,d["stable_inventory_sha256"]) if task=="C" else
                    inventory(d[k+"_files"],engine,meta["inventory_sha256"]))
        if task != "C":
            require(sizes[k] == meta["immutable_bytes"], "volume")
    text = parsed["run"]
    require(f"verified={n}\n" in text, "final values")
    if task == "C":
        w = reads(text,"warm",warm)[-1]
        ns, rp, trace = reads(text,"timed",c["ops"])
        nr,nu,drain = c["ops"],0,ns
        wp=rt=ut=overlap=""
    else:
        w = mixed(text,"warm",warm)[-1]
        nr,nu,ns,drain,overlap,trace = mixed(text,"timed",c["ops"])
        require(abs(nu/c["ops"]-(.05 if task=="B" else .5)) < (.012 if n<1e6 else .002), "mix")
        rp,rt = latency(text,"read",nr)
        wp,ut = latency(text,"write",nu)
        require(max(rp,wp)<2000,"censored percentile")
    result = row(c,task,sizes["load"],sizes["run"],d["metadata"]["run"]["peak"],
                 c["ops"]*1e9/ns,c["ops"]*1e9/drain,rp,wp,nr,nu,overlap,rt,ut)
    yield result,(d["oracle"],w,trace)


def aggregate(data, measured=True, partial=False):
    p=data["plan"]
    check_build(p,measured)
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
            require(set(group)==set(MIXED if task in ("A","B") else ORDER), "paired group")
        for left in group:
            for right in group:
                if right == left:
                    continue
                entry=dict(task=task,load=load,read=seed,numerator=left,denominator=right)
                for name in KEYS:
                    entry[name]=group[left][name]/group[right][name] if group[right][name] else ""
                ratios.append(entry)
    return rows, ratios


def describe(rows,ratios):
    def sample(r,k):
        return [x for x in rows if (x["task"],x["arm"])==(r,k)]
    order=["upstream","upstream_small","remix","disco","route","route_small",
           "upstream_buffered","route_buffered"]
    print("task", " ".join(order))
    for t in TASKS:
        if not any(r["task"]==t for r in rows):
            continue
        for metric, unit in (("qps",1e6),("inclusive_qps",1e6),("read_p99",1),("update_p99",1)):
            if t not in ("B","A") and metric in ("update_p99","inclusive_qps"):
                continue
            print(t, metric, " ".join(f"{median(r[metric] for r in sample(t,k))/unit:.3f}"
                  if sample(t,k) else "-" for k in order))
    print(len(rows),"verified windows")


def collect(directory, partial=False):
    directory=directory.resolve()
    p=read(directory/"plan.json")
    del p["bin"]
    data={}
    for c in p["cells"]:
        path = directory/c["tag"]/("results.json" if c["workload"]=="db" else "complete.json")
        if not partial or path.is_file():
            data[c["tag"]]=collect_cell(directory,c)
    return dict(plan=p,records=data)


if __name__ == "__main__":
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

"""Check archived mixed phases, derive matched ratios and preserve each stream."""
import argparse
from collections import defaultdict
import gzip
import importlib.util
import json
from pathlib import Path
import re
from statistics import median
import sys

HERE = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location("mixed_study", HERE/"run.py")
runner = importlib.util.module_from_spec(spec)
spec.loader.exec_module(runner)
from run_b import CFG, EX, suite, require, sha
from report_b import collect_suite, table, digest, inventory, phase, latency, client_output, EXPECTED

FIELDS = ("qps", "inclusive_qps", "read_p99", "update_p99", "initial_bytes", "final_bytes",
          "peak_bytes", "flush_count", "flush_cpu_us", "flush_sum_us")


def details(item, settings):
    if not settings:
        return dict(flush_count="", flush_cpu_us="", flush_sum_us="")
    e = item["engine_details"]
    require(len(e["options"]) == 2, "options files")
    for opt in e["options"]:
        v = opt["values"]
        for key, value in dict(allow_concurrent_memtable_write=False, enable_pipelined_write=False,
                manual_wal_flush=bool(settings["manual"]), unordered_write=False,
                write_buffer_size=settings["buffer_mib"] << 20, write_thread_max_yield_usec=100,
                enable_write_thread_adaptive_yield=True,
                memtable_whole_key_filtering=bool(settings["filter"])).items():
            require(v[key] == str(value).lower(), key)
        require(float(v["memtable_prefix_bloom_size_ratio"]) == (.02 if settings["filter"] else 0.)
                and v["prefix_extractor"] == "rocksdb.Noop", "filter")
        require(all(k in v["memtable_factory"] for k in ("id=HashLinkListRepFactory;",
                "threshold=32;", f'bucket_count={settings["buckets"]};')), "hash geometry")
    logs = e["logs"]
    require(len(logs) == 3 and logs[0]["events"] and not logs[2]["events"], "log rotation")
    jobs, done = {}, []
    for line in logs[1]["events"]:
        if "Flush lasted " in line:
            expr = r"\[index\] \[JOB (\d+)\] Flush lasted (\d+) microseconds, and (\d+) cpu microseconds"
            j, elapsed, cpu = map(int, re.search(expr, line).groups())
            require(j not in jobs and min(elapsed, cpu) > 0, "job timing")
            jobs[j] = elapsed, cpu
        else:
            record = json.loads(line.split("EVENT_LOG_v1 ")[1])
            require(record["event"] == "flush_finished", "event")
            done.append(record["job"])
    require(jobs and sorted(done) == sorted(jobs), "match logged flushes")
    return dict(flush_count=len(done), flush_cpu_us=sum(v[1] for v in jobs.values()),
                flush_sum_us=sum(v[0] for v in jobs.values()))


def window(c, item):
    engine, settings = c["engine"], c["settings"]
    require(item["cell"] == c, "window schedule")
    sizes = {}
    for name in ("load","run"):
        output, meta = item[name], item["metadata"][name]
        require(meta["status"] == 0 and digest(output) == meta["log_sha256"]
                and int(meta["memory_events"]["oom_kill"]) == 0, "exit and digest")
        require(f'oracle={item["oracle"]} rows=1000000\n' in output, "load identity")
        if engine == "route":
            banner = EXPECTED[engine]+(
                " wb_mib={buffer_mib} wal=1 sync=0\nhash buckets={buckets} manual={manual} "
                "block={block} restart={restart} filter={filter}\n").format(**settings)
            require(output.startswith(banner) and output.count(banner) == (1 if name == "load" else 2),
                    "settings on load, run and reopen")
        else:
            require(EXPECTED[engine] in output and "drained=1 mt_bytes=0" in output, "peer drain")
        sizes[name] = inventory(item[name+"_inventory"], engine, meta["inventory_sha256"])
        require(sizes[name] == meta["immutable_bytes"], "file inventory")
    log = item["run"].replace(banner,"") if engine == "route" else client_output(item["run"], engine)
    require("verified=1000000\n" in log, "final state")
    warm = phase(log, "warm", CFG["warm"])[-1]
    nr, nu, ns, total, overlap, workers = phase(log, "timed", c["ops"])
    require(abs(nu/c["ops"]-.05) < .002, "update proportion")
    r99, rt = latency(log, "read", nr)
    u99, ut = latency(log, "write", nu)
    require(max(r99, u99) < 2000, "censored P99")
    result = dict(**{k:c[k] for k in ("load","read","arm","position","ops")},
                  ns=ns, drained_ns=total, qps=c["ops"]*1e9/ns, inclusive_qps=c["ops"]*1e9/total,
                  reads=nr, updates=nu, overlap=overlap, read_p99=r99, update_p99=u99,
                  slow_reads=rt, slow_updates=ut, initial_bytes=sizes["load"], final_bytes=sizes["run"],
                  peak_bytes=item["metadata"]["run"]["peak"], **details(item, settings))
    return result, (item["oracle"], warm, workers)


def analyze(study, data):
    plan = data["protocol"]
    design = json.loads((HERE/(study+".json")).read_text())
    cells = list(runner.schedule(design))
    require(plan["design"] == design and cells == plan["cells"] and len(data["data"]) == len(cells),
            "registered schedule")
    require(plan["drivers"] == runner.drivers() and plan["settings"] == dict(CFG, ops=design["ops"])
            and plan["specs"] == {k:sha(suite.spec(k)) for k in "CB"}, "driver inputs")
    parent = json.loads(gzip.decompress((EX/"ordered/single/evidence.json.gz").read_bytes()))
    base = parent["protocol"]["binaries"]
    sources = base["arms"]["hash_once"]
    require(set(plan["binaries"]) == {c["binary"] for c in cells}, "libraries")
    for name, build in plan["binaries"].items():
        require(build["name"] == name and build["parent"] == sources["library"]
                and build["adapter"] == sha(HERE/"adapter.cc"), "adapter")
        require((name == "reference") == (build["library"] == sources["library"]), "engine")
        if name != "reference":
            lookup = json.loads((HERE/"lookup/raw.json").read_text())["build"]
            require(name in ("rebuilt", "packed") and build["library"] == lookup[name]["library"],
                    "same compiled library as the lookup microbenchmark")
        for k in ("loader","client","compiler"):
            require(build[k] == base["parent"][k], k)
        require(set(build["files"]) == set(sources["files"]), "binary list")
        for k, h in sources["files"].items():
            if not k.startswith("route_"):
                require(build["files"][k] == h, "peer binary")
    rows, pairs, streams, grouped = [], [], {}, defaultdict(dict)
    for c, item in zip(cells, data["data"]):
        r, trace = window(c, item)
        key = c["load"], c["read"]
        require(streams.setdefault(key, trace) == trace, "per-worker read/update sequence or load")
        rows.append(r)
        grouped[key][r["arm"]] = r
    n = len(design["seeds"])
    require(len(streams) == len({r[0] for r in streams.values()}) == n, "load identity")
    require(len({worker[3] for _,_,timed in streams.values() for worker in timed}) == 8*n,
            "repeated timed request stream")
    for (load, read), group in grouped.items():
        for a, others in design["contrasts"].items():
            for b in others:
                pair = dict(load=load, read=read, numerator=a, denominator=b)
                for k in FIELDS:
                    pair[k] = group[a][k]/group[b][k] if group[b][k] != "" else ""
                pairs.append(pair)
    return rows, pairs


def describe(rows, pairs):
    for arm in dict.fromkeys(r["arm"] for r in rows):
        g = [r for r in rows if r["arm"] == arm]
        print(arm, *[f"{k}={median(r[k] for r in g)/unit:.3f}" for k, unit in
              (("qps",1e6),("inclusive_qps",1e6),("read_p99",1),("update_p99",1),
               ("flush_count",1),("flush_cpu_us",1e6)) if g[0][k] != ""])
    for a,b in dict.fromkeys((r["numerator"],r["denominator"]) for r in pairs):
        for key in ("qps","inclusive_qps"):
            v = [r[key] for r in pairs if (r["numerator"], r["denominator"]) == (a,b)]
            print(a+"/"+b, key, f"{median(v):.4f} [{min(v):.4f}, {max(v):.4f}]", sum(x>1 for x in v))


def report(study, raw, dest):
    file = dest/(study+".json.gz")
    data = collect_suite(raw) if raw else json.loads(gzip.decompress(file.read_bytes()))
    rows, pairs = analyze(study, data)
    if raw:
        dest.mkdir(parents=True, exist_ok=True)
        file.write_bytes(gzip.compress(json.dumps(data).encode(), mtime=0))
    for label, records in (("windows",rows),("pairs",pairs)):
        csv = dest/(study+"_"+label+".csv")
        if raw:
            csv.write_text(table(records))
        else:
            require(csv.read_text() == table(records), csv)
    describe(rows, pairs)
    return rows


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--collect", type=Path)
    p.add_argument("--dest", type=Path, default=HERE)
    p.add_argument("--study")
    a = p.parse_args()
    require(not a.collect or a.study, "specify study for collection")
    seen = set()
    for study in ([a.study] if a.study else sorted(f.stem for f in HERE.glob("*.json"))):
        rows = report(study, a.collect, a.dest)
        seeds = {(r["load"],r["read"]) for r in rows}
        require(not seeds & seen, "study overlap")
        seen.update(seeds)

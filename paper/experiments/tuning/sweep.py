"""Register and execute the matched, staged db_bench and YCSB-C tuning campaign."""
import argparse
from collections import defaultdict
import json
from pathlib import Path
import random
import subprocess
import sys

from worker import read_json, save, sha, write_csv

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]
PROFILES = [(1_000_000,80,256), (2_000_000,80,256), (2_000_000,80,512),
            (4_000_000,80,512), (4_000_000,80,1024), (8_000_000,80,1536),
            (1_000_000,256,512), (4_000_000,256,2048)]
THREADS = [1,4,8,16]
SEEDS = {"screen": [(20111,30103)], "tune": [(20231,30241),(20287,30307)],
         "confirm": [(21101,31103),(21169,31171),(21247,31249),(21317,31321),(21383,31391)]}
OPS = {"screen": [4_000_000], "tune": [8_000_000], "confirm": [4_000_000,16_000_000]}
WORKLOADS = ["hit","miss90","C"]
REFERENCE = (1_000_000,80,256,8)


def register(out, engines, client, native_binaries=None, oracle=None):
    out.mkdir(parents=True, exist_ok=False)
    specs = read_json(HERE.parent/"point/fixtures.json")["native"]
    capture = read_json(client/"manifest.json")
    binaries = {}
    flags = {}
    for engine in ["route", "upstream"]:
        fixture, = [f for f in specs if f["tag"] == engine+"-7193"]
        command = fixture["steps"][0]["args"]
        assert fixture["steps"][0]["name"] == "load"
        flags[engine] = {k:v for k,v in (s[2:].split("=",1) for s in command)
                         if k not in {"db","num","writes","seed","threads","benchmarks"}}
        native = engines / ("route-restart-candidate/db_bench_audit" if engine=="route"
                            else "route-size-nov30/tools/upstream/db_bench_audit")
        if native_binaries:
            native = native_binaries / (engine+"_db_bench")
        for driver,path,expect in [("native",native,fixture["measured_sha256"]),
                                   ("ycsb",client/engine,capture["engines"][engine]["sha256"])]:
            actual=sha(path)
            if driver=="native" and native_binaries:
                binaries[driver+"-"+engine] = {"binary":str(path), "sha256":actual, "measured_sha256":expect}
            else:
                assert actual==expect
                binaries[driver+"-"+engine] = {"binary":str(path), "sha256":expect}
    oracle = oracle or engines/"route-tune-miss/hit_oracle"
    assert sha(HERE/"hit_oracle.cc") == "0047dec8de197e8ecd9db7eba604df3f117217d059545671709fc1f4544efb7e"
    save(out/"protocol.json", {"profiles_n_valueB_memoryMiB": PROFILES, "threads": THREADS,
        "seeds": SEEDS, "operations_per_window": OPS, "key_bytes":32, "workloads": WORKLOADS,
        "reference":REFERENCE, "binaries":binaries, "base_flags":flags,
        "oracle":str(oracle),"oracle_sha256":sha(oracle),"ycsb_build":capture,
        "coarse": "One fresh load per engine, driver, and profile. Route restart 4, no block cache. RocksDB restart 16 for native, 4 for C, read caches 0 and 64 MiB for both. Retain the fastest RocksDB per workload and cell.",
        "shortlist": "Unique coarse winners for balanced, hit, C and miss90 plus the prior reference. If fewer than three distinct configurations, fill from the balanced ranking.",
        "tune": "Two new independent load/read seeds. Route restart 4, no library block cache. Both upstream restart intervals 4/16, at read caches 0/64/min(512,budget/2) MiB. Select each upstream reader by median absolute QPS across the two loads.",
        "select": "Rank hits, C and miss90 by median within-seed throughput ratio against the selected stock reader. Balanced score is the smaller of hit and C ratios. Break ties by faster Route rate on hits, then lower budget, fewer threads and lower population.",
        "confirm": "Freeze the common winner, three per-workload winners, and reference. All three workloads at common winner and reference, individual workload at its separate winner. Five new load/read seeds, alternating engine order. Primary confirmation uses 16M operations. Compare a nested-prefix 4M window on the same files. A file is one replication unit, not two. Report every pair and all observed ranges.",
        "conditioning": "Fresh 0-swap cgroup from single-writer load, includes client/engine/page cache. Load with zero block cache. Native scans all records in each reopened process before timing. YCSB uses distribution-matched warm reads max(1048576,min(n,4194304)); checks all row bytes via complete database digest after timing.",
        "capsule": "The RouteLSM reader has no DATA block cache. Both engines use mmap. Native and YCSB share physical core range 0..t-1 during reads, physical cores 0..15 for loads.",
        "failure": "Preserve all failed loads/windows and successful peer. Only configurations with all assigned ranking/confirmation pairs qualify for the corresponding estimate."})


def cases(out, stage):
    if stage=="screen":
        return {(*p,t):WORKLOADS for p in PROFILES for t in THREADS}
    selection = read_json(out/("shortlist.json" if stage=="tune" else "selection.json"))
    return {tuple(item["config"]):item["workloads"] for item in selection["cases"]}


def read_options(out, stage, config, task, eng):
    if eng=="route":
        return [(4,0)]
    if stage=="screen":
        restart = 4 if task=="C" else 16
        return [(restart,0),(restart,64)]
    if stage=="tune":
        return [(r,c) for r in (4,16) for c in (0,64,min(512,config[2]//2))]
    selected = read_json(out/"selection.json")["options"]
    matched, = [r for r in selected if tuple(r["config"])==config and r["workload"]==task]
    return [(matched["restart"], matched["cache_mib"])]


def fixtures(out, stage):
    protocol = read_json(out/"protocol.json")
    experiments = cases(out,stage)
    profiles = list(dict.fromkeys(k[:3] for k in experiments))
    for seed_index, (load,seed) in enumerate(SEEDS[stage]):
        # Keep the two systems adjacent within each profile and driver.
        ordered = profiles[seed_index%len(profiles):] + profiles[:seed_index%len(profiles)]
        for profile in ordered:
            pid = PROFILES.index(profile)
            n,v,mem = profile
            for di,driver in enumerate(("native","ycsb") if (pid+seed_index)%2==0 else ("ycsb","native")):
                engines = ["route","upstream"] if (pid+di+seed_index)%2==0 else ["upstream","route"]
                for eng in engines:
                    grouped = defaultdict(list)
                    for config,tasks in experiments.items():
                        if config[:3] != profile:
                            continue
                        t = config[3]
                        for task in tasks:
                            if ("ycsb" if task=="C" else "native")!=driver:
                                continue
                            for r,c in read_options(out,stage,config,task,eng):
                                for ops in OPS[stage]:
                                    label = f"{task}-t{t}-c{c}-o{ops}"
                                    grouped[r].append(dict(label=label,workload=task,threads=t,cache_mib=c,operations=ops))
                    for restart,tests in grouped.items():
                        tag = f"p{pid}-{driver}-{eng}-r{restart}-s{load}"
                        random.Random(stage+tag).shuffle(tests)
                        yield tag, dict(stage=stage, engine=eng,driver=driver,load=load,read=seed,
                                        records=n,value_bytes=v,budget_mib=mem,restart=restart,tests=tests,
                                        oracle=protocol["oracle"],base_flags=protocol["base_flags"][eng],
                                        **protocol["binaries"][driver+"-"+eng])


def run(out,stage):
    proto = read_json(out/"protocol.json")
    assert proto["seeds"] == json.loads(json.dumps(SEEDS)) and proto["operations_per_window"] == OPS
    assert sha(Path(proto["oracle"]))==proto["oracle_sha256"]
    schedule = list(fixtures(out,stage))
    run_schedule(out,stage,schedule)


def run_schedule(out,stage,schedule):
    base = out/stage
    base.mkdir(exist_ok=True)
    plans = [{"tag":t,**s} for t,s in schedule]
    if (base/"plans.json").exists():
        assert read_json(base/"plans.json")==plans
    else:
        save(base/"plans.json",plans)
    rows, failures = [], []
    for index,(tag,spec) in enumerate(schedule,1):
        folder = base/tag
        folder.mkdir(exist_ok=True)
        plan = folder/"plan.json"
        if (folder/"completed.json").exists():
            assert read_json(plan)==spec
        elif not (folder/"failure.json").exists():
            if plan.exists():
                raise RuntimeError(f"Inspect interrupted fixture before retry: {folder}")
            save(plan,spec)
            unit=f"route-search-{stage}-{tag}"
            cmd=["systemd-run","--user","--scope","--quiet","--unit",unit,"-p",
                 f"MemoryMax={spec['budget_mib']}M","-p","MemorySwapMax=0","taskset","-c","0-15",
                 sys.executable, str(HERE/"worker.py"),str(plan)]
            print(f"{stage} {index}/{len(schedule)} {tag}",flush=True)
            with (folder/"scope.log").open("x") as log:
                ret=subprocess.run(cmd,stdout=log,stderr=subprocess.STDOUT)
            if ret.returncode:
                status = subprocess.run(["systemctl","--user","show",unit+".scope",
                    "--property=Result,MemoryMax,MemorySwapMax,InvocationID"],text=True,capture_output=True).stdout
                err = read_json(folder/"error.json") if (folder/"error.json").exists() else {}
                if "Result=oom-kill" not in status and not err.get("events",{}).get("oom_kill"):
                    raise RuntimeError(f"See {folder}/scope.log (exit {ret.returncode})")
                save(folder/"failure.json",dict(tag=tag,stage=stage,status=status,error=err,
                                               tests=spec["tests"]))
        if (folder/"failure.json").exists():
            failures.append(read_json(folder/"failure.json"))
        else:
            observed=read_json(folder/"windows.json")
            assert len(observed)==len(spec["tests"])
            rows.extend(observed)
        save(base/"progress.json",dict(completed=index,total=len(schedule),windows=len(rows),failures=len(failures)))
    save(base/"failures.json",failures)
    save(base/"all.json",rows)
    write_csv(base/"windows.csv",[{k:v for k,v in r.items() if k!="audit"} for r in rows])


if __name__ == "__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("mode",choices=["register","screen","tune","confirm"])
    p.add_argument("--out",type=Path,required=True)
    p.add_argument("--engines",type=Path,default=ROOT/"build")
    p.add_argument("--client",type=Path,default=ROOT/"build/route-config-dec12/client")
    p.add_argument("--native-binaries",type=Path,help="Source-built route_db_bench and upstream_db_bench")
    p.add_argument("--oracle",type=Path,help="Executable built from the included hit_oracle.cc")
    a=p.parse_args()
    if a.mode=="register":
        register(a.out.resolve(),a.engines.resolve(),a.client.resolve(),
                 a.native_binaries.resolve() if a.native_binaries else None,
                 a.oracle.resolve() if a.oracle else None)
    else:
        run(a.out.resolve(),a.mode)

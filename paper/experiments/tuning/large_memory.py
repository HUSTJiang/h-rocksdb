"""One-factor memory comparison for the prior ten-million-record native workload."""
import argparse
from datetime import datetime, timezone
from pathlib import Path
from statistics import median

from analyze import per_engine_pairs, summarize
from sweep import run_schedule
from worker import read_json, save, sha, write_csv


SEEDS=[(22111,32117),(22229,32233),(22307,32309)]
STAGE="large_memory"
LIMITS=[1024,4096]


def register_counters(out):
    path = out / 'large-memory-observation.json'
    if path.exists() or (out / STAGE).exists():
        raise ValueError('Register the secondary kernel counters once, before any large-memory runs.')
    save(path, dict(registered_utc=datetime.now(timezone.utc).isoformat(),
         primary_protocol_sha256=sha(out/'large-memory-protocol.json'),
         scope='One native child including reopen, full pre-scan, all timed Gets and close. Sample getrusage(RUSAGE_CHILDREN) in the parent before and after that child. Excludes database load.',
         fields=['ru_inblock','ru_majflt'], reporting='Observed counts per child and medians across seed pairs; secondary to the timed throughput and latency.'))


def register(out):
    path=out/"large-memory-protocol.json"
    if path.exists():
        raise ValueError("The memory control is already registered")
    proto=read_json(out/"protocol.json")
    schedule=[]
    for i,(load,read) in enumerate(SEEDS):
        for j,cap in enumerate(LIMITS if i%2==0 else list(reversed(LIMITS))):
            order=("route","upstream") if (i+j)%2==0 else ("upstream","route")
            for eng in order:
                tag=f"m{cap}-{eng}-s{load}"
                spec=dict(stage=STAGE,engine=eng,driver="native",records=10_000_000,value_bytes=256,
                          budget_mib=cap,load=load,read=read,restart=4 if eng=="route" else 16,
                          tests=[dict(label="hit-t8-c0-o3200000",workload="hit",threads=8,
                                      operations=3_200_000,cache_mib=0)],
                          oracle=proto["oracle"],base_flags=proto["base_flags"][eng],**proto["binaries"]["native-"+eng])
                schedule.append({"tag":tag,"spec":spec})
    save(path,dict(locked_utc=datetime.now(timezone.utc).isoformat(),seeds=SEEDS,limits_mib=LIMITS,
        comparison="A separate control at fixed 10M K32/V256, eight readers, zero data-block cache for both engines, 3.2M uniform successful Gets. Change only total memory at each engine and seed. The three paired builds run at both budgets. These outcomes never enter the configuration ranking.",
        schedule=schedule))
    register_counters(out)


def run(out):
    fixed=read_json(out/"large-memory-protocol.json")
    schedule=[(r["tag"],r["spec"]) for r in fixed["schedule"]]
    assert len(schedule)==12
    run_schedule(out,STAGE,schedule)
    folder=out/STAGE
    windows=read_json(folder/"all.json")
    pairs=[]
    for load,read in SEEDS:
        for cap in LIMITS:
            arms={r["engine"]:r for r in windows if (r["load"],r["read"],r["budget_mib"])==(load,read,cap)}
            if set(arms)=={"upstream","route"}:
                pairs.append(per_engine_pairs(arms["upstream"],arms["route"]))
    write_csv(folder/"pairs.csv",pairs)
    groups=[summarize([p for p in pairs if p["budget_mib"]==cap]) for cap in LIMITS
            if any(p["budget_mib"]==cap for p in pairs)]
    for group in groups:
        matching = [p for p in pairs if p['budget_mib'] == group['budget_mib']]
        for system in ('route', 'upstream'):
            for field in ('warm_read_input_blocks', 'warm_read_major_faults'):
                name = system + '_' + field
                group[name] = median(p[name] for p in matching)
    write_csv(folder/"summary.csv",groups)
    save(folder/"analysis.json",dict(windows=len(windows),pairs=len(pairs),groups=groups,
         protocol_sha256=sha(out/"large-memory-protocol.json")))


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("mode",choices=["register","run"])
    p.add_argument("--out",type=Path,required=True)
    a=p.parse_args()
    (register if a.mode=="register" else run)(a.out.resolve())

"""Match request audits and lock configurations before independent confirmation."""
import argparse
from collections import defaultdict
from datetime import datetime, timezone
import json
from pathlib import Path
from statistics import median

from sweep import OPS, REFERENCE, SEEDS, WORKLOADS, cases, read_options
from worker import read_json, save, sha, write_csv


def coords(row):
    return (row["records"], row["value_bytes"], row["budget_mib"], row["threads"])


def per_engine_pairs(upstream, route):
    assert route["engine"]=="route" and upstream["engine"]=="upstream"
    for key in ["load","read","workload","operations","found","audit"]:
        assert upstream[key]==route[key], (key, coords(route), route["load"], upstream["restart"], upstream["cache_mib"])
    if route["workload"]=="C":
        assert route["fixture"]==upstream["fixture"] and route["trace"]==upstream["trace"]
    assert coords(upstream)==coords(route)
    combined={k:route[k] for k in ["stage","records","value_bytes","budget_mib","threads","workload",
                                     "load","read","operations","found"]}
    keys=["qps","seconds","p99_us","sst_bytes","files","peak_bytes","end_file_bytes","end_anon_bytes",
          "restart","cache_mib","load_seconds"]
    for prefix,window in (("route",route),("upstream",upstream)):
        combined.update({prefix+"_"+k:window[k] for k in keys})
        if window["workload"]=="C":
            combined[prefix+"_timed_storage_bytes"]=window["process_read_bytes"]
            combined[prefix+"_p99_censored"]=window["p99_censored"]
        if 'warm_read_input_blocks' in window:
            for field in ('warm_read_input_blocks', 'warm_read_major_faults'):
                combined[prefix+'_'+field] = window[field]
    combined["ratio"]=route["qps"]/upstream["qps"]
    return combined


def median_field(rows, key):
    return median(r[key] for r in rows)


def summarize(rows):
    current=rows[0]
    stats={k:current[k] for k in ["stage","records","value_bytes","budget_mib","threads","workload","operations",
                "route_restart","upstream_restart","upstream_cache_mib"]}
    ratio=[r["ratio"] for r in rows]
    stats.update(pairs=len(ratio),median_ratio=median(ratio),minimum=min(ratio),maximum=max(ratio),
                 wins=sum(v>1 for v in ratio))
    for k in ["qps","p99_us","sst_bytes","peak_bytes","files"]:
        for engine in ("route","upstream"):
            stats[engine+"_"+k]=median_field(rows,engine+"_"+k)
    return stats


def analyze(out,stage):
    path=out/stage
    rows=read_json(path/"all.json")
    configs=cases(out,stage)
    windows={}
    for r in rows:
        i=(coords(r),r["workload"],r["load"],r["engine"],r["restart"],r["cache_mib"],r["operations"])
        assert i not in windows
        windows[i]=r
    sizes=OPS[stage]
    all_pairs,all_options,cells=[],[],[]
    absent=[]
    selected={}
    for config,tasks in configs.items():
        for workload in tasks:
            options=read_options(out,stage,config,workload,"upstream")
            summaries={}
            for ops in sizes:
                results={}
                summaries[ops]=results
                for restart,cache in options:
                    pairs=[]
                    for load,seed in SEEDS[stage]:
                        a=windows.get((config,workload,load,"route",4,0,ops))
                        b=windows.get((config,workload,load,"upstream",restart,cache,ops))
                        if a and b:
                            assert a["read"]==b["read"]==seed
                            pairs.append(per_engine_pairs(b,a))
                    all_pairs.extend(pairs)
                    if len(pairs)!=len(SEEDS[stage]):
                        absent.append(dict(config=list(config),workload=workload,restart=restart,cache_mib=cache,
                                           operations=ops,available=len(pairs)))
                        continue
                    val=summarize(pairs)
                    all_options.append(val)
                    results[(restart,cache)]=val
            # A resource failure cannot confer a better rank by silently dropping a competitor.
            if any(len(summaries[ops])!=len(options) for ops in sizes):
                continue
            choices=summaries[sizes[-1]]
            reader=max(choices,key=lambda rc:(choices[rc]["upstream_qps"],-rc[1],-rc[0]))
            selected[(config,workload)]=reader
            for ops in sizes:
                cells.append(summaries[ops][reader])
    write_csv(path/"all_pairs.csv",all_pairs)
    write_csv(path/"all_options.csv",all_options)
    write_csv(path/"selected_cells.csv",cells)
    chosen=[r for r in all_pairs if (r["upstream_restart"],r["upstream_cache_mib"])==
            selected.get((coords(r),r["workload"]))]
    write_csv(path/"selected_pairs.csv",chosen)
    save(path/"unavailable.json",absent)
    full={cfg:{r["workload"]:r for r in cells if coords(r)==cfg and r["operations"]==sizes[-1]}
          for cfg in configs}
    complete={cfg:s for cfg,s in full.items() if set(s)==set(WORKLOADS)}
    def rank(which):
        def order(cfg):
            s=complete[cfg]
            value=min(s[k]["median_ratio"] for k in ("hit","C")) if which=="balanced" else s[which]["median_ratio"]
            return (-value,-s["hit"]["route_qps"],cfg[2],cfg[3],cfg[0],cfg[1])
        return sorted(complete,key=order)
    rankings={k:rank(k) for k in ("balanced",*WORKLOADS)}
    if stage!="confirm":
        assert complete and REFERENCE in complete
        winners={w:s[0] for w,s in rankings.items()}
        final=defaultdict(set)
        if stage=="screen":
            for cfg in [REFERENCE,winners["balanced"],winners["hit"],winners["C"],winners["miss90"]]:
                final[cfg].update(WORKLOADS)
            for cfg in rankings["balanced"]:
                if len(final)>=3:
                    break
                final[cfg].update(WORKLOADS)
        else:
            for cfg in [REFERENCE,winners["balanced"]]:
                final[cfg].update(WORKLOADS)
            for workload in WORKLOADS:
                final[winners[workload]].add(workload)
        lockfile=out/("shortlist.json" if stage=="screen" else "selection.json")
        payload=dict(winners=winners,cases=[dict(config=cfg,workloads=[w for w in WORKLOADS if w in tasks])
            for cfg,tasks in final.items()],options=[dict(config=cfg,workload=w,restart=v[0],cache_mib=v[1])
            for (cfg,w),v in selected.items()],selection_input_sha256=sha(path/"all.json"))
        if lockfile.exists():
            old=read_json(lockfile)
            for k in ("cases","options","winners","selection_input_sha256"):
                assert old[k]==json.loads(json.dumps(payload[k]))
        else:
            save(lockfile,dict(locked_utc=datetime.now(timezone.utc).isoformat(),**payload))
        print(stage,"winners",winners,"next cases",list(final),flush=True)
    save(path/"analysis.json",dict(windows=len(rows),matched_options=len(all_options),selected_pairs=len(chosen),
                                   paired_windows=len(all_pairs),unavailable=len(absent)))
    print(stage,len(rows),"windows,",len(chosen),"selected pairs,",len(absent),"unavailable",flush=True)
    return cells


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("stage",choices=["screen","tune","confirm"])
    p.add_argument("--out",type=Path,required=True)
    a=p.parse_args()
    analyze(a.out.resolve(),a.stage)

"""Recompute the four earlier maintenance controls from their archived rows."""
import argparse
import csv
import gzip
from hashlib import sha256
from io import StringIO
import json
from pathlib import Path
import re
from statistics import median
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
from paired import fmt, interval, require, substitute, verify

SEEDS = (101, 202, 303)


def tables(text):
    return list(csv.DictReader(StringIO(text)))


def single(raw):
    result, = tables(raw)
    return result


def gather(root):
    # Extract exact CSV blocks, including their headers. The two studies
    # predate the current clients. The original logger also recorded long
    # time series that are not needed for these totals.
    protocol = root/"docs/RouteLSM_experiment_log.md"
    def select(name, length, indices):
        text = []
        for line in protocol.open():
            if line.startswith("## "):
                if text:
                    break
                if not line.startswith("## " + name + " "):
                    continue
            if text or line.startswith("## " + name + " "):
                text.append(line)
        groups = re.findall(r"\x60{3}csv\n(.*?)\n\x60{3}", "".join(text), re.S)
        require(len(groups) % length == 0 and groups, name)
        return [[groups[i+j] for j in indices] for i in range(0,len(groups),length)]
    d = root/"build/route-e1-ycsb-formal"
    return dict(cycles=select("M5-DECISION-001",5,(0,1,2,4)),
                concurrent=select("SYS2-LONG-001",11,(0,1,2,3,4,7,9,10)),
                lifecycle=(d/"b-life/fresh01/all.csv").read_text(),
                io={e:(d/"a-io/fresh01"/e/"result.json").read_text()
                    for e in ("upstream","route")},
                streams=(d/"a-io/replay-1000000.csv").read_text())


def cycles(data):
    summary = {}
    for raw, calls, memory, checks in data:
        c = single(raw)
        mode = ("profiled" if c["source_maintenance_profiled"]=="true" else
                "on" if c["source_enabled"]=="true" else "off")
        seed,pins = int(c["seed"]),int(c["pin_limit"])
        require((seed,pins,mode) not in summary and c["base_keys"]=="64000" and
                c["cycles"]=="8" and c["bits"]=="22" and c["direct"]=="false" and
                c["cpu_clock_available"]=="true","cycle profile")
        guard = single(checks)
        require(guard["latest_get_checks"]=="2816000" and guard["reopen_upper_files"]=="3"
                and all(guard[f]=="true" for f in ("all_values_checked","old_views_checked",
                         "release_checked","reopen_checked","same_reopen_ssts",
                         "measured_cycles_drained")),"checked values")
        rows = tables(calls)
        cpu = 0
        for i in range(1,9):
            steps = [r for r in rows if int(r["cycle"])==i]
            require([r["operation"] for r in steps]==["write_batch","flush"]*4+["compaction"],
                    "operations per cycle")
            cpu += sum(float(r["process_cpu_seconds"]) for r in steps)
        reopen, = (1000*float(r["wall_seconds"]) for r in rows if r["operation"]=="reopen")
        view, = (r for r in tables(memory) if r["cycle"]=="8" and r["slot"]=="2"
                 and r["phase"]=="after_flush")
        require(view["upper_files"]=="3" and int(view["pinned_views"])==pins,"checkpoint")
        summary[seed,pins,mode] = dict(seed=seed,pins=pins,mode=mode,workflow_cpu_s=cpu,
                   reopen_ms=reopen,current_B=int(view["current_accounted_metadata"]),
                   live_B=int(view["live_accounted_metadata"]))
    require(set(summary)=={(s,p,m) for s in SEEDS for p in (0,4) for m in
                           ("on","off","profiled")},"complete cycles")
    return summary


def concurrent(data):
    summary = {}
    signatures = {}
    for spec, options, reads, totals, phases, compaction, drain, validation in data:
        c = single(spec)
        t = single(totals)
        v = single(validation)
        f = single(options)
        seed, engine = int(c["seed"]),c["backend"]
        require((seed,engine) not in summary and c["base_keys"]=="64000" and
                c["write_rate"]=="16000" and c["cold_percent"]=="80" and
                c["missing_percent"]=="10" and c["flush_every"]=="1000" and
                c["seconds"]=="120" and c["warmup_seconds"]=="5","write rate")
        sig = c["write_trace_fnv1a64"],c["query_recipe_fnv1a64"]
        require(signatures.setdefault(seed,sig)==sig and f["backend"]==engine,"same recipe")
        require((f["table_factory"]=="RouteReadTable")==(engine=="route"),"reader")
        require(v["completed_writes"]==v["expected_writes"]=="2000000" and
                v["window_read_checks"]==t["read_operations"] and
                all(v[k]=="true" for k in ("concurrent_all_checked","final_all_checked",
                          "write_trace_matches","background_idle","backend_configuration_checked")),
                "worker checks")
        obs = int(t["read_operations"])/float(t["read_wall_seconds"])
        require(abs(obs-float(t["read_qps"]))<.001,"read rate")
        comp, = (r for r in tables(compaction) if r["phase"]=="window")
        summary[seed,engine] = dict(seed=seed,engine=engine,reads_per_s=obs,
                                   cpu_s=float(t["process_cpu_seconds"]),
                                   compaction_MiB=int(comp["output_bytes"])/2**20)
    require(set(summary)=={(s,e) for s in SEEDS for e in
                           ("upstream","native","route")},"concurrency matrix")
    return summary


def lifecycle(data):
    rows = tables(data)
    group = {}
    for r in rows:
        s,mode = int(r["seed"]),int(r["life"])
        require((s,mode) not in group and r["ops"]=="44892160" and
                int(r["read"])+int(r["updates"])==int(r["ops"]) and
                r["all_keys_verified"]=="1000000" and int(r["initial_capsule"])>0,
                "workload B")
        expected = float(r["qps"])
        require(abs(int(r["ops"])/float(r["seconds"])-expected)<30 and
                abs(int(r["ops"])/(float(r["seconds"])+float(r["drain"]))-
                    float(r["inclusive"]))<30,"duration and rate")
        require((int(r["initial_source"])>0)==bool(mode) and
                (int(r["source_peak"])>0)==bool(mode),"on/off")
        group[s,mode] = r
    require(set(group)=={(s,v) for s in (2729,2741,2767) for v in (0,1)},"paired B loads")
    for s,v in group:
        require(all(group[s,0][k]==group[s,1][k] for k in
                    ("read","updates","load","load_fingerprint")),
                "load digest and request counts")
    require(len({r["initial_bytes"] for r in rows})>1,"distinct physical loads")
    return group


def attribution(data):
    records = {k:json.loads(v) for k,v in data["io"].items()}
    stream = tables(data["streams"])
    require([r["thread"] for r in stream]==list(map(str,range(8)))+["all"],"worker digests")
    for e,r in records.items():
        require(e==r["engine"] and r["ops"]==13762560 and
                r["initial_digest"]==records["route"]["initial_digest"],"A load")
        for t in ("read","update"):
            require(sum(int(q[t]) for q in stream[:-1])==int(stream[-1][t])==r[t+"s"],
                    "worker counts")
        for phase in ("timed","drain"):
            p = r[phase]
            require(p["reconciliation_delta_bytes"]==p["unattributed_read_bytes"]==0 and
                    sum(v[0] for v in p["entries_rbytes_majflt_minflt"].values())==
                    p["total_read_bytes"],"process reads")
    cost = records["route"]["timed"]
    mb = cost["total_read_bytes"]
    where = cost["entries_rbytes_majflt_minflt"]
    fg = where["foreground_Get"][0]
    bg = where["rocksdb::epoch::EpochEngine::LeafJobThunk"][0]
    require(mb==fg+bg and records["upstream"]["timed"]["total_read_bytes"]==0,"read roles")
    return dict(READ=fmt(mb/1e6,2),FG=fmt(100*fg/mb,1),BG=fmt(100*bg/mb,1))


def summary(e):
    c, w, b = cycles(e["cycles"]), concurrent(e["concurrent"]), lifecycle(e["lifecycle"])
    fields = attribution(e)
    def mv(column, state, pins=0):
        return median(c[s,pins,state][column] for s in SEEDS)
    for pins in (0,4):
        x = median(c[s,pins,"on"]["workflow_cpu_s"]/c[s,pins,"off"]["workflow_cpu_s"] for s in SEEDS)
        fields["PC"+str(pins)] = fmt(100*(x-1),2)
    fields.update(OFF=fmt(mv("reopen_ms","off"),1), ON=fmt(mv("reopen_ms","on"),1),
                  KB=fmt(mv("current_B","on")/1e3,0), MB=fmt(mv("live_B","on",4)/1e6,2))
    for e,k in (("route","R"),("upstream","U"),("native","N")):
        def metric(f):
            return median(w[s,e][f] for s in SEEDS)
        fields[k+"RATE"] = fmt(metric("reads_per_s")/1e3,1)
        fields[k+"CPU"] = fmt(metric("cpu_s"),1)
        fields[k+"OUT"] = f'{metric("compaction_MiB"):,.0f}'
    for k,col in (("F","qps"),("I","inclusive"),("CPU","process_cpu_inclusive_per_op")):
        fields[k] = interval([float(r[col])/float(b[s,0][col]) for (s,v),r in b.items() if v])
    fields["ARENA"] = fmt(median(int(r["source_peak"]) for (_,v),r in b.items() if v)/2**20,2)
    fields["INIT"] = fmt(median(int(r["initial_source"]) for (_,v),r in b.items() if v)/1e6,2)
    for mode in (0,1):
        capsule = [int(r["initial_capsule"]) for (s,v),r in b.items() if v==mode]
        fields["CAP"+str(mode)] = f"{median(capsule):,}"
    fields["LOW"] = f'{min(int(r["initial_capsule"]) for r in b.values()):,}'
    fields["HIGH"] = f'{max(int(r["initial_capsule"]) for r in b.values()):,}'
    return fields,list(c.values()),list(w.values())


def csvfile(rows):
    buf=StringIO()
    out=csv.DictWriter(buf,fieldnames=list(rows[0]),lineterminator="\n")
    out.writeheader()
    out.writerows(rows)
    return buf.getvalue()


def text(f):
    def field(pattern):
        return substitute(pattern, {k:f[k] for k in set(re.findall(r"@([A-Z0-9]+)@",pattern))})
    main=field(r"""
\paragraph{Maintenance costs.}
To include projection maintenance we enable or disable it
from the start of a one-million-key load. Both configurations
write capsules and use the in-file shortcut. Over three paired
runs of 44.89 million single-field B transactions, the on/off
throughput ratio is @F@, or @I@ with drain.
The peak projection arena is @ARENA@\,MiB in the median run.

With a fixed stream of 16,000 writes/s for 120 seconds,
\sys serves @RRATE@ thousand reads/s versus @URATE@ for
RocksDB, but produces @ROUT@ versus @UOUT@\,MiB of
compaction output. In a separate eight-cycle update and
delete test, enabling the projection adds @PC0@\% to workflow
CPU and raises warm reopen time from @OFF@ to @ON@\,ms
(supplement, page~12).
""")
    extra=field(r"""
\heading{__}{Maintenance from initial load to reopen}

\lead{Including the construction cost.}
The navigation experiment in the paper keeps all SSTables fixed.
Here we enable or disable the projection before loading one million
32-byte keys and 80-byte values. Both configurations use 4\,KiB
blocks, restart interval four, mapped reads, the in-file shortcut and
no data-block cache. The memory limit is 256\,MiB. Eight workers issue
1,048,576 warm reads and 44,892,160 transactions following workload B.
We check the initial load digest, request counts and all final values
in each pair. The engines construct their files independently.

Across three pairs, the ratio of process CPU per transaction including
drain is @CPU@. Initially the projection occupies @INIT@\,MB.
The median size of the on-disk capsules is @CAP0@ bytes with the
projection disabled and @CAP1@ with it enabled. Individual loads
range from @LOW@ to @HIGH@ bytes. The reader still has to obtain
the value after finding the correct file.

\lead{Who issues storage reads?}
One additional instrumented workload A pair on a million records
replays 13,762,560 requests for each engine. We reconcile thread
and background job counters with the total process read bytes.
\sys reads @READ@\,MB, with @FG@\% attributed to foreground Gets
and @BG@\% to compaction workers. Upstream RocksDB records zero
storage reads in this window. This pair uses the earlier 4\,KiB
settings. RocksDB has a 64\,MiB block cache and restart interval 16,
while \sys has no block cache and interval four. The counters
show where reads occur within this configuration. They do not
isolate a cost of projection maintenance.

\lead{Holding the offered write rate constant.}
We preload 64,000 records with 16-byte keys and 256-byte values.
A writer offers 16,000 operations/s with an explicit flush every
1,000 writes. After five seconds of warm-up, a single reader runs
for 120 seconds. It draws 80\% of its requests from 48,000 keys
left unchanged, 10\% from the 16,000 keys subject to overwrites,
deletions and reinsertion, and 10\% from outside the database.
All three engines use the same write schedule within a seed.
We use four routes with the in-file shortcut off. The operating
system can cache files without a cgroup memory limit.

\begingroup\small\centering
\captionof{table}{Medians of three independent runs. Native uses
the conventional LSM path in the same fork. Upstream uses the
stock library. Compaction output excludes flushes and WAL writes.}
\begin{tabular*}{.91\linewidth}{@{\extracolsep{\fill}}lrrr@{}}
\toprule
Engine & Thousand reads/s & Process CPU (s) & Compaction output (MiB)\\
\midrule
Native & @NRATE@ & @NCPU@ & @NOUT@\\
Upstream & @URATE@ & @UCPU@ & @UOUT@\\
RouteLSM & @RRATE@ & @RCPU@ & @ROUT@\\
\bottomrule
\end{tabular*}
\par\endgroup

\lead{Keeping earlier views alive.}
In a separate single-route test each of eight cycles updates every
one of 64,000 keys and deletes one in five, rotating which keys are
deleted. We count process CPU for generating and inserting batches,
four flushes and the subsequent compaction per cycle. With no
iterators held, enabling the projection increases workflow CPU by
@PC0@\% across three seeds. With up to four iterators held,
the increase is @PC4@\%. At the third flush in the last cycle,
accounted metadata occupies @KB@\,kB without pinned views and
@MB@\,MB with four iterators. These counts exclude untracked
engine and OS allocations. We release iterators, add three more
upper files, reopen and verify all keys twice. With no retained
iterators during the cycles, median reopen time is @OFF@\,ms
without the projection and @ON@\,ms with it.
""")
    return main,extra


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--extract",type=Path,help="Workspace containing the older experiment log and CSVs")
    p.add_argument("--print",dest="part",choices=("main","extra"))
    a=p.parse_args()
    path=HERE/"earlier.json.gz"
    raw=gather(a.extract) if a.extract else json.loads(gzip.decompress(path.read_bytes()))
    fields,cyc,load=summary(raw)
    windows={"cycles":csvfile(cyc),"fixed_rate":csvfile(load),
             "both_settings":raw["lifecycle"],"request_counts":raw["streams"]}
    if a.extract:
        packed=gzip.compress(json.dumps(raw,sort_keys=True).encode(),mtime=0)
        path.write_bytes(packed)
        (HERE/"earlier.sha256").write_text(sha256(packed).hexdigest()+"\n")
        for k,content in windows.items():
            (HERE/(k+".csv")).write_text(content)
    require(sha256(path.read_bytes()).hexdigest()==(HERE/"earlier.sha256").read_text().strip(),
            "archived controls")
    for k,content in windows.items():
        require((HERE/(k+".csv")).read_text()==content,k)
    m,s=text(fields)
    if a.part:
        print(m if a.part=="main" else s)
    elif not a.extract:
        verify({"main.tex": {"maintenance":m},
                "experiments/controls.tex":{"four older controls":s.split("\n",1)[1]}})
        print("Verified complete maintenance controls across eight cycles, three pairs and the I/O replay.")

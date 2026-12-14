"""Recheck the manuscript measurements without loading a storage engine."""
import csv
import io
import json
import math
from pathlib import Path
from statistics import median
import subprocess
import sys

HERE = Path(__file__).resolve().parent
PAPER = (HERE.parent / "main.tex").read_text()
CONTROLS = (HERE / "controls.tex").read_text()
TUNING = "tuning/results/"


def require(ok, message):
    if not ok:
        raise ValueError(message)


def table(name, **filters):
    with (HERE / name).open(newline="") as f:
        return [r for r in csv.DictReader(f) if all(r[k] == str(v) for k, v in filters.items())]


def check_text(text):
    require(text in PAPER, f"Missing manuscript figure or statistic: {text}")


def check_control(text):
    require(text in CONTROLS, f"Missing result in the experimental supplement: {text}")


def paired(rows, n, ratio="ratio", a="route_qps", b="upstream_qps"):
    require(len(rows) == n, "incomplete paired group")
    seeds = {(row.get("load", row.get("load_seed")),
              row.get("read", row.get("request_seed"))) for row in rows}
    require(len(seeds) == n, "repeated load/read seed")
    ratios = [float(r[a]) / float(r[b]) for r in rows]
    require(all(math.isclose(x, float(r[ratio])) for x, r in zip(ratios, rows)), "ratio disagrees with rates")
    return median(ratios), min(ratios), max(ratios)


def med(rows, key):
    return median(float(r[key]) for r in rows)


def interval(vals):
    return "{:.3f} [{:.3f}, {:.3f}]".format(*vals)


def check_native(rows, campaign, workload, mib):
    check_text("figures/dbbench_native.pdf")
    target, = table("native_results.csv", campaign=campaign, workload=workload, budget_mib=mib)
    for key in ("route_qps", "route_p99_us", "upstream_qps", "upstream_p99_us"):
        require(float(target[key]) == med(rows, key), "native " + key)
    for k, value in zip(("ratio", "min_ratio", "max_ratio"), paired(rows, int(target["pairs"]))):
        require(math.isclose(float(target[k]), value), "native " + k)


def manuscript():
    require(len(table("native_results.csv")) == 5, "native rows")
    refined = table("read_c/pairs.csv")
    require(len(refined) == 4 and all(float(r["control_disco"]) < 1 < float(r["block1k_disco"])
            and float(r["block1k_remix"]) > 1 for r in refined), "C rank changes")
    check_control(f"{(med(refined,'block1k_control')-1)*100:.1f}\\%")
    check_control(interval(paired(refined, 4, "block1k_disco", "block1k_qps", "disco_qps")))
    require(med(refined,"block1k_p99_us") == med(refined,"control_p99_us") == 3, "C P99")

    abstract=" ".join(PAPER.split(r"\begin{abstract}")[1].split(r"\end{abstract}")[0].split())
    require(r"million 80-byte values, 256\,MiB of memory and eight readers" in abstract,
            "abstract workload")
    for workload, field in [("hit", "uniform random reads"), ("miss90", None),
                            ("C", "single-field YCSB~C")]:
        rows = table(TUNING + "confirmation_pairs.csv", records=1000000, value_bytes=80,
                     threads=8, budget_mib=256, operations=16000000, workload=workload)
        for r in rows:
            require((r["route_restart"], r["upstream_restart"], r["route_cache_mib"],
                     r["upstream_cache_mib"]) == ("4", "4", "0", "64" if workload == "miss90" else "0"),
                    "reader settings")
        stats = paired(rows, 5)
        if workload == "C":
            check_text(interval(stats))
            for engine in ("route", "upstream"):
                check_text(f"{med(rows, engine+'_qps') / 1e6:.3f}")
        if field:
            text=f"{(stats[0]-1)*100:.1f}\\% on {field}"
            require(text in abstract, f"abstract throughput gain for {workload}")
        else:
            check_text(f"{stats[0]:.2f}\\times")
        if workload != "C":
            check_native(rows, "confirmation", workload, 256)
        print("confirmation", workload, interval(stats))
    for name, path, col in (("hit", "data/dbbench_ablation.csv", "workload"),
                            ("C", "data/ycsb_ablation.csv", None)):
        rows = table(path, **({col: name} if col else {}))
        require(len(rows) == 3, "ablation loads")
        check_text(f"{100*(med(rows, 'source_d1')-1):.1f}\\%")
    threads = []
    for t in (1, 4, 8, 16):
        rows = table(TUNING + "uniform_threads_pairs.csv", threads=t, operations=16000000)
        threads.append(paired(rows, 3)[0])
    check_text("{:.3f}, {:.3f}, {:.3f} and {:.3f}".format(*threads))
    original = paired(table("data/large_dbbench.csv", gets=3200000), 3)
    check_native(table("data/large_dbbench.csv", gets=3200000), "original", "hit", 1024)
    budgets = []
    for budget in (1024, 4096):
        rows = table(TUNING + "large_memory_pairs.csv", budget_mib=budget, operations=3200000)
        stats = paired(rows, 3)
        check_native(rows, "repeat", "hit", budget)
        check_text(f"{stats[0]:.2f}\\times")
        budgets.append({(r["load"], r["read"]): float(r["ratio"]) for r in rows})
    require(budgets[0].keys() == budgets[1].keys() and
            all(budgets[0][s] < 1 < budgets[1][s] for s in budgets[0]), "budget comparison")
    for w in "CBA":
        rows = table("ycsb/field-pairs.csv", phase=w)
        fg = paired(rows, 3)
        full = paired(rows, 3, "inclusive_ratio", "route_inclusive_qps", "upstream_inclusive_qps")
        check_control(interval(fg) + " & " + interval(full))
        if w == "A":
            for ratio in (fg[0], full[0]):
                check_control(f"{ratio:.2f}\\times")
        if w in "BA":
            for e in ("route", "upstream"):
                windows = table("ycsb/field-windows.csv", phase=w, engine=e)
                drains = [float(r["inclusive_seconds"]) - float(r["seconds"]) for r in windows]
                check_control(f"{median(drains):.2f}")
                if w == "A":
                    share = median(d/float(r["inclusive_seconds"]) for d, r in zip(drains, windows))
                    check_control(f"{100*share:.1f}\\%")
    small, large = [table("ycsb/buffer/results/windows.csv", engine="route", write_buffer_mib=m)
                    for m in (4, 16)]
    for key in ("qps", "inclusive_qps"):
        by_seed = lambda data: {row["load_seed"]: float(row[key]) for row in data}
        before, after = by_seed(small), by_seed(large)
        ratios = [after[s]/before[s] for s in before]
        check_control(interval((median(ratios), min(ratios), max(ratios))))
    for m in (0, 10, 50, 90):
        rows = table("dbbench/pairs.csv", miss=m)
        stats = paired(rows, 4, "route_disco", "route_qps", "disco_qps")
        if m in (50, 90):
            check_control(interval(stats))
        elif m == 10:
            check_control(f"{stats[0]:.3f}")
    for engine in ("upstream", "remix", "disco", "route"):
        windows = table("dbbench/windows.csv", engine=engine, window=4)
        require(len(windows) == 4, "storage inventory")
        check_control(f'{med(windows, "immutable_bytes") / 2**20:.1f}')
        check_control(f'{med(table("peers/pairs.csv"), engine + "_qps") / 1e6:.3f}')
    check_control(interval(paired(table("peers/pairs.csv"), 4, "route_disco", "route_qps", "disco_qps")))
    for mix in ("B", "A"):
        rows = table("peers/mixed/pairs.csv", workload=mix)
        reads = table("peers/mixed/windows.csv", workload=mix)
        overlap = max(int(r["overlap_reads"]) / int(r["reads"]) for r in reads)
        check_control(f"{math.ceil(overlap * 10000) / 100:.2f}" + r"\%")
        for prefix in ("", "drained_"):
            for engine in ("upstream", "remix", "disco"):
                mid, _, _ = paired(rows, 4, prefix + "route_" + engine,
                                   "route_" + prefix + "qps", engine + "_" + prefix + "qps")
                check_control(f"{mid:.3f}")
    for engine in ("route", "disco"):
        updates = table("four_engine_latency.csv", workload="A", engine=engine, operation="update")
        require(len(updates) == 4, "A update tail")
        counts = [int(r["over_1999_us"]) for r in updates]
        check_control(f"{min(counts)}--{max(counts)}")
        check_control(f'{med(updates, "p99_us"):g}' + r"\,$\mu$s")
    census = table("research/census.csv")
    for layout, comparator in [("unique","combined_11"), ("versions","combined_9")]:
        for mode in ("class_b22",comparator):
            group = [r for r in census if int(r["seed"]) >= 43001 and
                     r["layout"] == layout and r["mode"] == mode]
            require(len(group) == 3, "source census")
            for field, den in (("exact_first", "members"), ("negative_candidate", "negatives")):
                if field=="negative_candidate" and layout=="versions":
                    continue
                pct = median(100*int(r[field])/int(r[den]) for r in group)
                check_text(f"{pct:.2f}" + r"\%")
    overflow = [int(r["overflow_entries"]) for r in census if
                r["layout"]=="versions" and r["mode"]=="combined_11" and int(r["seed"])>=43001]
    check_text(f"{min(overflow):,}--{max(overflow):,}")
    print("Read, mixed, ablation, memory, ten-field, directory and buffer results verified")


def followup():
    """Check the supporting measurements quoted outside the generated tables."""
    require(not any(s in PAPER for s in ("% TEXT-", "% ROWS-", "Results pending")), "draft manuscript")
    ratios = table("borrow/pairs.csv")
    rates = [100*(float(r["qps_ratio"])-1) for r in ratios]
    for n in (median(rates), min(rates), max(rates)):
        check_control(f"{n:+.2f}" + r"\%")
    replay = table("borrow/audit.csv")
    saved, total = [sum(int(r[k]) for r in replay) for k in ("candidate_borrowed", "mapped_frames")]
    check_control(f"{100*saved/total:.2f}" + r"\%")
    base = "ycsb/sustained/results/"
    for buf in (4,16):
        data = table(base+"windows.csv", engine="route", write_buffer_mib=buf)
        require(len(data)==3 and all(int(r["sink_jobs"])>1 for r in data),"long B")
        check_control(f"{med(data, 'drain_s'):.2f}")
        check_control(f"{med(data, 'input_sst')/2**30:.2f}")
        check_control(f"{med(data,'read_p99'):g} and {med(data,'update_p99'):g}")
        jobs = [int(r["sink_jobs"]) for r in data]
        check_control(f"{min(jobs)}--{max(jobs)}")
        if buf==4:
            bound = min(int(r["drain_min_input_sst"])/2**30 for r in data)
            check_control(f"{math.floor(10*bound)/10:.1f}" + r"\,GiB")
    paired_buffers = table(base+"pairs.csv",ratio="route16/route4")
    for key in ("qps","inclusive_qps"):
        require(all(float(r[key])>1 for r in paired_buffers),"buffer direction")
        check_control(f"{med(paired_buffers,key):.3f}")
    for cap in (1024,2048,3072,4096):
        paired(table("memory/pairs.csv", budget_mib=cap),3)
    for clock in ("qps","inclusive_qps"):
        data = table("targeted/factorial_pairs.csv",clock=clock,variant="both")
        require(len(data)==4 and all(float(r["control"])>1 for r in data),"B improvement")
        check_control(f"{(med(data,'control')-1)*100:.1f}" + r"\%")
        if clock=="qps":
            vals=[float(r["block1k"]) for r in data]
            check_control(interval((median(vals),min(vals),max(vals))))
    for k in ("read","update"):
        data=table("targeted/factorial_windows.csv",variant="disco")
        require(med(data,"p99_us" if k=="read" else "update_p99_us")=={"read":4,"update":6}[k],"DiscoDB P99")
    trials = table("targeted/windows.csv")
    cross = table("targeted/factorial_windows.csv")
    require(len(trials)==40 and len(cross)==24, "workload sweep")
    layouts = [{r["load"]:r for r in trials if r["variant"]==name and r["workload"]=="hit10"}
               for name in ("control","block1k","restart1")]
    def changes(i, j, key):
        return [float(row[key])/float(layouts[j][k][key]) for k,row in layouts[i].items()]
    for i,j,key in [(1,0,"qps"),(1,0,"initial_bytes"),(2,1,"initial_bytes")]:
        check_control(f"{(median(changes(i,j,key))-1)*100:.1f}" + r"\%")
    vals = changes(2,1,"qps")
    check_control(interval((median(vals),min(vals),max(vals))))
    require(sum(v>1 for v in vals)==2, "restart order")
    require(all(float(r[k])>1 for r in table("targeted/pairs.csv",variant="block1k")
                for k in ("control","remix","disco")), "block order")
    compact = table("extended/windows.csv")
    counts = [sum(int(r["ops"]) for r in rows) for rows in (trials,cross,compact)]
    require(counts==[487772160,201326592,51380224], "transaction counts")
    print("Independent controls, long B and reader measurements verified")


def writers():
    """Verify disjoint input sets, common binaries, controls and secondary costs."""
    import gzip
    observed=set()
    builds={}
    for name,n in (("trace",16),("plain",24),("memory",24),("calls",16)):
        base = HERE / "writers"
        data=json.loads(gzip.decompress((base/(name+".json.gz")).read_bytes()))
        builds[name]=data["protocol"]["binaries"]
        batch=table("writers/"+name+"_windows.csv")
        require(len(batch)==n and all(int(r["ops"])==8388608 for r in batch),name)
        seeds={(r["load"],r["read"]) for r in batch}
        require(len(seeds)==4 and not seeds & observed,"overlapping B windows")
        observed.update(seeds)
    for key in ("client","generator","input_library","reference","diagnostic_client"):
        require(len({b[key] for b in builds.values()})==1,key)
    for a,b in (("trace","calls"),("plain","memory")):
        require(all(builds[a]["files"][k]==builds[b]["files"][k]
                    for k in ("disco_mix","remix_mix","disco.so")),"peer client hashes")
    for a,b in (("trace","plain"),("memory","calls")):
        require(builds[a]["adapter"]==builds[b]["adapter"] and
                builds[a]["files"]["route_get"]==builds[b]["files"]["route_get"],"matched load")
    validation=json.loads((base/"validation/validation.json").read_text())
    require(validation["adapter"]==builds["memory"]["adapter"] and
            validation["library"]==builds["memory"]["input_library"],"regression engine")
    trace=table("writers/trace_windows.csv",arm="base")
    for key in ("put_ns","join_ns","wal_ns","mem_ns"):
        check_control(f"{med(trace,key)/1000:.2f}")
    check_control(f"{med(trace,'puts_per_group'):.2f}")
    def bounds(series, column):
        values = [float(row[column]) for row in series]
        require(len(values) == 4, column)
        check_control(interval((median(values), min(values), max(values))))

    serial = table("writers/plain_pairs.csv", arm="serial")
    check_control(f"{med(serial, 'qps_vs_base'):.3f}\\times")
    update = [med(table("writers/plain_windows.csv", arm=arm), "update_p99")
              for arm in ("base", "yield0")]
    check_control(f"raises update P99 from {update[0]:g} to {update[1]:g}")
    bucket = table("writers/memory_pairs.csv", arm="hash")
    for key in ("qps_vs_base", "inclusive_qps_vs_base", "qps_vs_remix", "qps_vs_disco"):
        check_control(f"{med(bucket, key):.3f}\\times")
    bounds(bucket, "qps_vs_identity")
    def flush(arm):
        return {(r["load"], r["read"]): int(r["flush_cpu_us"])
                for r in table("writers/memory_windows.csv", arm=arm)}
    h, b = flush("hash"), flush("base")
    require(h.keys() == b.keys() and len(b) == 4, "unpaired flush CPU")
    check_control(f"{median(h[k]/b[k] for k in b):.3f}\\times")
    for arm in ("base", "hash"):
        bounds(table("writers/calls_pairs.csv", arm=arm), "read_budget_vs_disco")
    gains = [float(r["qps_vs_base"]) for r in bucket]
    check_control(f"range {min(gains):.3f}--{max(gains):.3f}")
    require(sum(float(r["qps_vs_identity"]) > 1 for r in bucket) == 3, "bucket wins")
    for label, key in (("Get", "get_ns"), ("Put", "put_ns")):
        calls = {arm: {(r["load"], r["read"]): float(r[key])
                       for r in table("writers/calls_windows.csv", arm=arm)}
                 for arm in ("base", "hash")}
        reference, candidate = calls["base"], calls["hash"]
        require(reference.keys() == candidate.keys() and len(reference) == 4, label)
        ratio = median(candidate[k] / reference[k] for k in reference)
        check_control(f"{100*(1-ratio):.1f}\\%")
    print("Verified 80 compact B windows, 16 independent sets and the visibility controls")


def ordered():
    """Match the new figure, manuscript claims and controls to their separate campaigns."""
    import gzip
    root = HERE / "ordered"
    plan = json.loads(gzip.decompress((root / "single/evidence.json.gz").read_bytes()))["protocol"]
    check = json.loads((root / "validation/results.json").read_text())
    measured = plan["binaries"]["parent"]
    require(measured["patch"] == check["inputs"]["ordered/ordered.patch"], "ordered patch")
    profile = table("ordered/profile/cpu.csv", phase="run")
    def total(arm, key):
        group = [r for r in profile if r["arm"] == arm]
        require(len(group) == 4, arm)
        return sum(int(r[key]) for r in group)
    for arm in ("hash", "sorted", "hash_once", "sorted_once"):
        n = 1 if arm.endswith("_once") else 2
        require(total(arm, "calls") == n * total(arm, "jobs") == n * 68, "iterator calls")
        require(total(arm, "entries") == n * total(arm, "updates") == n * 1677289, "visits")
    check_control(f'{total("hash","calls")} constructions for\n{total("hash","jobs")} flush jobs')
    check_control(f'{total("hash","entries"):,} to {total("hash_once","entries"):,}')

    def comparisons(a, b, stage="short"):
        filename = "confirm_pairs.csv" if stage == "confirm" else "pairs.csv"
        data = table("ordered/single/"+filename, stage=stage, numerator=a, denominator=b)
        require(len(data) == 4, (stage, a, b))
        return data
    for rep in ("hash", "sorted"):
        group = comparisons(rep+"_once", rep+"_twice")
        require(all(float(r["flush_cpu_us"]) < 1 for r in group), rep)
        check_control(f"{100*(1-med(group,'flush_cpu_us')):.1f}\\%")
    for stage, a, b in (("short","hash_once","hash_twice"), ("short","sorted_once","hash_once"),
                        ("long","sorted_once","hash_twice"), ("confirm","sorted_once","hash_once")):
        values = [float(r["qps"]) for r in comparisons(a,b,stage)]
        check_control(interval((median(values), min(values), max(values))))
    for other in ("remix", "disco"):
        check_control(f"{med(comparisons('hash_once', other),'qps'):.3f}\\times")
    seen = set()
    for src, count in (("read_c/windows.csv",16), ("ordered/windows.csv",28),
                       ("ordered/single/windows.csv",32), ("ordered/single/confirm_windows.csv",8),
                       ("ordered/profile/cpu.csv",16)):
        data = table(src, **({"phase":"run"} if src.endswith("cpu.csv") else {}))
        streams = {(r["load"], r["read"]) for r in data}
        require(len(data) == count and not seen.intersection(streams), src)
        seen.update(streams)
    print("Verified C, both ordering studies, held-out long B and diagnostic counts")


def summary():
    """Produce a compact audit table without combining separate driver runs."""
    rows = []
    for group, source, labels, col in [("db_bench", "dbbench/pairs.csv", ("0", "10", "50", "90"), "miss"),
                                       ("YCSB", "peers/pairs.csv", ("C",), None),
                                       ("YCSB", "peers/mixed/pairs.csv", ("B", "A"), "workload")]:
        for label in labels:
            sample = table(source, **({col: label} if col else {}))
            for prefix in (("", "drained_") if label in ("B", "A") else ("",)):
                for peer in ("upstream", "remix", "disco"):
                    left, right = "route_" + prefix + "qps", peer + "_" + prefix + "qps"
                    mid, lo, hi = paired(sample, 4, prefix+"route_"+peer, left, right)
                    rows.append(dict(suite=group, workload=label+"% misses" if col == "miss" else label,
                                     clock="inclusive" if prefix else "foreground", peer=peer,
                                     sets=len(sample), operations=sample[0]["ops"],
                                     route_mops=f"{med(sample, left)/1e6:.4f}", peer_mops=f"{med(sample, right)/1e6:.4f}",
                                     paired_median=f"{mid:.4f}", low=f"{lo:.4f}", high=f"{hi:.4f}",
                                     route_wins=sum(float(r[left]) > float(r[right]) for r in sample),
                                     source=source))
    stream = io.StringIO()
    writer = csv.DictWriter(stream, fieldnames=list(rows[0]), lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
    return stream.getvalue()


if __name__ == "__main__":
    db = json.loads((HERE / "dbbench/evidence.json").read_text())["protocol"]["build"]
    mixed = json.loads((HERE / "peers/mixed/evidence.json").read_text())["protocol"]["build"]
    require(db["libraries"] == mixed["loaded_with"]["libraries"], "storage libraries differ")
    require(all(mixed["adapter_inputs"][p] == digest for p, digest in db["adapters"].items()),
            "db_bench and YCSB used different storage adapters")
    scripts = ["research/check_width.py","research/encoding.py",
               "dbbench/report.py", "peers/check.py", "tails.py", "ycsb/buffer/report_buffer.py",
               "research/check.py", "borrow/report.py", "extended/report.py", "extended/check.py",
               "ycsb/sustained/report_long.py", "memory/report.py", "targeted/report.py",
               "targeted/check_factorial.py", "study_tables.py", "btails/report.py",
               "writers/report_b.py", "writers/validation/validate.py", "read_c/report_c.py",
               "ordered/report_ordered.py", "ordered/validation/verify.py", "ordered/single/report_single.py",
               "ordered/single/validation/verify.py"]
    for script in scripts:
        subprocess.run([sys.executable, "-B", HERE / script], check=True)
    subprocess.run([sys.executable, "-B", HERE/"ordered/profile/audit.py", "--match-paper"], check=True)
    manuscript()
    ordered()
    followup()
    writers()
    require(summary() == (HERE / "four_engine_summary.csv").read_text(), "four-engine summary differs")
    print("Four-engine paired medians and ranges verified")
    subprocess.run([sys.executable, "-B", HERE / "verify_extensions.py"],cwd=HERE.parent,check=True)

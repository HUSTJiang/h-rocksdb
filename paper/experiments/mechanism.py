"""Reconstruct maintenance costs and mechanism statements from the per-seed records."""
import argparse
import csv
from pathlib import Path
from statistics import median

HERE=Path(__file__).resolve().parent
DS=HERE/"data"


def require(ok,why):
    if not ok:
        raise ValueError(why)


def records(name):
    with (DS/(name+".csv")).open(newline="") as f:
        return list(csv.DictReader(f))


def maintained():
    edits=records("owner_maintenance")
    probes=records("owner_reads")
    seeds={"4106","4127","4152"}
    schedules=("eager","interleaved")
    pools={"upper_value","bottom_value","deleted","missing"}
    out=[]
    for schedule in schedules:
        side=[r for r in edits if r["schedule"]==schedule]
        require(len(side)==3 and {r["seed"] for r in side}==seeds,"edits")
        require(all(r["checkpoints"]=="51" and
                    int(r["first_scan"])==int(r["all_scan"])==
                    (176000 if schedule=="eager" else 224000) for r in side),"work per pair")
        g=[r for r in probes if r["schedule"]==schedule]
        require(len(g)==12 and {(r["seed"],r["pool"]) for r in g}==
                {(seed,t) for seed in seeds for t in pools},"pools")
        for variant in ("first","all"):
            value=dict(peak=median(float(r[variant+"_peak"]) for r in side)/1024,
                       cpu=median(float(r[variant+"_cpu_ms"]) for r in side))
            for t in pools:
                value[t]=median(float(r[variant+"_attempts"]) for r in g if r["pool"]==t)
            out.append(value)
    require(len(edits)==6 and len(probes)==24,"unexpected data")
    return out


def table():
    data=maintained()
    def row(title,k,places):
        return title+" & "+" & ".join(f"{r[k]:.{places}f}" for r in data)+r"\\"
    return "\n".join([r"\toprule",
        r" & \multicolumn{2}{c}{Eager} & \multicolumn{2}{c}{Interleaved}\\",
        r"\cmidrule(lr){2-3}\cmidrule(l){4-5}",
        r"Measure & Owner & Mask & Owner & Mask\\",
        r"\midrule",row("Peak (KiB)","peak",1),row("Edit CPU (ms)","cpu",2),
        r"\midrule",
        r"\multicolumn{5}{@{}l}{Upper files probed per Get}\\",
        row("Upper hit","upper_value",3),row("Bottom hit","bottom_value",3),
        row("Deleted","deleted",3),row("Never inserted","missing",3),r"\bottomrule"])


def check_text(text):
    require(table() in text,"cost table")
    edits=records("owner_maintenance")
    for k in ("eager","interleaved"):
        e=[r for r in edits if r["schedule"]==k]
        saving=1-median(int(r["first_peak"])/int(r["all_peak"]) for r in e)
        ratio=median(float(r["first_cpu_ms"])/float(r["all_cpu_ms"]) for r in e)
        require(f"{100*saving:.1f}\\%" in text and f"{ratio:.2f}\\times" in text,"paired costs")
    measures=records("rebuild_cpu")
    require(len(measures)==12,"rebuild cells")
    bottom=[r for r in measures if r["reads"]=="bottom_value"]
    require(len(bottom)==3 and {r["seed"] for r in bottom}=={"101","202","303"},"rebuild coverage")
    require(f"{median(float(r['rebuild_thread_cpu_us']) for r in bottom)/1000:.2f}"+r"\,ms" in text,"rebuild cpu")
    for r in measures:
        q=r["estimated_queries_to_amortize"]
        dt=float(r["cpu_saving_us_per_get"])
        require((dt>0)==bool(q),"break-even existence")
        if q:
            require(abs(float(q)*dt-float(r["rebuild_thread_cpu_us"])) <=
                    .00000051*int(q)+dt+.001,"break-even precision")
        if r in bottom:
            require(f"{int(q):,}" in text,"per-run crossover")
    require(sum(float(r["cpu_saving_us_per_get"])<0 for r in measures
                if r["reads"]=="upper_value")==2,"upper-hit cases")
    g=[r for r in records("natural_paths") if r["workload"]=="hit"]
    require(len(g)==3 and sum(int(r["samples"]) for r in g)==6144 and
            sum(int(r["first"]) for r in g)==620 and sum(int(r["third"]) for r in g)==2774,
            "natural paths")
    require(f"{100*(1-620/6144):.1f}\\%" in text,"motivation share")
    for k in ("filters_bypass","filters_navigate"):
        v=median(int(r[k])/int(r["samples"]) for r in g)
        require(f"{v:.3f}" in text and f"{v:.2f}" in text,"probe medians")


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--tex",type=Path,default=HERE.parent/"main.tex")
    p.add_argument("--print-table",action="store_true")
    a=p.parse_args()
    if a.print_table:
        print(table())
    else:
        control = HERE/"controls.tex"
        check_text(a.tex.read_text() + "\n" + control.read_text())
        print("Verified motivation, maintenance table and partial-compaction estimates.")

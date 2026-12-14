"""Replay reader selection and separate the exploratory and held-out data."""
import argparse
from collections import defaultdict
import hashlib
import itertools
import json
from math import isclose
from statistics import median

from paired import ROOT, fmt, interval, read, require, substitute, verify

FOLDER = "tuning/results/"
LOADS = ("hit", "miss90", "C")
TITLES = {"hit": "Hits", "miss90": r"90\% misses", "C": "YCSB C"}
THREADS = (1, 4, 8, 16)
PROFILES = ((1, 80, 256), (2, 80, 256), (2, 80, 512),
            (4, 80, 512), (4, 80, 1024), (8, 80, 1536),
            (1, 256, 512), (4, 256, 2048))
BASE = PROFILES[0]


def coord(row):
    n = int(row["records"])
    require(n % 1000000 == 0, "record unit")
    return (n//1000000, int(row["value_bytes"]), int(row["budget_mib"])), int(row["threads"])


def study():
    root = ROOT/FOLDER
    record = json.loads((root/"study.json").read_text())
    require(not record["failed_fixtures"] and not record["unavailable_confirmations"],
            "complete native search")
    for name in ("configurations.csv", "all_windows.csv", "confirmation_pairs.csv"):
        require(hashlib.sha256((root/name).read_bytes()).hexdigest() ==
                record["measurement_table_sha256"][name], "archived " + name)
    groups = defaultdict(lambda: defaultdict(dict))
    for r in read(FOLDER+"all_windows.csv"):
        stage = r["stage"]
        if stage not in ("screen", "tune", "confirm"):
            continue
        p, j = coord(r)
        k = stage, int(r["operations"]), p, j, r["workload"]
        version = (r["engine"], int(r["restart"]), int(r["cache_mib"]))
        g = groups[k][version]
        seed = (int(r["load"]), int(r["read"]))
        require(seed not in g, "engine repeated within pair")
        g[seed] = r
    trial = {}
    stages = defaultdict(set)
    for r in read(FOLDER+"configurations.csv"):
        stage = r["stage"]
        p, j = coord(r)
        t = r["workload"]
        k = stage, int(r["operations"]), p, j, t
        engines = groups.pop(k)
        ours = engines.pop(("route", 4, 0))
        seeds = set(map(tuple, record["protocol"]["seeds"][stage]))
        require(len(seeds) == int(r["pairs"]) and set(ours) == seeds and
                all(set(g) == seeds for g in engines.values()), "same seeds across candidates")
        stages[stage].update(seeds)
        if stage == "screen":
            want = {("upstream", 4 if t=="C" else 16, mb) for mb in (0, 64)}
        elif stage == "tune":
            want = {("upstream", rest, mb) for rest in (4, 16) for mb in (0, 64, 128)}
        else:
            prior = trial["tune", 8000000, p, j, t]
            want = {("upstream", int(prior["upstream_restart"]), int(prior["upstream_cache_mib"]))}
        require(set(engines) == want, "RocksDB search space")
        winner = max(engines, key=lambda v: (median(float(a["qps"]) for a in engines[v].values()),
                                             -v[2], -v[1]))
        require(winner[1:] == (int(r["upstream_restart"]), int(r["upstream_cache_mib"])),
                "independent maximization of RocksDB rate")
        other = engines[winner]
        ratios = [float(ours[s]["qps"])/float(other[s]["qps"]) for s in sorted(seeds)]
        for field, value in (("median_ratio", median(ratios)), ("minimum", min(ratios)),
                             ("maximum", max(ratios))):
            require(isclose(float(r[field]), value, rel_tol=1e-9), field)
        for engine, g in (("route", ours), ("upstream", other)):
            for key in ("qps", "p99_us"):
                value = median(float(row[key]) for row in g.values())
                require(isclose(float(r[engine+"_"+key]), value, rel_tol=1e-9), key)
        trial[k] = dict(r, ratios=ratios)
    require(not groups and all({x[i] for x in a}.isdisjoint(x[i] for x in b)
            for a, b in itertools.combinations(stages.values(), 2) for i in (0, 1)),
            "disjoint load seeds and request seeds")
    sc = {(p, j, t):trial["screen", 4000000, p, j, t]["ratios"][0]
          for p in PROFILES for j in THREADS for t in LOADS}
    tune = {(j, t):trial["tune", 8000000, BASE, j, t] for j in (4, 8, 16) for t in LOADS}
    balanced = max((4, 8, 16), key=lambda j: min(median(tune[j, t]["ratios"]) for t in ("hit", "C")))
    require(balanced == 8 and len(trial) == 115, "chosen native setting and table size")
    confirm = {(j, t):trial["confirm", 16000000, BASE, j, t]
               for j, t in ((8, "hit"), (8, "miss90"), (8, "C"), (16, "miss90"), (16, "C"))}
    return sc, tune, confirm


def main(sc):
    require(all(sc[p, j, t] > 1 for p in PROFILES for j in THREADS for t in ("hit", "C")),
            "screen statement")
    return r"""The native comparisons use 4\,KiB blocks and skip lists.
In an initial test with one load per setting, \sys led on
hits and YCSB~C at all 32 combinations of data size, memory
and reader count. We tuned RocksDB on three settings, chose
the one that
maximized the smaller of the two speedups and tested it on
five fresh seed pairs (supplement, page~14). This choice
favors \sys."""


def extra(sc, tune, confirm):
    rows, held = [], []
    for j in (4, 8, 16):
        line = [str(j)]
        for t in LOADS:
            c = tune[j, t]
            line += [c["upstream_restart"], c["upstream_cache_mib"], fmt(median(c["ratios"]))]
        line.append(fmt(min(median(tune[j, t]["ratios"]) for t in ("hit", "C"))))
        rows.append(" & ".join(line) + r"\\")
    for (j, t), c in confirm.items():
        values = [TITLES[t], str(j), *(fmt(float(c[k+"_qps"])/1e6) for k in ("route", "upstream")),
                  interval(c["ratios"]), *(fmt(float(c[k+"_p99_us"]), 2) for k in ("route", "upstream"))]
        held.append(" & ".join(values) + r"\\")
    return substitute(r"""
\heading{__}{How we selected the native read workload}

\lead{Screen.}
We vary record count, value length, total memory and reader count.
Each configuration has one load and four million requests per workload.
\sys uses restart interval four and no block cache. For RocksDB we try
0 and 64\,MiB of cache, with restart interval 16 on \code{db\_bench}
and four on C. We use the faster rate for each workload. The 32 cells
per panel describe the choices we explored. Cells sharing one load
are dependent measurements.

\chart{figures/native_screen.pdf}{Throughput of \sys divided by RocksDB throughput.
Row labels give records, bytes per value and MiB of memory. Columns give readers.
The outlined cells share the setting selected after tuning. The first two panels
use \code{db\_bench}. The last uses the compact C client.}

\lead{Tune.}
Three settings advance, all with one million records, 80-byte values and
256\,MiB. We cross two restart intervals (4 and 16) with three block caches
(0, 64 and 128\,MiB) for RocksDB. Two new loads run eight million requests
each. We retain the fastest median RocksDB reader for each setting and workload.

\begingroup\small\centering
\captionof{table}{Selected RocksDB restart interval (I), cache (MiB) and
median paired throughput ratio. The last column is the smaller of the hit and
C ratios. The largest such minimum selects eight readers.}
\begin{tabular*}{\linewidth}{@{\extracolsep{\fill}}rrrrrrrrrrr@{}}
\toprule
& \multicolumn{3}{c}{Uniform hits} & \multicolumn{3}{c}{90\% misses}
& \multicolumn{3}{c}{YCSB C} & \\
\cmidrule(lr){2-4}\cmidrule(lr){5-7}\cmidrule(lr){8-10}
Readers & I & MiB & Ratio & I & MiB & Ratio & I & MiB & Ratio & Minimum\\
\midrule
@ROWS@
\bottomrule
\end{tabular*}
\par\endgroup

\lead{Confirm.}
Five disjoint load and request seed pairs test the frozen choices.
The two additional 16-reader cases won their individual workloads
during tuning. The shorter request prefixes on these files do not
contribute additional replicates.

\begingroup\small\centering
\captionof{table}{Sixteen million requests per window. R denotes \sys
and U denotes RocksDB. Rates are millions of Gets/s or C transactions/s.
We report median rates, paired ratios and median P99 in $\mu$s.}
\begin{tabular*}{\linewidth}{@{\extracolsep{\fill}}lrrrrrr@{}}
\toprule
Workload & Readers & R rate & U rate & R/U [range] & R P99 & U P99\\
\midrule
@HELD@
\bottomrule
\end{tabular*}
\par\endgroup
""", dict(ROWS="\n".join(rows), HELD="\n".join(held)))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--print", dest="piece", choices=("main", "extra"))
    args = parser.parse_args()
    study_data = study()
    body, appendix = main(study_data[0]), extra(*study_data)
    if args.piece:
        print(body if args.piece == "main" else appendix)
    else:
        verify({"main.tex": {"native workload":body},
                "experiments/controls.tex": {"reader selection": appendix.split("\n", 1)[1]}})
        print("Verified all 514 native search windows, tuning choices and confirmation pairs.")

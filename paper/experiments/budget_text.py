"""Two separate controls for the memory limit and the write buffer."""
import argparse
from statistics import median
from paired import (D, M, R, U, Paired, fmt, fixed, number, read, require,
                    substitute, verify)

ARMS = (U, M, D, R)
BASE = ("upstream", M, D, "route")
NAMES = ("RocksDB", "RemixDB", "DiscoDB", "RouteLSM")
WIDTHS = ("4", "32")
BUDGETS = ("256", "512")
SIZES = ("small", "large", "extended")


def pressure(rows=None):
    if rows is None:
        rows = read("uniform/pressure/windows.csv")
    values = []
    for r in rows:
        require(r["task"] == "A" and int(r["ops"]) == 4194304, "A mix")
        for t in ("read", "update"):
            lo, hi = int(r[t+"_lo"]), r[t+"_hi"]
            rank = r[t+"_p99"]
            require((lo >= 2000) == (rank == ">1999") and
                    (lo >= 1000000 if not hi else lo <= int(hi)) and
                    (rank == ">1999" or rank == hi == r[t+"_lo"]), "percentile bracket")
        values.append(dict(r, arm=r["arm"]+"_"+r["budget_mib"]))
    return Paired(values, {"A": 4}, [a+"_"+b for a in ARMS for b in BUDGETS])


def buffers(rows=None):
    if rows is None:
        rows = read("scale/capacity/windows.csv")
    for r in rows:
        require(r["arm"] == r["engine"]+"_"+r["buffer"], "engine and buffer")
        require(int(r["ops"]) == (33554432 if r["task"] == "extended" else 8388608),
                "window length")
        require(0 <= number(r["slow_pct"]) <= 100, "time share")
    result = Paired(rows, dict.fromkeys(SIZES, 4), [a+"_"+w for a in BASE for w in WIDTHS])
    seeds = [set(g["route_4"]) for g in result.groups.values()]
    require(len(set.union(*seeds)) == 12, "different databases across lengths and scales")
    return result


def maintenance(rows=None):
    return Paired(read("scale/maintenance.csv") if rows is None else rows,
                  {"matched": 6, "scale": 4}, ARMS)


def p99(rows, f):
    # The median of the lower and upper endpoints brackets the median
    # across runs, including a possible open upper endpoint.
    lo = median(int(r[f+"_lo"]) for r in rows)
    hi = median(int(r[f+"_hi"]) if r[f+"_hi"] else float("inf") for r in rows)
    if hi == lo:
        return fixed(lo)
    if hi == float("inf"):
        return r"$\geq "+fixed(lo)+"$"
    return r"$["+fixed(lo)+", "+fixed(hi)+"]$"


def a_page(data):
    lines = []
    for engine, name in zip(ARMS, NAMES, strict=True):
        label = name+("*" if engine in (R, U) else "")
        for b in BUDGETS:
            arm = engine+"_"+b
            group = data.rows("A", arm)
            cells = [label if b == "256" else "", b, data.rate("A", arm),
                     data.rate("A", arm, "inclusive_qps"), p99(group, "read"),
                     p99(group, "update"), fmt(data.mid("A",arm,"slow_read_pct")),
                     fmt(max(data.vals("A",arm,"slow_read_pct"))),
                     str(sum(int(r["read_lo"]) >= 2000 for r in group))]
            lines.append(" & ".join(cells)+r"\\")
        lines.append(r"\addlinespace[2pt]")
    changes = []
    for k, label in zip(ARMS, NAMES, strict=True):
        low, high = k+"_256", k+"_512"
        def reduced(field):
            x = data.vals("A", low, field)
            y = data.vals("A", high, field)
            return str(sum(a > b for a, b in zip(x, y, strict=True)))
        cells = [label+("*" if k in (R, U) else ""),
                 data.ratio("A",high,low,span=True),
                 data.ratio("A",high,low,"inclusive_qps",True),
                 reduced("major_faults"), reduced("slow_read_pct")]
        changes.append(" & ".join(cells)+r"\\")
    return substitute(r"""
\heading{__}{Uniform updates under two memory limits}

\lead{Why repeat workload A?}
With uniform key selection, an update rarely returns to a key that is
still in memory. A slow read can exceed the 1,999\,$\mu$s range of the
original histogram. We repeat A with a wider histogram and vary the
memory limit from the start of loading. The new experiment uses four
independent load and request pairs, one million keys, 4\,MiB write
buffers, eight workers and 4,194,304 transactions per window. We
interleave engine order and reverse the order of the budgets twice for
each engine. Each pair of runs replays the same per-worker requests.

\chart{figures/memory_limit.pdf}{Each group varies the total memory limit
in MiB. Bars give medians and whiskers span all four runs. Process
counters include background threads through drain. The last panel
uses reads as its denominator. Each panel has its own scale.}

\begingroup\small\centering
\captionof{table}{Uniform YCSB A. Rates are in millions of transactions/s,
and per-operation P99 is in $\mu$s. A slow read takes more than
1,999\,$\mu$s. We show the median and maximum slow-read percentage
and the number of runs in which read P99 crosses this threshold.}
\begin{tabular*}{.985\linewidth}{@{\extracolsep{\fill}}lrrrrrrrr@{}}
\toprule
 & Limit & \multicolumn{2}{c}{Throughput} & \multicolumn{2}{c}{P99} &
 \multicolumn{3}{c}{Slow reads}\\
\cmidrule(lr){3-4}\cmidrule(lr){5-6}\cmidrule(lr){7-9}
Engine & MiB & Foreground & Incl.\ drain & Read & Update & Med.\ (\%) & Max (\%) & Runs\\
\midrule
@ROWS@
\bottomrule
\end{tabular*}
\par\endgroup

\lead{Recovering long latencies.}
We round durations up to microseconds. The client retains one bin per
microsecond up to 1,999. It subdivides the final bin at intervals of
50\,$\mu$s up to 10\,ms, 0.5\,ms up to 100\,ms and 5\,ms up to
one second. An open bin collects all longer requests. We find P99 in
each run by rank. When a rank is known only within a bin, the medians
of the lower and upper endpoints bound the reported median.

\begingroup\small\centering
\captionof{table}{Effect of doubling memory. The first columns give
median paired throughput ratios (512/256) and ranges. The last two
count pairs in which the larger budget lowers each cost, out of four.}
\begin{tabular*}{.98\linewidth}{@{\extracolsep{\fill}}lrrrr@{}}
\toprule
Engine & Foreground & Through drain & Fewer major faults & Lower slow-read share\\
\midrule
@PAIRS@
\bottomrule
\end{tabular*}
\par\endgroup

\lead{Scope of the counters.}
We take the difference in process major page faults from the start
of the timed window through drain. A major fault can require file I/O.
Readahead can also supply several pages per fault. We therefore keep
fault counts separate from storage bytes. The archived cgroup reclaim
and refault counters cover a longer interval that includes warm-up
and verification. They do not enter the figure.
""", dict(ROWS="\n".join(lines[:-1]), PAIRS="\n".join(changes)))


def relative(d, t, w, peer, metric="qps"):
    return d.ratio(t, "route_"+w, peer+"_"+w, metric)


def main(d):
    fields = {f"{key}{w}": relative(d, "large", w, peer)
              for key, peer in (("M", M), ("D", D)) for w in WIDTHS}
    fields.update({key: relative(d, "extended", "32", peer, "inclusive_qps")
                   for key, peer in (("EM", M), ("ED", D))})
    return substitute(r"""
\paragraph{Sensitivity to write buffering.}
On ten million keys, we repeat B with four new seeds and
vary all four engines' write buffers together. With 4\,MiB,
RouteLSM's foreground ratios to RemixDB and DiscoDB are
@M4@ and @D4@. At 32\,MiB they are @M32@ and @D32@.
Over 33.6 million transactions with 32\,MiB and drain
included, the ratios across four more loads are @EM@ and @ED@
(supplement, page~15).
""", fields)


def b_page(d, old):
    rows = []
    for t in ("large", "extended"):
        for k, name in zip(BASE, NAMES, strict=True):
            for w in WIDTHS:
                arm = k+"_"+w
                records = d.rows(t, arm)
                def p(field):
                    values = [r[field] for r in records]
                    lower = median(2000 if v == ">1999" else int(v) for v in values)
                    if 2*values.count(">1999") >= len(values):
                        return r"$\geq "+fixed(lower)+"$"
                    return fixed(lower)
                slow = [1e6*(int(r["read_overflow"])+int(r["update_overflow"]))/
                        int(r["ops"]) for r in records]
                out = (fmt(d.mid(t,arm,"peer_sst_bytes")/2**20,1)
                       if k in (D,M) else "---")
                cells = [name if w == "4" else "", w, d.rate(t,arm), d.rate(t,arm,"inclusive_qps"),
                         p("read_p99"), p("update_p99"), fmt(median(slow),1),
                         fmt(d.mid(t,arm,"slow_pct"),2),
                         fmt(d.mid(t,arm,"write_max_ns")/1e6,1), out]
                rows.append(" & ".join(cells)+r"\\")
        if t == "large":
            rows.extend([r"\midrule", r"\multicolumn{10}{@{}l}{33,554,432 transactions}\\"])
    stats = {}
    for k, tag in ((M, "M"), (D, "D")):
        for t, suffix in (("matched", "S"), ("scale", "L")):
            stats[tag+suffix] = fmt(old.mid(t,k,"peer_sst_bytes")/2**20,1)
    return substitute(r"""
\heading{__}{How much can a write buffer change workload B?}

\lead{Why vary the capacity?}
In the original 4\,MiB experiments, the median compaction output
of RemixDB goes from @MS@ to @ML@\,MiB as the database grows
from 1M to 10M keys. The corresponding DiscoDB figures are
@DS@ and @DL@\,MiB. Both windows issue 8,388,608 transactions.
We test whether changing the write buffer changes this comparison.

\chart{figures/buffer_capacity.pdf}{Full-value B. Buffer sizes are in MiB.
Bars give median foreground throughput and whiskers span four fresh
loads. The horizontal marks include drain. Values are millions of
transactions/s. The 1M and 10M databases have 256\,MiB and 2\,GiB
budgets. Each length uses a separate set of loads.}

\begingroup\small\centering
\captionof{table}{Ten million keys. Throughput is in millions of
transactions/s. Read and update P99 are in $\mu$s. Slow calls take
more than 1,999\,$\mu$s. We give their count per million transactions,
their share of summed call time, the longest update in ms and
compaction output in MiB. Entries are medians across four runs.}
\begin{tabular*}{.99\linewidth}{@{\extracolsep{\fill}}lrrrrrrrrr@{}}
\toprule
 & Buffer & \multicolumn{2}{c}{Throughput} & \multicolumn{2}{c}{P99} &
 \multicolumn{2}{c}{Slow calls} & Max & Compaction\\
\cmidrule(lr){3-4}\cmidrule(lr){5-6}\cmidrule(lr){7-8}
Engine & MiB & FG & Incl. & Read & Update & Per M & Time (\%) & update & MiB\\
\midrule
\multicolumn{10}{@{}l}{8,388,608 transactions}\\
@ROWS@
\bottomrule
\end{tabular*}
\par\endgroup

\lead{What changes.}
In the two RocksDB builds we keep the 1\,KiB block target, 4\,MiB
file target and 8,192 buckets per MiB of write buffer. In the authors'
RemixDB and DiscoDB configurations the WAL limit remains twice the
buffer size. We alternate the two capacities within each engine and
rotate engine order across loads. Compaction output counts bytes
reported by these two engines during the transaction process through
drain, excluding load and reopen. It excludes other device writes.
The RocksDB flush counters measure a different event.

\lead{Reading the tail.}
We sum intervals on each worker before pooling across workers.
Overlapping calls count separately. Time share measures how much
of the workers' aggregate service time falls in rare long calls.
It need not equal the fraction of wall time with a stalled writer.
""", dict(stats, ROWS="\n".join(rows)))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--print", choices=("memory", "capacity", "main"), dest="part")
    part = parser.parse_args().part
    if part:
        print(a_page(pressure()) if part == "memory" else
              main(buffers()) if part == "main" else b_page(buffers(),maintenance()))
    else:
        a, b = pressure(), buffers()
        verify({"main.tex": {"capacity sensitivity": main(b)},
                "experiments/controls.tex": {
                    "memory pressure": a_page(a).split("\n",1)[1],
                    "capacity": b_page(b,maintenance()).split("\n",1)[1]}})
        print("Verified separate budget and write buffer trials and bounded latencies.")

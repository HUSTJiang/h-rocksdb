"""Plot RouteLSM single-field YCSB B after running report_b.py offline.

Panel a pools four instrumented loads by number of successful Put calls.
Join, WAL, memtable and parallel completion are disjoint spans inside Put.
Other is the residual, including instrumentation overhead. The aggregate
pre/post timer would double-count work and is deliberately excluded.
Panels b and c use separate uninstrumented campaigns, four load/read pairs
each. The two metrics are foreground throughput and client update P99.
Base uses concurrent memtable writes and a 100 µs adaptive yield budget.
Serial disables concurrent insertion. No yield sets the budget to zero.
Identity adds a whole-key prefix transform to the serial skip list.
Hash list keeps that transform and uses a hash-linked list memtable.
A positive throughput change and a negative latency change are favorable.
"""
import argparse
import csv
from io import BytesIO
import math
from pathlib import Path
from statistics import median

import matplotlib
matplotlib.use("Agg")
from matplotlib import pyplot as plt
from matplotlib.ticker import MaxNLocator, FuncFormatter

HERE = Path(__file__).resolve().parent
PHASES = (("join_ns", "Join group", "#006c70"), ("wal_ns", "WAL", "#76b5b0"),
          ("mem_ns", "Memtable", "#e3ad6b"), ("completion_ns", "Completion", "#a64d1b"),
          (None, "Other", "#babfc5"))
ARMS = {"plain": (("yield0", "No yield"), ("serial", "Serial"), ("serial0", "Serial +\nno yield")),
        "memory": (("serial", "Serial"), ("identity", "Identity"), ("hash", "Hash list"))}
METRICS = (("qps", "Throughput ↑", "#006c70", "o"),
           ("update_p99", "Update P99 ↓", "#a64d1b", "s"))


def read(stage, kind, arms):
    groups = {}
    with (HERE / f"{stage}_{kind}.csv").open(newline="") as stream:
        for row in csv.DictReader(stream):
            key = row["load"], row["read"]
            group = groups.setdefault(key, {})
            name = row["arm"]
            if row["stage"] != stage or name in group:
                raise ValueError(f"Unexpected stage or duplicate row for {stage} {key} {name}")
            group[name] = row
    if (len(groups) != 4 or len({k[0] for k in groups}) != 4 or
            any(set(group) != set(arms) for group in groups.values())):
        raise ValueError(f"Expected four complete paired loads in {stage}_{kind}")
    return groups


def costs():
    trace = read("trace", "windows", ("base", "serial", "remix", "disco"))
    bars = []
    for arm in ("base", "serial"):
        rows = [group[arm] for group in trace.values()]
        updates = sum(int(row["updates"]) for row in rows)

        def mean_us(metric):
            return sum(float(r[metric]) * int(r["updates"]) for r in rows) / (1000 * updates)

        pieces = [mean_us(key) for key, _, _ in PHASES if key]
        pieces.append(mean_us("put_ns") - sum(pieces))
        if not all(math.isfinite(v) and v >= 0 for v in pieces):
            raise ValueError("Invalid nested timing counters")
        bars.append(pieces)
    return bars


def contrasts(stage):
    names = ["base"] + [arm for arm, _ in ARMS[stage]]
    windows = read(stage, "windows", names + ["remix", "disco"])
    ratios = read(stage, "pairs", names)
    if windows.keys() != ratios.keys():
        raise ValueError(f"Unmatched seeds in {stage}")
    samples = {}
    for arm in names[1:]:
        for metric, *_ in METRICS:
            changes = []
            for seed, group in windows.items():
                ratio = float(group[arm][metric]) / float(group["base"][metric])
                recorded = float(ratios[seed][arm][metric + "_vs_base"])
                if not math.isfinite(ratio) or not math.isclose(ratio, recorded, rel_tol=1e-12):
                    raise ValueError(f"Pair mismatch for {stage} {seed} {metric}")
                changes.append(100 * (ratio - 1))
            samples[arm, metric] = median(changes), min(changes), max(changes)
    return samples


def plot(bars, changes):
    plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 8.3, "axes.titlesize": 9.1,
                         "axes.spines.right": False, "axes.spines.top": False, "axes.linewidth": .65,
                         "axes.edgecolor": "#42464a", "pdf.fonttype": 42})
    fig = plt.figure(figsize=(8.2, 2.25))
    ax = fig.add_axes([.061, .235, .149, .61])
    ax.set_axisbelow(True)
    ax.grid(axis="y", color="#d7d9da", linewidth=.45)
    totals = [0., 0.]
    for j, (_, label, color) in enumerate(PHASES):
        heights = [bar[j] for bar in bars]
        ax.bar([0, 1], heights, width=.63, bottom=totals, color=color, edgecolor="white",
               linewidth=.45, label=label)
        totals = [a + b for a, b in zip(totals, heights)]
    for x, value in enumerate(totals):
        ax.annotate(f"{value:.2f}", (x, value), xytext=(0, 2), textcoords="offset points",
                    ha="center", va="bottom", fontsize=8)
    ax.set_xticks([0, 1], ["Base", "Serial"])
    ax.tick_params(length=2.3, width=.6, pad=2)
    ax.set_ylim(0, max(totals)*1.18)
    ax.yaxis.set_major_locator(MaxNLocator(nbins=5, integer=True))
    ax.set_ylabel("Mean time per Put (µs)", labelpad=2)
    handles, labels = ax.get_legend_handles_labels()
    ax.legend(handles[::-1], labels[::-1], loc="center left", bbox_to_anchor=(1, .5),
              frameon=False, borderaxespad=.2, handlelength=.95, handletextpad=.32,
              labelspacing=.56, fontsize=7.7)
    fig.text(.173, .927, "(a) Put timing with probes", ha="center", va="center", fontsize=9.1)
    fig.text(.173, .052, "Pooled across four loads", fontsize=7.7, ha="center", va="center")

    for left, stage, title in ((.449, "plain", "(b) Write scheduling"),
                                (.766, "memory", "(c) Memtable layout")):
        ax = fig.add_axes([left, .235, .213, .61])
        ax.axvline(0, color="#69727a", ls="--", lw=.8)
        ax.set_axisbelow(True)
        ax.grid(axis="x", color="#d7d9da", linewidth=.45)
        for pos in (.5, 1.5):
            ax.axhline(pos, color="#e3e6e7", lw=.55)
        for offset, (metric, label, color, marker) in zip((.135, -.135), METRICS):
            mid, low, high = zip(*(changes[stage][arm, metric] for arm, _ in ARMS[stage]))
            err = [[m - a for m, a in zip(mid, low)], [b - m for b, m in zip(high, mid)]]
            ax.errorbar(mid, [2+offset, 1+offset, offset], xerr=err, fmt=marker, color=color,
                        mfc=color if marker=="o" else "white", mew=.95, capsize=2.25, ms=4.1,
                        elinewidth=1.05, zorder=3, label=label)
        ax.set_yticks([2, 1, 0], [text for _, text in ARMS[stage]])
        ax.set_ylim(-.48, 2.48)
        # Scheduling and layout have very different ranges. Give each its own
        # labeled percentage scale, retaining zero and all observed extremes.
        all_values = [v for sample in changes[stage].values() for v in sample]
        lo, hi = min(0, min(all_values)), max(0, max(all_values))
        gap = max(1, (hi - lo) * .08)
        ax.set_xlim(lo-gap, hi+gap)
        ax.xaxis.set_major_locator(MaxNLocator(nbins=5, integer=True))
        ax.xaxis.set_major_formatter(FuncFormatter(lambda x, _: f"{x:+g}" if x else "0"))
        ax.tick_params(axis="y", length=0, pad=4, labelsize=8)
        ax.tick_params(axis="x", length=2.3, pad=2, width=.6, labelsize=8)
        fig.text(left+.1065, .927, title, ha="center", va="center", fontsize=9.1)
        ax.set_xlabel("Change vs. base (%)", labelpad=2)
    fig.legend(*ax.get_legend_handles_labels(), loc="center", bbox_to_anchor=(.55, .052),
               ncol=2, frameon=False, columnspacing=1.15, handlelength=1.6,
               handletextpad=.4, fontsize=7.7)
    fig.text(.85, .052, "Median and range of four pairs", ha="center", va="center", fontsize=7.7)
    data = BytesIO()
    fig.savefig(data, format="pdf", metadata={"CreationDate": None, "ModDate": None,
                "Title": "RouteLSM write path on single-field YCSB B"})
    plt.close(fig)
    return data.getvalue()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true", help="Compare bytes with the archived PDF")
    args = parser.parse_args()
    pdf = plot(costs(), {stage: contrasts(stage) for stage in ARMS})
    out = HERE / "writers.pdf"
    if args.check:
        if out.read_bytes() != pdf:
            raise ValueError("writers.pdf differs from the regenerated figure")
        print("Verified writers.pdf")
    else:
        out.write_bytes(pdf)

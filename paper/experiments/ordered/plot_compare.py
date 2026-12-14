"""Regenerate the single-field YCSB C and B comparison from verified CSVs.

Run ../read_c/report_c.py and single/report_single.py --only cross first.
The earlier ordered/windows.csv and separate confirmation are excluded. Panel d forms
within-seed changes before computing the median. Its absolute values are
separate engine medians. Flush CPU sums the logged CPU times of completed
flush jobs in the mixed process, including drain and excluding initial load.
"""
import argparse
import csv
import io
import math
from pathlib import Path
from statistics import median

import matplotlib
matplotlib.use("Agg")
from matplotlib import pyplot as plt
from matplotlib.ticker import MaxNLocator, FuncFormatter

HERE = Path(__file__).resolve().parent
C = ("control", "block1k", "remix", "disco")
ORDER = ("hash_twice", "hash_once", "sorted_twice", "sorted_once")
SHORT = ORDER + ("remix", "disco")
LONG = ("hash_twice", "sorted_once")
LABEL = {"control": "RouteLSM\n4 KiB", "block1k": "RouteLSM\n1 KiB",
         "remix": "RemixDB", "disco": "DiscoDB",
         "hash_twice": "Skip list\ntwice", "hash_once": "Skip list\nonce",
         "sorted_twice": "Sort\ntwice", "sorted_once": "Sort\nonce"}
INK, TEAL, PALE, RUST = "#293a40", "#006c70", "#a8d8d5", "#a64d1b"


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def read(path):
    with path.open(newline="") as stream:
        return list(csv.DictReader(stream))


def group(rows, arms, operations):
    sets = {}
    for r in rows:
        name = r["variant"] if "variant" in r else r["arm"]
        seed = r["load"], r["read"]
        items = sets.setdefault(seed, {})
        require(name in arms and name not in items, f"Unexpected or duplicate {name} at {seed}")
        items[name] = r
        require(int(r["ops"]) == operations, "Run length")
        if "variant" in r:
            sec = float(r["seconds"])
        else:
            sec = int(r["ns"]) / 1e9
            drained = int(r["drained_ns"]) / 1e9
            require(drained >= sec and math.isclose(float(r["inclusive_qps"]), operations/drained),
                    "Drain timing")
            require(int(r["reads"]) + int(r["updates"]) == operations and
                    abs(int(r["updates"])/operations - .05) < .002, "B operation counts")
            if name in ORDER:
                require(int(r["flush_count"]) > 0 and int(r["flush_cpu_us"]) > 0, "Flush accounting")
            else:
                require(r["flush_cpu_us"] == "", "Unexpected peer flush statistic")
        require(sec > 0 and math.isclose(float(r["qps"]), operations/sec), "Foreground timing")
    require(len(sets) == len({s[0] for s in sets}) == 4, "Expected four independent loads")
    for seed, g in sets.items():
        require(set(g) == set(arms) and {int(r["position"]) for r in g.values()} ==
                set(range(1, len(arms) + 1)), f"Incomplete comparison at {seed}")
        require(len({r.get("updates") for r in g.values()}) == 1, "Unmatched updates")
    return sets


def inputs():
    c = group(read(HERE.parent / "read_c/windows.csv"), C, 16_000_000)
    b = read(HERE / "single/windows.csv")
    require({r["stage"] for r in b} == {"short", "long"}, "Unexpected B campaign")
    short = group([r for r in b if r["stage"] == "short"], SHORT, 8_388_608)
    long = group([r for r in b if r["stage"] == "long"], LONG, 33_554_432)
    require(len({s[0] for groups in (c, short, long) for s in groups}) == 12, "Reused loads")
    return c, short, long


def summary(vals):
    return median(vals), min(vals), max(vals)


def observed(groups, arm, metric):
    return [float(g[arm][metric])/1e6 for g in groups.values()]


def guide(ax, axis):
    ax.set_axisbelow(True)
    ax.grid(axis=axis, color="#d7d9da", linewidth=.5)
    ax.tick_params(axis=axis, length=2.5, width=.6, pad=2)
    ax.tick_params(axis="x" if axis == "y" else "y", length=0, pad=4)


def bars(ax, groups, arms, metric, color, shift=0, width=.62, label=None):
    center, low, high = zip(*(summary(observed(groups, arm, metric)) for arm in arms))
    x = [j+shift for j in range(len(arms))]
    ax.bar(x, center, width=width, color=color, label=label, linewidth=.5)
    ax.errorbar(x, center, yerr=[[m-a for m, a in zip(center, low)], [b-m for b, m in zip(high, center)]],
                fmt="none", elinewidth=.9, capsize=2.1, capthick=.9, color=INK)
    for pos, m, b in zip(x, center, high):
        ax.annotate(f"{m:.2f}", (pos, b), xytext=(0, 3.3), textcoords="offset points",
                    ha="center", va="bottom", fontsize=7.6)
    return max(high)


def format_bars(ax, arms, ylabel, top):
    ax.set_xticks(range(len(arms)), [LABEL[k] for k in arms])
    ax.set_xlim(-.53, len(arms)-.47)
    ax.set_ylim(0, top)
    ax.set_ylabel(ylabel, labelpad=2)
    ax.yaxis.set_major_locator(MaxNLocator(nbins=4, steps=[1, 2, 2.5, 5, 10]))
    guide(ax, "y")


def long_comparison(ax, groups):
    # Positive throughput changes and negative CPU changes favor sorting once.
    metrics = (("qps", "Foreground", TEAL), ("inclusive_qps", "With drain", TEAL),
               ("flush_cpu_us", "Flush CPU", RUST))
    samples = []
    for i, (metric, title, color) in enumerate(metrics):
        old, new = (observed(groups, arm, metric) for arm in LONG)
        changes = [100*(b/a - 1) for a, b in zip(old, new)]
        mid, lo, hi = summary(changes)
        samples += changes
        y = 2-i
        ax.errorbar(mid, y, xerr=[[mid-lo], [hi-mid]], fmt="s" if i == 2 else "o",
                    color=color, capsize=3, markersize=5, elinewidth=1.3, zorder=3)
        for x, val in ((1.17, median(old)), (1.50, median(new))):
            ax.text(x, y, f"{val:.2f}", ha="center", va="center", transform=ax.get_yaxis_transform())
        ax.text(1.84, y, f"{mid:+.1f}%", ha="center", va="center",
                transform=ax.get_yaxis_transform(), color=color, weight="bold")
    for x, title in ((1.17, "Skip list\ntwice"), (1.50, "Sort\nonce"), (1.84, "Paired\nchange")):
        ax.text(x, 2.48, title, transform=ax.get_yaxis_transform(), fontsize=7.8, ha="center", va="bottom")
    ax.axvline(0, color="#56666b", linestyle=(0, (3, 2)), linewidth=.85)
    for y in (.5, 1.5):
        ax.axhline(y, xmax=2.0, color="#d7d9da", linewidth=.5, clip_on=False)
    ax.set_yticks([2, 1, 0], [m[1] for m in metrics])
    ax.set_ylim(-.55, 2.54)
    lo, hi = min(samples + [0]), max(samples + [0])
    gap = max(2, (hi-lo)*.10)
    ax.set_xlim(lo-gap, hi+gap)
    ax.xaxis.set_major_locator(MaxNLocator(nbins=4, integer=True))
    ax.xaxis.set_major_formatter(FuncFormatter(lambda x, _: f"{x:+g}" if x else "0"))
    ax.set_xlabel("Change vs. skip list twice (%)", labelpad=3)
    guide(ax, "x")


def figure(c, short, long):
    plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 8.4,
                         "axes.spines.right": False, "axes.spines.top": False,
                         "axes.edgecolor": "#42464a", "axes.linewidth": .65,
                         "axes.labelcolor": INK, "text.color": INK, "xtick.color": INK,
                         "ytick.color": INK, "pdf.fonttype": 42})
    fig = plt.figure(figsize=(8.5, 4.8))
    a = fig.add_axes([.066, .603, .325, .269])
    b = fig.add_axes([.469, .603, .514, .269])
    cpu = fig.add_axes([.066, .186, .325, .269])
    d = fig.add_axes([.533, .186, .218, .245])
    for x, y, text in ((.23, .951, "(a) YCSB C · 16M reads"),
                       (.72, .951, "(b) Short YCSB B · 8.39M transactions"),
                       (.23, .498, "(c) Flush CPU in the short B runs"),
                       (.72, .498, "(d) Long B · sort once vs. skip list twice")):
        fig.text(x, y, text, ha="center", va="center", weight="bold", fontsize=9.3)
    ceiling = bars(a, c, C, "qps", ["#589c9d", TEAL, "#8272a8", "#386eae"])
    ceiling = max(ceiling, bars(b, short, SHORT, "qps", TEAL, -.202, .38, "Foreground"),
                  bars(b, short, SHORT, "inclusive_qps", PALE, .202, .38, "Including drain"))
    for ax, arms in ((a, C), (b, SHORT)):
        format_bars(ax, arms, "Million transactions/s", math.ceil(ceiling*1.22))
    b.legend(loc="lower center", bbox_to_anchor=(.5, 1.0), borderaxespad=0, ncol=2,
             fontsize=8, frameon=False, columnspacing=1.4, handletextpad=.5, handlelength=1.2)
    top = bars(cpu, short, ORDER, "flush_cpu_us", [RUST, "#df996c", RUST, "#df996c"])
    format_bars(cpu, ORDER, "Flush CPU (s per run)", top*1.21)
    long_comparison(d, long)
    fig.text(.5, .071, "Bars and points are medians. Whiskers span four loads. "
             "C, short B and long B (33.55M transactions) use separate seeds.", ha="center", fontsize=8)
    fig.text(.5, .032, "RouteLSM orders each hash memtable once or twice with a skip list or pointer sort. "
             "Panel (d) gives M transactions/s and flush CPU seconds.", ha="center", fontsize=8)
    out = io.BytesIO()
    fig.savefig(out, format="pdf", metadata={"CreationDate": None, "ModDate": None,
                "Title": "RouteLSM single-field YCSB C and B on fresh loads"})
    plt.close(fig)
    return out.getvalue()


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--check", action="store_true", help="Compare a fresh in-memory render with compare.pdf")
    args = p.parse_args()
    path = HERE / "compare.pdf"
    pdf = figure(*inputs())
    if args.check:
        require(path.read_bytes() == pdf, "compare.pdf differs from a fresh render")
        print("Verified compare.pdf for four C, four short B and four long B seed pairs.")
    else:
        path.write_bytes(pdf)

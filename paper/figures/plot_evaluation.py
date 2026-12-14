"""Regenerate the end-to-end and working-set figures from the paired CSVs."""

import argparse
import csv
import io
import json
from pathlib import Path
from statistics import median
import math

import matplotlib
matplotlib.use("Agg")
from matplotlib import pyplot as plt
from matplotlib.patches import Patch
from matplotlib.lines import Line2D
from matplotlib.ticker import FixedLocator, FuncFormatter, MaxNLocator


CHECK = False
FIGURES = Path(__file__).resolve().parent
DATA = FIGURES.parent / "experiments" / "data"
ROUTE = "#006C70"
ROCKS = "#a64d1b"
plt.rcParams.update({
    "font.family": "DejaVu Sans",
    "font.size": 8.3,
    "axes.labelsize": 8.3,
    "axes.spines.top": False,
    "axes.spines.right": False,
    "axes.edgecolor": "#42464a",
    "lines.linewidth": 1.45,
    "lines.markersize": 4.5,
    "pdf.fonttype": 42,
    "ps.fonttype": 42,
})


def load(path):
    with path.open(newline="") as stream:
        return list(csv.DictReader(stream))


def summarize(values):
    return median(values), min(values), max(values)


def interval(ax, xs, triples, color, marker, label):
    centers, lows, highs = zip(*triples)
    ax.errorbar(xs, centers,
                yerr=[[c - l for c, l in zip(centers, lows)],
                      [h - c for c, h in zip(centers, highs)]],
                color=color, marker=marker, capsize=2.2, elinewidth=.85,
                markeredgewidth=.85, markerfacecolor="white", label=label,
                zorder=3)


def guides(ax):
    ax.grid(axis="y", color="#d7d9da", alpha=.8, linewidth=.45)
    ax.set_axisbelow(True)
    ax.tick_params(length=3, width=.6)


def save(fig, name, preview):
    target = FIGURES / (name + ".pdf")
    pdf = io.BytesIO()
    fig.savefig(pdf, format="pdf", metadata={"CreationDate": None, "ModDate": None})
    if CHECK:
        if pdf.getvalue() != target.read_bytes():
            raise ValueError(f"Figure {name} differs from the measured data")
    else:
        target.write_bytes(pdf.getvalue())
    if preview:
        preview.mkdir(parents=True, exist_ok=True)
        fig.savefig(preview / (name + ".png"), dpi=170)
    plt.close(fig)


def source_positions(preview):
    raw = load(DATA / "natural_paths.csv")
    groups = ["hit", "ycsb_c", "miss90"]
    labels = ["Uniform hits", "YCSB C", "90% misses"]
    grouped = [[r for r in raw if r["workload"] == name] for name in groups]
    for records in grouped:
        if len(records) != 3 or sum(int(r["samples"]) for r in records) != 6144:
            raise ValueError("Incomplete source-position replay")
    fig, (position, probes) = plt.subplots(1, 2, figsize=(7.02, 1.74))
    y = [2, 1, 0]
    left = [0.] * len(groups)
    for key, label, color in [("first", "First", "#c7e0df"), ("second", "Second", "#69a7a8"),
                              ("third", "Third", "#126b73"), ("missing", "Miss", "#a04e29")]:
        shares = [100 * sum(int(r[key]) for r in records) / 6144 for records in grouped]
        position.barh(y, shares, height=.53, left=left, color=color, edgecolor="white",
                      linewidth=.55, label=label)
        for yp, start, pct in zip(y, left, shares):
            if pct >= 9.5:
                position.text(start+pct/2, yp, f"{pct:.0f}%", ha="center", va="center",
                              color="white" if key in ("third", "missing") else "#142e35",
                              fontsize=7.7)
        left = [x + part for x, part in zip(left, shares)]
    position.set_xlim(0, 100)
    position.set_xticks([0, 25, 50, 75, 100])
    position.legend(loc="lower left", bbox_to_anchor=(-.035, .994), ncol=4, frameon=False,
                    columnspacing=.74, handlelength=.88, handletextpad=.28, fontsize=8.0)
    position.set_xlabel("(a) First match in search order (%)", labelpad=2.6)
    for idx, key, label, color, marker in [(0, "filters_bypass", "Navigation off", "#5c6266", "s"),
                                           (1, "filters_navigate", "Navigation on", ROUTE, "o")]:
        triples = [summarize([int(r[key]) / int(r["samples"]) for r in records]) for records in grouped]
        center, low, high = zip(*triples)
        probes.errorbar(center, y, xerr=[[c-l for c,l in zip(center,low)], [h-c for c,h in zip(center,high)]],
                        fmt=marker, ms=5, mfc="white" if idx == 0 else color, color=color, capsize=3,
                        label=label, lw=1.0, zorder=3)
        if idx == 0:
            bypass = center
        else:
            probes.hlines(y, center, bypass, color="#afb7b8", lw=1.1)
    probes.set_xlim(-.08, 3.12)
    probes.set_xticks([0, 1, 2, 3])
    probes.set_xlabel("(b) File-filter probes / Get", labelpad=2.6)
    probes.legend(loc="lower left", bbox_to_anchor=(0, .995), ncol=2, frameon=False,
                  handlelength=1.0, columnspacing=1.1, fontsize=8)
    for ax in (position, probes):
        guides(ax)
        ax.yaxis.grid(False)
        ax.xaxis.grid(True, color="#d7d9da", lw=.45)
        ax.set_yticks(y, labels if ax is position else ["", "", ""])
        ax.tick_params(axis="y", length=0)
        ax.spines["left"].set_visible(False)
        ax.set_ylim(-.48, 2.48)
    fig.subplots_adjust(left=.125, right=.983, bottom=.265, top=.818, wspace=.15)
    save(fig, "natural_paths", preview)


def concurrency(preview):
    rows = load(DATA.parent / "tuning/results/uniform_threads_pairs.csv")
    threads = [1, 4, 8, 16]
    x = threads
    fig, (rates, tail) = plt.subplots(1, 2, figsize=(7.02, 1.86))
    for ax, column, unit in [(rates, "qps", 1e6), (tail, "p99_us", 1)]:
        for engine, display, color, marker, shift in [
                ("route", "RouteLSM", ROUTE, "o", -.045),
                ("upstream", "RocksDB", ROCKS, "s", .045)]:
            pts = []
            for t in threads:
                subset = [r for r in rows if int(r["threads"]) == t]
                if len({r["load"] for r in subset}) != 3 or len(subset) != 3 or any(
                        r["operations"] != "16000000" or r["found"] != r["operations"]
                        or any((r[e + "_restart"], r[e + "_cache_mib"]) != ("4", "0")
                               for e in ("route", "upstream")) for r in subset):
                    raise ValueError(f"Incomplete concurrency cell at {t} workers")
                pts.append(summarize([float(r[f"{engine}_{column}"]) / unit for r in subset]))
            interval(ax, [i + shift for i in x], pts, color, marker, display)
        ax.set_xticks(x, threads)
        ax.set_xlim(.2, 16.8)
        ax.set_xlabel("Read threads")
        ax.set_ylim(bottom=0)
        ax.yaxis.set_major_locator(MaxNLocator(nbins=5, integer=True))
        guides(ax)
    rates.set_ylabel("Throughput (M Gets/s)")
    tail.set_ylabel("Read P99 (µs)")
    tail.set_ylim(0, 6.3)
    rates.legend(frameon=False, loc="upper left", handlelength=1.5,
                 borderaxespad=0.1, labelspacing=.24)
    fig.subplots_adjust(left=.082, right=.988, top=.98, bottom=.248, wspace=.40)
    save(fig, "dbbench_threads", preview)


def boundary(preview):
    rows = load(DATA / "working_set.csv")
    campaign = json.loads((DATA / "working_set_trials.json").read_text())
    cells = [(80, 1_000_000), (80, 2_000_000), (80, 3_000_000),
             (256, 500_000), (256, 4_000_000)]
    x = [0, 1, 2, 3.5, 4.5]
    labels = ["1M", "2M", "3M", "0.5M", "4M*"]
    fig, (rates, reads) = plt.subplots(1, 2, figsize=(7.02, 2.28))
    for ax in (rates, reads):
        ax.set_xticks(x, labels)
        ax.set_xlim(-.44, 4.94)
        ax.axvline(2.75, ls=":", color="#888888", lw=.7)
        for center, label in [(1.0, "80-byte values"), (4.0, "256-byte values")]:
            ax.text(center, -.27, label, transform=ax.get_xaxis_transform(),
                    ha="center", va="center", fontsize=7.4)
        guides(ax)
    rates.axhline(1, color="#525252", linewidth=.8, linestyle="--")
    for kind, display, color, marker, shift in [
            ("uniform", "Uniform", ROUTE, "o", -.09),
            ("hot", "95% to hot 1%", ROCKS, "s", .09)]:
        pts = []
        for v, n in cells:
            subset = [r for r in rows if (int(r["v"]), int(r["n"]), r["kind"]) == (v, n, kind)]
            failures = {r["load"] for r in campaign["failed_loads"] if (r["v"], r["n"]) == (v, n)}
            expected = {load for load, _ in campaign["protocol"]["seeds"]} - failures
            if len(subset) != len(expected) or {int(r["load"]) for r in subset} != expected:
                raise ValueError(f"Incomplete working-set pair for {v}, {n}, {kind}")
            pts.append(summarize([float(r["ratio"]) for r in subset]))
        for first, last in [(0, 3), (3, 5)]:
            interval(rates, [v + shift for v in x[first:last]], pts[first:last],
                     color, marker, display if first == 0 else None)
    rates.set_ylabel("Throughput / RocksDB")
    rates.set_ylim(bottom=0)
    rates.legend(frameon=False, ncol=2, handlelength=1.4, loc="lower left",
                 bbox_to_anchor=(-.04, 1.01), columnspacing=1.1, fontsize=7.6)
    for engine, display, color, marker, shift in [
            ("route", "RouteLSM", ROUTE, "o", -.09),
            ("upstream", "RocksDB", ROCKS, "s", .09)]:
        pts = []
        for v, n in cells:
            subset = [r for r in rows if (int(r["v"]), int(r["n"]), r["kind"]) == (v, n, "uniform")]
            pts.append(summarize([float(r[engine + "_read_bytes_per_get"]) for r in subset]))
        for first, last in [(0, 3), (3, 5)]:
            interval(reads, [v + shift for v in x[first:last]], pts[first:last],
                     color, marker, display if first == 0 else None)
    reads.set_ylabel("Storage bytes / uniform Get")
    reads.set_yscale("symlog", linthresh=1)
    reads.set_ylim(-.12, 18_000)
    reads.yaxis.set_major_locator(FixedLocator([0, 1, 10, 100, 1000, 10_000]))
    reads.yaxis.set_major_formatter(FuncFormatter(lambda n, _: f"{n:,.0f}"))
    reads.legend(frameon=False, ncol=2, handlelength=1.4, loc="lower left",
                 bbox_to_anchor=(-.05, 1.01), columnspacing=1.1, fontsize=7.6)
    fig.subplots_adjust(left=.084, right=.984, bottom=.255, top=.84, wspace=.47)
    save(fig, "working_set", preview)


# Engine order, shape and hatch stay fixed across both clients.
ENGINES = [
    ("upstream", "RocksDB", "#aa5725", "s", "//"),
    ("remix", "RemixDB", "#8578a4", "^", ".."),
    ("disco", "DiscoDB", "#4076a7", "D", r"\\"),
    ("route", "RouteLSM", ROUTE, "o", ""),
]


def checked_pairs(rows, count, operations):
    if (len(rows) != count or len({r["load"] for r in rows}) != count or
            len({r["read"] for r in rows}) != count):
        raise ValueError("Missing or duplicate loads or read seeds")
    for row in rows:
        if int(row["ops"]) != operations:
            raise ValueError("Unexpected request count")
        for engine, *_ in ENGINES:
            if float(row[engine + "_qps"]) <= 0:
                raise ValueError("Nonpositive rate")
            if engine != "route" and not math.isclose(float(row["route_" + engine]),
                    float(row["route_qps"]) / float(row[engine + "_qps"])):
                raise ValueError("Unmatched engine rates")
    return rows


def engine_panels(groups, labels, preview, name, mixed=False):
    """Show rates and each type of operation latency on independent linear axes."""
    if mixed:
        panels = [
            (groups, labels, "_qps", 1e6, "(a) Throughput (M txns/s) ↑", [0, 2, 4, 6], 6.7),
            (groups, ["C", "B", "A"], "_p99_us", 1, "(b) Read P99 (µs) ↓", [0, 4, 8, 12], 13),
            (groups[1:], ["B", "A"], "_update_p99_us", 1,
             "(c) Update P99 (µs) ↓", [0, 10, 20, 30, 40], 40)]
    else:
        panels = [
            (groups, labels, "_qps", 1e6, "(a) Throughput (M Gets/s) ↑", [0, 4, 8, 12, 16], 17.5),
            (groups, labels, "_p99_us", 1, "(b) Read P99 (µs) ↓", [0, 1, 2, 3, 4, 5], 5.1)]
    fig, axes = plt.subplots(1, len(panels), figsize=(7.02, 1.72),
                            gridspec_kw={"width_ratios": [1.45, 1.08, .91] if mixed else [1, 1]})
    fig.subplots_adjust(left=.038, right=.994, top=.76, bottom=.208, wspace=.217 if mixed else .155)
    legend = [Patch(facecolor=color, edgecolor="white", hatch=hatch, label=label)
              for _, label, color, _, hatch in ENGINES]
    if mixed:
        legend.append(Line2D([], [], color="#17191b", lw=1.4, label="Through drain"))
    fig.legend(handles=legend, ncol=len(legend), loc="center",
               bbox_to_anchor=(.5, .946), borderaxespad=0, borderpad=0,
               handlelength=1.38, handletextpad=.38, columnspacing=1.45, frameon=False, fontsize=8.3)
    for ax, (data, ticks, suffix, unit, title, levels, top) in zip(axes, panels):
        for i, (engine, _, color, _, hatch) in enumerate(ENGINES):
            xs = [j + (i-1.5)*.204 for j in range(len(data))]
            vals = [summarize([float(r[engine+suffix])/unit for r in rows]) for rows in data]
            med, low, high = zip(*vals)
            if min(low) <= 0 or max(high) >= top:
                raise ValueError("Invalid or clipped data")
            ax.bar(xs, med, width=.196, color=color, edgecolor="white", linewidth=.4,
                   hatch=hatch, zorder=2)
            ax.errorbar(xs, med, yerr=[[c-l for c,l in zip(med,low)],
                                      [h-c for c,h in zip(med,high)]], fmt="none",
                        ecolor="#19252c", elinewidth=.83, capsize=1.5, capthick=.77, zorder=4)
            if mixed and ax is axes[0]:
                for center, rows in zip(xs[1:], groups[1:]):
                    y = median(float(r[engine+"_drained_qps"]) for r in rows) / 1e6
                    ax.hlines(y, center-.091, center+.091, color="white", lw=2.7, zorder=5)
                    ax.hlines(y, center-.091, center+.091, color="#151b1f", lw=1.18, zorder=6)
        guides(ax)
        ax.set_xticks(range(len(ticks)), ticks, fontsize=8)
        ax.set_xlim(-.52, len(ticks)-.48)
        ax.set_yticks(levels)
        ax.set_ylim(0, top)
        ax.tick_params(axis="x", length=0, pad=2)
        ax.tick_params(axis="y", length=2.3, width=.6, pad=2, labelsize=8)
        for x in range(1, len(ticks)):
            ax.axvline(x-.5, color="#d9dfe1", lw=.5, zorder=0)
        ax.set_xlabel(title, labelpad=2.5)
    for x, g in enumerate(groups):
        ratio = median(float(r["route_disco"]) for r in g)
        axes[0].text(x, 1.03, f"{ratio:.2f}×", transform=axes[0].get_xaxis_transform(),
                     ha="center", va="bottom", fontsize=8.1, weight="bold", color="#20343e")
    save(fig, name, preview)


def dbbench(preview):
    rows = load(DATA.parent / "dbbench/pairs.csv")
    misses = [0, 10, 50, 90]
    labels = [str(m) + "%" for m in misses]
    groups = [checked_pairs([r for r in rows if int(r["miss"]) == m], 4, 16_000_000) for m in misses]
    if any(abs(1-int(r["found"])/int(r["ops"])-int(r["miss"])/100) > .001 for r in rows):
        raise ValueError("Observed mix differs from requested domain")
    if any({(r["load"], r["read"]) for r in g} !=
           {(r["load"], r["read"]) for r in groups[0]} for g in groups):
        raise ValueError("Miss sweep is unpaired")
    engine_panels(groups, labels, preview, "dbbench_peers")


def ycsb(preview):
    c = checked_pairs(load(DATA.parent / "peers/pairs.csv"), 4, 16_000_000)
    updates = load(DATA.parent / "peers/mixed/pairs.csv")
    b, a = [checked_pairs([r for r in updates if r["workload"] == k], 4, n)
            for k, n in [("B", 8_388_608), ("A", 4_194_304)]]
    engine_panels([c,b,a], ["C (0%)", "B (5%)", "A (50%)"], preview, "ycsb_peers", mixed=True)


def write_buffer(preview):
    rows = load(DATA.parent / "ycsb/buffer/results/windows.csv")
    fig, axes = plt.subplots(1, 2, figsize=(7.02, 1.96))
    seeds = sorted({r["load_seed"] for r in rows})
    if len(rows) != 12 or len(seeds) != 3:
        raise ValueError("Incomplete paired buffer experiment")
    for i, (engine, label, color, marker) in enumerate([
            ("route", "RouteLSM", ROUTE, "o"), ("upstream", "RocksDB", ROCKS, "s")]):
        for n, seed in enumerate(seeds):
            block = [r for r in rows if r["load_seed"] == seed]
            if len({r["trace_sha256"] for r in block}) != 1:
                raise ValueError("Workload mismatch")
            arm = sorted([r for r in block if r["engine"] == engine],
                         key=lambda r: int(r["write_buffer_mib"]))
            if [int(r["write_buffer_mib"]) for r in arm] != [4, 16]:
                raise ValueError("Missing matched buffer")
            for ax, metric in zip(axes, ["qps", "inclusive_qps"]):
                rates = [float(r[metric]) / 1e6 for r in arm]
                ax.plot([3*i, 3*i+1.6], rates, color=color, marker=marker, ms=4.3,
                        mfc="white" if n == 1 else color, ls=["-", "--", ":"][n],
                        lw=1.2, mew=.85, zorder=3)
    for ax, title in zip(axes, ["Foreground", "Including flush and drain"]):
        guides(ax)
        ax.axvline(2.3, color="#bbbfc1", lw=.6, ls=":")
        ax.set_xticks([0, 1.6, 3, 4.6], ["4", "16", "4", "16"])
        ax.set_xlim(-.55, 5.15)
        ax.set_yticks([0, .5, 1, 1.5, 2])
        ax.set_ylim(0, 2.05)
        ax.set_title(title, fontsize=8.6, pad=5)
        for x, label in [(0.8, "RouteLSM"), (3.8, "RocksDB")]:
            ax.text(x, -.245, label, ha="center", transform=ax.get_xaxis_transform(), fontsize=8)
    axes[0].set_ylabel("Throughput (M txns/s)")
    fig.subplots_adjust(left=.084, right=.99, top=.86, bottom=.265, wspace=.18)
    save(fig, "ycsb_buffer", preview)



COMPACT = {
    "font.size": 7.3, "axes.labelsize": 7.4, "axes.titlesize": 7.5,
    "lines.markersize": 3.5, "lines.linewidth": 1.12, "legend.fontsize": 7.0,
    "xtick.major.pad": 2.1, "ytick.major.pad": 2,
}


@plt.rc_context(COMPACT)
def probe_cost(preview):
    """Two related sweeps in one column, with a shared ratio scale."""
    c = json.loads((FIGURES / "results_data.json").read_text())["candidate"]
    fig, axes = plt.subplots(1, 2, figsize=(3.38, 1.78), sharey=True)
    for ax in axes:
        guides(ax)
        ax.set_ylim(.88, 2.26)
        ax.set_yticks([1, 1.3, 1.6, 1.9, 2.2])
        ax.axhline(1, color="#555", lw=.65, ls="--")
        ax.tick_params(length=2.2)
    lines = [(ROUTE, "o", "-"), ("#486baa", "^", "--"),
             (ROCKS, "s", "-."), ("#746881", "D", ":")]
    for (color, marker, style), key, label, n in zip(
            lines, ["negative","oldest","bottom","newest"],
            ["Miss","Oldest","Bottom","Newest"], [8,4,2,1]):
        for ax, xs, series, title in [(axes[0],c["source_counts"],c["hit_position"][key],label),
                                     (axes[1],c["negative_percent"],c["negative_mix"][str(n)],str(n))]:
            ax.plot(xs, series["median"], marker=marker, color=color, ls=style, mfc="white",
                    mew=.8, zorder=4, label=title)
    axes[0].set(xlim=(.52,8.5), xticks=c["source_counts"], xlabel="Upper files",
                ylabel="Navigation / bypass")
    axes[1].set(xlim=(-6,96), xticks=c["negative_percent"], xlabel="Miss fraction (%)")
    axes[0].legend(loc="lower center", bbox_to_anchor=(.47,1.005), ncol=2, frameon=False,
                   handlelength=1.07, columnspacing=.55, handletextpad=.3, borderpad=.1,
                   borderaxespad=.2, labelspacing=.2)
    axes[1].legend(title="Upper files", loc="lower center", bbox_to_anchor=(.5,1.005),
                   ncol=4, frameon=False, handlelength=.95, handletextpad=.25,
                   columnspacing=.46, borderpad=.1, borderaxespad=.2, labelspacing=.2)
    fig.subplots_adjust(left=.156, right=.98, top=.79, bottom=.216, wspace=.16)
    save(fig, "probe_cost", preview)


@plt.rc_context(COMPACT)
def resources(preview):
    """Merge the native concurrency and memory sweeps, with log throughput for the 10M sweep."""
    small = load(DATA.parent/"tuning/results/uniform_threads_pairs.csv")
    large = load(DATA.parent/"memory/pairs.csv")
    fig, axes = plt.subplots(1, 3, figsize=(6.98, 1.60))
    for i, (ax, data, key, ticks, metric, unit, title, xlabel) in enumerate(zip(
            axes, [small,large,large], ["threads","budget_mib","budget_mib"],
            [[1,4,8,16],[1024,2048,3072,4096],[1024,2048,3072,4096]],
            ["qps","qps","bytes_per_get"], [1e6,1e6,1024],
            ["(a) 1M keys, 256 MiB", "(b) 10M keys, 8 threads", "(c) 10M keys, 8 threads"],
            ["Read threads","Memory limit (GiB)","Memory limit (GiB)"])):
        xs = ticks if i == 0 else [1,2,3,4]
        for engine, label, color, marker, shift in [
                ("route","RouteLSM",ROUTE,"o",-.055),("upstream","RocksDB",ROCKS,"s",.055)]:
            values = []
            for t in ticks:
                subset = [r for r in data if int(r[key])==t]
                if len(subset)!=3 or len({r["load"] for r in subset})!=3:
                    raise ValueError("Expected three independent loads per point")
                values.append(summarize([float(r[engine+"_"+metric])/unit for r in subset]))
            interval(ax,[x+shift*(5 if i==0 else 1) for x in xs],values,color,marker,label)
        ax.set_title(title, pad=4)
        ax.set_xlabel(xlabel, labelpad=2)
        ax.set_xticks(xs)
        ax.set_xlim((.14,16.94) if i==0 else (.8,4.2))
        if i == 1:
            # The two smaller budgets would otherwise collapse onto the axis.
            from matplotlib.ticker import NullLocator
            ax.set_yscale("log")
            ax.set_ylim(.036, 3.4)
            ax.set_yticks([.05,.1,.5,1,2.5], ["0.05","0.1","0.5","1","2.5"])
            ax.yaxis.set_minor_locator(NullLocator())
        else:
            ax.set_ylim(bottom=0 if i==0 else -.22)
            ax.yaxis.set_major_locator(MaxNLocator(nbins=4, integer=True))
        ax.set_ylabel(["M Gets/s", "M Gets/s (log)", "KiB read / Get"][i], labelpad=1.5)
        guides(ax)
    ax = axes[0]
    handles, labels = ax.get_legend_handles_labels()
    ax.legend([h.lines[0] for h in handles], labels, frameon=False,loc="upper left",borderaxespad=.12, labelspacing=.12,
                   handlelength=1.3,handletextpad=.4)
    fig.subplots_adjust(left=.055, right=.99, top=.85, bottom=.24, wspace=.43)
    save(fig, "read_resources", preview)


@plt.rc_context({**COMPACT, "font.size": 7.8, "axes.labelsize": 8.2, "legend.fontsize": 7.7})
def navigation(preview):
    """Separate natural-layout paired ratios from controlled overlap sweeps."""
    uniform = load(DATA / "dbbench_ablation.csv")
    groups = [[r for r in uniform if r["workload"] == "hit"],
              load(DATA / "ycsb_ablation.csv"),
              [r for r in uniform if r["workload"] == "miss90"]]
    for rows, seed in zip(groups, ["load_seed", "seed", "load_seed"]):
        if len(rows) != 3 or len({r[seed] for r in rows}) != 3:
            raise ValueError("Expected three paired measurements per group")
    data = json.loads((FIGURES / "results_data.json").read_text())["candidate"]
    fig, axes = plt.subplots(1, 3, figsize=(7.05, 1.65),
                             gridspec_kw={"width_ratios": [1.07, 1, 1]})
    for ax in axes:
        guides(ax)
        ax.tick_params(length=2, pad=2)
        ax.axhline(1, color="#3e4448", lw=.78, ls=(0, (3, 2)), zorder=1)
    on, position, mixes = axes
    for i, (field, color, marker, label) in enumerate([
            ("source_d0", ROCKS, "s", "Off"), ("source_d1", ROUTE, "o", "On")]):
        ratios = [summarize([float(r[field]) for r in g]) for g in groups]
        xs = [x + (i - .5) * .22 for x in range(len(groups))]
        on.errorbar(xs, [m for m, _, _ in ratios], fmt=marker, color=color,
                    yerr=[[m - a for m, a, _ in ratios], [b - m for m, _, b in ratios]],
                    capsize=2.4, elinewidth=1, markeredgewidth=.95, markersize=4.5,
                    markerfacecolor=color if i else "white", zorder=4, label=label)
    on.set(ylim=(.94, 1.49), yticks=[1, 1.1, 1.2, 1.3, 1.4], xlim=(-.47, 2.47))
    on.set_xticks([0, 1, 2], ["Hits", "YCSB C", "90% misses"])
    on.set_ylabel("Speedup (×)", labelpad=1.8)
    on.set_xlabel("(a) Natural layouts", labelpad=2.7)
    legend = dict(loc="lower center", bbox_to_anchor=(.5, 1.015), frameon=False,
                  handlelength=1.2, handletextpad=.32, columnspacing=.8, borderpad=.1,
                  borderaxespad=.12, labelspacing=.19, title_fontsize=7.7)
    on.legend(title="In-file shortcut", ncol=2, **legend)
    for color, marker, style, key, label, count in [
            (ROUTE, "o", "-", "negative", "Absent", 8),
            ("#486baa", "^", "--", "oldest", "Oldest", 4),
            (ROCKS, "+", "-.", "bottom", "Bottom", 2),
            ("#746881", "D", ":", "newest", "Newest", 1)]:
        for ax, xs, series, title in [
                (position, data["source_counts"], data["hit_position"][key], label),
                (mixes, data["negative_percent"], data["negative_mix"][str(count)], str(count))]:
            ys = series["median"]
            if len(ys) != len(xs) or min(ys) <= 0:
                raise ValueError(f"Invalid series for {title}")
            ax.plot(xs, ys, marker=marker, color=color, ls=style, mfc="white",
                    mew=.9, ms=4.1 if marker == "^" else 3.6, zorder=4, label=title)
    position.set(ylim=(.87, 2.25), yticks=[1, 1.3, 1.6, 1.9, 2.2],
                 xlim=(.5, 8.5), xticks=data["source_counts"])
    mixes.set(ylim=(.93, 1.75), yticks=[1, 1.2, 1.4, 1.6],
              xlim=(-6, 96), xticks=data["negative_percent"])
    position.set_xlabel("(b) Overlapping files", labelpad=2.7)
    mixes.set_xlabel("(c) Absent keys (%)", labelpad=2.7)
    position.legend(ncol=2, **legend)
    mixes.legend(title="Overlapping files", ncol=4, **{**legend, "columnspacing": .6})
    fig.subplots_adjust(left=.074, right=.986, top=.778, bottom=.228, wspace=.29)
    save(fig, "navigation", preview)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("plot", choices=["paths", "threads", "memory", "dbbench", "ycsb", "buffer", "probes", "navigation", "resources", "all"], default="all", nargs="?")
    parser.add_argument("--preview", type=Path)
    parser.add_argument("--check", action="store_true", help="Check regenerated PDFs without changing them")
    args = parser.parse_args()
    CHECK = args.check
    if args.plot in ("paths", "all"):
        source_positions(args.preview)
    if args.plot in ("threads", "all"):
        concurrency(args.preview)
    if args.plot in ("memory", "all"):
        boundary(args.preview)

    if args.plot in ("dbbench", "all"):
        dbbench(args.preview)
    if args.plot in ("ycsb", "all"):
        ycsb(args.preview)
    if args.plot in ("buffer", "all"):
        write_buffer(args.preview)
    if args.plot in ("probes", "all"):
        probe_cost(args.preview)
    if args.plot in ("navigation", "all"):
        navigation(args.preview)
    if args.plot in ("resources", "all"):
        resources(args.preview)

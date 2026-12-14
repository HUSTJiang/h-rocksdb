#!/usr/bin/env python3
"""Reproduce the motivation panel and two supporting plots.

Run with Python 3, Matplotlib and NumPy. All plotted measurements are in
results_data.json; no raw experiment logs or debugging registry are needed.
PDFs use embedded TrueType fonts. SVG text remains editable.
"""
from __future__ import annotations

import argparse
import io
import json
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.ticker import FuncFormatter, NullLocator
import numpy as np


CHECK = False
ROOT = Path(__file__).resolve().parent
DATA = json.loads((ROOT / "results_data.json").read_text())
BLUE = "#164B78"
TEAL = "#16877D"
ORANGE = "#D97925"
GRAY = "#727E8B"
LIGHT_GRAY = "#B9C2CC"
INK = "#253242"
GRID = "#E5E9EE"

plt.rcParams.update({
    "font.family": "DejaVu Sans",
    "font.size": 8,
    "axes.titlesize": 8.5,
    "axes.labelsize": 8,
    "xtick.labelsize": 7.5,
    "ytick.labelsize": 7.5,
    "legend.fontsize": 7.5,
    "axes.titleweight": "normal",
    "axes.labelcolor": INK,
    "text.color": INK,
    "xtick.color": INK,
    "ytick.color": INK,
    "axes.edgecolor": "#9DA7B1",
    "axes.linewidth": .6,
    "xtick.major.width": .6,
    "ytick.major.width": .6,
    "xtick.major.size": 2.5,
    "ytick.major.size": 2.5,
    "axes.spines.top": False,
    "axes.spines.right": False,
    "pdf.fonttype": 42,
    "ps.fonttype": 42,
    "svg.fonttype": "none",
    "svg.hashsalt": "RouteLSM-v2",
    "figure.facecolor": "white",
    "axes.facecolor": "white",
    "savefig.facecolor": "white",
    "lines.linewidth": 1.35,
    "lines.markersize": 3.5,
})


def style(ax, *, baseline=True):
    ax.set_axisbelow(True)
    ax.grid(axis="y", color=GRID, linewidth=.5)
    ax.tick_params(pad=2.5)
    if baseline:
        ax.axhline(1, color=GRAY, linewidth=.7, dashes=(3, 2), zorder=1)


def known_ranges(ax, xs, series, color, *, horizontal=False):
    """Draw only explicitly supplied asymmetric min/max ranges."""
    for x, med, lo, hi in zip(xs, series["median"], series["min"], series["max"]):
        if lo is None or hi is None:
            continue
        assert lo <= med <= hi
        err = np.asarray([[med - lo], [hi - med]])
        options = dict(fmt="none", ecolor=color, elinewidth=.8,
                       capsize=2, capthick=.7, zorder=3)
        if horizontal:
            ax.errorbar(med, x, xerr=err, **options)
        else:
            ax.errorbar(x, med, yerr=err, **options)


def save(fig, name):
    pdf, svg = io.BytesIO(), io.BytesIO()
    fig.savefig(pdf, format="pdf", metadata={
        "Title": name.replace("_", " "),
        "Creator": "RouteLSM make_results.py / Matplotlib",
        "CreationDate": None,
        "ModDate": None,
    })
    fig.savefig(svg, format="svg", metadata={"Date": None})
    for ext, data in (("pdf",pdf), ("svg",svg)):
        path = ROOT/f"{name}.{ext}"
        if CHECK:
            if path.read_bytes() != data.getvalue():
                raise ValueError(f"{path.name} differs from the results file")
        else:
            path.write_bytes(data.getvalue())
    plt.close(fig)


def candidate_navigation():
    d = DATA["candidate"]
    fig, axes = plt.subplots(1, 2, figsize=(7, 2.8))
    fig.subplots_adjust(left=.076, right=.985, bottom=.205, top=.86, wspace=.30)
    ax = axes[0]
    style(ax)
    specs = [
        ("negative", "Negative", BLUE, "o"),
        ("oldest", "Oldest hit", TEAL, "^"),
        ("bottom", "Bottom hit", ORANGE, "s"),
        ("newest", "Newest hit", GRAY, "D"),
    ]
    for key, label, color, marker in specs:
        v = d["hit_position"][key]
        ax.plot(d["source_counts"], v["median"], marker=marker, color=color,
                label=label, zorder=4)
        # Show medians consistently at every P1 point; the paper reports
        # supplied highlighted ranges in text rather than selectively here.
    ax.set(xlim=(.65, 8.8), ylim=(.86, 2.31),
           xticks=d["source_counts"], yticks=[1, 1.25, 1.5, 1.75, 2, 2.25],
           xlabel="Upper sources", ylabel="Throughput ratio")
    ax.set_title("(a) Sources and hit position", loc="left", pad=7)
    ax.legend(loc="upper left", ncol=2, frameon=False, handlelength=1.45,
              columnspacing=.8, handletextpad=.4, borderaxespad=.3)
    ax.annotate("2.162", (8, d["hit_position"]["negative"]["median"][-1]),
                xytext=(0, 8), textcoords="offset points", ha="center",
                color=BLUE, fontsize=8)
    ax.annotate("1.217", (8, d["hit_position"]["oldest"]["median"][-1]),
                xytext=(5.5, 1.39), textcoords="data", color=TEAL, fontsize=7.5,
                arrowprops=dict(arrowstyle="-", color=TEAL, lw=.55))
    ax.annotate("1.199", (8, d["hit_position"]["bottom"]["median"][-1]),
                xytext=(5.65, 1.075), textcoords="data", color=ORANGE, fontsize=7.5,
                arrowprops=dict(arrowstyle="-", color=ORANGE, lw=.55))
    ax.annotate("0.967", (8, d["hit_position"]["newest"]["median"][-1]),
                xytext=(0, -10), textcoords="offset points", ha="center",
                color=GRAY, fontsize=7.5)

    ax = axes[1]
    style(ax)
    for n, color, marker in [(1, GRAY, "D"), (2, ORANGE, "s"),
                             (4, TEAL, "^"), (8, BLUE, "o")]:
        v = d["negative_mix"][str(n)]
        ax.plot(d["negative_percent"], v["median"], marker=marker, color=color,
                label=f"{n} source" + ("s" if n != 1 else ""), zorder=4)
    ax.set(xlim=(-4, 96), ylim=(.95, 1.8), xticks=d["negative_percent"],
           yticks=[1, 1.2, 1.4, 1.6, 1.8], xlabel="Negative requests (%)",
           ylabel="Throughput ratio")
    ax.set_title("(b) Negative-query fraction", loc="left", pad=7)
    ax.legend(loc="upper left", ncol=2, frameon=False, handlelength=1.45,
              columnspacing=.8, handletextpad=.4, borderaxespad=.3)
    ax.annotate("1.689", (90, d["negative_mix"]["8"]["median"][-1]),
                xytext=(-3, 8), textcoords="offset points", ha="center",
                color=BLUE, fontsize=8)
    save(fig, "candidate_navigation")


def concurrent_update():
    d = DATA["concurrent"]
    fig, axes = plt.subplots(1, 3, figsize=(7, 2.85))
    fig.subplots_adjust(left=.072, right=.985, bottom=.245, top=.84, wspace=.44)
    ax = axes[0]
    style(ax, baseline=False)
    ax.grid(False)
    ax.axvline(1, color=GRAY, linewidth=.7, dashes=(3, 2), zorder=1)
    center = d["center"]
    ypos = [3, 2, 1, 0]
    for i, (y, color) in enumerate(zip(ypos, [GRAY, TEAL, ORANGE, BLUE])):
        v = center["median"][i]
        single = {k: [center[k][i]] for k in ["median", "min", "max"]}
        known_ranges(ax, [y], single, color, horizontal=True)
        ax.plot(v, y, "o", color=color, markersize=4, zorder=4)
        ax.annotate(f"{v:.3f}", (v, y), xytext=(0, 6), textcoords="offset points",
                    ha="center", color=color, fontsize=7.5)
    ax.set(xlim=(.985, 1.145), ylim=(-.5, 3.55),
           xticks=[1, 1.05, 1.1], yticks=ypos, yticklabels=center["labels"],
           xlabel="Throughput ratio")
    ax.set_title("(a) 16k writes/s", loc="left", pad=7)

    ax = axes[1]
    style(ax)
    x = d["write_rate_k_per_s"]
    v = d["both_over_neither"]
    ax.plot(x, v["median"], color=BLUE, marker="o", zorder=4)
    known_ranges(ax, x, v, BLUE)
    ax.set(xlim=(5.5, 34.5), ylim=(.99, 1.178), xticks=x,
           yticks=[1, 1.05, 1.1, 1.15], xlabel="Write rate (k/s)", ylabel="QPS ratio")
    ax.set_title("(b) Write pressure", loc="left", pad=7)
    ax.annotate("1.147", (32, v["median"][-1]), xytext=(-2, 7),
                textcoords="offset points", ha="center", fontsize=7.5, color=BLUE)
    pos = ax.get_position()
    fig.text((pos.x0 + pos.x1) / 2, .035, "Both: 291 / 281 / 266 kGet/s",
             ha="center", va="bottom", fontsize=7.5, color=GRAY)

    ax = axes[2]
    style(ax)
    ax.plot(x, d["reader_cpu_per_get_ratio"], color=TEAL, marker="^",
            label="Reader CPU/Get", zorder=4)
    ax.plot(x, d["process_cpu_ratio"], color=ORANGE, marker="s",
            label="Process CPU", zorder=4)
    ax.set(xlim=(5.5, 34.5), ylim=(.84, 1.06), xticks=x,
           yticks=[.85, .9, .95, 1, 1.05], xlabel="Write rate (k/s)",
           ylabel="CPU ratio")
    ax.set_title("(c) CPU cost", loc="left", pad=7)
    ax.legend(loc="center left", bbox_to_anchor=(.01, .57), frameon=False,
              handlelength=1.4, handletextpad=.4, borderaxespad=0)
    save(fig, "concurrent_update")


def motivation_cost():
    d = DATA["motivation"]
    fig, axes = plt.subplots(1, 2, figsize=(7.02, 2.05))
    fig.subplots_adjust(left=.071, right=.985, bottom=.226, top=.849, wspace=.296)
    ax = axes[0]
    style(ax, baseline=False)
    active = "#006c70"
    costs = d["negative_eight_sources"]
    norm = [costs["candidate_attempts_per_Get"]["on"] / costs["candidate_attempts_per_Get"]["off"],
            costs["reader_CPU_per_Get_ratio"]["on"],
            costs["logical_DATA_requests_per_Get"]["on"] / costs["logical_DATA_requests_per_Get"]["off"]]
    x = np.arange(3)
    width = .31
    ax.bar(x - .175, [1, 1, 1], width, color="#a6b5be", edgecolor="white", hatch="//", label="Off", zorder=3)
    ax.bar(x + .175, norm, width, color=active, label="On", zorder=3)
    for xi, val in zip(x + .175, norm):
        ax.text(xi, val + .027, f"{val:.3f}", color=active, ha="center", va="bottom", fontsize=7.5)
    ax.set(xlim=(-.62, 2.62), ylim=(0, 1.32), xticks=x,
           xticklabels=["Files tried", "Reader CPU", "Data blocks"],
           yticks=[0, .25, .5, .75, 1], ylabel="Cost / Get (off = 1)")
    ax.set_title("(a) Misses with eight upper files", loc="left", pad=4)
    ax.legend(loc="upper left", ncol=2, frameon=False, handlelength=1.1,
              handletextpad=.4, borderaxespad=.2)

    ax = axes[1]
    style(ax, baseline=False)
    p = d["precision"]
    ax.set_xscale("log")
    ax.scatter(p["class_bytes_per_key"], p["class_first_source_percent"],
               s=20, color=active, marker="o", label="Class projection", zorder=4)
    refs = p["references"]
    ax.scatter([refs[0]["bytes_per_key"]], [refs[0]["first_source_percent"]],
               s=24, color=BLUE, marker="s", label="Full-key array", zorder=4)
    ax.scatter([refs[1]["bytes_per_key"]], [refs[1]["first_source_percent"]],
               s=24, color=ORANGE, marker="D", label="Full-key hash", zorder=4)
    positions = [(1.04, 73.4), (1.63, 88.6), (.72, 96.65), (2.26, 101.25)]
    for b, x0, y0, pos in zip(p["class_bits"], p["class_bytes_per_key"],
                              p["class_first_source_percent"], positions):
        ax.annotate(f"b={b}", (x0, y0), xytext=pos, textcoords="data",
                    fontsize=7.6, color=active,
                    arrowprops=dict(arrowstyle="-", color=active, lw=.52))
    ax.set(xlim=(.65, 50), ylim=(68, 106), xticks=[1, 2, 5, 10, 20, 40],
           yticks=[70, 80, 90, 100], xlabel="Bytes per upper key (log)",
           ylabel="First file correct (%)")
    ax.xaxis.set_major_formatter(FuncFormatter(lambda x, _: f"{x:g}"))
    ax.xaxis.set_minor_locator(NullLocator())
    ax.set_title("(b) Space and first-file accuracy", loc="left", pad=4)
    ax.legend(loc="lower right", frameon=False, handlelength=1.1,
              handletextpad=.4, borderaxespad=.3)
    save(fig, "motivation_cost")


def validate_data():
    def walk(value, path="$", n_ranges=None):
        if isinstance(value, dict):
            if all(k in value for k in ["median", "min", "max"]):
                assert len(value["median"]) == len(value["min"]) == len(value["max"]), path
                for med, lo, hi in zip(value["median"], value["min"], value["max"]):
                    assert (lo is None) == (hi is None), path
                    if lo is not None:
                        assert lo <= med <= hi, path
            for key, val in value.items():
                walk(val, path + "." + key)
        elif isinstance(value, list):
            for i, val in enumerate(value):
                walk(val, path + f"[{i}]")
    walk(DATA)
    assert DATA["candidate"]["hit_position"]["newest"]["median"][-1] == .967041
    assert DATA["concurrent"]["both_over_neither"]["median"][-1] == 1.147470
    assert "registry" not in json.dumps(DATA)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true")
    CHECK = parser.parse_args().check
    validate_data()
    candidate_navigation()
    concurrent_update()
    motivation_cost()
    print("Verified" if CHECK else "Created", "three vector PDFs and three editable-text SVGs.")

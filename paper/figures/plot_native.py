"""Regenerate the native db_bench figure and the five-row numerical supplement.

Check the per-engine measurements against the archived seed pairs before
plotting. The original 10M run and the later 1 GiB repetition use independent
seeds. Only the two repeated 10M conditions are paired across memory budgets.
"""
import argparse
import csv
import io
import json
import math
from pathlib import Path
from statistics import median

import matplotlib
matplotlib.use("Agg")
from matplotlib import pyplot as plt
from matplotlib.patches import Patch

HERE = Path(__file__).resolve().parent
EX = HERE.parent / "experiments"
TUNING = EX / "tuning/results"
DATA = EX / "data"
ROUTE, ROCKS, INK = "#006c70", "#aa5725", "#243338"
ENGINES = ("route", "upstream")


def require(ok, message):
    if not ok:
        raise ValueError(message)


def read(path):
    with path.open(newline="") as stream:
        return list(csv.DictReader(stream))


def aggregate(campaign, workload, budget, windows, pairs):
    small = campaign == "confirmation"
    n, width, ops, count = ((1_000_000, 80, 16_000_000, 5) if small else
                            (10_000_000, 256, 3_200_000, 3))
    common = dict(records=n, value_bytes=width, budget_mib=budget, threads=8,
                  workload=workload, operations=ops)
    cache = (0, 64 if workload == "miss90" else 0)
    restart = (4, 4 if small else 16)
    if campaign == "original":
        protocol = json.loads((DATA / "large_protocol.json").read_text())
        require((protocol["records"], protocol["value_bytes"], protocol["memory_mib"],
                 protocol["workers"], protocol["gets"]) == (n, width, budget, 8, ops),
                "original experiment shape")
        for i, engine in enumerate(ENGINES):
            flags = protocol["engines"][engine]["flags"]
            require(int(flags["cache_size"]) == 0 and int(flags["block_restart_interval"]) == restart[i]
                    and int(flags["read_random_exp_range"]) == 0, "original reader settings")
        require({tuple(s) for s in protocol["seeds"]} ==
                {(int(r["load"]), int(r["read"])) for r in pairs}, "original seeds")
    else:
        fields = dict(common, stage="confirm" if small else "large_memory")

        def match(row):
            return all(row[key] == str(value) for key, value in fields.items())

        windows = list(filter(match, windows))
        pairs = list(filter(match, pairs))

    samples = {(r["load"], r["read"], r["engine"]): r for r in windows}
    seeds = {(row["load"], row["read"]) for row in pairs}
    require(len(seeds) == len(pairs) == len({k[0] for k in seeds}) == count, "incomplete seed set")
    require(len(samples) == len(windows) == 2 * count, "incomplete engine windows")
    ratios = []
    for pair in pairs:
        rates = []
        for i, engine in enumerate(ENGINES):
            row = samples[pair["load"], pair["read"], engine]
            if campaign == "original":
                require(int(row["records"]) == n and int(row["gets"]) == int(pair["gets"]) == ops,
                        "original window")
            else:
                for k, v in (("cache_mib", cache[i]), ("restart", restart[i])):
                    require(int(row[k]) == int(pair[engine + "_" + k]) == v, "reader settings")
                hits = int(row["found"])
                require(hits == int(pair["found"]) and (hits == ops if workload == "hit" else
                        abs(hits / ops - .1) < .001), "hit count")
            for key in ("qps", "p99_us"):
                require(float(row[key]) == float(pair[engine + "_" + key]) > 0, "pair mismatch")
            rates.append(int(row["qps"]))
        ratio = rates[0] / rates[1]
        require(math.isclose(ratio, float(pair["ratio"]), rel_tol=1e-12), "paired throughput ratio")
        ratios.append(ratio)

    result = dict(campaign=campaign, **common, pairs=count)
    ranges = {}
    for engine in ENGINES:
        group = [row for row in windows if row["engine"] == engine]
        result[engine + "_qps"] = median(int(r["qps"]) for r in group)
        result[engine + "_p99_us"] = median(float(r["p99_us"]) for r in group)
        for field in ("qps", "p99_us"):
            values = [float(r[field]) for r in group]
            ranges[engine + "_" + field] = (min(values), max(values))
    result.update(ratio=median(ratios), min_ratio=min(ratios), max_ratio=max(ratios))
    return result, seeds, ranges


def summaries():
    windows = read(TUNING / "all_windows.csv")
    confirmed = read(TUNING / "confirmation_pairs.csv")
    repeats = read(TUNING / "large_memory_pairs.csv")
    groups = [aggregate("confirmation", w, 256, windows, confirmed) for w in ("hit", "miss90")]
    groups.append(aggregate("original", "hit", 1024, read(DATA / "large_windows.csv"),
                            read(DATA / "large_dbbench.csv")))
    groups.extend(aggregate("repeat", "hit", b, windows, repeats) for b in (1024, 4096))
    require(groups[0][1] == groups[1][1] and groups[3][1] == groups[4][1] and
            groups[2][1].isdisjoint(groups[3][1]), "campaign pairing")
    return [row for row, _, _ in groups], [limits for _, _, limits in groups]


def csv_bytes(rows):
    stream = io.StringIO()
    writer = csv.DictWriter(stream, fieldnames=rows[0], lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
    return stream.getvalue().encode()


def figure(rows, ranges):
    """Use independent axes and the same five conditions in every panel."""
    plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 8,
                         "axes.spines.right": False, "axes.spines.top": False,
                         "axes.linewidth": .6, "axes.edgecolor": "#465157",
                         "text.color": INK, "xtick.color": INK, "ytick.color": INK,
                         "hatch.linewidth": .55, "pdf.fonttype": 42})
    fig, (ratio, rate, tail) = plt.subplots(1, 3, figsize=(7.02, 1.47))
    fig.subplots_adjust(left=.033, right=.994, bottom=.229, top=.789, wspace=.245)
    cases = "ABCDE"
    engines = [("upstream", "RocksDB", ROCKS, "//"), ("route", "RouteLSM", ROUTE, "")]
    fig.legend([Patch(facecolor=c, edgecolor="white", hatch=h) for _, _, c, h in engines],
               [n for _, n, _, _ in engines], ncol=2, loc="center left",
               bbox_to_anchor=(.002, .936), handlelength=1.35, handletextpad=.33,
               columnspacing=.88, borderaxespad=0, borderpad=0, frameon=False)
    for x, text in ((.252, "1M, 256 MiB"), (.379, "A  Hits"), (.45, "B  90% misses"),
                    (.601, "10M, hits"), (.704, "C  1 GiB"),
                    (.797, "D  1 GiB†"), (.90, "E  4 GiB†")):
        fig.text(x, .936, text, ha="left", va="center",
                 weight="bold" if text[0] == "1" else "normal")
    for x in (.234, .584):
        fig.add_artist(plt.Line2D([x, x], [.891, .981], transform=fig.transFigure,
                                  lw=.6, color="#a9b3b6"))

    def whiskers(ax, xs, centers, lows, highs):
        ax.errorbar(xs, centers, yerr=[[m-l for m,l in zip(centers,lows)],
                                       [h-m for m,h in zip(centers,highs)]],
                    fmt="none", color="#172328", elinewidth=.85, capsize=2,
                    capthick=.8, zorder=4)

    for ax, title in ((ratio, "(a) RouteLSM / RocksDB (×) ↑"),
                      (rate, "(b) Throughput (M Gets/s, log) ↑"),
                      (tail, "(c) Read P99 (µs, log) ↓")):
        ax.set(xlim=(-.53, len(cases)-.47))
        ax.set_xticks(range(len(cases)), cases)
        ax.tick_params(axis="x", length=0, pad=2)
        ax.tick_params(axis="y", length=2.3, width=.6, pad=2)
        ax.set_xlabel(title, fontsize=8.4, labelpad=2.8)
        ax.set_axisbelow(True)
        ax.grid(axis="y", color="#d2d7d8", linewidth=.48)
        ax.axvline(1.5, color="#c2cacc", lw=.55, ls=(0, (2, 2)), zorder=0)

    mid, lo, hi = ([r[k] for r in rows] for k in ("ratio", "min_ratio", "max_ratio"))
    ratio.set_ylim(0, 3.1)
    ratio.set_yticks([0, 1, 2, 3])
    ratio.bar(range(5), mid, width=.63, color=ROUTE, zorder=2)
    ratio.axhline(1, color="#29373b", lw=.82, ls=(0, (3, 2)), zorder=1)
    whiskers(ratio, range(5), mid, lo, hi)
    for x, (v, top) in enumerate(zip(mid, hi)):
        ratio.annotate(f"{v:.3f}", (x, top), xytext=(0, 2.1 if x != 2 else 6), textcoords="offset points",
                       ha="center", va="bottom", fontsize=7.75, color=INK,
                       bbox=dict(boxstyle="square,pad=.035", fc="white", ec="none"))

    for ax, key, unit, ticks, upper in ((rate, "qps", 1e6, [.01, .1, 1, 10], 28),
                                         (tail, "p99_us", 1, [1, 10, 100, 1000], 1000)):
        floor = ticks[0]
        ax.set_yscale("log")
        ax.set_ylim(floor, upper)
        ax.set_yticks(ticks, [f"{t:g}" for t in ticks])
        ax.minorticks_off()
        for i, (engine, _, color, hatch) in enumerate(engines):
            field = engine + "_" + key
            xs = [j + (i - .5) * .356 for j in range(len(cases))]
            centers = [r[field]/unit for r in rows]
            lows, highs = zip(*[(l[field][0]/unit, l[field][1]/unit) for l in ranges])
            require(floor < min(lows) and max(highs) < upper, "clipped interval")
            ax.bar(xs, [v-floor for v in centers], bottom=floor, width=.34, color=color,
                   edgecolor="white", linewidth=.35, hatch=hatch, zorder=2)
            whiskers(ax, xs, centers, lows, highs)
    data = io.BytesIO()
    fig.savefig(data, format="pdf", metadata={"CreationDate": None, "ModDate": None,
                "Title": "Native db_bench with eight readers"})
    plt.close(fig)
    return data.getvalue()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true", help="Rebuild in memory and compare both artifacts")
    args = parser.parse_args()
    rows, ranges = summaries()
    for file, data in ((EX / "native_results.csv", csv_bytes(rows)),
                       (HERE / "dbbench_native.pdf", figure(rows, ranges))):
        if args.check:
            require(data == file.read_bytes(), f"{file.name} differs from the regenerated artifact")
            print("Verified", file.name)
        else:
            file.write_bytes(data)


if __name__ == "__main__":
    main()

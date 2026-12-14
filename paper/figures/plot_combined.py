"""Compare the fixed original and modified write paths at two lengths of YCSB B."""
import argparse
import csv
import io

from matplotlib.patches import Patch
from plot_matched import HERE, TEAL, metric, panels, plt, require, samples

PROFILES = [
    ("upstream_star", "RocksDB*", "#ad5423", ""),
    ("upstream_plus", "RocksDB+", "#a65022", "///"),
    ("remix", "RemixDB", "#8372a1", "..."),
    ("disco", "DiscoDB", "#386fa6", "\\\\"),
    ("route_star", "RouteLSM*", TEAL, ""),
    ("route_plus", "RouteLSM+", "#005c5f", "///"),
]
ORDER = ["B", "B4"]
DATA = HERE.parent / "experiments/combined/windows.csv"


def gather(rows, pilot=False, profiles=PROFILES):
    regular = [r for r in rows if r["task"] != "B4"]
    data = samples(regular, partial=pilot, profiles=profiles, buffered=False)
    longer = [dict(r, task="B") for r in rows if r["task"] == "B4"]
    # Use the same alignment and cardinality checks for the longer window.
    n = 1 if pilot else 6
    expected = {name for name, *_ in profiles}
    require(len(rows) == n*6*8 and len(longer) == n*6, "eight measurements per block")
    by_seed = {}
    for r in longer:
        slot = by_seed.setdefault((r["load"], r["read"]), {})
        require(r["arm"] not in slot, "reused trial")
        slot[r["arm"]] = r
    require(len(by_seed) == n and all(set(g) == expected for g in by_seed.values()), "long sets")
    data["B4"] = {a: [by_seed[k][a] for k in sorted(by_seed)] for a in expected}
    for t, ns in zip(ORDER, (8388608, 33554432), strict=True):
        for a in expected:
            group = data[t][a]
            require(len(group) == n and all(int(r["ops"]) == (262144 if pilot else ns) and
                    float(r["qps"]) >= float(r["inclusive_qps"]) > 0 for r in group), "B protocol")
    return data


def write_chart(data, profiles=PROFILES, spacing=1.65):
    fields = [("qps", "(a) Foreground (M txns/s) ↑"),
              ("inclusive_qps", "(b) Through drain (M txns/s) ↑"),
              ("update_p99", "(c) Update P99 (µs) ↓")]
    fig, axs = plt.subplots(1, 3, figsize=(7.02, 1.46))
    fig.subplots_adjust(left=.032, right=.998, top=.813, bottom=.267, wspace=.19)
    handles = [Patch(facecolor=c, edgecolor="white", hatch=h, label=l) for _, l, c, h in profiles]
    fig.legend(handles=handles, ncol=len(handles), loc="center", bbox_to_anchor=(.504, .939),
               frameon=False, handlelength=1.37, handletextpad=.35, columnspacing=spacing,
               borderpad=0, borderaxespad=0, fontsize=8.1)
    # Keep the two throughput panels on the same scale for a direct comparison.
    bounds = [max(metric(data, t, a, f)[2] for a, *_ in profiles for t in ORDER)
              for f, _ in fields]
    bounds[0] = bounds[1] = max(bounds[:2])
    for ax, (field, caption), upper in zip(axs, fields, bounds, strict=True):
        step = next(s for s in (.5, 1, 1.5, 2, 3, 5, 10, 15, 20, 30, 50, 100, 200, 500, 1000, 2000, 5000) if 4*s >= upper)
        top = 1.078*upper
        ax.set_xlim(-.5, 1.5)
        ax.set_ylim(0, top)
        ax.set_yticks([k*step for k in range(5) if k*step <= top])
        ax.set_xticks([0, 1], ["8.4M", "33.6M"])
        ax.tick_params(axis="x", length=0, pad=2)
        ax.tick_params(axis="y", length=2.2, width=.61, pad=1.8, labelsize=7.9)
        ax.set_axisbelow(True)
        ax.grid(axis="y", color="#d5dbdc", lw=.45)
        ax.axvline(.5, color="#d5dbdc", lw=.45, zorder=0)
        ax.set_xlabel(caption, labelpad=2.7, fontsize=8.3)
        for i, (a, _, c, h) in enumerate(profiles):
            xs = [j+(i-2.5)*.144 for j in range(2)]
            mid, lo, hi = zip(*(metric(data, t, a, field) for t in ORDER))
            ax.bar(xs, mid, width=.142, edgecolor="white", color=c,
                   hatch=h, linewidth=.39, zorder=2)
            ax.errorbar(xs, mid, yerr=[[v-a for v, a in zip(mid, lo)],
                                       [b-v for v, b in zip(mid, hi)]],
                        fmt="none", ecolor="#15242a", elinewidth=.7, capsize=1.5,
                        capthick=.7, zorder=3)
    return fig


def plots(data):
    yield "ycsb_updates", write_chart(data)
    for mixed, name in ((False, "dbbench_write_path"), (True, "ycsb_write_path")):
        yield name, panels(data, mixed, PROFILES, numerator="route_plus")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()
    with DATA.open(newline="") as f:
        data = gather(list(csv.DictReader(f)))
    for name, fig in plots(data):
        b = io.BytesIO()
        fig.savefig(b, format="pdf", metadata={"CreationDate": None, "ModDate": None})
        path = HERE/(name+".pdf")
        if args.check:
            require(path.read_bytes() == b.getvalue(), name)
        else:
            path.write_bytes(b.getvalue())
        plt.close(fig)


if __name__ == "__main__":
    main()

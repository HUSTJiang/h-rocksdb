"""Render the six D/E/F transaction latency distributions from matched raw logs."""
import re
from statistics import median

from report import HERE, read, require, summarize
import matplotlib
matplotlib.use("Agg")
from matplotlib import pyplot as plt
from matplotlib.ticker import NullLocator

ENGINES = [("upstream", "RocksDB", "#a64d1b", "--"), ("remix", "RemixDB", "#8579a6", ":"),
           ("disco", "DiscoDB", "#3f76aa", "-."), ("route", "RouteLSM", "#006c70", "-")]
LABELS = [("D", "Latest reads", "Inserts"), ("E", "Range scans", "Inserts"),
          ("F", "Point reads", "Read–modify–writes")]
MAX_US = 1000


def ccdf(logs, key):
    histograms = []
    for log in logs:
        line, = re.findall(rf"^{key} histogram (.*)$", log, re.M)
        histograms.append(dict(tuple(map(int, bin_.split(":"))) for bin_ in line.split()))
    totals = [sum(h.values()) for h in histograms]
    require(len(totals) == 4 and min(totals) > 0, "paired counts")
    # A histogram is constant between occupied thresholds in its integer domain.
    edges = sorted({1, MAX_US} | {us for h in histograms for us in h if 1 <= us <= MAX_US})
    remain = [total - h.get(0, 0) for h, total in zip(histograms, totals)]
    fractions = []
    for edge in edges:
        remain = [count - h.get(edge, 0) for count, h in zip(remain, histograms)]
        fractions.append(median(100. * n / total for n, total in zip(remain, totals)))
    return edges, fractions


def draw(data, destination):
    plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 8, "pdf.fonttype": 42,
                         "axes.spines.top": False, "axes.spines.right": False,
                         "axes.edgecolor": "#42464a"})
    fig, axs = plt.subplots(3, 2, figsize=(7.1, 6.1), sharex=True, sharey=True)
    for i, (mix, left, right) in enumerate(LABELS):
        for j, (title, name) in enumerate(((left, "read"), (right, "write"))):
            ax = axs[i, j]
            ax.set_xscale("log")
            ax.set_yscale("log")
            for engine, label, color, style in ENGINES:
                logs = [arm["run"] for arm in data if arm["cell"]["engine"] == engine
                        and arm["cell"]["workload"] == mix]
                xs, ys = ccdf(logs, name)
                # Only the zero endpoint is replaced and is below the visible region.
                ax.step(xs, [v or .001 for v in ys], where="post", color=color, label=label,
                        linestyle=style, linewidth=1.4)
            ax.set_xlim(1, MAX_US)
            ax.set_ylim(.01, 125)
            ax.set_xticks([1, 10, 100, MAX_US], ["1", "10", "100", "1,000"])
            ax.set_yticks([.01, .1, 1, 10, 100], ["0.01", "0.1", "1", "10", "100"])
            ax.yaxis.set_minor_locator(NullLocator())
            ax.set_title(f"YCSB {mix}   /   {title}", fontsize=9, pad=4)
            ax.grid(which="major", alpha=.4, lw=.5)
            if i == 2:
                ax.set_xlabel("Latency threshold (µs)")
            if not j:
                ax.set_ylabel("Above threshold (%)")
    fig.legend(*axs[0, 0].get_legend_handles_labels(), loc="upper center", frameon=False,
               ncol=4, handlelength=2.6)
    fig.subplots_adjust(left=.09, bottom=.085, top=.89, right=.951, hspace=.32, wspace=.18)
    fig.savefig(destination, metadata={"CreationDate": None})
    plt.close(fig)


if __name__ == "__main__":
    archive = read(HERE / "evidence.json")
    summarize(archive, read(HERE / "replay.json"))
    draw(archive["data"], HERE / "latency.pdf")

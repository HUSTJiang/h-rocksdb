"""Plot fixed-image comparisons. Keep CPU, storage reads and rate on separate axes."""
import argparse
import io
import sys

from matplotlib.patches import Patch
from matplotlib.ticker import MaxNLocator

from plot_matched import ARMS, HERE, INK, plt, require

sys.path.insert(0, str(HERE.parent / "experiments"))
from reopen_text import CAPS, NAMES, observations

PROFILE = [p for p in ARMS if p[0] in NAMES]
require([p[0] for p in PROFILE] == list(NAMES), "consistent legend order")


def figure(data, mixed):
    points = [(t, m) for t in (("C", "B") if mixed else ("10",)) for m in CAPS]
    fig, axes = plt.subplots(1, 3, figsize=(7.0, 1.83))
    fig.subplots_adjust(left=.060, right=.995, top=.713, bottom=.155, wspace=.27)
    fig.legend(handles=[Patch(facecolor=color, edgecolor="white", hatch=hatch, label=title)
                        for _, title, color, hatch in PROFILE],
               loc="upper center", ncol=4, frameon=False, borderaxespad=.1,
               handlelength=1.45, handletextpad=.4, columnspacing=1.8)
    unit = "M txn/s" if mixed else "M Gets/s"
    labels = [(t + " " if mixed else "") + str(int(m)//1024) + ("G" if mixed else " GiB")
              for t, m in points]
    columns = (("inclusive_qps", f"Rate ({unit})", 1e6),
               ("read_B", "Storage reads (B/op)", 1),
               ("cpu_us", r"CPU ($\mu$s/op)", 1))
    for ax, (field, title, scale) in zip(axes, columns, strict=True):
        ax.set_title(title, fontsize=8.3, color=INK, pad=3.5)
        ax.set_axisbelow(True)
        ax.yaxis.grid(color="#DAE1E3", linewidth=.5)
        ax.yaxis.set_major_locator(MaxNLocator(nbins=4, min_n_ticks=3))
        for spine in ax.spines.values():
            spine.set_color("#a4b3b5")
            spine.set_linewidth(.55)
        top = 0
        for i, (t, m) in enumerate(points):
            block = data[m]
            for j, (key, _, color, hatch) in enumerate(PROFILE):
                samples = [x/scale for x in block.vals(t, key, field)]
                y = block.mid(t, key, field)/scale
                lo, hi = min(samples), max(samples)
                top = max(top, hi)
                x = i + (j - 1.5)*.203
                ax.bar(x, y, width=.193, hatch=hatch, color=color, edgecolor="white",
                       linewidth=.25)
                ax.errorbar(x, y, yerr=([y-lo], [hi-y]), fmt="none", ecolor=INK,
                            capsize=1.18, capthick=.6, elinewidth=.6)
        ax.set_ylim(0, top*1.085 if top > 0 else 1)
        ax.set_xlim(-.5, len(points)-.5)
        ax.set_xticks(range(len(labels)), labels, fontsize=7.5)
        ax.tick_params(length=0, axis="both", labelsize=7.4, pad=2.6, colors=INK)
    return fig


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--check", action="store_true")
    a = p.parse_args()
    data = observations()
    for name, mixed in (("dbbench_reopen", False), ("ycsb_reopen", True)):
        fig = figure(data, mixed)
        output = io.BytesIO()
        fig.savefig(output, format="pdf", metadata={"CreationDate": None, "ModDate": None})
        target = HERE/(name+".pdf")
        if a.check:
            require(target.read_bytes() == output.getvalue(), str(target))
        else:
            target.write_bytes(output.getvalue())
        plt.close(fig)


if __name__ == "__main__":
    main()

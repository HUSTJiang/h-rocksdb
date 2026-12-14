"""Visualize every cell in the exploratory single-load native read grid."""
import argparse
import io
import sys

from matplotlib.colors import LinearSegmentedColormap, TwoSlopeNorm
from matplotlib.patches import Rectangle

from plot_matched import INK, HERE, TEAL, plt, require

sys.path.insert(0, str(HERE.parent/"experiments"))
from selection_text import PROFILES, THREADS, LOADS, study

PALETTE = LinearSegmentedColormap.from_list("screen", ["#e9af7b", "#fafbf8", "#88c3bb", TEAL])
SCALE = TwoSlopeNorm(vmin=.85, vcenter=1, vmax=2.5)


def screen(data):
    fig, axes = plt.subplots(1, 3, figsize=(7, 2.60))
    fig.subplots_adjust(left=.183, right=.993, top=.816, bottom=.066, wspace=.096)
    for ax, task, title in zip(axes, LOADS, ("Uniform hits", "90% misses", "YCSB C"), strict=True):
        ax.set_xlim(0, len(THREADS))
        ax.set_ylim(len(PROFILES), 0)
        ax.set_axis_off()
        ax.set_title(title, color=INK, fontsize=9.2, fontweight="bold", pad=18)
        for i, p in enumerate(PROFILES):
            if ax == axes[0]:
                ax.text(-.12, i+.5, f"{p[0]}M  /  {p[1]}  /  {p[2]:,}", ha="right",
                        va="center", fontsize=8.2, color=INK)
            for j, th in enumerate(THREADS):
                if i == 0:
                    ax.text(j+.5, -.43, str(th), ha="center", va="center",
                            color=INK, fontsize=8.25)
                value = data[p, th, task]
                require(SCALE.vmin <= value <= SCALE.vmax, "heat map scale")
                ax.add_patch(Rectangle((j, i), 1, 1, facecolor=PALETTE(SCALE(value)),
                                       edgecolor="white", linewidth=.65))
                ax.text(j+.5, i+.5, f"{value:.2f}", ha="center", va="center",
                        fontsize=8.3, color="white" if value>2.03 else INK)
        ax.add_patch(Rectangle((2.018, .03), .964, .94, facecolor="none",
                               edgecolor=INK, linewidth=1.1))
    return fig


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()
    f = screen(study()[0])
    stream = io.BytesIO()
    f.savefig(stream, format="pdf", metadata={"CreationDate": None, "ModDate": None})
    target = HERE/"native_screen.pdf"
    if args.check:
        require(stream.getvalue() == target.read_bytes(), target)
    else:
        target.write_bytes(stream.getvalue())
    plt.close(f)

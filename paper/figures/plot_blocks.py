"""Draw the isolated block-size experiments with separate workload axes."""
import argparse
import csv
import io
from pathlib import Path
from statistics import median

import matplotlib
matplotlib.use("Agg")
from matplotlib import pyplot as plt
from matplotlib.patches import Patch

HERE = Path(__file__).resolve().parent
EX = HERE.parent / "experiments"
INK = "#152e37"
TEAL = "#006C70"
PROFILES = (
    ("remix", "RemixDB", "#8372a1", ".."),
    ("disco", "DiscoDB", "#386fa6", r"\\"),
    ("control", "RouteLSM (4 KiB)", TEAL, "///"),
    ("block1k", "RouteLSM (1 KiB)", TEAL, ""),
)
PANELS = (
    ("targeted/windows", "(a)  db_bench, 10% misses", "M Gets/s", 16_000_000),
    ("read_c/windows", "(b)  YCSB C", "M txns/s", 16_000_000),
    ("targeted/factorial_windows", "(c)  YCSB B", "M txns/s", 8_388_608),
)


def series(path, ops):
    with (EX/(path+".csv")).open(newline="") as f:
        rows = [row for row in csv.DictReader(f) if row.get("workload","hit10")=="hit10"]
    paired = {}
    for arm, *_ in PROFILES:
        batch = [r for r in rows if r["variant"] == arm]
        observations = {(r["load"], r["read"]): float(r["qps"])/1e6 for r in batch}
        if (len(observations) != 4 or len(batch) != 4 or any(int(r["ops"]) != ops for r in batch)
            or (paired and observations.keys() != paired["remix"].keys())):
            raise ValueError("Inconsistent load/read pairs for "+path+" "+arm)
        paired[arm] = observations
    return paired


def draw():
    plt.rcParams.update({"font.family":"DejaVu Sans","font.size":8.0,"pdf.fonttype":42,
                         "axes.spines.right":False,"axes.spines.top":False,
                         "text.color":INK,"axes.labelcolor":INK,"axes.edgecolor":"#45545a",
                         "axes.linewidth":.63,"xtick.color":INK,"ytick.color":INK,
                         "hatch.linewidth":.62})
    fig,axes = plt.subplots(1,3,figsize=(6.94,1.55))
    fig.subplots_adjust(left=.036,right=.988,bottom=.177,top=.65,wspace=.19)
    handles = [Patch(facecolor=c,edgecolor="white",hatch=h,label=name)
               for _,name,c,h in PROFILES]
    fig.legend(handles=handles,loc="upper center",frameon=False,ncol=4,
               columnspacing=1.8,handletextpad=.48,handlelength=1.75,borderaxespad=.09,fontsize=8.6)
    for ax,(path,title,unit,ops) in zip(axes,PANELS,strict=True):
        d = series(path,ops)
        ratios = [v/d["control"][k] for k,v in d["block1k"].items()]
        print(path, f"paired 1/4 KiB {median(ratios):.4f} [{min(ratios):.4f}, {max(ratios):.4f}]")
        ax.set_xlim(-.61,3.61)
        ax.set_ylim(0,6.65)
        ax.set_xticks([])
        ax.set_yticks([0,2,4,6])
        ax.tick_params(length=2.4,pad=2.4)
        ax.set_axisbelow(True)
        ax.grid(axis="y",color="#dce2e4",lw=.55)
        ax.text(0,1.055,unit,ha="left",va="bottom",transform=ax.transAxes)
        ax.text(1,1.055,f"1 vs 4 KiB  {median(ratios):.2f}×",weight="bold",ha="right",
                va="bottom",color=TEAL,transform=ax.transAxes)
        for pos,(arm,_,color,hatch) in enumerate(PROFILES):
            values = list(d[arm].values())
            m = median(values)
            if not 0 < min(values) <= m <= max(values) <= ax.get_ylim()[1]:
                raise ValueError("Clipped bar or range")
            ax.bar(pos,m,width=.78,color=color,hatch=hatch,edgecolor="white",lw=.36)
            for lw,ink in [(2.0,"white"),(.85,INK)]:
                ax.errorbar(pos,m,yerr=[[m-min(values)],[max(values)-m]],color=ink,fmt="none",
                            lw=lw,capsize=2.35,capthick=lw)
        ax.set_xlabel(title,weight="bold",labelpad=3)
    return fig


if __name__ == "__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--check",action="store_true")
    p.add_argument("--preview",type=Path)
    args=p.parse_args()
    figure=draw()
    if args.preview:
        figure.savefig(args.preview,dpi=180)
    b=io.BytesIO()
    figure.savefig(b,format="pdf",metadata={"CreationDate":None,"ModDate":None})
    target=HERE/"block_size.pdf"
    if args.check:
        if b.getvalue() != target.read_bytes():
            raise ValueError("Rebuild block_size.pdf from the four paired loads.")
    else:
        target.write_bytes(b.getvalue())
    plt.close(figure)

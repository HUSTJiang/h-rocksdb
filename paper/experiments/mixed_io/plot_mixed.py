"""Plot the two matched B duration studies. Each bar represents four fresh loads."""
import argparse
import csv
import io
from pathlib import Path
from statistics import median

import matplotlib
matplotlib.use("Agg")
from matplotlib import pyplot as plt
from matplotlib.patches import Patch

HERE=Path(__file__).resolve().parent
INK="#152e37"
ARMS=[("remix","RemixDB","#8372a1","..."), ("disco","DiscoDB","#386fa6",r"\\"),
      ("base","4 MiB","#006c70","///"), ("large","16 MiB","#006c70",""),
      ("buffered16","16 MiB + staging","#cc772f","xx")]
plt.rcParams.update({"font.family":"DejaVu Sans","font.size":8.25,"pdf.fonttype":42,
                     "axes.spines.right":False,"axes.spines.top":False,
                     "text.color":INK,"axes.labelcolor":INK,"axes.edgecolor":"#45545a",
                     "axes.linewidth":.62,"xtick.color":INK,"ytick.color":INK,"hatch.linewidth":.64})


def draw():
    data=[]
    for study,size in (("buffers",8388608),("extended",33554432)):
        with (HERE/(study+"_windows.csv")).open(newline="") as f:
            rows=list(csv.DictReader(f))
        blocks={arm:[r for r in rows if r["arm"]==arm] for arm,*_ in ARMS}
        keys={(r["load"],r["read"]) for r in rows}
        if len(keys)!=4 or any(len(v)!=4 or {(r["load"],r["read"]) for r in v}!=keys
                               or any(int(r["ops"])!=size for r in v) for v in blocks.values()):
            raise ValueError("B duration pairing")
        data.append(blocks)
    fig,axs=plt.subplots(1,3,figsize=(7,1.64))
    fig.subplots_adjust(left=.032,right=.998,top=.789,bottom=.225,wspace=.185)
    handles=[Patch(label=name,facecolor=c,hatch=h,edgecolor="white") for _,name,c,h in ARMS]
    fig.legend(handles=handles,ncol=5,loc="center",bbox_to_anchor=(.508,.932),
               columnspacing=1.74,handlelength=1.44,handletextpad=.46,frameon=False)
    for ax,(field,d,ticks,title) in zip(axs,[
         ("qps",1e6,[0,2,4,6],"(a) Foreground (M txns/s) ↑"),
         ("inclusive_qps",1e6,[0,2,4,6],"(b) With drain (M txns/s) ↑"),
         ("update_p99",1,[0,10,20,30,40],"(c) Update P99 (µs) ↓")]):
        ax.set_xticks([0,1],["8.39M","33.55M"])
        ax.set_xlim(-.51,1.51)
        ax.tick_params(axis="x",length=0,pad=2)
        ax.tick_params(axis="y",length=2,width=.55,pad=2)
        ax.set_axisbelow(True)
        ax.grid(axis="y",color="#d5dbdc",linewidth=.43)
        ax.axvline(.5,color="#d5dbdc",linewidth=.46)
        ax.set_xlabel(title,labelpad=2.8,fontsize=8.0)
        top=0
        for i,(arm,_,color,hatch) in enumerate(ARMS):
            for j,block in enumerate(data):
                x=j+(i-2)*.174
                vals=[float(r[field])/d for r in block[arm]]
                y=median(vals)
                top=max(top,max(vals))
                ax.bar(x,y,width=.171,facecolor=color,edgecolor="white",hatch=hatch,lw=.38)
                ax.errorbar(x,y,yerr=[[y-min(vals)],[max(vals)-y]],fmt="none",ecolor=INK,
                            capsize=1.55,elinewidth=.82,capthick=.78)
        roof=max(6.7,top*1.09) if d!=1 else top*1.09
        ax.set_yticks([v for v in ticks if v<=roof])
        ax.set_ylim(0,roof)
    return fig


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--check",action="store_true")
    args=p.parse_args()
    fig=draw()
    buf=io.BytesIO()
    fig.savefig(buf,format="pdf",metadata={"CreationDate":None,"ModDate":None,
                "Title":"Single-field YCSB B with two transaction counts"})
    plt.close(fig)
    dest=HERE/"summary.pdf"
    if args.check:
        if dest.read_bytes()!=buf.getvalue():
            raise ValueError("summary.pdf differs from B windows")
    else:
        dest.write_bytes(buf.getvalue())
    print("Verified two matched groups of five configurations.")

"""Separate construction, search and ordered iteration on checked revision histories."""
import argparse
import io
from pathlib import Path
from statistics import median
import sys

import matplotlib
matplotlib.use("Agg")
from matplotlib import pyplot as plt
from matplotlib.lines import Line2D
from matplotlib.ticker import MaxNLocator

HERE=Path(__file__).resolve().parent
sys.path.insert(0,str(HERE.parent/"experiments"))
from iteration_text import WORK, history, require

INK="#152e37"
KEYS={
    "split":("Separate head","#ac5325","s"),
    "tagged":("Sequence only","#8372a1","^"),
    "linked":("Direct head","#006C70","o"),
    "cursor":("Stream","#386fa6","D"),
    "ahead":("Stream + prefetch","#983856","P"),
}
plt.rcParams.update({"font.family":"DejaVu Sans","font.size":8.1,
                     "axes.spines.right":False,"axes.spines.top":False,
                     "text.color":INK,"axes.labelcolor":INK,"axes.edgecolor":"#45545a",
                     "axes.linewidth":.63,"xtick.color":INK,"ytick.color":INK,
                     "pdf.fonttype":42})


def draw(link,walk):
    fig,axes=plt.subplots(1,3,figsize=(7.12,1.98),sharey=True)
    fig.subplots_adjust(left=.123,right=.984,wspace=.175,top=.739,bottom=.182)
    labels=("All unique","B updates","B + prefix")
    profiles=tuple(KEYS)
    handles=[Line2D([],[],color=color,marker=mark,markersize=4,linestyle="none",label=label)
             for label,color,mark in KEYS.values()]
    fig.legend(handles=handles,ncol=5,loc="upper center",frameon=False,
               columnspacing=1.35,handletextpad=.35,handlelength=.9,borderaxespad=.15)
    for ax,source,field,divisor,arms,title in zip(axes,(link,link,walk),
            ("insert_ns","lookup_ns","order_ns"),(49152,262144,1e6),
            (profiles[:3],profiles[:3],profiles[2:]),
            ("(a) Insert  (ns/row)","(b) Get  (ns/query)","(c) Order and walk  (ms)"),strict=True):
        ax.set_title(title,fontsize=8.7,weight="bold",pad=3)
        limit=0
        for t,y in zip(WORK,(2,1,0),strict=True):
            for k,offset in zip(arms,(.226,0,-.226),strict=True):
                _,color,m=KEYS[k]
                values=[v/divisor for v in source.vals(t,k,field)]
                low,mid,high=min(values),median(values),max(values)
                limit=max(limit,high)
                ax.errorbar(mid,y+offset,xerr=[[mid-low],[high-mid]],color=color,
                            marker=m,markersize=3.65,linestyle="none",markeredgewidth=.78,
                            elinewidth=.94,capsize=1.7)
        ax.set_xlim(0,limit*1.045)
        ax.xaxis.set_major_locator(MaxNLocator(6 if field=='order_ns' else 5,steps=[1,2,2.5,5,10]))
        ax.set_yticks((2,1,0),labels)
        ax.set_ylim(-.5,2.5)
        ax.tick_params(axis="y",length=0,pad=4)
        ax.tick_params(axis="x",length=2.2,pad=2)
        for y in (.5,1.5):
            ax.axhline(y,color="#d2dcdf",lw=.45,zorder=0)
        ax.grid(axis="x",color="#e3eaec",linewidth=.45)
        ax.set_axisbelow(True)
        ax.spines["left"].set_visible(False)
    return fig


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--check",action="store_true")
    p.add_argument("--preview",type=Path)
    a=p.parse_args()
    fig=draw(*history())
    if a.preview:
        fig.savefig(a.preview,dpi=185)
    pdf=io.BytesIO()
    fig.savefig(pdf,format="pdf",metadata={"CreationDate":None,"ModDate":None})
    f=HERE/"iteration.pdf"
    if a.check:
        require(f.read_bytes()==pdf.getvalue(),"ordered iteration plot")
    else:
        f.write_bytes(pdf.getvalue())
    plt.close(fig)

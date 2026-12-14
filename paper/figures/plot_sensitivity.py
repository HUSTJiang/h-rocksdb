"""Independent panels for the larger database and the YCSB distribution check."""
import argparse
import csv
import io
from pathlib import Path
import sys

from plot_matched import ARMS, HERE, INK, Line2D, Patch, metric, panels, plt, require

EX = HERE.parent / "experiments"
sys.path.insert(0,str(EX))
from paired import D, M, R, U, MAIN, POINTS, SUPPORT, Paired

FOUR = [a for a in ARMS if a[0] in (R,U,M,D)]
TASKS = {"scale":(*POINTS,"C","B"), "uniform":("C","B","A"), "matched":MAIN}
LABELS = {"scale":"10M Zipf","uniform":"1M uniform","matched":"1M Zipf"}


def grouped(name,scratch=None):
    path=scratch/(name+"-peek.csv") if scratch else EX/name/"windows.csv"
    with path.open(newline="") as file:
        rows=[r for r in csv.DictReader(file) if r["arm"] in SUPPORT]
    sizes={t:4 if name=="scale" else 6 for t in TASKS[name]}
    if scratch:
        for t in sizes:
            sizes[t]=sum(r["arm"]==R and r["task"]==t for r in rows)
            require(sizes[t]>0,"empty preview")
    g=Paired(rows,sizes,(U,M,D,R) if name=="scale" else SUPPORT)
    return {t:{a:g.rows(t,a) for a,*_ in FOUR} for t in g.groups}


def rates(data):
    fig,axes = plt.subplots(1,3,figsize=(7.02,1.65),gridspec_kw={"width_ratios":[3,3,2]})
    fig.subplots_adjust(left=.039,right=.993,bottom=.235,top=.783,wspace=.205)
    items = [Patch(label=label,facecolor=color,edgecolor="white",hatch=hatch)
             for _,label,color,hatch in FOUR]
    items.append(Line2D([],[],color=INK,lw=1.55,label="Through drain"))
    fig.legend(handles=items,ncol=5,loc="center",bbox_to_anchor=(.505,.928),
               borderaxespad=0,borderpad=0,frameon=False,handlelength=1.49,handletextpad=.48,
               columnspacing=1.7,fontsize=8.3)
    for ax,t in zip(axes,"CBA",strict=True):
        tests=[k for k in ("matched","uniform","scale") if t in TASKS[k]]
        top=max(metric(data[k],t,a,"qps")[2] for k in tests for a,*_ in FOUR)
        step=next(x for x in (.05,.1,.2,.25,.5,1,1.5,2,2.5,3,4,5) if 5*x>=top)
        ax.set_xlim(-.5,len(tests)-.5)
        ax.set_ylim(0,top*1.095)
        ticks=[step*i for i in range(6) if step*i<=top*1.09]
        ax.set_yticks(ticks,[f"{x:g}" for x in ticks])
        ax.set_xticks(range(len(tests)),[LABELS[k] for k in tests])
        ax.set_axisbelow(True)
        ax.tick_params(axis="x",length=0,pad=2.3,labelsize=7.4)
        ax.tick_params(axis="y",length=2.5,pad=1.8, labelsize=7.7)
        ax.grid(axis="y",color="#d5dbdc",lw=.5)
        for i in range(1,len(tests)):
            ax.axvline(i-.5,color="#d5dbdc",lw=.45)
        for i,(a,_,color,hatch) in enumerate(FOUR):
            xs=[j+(i-1.5)*.213 for j in range(len(tests))]
            rates,low,high=zip(*(metric(data[k],t,a,"qps") for k in tests))
            ax.bar(xs,rates,width=.211,color=color,hatch=hatch,edgecolor="white",lw=.4,zorder=2)
            ax.errorbar(xs,rates,yerr=[[v-l for v,l in zip(rates,low)],[u-v for v,u in zip(rates,high)]],
                        fmt="none",ecolor=INK,elinewidth=.78,capsize=1.55,capthick=.78,zorder=3)
            if t!="C":
                for x,n,k in zip(xs,rates,tests):
                    drained=metric(data[k],t,a,"inclusive_qps")[0]
                    require(0<drained<=n,"inconsistent drain costs")
                    ax.hlines(drained,x-.092,x+.092,color="white",lw=2.9,zorder=4)
                    ax.hlines(drained,x-.092,x+.092,color="#10181e",lw=1.25,zorder=5)
        label={"C":"(a) C","B":"(b) B","A":"(c) A"}[t]
        ax.set_xlabel(label+" (M txns/s)",labelpad=2.6,fontsize=8.3)
    return fig


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--check",action="store_true")
    p.add_argument("--large-only",action="store_true",
                   help="Build the two 10M comparisons from the independent four-engine study.")
    p.add_argument("--scratch",type=Path,help="Paired layout inputs only. Never save to the paper.")
    p.add_argument("--preview",type=Path)
    a=p.parse_args()
    if a.scratch:
        require(not a.check and a.preview and HERE.parent not in a.preview.resolve().parents
                and a.preview.resolve()!=HERE.parent,"private preview directory")
    data={k:grouped(k,a.scratch) for k in (("scale",) if a.large_only else TASKS)}
    figures={"scale_points":panels(data["scale"],False,profiles=FOUR,reference=None),
             "scale_ycsb":panels(data["scale"],True,profiles=FOUR,reference=None,include_a=False)}
    if not a.large_only:
        figures["distribution"]=rates(data)
    for name,fig in figures.items():
        if a.preview:
            a.preview.mkdir(exist_ok=True,parents=True)
            fig.savefig(a.preview/(name+".png"),dpi=174)
        pdf=io.BytesIO()
        fig.savefig(pdf,format="pdf",metadata={"CreationDate":None,"ModDate":None})
        target=(a.preview if a.scratch else HERE)/(name+".pdf")
        if a.check:
            require(pdf.getvalue()==target.read_bytes(),target)
        else:
            target.write_bytes(pdf.getvalue())
        plt.close(fig)

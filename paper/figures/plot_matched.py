"""Generate the two six-profile throughput and latency comparisons from checked windows."""
import argparse
from collections import defaultdict
import csv
import io
from pathlib import Path
from statistics import median

import matplotlib
matplotlib.use("Agg")
from matplotlib import pyplot as plt
from matplotlib.lines import Line2D
from matplotlib.patches import Patch

HERE=Path(__file__).resolve().parent
DATA=HERE.parent/"experiments/matched"
INK="#152e37"
TEAL="#006C70"
ARMS=[
    ("upstream","RocksDB","#ae5a2c","///"),
    ("upstream_small","RocksDB*","#ad5423",""),
    ("remix","RemixDB","#8372a1","..."),
    ("disco","DiscoDB","#386fa6",r"\\"),
    ("route","RouteLSM",TEAL,"///"),
    ("route_small","RouteLSM*",TEAL,"")]
plt.rcParams.update({"font.family":"DejaVu Sans","font.size":8.1,
                     "axes.spines.right":False,"axes.spines.top":False,
                     "text.color":INK,"axes.labelcolor":INK,"axes.edgecolor":"#45545a",
                     "axes.linewidth":.63,"xtick.color":INK,"ytick.color":INK,
                     "hatch.linewidth":.62,"pdf.fonttype":42})


def require(ok,reason):
    if not ok:
        raise ValueError(reason)


def samples(rows,partial=False,profiles=ARMS,buffered=True):
    grouped=defaultdict(lambda:defaultdict(dict))
    for r in rows:
        slot=grouped[r["task"]][r["arm"]]
        key=(r["load"],r["read"])
        require(key not in slot,"duplicate window")
        slot[key]=r
    data={}
    for task in ("0","10","50","90","C","B","A"):
        g=grouped[task]
        arms={k for k,*_ in profiles}
        if buffered and task in ("B","A"):
            arms.update(("route_buffered","upstream_buffered"))
        common=sorted(set.intersection(*(set(g[k]) for k in arms)))
        require(common,"no complete set")
        if not partial:
            require(set(g)==arms and len(common)==6 and all(len(v)==6 for v in g.values()),"incomplete sets")
        data[task]={k:[g[k][key] for key in common] for k in arms}
    return data


def metric(data,t,arm,field):
    unit=1e6 if field in ("qps","inclusive_qps") else 1
    values=[float(x[field])/unit for x in data[t][arm]]
    return median(values),min(values),max(values)


def speedup(data,t,numerator,reference):
    rivals=[reference] if reference is not None else [k for k in data[t] if k!=numerator]
    ratios=[]
    for a,*others in zip(data[t][numerator],*(data[t][k] for k in rivals),strict=True):
        require(all((b["load"],b["read"])==(a["load"],a["read"]) for b in others),
                "crossed workload or load seed")
        ratios.append(float(a["qps"])/max(float(b["qps"]) for b in others))
    return median(ratios)


def panels(data,mixed,profiles=ARMS,numerator="route_small",reference="disco",include_a=True):
    labels_by_arm={k:name for k,name,*_ in profiles}
    require(len(profiles)==len(labels_by_arm) and len(profiles) in (4,6),"visible profiles")
    bar_step=.87/len(profiles)
    denominator="fastest peer" if reference is None else labels_by_arm[reference]
    ratio_label=f"Ratios show {labels_by_arm[numerator]} / {denominator}"
    # Each metric retains its own units. The read-tail panel uses a log
    # scale only for the mixed workloads, where A has a much longer tail.
    tasks=(["C","B","A"] if include_a else ["C","B"]) if mixed else ["0","10","50","90"]
    log_reads=mixed and include_a
    labels={"C":"C (0%)","B":"B (5%)","A":"A (50%)"}
    ticks=tasks if mixed else [t+"%" for t in tasks]
    rates="M txns/s" if mixed else "M Gets/s"
    plots=[(tasks, [labels[t] for t in tasks] if mixed else ticks,
            "qps",f"(a) Throughput ({rates}) ↑"),
           (tasks,ticks,"read_p99","(b) Read P99 (µs, log) ↓" if log_reads else "(b) Read P99 (µs) ↓")]
    if mixed:
        plots.append((tasks[1:],tasks[1:],"update_p99","(c) Update P99 (µs) ↓"))
    weights=([1.35,1.09,.89] if include_a else [1.23,1.14,.86]) if mixed else [1,1]
    fig,axs=plt.subplots(1,len(plots),figsize=(7.02,1.79),gridspec_kw=dict(width_ratios=weights))
    fig.subplots_adjust(left=.037,right=.995,bottom=.205,top=.762,wspace=.235 if mixed else .125)
    legend=[Patch(label=label,facecolor=color,edgecolor="white",hatch=hatch)
            for _,label,color,hatch in profiles]
    if mixed:
        legend.append(Line2D([],[],color="#19242b",lw=1.55,label="Through drain"))
    fig.legend(handles=legend,ncol=len(legend),loc="center",bbox_to_anchor=(.503,.946),
               borderaxespad=0,borderpad=0,frameon=False,handlelength=1.23,handletextpad=.32,
               columnspacing=.97 if mixed else 1.58,fontsize=8.0)
    for ax,(mix,labels,field,title) in zip(axs,plots):
        log=log_reads and field=="read_p99"
        values=[metric(data,t,k,field) for t in mix for k,*_ in profiles]
        maximum=max(v[2] for v in values)
        floor=1 if log else 0
        require(min(v[1] for v in values)>floor,"truncated bar")
        if log:
            ax.set_yscale("log")
            at=[n for n in [1,2,5,10,20,50,100,200,500,1000,2000,5000,10000,20000] if n<=maximum*1.3]
            if len(at)>8:
                at=at[::2]
            ax.set_yticks(at,[str(t) for t in at])
            ax.minorticks_off()
            ax.set_ylim(floor,maximum*1.37)
        else:
            step=next(d for d in (.5,1,1.5,2,3,4,5,10,15,20,25,30,50,100,200,500,1000,2000,5000,10000)
                      if 5*d>=maximum)
            top=maximum*1.083
            ax.set_yticks([t*step for t in range(6) if t*step<=top])
            ax.set_ylim(0,top)
        ax.set_xlim(-.5,len(mix)-.5)
        ax.set_xticks(range(len(labels)),labels)
        ax.tick_params(axis="x",length=0,pad=2)
        ax.tick_params(axis="y",length=2.3,width=.6,pad=1.9, labelsize=7.9)
        ax.set_axisbelow(True)
        ax.grid(axis="y",color="#d5dbdc",lw=.45)
        for i in range(1,len(mix)):
            ax.axvline(i-.5,color="#d5dbdc",lw=.43,zorder=0)
        ax.set_xlabel(title,labelpad=2.5,fontsize=8.35)
        for i,(arm,_,color,hatch) in enumerate(profiles):
            xs=[j+(i-(len(profiles)-1)/2)*bar_step for j in range(len(mix))]
            med,lo,hi=zip(*(metric(data,t,arm,field) for t in mix))
            ax.bar(xs,[v-floor for v in med],bottom=floor,width=bar_step-.003,color=color,
                   hatch=hatch,edgecolor="white",linewidth=.37,zorder=2)
            ax.errorbar(xs,med,yerr=[[v-l for v,l in zip(med,lo)],[h-v for v,h in zip(med,hi)]],
                        fmt="none",ecolor="#16242a",elinewidth=.74,capsize=1.18 if mixed else 1.45,
                        capthick=.75,zorder=3)
            if field=="qps" and mixed:
                for t,x in zip(mix[1:],xs[1:]):
                    drain=metric(data,t,arm,"inclusive_qps")[0]
                    ax.hlines(drain,x-.066,x+.066,color="white",lw=2.65,zorder=4)
                    ax.hlines(drain,x-.066,x+.066,color="#10181e",lw=1.11,zorder=5)
    for i,t in enumerate(tasks):
        axs[0].text(i,1.034,f"{speedup(data,t,numerator,reference):.2f}×",ha="center",va="bottom",
                    transform=axs[0].get_xaxis_transform(),weight="bold",fontsize=8.0)
    # Identify the numerator directly in the row of paired ratios.
    fig.text(.704 if mixed else .764,.814,ratio_label,
             ha="center",va="center",fontsize=7.8,color="#435359")
    return fig


def main():
    a=argparse.ArgumentParser(description=__doc__)
    a.add_argument("--check",action="store_true")
    a.add_argument("--preview",type=Path)
    a.add_argument("--partial",type=Path,help="Preview from complete pairs only, never write a manuscript file.")
    args=a.parse_args()
    if args.partial:
        require(args.preview and args.preview.resolve()!=HERE and not args.check,"private preview directory required")
        import sys
        sys.path.insert(0,str(DATA))
        import check
        raw=check.collect(args.partial,True)
        records,_=check.aggregate(raw,True,True)
    else:
        with (DATA/"windows.csv").open(newline="") as f:
            records=list(csv.DictReader(f))
    data=samples(records,bool(args.partial))
    for flag,name in ((False,"dbbench_all"),(True,"ycsb_all")):
        fig=panels(data,flag)
        if args.preview:
            args.preview.mkdir(exist_ok=True,parents=True)
            fig.savefig(args.preview/(name+".png"),dpi=180)
        if not args.partial:
            stream=io.BytesIO()
            fig.savefig(stream,format="pdf",metadata={"CreationDate":None,"ModDate":None})
            target=HERE/(name+".pdf")
            if args.check:
                require(target.read_bytes()==stream.getvalue(),target)
            else:
                target.write_bytes(stream.getvalue())
        plt.close(fig)


if __name__=="__main__":
    main()

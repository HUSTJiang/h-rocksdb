"""Plot only complete, matched pairs of ten-field YCSB load and request seeds."""
from collections import defaultdict
from pathlib import Path
from statistics import median
import argparse
import csv
import io

import matplotlib
matplotlib.use("Agg")
from matplotlib import pyplot as plt
from matplotlib.patches import Patch

HERE=Path(__file__).resolve().parent
INPUT=HERE.parent/"experiments/ycsb/routes"
ARMS=(("u","RocksDB","#ad5423","///"),
      ("r","RouteLSM, prefix","#537186",r"\\"),
      ("s","RouteLSM, fixed splits","#006c70",""))
INK="#152e37"
OPS={"B":(8388608,67108864),"A":(4194304,8388608)}
plt.rcParams.update({"font.family":"DejaVu Sans","font.size":8.0,
                     "axes.spines.right":False,"axes.spines.top":False,
                     "text.color":INK,"axes.labelcolor":INK,"axes.edgecolor":"#45545a",
                     "axes.linewidth":.63,"xtick.color":INK,"ytick.color":INK,
                     "hatch.linewidth":.62,"pdf.fonttype":42})


def require(ok,why):
    if not ok:
        raise ValueError(why)


def gather(short,long,partial=False):
    data=defaultdict(dict)
    for i,source in enumerate((short,long)):
        for r in source:
            t=r["phase"]
            if t=="C":
                require(i==0 and int(r["write_buffer_mib"])==16,"read control")
                continue
            m=int(r["write_buffer_mib"])
            a=r["arm"][0]
            k=(r["load_seed"],r["request_seed"])
            require(t in OPS and m in (16,64) and r["arm"]==a+str(m) and
                    int(r["read"])+int(r["update"])==OPS[t][i] and
                    k not in data[t,i,m,a],"window")
            require(float(r["qps"])>=float(r["inclusive_qps"])>0,"rates")
            data[t,i,m,a][k]=r
    sets={}
    for t in OPS:
        for i in (0,1):
            cells=[data[t,i,m,a] for m in (16,64) for a,*_ in ARMS]
            common=set.intersection(*(set(g) for g in cells))
            if not partial:
                require(len(common)==4 and all(set(g)==common for g in cells),"paired load count")
            for k in common:
                require(len({r[k]["trace_sha256"] for r in cells})==1,"trace mismatch")
            sets[t,i]=sorted(common)
        require(not (set(sets[t,0])&set(sets[t,1])),"seed reuse")
    return data,sets


def chart(data,sets):
    fig,axes=plt.subplots(1,2,figsize=(7.02,1.73))
    fig.subplots_adjust(left=.052,right=.994,bottom=.224,top=.734,wspace=.157)
    legend=[Patch(label=label,facecolor=color,hatch=hatch,edgecolor="white") for _,label,color,hatch in ARMS]
    fig.legend(handles=legend,ncol=3,loc="center",bbox_to_anchor=(.51,.941),frameon=False,
               borderaxespad=0,borderpad=0,columnspacing=2,handletextpad=.4,handlelength=1.48,
               fontsize=8.1)
    for ax,(t,ops),label in zip(axes,OPS.items(),("a","b")):
        ymax=0
        for j,(a,_,color,hatch) in enumerate(ARMS):
            xs,ys,lo,hi=[],[],[],[]
            for i in (0,1):
                for b,m in enumerate((16,64)):
                    vals=[float(data[t,i,m,a][k]["inclusive_qps"])/1e6 for k in sets[t,i]]
                    if not vals:
                        continue
                    x=2*i+b+(j-1)*.25
                    y=median(vals)
                    xs.append(x)
                    ys.append(y)
                    lo.append(y-min(vals))
                    hi.append(max(vals)-y)
                    ymax=max(ymax,max(vals))
            if xs:
                ax.bar(xs,ys,width=.248,edgecolor="white",linewidth=.4,facecolor=color,hatch=hatch,zorder=2)
                ax.errorbar(xs,ys,yerr=(lo,hi),fmt="none",capsize=1.8,capthick=.69,
                            ecolor="#112329",elinewidth=.74,zorder=3)
        for i,n in enumerate(ops):
            ax.text(.5+2*i,1.03,f"{n/1e6:.2f}M txns",fontsize=8,ha="center",va="bottom",
                    weight="bold",transform=ax.get_xaxis_transform())
        ax.set_xlim(-.5,3.5)
        step=next(v for v in (.05,.10,.15,.20,.25,.30,.4,.5,.6,.8,1,1.5,2) if 5*v>=ymax)
        top=max(step*3,ymax*1.096)
        ticks=[step*i for i in range(6) if step*i<=top]
        digits=2 if abs(round(step,1)-step)>.001 else 1
        ax.set_yticks(ticks,[f"{x:.{digits}f}" for x in ticks])
        ax.set_ylim(0,top)
        ax.set_xticks(range(4),["16 MiB","64 MiB"]*2)
        mix=5 if t=="B" else 50
        ax.set_xlabel(f"({label}) YCSB {t} ({mix}% updates), M txns/s ↑",fontsize=8.3,labelpad=2.9)
        ax.grid(axis="y",color="#d5dbdc",lw=.48)
        ax.set_axisbelow(True)
        ax.axvline(1.5,color="#acb6ba",lw=.56,zorder=0)
        ax.tick_params(axis="y",length=2.2,pad=2,width=.61,labelsize=7.85)
        ax.tick_params(axis="x",length=0,pad=2.1)
    return fig


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--check",action="store_true")
    p.add_argument("--preview",type=Path)
    a=p.parse_args()
    def read(path):
        with path.open(newline="") as f:
            return list(csv.DictReader(f))
    fig=chart(*gather(read(INPUT/"windows.csv"),read(INPUT/"long/windows.csv")))
    if a.preview:
        a.preview.mkdir(exist_ok=True,parents=True)
        fig.savefig(a.preview/"wide_partitions.png",dpi=180)
    target=HERE/"wide_partitions.pdf"
    stream=io.BytesIO()
    fig.savefig(stream,format="pdf",metadata={"CreationDate":None,"ModDate":None})
    if a.check:
        require(target.read_bytes()==stream.getvalue(),"ten-field comparison differs")
    else:
        target.write_bytes(stream.getvalue())
    plt.close(fig)


if __name__=="__main__":
    main()

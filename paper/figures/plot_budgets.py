"""Separate panels for process memory and write buffer controls."""
import argparse
import io
import math
from statistics import median
import sys

from plot_matched import ARMS, HERE, INK, Line2D, Patch, plt, require
sys.path.insert(0, str(HERE.parent/"experiments"))
import budget_text as data

FOUR = [(label, color, hatch) for arm,label,color,hatch in ARMS if arm in data.ARMS]
require([k for k,*_ in ARMS if k in data.ARMS] == list(data.ARMS), "legend order")


def basis(show_drain):
    fig, axes = plt.subplots(1, 3, figsize=(7.02,1.83))
    fig.subplots_adjust(left=.055, right=.995, bottom=.245, top=.789, wspace=.24)
    items = [Patch(label=label if not show_drain else label.rstrip("*"), facecolor=color,
                   edgecolor="white", hatch=hatch) for label,color,hatch in FOUR]
    if show_drain:
        items.append(Line2D([],[],color=INK,lw=1.6,label="Through drain"))
    fig.legend(handles=items,ncol=len(items),loc="center",bbox_to_anchor=(.5,.929),
               borderaxespad=0,borderpad=0,frameon=False,handlelength=1.65,handletextpad=.48,
               columnspacing=2.0,fontsize=8.65)
    return fig,axes


def panel(ax, group, task, names, dims, title, key, div, ceiling=None, drain=False):
    vals = {(i,j): [x/div for x in group.vals(task,k+"_"+d,key)]
            for i,d in enumerate(dims) for j,k in enumerate(names)}
    top = ceiling or max(max(g) for g in vals.values()) or 1
    scale = 10**math.floor(math.log10(top/4.3))
    step = next(x*scale for x in (1,1.5,2,2.5,3,4,5,6,8,10) if x*scale*5 >= top*1.065)
    ax.set_xlim(-.51,1.51)
    ax.set_ylim(0,top*1.088)
    ticks = [i*step for i in range(6) if i*step <= top*1.088]
    ax.set_yticks(ticks,[f"{v:g}" for v in ticks])
    ax.set_xticks([0,1],[d+" MiB" for d in dims])
    ax.tick_params(axis="x",length=0,pad=2,labelsize=8)
    ax.tick_params(axis="y",length=2.6,pad=1.7,labelsize=7.8)
    ax.set_axisbelow(True)
    ax.grid(axis="y",color="#d6dbdf",lw=.5)
    ax.axvline(.5,ls=":",color="#c0c8ca",lw=.6)
    for (i,j),values in vals.items():
        a,b,c = min(values),median(values),max(values)
        _,color,hatch = FOUR[j]
        x = i+(j-1.5)*.207
        ax.bar(x,b,width=.19,color=color,edgecolor="white",lw=.34,hatch=hatch,zorder=2)
        ax.errorbar(x,b,yerr=[[b-a],[c-b]],fmt="none",ecolor=INK,
                    capsize=2.15,capthick=.7,elinewidth=.68,zorder=3)
        if drain:
            inc = group.mid(task,names[j]+"_"+dims[i],"inclusive_qps")/div
            ax.plot([x-.092,x+.092],[inc,inc],color="white",lw=2.8,zorder=4)
            ax.plot([x-.092,x+.092],[inc,inc],color=INK,lw=1.4,zorder=5)
    ax.set_xlabel(title,fontsize=8.6,labelpad=3.25)


def capacity(group):
    fig,axes = basis(True)
    peak = max(max(group.vals(t,k,"qps")) for t in data.SIZES for k in group.groups[t])/1e6
    for ax,t,title in zip(axes,data.SIZES,
            ("(a) 1M keys, 8.4M ops","(b) 10M keys, 8.4M ops","(c) 10M keys, 33.6M ops"),
            strict=True):
        panel(ax,group,t,data.BASE,data.WIDTHS,title,"qps",1e6,peak,True)
    return fig


def memory(group):
    fig,axes = basis(False)
    for ax,(caption,key,div) in zip(axes,[
            ("(a) Foreground (M ops/s)","qps",1e6),
            ("(b) Major faults (thousands)","major_faults",1000),
            ("(c) Slow reads (%)","slow_read_pct",1)],strict=True):
        panel(ax,group,"A",data.ARMS,data.BUDGETS,caption,key,div)
    return fig


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--check",action="store_true")
    p.add_argument("--only",choices=("memory","capacity"))
    a = p.parse_args()
    for name,plot,get,f in (("memory",memory,data.pressure,"memory_limit"),
                            ("capacity",capacity,data.buffers,"buffer_capacity")):
        if a.only and a.only!=name:
            continue
        fig = plot(get())
        buf = io.BytesIO()
        fig.savefig(buf,format="pdf",metadata={"CreationDate":None,"ModDate":None})
        path = HERE/(f+".pdf")
        if a.check:
            require(buf.getvalue()==path.read_bytes(),path)
        else:
            path.write_bytes(buf.getvalue())
        plt.close(fig)

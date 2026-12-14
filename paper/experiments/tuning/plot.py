"""Draw the resource screen, independent confirmation and matched large-database control."""
import argparse
import csv
import json
from pathlib import Path
from statistics import median

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.backends.backend_pdf import PdfPages
from matplotlib.colors import LinearSegmentedColormap, TwoSlopeNorm
from matplotlib.ticker import FuncFormatter
import numpy as np


HERE=Path(__file__).resolve().parent
LABELS={"hit":"Uniform hits","C":"YCSB C","miss90":"90% misses"}
COLORS={"hit":"#006a71","C":"#315585","miss90":"#ac5821"}
plt.rcParams.update({"font.family":"DejaVu Sans","font.size":9,"axes.spines.top":False,
                     "axes.spines.right":False,"pdf.fonttype":42,"ps.fonttype":42})


def records(path):
    with path.open(newline="") as f:
        return list(csv.DictReader(f))


def key(row):
    return tuple(int(row[k]) for k in ("records","value_bytes","budget_mib","threads"))


def condition(cfg):
    n,v,m,t=cfg
    return f"{n/1e6:g}M  ·  {v} B  ·  {m:,} MiB  ·  {t}T"


def heatmaps(options,study):
    proto=study["protocol"]
    profiles=proto["profiles_n_valueB_memoryMiB"]
    threads=proto["threads"]
    lookup={(key(r),r["workload"]):float(r["median_ratio"]) for r in options if r["stage"]=="screen"}
    cmap=LinearSegmentedColormap.from_list("relative",[(0,"#c08258"),(.5,"#fffaf2"),(.72,"#80b8b1"),(1,"#00525e")])
    cmap.set_bad("#dedede")
    norm=TwoSlopeNorm(vmin=min(.5,min(lookup.values())-.02),vcenter=1.,
                     vmax=max(2.,np.ceil(max(lookup.values())*4)/4))
    fig,axes=plt.subplots(1,3,figsize=(10.7,5.05))
    for i,(ax,name) in enumerate(zip(axes,LABELS)):
        cells=np.array([[lookup.get(((*p,t),name),np.nan) for t in threads] for p in profiles])
        image=ax.imshow(cells,cmap=cmap,norm=norm,aspect="auto",interpolation="none")
        for y,values in enumerate(cells):
            for x,v in enumerate(values):
                col="black" if np.isnan(v) or np.dot(cmap(norm(v))[:3],[.299,.587,.114])>.58 else "white"
                ax.text(x,y,"—" if np.isnan(v) else f"{v:.2f}",ha="center",va="center",color=col)
        ax.set_xticks(range(len(threads)),threads)
        ax.set_yticks(range(len(profiles)),[f"{n/1e6:g}M  ·  {v} B  ·  {m:,} MiB" for n,v,m in profiles] if i==0 else [])
        ax.set_title(LABELS[name],fontweight="bold",pad=9)
        ax.tick_params(length=0,pad=5)
        for spine in ax.spines.values():
            spine.set_visible(False)
    fig.subplots_adjust(left=.205,right=.932,bottom=.21,top=.81,wspace=.115)
    bar=fig.colorbar(image,cax=fig.add_axes([.945,.21,.013,.60]))
    bar.ax.tick_params(labelsize=8)
    fig.text(.205,.938,"Screening throughput relative to tuned RocksDB",fontsize=15,fontweight="bold")
    fig.text(.205,.875,"Rows give records, value size and total memory. Columns give read threads.",fontsize=10)
    fig.text(.205,.098,"One fresh load per engine and profile. Each cell uses 4 million requests and the faster of two RocksDB caches.")
    fig.text(.205,.049,"A ratio above 1 favors RouteLSM. Both engines receive the same total memory budget, including filesystem pages.")
    return fig


def heldout(pairs,study):
    select=study["selection"]
    common=tuple(select["winners"]["balanced"])
    reference=tuple(study["protocol"]["reference"])
    fig,axes=plt.subplots(3,1,figsize=(10.7,7.35),sharex=True)
    fig.subplots_adjust(left=.323,right=.96,top=.84,bottom=.13,hspace=.90)
    for ax,workload in zip(axes,LABELS):
        configs=list(dict.fromkeys([reference,common,tuple(select["winners"][workload])]))
        for idx,config in enumerate(configs):
            for ops,dy,face in [(4_000_000,-.115,"white"),(16_000_000,.115,COLORS[workload])]:
                x=[float(r["ratio"]) for r in pairs if r["workload"]==workload and key(r)==config and int(r["operations"])==ops]
                if not x:
                    continue
                mid=median(x)
                ax.errorbar(mid,idx+dy,xerr=[[mid-min(x)],[max(x)-mid]],fmt="o",ms=5.5,
                            markerfacecolor=face,color=COLORS[workload],capsize=3,elinewidth=1.1,zorder=3)
        ax.axvline(1,color="#646a6a",lw=.9,ls="--",zorder=0)
        ax.set_ylim(-.50,len(configs)-.50)
        ax.set_yticks(range(len(configs)),[condition(c) for c in configs])
        ax.tick_params(axis="y",length=0,pad=7)
        ax.grid(axis="x",color="#dee0df",lw=.6)
        ax.set_title(LABELS[workload],loc="left",fontweight="bold",fontsize=10,pad=5)
        ax.spines["left"].set_visible(False)
    fig.text(.09,.944,"Independent confirmation on fresh databases",fontsize=15,fontweight="bold")
    fig.text(.09,.889,"Rows identify records, value bytes, total memory and threads. Each point is a median of paired throughput ratios.")
    axes[-1].set_xlabel("RouteLSM / RocksDB throughput")
    fig.text(.09,.039,"Hollow points show 4 million operations and filled points show 16 million. Whiskers span the observed load/read pairs.")
    return fig


def large_memory(pairs, study):
    fixed = study['large_memory_protocol']
    limits = fixed['limits_mib']
    x = np.arange(len(limits))
    measurements = {(int(p['load']), int(p['budget_mib'])): p for p in pairs}
    fig, (relative, rates) = plt.subplots(1, 2, figsize=(10.7, 5.05))
    fig.subplots_adjust(left=.105, right=.968, top=.78, bottom=.23, wspace=.31)
    relative.axhline(1, color='#69706f', lw=.9, ls='--')
    for load, _ in fixed['seeds']:
        by_cap = [float(measurements[load, b]['ratio']) if (load, b) in measurements else np.nan for b in limits]
        relative.plot(x, by_cap, 'o-', color='#9ba9a9', ms=4, lw=1, alpha=.85)
    def sample(cap, field):
        return [float(p[field]) for p in pairs if int(p['budget_mib']) == cap]
    mid = [median(s) if (s := sample(b, 'ratio')) else np.nan for b in limits]
    relative.plot(x, mid, 'D-', ms=6, lw=2.2, color='#006a71', label='Paired median')
    relative.set_ylabel('RouteLSM / RocksDB throughput')
    relative.legend(loc='best', frameon=False)
    relative.set_title('Relative throughput', loc='left', fontweight='bold')
    for delta, engine, name, color in [(-.045, 'route', 'RouteLSM', '#006a71'), (.045, 'upstream', 'RocksDB', '#344d76')]:
        medians = []
        low = []
        high = []
        for b in limits:
            group = [v / 1e6 for v in sample(b, engine + '_qps')]
            m = median(group) if group else np.nan
            medians.append(m)
            low.append(m - min(group) if group else np.nan)
            high.append(max(group) - m if group else np.nan)
        rates.errorbar(x + delta, medians, yerr=[low,high], fmt='o-', ms=5, color=color, lw=1.6,
                       capsize=4, label=name)
    if pairs:
        rates.set_yscale('log')
        rates.yaxis.set_major_formatter(FuncFormatter(lambda tick, _: f'{tick:g}'))
    rates.set_ylabel('Million Gets/s (log scale)')
    rates.legend(loc='best', frameon=False)
    rates.set_title('Absolute throughput', loc='left', fontweight='bold')
    for ax in (relative, rates):
        ax.set_xticks(x, [f'{size / 1024:g} GiB' for size in limits])
        ax.set_xlim(-.23, len(limits)-.77)
        ax.set_xlabel('Total memory limit')
        ax.grid(axis='y', color='#dbe0de', lw=.6)
        ax.set_axisbelow(True)
    fig.text(.105,.93,'Memory sensitivity at ten million records',fontsize=15,fontweight='bold')
    fig.text(.105,.865,'32-byte keys, 256-byte values, eight readers and 3.2 million uniform successful Gets per run.')
    fig.text(.105,.095,'Each gray line connects the same load/read seed at both budgets. Whiskers give the observed range across paired loads.')
    fig.text(.105,.046,'A full scan precedes the timed reads. Both engines use mmap and zero data-block cache at both memory limits.')
    return fig


def thread_scaling(rows):
    fig, (rates, ratios) = plt.subplots(1, 2, figsize=(10.7, 5.05))
    fig.subplots_adjust(left=.10, right=.962, top=.78, bottom=.24, wspace=.30)
    rows=sorted(rows,key=lambda r:r['threads'])
    x=np.array([r['threads'] for r in rows])
    for engine,name,color in [('route','RouteLSM','#006a71'),('upstream','RocksDB','#344d76')]:
        rates.plot(x,[r[engine+'_qps']/1e6 for r in rows],'o-',label=name,color=color,lw=1.8)
    rates.set_ylabel('Million Gets/s')
    rates.set_ylim(bottom=0)
    rates.legend(loc='upper left',frameon=False)
    rates.set_title('Absolute throughput',loc='left',fontweight='bold')
    mids=[r['median_ratio'] for r in rows]
    ratios.errorbar(x,mids,yerr=[[m-r['minimum'] for m,r in zip(mids,rows)],
                                  [r['maximum']-m for m,r in zip(mids,rows)]],fmt='o-',
                    lw=1.6,ms=5,color='#006a71',capsize=4)
    ratios.axhline(1,color='#69706f',lw=.9,ls='--')
    ratios.set_ylabel('RouteLSM / RocksDB throughput')
    ratios.set_title('Median paired ratio and observed range',loc='left',fontweight='bold')
    for ax in (rates,ratios):
        ax.set_xticks(x,[str(r['threads']) for r in rows])
        ax.set_xlabel('Read threads')
        ax.grid(axis='y',color='#dbe0de',lw=.6)
        ax.set_axisbelow(True)
    row=rows[0]
    fig.text(.10,.93,'Thread scaling with fixed readers',fontsize=15,fontweight='bold')
    fig.text(.10,.865,f"{row['records']:,} records, 32-byte keys, {row['value_bytes']}-byte values and a {row['budget_mib']} MiB total memory budget.")
    fig.text(.10,.098,'Each thread count serves 16 million uniform hits on the same three pairs of databases after a fresh full scan.')
    fig.text(.10,.048,f"RouteLSM uses interval {row['route_restart']} and zero block cache. RocksDB uses interval {row['upstream_restart']} and a {row['upstream_cache_mib']} MiB block cache.")
    return fig


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--data",type=Path,default=HERE/"results")
    p.add_argument("--preview",type=Path)
    a=p.parse_args()
    study=json.loads((a.data/"study.json").read_text())
    figs=[heatmaps(records(a.data/"configurations.csv"),study),heldout(records(a.data/"confirmation_pairs.csv"),study)]
    if study.get('large_memory_protocol') and (a.data/'large_memory_pairs.csv').exists():
        figs.append(large_memory(records(a.data/'large_memory_pairs.csv'), study))
    if study.get('uniform_threads_results'):
        figs.append(thread_scaling(study['uniform_threads_results']))
    with PdfPages(a.data/"parameter_search.pdf",metadata={"Title":"RouteLSM parameter sensitivity","CreationDate":None}) as pdf:
        for i,fig in enumerate(figs,1):
            pdf.savefig(fig)
            if a.preview:
                a.preview.mkdir(exist_ok=True,parents=True)
                fig.savefig(a.preview/f"page-{i}.png",dpi=135)
            plt.close(fig)

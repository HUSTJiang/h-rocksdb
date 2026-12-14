"""Show all matched long B runs with independent time axes starting at worker release."""
import argparse
import csv
import math
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
from matplotlib import pyplot as plt
from matplotlib.lines import Line2D
from matplotlib.patches import Patch
from matplotlib.ticker import MaxNLocator

HERE = Path(__file__).resolve().parent
ROUTE = '#006c70'
ROCKS = '#ad501b'
MERGE = '#574790'
DRAIN = '#e0ecee'
plt.rcParams.update({'font.family':'DejaVu Sans', 'font.size':8,
                     'axes.spines.top':False, 'axes.spines.right':False,
                     'axes.edgecolor':'#47494d', 'pdf.fonttype':42})


def rows(path):
    with path.open(newline='') as f:
        return [r for r in csv.DictReader(f) if r['phase']=='B']


def series(windows,seconds,seed,size,engine):
    def match(row):
        return row['engine']==engine and int(row['write_buffer_mib'])==size and row['load_seed']==seed
    summary, = filter(match,windows)
    history = list(filter(match,seconds))
    n = int(summary['full_seconds'])
    assert len(history)>=n
    complete = [int(h['ops'])/1e6 for h in history[:n]]
    times, rates, marks = [], [], []
    prev_time, prev_bytes, jobs = 0, 0, 0
    for s in history:
        if not s['sample_s']:
            break
        t, b = float(s['sample_s']), int(s['read_bytes'])
        times.append((prev_time+t)/2)
        rates.append((b-prev_bytes)/(t-prev_time)/2**20)
        if s['sink_jobs'] and int(s['sink_jobs'])>jobs:
            marks.append(t)
            jobs=int(s['sink_jobs'])
        prev_time,prev_bytes=t,b
    return (complete, times, rates, marks, float(summary['seconds']), float(summary['inclusive_seconds']))


def draw(data,output):
    windows = rows(data/'windows.csv')
    seconds = rows(data/'seconds.csv')
    seeds = list(dict.fromkeys(w['load_seed'] for w in windows))
    assert len(seeds)==3 and len(windows)==12
    runs = {}
    for seed in seeds:
        for size in (4,16):
            for engine in ('route','upstream'):
                runs[seed,size,engine] = series(windows,seconds,seed,size,engine)
    qmax = math.ceil(2*max(max(r[0]) for r in runs.values()))/2
    rmax = math.ceil(max(max(r[2]) for r in runs.values())/100)*100
    fig=plt.figure(figsize=(7.5,8.0))
    grid=fig.add_gridspec(3,2, left=.09,right=.975,bottom=.067,top=.899,wspace=.18,hspace=.47)
    for row,seed in enumerate(seeds):
        for col,size in enumerate((4,16)):
            pair = grid[row,col].subgridspec(2,1,height_ratios=[1.5,1],hspace=.09)
            top = fig.add_subplot(pair[0])
            io = fig.add_subplot(pair[1],sharex=top)
            top.set_title(f'Load {seed}   /   {size} MiB',fontsize=9,pad=6)
            xmax=max(runs[seed,size,e][-1] for e in ('route','upstream'))
            top.set_xlim(0, xmax*1.018)
            top.set_ylim(0, qmax*1.14)
            io.set_ylim(0, rmax*1.08)
            for ax in (top,io):
                ax.grid(axis='y',linewidth=.45,color='#d6d9df')
                ax.set_axisbelow(True)
                ax.tick_params(axis='both',labelsize=7.2,width=.6,length=2)
                ax.xaxis.set_major_locator(MaxNLocator(6,integer=True))
                ax.yaxis.set_major_locator(MaxNLocator(3,steps=[1,2,2.5,5,10]))
            top.tick_params(labelbottom=False)
            if col==0:
                top.set_ylabel('M txn/s')
                io.set_ylabel('MiB/s')
            if row==2:
                io.set_xlabel('Elapsed time (s)')
            for engine,color,ls in [('upstream',ROCKS,'--'), ('route',ROUTE,'-')]:
                q,t,rate,marks,fg,end = runs[seed,size,engine]
                if engine=='route':
                    for ax in (top,io):
                        ax.axvspan(fg,end,color=DRAIN,lw=0,zorder=-1)
                        for x in marks:
                            ax.axvline(x,color=MERGE,lw=.55,alpha=.48)
                    top.scatter(marks,[qmax*1.07]*len(marks),s=14,color=MERGE,marker='v',lw=0,zorder=5)
                top.stairs(q,range(len(q)+1),baseline=None,lw=1.1,ls=ls,color=color)
                io.plot(t,rate,ls=ls,color=color,lw=1.05)
    icons = [Line2D([],[],lw=1.4,color=ROUTE),Line2D([],[],lw=1.4,ls='--',color=ROCKS),
             Line2D([],[],lw=0,color=MERGE,marker='v',ms=5), Patch(color=DRAIN)]
    fig.legend(icons,['RouteLSM','RocksDB','Bottom job observed','RouteLSM drain'],
               ncol=4,loc='upper center',bbox_to_anchor=(.5,.998),frameon=False,columnspacing=1.8)
    fig.text(.5,.948,'One-second completions (upper) and process storage reads (lower)',
             ha='center',fontsize=8.3,color='#35444b')
    fig.savefig(output,metadata={'CreationDate':None})
    plt.close(fig)


if __name__=='__main__':
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--data',type=Path,default=HERE/'results')
    p.add_argument('--output',type=Path,default=HERE/'results/history.pdf')
    args=p.parse_args()
    draw(args.data,args.output)

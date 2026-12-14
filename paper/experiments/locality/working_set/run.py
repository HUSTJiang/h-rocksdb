"""Scale/working-set boundary with symmetric cgroups containing each fresh load."""
from pathlib import Path
import csv
import hashlib
import json
import os
import re
import subprocess
import sys
import time
from statistics import median

ROOT=Path(__file__).resolve().parent
SEEDS=((2711,2801),(2713,2803),(2719,2805))
# value bytes, population, operations/worker/segment (uniform, hot), warm/worker, seeds.
CELLS=((80,1_000_000,(2_000_000,2_000_000),256_000,3),
       (80,2_000_000,(750_000,1_500_000),160_000,3),
       (80,8_000_000,(120_000,700_000),65_536,3),
       (256,500_000,(2_000_000,2_000_000),256_000,2),
       (256,4_000_000,(120_000,700_000),65_536,2))
def dump(p,x):p.write_text(json.dumps(x,indent=2)+'\n')
def read(p):return json.loads(p.read_text())
def sample(g):
    st=dict(l.split() for l in (g/'memory.stat').read_text().splitlines())
    v={k:int((g/k).read_text()) for k in ('memory.current','memory.peak','memory.swap.current')}
    events=dict(l.split() for l in (g/'memory.events').read_text().splitlines())
    return v|{k:int(st[k]) for k in ('anon','file','pgmajfault')}|{k:int(events[k]) for k in ('oom','oom_kill')}
def command(args,path,g):
    with path.open('x') as f,path.with_suffix('.mem.jsonl').open('x') as m:
        print('cmd',*args,file=f,flush=True);p=subprocess.Popen(args,stdout=f,stderr=subprocess.STDOUT)
        while p.poll() is None:
            print(json.dumps(sample(g)),file=m,flush=True)
            try:p.wait(timeout=.5)
            except subprocess.TimeoutExpired:pass
        if p.returncode:
            events=dict(l.split() for l in (g/'memory.events').read_text().splitlines())
            dump(path.with_suffix('.failure.json'),dict(code=p.returncode,events=events,last=sample(g),phase=path.name,log=path.read_text()[-1200:]))
            raise RuntimeError((path.name,p.returncode,events))
    return path.read_text()
def inventory(p):return {f.name:(f.stat().st_size,f.stat().st_mtime_ns) for f in p.glob('*.sst')}
def inner(cfg):
    out=Path(cfg['out']);out.mkdir(exist_ok=False);dump(out/'plan.json',cfg)
    g=Path('/sys/fs/cgroup')/Path('/proc/self/cgroup').read_text().strip().split('::')[1].lstrip('/')
    assert (g/'memory.max').read_text().strip()=='268435456' and (g/'memory.swap.max').read_text().strip()=='0'
    assert os.sched_getaffinity(0)==set(range(16))
    n=cfg['n'];v=cfg['v'];engine=cfg['engine'];seed=cfg['load'];read_seed=cfg['read'];exe=ROOT/(engine+str(v));db=out/'db'
    assert hashlib.file_digest(exe.open('rb'),'sha256').hexdigest()==cfg['executable_sha256']
    t0=time.monotonic()
    log=command([exe,'load',db,str(n),str(seed)],out/'load.log',g)
    assert f'loaded n={n} seed={seed}' in log
    load_sec=time.monotonic()-t0;initial=inventory(db);assert initial
    total=sum(v[0] for v in initial.values())
    dump(out/'ssts.json',dict(inventory=initial,total=total,load_s=load_sec))
    measured=[]
    for kind in cfg['order']:
        per=cfg['ops'][kind=='hot'];p=out/(kind+'.log')
        raw=command([exe,'run',db,str(n),str(seed),str(read_seed),str(per),str(cfg['warm']),kind],p,g)
        assert inventory(db)==initial
        phases={}
        for m in re.findall(r'^phase=.*$',raw,re.M):
            d=dict(x.split('=') for x in m.split());ph=d.pop('phase');phases[ph]={k:float(v) if k in ('seconds','qps') else int(v) for k,v in d.items()}
        assert set(phases)=={'warm','first','second'} and all(phases[p]['ops']==per*8 for p in ('first','second'))
        hist={}
        for m in re.findall(r'^histogram=(?:first|second) .*$',raw,re.M):
            for pair in m.split()[1:]:
                delay,h=map(int,pair.split(':'));hist[delay]=hist.get(delay,0)+h
        count=sum(hist.values());acc=0;p99=0
        for b,h in sorted(hist.items()):
            acc+=h
            if acc*100>=99*count:p99=b;break
        a,b=phases['first'],phases['second'];ops=a['ops']+b['ops'];assert count==a['hist']+b['hist']
        row={k:cfg[k] for k in ('engine','n','v','load','read')}|dict(kind=kind,ops=ops,seconds=a['seconds']+b['seconds'],p99=p99,bytes=total,load_s=load_sec,phases=phases,hot_fraction=(a['hot_ids']+b['hot_ids'])/ops)
        for k in ('read_bytes','major','minor','nvme_read_bytes'):row[k]=a[k]+b[k]
        row['qps']=ops/row['seconds'];row['last_first']=b['qps']/a['qps'];measured.append(row);dump(out/'measures.json',measured)
    events=dict(l.split() for l in (g/'memory.events').read_text().splitlines());dump(out/'scope.json',dict(events=events,last=sample(g)))
    assert int(events['oom_kill'])==0
def summarize(out):
    failures=[];rows=[]
    for p in sorted(out.glob('*/plan.json')):
        cfg=read(p);loc=p.parent
        fs=list(loc.glob('*.failure.json'));done=loc/'scope.json'
        if fs or not done.exists():
            failures.append(dict(engine=cfg['engine'],n=cfg['n'],v=cfg['v'],load=cfg['load'],state=[read(f) for f in fs] or ['scope did not complete']))
        else:rows+=read(loc/'measures.json')
    pairs=[]
    for r in rows:
        if r['engine']!='route':continue
        matches=[x for x in rows if x['engine']=='upstream' and all(x[k]==r[k] for k in ('n','v','load','kind'))]
        if not matches:continue
        n,=matches
        for phase in ('warm','first','second'):
            for k in ('hash','ops','hot_ids'):assert r['phases'][phase][k]==n['phases'][phase][k]
        p={k:r[k] for k in ('n','v','load','read','kind','ops','hot_fraction')}
        for e,x in (('route',r),('upstream',n)):
            for k in ('bytes','qps','p99','seconds','last_first'):p[e+'_'+k]=x[k]
            for k in ('read_bytes','major','minor','nvme_read_bytes'):p[e+'_'+k+'_per_get']=x[k]/x['ops']
        p['ratio']=r['qps']/n['qps'];pairs.append(p)
    dump(out/'all.json',rows);dump(out/'failures.json',failures)
    if pairs:
        with (out/'paired.csv').open('w',newline='') as f:
            w=csv.DictWriter(f,fieldnames=pairs[0]);w.writeheader();w.writerows(pairs)
def run(name):
    out=ROOT/name;out.mkdir(exist_ok=False)
    dump(out/'protocol.json',dict(seeds=SEEDS,cells=CELLS,hot='95 percent of operations uniformly target lowest numeric 1 percent IDs. Numeric IDs encoded LE then padded; disk pages can be interleaved.',warm='request-matched, per-worker settings, followed by two independent segments on same DB',device='nvme0n1 system-wide 512B sectors; separate from /proc/self/io read_bytes',limit_mib=256,swap_mib=0,stop='Same-engine identical setting with two explicitly recorded load OOM kills omits third. No read throughput on failed database.'))
    for i,(l,r) in enumerate(SEEDS):
        for j,(v,n,ops,w,num_seeds) in enumerate(CELLS):
            if i>=num_seeds:continue
            if (ROOT/'pause_after_pair').exists():
                print(time.strftime('%H:%M:%S'),'paused at paired-fixture boundary',flush=True)
                while (ROOT/'pause_after_pair').exists():time.sleep(1)
                print(time.strftime('%H:%M:%S'),'resuming',flush=True)
            for e in (('route','upstream') if (i+j)%2==0 else ('upstream','route')):
                # Two independent explicit OOM kills at the same setting are a registered resource boundary.
                prev=[r for f in out.glob(f'v{v}-n{n}-{e}-*/load.failure.json') for r in [read(f)] if int(r.get('events',{}).get('oom_kill',0))>0]
                if len(prev)>=2:
                    print('budget-bound, omit third identical load',v,n,e,l,flush=True);continue
                tag=f'v{v}-n{n}-{e}-s{l}';cfg=dict(engine=e,n=n,v=v,load=l,read=r,ops=ops,warm=w,out=str(out/tag),order=['uniform','hot'] if (i+j)%2==0 else ['hot','uniform'])
                cfg['executable_sha256']=read(ROOT/'provenance.json')[str(v)]['binaries'][e]
                print(time.strftime('%H:%M:%S'),tag,flush=True)
                args=['systemd-run','--user','--scope','--quiet','-p','MemoryMax=256M','-p','MemorySwapMax=0','taskset','-c','0-15',sys.executable,__file__,'scope',json.dumps(cfg)]
                with (out/(tag+'.log')).open('x') as f:x=subprocess.run(args,stdout=f,stderr=subprocess.STDOUT)
                if x.returncode:print('failed',tag,x.returncode,flush=True)
            summarize(out)
    summarize(out)
if __name__=='__main__':
    if sys.argv[1]=='scope':inner(json.loads(sys.argv[2]))
    elif sys.argv[1]=='summary':summarize(ROOT/sys.argv[2])
    else:run(sys.argv[1])

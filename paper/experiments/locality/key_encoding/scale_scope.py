"""Cgroup counters and symmetric measurement windows reused from E3."""
from pathlib import Path
import hashlib
import json
import os
import re
import subprocess
import time

ROOT = Path(__file__).resolve().parent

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
    assert os.sched_getaffinity(0)==set(cfg['cpus'])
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

"""Audit diagnostic thread-CPU accounting independently of throughput results."""
import argparse
from collections import defaultdict
from datetime import datetime
import gzip
import json
from pathlib import Path
import re
from statistics import median
from zoneinfo import ZoneInfo

import diagnose
import single
from diagnose import CFG,EX,HERE,SEEDS,require,sha,suite
from report_b import events,table,window

GROUPS=('experiment','hash_once','sorted_once')
NAMES=('hash','sorted','hash_once','sorted_once')
PHASES=('load','run')


def read(f):
    return json.loads(f.read_text())


def capture(root,tz):
    data={'timezone':tz,'groups':{}}
    for group in GROUPS:
        path=root/group
        protocol=read(path/'registration.json')
        records=[]
        for cell in protocol['cells']:
            d=path/cell['tag']
            item=read(d/'complete.json')
            for phase in PHASES:
                item[phase]=(d/(phase+'.log')).read_text()
                item[phase+'_inventory']=read(d/(phase+'.inventory.json'))
            details=events(d/'db')
            for log,src in zip(details['logs'],sorted((d/'db').glob('rocksdb-*.log'))):
                log['bounds']=[s for s in src.read_text().splitlines()
                               if 'Flushing memtable with next log file:' in s or
                               'Level-0 epoch flush:' in s]
            item['engine_details']=details
            records.append(item)
        data['groups'][group]={'plan':protocol,'records':records}
    return data


def timestamp(line,tz):
    time,tid=line.split()[:2]
    stamp=datetime.strptime(time,'%Y/%m/%d-%H:%M:%S.%f').replace(tzinfo=tz)
    return int(stamp.timestamp())*1000000+stamp.microsecond,int(tid)


def jobs(log,tz):
    starts=defaultdict(list)
    ok=[]
    done=[]
    totals={}
    for line in log['bounds']+log['events']:
        if 'EVENT_LOG_v1 ' in line:
            event=json.loads(line.split('EVENT_LOG_v1 ')[1])
            require(event['event']=='flush_finished','wrong event')
            done.append(event['job'])
            continue
        job=int(re.search(r'\[index\] \[JOB (\d+)\]',line)[1])
        stamp,tid=timestamp(line,tz)
        if 'Flushing memtable' in line:
            starts[job].append((stamp,tid))
        elif 'Level-0 epoch flush:' in line:
            require('status=OK' in line,'failed epoch output')
            ok.append(job)
        else:
            cpu=int(re.search(r'and (\d+) cpu microseconds',line)[1])
            require(job not in totals and cpu>0,'job CPU')
            totals[job]=(stamp,tid,cpu)
    require(sorted(totals)==sorted(starts)==sorted(done)==sorted(ok),'flush events mismatch')
    for job,(end,tid,cpu) in totals.items():
        times=starts[job]
        require(all(t==tid and stamp<=end for stamp,t in times),'flush thread')
        yield job,times[0][0],end,tid,cpu,len(times)


def account(cell,phase,log,raw,updates,tz):
    name=cell['arm']
    once=name.endswith('_once')
    vec=name.startswith('sorted')
    lines=[s for s in raw.splitlines() if s.startswith('ITER ')]
    require(len(lines)==raw.count('ITER ')>0,'truncated probe records')
    probes=[{k:int(v) for k,v in (pair.split('=') for pair in s.split()[1:])} for s in lines]
    for p in probes:
        require(p['entries']>0 and p['vec']==vec and p['total_ns']>0 and
                0<=p['visit_ns']+p['sort_ns']<=p['total_ns'],'counter bounds')
        if vec:
            require(p['capacity']>=p['entries'] and min(p['visit_ns'],p['sort_ns'])>0,'sorted data')
        else:
            require(p['capacity']==p['visit_ns']==p['sort_ns']==0,'unexpected vector data')
    job_count=nr_tables=logged_us=discarded=consumed=0
    seen=set()
    for job,start,end,tid,cpu,count in jobs(log,tz):
        slot=[i for i,p in enumerate(probes) if p['tid']==tid and start<=p['us']<=end]
        expected=count*(1 if once else 2)
        require(len(slot)==expected and seen.isdisjoint(slot),
                f"{cell['tag']} {phase} job {job} expected {expected} unique calls, got {len(slot)}")
        seen.update(slot)
        calls=[probes[i] for i in slot]
        if not once:
            require([p['entries'] for p in calls[:count]]==[p['entries'] for p in calls[count:]],
                    'two constructions should see the same records')
            discarded+=sum(p['total_ns'] for p in calls[:count])
        consumed+=sum(p['total_ns'] for p in calls[-count:])
        require(sum(p['total_ns'] for p in calls)<=cpu*1000,'iterator outside logged CPU budget')
        job_count+=1
        nr_tables+=count
        logged_us+=cpu
    total=sum(p['total_ns'] for p in probes)
    entries=sum(p['entries'] for p in probes)
    require(len(seen)==len(probes) and total==discarded+consumed,'unattributed iterator')
    require(entries==updates*(1 if once else 2),'iterator records vs inserted versions')
    return dict(phase=phase,load=cell['load'],read=cell['read'],arm=name,updates=updates,
                jobs=job_count,tables=nr_tables,calls=len(probes),entries=entries,
                max_entries=max(p['entries'] for p in probes),
                max_capacity=max(p['capacity'] for p in probes) if vec else '',
                max_pointer_bytes=max(p['capacity']*8 for p in probes) if vec else '',
                visit_ns=sum(p['visit_ns'] for p in probes) if vec else '',
                sort_ns=sum(p['sort_ns'] for p in probes) if vec else '',
                discarded_ns=discarded,consumed_ns=consumed,iterator_ns=total,
                flush_cpu_us=logged_us,residual_ns=logged_us*1000-total,
                iterator_share=total/(1000*logged_us))


def analyze(data):
    tz=ZoneInfo(data['timezone'])
    groups=data['groups']
    require(list(groups)==list(GROUPS),'registration groups')
    orig=groups['experiment']['plan']
    require(orig['official']['patch']==sha(HERE.parent/'ordered.patch') and
            orig['official']['flags']==read(EX/'ycsb/compiler.json')['compile'],'ordered inputs')
    require(groups['hash_once']['plan']['official']==groups['sorted_once']['plan']['official'],
            'inconsistent single-build manifests')
    streams={}
    rows=[]
    for group in GROUPS:
        plan=groups[group]['plan']
        records=groups[group]['records']
        require(plan['settings']==CFG and plan['specs']=={k:sha(suite.spec(k)) for k in 'CB'},'inputs')
        if group=='experiment':
            expected=list(diagnose.cells())
            require(plan['drivers']==diagnose.inputs(),'drivers')
        else:
            expected=list(single.cells(group))
            rep=group.split('_')[0]
            require(plan['drivers']==single.sources() and plan['official']['parent']==orig['official']
                    and plan['official']['patch']==sha(HERE.parent/'single/flush.patch')
                    and plan['arms'][group]['obj']==orig['arms'][rep]['obj'],'single build identity')
        require(plan['cells']==expected and len(records)==len(expected),'schedule')
        for cell,item in zip(expected,records):
            name=cell['arm']
            old=plan['official']['arms'][name]
            probe=plan['arms'][name]
            require(probe['library']!=old['library'] and all(
                probe['files'][k]!=old['files'][k] for k in ('route_get','route_mix')),'binary identity')
            checked,ident=window('memory',cell,item,policy='hash')
            key=cell['load'],cell['read']
            require(streams.setdefault(key,ident)==ident,'unmatched streams')
            logs=item['engine_details']['logs']
            require(not logs[2]['bounds'],'unexpected flush during verification')
            for i,phase in enumerate(PHASES):
                count=CFG['records'] if phase=='load' else checked['updates']
                r=account(cell,phase,logs[i],item[phase],count,tz)
                if i:
                    require((r['jobs'],r['flush_cpu_us'])==(checked['flush_count'],checked['flush_cpu_us']),
                            'native CPU discrepancy')
                rows.append(r)
    require(len(rows)==32 and sorted(streams)==sorted(SEEDS),'grid')
    return rows


def compare_binaries(data,root):
    for group,name,subdir in (('experiment','b','.'),('sorted_once','single','single')):
        if root:
            b=read(root/name/'registration.json')['binaries']
        else:
            path=HERE.parent/subdir/'evidence.json.gz'
            b=json.loads(gzip.decompress(path.read_bytes()))['protocol']['binaries']
        require(b==data['groups'][group]['plan']['official'],'published binaries '+group)


def report(rows):
    for phase in PHASES:
        group=[r for r in rows if r['phase']==phase]
        for name in NAMES:
            sel=[r for r in group if r['arm']==name]
            print(phase,name,'jobs',sum(r['jobs'] for r in sel),'calls',sum(r['calls'] for r in sel),
                  'entries',sum(r['entries'] for r in sel),'capacity',max(r['max_capacity'] for r in sel))
            print('  median',*[f"{key.rsplit('_',1)[0]}_{'ms' if scale>1 else 'pct'}={median(r[key] for r in sel)/scale:.3f}"
                  for key,scale in [('visit_ns',1e6),('sort_ns',1e6),('discarded_ns',1e6),
                    ('consumed_ns',1e6),('iterator_ns',1e6),('flush_cpu_us',1e3),
                    ('residual_ns',1e6),('iterator_share',.01)] if sel[0][key]!=''])
        by={(r['load'],r['arm']):r for r in group}
        for a,b in [('sorted','hash'),('hash_once','hash'),('sorted_once','sorted'),
                    ('sorted_once','hash_once'),('sorted_once','hash')]:
            for key in ['iterator_ns','flush_cpu_us']:
                vals=[by[load,a][key]/by[load,b][key] for load,_ in SEEDS]
                print(phase,a+'/'+b,key,f'{median(vals):.4f} [{min(vals):.4f}, {max(vals):.4f}]')


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--collect',type=Path)
    parser.add_argument('--timezone',default='Asia/Shanghai')
    parser.add_argument('--dest',type=Path,default=HERE)
    parser.add_argument('--match-paper',action='store_true',help='Check both parent build manifests')
    parser.add_argument('--registrations',type=Path,help='Match build/route-ordered registrations')
    args=parser.parse_args()
    evidence=args.dest/'diagnostics.json.gz'
    data=capture(args.collect,args.timezone) if args.collect else json.loads(gzip.decompress(evidence.read_bytes()))
    rows=analyze(data)
    if args.match_paper or args.registrations:
        compare_binaries(data,args.registrations)
    csv=args.dest/'cpu.csv'
    if args.collect:
        args.dest.mkdir(exist_ok=True,parents=True)
        evidence.write_bytes(gzip.compress(json.dumps(data).encode(),mtime=0))
        csv.write_text(table(rows))
    else:
        require(csv.read_text()==table(rows),'summary mismatch')
    report(rows)

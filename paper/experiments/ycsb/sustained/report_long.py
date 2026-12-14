"""Rebuild long-run CSVs from the original logs, or verify a portable archive."""
import argparse
from collections import Counter
import csv
import gzip
import hashlib
import io
import json
from pathlib import Path
from statistics import correlation, median

from build_long import HERE, YCSB, sha, sources
from run_long import COUNTS, SEEDS, configs, plan, require

MAINT = ('flushes', 'scatter_jobs', 'sink_jobs', 'input_sst', 'output_sst')
RATES = ('qps', 'inclusive_qps')


def read(path):
    return json.loads(path.read_text())


def hashed(data):
    return hashlib.sha256(data).hexdigest()


def engine_events(folder, engine):
    """Keep the transaction open's flush notices and write-control warnings."""
    db = folder/'db'
    if engine == 'route':
        logs = sorted(db.glob('rocksdb-*.log'))
    else:
        logs = sorted(db.glob('LOG.old.*')) + [db/'LOG']
    require(len(logs)==3, 'expected one engine log per open')
    log = logs[1]
    matches = ('"event": "flush_finished"', '[index] Stopping writes', '[index] Stalling writes')
    with log.open(errors='strict') as stream:
        lines = [s.rstrip() for s in stream if any(token in s for token in matches)]
    return dict(log_name=log.name,log_sha256=sha(log),lines=lines)


def extract(build, run, phase):
    provenance = read(build/'provenance.json')
    fixtures = plan(build, run, phase)
    require(fixtures == read(run/'protocol.json'), 'plan mismatch')
    evidence = []
    for c in fixtures:
        folder = Path(c['out'])
        require(read(folder/'config.json') == c, 'run / plan mismatch')
        cfg = {k:v for k,v in c.items() if k not in ('build','out')}
        evidence.append(dict(config=cfg, raw=(folder/'raw.log').read_text(), exit=read(folder/'exit.json'),
                             events=engine_events(folder,cfg['engine'])))
    return dict(provenance=provenance, records=evidence)


def parse_values(line):
    return {k: (float(v) if 'seconds' in k else int(v))
            for k,v in (field.split('=') for field in line.split()[1:])}


def quantiles(hist):
    total = sum(hist.values())
    p = {'n':total, 'p99':'', 'p999':'', 'over1999':hist.get(2000,0)}
    if total:
        for k, frac in (('p99',990), ('p999',999)):
            n = 0
            for us, count in sorted(hist.items()):
                n += count
                if n * 1000 >= frac * total:
                    p[k] = us
                    break
    return p


def parse_hist(data):
    expected = 0
    counts = [Counter(), Counter()]
    histograms = []
    for line in data:
        _, second, op, *fields = line.split()
        sec, op = int(second), int(op)
        require((sec,op) == divmod(expected,2), 'irregular histogram order')
        expected += 1
        h = {int(k):int(v) for k,v in (part.split('=') for part in fields)}
        require(len(h)==len(fields) and all(0<=k<=2000 and n>0 for k,n in h.items()), 'invalid histogram')
        counts[op].update(h)
        if op == 0:
            histograms.append({})
        name = ('read','update')[op]
        histograms[-1].update({name+'_'+k:v for k,v in quantiles(h).items()})
    require(expected>0 and expected%2==0, 'incomplete histograms')
    return list(map(quantiles, counts)), histograms


def parse(record):
    cfg, status, lines = record['config'], record['exit'], record['raw'].splitlines()
    def tagged(tag):
        return [line for line in lines if line.startswith(tag+' ')]
    route = cfg['engine']=='route'
    kind = 'RouteReadTable' if route else 'BlockBasedTable'
    table = f"TABLE {kind} restart={cfg['restart']} cache_mib={cfg['cache_mib']}"
    config = f"CONFIG {cfg['write_buffer_mib']<<20} {cfg['target_file_mib']<<20}"
    require(tagged('TABLE') == [table]*3 and tagged('CONFIG') == [config]*3, 'opening options changed')
    require(status['code']==status['oom']==status['oom_kill']==status['swap_bytes']==0, 'run failed')
    require(0<status['peak_bytes']<=cfg['memory'], 'unexpected memory')
    lifetimes = [float(s.split()[1]) for s in tagged('LIFETIME')]
    require(len(lifetimes)==3 and all(x>0 for x in lifetimes), 'lifetime coverage')
    epochs = list(map(parse_values,tagged('EPOCH')))
    require(len(epochs)==(3 if route else 0), 'incomplete epoch coverage')
    base, = map(parse_values, tagged('BASE'))
    require(all(v==0 for v in base.values()), 'nonzero initial counters')
    result, = map(parse_values, tagged('RESULT'))
    ops, phase = cfg['operations'], cfg['phase']
    require(result['records']==cfg['records'] and result['read']+result['update']==ops, 'incomplete run')
    require(abs(result['update']/ops - {'A':.5,'B':.05}[phase]) < .001, 'unexpected operation mix')
    seconds, inclusive = result['seconds'], result['inclusive_seconds']
    require(0<seconds<=inclusive<=lifetimes[1], 'invalid timing')
    trace = [line.split()[1:] for line in tagged('TRACE')]
    require([int(i) for i,_ in trace] == list(range(cfg['threads'])), 'missing traces')
    keys = {k:cfg[k] for k in ('phase','load_seed','request_seed','engine','write_buffer_mib')}
    row = dict(**keys, qps=ops/seconds, inclusive_qps=ops/inclusive, drain_s=inclusive-seconds,
               **result, trace_sha256=hashed(json.dumps(trace).encode()),
               peak_bytes=status['peak_bytes'], scope_s=status['scope_seconds'],
               load_s=lifetimes[0], verify_s=lifetimes[2])
    overall, chunks = parse_hist(tagged('BINS'))
    require(len(chunks)==1+int(seconds), 'histogram span differs')
    for name, info in zip(('read','update'),overall):
        require(info['n']==row[name] and info['p99']==row[name+'_p99'], 'histogram differs')
        for k in ('p999','over1999'):
            row[name+'_'+k] = info[k]
        for k in ('p99','p999'):
            row[name+'_'+k+'_right_censored'] = int(info[k]==2000)
    points = list(map(parse_values,tagged('POINT')))
    times = []
    previous = dict(ns=0,read_bytes=0,write_bytes=0,**base)
    for i, snap in enumerate(points,1):
        require(snap['tick']==i and snap['ns']>=1_000_000_000*i, 'bad clock')
        require(snap['stopped'] in (0,1) and snap['immutable'] >= 0, 'invalid write state')
        if route:
            require(all(previous[k]<=snap[k]<=epochs[1][k] for k in MAINT), 'nonmonotonic counters')
        for k in ('read_bytes','write_bytes'):
            require(snap[k]>=previous[k], 'nonmonotonic I/O')
        previous=snap
    for i in range(max(len(chunks),len(points))):
        chunk = chunks[i] if i<len(chunks) else None
        snap = points[i] if i<len(points) else {}
        actual = min(1, max(0,seconds-i))
        interval = dict(**keys, start_s=i, foreground_s=actual,
                        **{k:(chunk[k] if chunk else '') for k in chunks[0]})
        interval['ops'] = (chunk['read_n']+chunk['update_n']) if chunk else ''
        interval['sample_s'] = snap['ns']/1e9 if snap else ''
        for k in ('read_bytes','write_bytes','stopped','immutable',*MAINT):
            interval[k] = snap.get(k,'')
        times.append(interval)
    require(sum(x['ops'] or 0 for x in times)==ops, 'second counts')
    row['full_seconds']=int(seconds)
    row['stopped_samples']=sum(p['stopped'] for p in points if p['ns']<=seconds*1e9)
    row['max_lag_ms']=max((p['ns']/1e6-p['tick']*1000 for p in points),default=0)
    row['last_fg_sample_s']=max([p['ns']/1e9 for p in points if p['ns']<=seconds*1e9], default=0)
    row['load_sinks']=epochs[0]['sink_jobs'] if route else ''
    row['sinks_seen']=max([p['sink_jobs'] for p in points if p['ns']<=seconds*1e9],default=0) if route else ''
    during_drain = next((p for p in points if seconds<p['tick'] and p['ns']<=inclusive*1e9), None)
    row['first_drain_sample_s'] = during_drain['ns']/1e9 if during_drain else ''
    for k in MAINT:
        row[k]=epochs[1][k] if route else ''
        # If drain ended before a sample, zero remains a conservative lower bound.
        row['drain_min_'+k] = ((epochs[1][k]-during_drain[k] if during_drain else 0)
                              if route else '')
    log_lines = record['events']['lines']
    flush = [json.loads(line.split('EVENT_LOG_v1 ',1)[1])
             for line in log_lines if '"event": "flush_finished"' in line]
    require(flush and all(event['event']=='flush_finished' for event in flush), 'flush log')
    row['logged_flushes'] = len(flush)
    require(not route or len(flush)==row['flushes'], 'flush count discrepancy')
    row['stop_warnings'] = sum('[index] Stopping writes' in line for line in log_lines)
    row['delay_warnings'] = sum('[index] Stalling writes' in line for line in log_lines)
    row['stop_imm_warnings'] = sum('[index] Stopping writes' in line and 'immutable memtables' in line
                                   for line in log_lines)
    require(len(log_lines)==len(flush)+row['stop_warnings']+row['delay_warnings'],'event log')
    return row, times


def ranks(xs):
    """One-based average ranks, including ties."""
    order = sorted(range(len(xs)), key=xs.__getitem__)
    out = [0] * len(xs)
    i = 0
    while i < len(xs):
        j = i + 1
        while j < len(xs) and xs[order[j]] == xs[order[i]]:
            j += 1
        for index in order[i:j]:
            out[index] = (i+1+j)/2
        i = j
    return out


def pressure(history):
    """Compare same-second completions and process reads within one run."""
    observations = []
    previous = dict(sample_s=0.,read_bytes=0)
    for second in history:
        if second['foreground_s']!=1 or second['sample_s']=='':
            break
        dt = second['sample_s']-previous['sample_s']
        require(dt>0, 'nonpositive sampling interval')
        mbps = (second['read_bytes']-previous['read_bytes']) / (2**20*dt)
        observations.append((mbps,second['ops'],second['read_p99']))
        previous = second
    require(len(observations)>=4, 'insufficient history')
    ordered = sorted(observations,key=lambda event:event[0])
    quarter = len(ordered)//4
    lo, hi = ordered[:quarter],ordered[-quarter:]
    def rank_correlation(events):
        x = [e[0] for e in events]
        y = [e[1] for e in events]
        if min(len(set(x)),len(set(y)))<2:
            return ''
        return round(correlation(ranks(x), ranks(y)),6)
    result = {k:history[0][k] for k in ('phase','load_seed','request_seed','engine','write_buffer_mib')}
    result.update(n=len(observations),spearman=rank_correlation(observations),
                  interior_spearman=rank_correlation(observations[1:-1]),quartile_n=quarter)
    for name, data in (('low',lo),('high',hi)):
        for index,key in enumerate(('read_mib_s','qps','read_p99')):
            values = [event[index] for event in data if event[index]!='']
            result[name+'_'+key] = median(values) if values else ''
    return result


def summarize(evidence):
    manifest = evidence['provenance']
    historical = read(YCSB/'buffer/results/provenance.json')
    require(manifest['builder']==sha(HERE/'build_long.py'), 'client builder differs')
    require(set(manifest['engines'])=={'route','upstream'}, 'missing binaries')
    for key, content in sources().items():
        require(hashed(content.encode()) == manifest['harness'][key], 'binding differs')
    require(sha(YCSB/'engine.h')==manifest['harness']['engine.h'], 'engine header differs')
    require(manifest['native_core']==historical['native_core'] and manifest['ycsb']==historical['ycsb'],
            'generator differs from short test')
    require(manifest['specs']['B']==historical['spec_sha256'], 'B specification differs')
    for role in ('upstream','route'):
        require(manifest['engines'][role]['library']==evidence['sizing']['provenance']['engines'][role]['library'],
                f'library differs from sizing check for {role}')
    records = evidence['records']
    phases = list(dict.fromkeys(r['config']['phase'] for r in records))
    require('B' in phases, 'missing long B')
    expected = [c for phase in phases for c in configs(manifest,phase)]
    require(expected == [r['config'] for r in records], 'incomplete or altered matrix')
    if 'interrupted' in evidence:
        diag = evidence['interrupted']
        require(diag['config'] in expected and diag['runner_exit_code'] != 0
                and not diag['scope_exit_recorded'] and 'RESULT ' not in diag['raw'],
                'unexpected interrupted-arm archive')
    windows, seconds, pairs, activity = [], [], [], []
    for r in records:
        row, history = parse(r)
        windows.append(row)
        activity.append(pressure(history))
        seconds.extend(history)
    for phase in phases:
        for load, request in SEEDS[phase]:
            group = [r for r in windows if r['phase']==phase and r['load_seed']==load]
            for field in ('trace_sha256','read','update'):
                require(len({r[field] for r in group})==1, 'unmatched inputs')
            by_arm = {(w['engine'], w['write_buffer_mib']):w for w in group}
            for name, a, b in [
                ('route16/route4', ('route',16), ('route',4)),
                ('upstream16/upstream4', ('upstream',16), ('upstream',4)),
                ('route4/upstream4', ('route',4), ('upstream',4)),
                ('route16/upstream16', ('route',16), ('upstream',16))]:
                pairs.append(dict(phase=phase,load_seed=load,request_seed=request,ratio=name,
                                  **{k:by_arm[a][k]/by_arm[b][k] for k in RATES}))
    return {'windows':windows,'seconds':seconds,'pairs':pairs,'pressure':activity}


def tabulate(rows):
    data = io.StringIO()
    writer = csv.DictWriter(data,fieldnames=list(rows[0]),lineterminator='\n')
    writer.writeheader()
    writer.writerows(rows)
    return data.getvalue().encode()


def describe(tables):
    windows, pairs = tables['windows'], tables['pairs']
    print('Verified',len(windows),'fresh databases,',len(tables['seconds']),'one-second records,',
          sum(r['read']+r['update'] for r in windows),'transactions')
    for phase in dict.fromkeys(w['phase'] for w in windows):
        for label in dict.fromkeys(p['ratio'] for p in pairs):
            for key in RATES:
                x = [p[key] for p in pairs if p['phase']==phase and p['ratio']==label]
                print(phase,label,key,f'{median(x):.3f} [{min(x):.3f}, {max(x):.3f}]')
        for engine in ('route','upstream'):
            for size in (4,16):
                rows = [w for w in windows if w['engine']==engine and w['write_buffer_mib']==size
                        and w['phase']==phase]
                print(phase,engine,size,{k:round(median(r[k] for r in rows),3)
                      for k in ('qps','inclusive_qps','seconds','drain_s','read_p99','update_p99',
                                'read_p999','update_p999','read_bytes','drain_read_bytes',
                                'stopped_samples','flushes','sink_jobs','input_sst','output_sst')
                      if rows[0][k]!=''})


def verify_pilot(pilot):
    c = pilot['config']
    require(c['runner_sha256']==sha(HERE/'pilot.py'), 'sizing check changed')
    initial = pilot['provenance']
    short = read(YCSB/'buffer/results/provenance.json')
    for item in ['native_core','harness','buffer_builder_sha256','spec_sha256','ycsb']:
        require(initial[item]==short[item], 'sizing client differs')
    require(c['sha']==initial['engines']['route']['executable'] and c['write_buffer_mib']==16
            and c['load_seed']==7517 and c['request_seed']==8543 and c['phase']=='B'
            and c['operations']==33_554_432 and c['records']==1_000_000,
            'invalid sizing identity')
    require(pilot['exit']['code']==pilot['exit']['oom_kill']==0, 'sizing failed')
    lines = pilot['raw'].splitlines()
    result, = [parse_values(s) for s in lines if s.startswith('RESULT ')]
    require(result['read']+result['update']==c['operations'], 'sizing incomplete')
    epochs = [parse_values(s) for s in lines if s.startswith('EPOCH ')]
    require(len(epochs)==3, 'sizing lacks counters')
    print('Sizing B',c['operations'],'operations,',epochs[1]['sink_jobs'],'bottom jobs completed')


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--dest', type=Path, default=HERE/'results')
    p.add_argument('--build', type=Path)
    p.add_argument('--run-b', type=Path)
    p.add_argument('--run-a', type=Path)
    p.add_argument('--pilot', type=Path)
    p.add_argument('--diagnostic', type=Path, help='Optional incomplete fixture record, excluded from statistics')
    args = p.parse_args()
    if any([args.run_b,args.run_a,args.build,args.pilot,args.diagnostic]):
        if not all([args.run_b,args.build,args.pilot]):
            p.error('Export needs --run-b, --pilot and --build')
        dest = args.dest
        dest.mkdir(parents=True,exist_ok=True)
        evidence = extract(args.build.resolve(),args.run_b.resolve(),'B')
        if args.run_a:
            extra = extract(args.build.resolve(),args.run_a.resolve(),'A')
            require(evidence['provenance']==extra['provenance'],'incompatible binaries')
            evidence['records'].extend(extra['records'])
        c = read(args.pilot/'config.json')
        evidence['sizing'] = dict(config={k:v for k,v in c.items() if k not in ('build','out')},
                                  raw=(args.pilot/'raw.log').read_text(), exit=read(args.pilot/'exit.json'),
                                  provenance=read(Path(c['build'])/'provenance.json'))
        if args.diagnostic:
            evidence['interrupted'] = read(args.diagnostic)
        verify_pilot(evidence['sizing'])
        tables = summarize(evidence)
        archive = gzip.compress(json.dumps(evidence,indent=2).encode(),mtime=0)
        (dest/'evidence.json.gz').write_bytes(archive)
        for name, rows in tables.items():
            (dest/f'{name}.csv').write_bytes(tabulate(rows))
    evidence = json.loads(gzip.decompress((args.dest/'evidence.json.gz').read_bytes()))
    verify_pilot(evidence['sizing'])
    tables = summarize(evidence)
    for name, rows in tables.items():
        require(tabulate(rows)==(args.dest/f'{name}.csv').read_bytes(), 'archived '+name+' differs')
    describe(tables)


if __name__ == '__main__':
    main()

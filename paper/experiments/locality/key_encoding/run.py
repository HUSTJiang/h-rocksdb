import collections
import csv
import importlib.util
import json
import re
import subprocess
import sys
from pathlib import Path

root = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location('scale', root / 'scale_scope.py')
scale = importlib.util.module_from_spec(spec)
spec.loader.exec_module(scale)
seeds = [(4513, 4721), (4547, 4751), (4567, 4787)]
formats = ['le', 'be', 'tenant']
get = scale.read
dump = scale.dump

def inner(cfg):
    kind = cfg['format']
    scale.ROOT = root / 'bin' / kind
    scale.inner(cfg)
    if cfg['engine'] != 'route':
        return
    out = Path(cfg['out'])
    group = Path('/sys/fs/cgroup') / Path('/proc/self/cgroup').read_text().strip().split('::')[1].lstrip('/')
    saved = scale.inventory(out / 'db')
    text = scale.command([scale.ROOT / 'route80', 'geometry', out / 'db', str(cfg['n']), str(cfg['load'])],
                         out / 'geometry.log', group)
    assert saved == scale.inventory(out / 'db')
    route, candidates, attempts = [collections.Counter() for _ in range(3)]
    for r, c, a, keys in re.findall(r'^geometry route=(\d+) canonical=(\d+) attempts=(\d+) keys=(\d+)$', text, re.M):
        for counter, key in ((route, r), (candidates, c), (attempts, a)):
            counter[int(key)] += int(keys)
    assert all(sum(c.values()) == cfg['n'] for c in (route, candidates, attempts))
    assert scale.sample(group)['oom_kill'] == 0
    dump(out / 'geometry.json', dict(routes=route, canonical=candidates, attempts=attempts))

def summarize(out):
    matched, failures = [], []
    for i, (load, read) in enumerate(seeds):
        for kind in formats:
            pair = {}
            for engine in ('route', 'upstream'):
                loc = out / f'{kind}-{load}-{engine}'
                if not loc.exists():
                    continue
                if any(loc.glob('*.failure.json')):
                    failures.append({'load': load, 'engine': engine, 'format': kind,
                                     'failures': [get(p) for p in loc.glob('*.failure.json')]})
                    continue
                if (loc / 'scope.json').exists() and (engine != 'route' or (loc / 'geometry.json').exists()):
                    pair[engine], = get(loc / 'measures.json')
                    assert get(loc / 'scope.json')['last']['oom_kill'] == 0
            if len(pair) != 2:
                continue
            r, u = pair['route'], pair['upstream']
            for phase in ('warm', 'first', 'second'):
                for k in ('hash','hot_ids','ops'):
                    assert r['phases'][phase][k] == u['phases'][phase][k]
            geom = get(out / f'{kind}-{load}-route' / 'geometry.json')
            row = dict(load=load, read=read, format=kind, ops=r['ops'], route_qps=r['qps'], upstream_qps=u['qps'],
                       ratio=r['qps']/u['qps'], route_p99=r['p99'], upstream_p99=u['p99'],
                       route_physical_read=r['read_bytes'], upstream_physical_read=u['read_bytes'],
                       route_sst=r['bytes'], upstream_sst=u['bytes'],
                       route_s=r['seconds'], upstream_s=u['seconds'],
                       active_routes=len(geom['routes']), max_route_keys=max(geom['routes'].values()),
                       candidates=json.dumps(geom['canonical']), routes=json.dumps(geom['routes']))
            matched.append(row)
            for other in formats[:formats.index(kind)]:
                p = out / f'{other}-{load}-route' / 'measures.json'
                if p.exists():
                    older, = get(p)
                    for phase in ('warm', 'first', 'second'):
                        assert older['phases'][phase]['hash'] == r['phases'][phase]['hash']
    dump(out / 'failures.json', failures)
    if matched:
        with (out / 'paired.csv').open('w', newline='') as f:
            w = csv.DictWriter(f, fieldnames=matched[0]);w.writeheader();w.writerows(matched)
    return len(matched), len(failures)

def run(out):
    out.mkdir(exist_ok=False)
    provenance = get(root / 'provenance.json')
    dump(out / 'protocol.json', dict(formats=formats, seed_pairs=seeds, records=1_000_000, key_bytes=32,
         value_bytes=80, threads=8, warm_per_worker=256_000, measured_per_worker_per_segment=2_000_000,
         segments=2, route_restart=4, upstream_restart=16, cache_bytes=0, mmap=True,
         scope_bytes=256*1024**2, swap_bytes=0, cpu='0-15',
         geometry='Separate post-timing Route Get for every ID; all 80 bytes verified; integer domain uniform.'))
    for i, (load, read) in enumerate(seeds):
        for j in range(3):
            kind = formats[(i+j)%3]
            for engine in (('route', 'upstream') if (i+j)%2 == 0 else ('upstream', 'route')):
                loc = out / f'{kind}-{load}-{engine}'
                cfg = dict(format=kind, engine=engine, n=1_000_000, v=80, load=load, read=read,
                           warm=256_000, ops=[2_000_000, 0], cpus=list(range(16)), order=['uniform'], out=str(loc))
                cfg['executable_sha256'] = provenance[kind]['binaries'][engine]['binary']
                cmd = ['systemd-run', '--user', '--scope', '--quiet', '-p', 'MemoryMax=256M',
                       '-p', 'MemorySwapMax=0', 'taskset', '-c', '0-15', sys.executable, __file__,
                       'scope', json.dumps(cfg)]
                print(loc.name, flush=True)
                with (out / (loc.name + '.log')).open('x') as f:
                    result = subprocess.run(cmd, stdout=f, stderr=subprocess.STDOUT)
                if result.returncode and not any(loc.glob('*.failure.json')):
                    raise RuntimeError(f'{loc} scope failed; inspect execution log.')
            summarize(out)
    paired, failed = summarize(out)
    assert paired == 9 or failed > 0
    print('final', paired, failed, flush=True)

if __name__ == '__main__':
    if sys.argv[1] == 'scope':
        inner(json.loads(sys.argv[2]))
    elif sys.argv[1] == 'summary':
        print(summarize(root / sys.argv[2]))
    else:
        run(root / sys.argv[1])

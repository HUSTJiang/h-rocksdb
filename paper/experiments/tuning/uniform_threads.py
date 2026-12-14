"""Measure native uniform-hit scaling with the selected readers fixed across thread counts."""
import argparse
from datetime import datetime, timezone
from pathlib import Path
import random

from analyze import per_engine_pairs, summarize
from sweep import THREADS, run_schedule
from worker import read_json, save, sha, write_csv


STAGE = 'uniform_threads'
SEEDS = [(22433, 32441), (22541, 32561), (22613, 32603)]


def register(out):
    path = out / 'uniform-threads-protocol.json'
    if path.exists() or (out / STAGE).exists():
        raise ValueError('Register once before collecting the thread control.')
    locked = read_json(out / 'selection.json')
    n, value, budget, _ = locked['winners']['balanced']
    options = [o for o in locked['options'] if o['config'][:3] == [n, value, budget] and o['workload'] == 'hit']
    joint_option, = [o for o in options if o['config'] == locked['winners']['balanced']]
    protocol = read_json(out / 'protocol.json')
    schedules = []
    for index, (load, read) in enumerate(SEEDS):
        for engine in (['route', 'upstream'] if index % 2 == 0 else ['upstream', 'route']):
            restart, cache = (4, 0) if engine == 'route' else (joint_option['restart'], joint_option['cache_mib'])
            tag = f'{engine}-s{load}'
            tests = [dict(label=f'hit-t{t}-c{cache}-o16000000', workload='hit', threads=t,
                          cache_mib=cache, operations=16_000_000) for t in THREADS]
            random.Random('uniform-threads/' + tag).shuffle(tests)
            spec = dict(stage=STAGE, engine=engine, driver='native', records=n, value_bytes=value,
                        budget_mib=budget, load=load, read=read, restart=restart, tests=tests,
                        oracle=protocol['oracle'], base_flags=protocol['base_flags'][engine],
                        **protocol['binaries']['native-' + engine])
            schedules.append({'tag': tag, 'spec': spec})
    save(path, dict(registered_utc=datetime.now(timezone.utc).isoformat(), seeds=SEEDS,
        selection_sha256=sha(out/'selection.json'), threads=THREADS, workload='hit',
        comparison='Three new paired databases and request seeds, native uniform successful reads at the common winner’s population, value size and total memory. Fix both readers to the common winner’s selected uniform-hit options, hold Gets at 16 million, and vary only threads. Each database supplies its four windows after separate full-scan warm-ups. Independent secondary characterization of absolute and relative throughput.',
        schedule=schedules))


def run(out):
    protocol = read_json(out / 'uniform-threads-protocol.json')
    assert protocol['selection_sha256'] == sha(out/'selection.json')
    run_schedule(out, STAGE, [(r['tag'], r['spec']) for r in protocol['schedule']])
    folder = out / STAGE
    arms = {(r['load'],r['read'],r['threads'],r['engine']):r for r in read_json(folder/'all.json')}
    paired = []
    groups = []
    for t in protocol['threads']:
        samples = []
        for load, read in protocol['seeds']:
            route = arms.get((load,read,t,'route'))
            upstream = arms.get((load,read,t,'upstream'))
            if route and upstream:
                samples.append(per_engine_pairs(upstream,route))
        paired.extend(samples)
        if samples:
            groups.append(summarize(samples))
    write_csv(folder/'pairs.csv',paired)
    save(folder/'analysis.json',dict(groups=groups, pairs=len(paired), windows=len(arms),
         protocol_sha256=sha(out/'uniform-threads-protocol.json')))


if __name__ == '__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('mode',choices=['register','run'])
    parser.add_argument('--out',required=True,type=Path)
    args=parser.parse_args()
    (register if args.mode=='register' else run)(args.out.resolve())

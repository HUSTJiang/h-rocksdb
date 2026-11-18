#!/usr/bin/env python3
"""Paired, fixed-load high-concurrency WAL-sync acceptance driver.

Plan contains binaries {A,B}, cpus, pairs, rounds and scenarios [{mode,threads}].
All runs are retained. Diagnostic probes are forbidden in acceptance runs.
"""
import argparse
import hashlib
import json
import math
import os
import pathlib
import random
import shutil
import statistics
import subprocess
import time


def sha(p):
    return hashlib.sha256(pathlib.Path(p).read_bytes()).hexdigest()


def summarize(rows, plan):
    out = {}
    rng = random.Random(20261117)
    for scenario in plan['scenarios']:
        name = f"{scenario['mode']}-{scenario['threads']}"
        selected = [r for r in rows if r['scenario'] == name]
        pairs = []
        for n in range(plan['pairs']):
            p = {r['role']: r for r in selected if r['pair'] == n}
            if not p:
                continue
            if set(p) != {'A', 'B'}:
                raise ValueError('incomplete pair')
            if p['A']['oracle'] != p['B']['oracle']:
                raise ValueError('different configuration or operation count')
            pairs.append(p)
        if not pairs:
            continue
        metrics = {}
        for key in pairs[0]['A']['metrics']:
            aa = [p['A']['metrics'][key] for p in pairs]
            bb = [p['B']['metrics'][key] for p in pairs]
            if all(v == 0 for v in aa + bb):
                metrics[key] = {'equal_zero': True}
                continue
            if not all(v > 0 for v in aa + bb):
                raise ValueError('mixed-zero metric: ' + key)
            logs = [math.log(b / a) for a, b in zip(aa, bb)]
            boot = sorted(math.exp(statistics.mean(rng.choices(logs, k=len(logs))))
                          for _ in range(10000))
            metrics[key] = {'B_over_A': math.exp(statistics.mean(logs)),
                            'paired_bootstrap_95ci': [boot[249], boot[9749]],
                            'A_median': statistics.median(aa),
                            'B_median': statistics.median(bb),
                            'ratios': [b/a for a, b in zip(aa, bb)]}
        out[name] = {'pairs': len(pairs), 'metrics': metrics}
    return out


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--plan', type=pathlib.Path, required=True)
    ap.add_argument('--out', type=pathlib.Path, required=True)
    ap.add_argument('--summarize', action='store_true')
    args = ap.parse_args()
    plan = json.loads(args.plan.read_text())
    args.out.mkdir(parents=True, exist_ok=True)
    rows_path = args.out/'results.jsonl'
    if args.summarize:
        rows = [json.loads(x) for x in rows_path.read_text().splitlines()]
    else:
        if rows_path.exists():
            raise ValueError('refusing to overwrite measurements')
        if any(os.environ.get(x) for x in ['LD_PRELOAD', 'SYNC_LOCK_PROBE']):
            raise ValueError('diagnostic probe in acceptance environment')
        manifest = {'plan': plan, 'driver_sha256': sha(__file__),
                    'binary_sha256': {k: sha(v) for k, v in plan['binaries'].items()},
                    'created_utc': time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())}
        (args.out/'manifest.json').write_text(json.dumps(manifest, indent=2))
        rows = []
        with rows_path.open('w') as log:
            for scenario in plan['scenarios']:
                name = f"{scenario['mode']}-{scenario['threads']}"
                for pair in range(plan['pairs']):
                    for role in ('AB' if pair % 2 == 0 else 'BA'):
                        prefix = args.out/f'{name}-{pair:02}-{role}'
                        db = str(prefix)+'.db'
                        command = ['/usr/bin/time', '-f', '%U %S %M', '-o', str(prefix)+'.time',
                                   'taskset', '-c', plan['cpus'], plan['binaries'][role],
                                   '--db='+db, '--mode='+scenario['mode'],
                                   '--threads='+str(scenario['threads']),
                                   '--rounds='+str(plan['rounds']), '--sync=1']
                        with open(str(prefix)+'.stdout', 'w') as stdout, open(str(prefix)+'.stderr', 'w') as stderr:
                            at = time.monotonic()
                            p = subprocess.run(command, stdout=stdout, stderr=stderr,
                                               timeout=plan.get('timeout_seconds', 240))
                        if p.returncode:
                            raise RuntimeError(f'{prefix}: exit {p.returncode}')
                        lines = pathlib.Path(str(prefix)+'.stdout').read_text().splitlines()
                        found = [json.loads(l[7:]) for l in lines if l.startswith('result=')]
                        if len(found) != 1:
                            raise ValueError('missing/duplicate result')
                        data = found[0]
                        if data['errors'] != 0 or not data['sync']:
                            raise ValueError('oracle/sync failure')
                        if scenario['mode'] == 'delta-reclaim' and not data.get('reclaim_flushes', 0):
                            raise ValueError('periodic reclaim path did not execute')
                        user, system, rss = map(float, pathlib.Path(str(prefix)+'.time').read_text().split())
                        oracle_keys = ['mode','threads','writers','rounds','sync','writes','reads','logical_bytes','errors']
                        oracle = {k: data[k] for k in oracle_keys}
                        metrics = {k: data[k] for k in ['throughput','p99_us','writer_p99_us','reader_p99_us']}
                        metrics.update(cpu_seconds=user+system, peak_rss_kib=rss,
                                       sst_write_amp=data['sst_bytes']/data['logical_bytes'],
                                       wal_write_amp=data['wal_bytes']/data['logical_bytes'])
                        row = dict(scenario=name, pair=pair, role=role, command=command,
                                   wall_seconds=time.monotonic()-at, metrics=metrics, oracle=oracle,
                                   raw_result=data)
                        rows.append(row); log.write(json.dumps(row)+'\n'); log.flush()
                        print(f"{name} pair={pair} {role} wall={row['wall_seconds']:.2f}s", flush=True)
                        shutil.rmtree(db)
                    (args.out/'summary.json').write_text(json.dumps(summarize(rows, plan), indent=2))
    (args.out/'summary.json').write_text(json.dumps(summarize(rows, plan), indent=2))


if __name__ == '__main__':
    main()

#!/usr/bin/env python3
"""Paired A/B driver for frozen GaussDB storage benchmarks.

The plan supplies identical argv for A and B apart from the binary directory.
Every process is CPU-pinned and independently measured by GNU time. Raw output,
commands, hashes, and paired bootstrap intervals are retained; missing metrics
or failed correctness oracles reject a sample instead of silently dropping it.
"""
import argparse
import hashlib
import json
import math
import pathlib
import random
import re
import shutil
import statistics
import subprocess
import time


def sha256(path):
    return hashlib.sha256(pathlib.Path(path).read_bytes()).hexdigest()


def fields(line):
    result = {}
    for key, value in re.findall(r"([\w/]+)=([^\s]+)", line):
        try:
            result[key] = int(value)
        except ValueError:
            try:
                result[key] = float(value)
            except ValueError:
                result[key] = value
    return result


def parse(kind, output):
    if kind == 'delta_tpcc':
        main = next(fields(x) for x in output.splitlines()
                    if x.startswith('delta_tpcc_ingest_bench '))
        latency = next(fields(x) for x in output.splitlines()
                       if x.startswith('delta_tpcc_latency '))
        if main['data_errors'] != 0 or main['durable_final'] != 1:
            raise ValueError('TPC-C correctness oracle failed')
        rows = main['rows']
        effective = [fields(x) for x in output.splitlines()
                     if x.startswith('delta_effective ')]
        if effective:
            main['effective'] = effective
        metrics = {'throughput': main['rows_per_s'],
                   'p99_us': latency['p99_us'],
                   'cpu_ns_per_row': main['cpu_ns_per_row'],
                   'sst_bytes_per_row': main['all_sst_append_bytes'] / rows,
                   'wal_bytes_per_row': main['wal_append_bytes'] / rows,
                   'engine_bytes_per_row': main['tracked_engine_append_bytes'] / rows,
                   'live_sst_bytes': main['all_live_sst_bytes']}
        # Debt is reported alongside physical append volume, never assumed zero.
        return metrics, main
    if kind == 'native_ingest':
        metrics, oracle = {}, {}
        oracle['effective'] = [fields(x) for x in output.splitlines()
                               if x.startswith('effective cf=')]
        current = None
        for line in output.splitlines():
            if re.match(r'ingest_(delta|index_build): threads=', line):
                current = line.split(':')[0]
                data = fields(line)
                metrics[current + '.throughput'] = data['rows/sec']
                oracle[current + '.rows'] = data['rows']
            elif 'sampled_cycle_latency_us:' in line:
                metrics[current + '.p99_us'] = fields(line)['p99']
            elif line.startswith('  phase_write:'):
                data = fields(line)
                metrics[current + '.unique_worker_seconds'] = data['unique']
                metrics[current + '.index_put_worker_seconds'] = data['index_put']
            elif line.startswith('  reads:'):
                oracle[current + '.reads'] = fields(line)
            elif re.match(r'  (index|delta|cudesc): Put=', line):
                cf = line.strip().split(':')[0]
                oracle[current + '.' + cf] = fields(line)
            elif line.startswith('stats=write-drained '):
                data = fields(line)
                logical = data['logical_write_bytes']
                metrics['sst_write_amp'] = (data['compact_write_bytes'] +
                                             data['flush_write_bytes']) / logical
                metrics['wal_write_amp'] = data['wal_write_bytes'] / logical
                # BYTES_WRITTEN includes transaction framing/sequence encodings
                # whose sizes depend on concurrent XID assignment. It is a
                # measured byte counter, not a fixed-payload correctness oracle.
                metrics['logical_write_bytes'] = logical
            elif line.startswith('combined_foreground_seconds='):
                metrics['foreground_seconds'] = fields(line)['combined_foreground_seconds']
        required = {'ingest_delta.throughput', 'ingest_delta.p99_us',
                    'ingest_index_build.throughput',
                    'ingest_index_build.p99_us', 'sst_write_amp',
                    'wal_write_amp', 'logical_write_bytes', 'foreground_seconds'}
        if not required.issubset(metrics) or output.count('last-write verification=passed') != 2:
            raise ValueError('Missing native ingest metrics or verification')
        return metrics, oracle
    if kind == 'cudesc':
        metrics, oracle = {}, {}
        for line in output.splitlines():
            if line.startswith('route_metadata '):
                data = fields(line)
                metrics['route_max_tree_bytes'] = data['max_tree_bytes']
                metrics['route_packed_bounds_bytes'] = data['packed_bounds_bytes']
                oracle['route_entries'] = data['entries']
                oracle['route_columns'] = data['columns']
            elif line.startswith('phase=') and 'errors=' in line:
                data = fields(line)
                if data['errors']:
                    raise ValueError('CUDesc correctness oracle failed')
                phase = data['phase']
                oracle[phase + '.operations'] = data['operations']
                oracle[phase + '.rows'] = data['rows']
                if not phase.startswith('warmup_'):
                    metrics[phase + '.throughput'] = data['ops_per_sec']
                    metrics[phase + '.p99_us'] = data['p99_us']
            elif line.startswith('bloom_useful='):
                metrics['sst_write_bytes'] = fields(line)['background_write_bytes']
                if metrics['sst_write_bytes']:
                    raise ValueError('CUDesc read fixture unexpectedly wrote SSTs')
        expected = {'point_hit', 'point_miss', 'column_scan', 'bounded_scan',
                    'relation_scan', 'prefix_scan'}
        if {k.split('.')[0] for k in metrics if '.' in k} != expected or 'sst_write_bytes' not in metrics:
            raise ValueError('Missing CUDesc phases or write counter')
        return metrics, oracle
    if kind == 'read_chain':
        metrics, oracle = {}, {}
        current = None
        for line in output.splitlines():
            if re.match(r'(index_point|index_scan): queries=', line):
                current = line.split(':')[0]
                data = fields(line)
                metrics[current + '.throughput'] = data['queries/sec']
                oracle[current + '.checksum'] = data['checksum']
                oracle[current + '.queries'] = data['queries']
            elif 'complete-query latency(us)' in line:
                metrics[current + '.p99_us'] = fields(line)['p99']
            elif line.startswith('stats='):
                data = fields(line)
                if data['compact_write_bytes'] or data['flush_write_bytes']:
                    raise ValueError('Read-only fixture unexpectedly wrote SSTs')
        if len(metrics) != 4:
            raise ValueError('Missing read-chain phases')
        metrics['sst_write_bytes'] = 0
        return metrics, oracle
    raise ValueError('Unknown parser: ' + kind)


def summarize(records, plan, allow_unstarted=False):
    summary = {}
    rng = random.Random(20261116)
    for scenario in plan['scenarios']:
        samples = [x for x in records if x['scenario'] == scenario['name']]
        if allow_unstarted and not samples:
            continue
        pairs = []
        for round_no in sorted({x['round'] for x in samples}):
            rows = [x for x in samples if x['round'] == round_no]
            pair = {x['role']: x for x in rows}
            if len(rows) != 2 or set(pair) != {'A', 'B'}:
                raise ValueError('Incomplete or duplicate A/B pair')
            if pair['A']['metrics'].keys() != pair['B']['metrics'].keys():
                raise ValueError('A/B metric set mismatch')
            if scenario['parser'] in ('read_chain', 'native_ingest', 'cudesc') and pair['A']['oracle'] != pair['B']['oracle']:
                raise ValueError('A/B read query/checksum mismatch')
            if scenario['parser'] == 'delta_tpcc':
                if pair['A']['oracle'].get('effective') != pair['B']['oracle'].get('effective'):
                    raise ValueError('A/B effective Delta configuration mismatch')
            pairs.append(pair)
        if len(pairs) != plan['pairs']:
            raise ValueError('Incomplete paired scenario: ' + scenario['name'])
        result = {'pairs': len(pairs), 'metrics': {}}
        if not pairs:
            summary[scenario['name']] = result
            continue
        for metric in pairs[0]['A']['metrics']:
            a = [p['A']['metrics'][metric] for p in pairs]
            b = [p['B']['metrics'][metric] for p in pairs]
            row = {'A_median': statistics.median(a), 'B_median': statistics.median(b)}
            if all(x == 0 for x in a + b):
                row['equal_zero'] = True
            elif all(x > 0 for x in a + b):
                ratios = [math.log(y / x) for x, y in zip(a, b)]
                estimates = sorted(math.exp(statistics.mean(rng.choices(ratios, k=len(ratios))))
                                   for _ in range(10000))
                row.update({'B_over_A': math.exp(statistics.mean(ratios)),
                            'paired_bootstrap_95ci': [estimates[249], estimates[9749]],
                            'paired_ratios': [y / x for x, y in zip(a, b)]})
            else:
                row['mixed_zero'] = True
            result['metrics'][metric] = row
        summary[scenario['name']] = result
    return summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--plan', type=pathlib.Path, required=True)
    parser.add_argument('--out', type=pathlib.Path, required=True)
    parser.add_argument('--summarize', action='store_true')
    args = parser.parse_args()
    plan = json.loads(args.plan.read_text())
    args.out.mkdir(parents=True, exist_ok=True)
    raw_path = args.out / 'results.jsonl'
    if args.summarize:
        records = [json.loads(x) for x in raw_path.read_text().splitlines()]
    else:
        if raw_path.exists():
            raise ValueError('Refusing to overwrite existing A/B measurements')
        binaries = {role: {s['binary']: sha256(pathlib.Path(directory) / s['binary'])
                           for s in plan['scenarios']}
                    for role, directory in plan['binaries'].items()}
        (args.out / 'manifest.json').write_text(json.dumps(
            {'plan': plan, 'binary_sha256': binaries,
             'created_utc': time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())}, indent=2))
        records = []
        with raw_path.open('w') as raw:
            for scenario in plan['scenarios']:
                for round_no in range(plan['pairs']):
                    for role in (['A', 'B'] if round_no % 2 == 0 else ['B', 'A']):
                        prefix = args.out / f"{scenario['name']}-{round_no:02d}-{role}"
                        argv = [str(pathlib.Path(plan['binaries'][role]) / scenario['binary'])]
                        run_dir = str(prefix) + '.db'
                        argv += [x.replace('{run_dir}', run_dir) for x in scenario['argv']]
                        command = ['/usr/bin/time', '-f', '%U %S %M', '-o', str(prefix) + '.time',
                                   'taskset', '-c', plan['cpus']] + argv
                        start = time.monotonic()
                        with pathlib.Path(str(prefix) + '.stdout').open('w') as stdout, \
                             pathlib.Path(str(prefix) + '.stderr').open('w') as stderr:
                            proc = subprocess.run(command, stdout=stdout, stderr=stderr,
                                                  timeout=plan.get('timeout_seconds', 600))
                        if proc.returncode:
                            raise RuntimeError(f'{prefix}: exit {proc.returncode}')
                        output = pathlib.Path(str(prefix) + '.stdout').read_text()
                        metrics, oracle = parse(scenario['parser'], output)
                        if scenario.get('require_drained') and any(
                                oracle.get(k, 0) != 0 for k in (
                                    'delta_compaction_pending',
                                    'index_compaction_pending',
                                    'delta_pending_compaction_bytes',
                                    'index_pending_compaction_bytes')):
                            raise ValueError('Final LSM work/debt did not drain')
                        user, system, rss = map(float, pathlib.Path(str(prefix) + '.time').read_text().split())
                        metrics.update({'process_cpu_seconds': user + system, 'peak_rss_kib': rss})
                        record = {'scenario': scenario['name'], 'round': round_no, 'role': role,
                                  'command': command, 'wall_seconds': time.monotonic() - start,
                                  'metrics': metrics, 'oracle': oracle}
                        records.append(record)
                        raw.write(json.dumps(record) + '\n')
                        raw.flush()
                        print(f"{scenario['name']} pair={round_no} {role} wall={record['wall_seconds']:.2f}s",
                              flush=True)
                        if any('{run_dir}' in x for x in scenario['argv']):
                            shutil.rmtree(run_dir)
                (args.out / 'summary.json').write_text(json.dumps(
                    summarize(records, plan, allow_unstarted=True), indent=2))
    (args.out / 'summary.json').write_text(json.dumps(summarize(records, plan), indent=2))


if __name__ == '__main__':
    main()

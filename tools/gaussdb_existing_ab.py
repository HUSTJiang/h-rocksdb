#!/usr/bin/env python3
"""Paired A/B of existing-implementation candidates using common harnesses."""
import json
import gaussdb_removal_ab as driver

base_parse = driver.parse
base_summarize = driver.summarize


def parse(kind, output):
    if kind == 'native_ingest':
        metrics, oracle = base_parse(kind, output)
        drained = [driver.fields(line) for line in output.splitlines()
                   if line.startswith('stats=write-drained ')]
        if len(drained) != 1 or 'stall_us' not in drained[0]:
            raise ValueError('Missing final write-stall measurement')
        metrics['write_stall_us'] = drained[0]['stall_us']
        return metrics, oracle
    if kind == 'cudesc_subset':
        metrics, oracle = {}, {}
        for line in output.splitlines():
            if line.startswith('phase=') and 'errors=' in line:
                row = driver.fields(line)
                if row['errors']:
                    raise ValueError('CUDesc subset correctness failure')
                phase = row['phase']
                oracle[phase] = {key: row[key] for key in
                                 ('operations', 'rows', 'latency_samples')}
                if not phase.startswith('warmup_'):
                    metrics[phase + '.throughput'] = row['ops_per_sec']
                    metrics[phase + '.p99_us'] = row['p99_us']
            elif line.startswith('bloom_useful='):
                metrics['sst_write_bytes'] = driver.fields(line)['background_write_bytes']
                if metrics['sst_write_bytes']:
                    raise ValueError('Read-only CUDesc unexpectedly wrote SSTs')
        if not oracle or 'sst_write_bytes' not in metrics:
            raise ValueError('CUDesc subset missing observations')
        return metrics, oracle
    if kind != 'delta_cursor':
        return base_parse(kind, output)
    records = [json.loads(line) for line in output.splitlines()
               if line.startswith('{')]
    metrics, oracle = {}, {}
    for row in records:
        phase = row['phase']
        if phase == 'build':
            metrics['build_seconds'] = row['seconds']
            metrics['arena_charged_bytes'] = row['charged_bytes']
        if phase not in ('point', 'forward', 'reverse', 'get'):
            continue
        oracle[phase] = {key: row[key] for key in
                         ('threads', 'operations', 'checksum', 'latency_samples')}
        for source, target in [('ops_per_sec', 'throughput'),
                               ('p99_us', 'p99_us'),
                               ('worker_cpu_seconds', 'worker_cpu_seconds')]:
            metrics[phase + '.' + target] = row[source]
    if not {'point', 'forward', 'reverse'}.issubset(oracle):
        raise ValueError('Missing cursor phases or latency/CPU observations')
    metrics['sst_write_bytes'] = metrics['wal_write_bytes'] = 0
    return metrics, oracle


def summarize(records, plan, allow_unstarted=False):
    for scenario in plan['scenarios']:
        if scenario['parser'] not in ('delta_cursor', 'cudesc_subset'):
            continue
        selected = [row for row in records
                    if row['scenario'] == scenario['name']]
        for number in {row['round'] for row in selected}:
            pair = [row for row in selected if row['round'] == number]
            if len(pair) != 2 or pair[0]['oracle'] != pair[1]['oracle']:
                raise ValueError('Cursor operation/checksum/sample mismatch')
    return base_summarize(records, plan, allow_unstarted)


driver.parse = parse
driver.summarize = summarize
if __name__ == '__main__':
    driver.main()

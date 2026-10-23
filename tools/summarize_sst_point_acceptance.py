#!/usr/bin/env python3
"""Summarize retained benchmark logs without executing a workload."""
import argparse
import datetime
import json
import pathlib
import re
import statistics

parser = argparse.ArgumentParser()
parser.add_argument('directory', type=pathlib.Path)
parser.add_argument('--rounds', type=int, default=3)
parser.add_argument('--variants', default='native,index')
args = parser.parse_args()
root = args.directory.resolve()
results = [json.loads(line) for line in (root / 'results.jsonl').read_text().splitlines()]
labels = args.variants.split(',')
assert len(results) == args.rounds * len(labels) * 5, 'incomplete benchmark run'
assert all(r['exit_code'] == 0 for r in results), 'failed benchmark process'
assert not (root / 'INVALID_DRAIN.json').exists(), 'invalid drain protocol'
raw = {}
medians = {label: {} for label in labels}


def add(label, metric, value):
    raw.setdefault(label, {}).setdefault(metric, []).append(value)


def events_for(db):
    events, flush_times = {}, {}
    # Timestamped info logs contain the original per-job physical work counts.
    # WAL files with numeric names are deliberately excluded.
    for f in db.iterdir():
        if not f.is_file() or not f.name.startswith(('rocksdb-', 'LOG')):
            continue
        for line in f.read_text(errors='replace').splitlines():
            if 'EVENT_LOG_v1 ' in line:
                try:
                    event = json.loads(line.split('EVENT_LOG_v1 ', 1)[1])
                except ValueError:
                    continue
                events[(event.get('time_micros'), event.get('event'), event.get('job'))] = event
            m = re.search(r'Flush lasted (\d+) microseconds, and (\d+) cpu microseconds', line)
            if m:
                # Entire record identifies a unique log line, including PID/time.
                flush_times[line] = (int(m[1]) / 1e6, int(m[2]) / 1e6)
    return list(events.values()), list(flush_times.values())


for label in labels:
    for round_no in range(1, args.rounds + 1):
        tag = f'{label}-{round_no}'
        events, flush_times = events_for(root / ('db-' + tag))
        entries = sum(e.get('num_entries', 0) for e in events if e.get('event') == 'flush_started')
        wall = sum(t[0] for t in flush_times)
        cpu = sum(t[1] for t in flush_times)
        assert entries > 0 and wall > 0 and cpu > 0
        add(label, 'flush_records_per_job_second', entries / wall)
        add(label, 'flush_records_per_cpu_second', entries / cpu)
        for mode in ['prepare', 'read', 'range', 'compact', 'recover']:
            record = next(r for r in results if r['name'] == tag + '-' + mode)
            text = pathlib.Path(record['log']).read_text()
            if mode == 'prepare':
                assert 'drain_pending=0 drain_running=0 drain_flushing=0' in text
            if mode in ['read', 'recover']:
                assert 'read_errors=0' in text
            if mode == 'range':
                keys = re.search(r' keys=(\d+)', text)
                visited = re.search(r'range_keys=(\d+)', text)
                assert keys and visited and keys[1] == visited[1]
            phase_seconds = {}
            for line in text.splitlines():
                if line.startswith('phase='):
                    fields = dict(token.split('=', 1) for token in line.split())
                    phase = fields['phase']
                    if phase == 'open':
                        add(label, mode + '_open_seconds', float(fields['seconds']))
                    add(label, phase + '_seconds', float(fields['seconds']))
                    add(label, phase + '_ops_per_sec', float(fields['ops_per_sec']))
                    phase_seconds[phase] = float(fields['seconds'])
            rss = re.search(r'Maximum resident set size \(kbytes\):\s*(\d+)', text)
            if rss:
                add(label, mode + '_rss_kib', int(rss[1]))
            if mode in ['prepare', 'compact']:
                lo = datetime.datetime.fromisoformat(record['start']).timestamp() * 1e6
                hi = datetime.datetime.fromisoformat(record['end']).timestamp() * 1e6
                compactions = [e for e in events if e.get('event') == 'compaction_finished'
                               and lo <= e.get('time_micros', -1) <= hi]
                count = sum(e.get('num_input_records', 0) for e in compactions)
                comp_wall = sum(e.get('compaction_time_micros', 0) for e in compactions) / 1e6
                comp_cpu = sum(e.get('compaction_time_cpu_micros', 0) for e in compactions) / 1e6
                output_bytes = sum(e.get('total_output_size', 0) for e in compactions)
                prefix = 'auto_compaction' if mode == 'prepare' else 'manual_compaction'
                add(label, prefix + '_input_records', count)
                add(label, prefix + '_output_bytes', output_bytes)
                if comp_wall:
                    add(label, prefix + '_records_per_job_second', count / comp_wall)
                if comp_cpu:
                    add(label, prefix + '_records_per_cpu_second', count / comp_cpu)
                if mode == 'compact':
                    add(label, prefix + '_actual_input_records_per_wall_second', count / phase_seconds['compact'])
                    add(label, prefix + '_output_mib_per_wall_second', output_bytes / (1 << 20) / phase_seconds['compact'])
    medians[label] = {metric: statistics.median(values) for metric, values in raw[label].items()}

ratios = {label + '_over_' + baseline: {
    metric: medians[label][metric] / value
    for metric, value in medians[baseline].items()
    if value and metric in medians[label]}
    for label in labels for baseline in labels if label != baseline}
summary = {'directory': str(root), 'rounds': args.rounds, 'raw': raw,
           'medians': medians, 'ratios': ratios}
(root / 'summary.json').write_text(json.dumps(summary, indent=2))
for metric in ['put_ops_per_sec', 'put_flush_drain_ops_per_sec', 'flush_records_per_job_second',
               'auto_compaction_records_per_job_second', 'manual_compaction_actual_input_records_per_wall_second',
               'point_hit_ops_per_sec', 'range_scan_ops_per_sec',
               'recovery_point_hit_ops_per_sec', 'read_rss_kib']:
    print(metric, {label: medians[label].get(metric) for label in labels})

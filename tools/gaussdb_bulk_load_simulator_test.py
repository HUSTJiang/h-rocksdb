#!/usr/bin/env python3
"""Small access-call regression matrix; keeps logs and database artifacts.

Usage: python3 tools/gaussdb_bulk_load_simulator_test.py [BINARY] [LOG_DIRECTORY]
"""
import pathlib
import re
import subprocess
import sys
import tempfile


def run_matrix(binary, logs):
    # Include short-tail batches that fit or overflow the remaining CU space,
    # full batches, and concurrently written batches sharing one CU.
    cases = [(1, 1, 1, 1, 1), (64, 37, 64, 1, 1),
             (65, 37, 64, 2, 2), (100, 37, 64, 2, 2),
             (257, 37, 64, 2, 2), (257, 64, 64, 1, 1),
             (63, 1, 64, 4, 3)]
    for rows, batch, capacity, threads, buckets in cases:
        # Independent sequential reservation oracle: access reserves the whole
        # incoming batch, abandoning a CU's slack if it cannot fit the batch.
        occupancy = []
        for first in range(0, rows, batch):
            incoming = min(batch, rows - first)
            if not occupancy or occupancy[-1] + incoming > capacity:
                occupancy.append(0)
            occupancy[-1] += incoming
        for ingest_only in (False, True):
            name = f'r{rows}-b{batch}-t{threads}-k{buckets}-ingest{int(ingest_only)}'
            cmd = [str(binary), f'--rows={rows}', f'--batch_rows={batch}',
                   f'--cu_rows={capacity}', f'--threads={threads}',
                   f'--buckets={buckets}']
            if ingest_only:
                cmd.append('--ingest-only')
            result = subprocess.run(cmd, capture_output=True, text=True, timeout=120)
            output = result.stdout + result.stderr
            (logs / (name + '.log')).write_text(output)
            assert result.returncode == 0, (name, output)
            contract = re.search(r'phase=ingest_call_contract (.*) PASS', output)
            assert contract, (name, output)
            fields = dict(re.findall(r'(\w+)=(\d+)', contract[1]))
            expected = dict(delta_puts=rows, delta_batch_applies=len(range(0, rows, batch)),
                            index_puts=rows, index_unique_checks=rows,
                            index_applies=rows, cudesc_puts=0,
                            cu_count=len(occupancy), last_cu_rows=occupancy[-1])
            for key, value in expected.items():
                assert int(fields[key]) == value, (name, key, fields, expected)
            assert 'RESULT PASS' in output, (name, output)
            if ingest_only:
                assert 'sst_bytes=0' in output and 'auto_flush_jobs=0' in output, name
            else:
                assert 'verify=after-insert cf=cudesc range_rows=0 PASS' in output, name
                final = dict(re.findall(r'verify=redo-reopen cf=(\w+) range_rows=(\d+) PASS', output))
                assert final == dict(index=str(rows + 2),
                                     delta=str(rows - occupancy[0] + 2),
                                     cudesc='12'), (name, final, occupancy)
                assert 'phase=old_snapshot_across_merge_and_compaction PASS' in output, name
            print(f'{name} PASS', flush=True)
    rejected = subprocess.run([str(binary), '--batch_rows=65', '--cu_rows=64'],
                              capture_output=True, text=True, timeout=10)
    assert rejected.returncode != 0 and 'batch_rows must not exceed' in rejected.stderr
    (logs / 'invalid-batch.log').write_text(rejected.stdout + rejected.stderr)


if __name__ == '__main__':
    executable = pathlib.Path(sys.argv[1] if len(sys.argv) > 1 else
                              'build-stage4/gaussdb_bulk_load_simulator').resolve()
    directory = pathlib.Path(sys.argv[2] if len(sys.argv) > 2 else
                             tempfile.mkdtemp(prefix='gaussdb-ingest-matrix-')).resolve()
    directory.mkdir(parents=True, exist_ok=True)
    print(f'logs={directory}', flush=True)
    run_matrix(executable, directory)
    print('15 scenarios PASS', flush=True)

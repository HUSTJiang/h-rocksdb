#!/usr/bin/env python3
"""Small access-call regression matrix; keeps logs and database artifacts.

Usage: python3 tools/gaussdb_bulk_load_simulator_test.py [BINARY] [LOG_DIRECTORY]
"""
import pathlib
import re
import subprocess
import sys
import tempfile


def verify_full(output, occupancy, rows, columns, width):
    contract = re.search(r'phase=full_merge_call_contract (.*) PASS', output)
    assert contract, output
    fields = dict(re.findall(r'(\w+)=(\d+)', contract[1]))
    assert {k: int(v) for k, v in fields.items()} == dict(
        scanned_rows=rows, delta_deletes=rows, cudesc_puts=len(occupancy) * (columns + 1),
        cudesc_unique_checks=len(occupancy) * (columns + 1), cus=len(occupancy))
    for phase in ('after-drain', 'reopen'):
        assert (f'verify_full={phase} index_rows={rows} delta_rows=0 '
                f'cudesc_rows={len(occupancy) * (columns + 1)} '
                f'cu_payload_bytes={rows * width} PASS') in output
    # Independent byte oracle over the actual durable CU payload, rather than
    # trusting the C++ write/read checksum or its descriptor metadata alone.
    artifact = pathlib.Path(re.search(r'^artifacts=(.*)$', output, re.M)[1])
    expected = bytearray()
    first = 0
    for count in occupancy:
        values = [b'delta-row' + row.to_bytes(8, 'big') +
                  bytes([ord('a') + row % 23]) * (width - 17)
                  for row in range(first, first + count)]
        for col in range(columns):
            lo, hi = width * col // columns, width * (col + 1) // columns
            for value in values:
                expected.extend(value[lo:hi])
        first += count
    assert (artifact / 'column-cu.bin').read_bytes() == expected
    timings = re.findall(r'cf_timing cf=(\w+) operation_seconds=([\d.]+) '
                         r'percent_of_cf_groups=([\d.]+)', output)
    assert {cf for cf, _, _ in timings} == {'index', 'delta', 'cudesc'}
    assert all(float(seconds) > 0 for _, seconds, _ in timings)
    assert abs(sum(float(percent) for _, _, percent in timings) - 100) < .001
    assert 'RESULT PASS mode=full-ingest' in output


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
        for mode in ("lifecycle", "ingest", "full"):
            ingest_only = mode == "ingest"
            name = f'r{rows}-b{batch}-t{threads}-k{buckets}-{mode}'
            cmd = [str(binary), f'--rows={rows}', f'--batch_rows={batch}',
                   f'--cu_rows={capacity}', f'--threads={threads}',
                   f'--buckets={buckets}']
            if ingest_only:
                cmd.append('--ingest-only')
            elif mode == 'full':
                cmd.append('--full-ingest')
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
            if mode == 'full':
                verify_full(output, occupancy, rows, 4, 128)
            elif ingest_only:
                assert 'sst_bytes=0' in output and 'auto_flush_jobs=0' in output, name
            else:
                assert 'verify=after-insert cf=cudesc range_rows=0 PASS' in output, name
                final = dict(re.findall(r'verify=redo-reopen cf=(\w+) range_rows=(\d+) PASS', output))
                assert final == dict(index=str(rows + 2),
                                     delta=str(rows - occupancy[0] + 2),
                                     cudesc='12'), (name, final, occupancy)
                assert 'phase=old_snapshot_across_merge_and_compaction PASS' in output, name
            print(f'{name} PASS', flush=True)
    # Non-divisible byte columns, and empty byte-columns: no lost/duplicated
    # bytes when column count exceeds the opaque row width.
    for columns, width in [(3, 131), (40, 32)]:
        name = f'full-columns{columns}-width{width}'
        result = subprocess.run([str(binary), '--full-ingest', '--rows=5',
                                 '--batch_rows=2', '--cu_rows=3',
                                 f'--columns={columns}', f'--delta_bytes={width}',
                                 '--cudesc_bytes=40'], capture_output=True,
                                text=True, timeout=120)
        output = result.stdout + result.stderr
        (logs / (name + '.log')).write_text(output)
        assert result.returncode == 0, (name, output)
        verify_full(output, [2, 3], 5, columns, width)
        print(f'{name} PASS', flush=True)
    for flags, error in [(['--full-ingest', '--ingest-only'], 'mutually exclusive'),
                          (['--full-ingest', '--cudesc_bytes=32'], 'cudesc_bytes >= 40')]:
        rejected = subprocess.run([str(binary)] + flags, capture_output=True,
                                  text=True, timeout=10)
        assert rejected.returncode != 0 and error in rejected.stderr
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
    print('26 scenarios PASS', flush=True)

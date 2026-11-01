#!/usr/bin/env python3
"""Freeze the supplied INSERT generator into a bounded binary API replay.

Only gen_workload.py runs, in a private temporary directory. No SQL client,
DELETE generator, merge command, or database setup script is executed.
"""
import argparse
import hashlib
import json
import pathlib
import re
import struct
import subprocess
import sys
import tempfile


def sha(data):
    return hashlib.sha256(data).hexdigest()


def extract_generator(raw):
    source = raw.decode('utf-8').replace('\r\n', '\n')
    start = source.index('gen_workload.py：\n') + len('gen_workload.py：\n')
    end = source.index('04_query_point_lookup.sql：', start)
    generator = source[start:end].strip() + '\n'
    assert generator.startswith('#!/usr/bin/env python3')
    return generator


def parse_batch(sql):
    lines = re.findall(
        r"^\s*\((\d+), (\d+), (\d+), (\d+), (\d+), (\d+), NULL, "
        r"(\d+), (\d+)\.00, '([A-Za-z0-9]{24})'\),?;?$", sql, re.M)
    orders = re.findall(
        r"^\s*\((\d+), (\d+), (\d+), (\d+), '([A-Za-z0-9]{13})', NULL, "
        r"(\d+), 1\),?$", sql, re.M)
    new_orders = re.findall(r'^\s*\((\d+), (\d+), (\d+)\),?;?$', sql, re.M)
    update = re.search(
        r'UPDATE stock SET s_quantity = s_quantity - (\d+), s_ytd = s_ytd \+ (\d+), '
        r's_order_cnt = s_order_cnt \+ 1 WHERE s_w_id = (\d+) AND s_i_id IN \(([^)]+)\);', sql)
    assert len(lines) == 500 and len(orders) == len(new_orders) == 200 and update, (
        len(lines), len(orders), len(new_orders), bool(update))
    oid, district, warehouse = map(int, lines[0][:3])
    quantity, ytd, update_warehouse = map(int, update.groups()[:3])
    items = [int(x) for x in update.group(4).split(',')]
    assert quantity == ytd and update_warehouse == warehouse
    assert len(items) == 300 and items == list(range(items[0], items[0] + 300))
    result = bytearray(struct.pack('<IIQII', warehouse, district, oid, items[0], quantity))
    for n, row in enumerate(lines):
        o, d, w, number, item, supply, qty, amount = map(int, row[:8])
        assert (o, d, w, number) == (oid, district, warehouse, n + 1)
        result += struct.pack('<IIII', item, supply, qty, amount)
        result += row[8].encode('ascii')
    for n, row in enumerate(orders):
        o, d, w, customer = map(int, row[:4])
        assert (o, d, w) == (oid + 500 + n, district, warehouse)
        assert tuple(map(int, new_orders[n])) == (o, d, w)
        result += struct.pack('<II', customer, int(row[5]))
        result += row[4].encode('ascii')
    assert len(result) == 24224
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--source', type=pathlib.Path,
                        default=pathlib.Path(__file__).resolve().parents[2] /
                        'gaussdb-read-reference/tpcc_lsm_upper_workload.txt')
    parser.add_argument('--out', type=pathlib.Path, required=True)
    parser.add_argument('--clients', type=int, default=16)
    parser.add_argument('--batches', type=int, default=100)
    parser.add_argument('--warehouses', type=int, default=100)
    parser.add_argument('--seed', type=int, default=20261101)
    args = parser.parse_args()
    assert 1 <= args.clients <= 64 and 1 <= args.batches <= 10000
    assert 1 <= args.warehouses <= 10000 and 0 <= args.seed <= 0xffffffff
    assert not args.out.exists(), 'Preserve existing traces'
    raw = args.source.read_bytes()
    generator = extract_generator(raw)
    args.out.mkdir(parents=True)
    records = []
    with tempfile.TemporaryDirectory(prefix='delta_tpcc_generator_') as temp:
        directory = pathlib.Path(temp)
        program = directory / 'gen_workload.py'
        program.write_text(generator)
        command = [sys.executable, '-c',
                   'import random,runpy,sys; random.seed(int(sys.argv.pop(1))); '
                   'p=sys.argv.pop(1); sys.argv[0]=p; runpy.run_path(p,run_name="__main__")',
                   str(args.seed), str(program), str(args.clients), str(args.batches),
                   str(args.warehouses)]
        run = subprocess.run(command, cwd=directory, capture_output=True, text=True, check=True)
        (args.out / 'generator.log').write_text(run.stdout + run.stderr)
        (args.out / 'generator.py').write_text(generator)
        for client in range(1, args.clients + 1):
            sql = (directory / f'workload/insert/client_{client}.sql').read_bytes()
            batches = re.findall(r'BEGIN;\s*(.*?)\s*COMMIT;', sql.decode(), re.S)
            assert len(batches) == args.batches
            trace = bytearray(struct.pack('<8sIIII', b'DTPCI001', client,
                                          args.batches, args.warehouses, args.seed))
            for batch in batches:
                trace += parse_batch(batch)
            path = args.out / f'client_{client}.trace'
            path.write_bytes(trace)
            records.append({'client': client, 'sql_sha256': sha(sql),
                            'sql_bytes': len(sql), 'trace_sha256': sha(trace),
                            'trace_bytes': len(trace)})
    total = args.clients * args.batches
    manifest = {'format': 'DTPCI001', 'source': str(args.source.resolve()),
                'source_sha256': sha(raw), 'generator_sha256': sha(generator.encode()),
                'clients': args.clients, 'batches_per_client': args.batches,
                'warehouses': args.warehouses, 'seed': args.seed,
                'transactions': total, 'logical_row_operations': total * 1200,
                'order_line_insert_rows': total * 500, 'stock_update_rows': total * 300,
                'orders_insert_branch_rows': total * 200, 'new_order_insert_rows': total * 200,
                'upsert_conflicts_in_generated_keyspace': 0,
                'explicit_merge_sql': False, 'explicit_consume_delete': False,
                'background_merge': 'scheduled separately by the C++ access-call replay',
                'clients_trace': records}
    (args.out / 'manifest.json').write_text(json.dumps(manifest, indent=2) + '\n')
    (args.out / 'config.txt').write_text(
        f'{args.clients} {args.batches} {args.warehouses} {args.seed}\n')
    print(json.dumps(manifest, indent=2))


if __name__ == '__main__':
    main()

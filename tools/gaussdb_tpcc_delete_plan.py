#!/usr/bin/env python3
"""Compile the reference DELETE/UPDATE SQL into a storage replay plan.

The real generators and their RNGs supply every command and predicate. Only
the initial fixture is projected: keep the index ranges the commands can visit,
and model untouched column bodies outside RocksDB. Never repair history misses
or replace logical DELETE events with physical Delta consumes.
"""
import argparse
from collections import defaultdict
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import re

from gaussdb_tpcc_workload import generate, PRIMARY_KEYS

TABLES = ['warehouse', 'district', 'customer', 'item', 'stock', 'orders',
          'new_order', 'order_line', 'history']
BASE_ROWS = dict(warehouse=1, district=10, customer=30000, item=0,
                 stock=100000, orders=30000, new_order=9000,
                 order_line=300000, history=30000)


def value(text):
    text = str(text)
    return text.replace('T', ' ') if len(text) > 10 and text[10] == 'T' else text


def tail(fields):
    result = b''
    for item in fields:
        text = value(item)
        result += (int(text).to_bytes(8, 'big') if text.isdigit()
                   else text.encode() + b'\0')
    return result.hex()


def matches(row, predicates):
    for column, op, expected in predicates:
        a, b = value(row[column]), value(expected)
        try:
            a, b = Decimal(a), Decimal(b)
        except Exception:
            pass
        if not {'=': a == b, '>': a > b, '<': a < b,
                '>=': a >= b, '<=': a <= b}[op]:
            return False
    return True


def build(profile, output, history_index=False):
    profile = Path(profile)
    metadata = json.loads((profile / 'profile.json').read_text())
    cfg = {**metadata['config'], 'history_index': history_index}
    clients, warehouses = cfg['write_clients'], cfg['warehouses']
    base = {t: BASE_ROWS[t] * warehouses for t in TABLES}
    base['item'] = 100000
    records, by_key, prefixes = {}, defaultdict(dict), defaultdict(list)
    history_matches = defaultdict(list)
    history_columns = ('h_c_w_id', 'h_c_d_id', 'h_c_id', 'h_date')
    next_id = dict(base)

    def add(table, row, tid=None, delta=False):
        pk = PRIMARY_KEYS[table]
        key = tail([row[k] for k in pk]) if pk else ''
        if pk and key in by_key[table]:
            return by_key[table][key]
        if tid is None:
            tid = next_id[table]
            next_id[table] += 1
        record = dict(table=TABLES.index(table), tid=tid, key=key, delta=delta)
        records[table, tid] = record
        if pk:
            by_key[table][key] = (tid, row)
            for n in range(len(pk) + 1):
                prefixes[table, tail([row[k] for k in pk[:n]])].append((tid, row))
        if table == 'history':
            if history_index:
                # The suffix is unique even when all business columns agree.
                record['key'] = tail([*(row[k] for k in history_columns), tid + 1])
            history_matches[tuple(value(row[k]) for k in history_columns)].append((tid, row))
        return tid, row

    insert = []
    delete = []
    for c in range(clients):
        def read(phase):
            return [json.loads(line) for line in
                    (profile / 'trace' / phase / f'client_{c}.jsonl').read_text().splitlines()]
        insert.append(read('insert'))
        delete.append(read('delete'))

    # Minimal base point domains, including both phases' update targets. All
    # base rows are column-resident; insert-phase light updates leave a Delta
    # overlay. Non-key values are width-modelled by the engine replay.
    for c in range(clients):
      for is_insert, commands in ((True, insert[c]), (False, delete[c])):
        for command in commands:
            table = command['table']
            if command['op'] != 'update' or command['lookup']['kind'] != 'get':
                continue
            row = {k: str(v) for k, op, v in command['predicate'] if op == '='}
            if table == 'warehouse':
                tid = int(row['w_id']) - 1
            elif table == 'district':
                tid = (int(row['d_w_id']) - 1) * 10 + int(row['d_id']) - 1
            elif table == 'customer':
                tid = ((int(row['c_w_id']) - 1) * 10 + int(row['c_d_id']) - 1) * 3000 + int(row['c_id']) - 1
            else:
                tid = (int(row['s_w_id']) - 1) * 100000 + int(row['s_i_id']) - 1
            add(table, row, tid, delta=False)
            if is_insert:
                records[table, tid]['delta'] = True

    # orders' actual PK includes customer before order id. Preserve the 3000
    # base index candidates per visited district in its non-tight prefix scan;
    # none matches the generated 10,000,000+ DML order-id predicate.
    domains = {(c // 10 + 1, c % 10 + 1) for c in range(clients)}
    for w, d in sorted(domains):
        if history_index:
            for customer in range(1, 3001):
                add('history', dict(h_c_w_id=w, h_c_d_id=d, h_c_id=customer,
                                    h_date='2020-01-01 00:00:00'),
                    ((w - 1) * 10 + d - 1) * 3000 + customer - 1)
        for order in range(1, 3001):
            add('orders', dict(o_w_id=w, o_d_id=d, o_c_id=order,
                               o_id=order, o_entry_d='2019-01-01 00:00:00'),
                ((w - 1) * 10 + d - 1) * 3000 + order - 1)

    for commands in insert:
        for command in commands:
            if command['op'] not in ('insert', 'upsert'):
                continue
            for fields in command['rows']:
                add(command['table'], dict(zip(command['columns'], fields)), delta=True)

    result, counts = [], defaultdict(int)
    deleted = set()
    for c, commands in enumerate(delete):
        compiled = []
        for command in commands:
            table = command['table']
            kind = command['lookup']['kind']
            fields = [v for _, v in command['lookup']['equality_prefix']]
            if table == 'history':
                equal = {k: v for k, op, v in command['predicate'] if op == '='}
                history_key = tuple(value(equal[k]) for k in history_columns)
                candidates = history_matches.get(history_key, [])
                if history_index:
                    kind, fields = 'prefix', list(history_key)
            prefix = tail(fields)
            if table != 'history':
                candidates = ([(by_key[table][prefix])] if kind == 'get'
                              and prefix in by_key[table] else
                              prefixes.get((table, prefix), []))
            selected = sorted(tid for tid, row in candidates
                              if (table, tid) not in deleted and matches(row, command['predicate']))
            # new_order has a tight range on the next PK component.
            lower = prefix
            upper = ''
            pk = PRIMARY_KEYS[table]
            n = len(fields)
            if n < len(pk):
                for col, op, v in command['predicate']:
                    if col == pk[n] and op == '>=':
                        lower = tail(fields + [v])
                    if col == pk[n] and op == '<':
                        upper = tail(fields + [v])
            op = dict(table=TABLES.index(table), delete=command['op'] == 'delete',
                      kind=kind, prefix=prefix, lower=lower,
                      upper=upper, expected=selected,
                      statement=command['statement'])
            if table == 'warehouse' and kind == 'get' and re.fullmatch(
                    r'w_ytd = w_ytd \+ [1-9]\d*\.00', command.get('set', '')):
                op['warehouse_increment'] = True
            compiled.append(op)
            counts[table + '.' + command['op'] + '.statements'] += 1
            counts[table + '.' + command['op'] + '.rows'] += len(selected)
            if command['op'] == 'delete':
                deleted.update((table, tid) for tid in selected)
        result.append(compiled)
    rows = sorted(records.values(), key=lambda x: (x['table'], x['tid']))
    plan = dict(format='gaussdb-test-delete-storage-v1', config=cfg,
                source_sha256=metadata['source_sha256'],
                clients=result, seed=rows, base_rows=base,
                final_index_rows=sum(bool(r['key']) and
                                     (TABLES[r['table']], r['tid']) not in deleted for r in rows),
                counts=dict(counts), limitations=[
                    'Real generated SQL command order/autocommit/keys/predicate matches; no GaussDB SQL executor.',
                    'Projected post-insert fixture: only accessed index domains, complete orders prefix candidates, column bodies outside RocksDB.',
                    'Initial scalar overlays collapse insert-phase updates at the post-insert logical snapshot; initial row values use reference-width opaque bytes.',
                    'Base history bodies are column-resident; descriptor cardinality covers the configured base table. Generated history misses are retained.',
                    'Indexed history includes base keys for all replayed warehouse/district domains and generated insert keys; h_id is represented by a unique integer per physical row.',
                    'The current run_all.sh does not invoke the standalone run_hstore_merge.sh; physical cleanup is an explicit supplementary phase.'])
    output = Path(output)
    output.write_text(json.dumps(plan, separators=(',', ':')))
    print(json.dumps(dict(plan=str(output), sha256=hashlib.sha256(output.read_bytes()).hexdigest(),
                          seed_rows=len(rows), counts=dict(counts)), indent=2))


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--out', type=Path, required=True)
    p.add_argument('--clients', type=int, default=64)
    p.add_argument('--batches', type=int, default=1)
    p.add_argument('--order-batch', type=int, default=200)
    p.add_argument('--warehouses', type=int, default=100)
    p.add_argument('--profile', type=Path,
                   help='reuse an existing frozen reference profile and trace')
    p.add_argument('--history-index', action='store_true',
                   help='seed and use the indexed SQL history primary key')
    p.add_argument('--reference', type=Path, default=Path(__file__).resolve().parents[2] / 'gaussdb-read-reference/test')
    a = p.parse_args()
    a.out.mkdir(parents=True, exist_ok=False)
    profile = a.profile
    if profile is None:
        profile = a.out / 'reference'
        generate(a.reference, profile, a.clients, a.batches, a.order_batch, a.warehouses)
    build(profile, a.out / 'plan.json', history_index=a.history_index)


if __name__ == '__main__':
    main()

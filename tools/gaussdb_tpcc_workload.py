#!/usr/bin/env python3
"""Lower the reference test's generated SQL to deterministic storage input.

This is a reader for the small SQL subset emitted by those generators, not a
SQL executor. Each JSONL record remains one SQL command/transaction. The engine
runner must execute Get/prefix/scan and row writes, not replay SQL row counts.
"""
import argparse
import collections
import contextlib
import csv
import hashlib
import importlib.util
import io
import json
import os
from pathlib import Path
import random
import re


PRIMARY_KEYS = {
    'warehouse': ['w_id'], 'district': ['d_w_id', 'd_id'],
    'customer': ['c_w_id', 'c_d_id', 'c_id'], 'history': [],
    'item': ['i_id'], 'stock': ['s_w_id', 's_i_id'],
    'orders': ['o_w_id', 'o_d_id', 'o_c_id', 'o_id', 'o_entry_d'],
    'new_order': ['no_w_id', 'no_d_id', 'no_o_id', 'no_entry_d'],
    'order_line': ['ol_w_id', 'ol_d_id', 'ol_o_id', 'ol_number',
                   'ol_delivery_d'],
}


def statements(text):
    # Reference strings contain only alphanumeric data and timestamps. Quoted
    # delimiters are still handled so extracting a statement never truncates it.
    text = '\n'.join(line for line in text.splitlines()
                     if not line.lstrip().startswith(('--', '\\')))
    quoted = False
    start = 0
    for i, char in enumerate(text):
        if char == "'":
            quoted = not quoted
        elif char == ';' and not quoted:
            sql = text[start:i].strip()
            if sql:
                yield sql
            start = i + 1
    if text[start:].strip() or quoted:
        raise ValueError('unterminated reference statement')


def literal(value):
    value = value.strip()
    if value.upper() == 'NULL':
        return None
    if value.startswith("'") and value.endswith("'"):
        return value[1:-1]
    if re.fullmatch(r'-?\d+', value):
        return int(value)
    if re.fullmatch(r'-?\d+\.\d+', value):
        return value  # Preserve exact decimal text, not a binary float.
    raise ValueError('unsupported reference literal: ' + value)


def predicates(text):
    result = []
    for term in re.split(r'\s+AND\s+', text.strip(), flags=re.I):
        match = re.fullmatch(r'(\w+)\s*(>=|<=|=|>|<)\s*(.+)', term.strip())
        if not match:
            raise ValueError('unsupported reference predicate: ' + term)
        result.append([match[1], match[2], literal(match[3])])
    return result


def lookup(table, terms):
    keys = PRIMARY_KEYS[table]
    if not keys:
        return {'kind': 'scan', 'equality_prefix': []}
    eq = {column: value for column, op, value in terms if op == '='}
    prefix = []
    for key in keys:
        if key not in eq:
            break
        prefix.append([key, eq[key]])
    return {'kind': 'get' if len(prefix) == len(keys) else 'prefix',
            'equality_prefix': prefix}


def lower(sql):
    insert = re.fullmatch(
        r'INSERT\s+INTO\s+(\w+)\s*\((.*?)\)\s*VALUES\s*(.*)', sql,
        re.I | re.S)
    if insert:
        table, columns, tail = insert.groups()
        columns = [s.strip() for s in columns.split(',')]
        conflict = re.split(r'\s+ON\s+CONFLICT\s*', tail, maxsplit=1,
                            flags=re.I)
        # SQL strings emitted by these generators have no parentheses.
        tuples = re.findall(r'\(([^()]*)\)', conflict[0])
        if not tuples or re.sub(r'\([^()]*\)|[\s,]', '', conflict[0]):
            raise ValueError('unsupported reference VALUES: ' + tail[:100])
        rows = []
        for value_tuple in tuples:
            fields = next(csv.reader([value_tuple], quotechar="'",
                                     skipinitialspace=True))
            # csv strips quotes; retain SQL types with a quoted-token split.
            tokens = re.findall(r"'[^']*'|[^,]+", value_tuple)
            values = [literal(token) for token in tokens]
            if len(fields) != len(columns) or len(values) != len(columns):
                raise ValueError('VALUES arity mismatch')
            rows.append(values)
        result = {'op': 'insert', 'table': table, 'columns': columns,
                  'rows': rows, 'transaction': 'autocommit'}
        if len(conflict) == 2:
            result['op'] = 'upsert'
            match = re.fullmatch(r'\((.*?)\)\s+DO\s+UPDATE\s+SET\s+(.*)',
                                 conflict[1], re.I | re.S)
            if not match:
                raise ValueError('unsupported reference ON CONFLICT')
            result['conflict_columns'] = [s.strip() for s in match[1].split(',')]
            result['set'] = match[2].strip()
        return result
    modify = re.fullmatch(
        r'(UPDATE|DELETE\s+FROM)\s+(\w+)\s+(?:SET\s+(.*?)\s+)?WHERE\s+(.*)',
        sql, re.I | re.S)
    if modify:
        op, table, assignments, where = modify.groups()
        terms = predicates(where)
        result = {'op': 'update' if op.upper() == 'UPDATE' else 'delete',
                  'table': table, 'predicate': terms,
                  'lookup': lookup(table, terms), 'transaction': 'autocommit'}
        if assignments:
            result['set'] = assignments.strip()
        return result
    select = re.fullmatch(r'SELECT\s+(.*?)\s+FROM\s+(\w+)\s+WHERE\s+(.*)',
                          sql, re.I | re.S)
    if select:
        columns, table, tail = select.groups()
        parts = re.split(r'\s+ORDER\s+BY\s+', tail, maxsplit=1, flags=re.I)
        terms = predicates(parts[0])
        result = {'op': 'select', 'table': table,
                  'columns': [s.strip() for s in columns.split(',')],
                  'predicate': terms, 'lookup': lookup(table, terms),
                  'transaction': 'autocommit'}
        if len(parts) == 2:
            result['order_by'] = parts[1].strip()
        return result
    raise ValueError('unsupported reference statement: ' + sql[:120])


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def schema(reference):
    """Read CSV columns for the historical, unindexed history replay.

    The live SQL test can add a generated history ID. That column is absent
    from both the CSV and the frozen replay schema.
    """
    ddl = (Path(reference) / '01_create_tables.sql').read_text()
    result = {}
    for table, body in re.findall(r'CREATE TABLE (\w+)\s*\((.*?)\)\s*WITH',
                                  ddl, re.S | re.I):
        columns = re.findall(r'^\s*(\w+)\s+(?:INTEGER|VARCHAR|CHAR|NUMERIC|TIMESTAMP)\b',
                             body, re.M | re.I)
        if table in PRIMARY_KEYS:
            result[table] = {'columns': columns,
                             'primary_key': PRIMARY_KEYS[table],
                             'csv': 'order.csv' if table == 'orders' else table + '.csv'}
    if result.keys() != PRIMARY_KEYS.keys():
        raise ValueError('reference DDL does not describe all workload tables')
    return result


def generate_base(reference, output, warehouses, seed):
    """Call the original generators with an output argument; never their main."""
    spec = importlib.util.spec_from_file_location('reference_base',
                                                 Path(reference) / 'gen_data.py')
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    directory = Path(output) / 'data'
    directory.mkdir(exist_ok=False)
    state = random.getstate()
    try:
        random.seed(seed)
        with (Path(output) / 'base-generation.log').open('w') as log:
            with contextlib.redirect_stdout(log):
                for table in module.ALL_TABLES:
                    module.TABLE_GENERATORS[table](warehouses, str(directory))
    finally:
        random.setstate(state)


def generate(reference, output, clients=16, batches=1, order_batch=200,
             warehouses=None, seed=20261106):
    reference, output = Path(reference).resolve(), Path(output).resolve()
    raw = json.loads((reference / 'config.json').read_text())
    raw.update(write_clients=clients, max_concurrent=clients,
               batches_per_client=batches, order_batch=order_batch,
               history_index=False)
    if warehouses is not None:
        raw['warehouses'] = warehouses
    if min(clients, batches, order_batch, raw['warehouses']) < 1:
        raise ValueError('workload dimensions must be positive')
    if clients > min(100000, raw['warehouses'] * 10):
        raise ValueError('clients exceed distinct reference client domains')
    output.mkdir(parents=True, exist_ok=False)
    (output / 'schema.json').write_text(json.dumps(schema(reference), indent=2))
    counts, tables = {}, {}
    source_files = ['config.json', 'gen_workload.py', 'gen_workload_delete.py',
                    'gen_data.py', 'gen_create_tables.py', '03_create_indexes.sql',
                    'run_setup.sh', 'run_queries.sh',
                    'workload/query/04_query_point_lookup.sql',
                    'workload/query/05_query_stock_level.sql']
    source_hashes = {name: sha(reference / name) for name in source_files
                     if (reference / name).is_file()}
    old_cwd, rng_state = Path.cwd(), random.getstate()
    history = {}
    history_misses = 0
    try:
        os.chdir(output)
        for phase, script in [('insert', 'gen_workload.py'),
                              ('delete', 'gen_workload_delete.py')]:
            spec = importlib.util.spec_from_file_location('reference_' + phase,
                                                         reference / script)
            module = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(module)
            cfg = module.load_config()
            cfg.update(warehouses=raw['warehouses'], write_clients=clients,
                       batches_per_client=batches, order_batch=order_batch)
            ratios = raw['ratios']
            cfg.update(update_batch=int(order_batch * ratios['stock_update']),
                       upsert_batch=int(order_batch * ratios['orders']),
                       wh_update_batch=max(1, int(order_batch * ratios['warehouse_update'])),
                       dist_update_batch=max(1, int(order_batch * ratios['district_update'])),
                       cust_update_batch=max(1, int(order_batch * ratios['customer_update'])))
            if phase == 'insert':
                cfg.update(insert_batch=int(order_batch * ratios['order_line']),
                           hist_insert_batch=int(order_batch * ratios['history_insert']))
            else:
                cfg.update(delete_batch=int(order_batch * ratios['order_line']),
                           hist_delete_batch=int(order_batch * ratios['history_insert']))
            module.load_config = lambda: cfg
            random.seed(seed)
            log = io.StringIO()
            with contextlib.redirect_stdout(log):
                module.main()
            (output / (phase + '-generation.log')).write_text(log.getvalue())
            counts[phase] = collections.Counter()
            tables[phase] = collections.Counter()
            traces = output / 'trace' / phase
            traces.mkdir(parents=True)
            for client in range(clients):
                source = output / 'workload' / phase / f'client_{client}.sql'
                with (traces / f'client_{client}.jsonl').open('w') as dest:
                    for number, sql in enumerate(statements(source.read_text()), 1):
                        op = lower(sql)
                        op.update(client=client, statement=number)
                        dest.write(json.dumps(op, separators=(',', ':')) + '\n')
                        counts[phase][op['op']] += 1
                        tables[phase][op['table']] += 1
                        if op['table'] == 'history':
                            if phase == 'insert':
                                for values in op['rows']:
                                    row = dict(zip(op['columns'], values))
                                    key = tuple(row[k] for k in
                                                ['h_c_w_id', 'h_c_d_id', 'h_c_id', 'h_date'])
                                    history[key] = history.get(key, 0) + 1
                            else:
                                eq = {k: v for k, cmp, v in op['predicate'] if cmp == '='}
                                key = tuple(eq[k] for k in
                                            ['h_c_w_id', 'h_c_d_id', 'h_c_id', 'h_date'])
                                if history.get(key, 0):
                                    history[key] = 0
                                else:
                                    history_misses += 1
    finally:
        os.chdir(old_cwd)
        random.setstate(rng_state)
    point_queries = [lower(sql) for sql in statements(
        (reference / 'workload/query/04_query_point_lookup.sql').read_text())]
    stock_sql = (reference / 'workload/query/05_query_stock_level.sql').read_text()
    (output / 'queries.json').write_text(json.dumps({
        'point_queries': point_queries,
        'stock_level': {'sql': stock_sql, 'warehouse': 1, 'district': 1,
                        'threshold': 15, 'base_next_order': 3001,
                        'order_interval': [2981, 3001],
                        'plan_alternatives': ['index_nested_loop', 'hash_join'],
                        'iterations': 3}, 'clients': clients}, indent=2))
    w = raw['warehouses']
    base_rows = dict(warehouse=w, district=w * 10, customer=w * 30000,
                     history=w * 30000, item=100000, stock=w * 100000,
                     orders=w * 30000, new_order=w * 9000,
                     order_line_expected=w * 300000)
    profile = {
        'format': 'gaussdb-test-storage-input-v1', 'config': raw, 'seed': seed,
        'source_sha256': source_hashes, 'primary_keys': PRIMARY_KEYS,
        'base_rows': base_rows, 'base_order_line_count': 'random 5..15 per order',
        'post_load_primary_keys': not raw.get('partition', True),
        'phase_statements': {k: dict(v) for k, v in counts.items()},
        'table_statements': {k: dict(v) for k, v in tables.items()},
        'history_delete_misses_against_inserted_rows': history_misses,
        'client_domains': [{'client': c, 'warehouse': c // 10 + 1,
                            'district': c % 10 + 1,
                            'item_first': c * (100000 // clients) + 1,
                            'item_last': 100000 if c == clients - 1 else
                                         (c + 1) * (100000 // clients)}
                           for c in range(clients)],
        'limitations': ['SQL is lowered to the RocksDB storage model, not run through GaussDB SQL/executor',
                        'Stock-Level uses the explicitly selected index nested-loop plan',
                        'Base CSV is generated with the reference generator and imported by the simulator',
                        'Generator mismatches retained; some history deletes may match no inserted row'],
    }
    (output / 'profile.json').write_text(json.dumps(profile, indent=2))
    return profile


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--reference', type=Path,
                        default=Path(__file__).resolve().parents[2] /
                        'gaussdb-read-reference/test')
    parser.add_argument('--output', required=True, type=Path)
    parser.add_argument('--clients', type=int, default=16)
    parser.add_argument('--batches', type=int, default=1)
    parser.add_argument('--order-batch', type=int, default=200)
    parser.add_argument('--warehouses', type=int)
    parser.add_argument('--seed', type=int, default=20261106)
    parser.add_argument('--base-csv', action='store_true',
                        help='also run the reference base CSV generators')
    args = parser.parse_args()
    profile = generate(args.reference, args.output, args.clients, args.batches,
                       args.order_batch, args.warehouses, args.seed)
    if args.base_csv:
        generate_base(args.reference, args.output,
                      profile['config']['warehouses'], args.seed)
    print(json.dumps({'output': str(args.output.resolve()),
                      'clients': args.clients,
                      'phase_statements': profile['phase_statements'],
                      'history_delete_misses': profile[
                          'history_delete_misses_against_inserted_rows']}, indent=2))


if __name__ == '__main__':
    main()

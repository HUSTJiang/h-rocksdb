#!/usr/bin/env python3
"""Check reference-generated command boundaries and storage access shapes."""
import json
from pathlib import Path
import tempfile
import unittest

from gaussdb_tpcc_workload import generate, lower, statements


class ReferenceWorkloadTest(unittest.TestCase):
    def test_statement_and_literal_boundaries(self):
        sql = "-- comment\n\\set ON_ERROR_STOP off\n" \
              "INSERT INTO history(h_data,h_amount) VALUES ('a;b',10.00);\n" \
              "UPDATE warehouse SET w_ytd=w_ytd+2 WHERE w_id=1;\n"
        commands = [lower(x) for x in statements(sql)]
        self.assertEqual(commands[0]['rows'], [['a;b', '10.00']])
        self.assertEqual(commands[1]['lookup']['kind'], 'get')
        self.assertTrue(all(c['transaction'] == 'autocommit' for c in commands))

    def test_real_primary_key_shapes(self):
        cases = [
            ('SELECT s_quantity FROM stock WHERE s_w_id=1 AND s_i_id=5000',
             'get', 2),
            ('DELETE FROM history WHERE h_c_w_id=1 AND h_c_d_id=1 '
             "AND h_c_id=100 AND h_date='2020-01-01'", 'scan', 0),
            ('UPDATE orders SET o_carrier_id=3 WHERE o_w_id=1 '
             'AND o_d_id=1 AND o_id>=10002000 AND o_id<10004000', 'prefix', 2),
            ('SELECT ol_i_id FROM order_line WHERE ol_w_id=1 AND ol_d_id=1 '
             'AND ol_o_id=2101 AND ol_number=1', 'prefix', 4),
        ]
        for sql, mode, prefix in cases:
            op = lower(sql)
            self.assertEqual(op['lookup']['kind'], mode)
            self.assertEqual(len(op['lookup']['equality_prefix']), prefix)

    def test_actual_reference_generators_with_16_clients(self):
        reference = Path(__file__).resolve().parents[2] / 'gaussdb-read-reference/test'
        if not reference.is_dir():
            self.skipTest('read-only GaussDB reference not present')
        with tempfile.TemporaryDirectory(prefix='tpcc-reference-input-') as temp:
            output = Path(temp) / 'profile'
            profile = generate(reference, output)
            self.assertEqual(profile['config']['write_clients'], 16)
            schema = json.loads((output / 'schema.json').read_text())
            self.assertEqual(schema['stock']['columns'][:3],
                             ['s_i_id', 's_w_id', 's_quantity'])
            self.assertEqual(schema['orders']['csv'], 'order.csv')
            self.assertEqual(schema['history']['primary_key'], [])
            self.assertEqual(sum(profile['base_rows'].values()), 50001100)
            self.assertEqual(profile['phase_statements']['insert'],
                             {'insert': 48, 'update': 35200, 'upsert': 3200})
            self.assertEqual(profile['phase_statements']['delete'],
                             {'delete': 3232, 'update': 35216})
            domains = profile['client_domains']
            self.assertEqual([d['warehouse'] for d in domains], [1]*10 + [2]*6)
            self.assertEqual(domains[0]['item_first'], 1)
            self.assertEqual(domains[-1]['item_last'], 100000)
            queries = json.loads((output / 'queries.json').read_text())
            self.assertEqual(len(queries['point_queries']), 15)
            self.assertEqual(queries['stock_level']['order_interval'], [2981, 3001])
            self.assertEqual(sum(q['lookup']['kind'] == 'get' for q in
                                 queries['point_queries']), 10)
            # Reproduce generator mismatches rather than silently repairing
            # history keys to make every DELETE report a successful row.
            self.assertGreater(profile['history_delete_misses_against_inserted_rows'], 0)
            for phase in ['insert', 'delete']:
                for path in (output / 'trace' / phase).glob('*.jsonl'):
                    commands = [json.loads(line) for line in path.read_text().splitlines()]
                    self.assertEqual(len(commands), 2403)
                    self.assertEqual([c['statement'] for c in commands],
                                     list(range(1, 2404)))
                    self.assertTrue(all(c['transaction'] == 'autocommit'
                                        for c in commands))


if __name__ == '__main__':
    unittest.main()

#!/usr/bin/env python3
"""Conformance checks against the supplied SQL generator, without a SQL server."""
import hashlib
import importlib.util
import json
import pathlib
import re
import struct
import subprocess
import sys
import tempfile
import unittest

SCRIPT = pathlib.Path(__file__).with_name('delta_tpcc_ingest_trace.py')
SOURCE = SCRIPT.parents[2] / 'gaussdb-read-reference/tpcc_lsm_upper_workload.txt'
SPEC = importlib.util.spec_from_file_location('tpcc_trace', SCRIPT)
TRACE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(TRACE)


class TraceConformanceTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.temp = tempfile.TemporaryDirectory(prefix='delta_tpcc_trace_test_')
        cls.directory = pathlib.Path(cls.temp.name)
        cls.outputs = [cls.directory / name for name in ['a', 'b']]
        for output in cls.outputs:
            subprocess.run([sys.executable, str(SCRIPT), '--out', str(output),
                            '--clients', '2', '--batches', '2', '--warehouses', '2'],
                           check=True, capture_output=True, text=True)
        program = cls.directory / 'gen_workload.py'
        program.write_text(TRACE.extract_generator(SOURCE.read_bytes()))
        subprocess.run([sys.executable, '-c',
                        'import random,runpy,sys; random.seed(20261101); '
                        'p=sys.argv.pop(1); sys.argv[0]=p; runpy.run_path(p,run_name="__main__")',
                        str(program), '2', '2', '2'], cwd=cls.directory,
                       check=True, capture_output=True, text=True)
        sql = (cls.directory / 'workload/insert/client_1.sql').read_text()
        cls.batch = re.findall(r'BEGIN;\s*(.*?)\s*COMMIT;', sql, re.S)[0]

    @classmethod
    def tearDownClass(cls):
        cls.temp.cleanup()

    def test_repeatable_input_identity(self):
        a, b = self.outputs
        self.assertEqual((a / 'manifest.json').read_bytes(), (b / 'manifest.json').read_bytes())
        for client in [1, 2]:
            self.assertEqual((a / f'client_{client}.trace').read_bytes(),
                             (b / f'client_{client}.trace').read_bytes())

    def test_manifest_counts_all_four_statements(self):
        manifest = json.loads((self.outputs[0] / 'manifest.json').read_text())
        self.assertEqual(manifest['logical_row_operations'], 4800)
        self.assertEqual(manifest['order_line_insert_rows'], 2000)
        self.assertEqual(manifest['stock_update_rows'], 1200)
        self.assertEqual(manifest['orders_insert_branch_rows'], 800)
        self.assertEqual(manifest['new_order_insert_rows'], 800)
        self.assertEqual(manifest['upsert_conflicts_in_generated_keyspace'], 0)
        self.assertFalse(manifest['explicit_merge_sql'])
        self.assertFalse(manifest['explicit_consume_delete'])
        self.assertEqual(manifest['source_sha256'], hashlib.sha256(SOURCE.read_bytes()).hexdigest())

    def test_trace_codec_matches_original_sql(self):
        raw = (self.outputs[0] / 'client_1.trace').read_bytes()
        self.assertEqual(struct.unpack('<8sIIII', raw[:24]), (b'DTPCI001', 1, 2, 2, 20261101))
        self.assertEqual(len(raw), 24 + 2 * 24224)
        self.assertEqual(raw[24:24 + 24224], TRACE.parse_batch(self.batch))

    def test_final_tuple_semicolon_preserved(self):
        # The source's final order_line and new_order tuple has a trailing ';'.
        # Dropping that row used to produce 499-row traces.
        self.assertEqual(len(TRACE.parse_batch(self.batch)), 24224)
        self.assertEqual(TRACE.parse_batch(self.batch.replace(';', ';\n')),
                         TRACE.parse_batch(self.batch))

    def test_reject_missing_order_line(self):
        malformed = re.sub(r'^\s*\([^\n]+NULL[^\n]+\),?;?\n', '', self.batch, count=1, flags=re.M)
        with self.assertRaises(AssertionError):
            TRACE.parse_batch(malformed)

    def test_reject_inconsistent_update_expression(self):
        malformed = re.sub(r's_ytd = s_ytd \+ \d+', 's_ytd = s_ytd + 99', self.batch)
        with self.assertRaises(AssertionError):
            TRACE.parse_batch(malformed)

    def test_reject_noncontiguous_stock_set(self):
        match = re.search(r's_i_id IN \(([^)]+)\)', self.batch)
        values = match.group(1).split(',')
        values[1] = values[0]
        malformed = self.batch[:match.start(1)] + ','.join(values) + self.batch[match.end(1):]
        with self.assertRaises(AssertionError):
            TRACE.parse_batch(malformed)

    def test_reject_wrong_new_order_primary_key(self):
        start = self.batch.index('INSERT INTO new_order')
        suffix = re.sub(r'\((\d+), (\d+), (\d+)\)', '(1, 1, 1)',
                        self.batch[start:], count=1)
        with self.assertRaises(AssertionError):
            TRACE.parse_batch(self.batch[:start] + suffix)

    def test_existing_trace_is_never_overwritten(self):
        manifest = self.outputs[0] / 'manifest.json'
        before = manifest.read_bytes()
        result = subprocess.run([sys.executable, str(SCRIPT), '--out', str(self.outputs[0])],
                                capture_output=True, text=True)
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(manifest.read_bytes(), before)


if __name__ == '__main__':
    unittest.main(verbosity=2)

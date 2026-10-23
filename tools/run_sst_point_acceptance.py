#!/usr/bin/env python3
"""Separate compilation, correctness and performance; retain every command/log."""
import argparse
import datetime
import json
import pathlib
import subprocess
import sys

ROOT = pathlib.Path(__file__).resolve().parents[1]
parser = argparse.ArgumentParser()
parser.add_argument('phase', choices=['build', 'correctness', 'perf'])
parser.add_argument('--output', required=True)
parser.add_argument('--keys', type=int, default=40000000)
parser.add_argument('--reads', type=int, default=None)
parser.add_argument('--rounds', type=int, default=3)
parser.add_argument('--variants', default='native,current,accelerated')
parser.add_argument('--modes', default='prepare,read,range,compact,recover')
parser.add_argument('--jobs', type=int, default=32)
parser.add_argument('--filter', default='NativePointIndexTest.*:DBBasicTest.NativePoint*')
parser.add_argument('--table-filter', default='*')
args = parser.parse_args()
out = pathlib.Path(args.output).resolve()
out.mkdir(parents=True, exist_ok=True)
debug = ROOT / 'build-index-native-debug'
release = ROOT / 'build-index-native-release'


def run(name, command):
    log = out / (name + '.log')
    if log.exists():
        raise RuntimeError('refusing to overwrite existing log: ' + str(log))
    entry = {'name': name, 'cwd': str(ROOT), 'argv': [str(x) for x in command],
             'start': datetime.datetime.now().isoformat(), 'log': str(log)}
    print(json.dumps(entry), flush=True)
    with (out / 'commands.jsonl').open('a') as commands:
        commands.write(json.dumps(entry) + '\n')
    with log.open('w') as stream:
        result = subprocess.run(entry['argv'], cwd=ROOT, stdout=stream,
                                stderr=subprocess.STDOUT)
    entry['exit_code'] = result.returncode
    entry['end'] = datetime.datetime.now().isoformat()
    with (out / 'results.jsonl').open('a') as results:
        results.write(json.dumps(entry) + '\n')
    print(name, 'exit=', result.returncode, flush=True)
    if result.returncode:
        print(log.read_text()[-16000:], flush=True)
        sys.exit(result.returncode)


if args.phase == 'build':
    for kind, directory in [('Debug', debug), ('Release', release)]:
        run('configure-' + kind, ['cmake', '-S', ROOT, '-B', directory,
            '-DCMAKE_BUILD_TYPE=' + kind, '-DROCKSDB_BUILD_SHARED=OFF',
            '-DWITH_TESTS=ON', '-DWITH_BENCHMARK_TOOLS=ON',
            '-DWITH_SNAPPY=OFF', '-DWITH_LZ4=OFF', '-DWITH_ZSTD=ON',
            '-DWITH_ZLIB=OFF', '-DWITH_BZ2=OFF'])
        targets = ['sst_point_bench'] if kind == 'Release' else [
            'db_basic_test', 'options_settable_test', 'sst_point_bench', 'table_test']
        run('compile-' + kind, ['cmake', '--build', directory, '-j', args.jobs,
            '--target', *targets])
elif args.phase == 'correctness':
    if args.filter:
        run('native-point-correctness', [debug / 'db_basic_test',
            '--gtest_filter=' + args.filter])
    run('options-correctness', [debug / 'options_settable_test'])
    run('table-regression', [debug / 'table_test', '--gtest_filter=' + args.table_filter])
else:
    bench = release / 'sst_point_bench'
    variants = {
        'native': (bench, ['--accelerate=0']),
        'current': (ROOT / 'bench_logs/sst-point-extensions-20261022/frozen-current/sst_point_bench',
                    ['--accelerate=1']),
        'accelerated': (bench, ['--accelerate=1']),
    }
    names = args.variants.split(',')
    for round_no in range(1, args.rounds + 1):
        # Rotate cohorts to reduce fixed-order bias; never overlap loads.
        order = names[(round_no - 1) % len(names):] + names[:(round_no - 1) % len(names)]
        for name in order:
            executable, flags = variants[name]
            label = name + '-' + str(round_no)
            db = out / ('db-' + label)
            if db.exists():
                raise RuntimeError('refusing to overwrite DB: ' + str(db))
            common = ['/usr/bin/time', '-v', executable, '--db=' + str(db),
                      '--keys=' + str(args.keys), '--comparator=kvpack', *flags]
            for mode in args.modes.split(','):
                extra = ['--mode=' + mode, '--threads=' + ('1' if mode == 'prepare' else '8')]
                if args.reads is not None:
                    extra += ['--reads=' + str(args.reads)]
                run(label + '-' + mode, common + extra)

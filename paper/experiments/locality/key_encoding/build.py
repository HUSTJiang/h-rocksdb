import hashlib
import json
from pathlib import Path
import subprocess

root = Path(__file__).resolve().parent
build = root.parent
original = json.loads((build / 'route-e1-path-pilot/build.json').read_text())['compile']
base = original[:original.index('-o')]
paper = build / 'route-paper-worktree'
upstream = build / 'route-baselines/rocksdb-8.1.1-6a436150'
libs = {'route': build / 'route-restart-candidate/librocksdb.a',
        'upstream': upstream / 'build/librocksdb.a'}
def digest(path):
    with path.open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()

adapters = {}
for engine in libs:
    flags = base + ['-DROUTE'] if engine == 'route' else [s.replace(str(paper), str(upstream / 'src')) for s in base]
    adapters[engine] = root / (engine + '_adapter.o')
    subprocess.run([*flags, '-DVALUE_BYTES=80', '-std=c++17', '-c', root / 'rocks_adapter.cc',
                    '-o', adapters[engine]], check=True)

records = {}
for i, kind in enumerate(['le', 'be', 'tenant'], 1):
    loc = root / 'bin' / kind
    loc.mkdir(parents=True, exist_ok=True)
    common = loc / 'client.o'
    flags = ['g++', '-O3', '-march=native', '-DNDEBUG', '-pthread', '-std=c++17',
             '-DVALUE_BYTES=80', f'-DKEY_FORMAT={i}']
    subprocess.run([*flags, '-c', root / 'scale_client.cc', '-o', common], check=True)
    records[kind] = dict(common_sha256=digest(common), flags=flags, binaries={})
    for engine, lib in libs.items():
        binary = loc / (engine + '80')
        subprocess.run(['g++', '-pthread', common, adapters[engine], lib,
                        '-ldl', '-lgflags', '-lrt', '-o', binary], check=True)
        records[kind]['binaries'][engine] = dict(binary=digest(binary), lib=digest(lib))
(root / 'provenance.json').write_text(json.dumps(records, indent=2) + '\n')

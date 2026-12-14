"""Register, run, or resume the long ten-field YCSB comparison."""
import argparse
import json
import os
from pathlib import Path
import subprocess
import sys

from build_long import HERE, ROOT, YCSB, sha
from run import CAP, N, OPS, THREADS, WARM, require, save, scope

SEEDS = {"B": [(7591, 8623), (7607, 8633), (7621, 8647)],
         "A": [(7691, 8713), (7703, 8731), (7717, 8741)]}
ORDERS = [("r16","u16","r4","u4"), ("u4","r4","u16","r16"), ("r4","u4","r16","u16")]
COUNTS = {"B": 67_108_864, "A": 4_194_304}


def configs(provenance, phase):
    for (load, request), order in zip(SEEDS[phase], ORDERS):
        for arm in order:
            route = arm[0] == 'r'
            engine = 'route' if route else 'upstream'
            yield dict(engine=engine, phase=phase, load_seed=load, request_seed=request,
                       write_buffer_mib=int(arm[1:]), target_file_mib=4,
                       cache_mib=0 if route or phase=='B' else 64, restart=4 if route else 16,
                       records=N, operations=COUNTS[phase], threads=THREADS, warm=WARM, memory=CAP,
                       sha=provenance['engines'][engine]['executable'],
                       spec_sha256=provenance['specs'][phase], runner_sha256=sha(Path(__file__)),
                       scope_sha256=sha(YCSB/'run.py'))


def plan(build, out, phase):
    provenance = json.loads((build/'provenance.json').read_text())
    return [dict(c, build=str(build), out=str(out/f"{phase}-{c['load_seed']}-{c['engine']}-{c['write_buffer_mib']}"))
            for c in configs(provenance, phase)]


def suite(build, out, phase, lock, limit):
    out.mkdir(exist_ok=True, parents=True)
    protocol = out/'protocol.json'
    fixtures = plan(build, out, phase)
    if protocol.exists():
        require(json.loads(protocol.read_text()) == fixtures, 'registered protocol changed')
    else:
        save(protocol, fixtures)
    for cfg in fixtures[:limit]:
        folder = Path(cfg['out'])
        if not (folder/'result.json').is_file():
            print('Waiting', folder.name, flush=True)
            subprocess.run(['flock','-x',lock,'systemd-run','--user','--scope','--quiet',
                            '-p','MemoryMax=2G','-p','MemorySwapMax=0',
                            'taskset','-c','0-15',sys.executable,'-B',__file__,
                            'scope',json.dumps(cfg)], check=True)
        require(json.loads((folder/'config.json').read_text()) == cfg, 'incompatible result')
        row = json.loads((folder/'result.json').read_text())
        counts = [s for s in (folder/'raw.log').read_text().splitlines() if s.startswith('EPOCH ')]
        print('Complete', folder.name, row['qps'], row['inclusive_qps'], row['seconds'],
              row['inclusive_seconds'], counts[1] if counts else '', flush=True)


if __name__ == '__main__':
    if len(sys.argv) > 1 and sys.argv[1] == 'scope':
        c = json.loads(sys.argv[2])
        os.environ['YCSB_BUFFER_MIB'] = str(c['write_buffer_mib'])
        phase = c['phase']
        require(sha(Path(c['build'])/f'workload{phase.lower()}.spec') == c['spec_sha256'], 'spec changed')
        OPS[phase] = c['operations']
        print('Starting', Path(c['out']).name, flush=True)
        scope(c)
    else:
        p = argparse.ArgumentParser(description=__doc__)
        p.add_argument('--build', type=Path, required=True)
        p.add_argument('--out', type=Path, required=True)
        p.add_argument('--phase', choices=SEEDS, default='B')
        p.add_argument('--lock', type=Path, required=True)
        p.add_argument('--limit', type=int, choices=range(13), default=12,
                       help='First N arms to execute, 0 registers all without running')
        args = p.parse_args()
        suite(args.build.resolve(), args.out.resolve(), args.phase, args.lock.resolve(), args.limit)

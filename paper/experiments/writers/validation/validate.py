"""Run or verify a deterministic, non-timed regression of the four memtable policies."""
import argparse
import gzip
import hashlib
import json
import os
from pathlib import Path
import subprocess

HERE = Path(__file__).resolve().parent
EX = HERE.parents[1]
ARMS = ('base', 'serial', 'identity', 'hash')


def require(ok, msg):
    if not ok:
        raise ValueError(msg)


def sha(path):
    with path.open('rb') as f:
        return hashlib.file_digest(f, 'sha256').hexdigest()


def prepare(args):
    root = args.root.resolve()
    mem = args.memory.resolve()
    lib = root/'route-restart-candidate/librocksdb.a'
    tree = root/'route-paper-worktree'
    adapter = mem/'bin/adapter.cc'
    meta = json.loads((mem/'registration.json').read_text())['binaries']
    require(sha(adapter)==meta['adapter'] and sha(lib)==meta['input_library'], 'wrong adapter/library')
    out = args.out.resolve()
    out.mkdir(parents=True,exist_ok=False)
    exe = out/'check'
    flags = json.loads((EX/'ycsb/compiler.json').read_text())['compile']
    abi = [x for x in flags if x.startswith('-D') and x!='-DNDEBUG']
    subprocess.run(['taskset','-c',args.cpus,'g++','-O3','-DNDEBUG','-std=c++17','-pthread','-march=native',
                    '-I',adapter.parent,'-I',EX/'point','-I',HERE.parent,*abi,'-DROUTE','-fno-rtti',
                    '-fno-omit-frame-pointer','-momit-leaf-frame-pointer','-fno-builtin-memcmp',
                    '-I',lib.parent/'src/include','-I',tree,'-I',tree/'include',HERE/'check.cc',
                    lib,'-ldl','-lgflags','-lrt','-o',exe],check=True)
    archive = dict(adapter=sha(adapter), library=sha(lib), program=sha(exe),
                   source=sha(HERE/'check.cc'), header=sha(EX/'point/adapter.h'),
                   flags=sha(EX/'ycsb/compiler.json'), arms=[])
    for policy in ARMS:
        run = subprocess.run(['flock','-x',args.lock.resolve(),'taskset','-c',args.cpus,
                              exe,out/policy],env=os.environ|{'WRITER_POLICY':policy,'ROUTE_TRIAL':'both'},
                             stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
        obs = dict(policy=policy,status=run.returncode,stdout=run.stdout,stderr=run.stderr)
        archive['arms'].append(obs)
        (out/'validation.json').write_text(json.dumps(archive,indent=2)+'\n')
        print(policy,run.stdout.strip(),flush=True)
        require(run.returncode==0,run.stderr)
    return archive


def expected_output():
    # Recompute scan cardinalities using sets, independent of the C++ value oracle.
    all_ids = set(range(512))
    removed = set(range(0,512,3)) | {7}
    latest = all_ids - removed
    frozen_count = len(all_ids) + len(latest)
    rows = 2*(len(latest)+frozen_count)
    puts, deletes = 512+64, len(removed)+1
    for rev in range(4):
        dropped = {i for i in all_ids if (i+rev)%5==0}
        puts += 512-len(dropped)+1
        deletes += len(dropped)
        latest = (all_ids-dropped)|{7}
        rows += 2*(len(latest)+frozen_count)
    rows += len(latest)
    latest |= set(range(0,512,4))
    latest.remove(7)
    rows += 3*len(latest)+1
    return (f'PASS puts={puts+129} deletes={deletes+1} snapshots=2 gets={34*520+128} '
            f'snapshot_gets={20*520+64} scans=34 rows={rows} drains=6 opens=4')


def check(archive):
    require(sha(HERE/'check.cc')==archive['source'] and sha(EX/'point/adapter.h')==archive['header']
            and sha(EX/'ycsb/compiler.json')==archive['flags'], 'sources changed')
    require([r['policy'] for r in archive['arms']]==list(ARMS), 'wrong arms')
    for obs in archive['arms']:
        policy = obs['policy']
        hashed = policy=='hash'
        transform = policy in ('identity','hash')
        factory = 'HashLinkListRepFactory' if hashed else 'SkipListFactory'
        expect = ['E2 index=RouteReadTable mmap=1 bloom_native=10 cache_mib=0 wb_mib=4 wal=1 sync=0',
                  'trial=both block=1024 restart=4 bloom=1 pipe=0',
                  f'policy={policy} concurrent={int(policy=="base")} yield=100',
                  f'representation={factory} whole_transform={int(transform)}']
        require(obs['status']==0 and all(obs['stderr'].splitlines().count(v)==4 for v in expect),
                'engine readbacks: '+policy)
        require(obs['stdout'].strip()==expected_output(),
                'incomplete result: '+policy)
    print('All four policies agree:',archive['arms'][0]['stdout'].strip())


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--root',type=Path,default=Path('build'))
    p.add_argument('--memory',type=Path,default=Path('build/route-write-b/memory'))
    p.add_argument('--out',type=Path,help='Fresh destination. Omit to verify existing logs only.')
    p.add_argument('--lock',type=Path,default=Path('build/route-measure-dec12.lock'))
    p.add_argument('--cpus',default='16-19')
    args=p.parse_args()
    if args.out:
        check(prepare(args))
    else:
        evidence=json.loads((HERE/'validation.json').read_text())
        peer=HERE.parent/'memory.json.gz'
        if peer.is_file():
            measured=json.loads(gzip.decompress(peer.read_bytes()))['protocol']['binaries']
            require(evidence['adapter']==measured['adapter'] and evidence['library']==measured['input_library'],
                    'mismatch with registered performance experiment')
        check(evidence)

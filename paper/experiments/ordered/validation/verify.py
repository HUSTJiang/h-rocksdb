"""Check full-order memtable iteration and DB-visible versions, without timing."""
import argparse
import fcntl
import hashlib
import json
import os
from pathlib import Path
import subprocess

HERE=Path(__file__).resolve().parent
EX=HERE.parents[1]
PROGRAMS={'iteration':HERE/'iterate.cc','versions':EX/'writers/validation/check.cc'}
SOURCES=list(PROGRAMS.values())+[HERE/'verify.py', HERE.parent/'ordered.patch',
                                EX/'writers/validation/validation.json', EX/'point/adapter.h', EX/'ycsb/compiler.json']
VARIANTS=('hash','sorted')


def sha(path):
    with path.open('rb') as f:
        return hashlib.file_digest(f,'sha256').hexdigest()


def inputs():
    return {str(path.relative_to(EX)):sha(path) for path in SOURCES}


def require(ok,why):
    if not ok:
        raise ValueError(why)


def build(args):
    out=args.out.resolve()
    out.mkdir(parents=True,exist_ok=False)
    adapter=args.memory.resolve()/'bin/adapter.cc'
    meta=json.loads((args.memory.resolve()/'registration.json').read_text())['binaries']
    require(sha(adapter)==meta['adapter'],'wrong adapter')
    manifest=json.loads((args.bin.resolve()/'build.json').read_text())
    require(sha(adapter)==manifest['adapter_source'],'different benchmark adapter')
    require(sha(HERE.parent/'ordered.patch')==manifest['patch'],'different iterator patch')
    root=args.root.resolve()
    tree=root/'route-paper-worktree'
    flags=json.loads((EX/'ycsb/compiler.json').read_text())['compile']
    abi=[x for x in flags if x.startswith('-D') and x!='-DNDEBUG']
    common=['taskset','-c',args.cpus,'g++','-O3','-DNDEBUG','-std=c++17','-pthread','-march=native',
            '-I',adapter.parent,'-I',EX/'point','-I',EX/'writers',*abi,'-DROUTE','-fno-rtti',
            '-fno-omit-frame-pointer','-momit-leaf-frame-pointer','-fno-builtin-memcmp',
            '-I',root/'route-restart-candidate/src/include','-I',tree,'-I',tree/'include']
    data=dict(inputs=inputs(),adapter=sha(adapter),arms=[])
    for role,source in PROGRAMS.items():
        subprocess.run([*common,'-c',source,'-o',out/(role+'.o')],check=True)
    for name in VARIANTS:
        lib=args.bin.resolve()/name/'librocksdb.a'
        folder=out/name
        folder.mkdir()
        arm=dict(name=name,library=sha(lib),programs={})
        require(arm['library']==manifest['arms'][name]['library'],'archive differs from build')
        for role in PROGRAMS:
            exe=folder/role
            subprocess.run(['taskset','-c',args.cpus,'g++','-pthread',out/(role+'.o'),
                            lib,'-ldl','-lgflags','-lrt','-o',exe],check=True)
            arm['programs'][role]=dict(executable=sha(exe))
        data['arms'].append(arm)
    require(data['arms'][0]['library']!=data['arms'][1]['library'],'identical libraries')
    return data


def run(args):
    data=build(args)
    out=args.out.resolve()
    with args.lock.open('a') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX)
        for arm in data['arms']:
            folder=out/arm['name']
            for role,record in arm['programs'].items():
                cmd=[folder/role]
                if role=='versions':
                    cmd.append(folder/'db')
                proc=subprocess.run(['taskset','-c',args.cpus,*cmd],
                                    env=os.environ|{'ROUTE_TRIAL':'both','WRITER_POLICY':'hash'},
                                    stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
                record.update(stdout=proc.stdout,stderr=proc.stderr,status=proc.returncode)
                (out/'results.json').write_text(json.dumps(data,indent=2)+'\n')
                print(arm['name'],role,proc.stdout.strip(),flush=True)
                require(proc.returncode==0,proc.stderr)
    return data


def verify(data,registration):
    if registration:
        meta=json.loads(registration.read_text())['binaries']
        require(data['adapter']==meta['adapter_source']
                and sha(HERE.parent/'ordered.patch')==meta['patch'],'benchmark inputs')
        for arm in data['arms']:
            require(arm['library']==meta['arms'][arm['name']]['library'],'benchmark archive')
    previous=json.loads((EX/'writers/validation/validation.json').read_text())
    require(data['inputs']==inputs() and data['adapter']==previous['adapter'],'source identities')
    require([a['name'] for a in data['arms']]==list(VARIANTS),'wrong order')
    require(data['arms'][0]['library']!=data['arms'][1]['library'],'identical archives')
    reference=next(x for x in previous['arms'] if x['policy']=='hash')
    for arm in data['arms']:
        direct=arm['programs']['iteration']
        version=arm['programs']['versions']
        require(direct['status']==version['status']==0,'exit status')
        require(all(reference[k]==version[k] for k in ('stdout','stderr')),'database regression')
        require(direct['stdout']==data['arms'][0]['programs']['iteration']['stdout'],'iterator result differs')
        require(direct['stdout'].startswith('PASS '),'iteration incomplete')
        key,active,frozen=direct['stderr'].split()
        require(key=='PREV' and active.startswith('active=') and frozen.startswith('frozen='),
                'missing reverse traversal comparison counts')
        n_active=int(active.split('=')[1])
        n_frozen=int(frozen.split('=')[1])
        require(n_active>0 and (n_frozen==0 if arm['name']=='sorted' else n_frozen>0),
                'wrong iterator path')
        counts={k:int(v) for k,v in (s.split('=') for s in direct['stdout'].split()[1:])}
        n=2*(0+1+8+177+97+1497)
        require(counts['tables']==12 and counts['entries']==n and counts['iterators']==12*2*3
                and counts['walks']==12*2*2*2 and counts['seeks']==counts['prev_seeks']==(n+12)*3*3*4
                and counts['checks']==798380,
                'unexpected traversal coverage')
    print('Both archives passed',data['arms'][0]['programs']['iteration']['stdout'].rstrip())
    print('Per archive',reference['stdout'].rstrip())


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--root',type=Path,default=Path('build'))
    p.add_argument('--memory',type=Path,default=Path('build/route-write-b/memory'))
    p.add_argument('--bin',type=Path,default=Path('build/route-ordered/bin'))
    p.add_argument('--out',type=Path,help='Compile and run in this unused directory')
    p.add_argument('--lock',type=Path,default=Path('build/route-measure-dec12.lock'))
    p.add_argument('--cpus',default='16-19')
    p.add_argument('--registration',type=Path,help='Also match this ordered B registration.json')
    args=p.parse_args()
    verify(run(args) if args.out else json.loads((HERE/'results.json').read_text()),args.registration)

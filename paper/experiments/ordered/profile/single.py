"""Separate follow-up using an identical probe object in the single-build path."""
import argparse
from datetime import datetime, timezone
import fcntl
import json
import os
from pathlib import Path
import shutil
import subprocess as sp
import sys
from diagnose import CFG,EX,HERE,SEEDS,inputs,require,sha,suite,write


def cells(name):
    for load,read in SEEDS:
        yield dict(tag=f'probe-{load}-{name}',arm=name,engine='route',workload='B',
                   variant='both',position=1,ops=CFG['ops'],load=load,read=read)


def sources():
    return {**inputs(), **{str(p.relative_to(EX)):sha(p) for p in [
        HERE/'single.py',HERE.parent/'single/flush.patch',HERE.parent/'single/build_single.py']}}


def prepare(root,original,out,name):
    base=root/'route-ordered/single_bin'
    meta=json.loads((base/'build.json').read_text())
    plan=json.loads((original/'registration.json').read_text())
    require(meta['parent']==plan['official'] and inputs()==plan['drivers'] and
            meta['patch']==sha(HERE.parent/'single/flush.patch'),'base identity')
    rep=meta['arms'][name]['rep']
    dest=out/'bin'/name
    dest.mkdir(parents=True,exist_ok=False)
    lib=dest/'librocksdb.a'
    require(sha(base/name/lib.name)==meta['arms'][name]['library'],'single library')
    shutil.copyfile(base/name/lib.name,lib)
    obj=original/'bin'/rep/'hash_linklist_rep.cc.o'
    require(sha(obj)==plan['arms'][rep]['obj'],'instrumented object')
    sp.run(['ar','rs',lib,obj],check=True)
    require(sp.check_output(['ar','p',lib,obj.name])==obj.read_bytes(),'archive')
    adapter=root/'route-write-b/memory/bin/adapter.o'
    require(sha(adapter)==meta['parent']['adapter'],'adapter')
    for suffix,role,client in [('get','loader',root/'route-peer-c/bin/common.o'),
                               ('mix','client',root/'route-peer-mixed/bin2/common.o')]:
        require(sha(client)==meta['parent'][role],'client')
        sp.run(['g++','-pthread',client,adapter,lib,'-ldl','-lgflags','-lrt','-o',
                dest/('route_'+suffix)],check=True)
    (dest/'disco.so').symlink_to(base/name/'disco.so')
    arm=dict(obj=sha(obj),library=sha(lib),files={k:sha(dest/k) for k in ('route_get','route_mix','disco.so')})
    write(out/'registration.json',dict(registered=datetime.now(timezone.utc).isoformat(),
          official=meta,arms={name:arm},settings=CFG,cells=list(cells(name)),drivers=sources(),
          specs=plan['specs']))


def run(out,lock,index):
    plan=json.loads((out/'registration.json').read_text())
    name,=plan['arms']
    require(plan['cells']==list(cells(name)) and plan['drivers']==sources() and plan['settings']==CFG,'protocol')
    if index is not None:
        c=plan['cells'][index]
        os.environ.update(WRITER_POLICY='hash',ROUTE_TRIAL='both')
        b=out/'bin'/name
        files=plan['arms'][name]['files']
        plan['build']=dict(files=files,loaded_with=dict(files=files))
        suite.arm(b,b,out,plan,c)
        return
    for j,c in enumerate(plan['cells']):
        folder=out/c['tag']
        with lock.open('a') as f:
            fcntl.flock(f,fcntl.LOCK_EX)
            if folder.exists():
                require((folder/'complete.json').is_file(),'inspect partial cell '+str(folder))
                continue
            print(datetime.now().isoformat(),c['tag'],flush=True)
            sp.run(['systemd-run','--user','--quiet','--scope','-p','MemoryMax=256M','-p','MemorySwapMax=0',
                    'taskset','-c','0-15',sys.executable,'-B',HERE/'single.py','run',
                    '--out',out,'--cell',str(j)],check=True)
    print('single-build diagnostics complete')


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('action',choices=('register','run'))
    p.add_argument('--root',type=Path,default=Path('build'))
    p.add_argument('--original',type=Path,default=Path('build/route-ordered/profile/experiment'))
    p.add_argument('--arm',choices=('hash_once','sorted_once'),default='sorted_once')
    p.add_argument('--out',type=Path,required=True)
    p.add_argument('--lock',type=Path,default=Path('build/route-measure-dec12.lock'))
    p.add_argument('--cell',type=int,help=argparse.SUPPRESS)
    a=p.parse_args()
    if a.action=='register':
        prepare(a.root.resolve(),a.original.resolve(),a.out.resolve(),a.arm)
    else:
        run(a.out.resolve(),a.lock.resolve(),a.cell)

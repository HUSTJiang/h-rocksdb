"""Build instrumented copies and run isolated short-B cells."""
import argparse
from datetime import datetime, timezone
import fcntl
import json
import os
from pathlib import Path
import shutil
import subprocess as sp
import sys

HERE=Path(__file__).resolve().parent
sys.path.insert(0,str(HERE.parent))
from run_ordered import CFG,EX,drivers,require,sha,suite,write

SEEDS=((86411,96413),(86443,96451),(86477,96479),(86501,96503))
ARMS=('hash','sorted')
SRC=Path('memtable/hash_linklist_rep.cc')


def cells():
    for i,(load,read) in enumerate(SEEDS):
        for pos,name in enumerate(ARMS if i%2==0 else ARMS[::-1],1):
            yield dict(tag=f'probe-{load}-{name}',arm=name,engine='route',workload='B',
                       variant='both',position=pos,ops=CFG['ops'],load=load,read=read)


def inputs():
    return {**drivers(),**{str(f.relative_to(EX)):sha(f) for f in (HERE/'probe.h',HERE/'diagnose.py')}}


def instrument(text,name):
    def edit(src,dst,n=1):
        nonlocal text
        require(text.count(src)==n,src)
        text=text.replace(src,dst)
    edit('#include <algorithm>', '#include "probe.h"\n#include <algorithm>')
    enter='MemTableRep::Iterator* HashLinkListRep::GetIterator(Arena* alloc_arena) {'
    edit(enter,enter+'\n  IterProbe probe;')
    if name=='hash':
        edit('    if (if_log_bucket_dist_when_flash_) {',
             '    probe.entries += count;\n    if (if_log_bucket_dist_when_flash_) {')
    else:
        edit('SortedIterator(HashLinkListRep& table)', 'SortedIterator(HashLinkListRep& table, IterProbe& probe)')
        edit('SortedIterator(*this);','SortedIterator(*this, probe);',2)
        edit('      table.VisitEntries([this]', '''      probe.vector = true;
      const uint64_t t0 = IterProbe::now();
      table.VisitEntries([this]''')
        line='      std::sort(entries_.begin(), entries_.end(), less_);'
        edit(line, '''      const uint64_t t1 = IterProbe::now();
''' + line + '''
      const uint64_t t2 = IterProbe::now();
      probe.visit = t1-t0;
      probe.sort = t2-t1;
      probe.entries = entries_.size();
      probe.capacity = entries_.capacity();''')
        edit('VisitEntries([list](Key key) { list->Insert(key); });',
             'VisitEntries([list,&probe](Key key) { ++probe.entries; list->Insert(key); });')
    return text


def prepare(root,out):
    bins=root/'route-ordered/bin'
    orig=json.loads((bins/'build.json').read_text())
    tree=root/'route-paper-worktree'
    inc=root/'route-restart-candidate/src/include'
    adapter=root/'route-write-b/memory/bin/adapter.o'
    clients={'get':root/'route-peer-c/bin/common.o','mix':root/'route-peer-mixed/bin2/common.o'}
    require(sha(adapter)==orig['adapter'] and sha(clients['get'])==orig['loader'] and
            sha(clients['mix'])==orig['client'] and sha(HERE.parent/'ordered.patch')==orig['patch'],
            'official adapter, clients and patch')
    require(sp.check_output(['c++','-dumpfullversion'],text=True).strip()==orig['compiler'],'compiler')
    out.mkdir(parents=True,exist_ok=False)
    arms={}
    for name in ARMS:
        base=bins/name
        meta=orig['arms'][name]
        require(sha(base/SRC)==meta['source'] and sha(base/'librocksdb.a')==meta['library'],
                'official source and archive')
        dest=out/'bin'/name
        (dest/'memtable').mkdir(parents=True)
        (dest/SRC).write_text(instrument((base/SRC).read_text(),name))
        obj=SRC.name+'.o'
        sp.run([*orig['flags'],'-std=c++17','-I',inc,'-I',tree,'-I',tree/'include','-I',HERE,
                '-c',SRC,'-o',obj],cwd=dest,check=True)
        lib=dest/'librocksdb.a'
        shutil.copyfile(base/lib.name,lib)
        sp.run(['ar','rs',lib,obj],cwd=dest,check=True)
        require(sp.check_output(['ar','p',lib,obj],cwd=dest)==(dest/obj).read_bytes(),'archive')
        for suffix,client in clients.items():
            sp.run(['g++','-pthread',client,adapter,lib,'-ldl','-lgflags','-lrt','-o',
                    dest/('route_'+suffix)],check=True)
        (dest/'disco.so').symlink_to(base/'disco.so')
        arms[name]=dict(source=sha(dest/SRC),obj=sha(dest/obj),library=sha(lib),
                        files={k:sha(dest/k) for k in ('route_get','route_mix','disco.so')})
    write(out/'registration.json',dict(registered=datetime.now(timezone.utc).isoformat(),
          official=orig,arms=arms,settings=CFG,cells=list(cells()),drivers=inputs(),
          specs={k:sha(suite.spec(k)) for k in 'CB'}))


def run(out,lock,index):
    plan=json.loads((out/'registration.json').read_text())
    require(plan['cells']==list(cells()) and plan['drivers']==inputs() and plan['settings']==CFG,'protocol')
    if index is not None:
        c=plan['cells'][index]
        os.environ.update(WRITER_POLICY='hash',ROUTE_TRIAL='both')
        b=out/'bin'/c['arm']
        files=plan['arms'][c['arm']]['files']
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
                    'taskset','-c','0-15',sys.executable,'-B',HERE/'diagnose.py','run',
                    '--out',out,'--cell',str(j)],check=True)
    print('diagnostics complete')


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('action',choices=('register','run'))
    p.add_argument('--root',type=Path,default=Path('build'))
    p.add_argument('--out',type=Path,required=True)
    p.add_argument('--lock',type=Path,default=Path('build/route-measure-dec12.lock'))
    p.add_argument('--cell',type=int,help=argparse.SUPPRESS)
    a=p.parse_args()
    if a.action=='register':
        prepare(a.root.resolve(),a.out.resolve())
    else:
        run(a.out.resolve(),a.lock.resolve(),a.cell)

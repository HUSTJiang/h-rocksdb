"""Build D/E/F with the same client object and checks for both iterator policies."""
from pathlib import Path
import argparse
import json
import subprocess as sp
import sys
HERE=Path(__file__).resolve().parent
EXT=HERE.parent
EX=EXT.parent
sys.path.insert(0,str(EX))
from peers.run import require,write,sha
from extended.scans import compile as libraries


def sources():
    return {str(k.relative_to(EX)):sha(k) for k in (
        HERE/"build_scans.py",HERE/"cursor.cc",HERE/"cursor.h",EXT/"scan.h",
        EXT/"client.cc",EXT/"replay.cc",EX/"wal/log_fs.h",EX/"ycsb/compiler.json")}


def client_code():
    s=(EXT/"client.cc").read_text().replace('#include "scan.h"','#include "cursor.h"')
    s=s.replace('  bool write = false;', '  uint64_t opens = 0;\n  bool write = false;')
    s=s.replace('ref_(e2_thread(db)),','ref_(e2_thread(db)), cursor_(std::string(std::getenv("SCAN_VIEW"))=="reuse"),')
    s=s.replace('  void* ref_;','  void* ref_;\n  Cursor cursor_;')
    s=s.replace('~Binding() override { e2_unthread(ref_); }','''~Binding() override {
    cursor_.release();
    s_.opens = cursor_.opens();
    e2_unthread(ref_);
  }''')
    s=s.replace('    require(e2_put(', '    cursor_.release();\n    require(e2_put(')
    s=s.replace('    require(e2_get(', '    cursor_.release();\n    require(e2_get(')
    s=s.replace('ordered_range(ref_', 'cursor_.range(ref_')
    s=s.replace('  if (measured) {', r'''  if (measured) {
    std::printf("view=%s opens=%lu\n", std::getenv("SCAN_VIEW"), sample.opens);''')
    s=s.replace('  require(argc == 8,', '''  const char* view = std::getenv("SCAN_VIEW");
  require(view && (std::string(view)=="reuse" || std::string(view)=="fresh"), "view");
  require(argc == 8,''')
    require(s.count("cursor_.release();")==4 and s.count("cursor_.range")==1 and
            s.count("view=%s")==1 and s.count("const char* view")==1,"client")
    return s


def replay_code():
    s=(EXT/"replay.cc").read_text()
    s=s.replace('  uint64_t reads =','  uint64_t groups=0;\n  bool scanning=false;\n  uint64_t reads =')
    s=s.replace('    auto op = w.NextOperation();','''    auto op = w.NextOperation();
    if (op == ycsbc::SCAN && !scanning) ++groups;
    scanning = op == ycsbc::SCAN;''')
    return s.replace('std::cout << "oracle="','std::cout << "groups=" << groups << " oracle="')


def build(root,b,wal,lib,out):
    out.mkdir(parents=True,exist_ok=True)
    require(not any(out.iterdir()),"expected empty output directory")
    prev=json.loads((wal/"build.json").read_text())
    archive=json.loads((lib/"build.json").read_text())
    original=json.loads((b/"build.json").read_text())
    require(archive["sources"]==libraries.inputs() and archive["parent"]==prev["input"]["libraries"]["route"]
            and prev["adapter"]==sha(wal/"adapter.cc"),"build ancestry")
    inputs={n:sha(b/n) for n in ("disco.so","remix_open.o","core_workload.o")}
    require(original["files"]["disco.so"]==inputs["disco.so"] and
            original["files"]["disco.so"]==prev["binaries"]["disco.so"],"author library")
    flags=["g++","-std=c++17","-O3","-march=native","-pthread","-I",b,"-I",EXT,
           "-I",HERE,"-I",EX/"point","-I",EX/"wal","-I",wal]
    client=out/"client.cc"
    replay=out/"replay.cc"
    client.write_text(client_code())
    replay.write_text(replay_code())
    sp.run([*flags,replay,b/"core_workload.o","-o",out/"replay"],check=True)
    flags.append("-DNDEBUG")
    sp.run([*flags,"-c",client,"-o",out/"client.o"],check=True)
    sp.run(["g++","-r",out/"client.o",b/"core_workload.o","-o",out/"common.o"],check=True)
    sp.run([*flags,"-DAUTHOR","-c",HERE/"cursor.cc","-o",out/"author.o"],check=True)
    abi=[x for x in json.loads((EX/"ycsb/compiler.json").read_text())["compile"]
         if x.startswith("-D") and x!="-DNDEBUG"]
    stock=root/"route-baselines/rocksdb-8.1.1-6a436150"
    bins={}
    for engine in ("route","upstream"):
        tree=(root/"route-paper-worktree") if engine=="route" else stock/"src"
        extra=["-DROUTE","-I",root/"route-restart-candidate/src/include"] if engine=="route" else []
        obj=out/(engine+".o")
        sp.run([*flags,*abi,*extra,"-fno-rtti","-fno-omit-frame-pointer","-momit-leaf-frame-pointer",
                "-fno-builtin-memcmp","-I",tree,"-I",tree/"include","-c",HERE/"cursor.cc","-o",obj],check=True)
    for arm in ("control","group"):
        loc=out/arm
        loc.mkdir()
        route=lib/arm/"librocksdb.a"
        up=stock/"build/librocksdb.a"
        require(sha(route)==archive["arms"][arm]["library"] and sha(up)==prev["input"]["libraries"]["upstream"],"lib")
        for engine,objs in (("route",[out/"route.o",route,"-ldl","-lgflags","-lrt"]),
                            ("upstream",[out/"upstream.o",up,"-ldl","-lgflags","-lrt"]),
                            ("remix",[out/"author.o",b/"remix_open.o",b/"disco.so"]),
                            ("disco",[out/"author.o",b/"disco.so"])):
            exe=loc/(engine+"_def")
            if arm=="control" or engine=="route":
                sp.run(["g++","-pthread",out/"common.o",*objs,"-o",exe],check=True)
            else:
                exe.symlink_to(out/"control"/exe.name)
        bins[arm]={p.name:sha(p) for p in loc.iterdir()}
    write(out/"build.json",dict(parent=prev,archives=archive,sources=sources(),inputs=inputs,
          files={k:sha(out/k) for k in ("client.cc","replay.cc","replay","common.o","author.o","route.o","upstream.o")},
          binaries=bins))


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    for k,d in (("root","build"),("b","build/route-peer-c/bin"),("wal","build/route-triptych/wal-bin"),
                ("lib","build/route-triptych/scan-lib"),("out","build/route-triptych/scan-bin")):
        p.add_argument("--"+k,type=Path,default=Path(d))
    build(**{k:v.resolve() for k,v in vars(p.parse_args()).items()})

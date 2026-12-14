"""Rebuild the same four clients with a selectable buffer and per-worker tail sums."""
import argparse
from contextlib import contextmanager
from hashlib import sha256
import json
from pathlib import Path
import subprocess as sp
import sys

HERE=Path(__file__).resolve().parent
EX=HERE.parents[1]
W=Path("build/route-triptych")
sys.path[:0]=[str(HERE.parent),str(EX),str(EX/"matched")]
import run_scale as scale
from run_scale import base, sha, require, write
from matched import check
from uniform import bounded

LIB=Path("build/route-ordered/single-validation/checked/fixed/hash_once/librocksdb.a")
ENGINES=("route","upstream","remix","disco")
WIDTHS=(4,32)


def digest(s):
    return sha256(s.encode()).hexdigest()


def edits(text,patterns):
    for a,b in patterns:
        require(text.count(a)==1,a)
        text=text.replace(a,b)
    return text


def client():
    s=(EX/"peers/mixed/client.cc").read_text()
    return edits(s,[
        ("Hist latency[2]{};", """Hist latency[2]{};
  uint64_t total_ns[2]{}, tail_ns[2]{}, longest[2]{}, overflow[2]{};"""),
        ("++sample.latency[sample.last][std::min<int64_t>(2000, (ns + 999) / 1000)];",
         """++sample.latency[sample.last][std::min<int64_t>(2000, (ns + 999) / 1000)];
        const auto op = sample.last;
        sample.total_ns[op] += ns;
        if (uint64_t(ns) > sample.longest[op]) sample.longest[op] = ns;
        if (ns > 1999000) {
          sample.tail_ns[op] += ns;
          ++sample.overflow[op];
        }"""),
        ("      Hist total{};",r"""      for (int j=0; j<threads; ++j) {
        const auto& m=samples[j];
        std::printf("durations worker=%d op=%u ns=%lu tail_ns=%lu max_ns=%lu slow=%lu\n",
                    j,type,m.total_ns[type],m.tail_ns[type],m.longest[type],m.overflow[type]);
      }
      Hist total{};"""),
        ('      std::printf("\\n");\n    }','      std::printf("\\n");\n    }\n    std::fflush(stdout);')])


WIDTH = r"""
static size_t buffer_mib(void) {
  const char *s = getenv("CAPACITY_MIB");
  if (!s) abort();
  if (strcmp(s, "4")==0) return 4;
  if (strcmp(s, "32")==0) return 32;
  abort();
}
"""


def host(s):
    return edits(s,[
        ("void* e2_open(",WIDTH+"\nvoid* e2_open("),
        ("o.write_buffer_size=o.target_file_size_base=4U<<20;",
         "o.write_buffer_size=buffer_mib()<<20;\n  o.target_file_size_base=4U<<20;"),
        ("NewHashLinkListRepFactory(32768,", "NewHashLinkListRepFactory(8192*buffer_mib(),"),
        ("actual.write_buffer_size!=(4U<<20)", "actual.write_buffer_size!=(buffer_mib()<<20)"),
        ("wb_mib=4 wal=1 sync=0", "wb_mib=%zu wal=1 sync=0"),
        ("table_factory->Name());","table_factory->Name(),buffer_mib());")])


def peer(engine):
    s=(EX/"point/remix_open.c").read_text()
    if engine=="disco":
        headers=s[:s.index("void *e2_open")]
        full=(EX/"point/disco_adapter.c").read_text()
        s=headers+full[full.index("void *e2_open"):full.index("void e2_close")]
    else:
        s=edits(s,[("dbits=%d cache_mib=%s","dbits=%d cache_mib=%s mt_mib=%zu wal_mib=%zu"),
                   ("msstz_cfg_default.dbits, cache);",
                    "msstz_cfg_default.dbits, cache,\n          xdb_cfg_default.mt_size_mb, xdb_cfg_default.wal_size_mb);")])
    return edits(s,[("void *e2_open",WIDTH+"\nvoid *e2_open"),
                    (".mt_size_mb = 4;",".mt_size_mb = buffer_mib();"),
                    (".wal_size_mb = 8;",".wal_size_mb = 2*buffer_mib();")])


@contextmanager
def banners(width):
    # The peer runner and offline checker read the same dictionary. The
    # log of every open must show the actual data and WAL limits.
    require(width in WIDTHS,"width")
    table=base.peers.EXPECTED
    old=table.copy()
    try:
        table["remix"]+=f" mt_mib={width} wal_mib={2*width}"
        table["disco"]=table["disco"].replace("mt_mib=4 wal_mib=8",
                         f"mt_mib={width} wal_mib={2*width}")
        yield
    finally:
        table.update(old)


def sources():
    return scale.sources() | {str(p.relative_to(EX)):sha(p) for p in
        (EX/"point/remix_open.c",EX/"point/disco_adapter.c",EX/"peers/mixed/client.cc",
         EX/"uniform/bounded.py",EX/"matched/check.py",HERE/"build_capacity.py")}


def build(root,previous,out,route):
    common=json.loads((previous/"build.json").read_bytes())
    core=root/"route-peer-c/bin"
    require(common["source"]==sha(previous/"adapter.cc") and
            common["binaries"]["disco.so"]==sha(core/"disco.so") and
            [sha(core/"common.o")]==common["clients"]["route_get"],"parent")
    author=(core/"author").resolve()
    require(sp.check_output(["git","-C",author,"rev-parse","HEAD"],text=True).strip()==common["author"],
            "peer version")
    sp.run(["git","-C",author,"diff","--exit-code","HEAD","--"],check=True)
    out.mkdir(parents=True)
    body={"mix.cc":client(),"adapter.cc":host((previous/"adapter.cc").read_text()),
          "remix.c":peer("remix"),"disco.c":peer("disco")}
    for name,text in body.items():
        (out/name).write_text(text)
    cxx=["g++","-std=c++17","-O3","-DNDEBUG","-march=native","-pthread",
         "-I",core,"-I",EX/"point"]
    sp.run([*cxx,"-c",out/"mix.cc","-o",out/"mix.o"],check=True)
    flags=json.loads((EX/"ycsb/compiler.json").read_text())["compile"]
    abi=[f for f in flags if f.startswith("-D") and f!="-DNDEBUG"]
    stock=root/"route-baselines/rocksdb-8.1.1-6a436150"
    plan=dict(parent=common,sources=sources(),generated={k:sha(out/k) for k in body},adapters={},
              loader=sha(core/"common.o"),core=sha(core/"core_workload.o"),client=sha(out/"mix.o"),
              compiler=sp.check_output(["g++","-dumpfullversion"],text=True).strip(),binaries={})
    (out/"disco.so").symlink_to(core/"disco.so")
    plan["binaries"]["disco.so"]=sha(out/"disco.so")
    for e in ENGINES:
        adapter=out/(e+".o")
        if e in ("route","upstream"):
            tree,lib,more=(root/"route-paper-worktree",route,["-DROUTE","-I",
                           root/"route-restart-candidate/src/include"]) if e=="route" else (
                           stock/"src",stock/"build/librocksdb.a",[])
            require(sha(lib)==common["libraries"][e],"archive")
            sp.run([*cxx,*abi,*more,"-fno-rtti","-fno-omit-frame-pointer","-momit-leaf-frame-pointer",
                    "-fno-builtin-memcmp","-I",tree,"-I",tree/"include",
                    "-c",out/"adapter.cc","-o",adapter],check=True)
            files=[adapter,lib,"-ldl","-lgflags","-lrt"]
        else:
            sp.run(["gcc","-std=gnu11","-O3","-DNDEBUG","-march=native","-fPIC",
                    "-I",author,"-I",EX/"point","-c",out/(e+".c"),"-o",adapter],check=True)
            files=[adapter,core/"disco.so"]
        plan["adapters"][e]=sha(adapter)
        for suffix,objects in (("get",[core/"common.o"]),("mix",[out/"mix.o",core/"core_workload.o"])):
            name=e+"_"+suffix
            sp.run(["g++","-pthread",*objects,*files,"-o",out/name],check=True)
            plan["binaries"][name]=sha(out/name)
        print(e,"linked",flush=True)
    write(out/"build.json",plan)


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--root",type=Path,default=Path("build"))
    p.add_argument("--lib",type=Path,default=LIB)
    p.add_argument("--previous",type=Path,default=W/"matched-bin")
    p.add_argument("--out",type=Path,default=W/"capacity-bin")
    a=p.parse_args()
    build(a.root.resolve(),a.previous.resolve(),a.out.resolve(),a.lib.resolve())

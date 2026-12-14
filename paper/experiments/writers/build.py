"""Build two clients, with and without probes, over the same storage libraries."""
import argparse
from pathlib import Path
import json
import re
import subprocess as sp
import sys
HERE = Path(__file__).resolve().parent
EX = HERE.parent
sys.path.insert(0,str(EX))
from peers.run import require, sha, write


def replace(s, old, new):
    require(s.count(old)==1, old)
    return s.replace(old,new)


def client():
    s=(EX/"peers/mixed/client.cc").read_text()
    s='#include "probes.h"\n'+s
    s=replace(s,"    check(e2_get", "    auto get_start=mark_ns();\n    check(e2_get")
    s=replace(s,"    const auto after", "    local_trace.call[0]+=mark_ns()-get_start;\n    const auto after")
    s=replace(s,"        e2_unthread(worker_);","        auto retry=mark_ns();\n        e2_unthread(worker_);")
    s=replace(s,'        check(worker_ != nullptr, "renewed worker handle");',
              '''        check(worker_ != nullptr, "renewed worker handle");
        local_trace.retry+=mark_ns()-retry;
        ++local_trace.collision;''')
    s=replace(s,'      check(!(prior', '''#ifdef ROUTE_PROBE
      enable_put_timing();
#endif
      auto put_start=mark_ns();
      check(!(prior''')
    s=replace(s,"      oracle_.state[id] =","""      local_trace.call[1]+=mark_ns()-put_start;
#ifdef ROUTE_PROBE
      disable_put_timing();
#endif
      oracle_.state[id] =""")
    s=replace(s,"  std::array<Sample, threads> samples;","  std::array<Sample, threads> samples;\n  std::array<Trace, threads> traces;")
    s=replace(s,"      ++ready;","      if (measured) monitor_start();\n      ++ready;")
    s=replace(s,"        ++sample.latency","""        const unsigned k=sample.last;
        local_trace.txn[k]+=ns;
        if(ns>1999000) local_trace.tail[k]+=ns;
        local_trace.max_ns[k]=std::max(local_trace.max_ns[k],uint64_t(ns));
        ++sample.latency""")
    s=replace(s,"      samples[j] = binding.sample;","""      if (measured) monitor_end();
      traces[j]=local_trace;
      samples[j] = binding.sample;""")
    return replace(s,"    for (unsigned type", "    for(int j=0;j<threads;++j) traces[j].print(j);\n    for (unsigned type")


def configure(s):
    s=replace(s,"  o.max_background_jobs=8;",'''  const char* policy = std::getenv("WRITER_POLICY");
  if (!policy || std::strcmp(name,"both")) std::abort();
  const bool serial = !std::strcmp(policy,"serial") || !std::strcmp(policy,"serial0");
  const bool no_yield = !std::strcmp(policy,"yield0") || !std::strcmp(policy,"serial0");
  if (!serial && !no_yield && std::strcmp(policy,"base")) std::abort();
  o.allow_concurrent_memtable_write = !serial;
  o.write_thread_max_yield_usec = no_yield ? 0 : 100;
  o.max_background_jobs=8;''')
    return replace(s,'  return store.release();',r'''  if (actual.allow_concurrent_memtable_write != !serial ||
      actual.write_thread_max_yield_usec != (no_yield ? 0 : 100) ||
      !actual.enable_write_thread_adaptive_yield || actual.manual_wal_flush ||
      actual.two_write_queues || actual.unordered_write || actual.enable_pipelined_write ||
      actual.write_buffer_size != (4u<<20) || !bloom || !small) std::abort();
  std::fprintf(stderr,"policy=%s concurrent=%d yield=%d\n",
               policy, int(!serial), no_yield ? 0 : 100);
  return store.release();''')


def build(root, peers, mixed, cross, out):
    reg=json.loads((cross/"registration.json").read_text())
    spec=reg["build"]["mixed"]
    original=spec["loaded_with"]
    lib=root/"route-restart-candidate/librocksdb.a"
    src=cross/"bin/candidate.cc"
    require(sha(src)==reg["build"]["adapter"] and sha(lib)==original["libraries"]["route"],"engine")
    require(sha(mixed/"common.o")==spec["files"]["common.o"] and
            sha(peers/"common.o")==original["files"]["common.o"],"clients")
    require(sha(peers/"core_workload.o")==spec["adapter_inputs"]["core_workload.o"], "generator")
    require(sha(EX/"peers/mixed/client.cc")==spec["sources"]["client.cc"],"mixed client")
    out.mkdir(parents=True)
    adapter=out/"adapter.cc"
    adapter.write_text(configure(src.read_text()))
    study=out/"client.cc"
    study.write_text(client())
    tree=root/"route-paper-worktree"
    abi=[x for x in json.loads((EX/"ycsb/compiler.json").read_text())["compile"] if x.startswith("-D") and x!="-DNDEBUG"]
    flags=["g++","-O3","-DNDEBUG","-std=c++17","-pthread","-march=native","-I",peers,
           "-I",EX/"point","-I",HERE]
    engine=[*flags,*abi,"-DROUTE","-fno-rtti","-fno-omit-frame-pointer",
            "-momit-leaf-frame-pointer","-fno-builtin-memcmp","-I",lib.parent/"src/include",
            "-I",tree,"-I",tree/"include"]
    def compile_one(flags, source, name):
        sp.run([*flags,"-c",source,"-o",out/name],check=True)
    compile_one(engine,adapter,"adapter.o")
    compile_one(engine+["-DROUTE_PROBE"],HERE/"probes.cc","probes.o")
    compile_one(flags+["-DROUTE_PROBE"],study,"diag.o")
    compile_one(flags,study,"timer.o")
    wraps=["-Wl,--wrap="+x for x in re.findall('^#define [A-Z]+ "(_ZN.+)"$',(HERE/"probes.cc").read_text(),re.M)]
    require(len(wraps)==3,"wrappers")
    def link(binary, objs):
        sp.run(["g++","-pthread",*objs,"-o",binary],check=True)
    rocks=[out/"adapter.o",lib,"-ldl","-lgflags","-lrt"]
    for stage in ("plain","trace"):
        b=out/stage
        b.mkdir()
        link(b/"route_get",[peers/"common.o",*rocks])
        link(b/"route_mix",([out/"diag.o",peers/"core_workload.o",out/"probes.o",*wraps]
                           if stage=="trace" else [mixed/"common.o"])+rocks)
        for name in ("disco.so","remix_get","disco_get"):
            require(sha(peers/name)==original["files"][name],"author")
            (b/name).symlink_to(peers/name)
        for mode in ("disco","remix"):
            f=mode+"_mix"
            if stage=="plain":
                require(sha(mixed/f)==spec["files"][f],"mixed")
                (b/f).symlink_to(mixed/f)
            else:
                dep=[peers/"remix_open.o"] if mode=="remix" else []
                link(b/f,[out/"timer.o",peers/"core_workload.o",*dep,peers/"disco.so"])
        files={p.name:sha(p) for p in b.iterdir()}
        write(b/"meta.json",dict(files=files,stage=stage,reference=reg["build"]["adapter"],
              input_library=sha(lib),generator=sha(peers/"core_workload.o"),client=sha(mixed/"common.o"),
              adapter=sha(adapter),diagnostic_client=sha(study),compiler=sp.check_output(["g++","-dumpfullversion"],text=True).strip(),
              sources={p.name:sha(p) for p in (HERE/"probes.h",HERE/"probes.cc",HERE/"build.py",EX/"peers/mixed/client.cc")}))


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    for name,path in [("root","build"),("peers","build/route-peer-c/bin"),("mixed","build/route-peer-mixed/bin2"),
                      ("cross","build/route-followup/cross"),("out","build/route-write-b/bin")]:
        p.add_argument("--"+name,type=Path,default=Path(path))
    build(**{k:v.resolve() for k,v in vars(p.parse_args()).items()})

"""Relink the existing common clients for a symmetric RocksDB/RouteLSM test."""
import argparse
import gzip
import json
from pathlib import Path
import subprocess as sp
import sys

HERE = Path(__file__).resolve().parent
EX = HERE.parent
sys.path.insert(0,str(EX))
from peers.run import sha, require, write


def adapter(src):
    code = '#include "rocksdb/memtablerep.h"\n#include "rocksdb/slice_transform.h"\n' + src
    code = code.replace('  rk::Options o;', '''  const char* policy=std::getenv("MATCHED_POLICY");
  if (!policy) std::abort();
  const bool buffered=!std::strcmp(policy,"buffered");
  const bool tuned=buffered || !std::strcmp(policy,"small");
  if (!tuned && std::strcmp(policy,"original")) std::abort();
  rk::Options o;
  o.allow_concurrent_memtable_write=!tuned;
  o.manual_wal_flush=buffered;''')
    code = code.replace("block_size=4096;", "block_size=tuned ? 1024 : 4096;")
    code = code.replace('  rk::ColumnFamilyOptions empty(o);','''  rk::ColumnFamilyOptions empty(o);
  if (tuned) {
    o.prefix_extractor.reset(rk::NewNoopTransform());
    o.memtable_whole_key_filtering=true;
    o.memtable_prefix_bloom_size_ratio=.02;
    o.memtable_factory.reset(rk::NewHashLinkListRepFactory(32768,0,4096,false,32));
  }''')
    code = code.replace("  return store.release();",r'''  const auto actual=store->db->GetOptions(store->index());
  if (actual.manual_wal_flush!=buffered || actual.allow_concurrent_memtable_write==tuned ||
      actual.write_buffer_size!=(4U<<20) || !actual.allow_mmap_reads ||
      actual.memtable_prefix_bloom_size_ratio!=(tuned ? .02 : 0.) ||
      std::strcmp(actual.memtable_factory->Name(),tuned ? "HashLinkListRepFactory" : "SkipListFactory") ||
      (tuned && (!actual.memtable_whole_key_filtering || !actual.prefix_extractor ||
                 std::strcmp(actual.prefix_extractor->Name(),"rocksdb.Noop"))) ||
      actual.enable_pipelined_write || actual.unordered_write) std::abort();
  std::fprintf(stderr,"setting=%s block=%zu interval=%d manual=%d hash=%d\n",
               policy,b.block_size,b.block_restart_interval,int(buffered),int(tuned));
  return store.release();''')
    code = code.replace("  rk::FlushOptions f;", '''  if (!checked(s->db->FlushWAL(false))) return -1;
  rk::FlushOptions f;''')
    require(code.count("block_size=tuned") == 2 and code.count("FlushWAL(false)") == 1
            and code.count("MATCHED_POLICY") == 1 and "setting=%s" in code, "adapter")
    return code


def build(root, dest, peers, mixed, bench, route_lib):
    dest.mkdir(parents=True)
    original = json.loads((peers/"build.json").read_text())
    native = json.loads((bench/"build.json").read_text())
    m = json.loads((mixed/"mixed.json").read_text())
    require(m["loaded_with"] == original and native["libraries"] == original["libraries"],
            "different base builds")
    require(sha(peers/"rocks_adapter.cc") == original["files"]["rocks_adapter.cc"], "binding")
    require(sha(peers/"common.o") == original["files"]["common.o"], "common client")
    meta = dict(script=sha(HERE/"build.py"), input_adapter=sha(peers/"rocks_adapter.cc"),
                compiler=sp.check_output(["g++","-dumpfullversion"],text=True).strip(),
                libraries={}, adapters={}, clients={}, binaries={}, author=native["author"])
    source = dest/"adapter.cc"
    source.write_text(adapter((peers/"rocks_adapter.cc").read_text()))
    meta["source"] = sha(source)
    flags = json.loads((EX/"ycsb/compiler.json").read_text())["compile"]
    abi = [a for a in flags if a.startswith("-D") and a != "-DNDEBUG"]
    stock = root/"route-baselines/rocksdb-8.1.1-6a436150"
    require(sha(stock/"build/librocksdb.a") == original["libraries"]["upstream"], "RocksDB")
    for engine in ("route","upstream"):
        if engine == "route":
            tree, lib = root/"route-paper-worktree", route_lib
            note = ["-DROUTE","-I",root/"route-restart-candidate/src/include"]
        else:
            tree, lib, note = stock/"src", stock/"build/librocksdb.a", []
        meta["libraries"][engine] = sha(lib)
        obj = dest/(engine+".o")
        sp.run(["g++","-std=c++17","-O3","-march=native","-DNDEBUG","-pthread",
                "-I",peers,"-I",EX/"point",*abi,*note,"-fno-rtti","-fno-omit-frame-pointer",
                "-momit-leaf-frame-pointer","-fno-builtin-memcmp","-I",tree,"-I",tree/"include",
                "-c",source,"-o",obj], check=True)
        meta["adapters"][engine] = sha(obj)
        objects = {"get":[peers/"common.o"],"mix":[mixed/"common.o"],"load":[bench/"loader.o"],
                   "read":[bench/engine/(s+".o") for s in ("db_bench","simulated_hybrid_file_system",
                                                          "db_bench_tool")]}
        for suffix, inputs in objects.items():
            name = engine+"_"+suffix
            meta["clients"][name] = [sha(p) for p in inputs]
            sp.run(["g++","-pthread",*inputs,obj,lib,"-ldl","-lgflags","-lrt","-o",dest/name],check=True)
            meta["binaries"][name] = sha(dest/name)
    for src, hashes, files in (
            (peers, original["files"], ["disco_get","remix_get","disco.so"]),
            (mixed, m["files"], ["disco_mix","remix_mix"]),
            (bench, native["binaries"], ["disco_load","disco_read","remix_load","remix_read","oracle"])):
        for name in files:
            require(sha(src/name) == hashes[name], name)
            (dest/name).symlink_to(src/name)
            meta["binaries"][name] = hashes[name]
    write(dest/"build.json",meta)


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--root",type=Path,default=Path("build"))
    p.add_argument("--peers",type=Path,default=Path("build/route-peer-c/bin"))
    p.add_argument("--mixed",type=Path,default=Path("build/route-peer-mixed/bin2"))
    p.add_argument("--bench",type=Path,default=Path("build/route-evaluation/bench1"))
    p.add_argument("--route-lib",type=Path,default=Path("build/route-ordered/single-validation/checked/fixed/hash_once/librocksdb.a"))
    p.add_argument("--dest",type=Path,default=Path("build/route-triptych/matched-bin"))
    build(**{k:v.resolve() for k,v in vars(p.parse_args()).items()})

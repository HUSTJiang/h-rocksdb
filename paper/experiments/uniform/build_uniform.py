"""Uniform sensitivity experiment. Keep engine objects and the YCSB bindings fixed."""
import argparse
import json
import shutil
import subprocess as sp
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
EX = HERE.parent
sys.path[:0] = [str(EX/"matched"), str(EX)]
from peers.run import require, sha, write


def client(k):
    src = (EX/("peers/mixed" if k == "mix" else "peers")/"client.cc").read_text()
    require(src.count('== "zipfian"') == 1, "unexpected workload guard")
    return src.replace('== "zipfian"', '== "uniform"')


def seed_keys(src):
    # UniformGenerator otherwise starts *every worker* at the same default seed.
    # Use the patched thread-local stream for the key chooser only.
    old = "new UniformGenerator(0, record_count_ - 1)"
    require(src.count(old) == 1 and src.count("using ycsbc::CoreWorkload;") == 1, "YCSB core")
    return src.replace(old,"new SeededKeyGenerator(record_count_)").replace(
        "using ycsbc::CoreWorkload;", """using ycsbc::CoreWorkload;
namespace {
class SeededKeyGenerator : public ycsbc::Generator<uint64_t> {
  std::uniform_int_distribution<uint64_t> pick_;
  uint64_t last_;
 public:
  explicit SeededKeyGenerator(uint64_t n) : pick_(0, n-1) { Next(); }
  uint64_t Next() override { return last_ = pick_(utils::request_rng); }
  uint64_t Last() override { return last_; }
};
} // namespace""")


def sources():
    return {str(f.relative_to(EX)):sha(f) for f in [HERE/"build_uniform.py",
            EX/"ycsb/compact/core.patch",EX/"ycsb/compact/trial-provenance.json",
            EX/"point/adapter.h",EX/"peers/build.py",EX/"peers/mixed/build.py",
            *(EX/"ycsb/compact"/("workload"+k+".spec") for k in "cba")]}


def build(dest, root, peers, base, route_lib):
    desc = json.loads((base/"build.json").read_text())
    libs = dict(route=route_lib,upstream=root/"route-baselines/rocksdb-8.1.1-6a436150/build/librocksdb.a")
    require({e:sha(l) for e,l in libs.items()} == desc["libraries"],"engine versions")
    require(sha(base/"adapter.cc")==desc["source"],"adapter")
    for engine,h in desc["adapters"].items():
        require(sha(base/(engine+".o"))==h,"adapter object")
    require(sha(peers/"disco.so")==desc["binaries"]["disco.so"],"peer")
    dest.mkdir(parents=True)
    meta = dict(parent=desc,sources=sources(),generated={},objects={},binaries={},
                remix_open=sha(peers/"remix_open.o"))
    frozen = json.loads((EX/"ycsb/compact/trial-provenance.json").read_text())
    core = dest/"core"
    core.mkdir()
    for f in (peers/"core").iterdir():
        require(sha(f)==frozen["build/route-tune-ycsb/core/"+f.name],f.name)
        shutil.copyfile(f,core/f.name)
    src = core/"core_workload.cc"
    src.write_text(seed_keys(src.read_text()))
    flags = ["g++","-std=c++17","-O3","-DNDEBUG","-march=native","-pthread",
             "-I",dest,"-I",EX/"point"]
    (dest/"disco.so").symlink_to(peers/"disco.so")
    meta["binaries"]["disco.so"] = sha(dest/"disco.so")
    for kind in ("core","get","mix"):
        if kind != "core":
            src=dest/(kind+".cc")
            src.write_text(client(kind))
        meta["generated"][kind]=sha(src)
        obj=dest/(kind+".o")
        sp.run([*flags,"-c",src,"-o",obj],check=True)
        meta["objects"][kind]=sha(obj)
        if kind=="core":
            continue
        for engine in ("upstream","route","disco","remix"):
            if engine in libs:
                objects=[base/(engine+".o"),libs[engine],"-ldl","-lgflags","-lrt"]
            else:
                objects=[peers/"disco.so"]
                if engine=="remix":
                    objects.insert(0,peers/"remix_open.o")
            name=engine+"_"+kind
            sp.run(["g++","-pthread",obj,dest/"core.o",*objects,"-o",dest/name],check=True)
            meta["binaries"][name]=sha(dest/name)
    write(dest/"build.json",meta)


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--root",type=Path,default=Path("build"))
    p.add_argument("--peers",type=Path,default=Path("build/route-peer-c/bin"))
    p.add_argument("--base",type=Path,default=Path("build/route-triptych/matched-bin"))
    p.add_argument("--route-lib",type=Path,default=Path("build/route-ordered/single-validation/checked/fixed/hash_once/librocksdb.a"))
    p.add_argument("--dest",type=Path,default=Path("build/route-triptych/uniform-bin"))
    build(**{k:v.resolve() for k,v in vars(p.parse_args()).items()})

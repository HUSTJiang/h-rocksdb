"""Link one set of compact clients to two fixed policies, with ordinary WAL writes."""
import argparse
import json
from pathlib import Path
import subprocess
import sys

HERE = Path(__file__).resolve().parent
EX = HERE.parent
sys.path.insert(0, str(EX))
from heads.build_heads import inputs as head_inputs
from heads.confirm.build_candidate import sources as ordered_inputs
from service.build_service import adapt as service, sources as service_inputs
from peers.run import require, sha, write


def sources():
    return service_inputs() | ordered_inputs() | {"combined/build_combo.py": sha(Path(__file__))}


def adapt(src):
    s = '#include "versioned_hash_memtable.cc"\n' + service(src)
    s = s.replace('const bool heads = !std::strcmp(style,"group");',
                  'const bool heads = !std::strcmp(style,"split");')
    s = s.replace('o.memtable_factory.reset(new rk::version_heads::Factory(buckets));',
                  'o.memtable_factory = rk::NewVersionedHashMemTableFactory(buckets);')
    s = s.replace('heads ? "VersionHeadsFactory"', 'heads ? "VersionedHashMemTable"')
    s = s.replace("  store->combine=*gate=='1';", """  store->combine=*gate=='1';
  if (*flag != '0' || store->combine != heads || mib != (heads ? 8 : 4))
    std::abort();""")
    require(all(s.count(k) == 1 for k in
                ("store->combine != heads", "NewVersionedHashMemTableFactory", "ServiceQueue<",
                 "queue.Put(", "NewHashLinkListRepFactory", "VersionedHashMemTable\"",
                 'style,"split"', "o.manual_wal_flush=buffered;", "if (!tuned || buffered)")),
            "both fixed policies must be present")
    return s


def build(root, work, out):
    out.mkdir(parents=True)
    old = work / "heads-bin"
    matched = work / "matched-bin"
    parent = json.loads((old / "build.json").read_text())
    base = json.loads((matched / "build.json").read_text())
    require(parent["sources"] == head_inputs() and sha(old / "adapter.cc") == parent["adapter"]
            and parent["base"]["input"] == base, "shared lineage")
    src = out / "adapter.cc"
    src.write_text(adapt((old / "adapter.cc").read_text()))
    meta = dict(parent=parent, sources=sources(), adapter=sha(src), objects={}, binaries={},
                clients={}, compiler=subprocess.check_output(["g++", "-dumpfullversion"],
                                                             text=True).strip())
    flags = json.loads((EX / "ycsb/compiler.json").read_text())["compile"]
    bench = root / "route-evaluation/bench1"
    stock = root / "route-baselines/rocksdb-8.1.1-6a436150"
    peers = root / "route-peer-c/bin"
    mixed = root / "route-peer-mixed/bin2"
    for engine in ("route", "upstream"):
        if engine == "route":
            tree, archive = root / "route-paper-worktree", work / "recovery-bin/librocksdb.a"
            extra = ["-DROUTE", "-I", root / "route-restart-candidate/src/include"]
        else:
            tree, archive, extra = stock / "src", stock / "build/librocksdb.a", []
        require(sha(archive) == parent["libraries"][engine], "library")
        obj = out / (engine + ".o")
        subprocess.run([*flags, "-std=c++17", "-I", peers, "-I", EX / "point",
                        "-I", EX / "heads/confirm", "-I", EX / "heads", "-I", EX / "service",
                        "-I", EX / "wal", *extra, "-I", tree, "-I", tree / "include",
                        "-c", src, "-o", obj], check=True)
        meta["objects"][engine] = sha(obj)
        clients = dict(get=[peers / "common.o"], mix=[mixed / "common.o"], load=[bench / "loader.o"],
                       read=[bench / engine / (f + ".o") for f in
                             ("db_bench", "simulated_hybrid_file_system", "db_bench_tool")],
                       exit=[EX / "admission/concurrent.cc"])
        for suffix, files in clients.items():
            name = engine + "_" + suffix
            if suffix != "exit":
                hashes = [sha(f) for f in files]
                require(hashes == base["clients"][name], "unchanged clients")
                meta["clients"][name] = hashes
            subprocess.run(["g++", "-std=c++17", "-O2", "-pthread", "-I", EX / "point",
                            *files, obj, archive, "-ldl", "-lgflags", "-lrt", "-o", out / name],
                           check=True)
            meta["binaries"][name] = sha(out / name)
        print(engine, "both profiles linked", flush=True)
    for name, digest in base["binaries"].items():
        if name in meta["binaries"]:
            continue
        require(sha(matched / name) == digest, name)
        (out / name).symlink_to((matched / name).resolve())
        meta["binaries"][name] = digest
    write(out / "build.json", meta)


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--root", type=Path, default=Path("build"))
    p.add_argument("--work", type=Path, default=Path("build/route-triptych"))
    p.add_argument("--out", type=Path, default=Path("build/route-triptych/combined-bin"))
    build(**{k:v.resolve() for k,v in vars(p.parse_args()).items()})

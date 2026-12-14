"""Relink the existing clients with a parameterized RouteLSM adapter."""
from pathlib import Path
import argparse
import json
import subprocess
import sys

HERE = Path(__file__).resolve().parent
POINT = HERE.parent / "point"
sys.path.insert(0, str(HERE.parent))
from peers.run import sha, write


def build(root, peers, mixed, bench, out):
    out.mkdir(parents=True)
    spec = json.loads((mixed / "mixed.json").read_text())
    native = json.loads((bench / "build.json").read_text())
    lib = root / "route-restart-candidate/librocksdb.a"
    assert native["libraries"] == spec["loaded_with"]["libraries"]
    assert sha(lib) == native["libraries"]["route"]
    assert sha(peers/"rocks_adapter.cc") == spec["loaded_with"]["files"]["rocks_adapter.cc"]
    raw = (peers/"rocks_adapter.cc").read_text()
    adapter = out / "candidate.cc"
    # Settings only. No new code in the timed Get/Put functions.
    raw = raw.replace('  o.max_background_jobs=8;', r'''
  const char* name = std::getenv("ROUTE_TRIAL");
  if (!name) std::abort();
  const bool bloom = !std::strcmp(name, "bloom");
  const bool pipeline = !std::strcmp(name, "pipeline");
  const bool dense = !std::strcmp(name, "restart1");
  const bool small = dense || !std::strcmp(name, "block1k");
  if (!small && !bloom && !pipeline && std::strcmp(name, "control")) std::abort();
  o.memtable_whole_key_filtering = bloom;
  o.memtable_prefix_bloom_size_ratio = bloom ? 0.02 : 0;
  o.enable_pipelined_write = pipeline;
  o.max_background_jobs=8;''')
    raw = raw.replace("table.block_size=4096;", "table.block_size=small ? 1024 : 4096;")
    raw = raw.replace("NewRouteReadTableFactory(table,4)", "NewRouteReadTableFactory(table,dense ? 1 : 4)")
    raw = raw.replace('  return store.release();', r'''
  auto actual = store->db->GetOptions(store->index());
  if (actual.memtable_whole_key_filtering != bloom ||
      actual.memtable_prefix_bloom_size_ratio != o.memtable_prefix_bloom_size_ratio ||
      actual.enable_pipelined_write != pipeline) std::abort();
  std::fprintf(stderr, "trial=%s block=%zu restart=%d bloom=%d pipe=%d\n",
               name, table.block_size, dense ? 1 : 4, int(bloom), int(pipeline));
  return store.release();''')
    assert "small ? 1024" in raw and "table,dense" in raw
    adapter.write_text(raw)
    obj = out / "route.o"
    compiler = json.loads((HERE.parent/"ycsb/compiler.json").read_text())["compile"]
    abi = [s for s in compiler if s.startswith("-D") and s != "-DNDEBUG"]
    tree = root/"route-paper-worktree"
    subprocess.run(["g++", "-std=c++17", "-O3", "-DNDEBUG", "-march=native", "-pthread",
                    "-I", peers, "-I", POINT, *abi, "-DROUTE", "-I", lib.parent/"src/include",
                    "-fno-rtti", "-fno-omit-frame-pointer", "-momit-leaf-frame-pointer",
                    "-fno-builtin-memcmp", "-I", tree, "-I", tree/"include", "-c", adapter,
                    "-o", obj], check=True)
    targets = {"get":[peers/"common.o"], "mix":[mixed/"common.o"], "load":[bench/"loader.o"],
               "read":[bench/"route"/(s+".o") for s in ("db_bench", "simulated_hybrid_file_system", "db_bench_tool")]}
    for suffix, objects in targets.items():
        binary = out / ("route_" + suffix)
        subprocess.run(["g++", "-pthread", *objects, obj, lib, "-ldl", "-lgflags", "-lrt",
                        "-o", binary], check=True)
    for directory, names in ((peers, ["disco.so", "disco_get", "remix_get"]),
                             (mixed, ["disco_mix", "remix_mix"]),
                             (bench, ["oracle", "disco_read", "disco_load", "remix_read", "remix_load"])):
        for name in names:
            (out / name).symlink_to(directory / name)
    for manifest in (spec["files"], spec["loaded_with"]["files"], native["binaries"]):
        for name in manifest:
            if (out/name).exists():
                if not name.startswith("route_"):
                    assert sha(out/name) == manifest[name]
                manifest[name] = sha(out/name)
    write(out/"trials.json", dict(mixed=spec, native=native, original=sha(peers/"rocks_adapter.cc"),
          adapter=sha(adapter), obj=sha(obj), build_script=sha(HERE/"build.py"),
          client_objects={str(p.relative_to(p.parent.parent)) + "-" + suffix: sha(p)
                          for suffix, paths in targets.items() for p in paths}))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for flag in ("root", "peers", "mixed", "bench", "out"):
        parser.add_argument("--"+flag, required=True, type=Path)
    build(**{k:v.resolve() for k,v in vars(parser.parse_args()).items()})

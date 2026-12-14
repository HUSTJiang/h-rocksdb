"""Build the native YCSB-C field workload against both frozen static libraries."""
import argparse
import hashlib
import json
from pathlib import Path
import shutil
import subprocess

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]
YCSB_REV = "785b78126f609a224bc8132450fd172f9d6c9978"


def sha(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def build(args):
    src, out, tree = args.ycsb.resolve(), args.out.resolve(), args.build.resolve()
    core = out / "core"
    core.mkdir(parents=True, exist_ok=True)
    rev = subprocess.check_output(["git", "-C", src, "rev-parse", "HEAD"], text=True).strip()
    if rev != YCSB_REV:
        raise RuntimeError(f"YCSB-C expected {YCSB_REV}, got {rev}")
    subprocess.run(["git", "-C", src, "diff", "--exit-code", "HEAD", "--", "core", "workloads"], check=True)
    for item in [*(src / "core").glob("*.h"), src / "core/core_workload.cc"]:
        shutil.copyfile(item, core / item.name)
    # Replace the fork's shared RNGs in the isolated copy. Keep its native key
    # encoder, field generators, operation dispatcher and client unchanged.
    utils = core / "utils.h"
    original = utils.read_text()
    start = original.index("inline double RandomDouble(")
    end = original.index("class Exception", start)
    utils.write_text(original[:start] + """inline thread_local std::mt19937_64 request_rng(1), value_rng(1);
inline void Seed(uint64_t seed) { request_rng.seed(seed); value_rng.seed(seed + 0xa5b113); }
inline double RandomDouble(double min = 0.0, double max = 1.0) {
  return std::uniform_real_distribution<double>(min, max)(request_rng);
}
inline char RandomPrintChar() { return static_cast<char>(33 + value_rng() % 94); }

""" + original[end:])
    for workload in "cba":
        shutil.copyfile(src / f"workloads/workload{workload}.spec", out / f"workload{workload}.spec")
    flags = ["g++", "-std=c++17", "-O3", "-march=native", "-DNDEBUG", "-pthread", "-I" + str(out)]
    common = []
    for file in [HERE / "client.cc", core / "core_workload.cc"]:
        obj = out / (file.stem + ".o")
        subprocess.run([*flags, "-c", file, "-o", obj], check=True)
        common.append(obj)
    flag_file = args.compile_flags or HERE / "compiler.json"
    frozen = json.loads(flag_file.read_text())["compile"]
    base = frozen
    up = tree / "route-baselines/rocksdb-8.1.1-6a436150"
    manifest = dict(ycsb=rev, shared_objects={p.name: sha(p) for p in common}, engines={},
                    native_core={p.name: sha(p) for p in sorted(core.iterdir())},
                    harness={f.name: sha(f) for f in [HERE/"client.cc", HERE/"engine.cc", HERE/"engine.h"]})
    for name, source, lib in [
        ("route", args.route_src or tree / "route-paper-worktree",
         args.route_lib or tree / "route-restart-candidate/librocksdb.a"),
        ("upstream", args.rocksdb_src or up / "src", args.rocksdb_lib or up / "build/librocksdb.a"),
    ]:
        route_include = args.route_include or tree / "route-restart-candidate/src/include"
        extra = ["-DROUTE", "-I" + str(route_include)] if name == "route" else []
        obj, exe = out / (name + ".o"), out / name
        subprocess.run([*base, "-std=c++17", *extra, "-I" + str(source), "-I" + str(source / "include"),
                        "-c", HERE / "engine.cc", "-o", obj], check=True)
        subprocess.run(["g++", "-pthread", *common, obj, lib, "-lgflags", "-ldl", "-lrt", "-o", exe], check=True)
        manifest["engines"][name] = dict(library=sha(lib), executable=sha(exe))
    (out / "provenance.json").write_text(json.dumps(manifest, indent=2) + "\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--ycsb", type=Path, default=Path.home() / "YCSB-C")
    parser.add_argument("--build", type=Path, default=ROOT / "build")
    parser.add_argument("--out", type=Path, default=ROOT / "build/route-ycsb-dec12")
    parser.add_argument("--compile-flags", type=Path, help="JSON with the RocksDB object compile command as compile")
    parser.add_argument("--route-src", type=Path)
    parser.add_argument("--route-include", type=Path, help="Header overlay containing the restart option")
    parser.add_argument("--route-lib", type=Path)
    parser.add_argument("--rocksdb-src", type=Path)
    parser.add_argument("--rocksdb-lib", type=Path)
    build(parser.parse_args())

"""Build one YCSB-C client object and link the four point-engine adapters."""
import argparse
import hashlib
import json
from pathlib import Path
import shutil
import subprocess
import sys

HERE = Path(__file__).resolve().parent
POINT = HERE.parent / "point"
COMPACT = HERE.parent / "ycsb/compact"


def sha(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for flag in ("out", "build", "disco", "ycsb"):
        parser.add_argument("--" + flag, required=True, type=Path)
    args = parser.parse_args()
    out, build = args.out.resolve(), args.build.resolve()
    out.mkdir(parents=True)
    core = out / "core"
    core.mkdir()
    ycsb = args.ycsb.resolve()
    rev = subprocess.check_output(["git", "-C", ycsb, "rev-parse", "HEAD"], text=True).strip()
    if rev != "785b78126f609a224bc8132450fd172f9d6c9978":
        raise ValueError("unexpected YCSB revision")
    for p in [*(ycsb / "core").glob("*.h"), ycsb / "core/core_workload.cc"]:
        shutil.copyfile(p, core / p.name)
    subprocess.run(["patch", "--batch", "-p1", "-i", COMPACT / "core.patch"], cwd=out, check=True)
    frozen = json.loads((COMPACT / "trial-provenance.json").read_text())
    for p in [*core.iterdir(), COMPACT / "workloadc.spec"]:
        if sha(p) != frozen["build/route-tune-ycsb/" + str(p.relative_to(out) if p.parent == core else p.name)]:
            raise ValueError(f"unexpected workload source {p.name}")
    flags = ["g++", "-std=c++17", "-O3", "-DNDEBUG", "-march=native", "-pthread",
             "-I", out, "-I", POINT]
    for src in [HERE / "client.cc", core / "core_workload.cc"]:
        subprocess.run([*flags, "-c", src, "-o", out / (src.stem + ".o")], check=True)
    common = out / "common.o"
    subprocess.run(["g++", "-r", out / "client.o", out / "core_workload.o", "-o", common], check=True)
    subprocess.run([sys.executable, POINT / "link_remix.py", "--build-engine", args.disco,
                    out / "disco.so", common, out], check=True)
    # Match the locked compact C reader settings on both RocksDB variants.
    src = (POINT / "rocks_adapter.cc").read_text()
    if src.count("b.block_restart_interval=16;") != 1:
        raise ValueError("unexpected point adapter")
    adapter = out / "rocks_adapter.cc"
    adapter.write_text(src.replace("b.block_restart_interval=16;", "b.block_restart_interval=4;"))
    compiler = json.loads((COMPACT.parent / "compiler.json").read_text())["compile"]
    abi = [s for s in compiler if s.startswith("-D") and s != "-DNDEBUG"]
    stock = build / "route-baselines/rocksdb-8.1.1-6a436150"
    libraries = {}
    for engine in ("route", "upstream"):
        if engine == "route":
            tree = build / "route-paper-worktree"
            lib = build / "route-restart-candidate/librocksdb.a"
            extra = ["-DROUTE", "-I", lib.parent / "src/include"]
        else:
            tree, lib, extra = stock / "src", stock / "build/librocksdb.a", []
        obj = out / (engine + ".o")
        subprocess.run([*flags, *abi, *extra, "-fno-rtti", "-fno-omit-frame-pointer",
                        "-momit-leaf-frame-pointer", "-fno-builtin-memcmp", "-I", tree,
                        "-I", tree / "include", "-c", adapter, "-o", obj], check=True)
        subprocess.run(["g++", "-pthread", common, obj, lib, "-ldl", "-lgflags", "-lrt",
                        "-o", out / (engine + "_get")], check=True)
        libraries[engine] = sha(lib)
    inputs = [HERE / "client.cc", HERE / "build.py", POINT / "adapter.h", POINT / "rocks_adapter.cc",
              POINT / "disco_adapter.c", POINT / "remix_open.c", POINT / "link_remix.py",
              COMPACT / "workloadc.spec", COMPACT / "core.patch", COMPACT.parent / "compiler.json"]
    files = [common, out / "disco.so", out / "rocks_adapter.cc", *sorted(out.glob("*_get"))]
    manifest = dict(ycsb=rev, peer=json.loads((out / "rebuilt.json").read_text()),
                    compiler=subprocess.check_output(["g++", "--version"], text=True).splitlines()[0],
                    libraries=libraries, files={p.name: sha(p) for p in files},
                    sources={str(p.relative_to(HERE.parent)): sha(p) for p in inputs})
    (out / "build.json").write_text(json.dumps(manifest, indent=2) + "\n")


if __name__ == "__main__":
    main()

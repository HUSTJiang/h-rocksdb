"""Add ordered iterators to the compact point bindings and link the D/E/F client."""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess

HERE = Path(__file__).resolve().parent
POINT = HERE.parent / "point"


def sha(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for param in ("out", "build", "peers"):
        parser.add_argument("--" + param, type=Path, required=True)
    args = parser.parse_args()
    out, root, peers = args.out.resolve(), args.build.resolve(), args.peers.resolve()
    out.mkdir(parents=True)
    original = json.loads((peers / "build.json").read_text())
    for name, digest in original["files"].items():
        if sha(peers / name) != digest:
            raise ValueError(name)
    inputs = ["rocks_adapter.cc", "remix_open.o", "disco.so", "core_workload.o"]
    sources = ["build.py", "client.cc", "scan.h", "scan_author.cc", "scan_rocks.cc"]
    manifest = dict(loaded_with=original, adapter_inputs={p: sha(peers / p) for p in inputs},
                    sources={p: sha(HERE / p) for p in sources})
    flags = ["g++", "-std=c++17", "-O3", "-DNDEBUG", "-march=native", "-pthread",
             "-I", peers, "-I", POINT]
    compiler = json.loads((HERE.parent / "ycsb/compiler.json").read_text())["compile"]
    abi = [s for s in compiler if s.startswith("-D") and s != "-DNDEBUG"]
    for src in ("client", "scan_author"):
        subprocess.run([*flags, "-c", HERE / (src + ".cc"), "-o", out / (src + ".o")], check=True)
    common = out / "common.o"
    subprocess.run(["g++", "-r", out / "client.o", peers / "core_workload.o", "-o", common], check=True)
    for engine in ("route", "upstream", "disco", "remix"):
        if engine in ("route", "upstream"):
            if engine == "route":
                tree = root / "route-paper-worktree"
                lib = root / "route-restart-candidate/librocksdb.a"
                extra = ["-DROUTE", "-I", lib.parent / "src/include"]
            else:
                stock = root / "route-baselines/rocksdb-8.1.1-6a436150"
                tree, lib, extra = stock / "src", stock / "build/librocksdb.a", []
            if sha(lib) != original["libraries"][engine]:
                raise ValueError(engine)
            obj = out / (engine + ".o")
            subprocess.run([*flags, *abi, *extra, "-fno-rtti", "-fno-omit-frame-pointer",
                            "-momit-leaf-frame-pointer", "-fno-builtin-memcmp", "-I", tree,
                            "-I", tree / "include", "-c", HERE / "scan_rocks.cc", "-o", obj], check=True)
            objects = [obj, lib, "-ldl", "-lgflags", "-lrt"]
        else:
            objects = [out / "scan_author.o", peers / "disco.so"]
            if engine == "remix":
                objects.insert(0, peers / "remix_open.o")
        subprocess.run(["g++", "-pthread", common, *objects, "-o", out / (engine + "_def")], check=True)
    manifest["files"] = {p.name: sha(p) for p in [common, *sorted(out.glob("*_def"))]}
    (out / "extended.json").write_text(json.dumps(manifest, indent=2) + "\n")


if __name__ == "__main__":
    main()

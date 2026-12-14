"""Link the mixed client against the unmodified four C adapters."""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess

HERE = Path(__file__).resolve().parent
POINT = HERE.parents[1] / "point"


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
    inputs = ["route.o", "upstream.o", "remix_open.o", "disco.so", "core_workload.o"]
    manifest = dict(loaded_with=original, adapter_inputs={p: sha(peers / p) for p in inputs},
                    sources={p: sha(HERE / p) for p in ["client.cc", "build.py"]})
    obj = out / "client.o"
    subprocess.run(["g++", "-std=c++17", "-O3", "-DNDEBUG", "-march=native", "-pthread",
                    "-I", peers, "-I", POINT, "-c", HERE / "client.cc", "-o", obj], check=True)
    common = out / "common.o"
    subprocess.run(["g++", "-r", obj, peers / "core_workload.o", "-o", common], check=True)
    for engine in ("route", "upstream", "disco", "remix"):
        if engine in ("route", "upstream"):
            sub = "route-restart-candidate" if engine == "route" else "route-baselines/rocksdb-8.1.1-6a436150/build"
            lib = root / sub / "librocksdb.a"
            if sha(lib) != original["libraries"][engine]:
                raise ValueError(engine)
            objects = [peers / (engine + ".o"), lib, "-ldl", "-lgflags", "-lrt"]
        else:
            objects = [peers / "disco.so"]
            if engine == "remix":
                objects.insert(0, peers / "remix_open.o")
        subprocess.run(["g++", "-pthread", common, *objects, "-o", out / (engine + "_mix")], check=True)
    manifest["files"] = {p.name: sha(p) for p in [common, *sorted(out.glob("*_mix"))]}
    (out / "mixed.json").write_text(json.dumps(manifest, indent=2) + "\n")


if __name__ == "__main__":
    main()

"""Rebuild the archived compact YCSB client with variable upstream LRU capacity."""
import argparse
import hashlib
import json
from pathlib import Path
import shutil
import subprocess


HERE = Path(__file__).resolve().parent
COMPACT = HERE.parent / "ycsb/compact"


def sha(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def build(out, engines, ycsb):
    out.mkdir(parents=True, exist_ok=False)
    core = out / "core"
    core.mkdir()
    rev = subprocess.check_output(["git", "-C", ycsb, "rev-parse", "HEAD"], text=True).strip()
    assert rev == "785b78126f609a224bc8132450fd172f9d6c9978"
    for src in [*(ycsb / "core").glob("*.h"), ycsb / "core/core_workload.cc"]:
        shutil.copyfile(src, core / src.name)
    subprocess.run(["patch", "--batch", "-p1", "-i", COMPACT / "core.patch"], cwd=out, check=True)
    originals = json.loads((COMPACT / "trial-provenance.json").read_text())
    for f in core.iterdir():
        assert sha(f) == originals["build/route-tune-ycsb/core/" + f.name]
    source = COMPACT / "confirm.cc"
    assert sha(source) == json.loads((COMPACT / "confirm-provenance.json").read_text())["bench.cc"]
    old = "(cache_mib==0||cache_mib==64)"
    new = "(cache_mib>=0&&cache_mib<=1024)"
    code = source.read_text()
    assert code.count(old) == 1
    client = out / "bench.cc"
    client.write_text(code.replace(old, new))
    defs = [x for x in json.loads((HERE.parent / "ycsb/compiler.json").read_text())["compile"]
            if x.startswith("-D") and x != "-DNDEBUG"]
    stock = engines / "route-baselines/rocksdb-8.1.1-6a436150"
    builds = {"route": (engines / "route-paper-worktree", engines / "route-restart-candidate/librocksdb.a"),
              "upstream": (stock / "src", stock / "build/librocksdb.a")}
    manifest = {"ycsb_revision": rev, "original_source": sha(source), "source": sha(client), "engines": {}}
    for system, (tree, library) in builds.items():
        extra = (["-DROUTE", "-DROUTE_CONFIG_RESTART", "-I", engines / "route-restart-candidate/src/include"]
                 if system == "route" else [])
        binary = out / system
        subprocess.run(["g++", "-std=c++17", "-O2", "-DNDEBUG", "-march=native", "-fno-rtti", "-pthread",
                        *defs, *extra, "-I", out, "-I", tree / "include", "-I", tree,
                        client, core / "core_workload.cc", library, "-lgflags", "-lrt", "-ldl", "-o", binary], check=True)
        manifest["engines"][system] = {"sha256": sha(binary), "library": sha(library)}
    (out / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--out", type=Path, required=True)
    p.add_argument("--engines", type=Path, required=True)
    p.add_argument("--ycsb", type=Path, required=True)
    a = p.parse_args()
    build(a.out.resolve(), a.engines.resolve(), a.ycsb.resolve())

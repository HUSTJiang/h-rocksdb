"""Build the same one-field adapter and clients for each RouteLSM archive."""
import argparse
import json
from pathlib import Path
import subprocess as sp
import sys

HERE = Path(__file__).resolve().parent
EX = HERE.parent
sys.path.insert(0, str(EX))
from peers.run import sha, require, write


def build(root, out, archive, name):
    tree = root / "route-paper-worktree"
    peers, mixed = root/"route-peer-c/bin", root/"route-peer-mixed/bin2"
    parent = root/"route-ordered/single_bin"
    reference = parent/"hash_once"
    meta = json.loads((parent/"build.json").read_text())
    compiler = sp.check_output(["g++", "-dumpfullversion"], text=True).strip()
    require(compiler == meta["parent"]["compiler"], "compiler")
    require(sha(reference/"librocksdb.a") == meta["arms"]["hash_once"]["library"], "parent lib")
    require(sha(peers/"common.o") == meta["parent"]["loader"]
            and sha(mixed/"common.o") == meta["parent"]["client"], "client objects")
    if not archive:
        archive = reference/"librocksdb.a"
    abi = [a for a in json.loads((EX/"ycsb/compiler.json").read_text())["compile"]
           if a.startswith("-D") and a != "-DNDEBUG"]
    out.mkdir(parents=True)
    flags = ["g++", "-O3", "-DNDEBUG", "-std=c++17", "-pthread", "-march=native",
             "-I", peers, "-I", EX/"point", *abi, "-DROUTE", "-fno-rtti",
             "-fno-omit-frame-pointer", "-momit-leaf-frame-pointer", "-fno-builtin-memcmp",
             "-I", root/"route-restart-candidate/src/include", "-I", tree, "-I", tree/"include"]
    sp.run([*flags, "-c", HERE/"adapter.cc", "-o", out/"adapter.o"], check=True)
    for suffix, obj in (("get", peers), ("mix", mixed)):
        sp.run(["g++", "-pthread", obj/"common.o", out/"adapter.o", archive, "-ldl",
                "-lgflags", "-lrt", "-o", out/("route_"+suffix)], check=True)
    for key, checksum in meta["arms"]["hash_once"]["files"].items():
        if not key.startswith("route_"):
            require(sha(reference/key) == checksum, key)
            (out/key).symlink_to(reference/key)
    files = {key:sha(out/key) for key in meta["arms"]["hash_once"]["files"]}
    write(out/"build.json", dict(compiler=compiler, name=name, library=sha(archive),
          parent=meta["arms"]["hash_once"]["library"], loader=sha(peers/"common.o"),
          client=sha(mixed/"common.o"), adapter=sha(HERE/"adapter.cc"),
          obj=sha(out/"adapter.o"), files=files))


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--root", type=Path, default=Path("build"))
    p.add_argument("--out", type=Path, default=Path("build/route-triptych/bin/reference"))
    p.add_argument("--archive", type=Path)
    p.add_argument("--name", default="reference")
    a = p.parse_args()
    build(a.root.resolve(), a.out.resolve(), a.archive, a.name)

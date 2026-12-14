"""Compile both HashLinkList variants with identical flags and link the same clients."""
import argparse
import json
from pathlib import Path
import shutil
import subprocess as sp
import sys

HERE = Path(__file__).resolve().parent
EX = HERE.parent
sys.path.insert(0, str(EX))
from peers.run import sha, require, write


def build(root, out):
    tree = root / "route-paper-worktree"
    filtered = root / "route-restart-candidate"
    lib = filtered / "librocksdb.a"
    mem = root / "route-write-b/memory"
    adapter = mem / "bin/adapter.o"
    loaders = root / "route-peer-c/bin"
    clients = root / "route-peer-mixed/bin2"
    meta = json.loads((mem / "registration.json").read_text())["binaries"]
    require(sha(lib) == meta["input_library"] and sha(clients / "common.o") == meta["client"]
            and sha(mem / "bin/adapter.cc") == meta["adapter"], "writer controls")
    flags = json.loads((EX / "ycsb/compiler.json").read_text())["compile"]
    src = Path("memtable/hash_linklist_rep.cc")
    patch = HERE / "ordered.patch"
    meta = dict(adapter=sha(adapter), adapter_source=meta["adapter"], input_library=sha(lib),
                loader=sha(loaders/"common.o"), client=meta["client"], patch=sha(patch),
                compiler=sp.check_output(["c++", "-dumpfullversion"], text=True).strip(),
                flags=flags, arms={})
    for name in ("hash", "sorted"):
        d = out / name
        (d / "memtable").mkdir(parents=True)
        shutil.copyfile(tree / src, d / src)
        if name == "sorted":
            sp.run(["patch", "--fuzz=0", "-p1", "-i", patch], cwd=d, check=True)
        obj = src.name + ".o"
        sp.run([*flags, "-std=c++17", "-I", filtered/"src/include", "-I", tree, "-I", tree/"include",
                "-c", src, "-o", obj], cwd=d, check=True)
        shutil.copyfile(lib, d/lib.name)
        sp.run(["ar", "rs", lib.name, obj], cwd=d, check=True)
        require(sp.check_output(["ar", "p", lib.name, obj], cwd=d) == (d/obj).read_bytes(), "archive")
        for suffix, client in (("get", loaders), ("mix", clients)):
            sp.run(["g++", "-pthread", client/"common.o", adapter, d/lib.name,
                    "-ldl", "-lgflags", "-lrt", "-o", d/("route_"+suffix)], check=True)
        for f in ("remix_get", "remix_mix", "disco_get", "disco_mix", "disco.so"):
            (d / f).symlink_to(mem / "bin" / f)
        meta["arms"][name] = dict(source=sha(d/src), obj=sha(d/obj), library=sha(d/lib.name),
            files={f.name:sha(f) for f in d.iterdir() if f.name.endswith(("_mix","_get",".so"))})
    write(out / "build.json", meta)


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--root", type=Path, default=Path("build"))
    p.add_argument("--out", type=Path, default=Path("build/route-ordered/bin"))
    args = p.parse_args()
    build(args.root.resolve(), args.out.resolve())

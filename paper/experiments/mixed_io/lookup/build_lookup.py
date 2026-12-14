"""Build paired projection readers against the frozen single-iterator engine."""
import argparse
import json
from pathlib import Path
import shutil
import subprocess as sp
import sys
HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
from build import sha, require, build, write


def prepare(root, dest, name):
    tree = root/"route-paper-worktree"
    control = root/"route-ordered/single_bin"
    meta = json.loads((control/"build.json").read_text())
    flags = meta["parent"]["flags"]
    lib = control/"hash_once/librocksdb.a"
    require(sha(lib) == meta["arms"]["hash_once"]["library"], "parent archive")
    rel = Path("table/epoch_slab/read_source_projection.cc")
    obj, cc = rel.name+".o", tree/rel
    d = dest/"lib"/name
    (d/rel.parent).mkdir(parents=True)
    shutil.copyfile(cc, d/rel)
    if name == "packed":
        sp.run(["patch","--fuzz=0","-p1","-i",HERE/"packed.patch"], cwd=d, check=True)
    inc = ["-std=c++17","-I",root/"route-restart-candidate/src/include",
           "-I",tree,"-I",tree/"include"]
    sp.run([*flags, f"-fmacro-prefix-map={d}/={tree}/", *inc, "-c", d/rel,
            "-o",obj], cwd=d, check=True)
    shutil.copyfile(lib, d/lib.name)
    require(sp.check_output(["ar","t",lib],text=True).splitlines().count(obj) == 1, obj)
    sp.run(["ar","rs",lib.name,obj],cwd=d,check=True)
    require(sp.check_output(["ar","p",lib.name,obj],cwd=d) == (d/obj).read_bytes(), "object")
    sp.run([*flags, *inc, HERE/"bench.cc", d/lib.name, "-ldl","-lgflags","-lrt",
            "-o",d/"bench"], check=True)
    build(root, dest/"bin"/name, d/lib.name, name)
    return dict(original=sha(cc), source=sha(d/rel), object=sha(d/obj),
                library=sha(d/lib.name), bench=sha(d/"bench"))


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--root", type=Path, default=Path("build"))
    p.add_argument("--dest", type=Path, default=Path("build/route-triptych"))
    a = p.parse_args()
    manifest = {k:sha(HERE/k) for k in ("build_lookup.py","packed.patch","bench.cc")}
    for name in ("rebuilt", "packed"):
        manifest[name] = prepare(a.root.resolve(), a.dest.resolve(), name)
    write(a.dest/"lib/build.json", manifest)

"""Cross both iterator representations with and without the redundant epoch iterator."""
import argparse
from pathlib import Path
import json
import shutil
import subprocess as sp
import sys

HERE = Path(__file__).resolve().parent
EX = HERE.parents[1]
sys.path.insert(0, str(EX))
from peers.run import require, sha, write


def build(root, out):
    inputs = root/"route-ordered/bin"
    parent = json.loads((inputs/"build.json").read_text())
    tree = root/"route-paper-worktree"
    adapter = root/"route-write-b/memory/bin/adapter.o"
    loaders = root/"route-peer-c/bin/common.o"
    clients = root/"route-peer-mixed/bin2/common.o"
    require(all(sha(f) == parent[k] for k,f in [("adapter", adapter), ("client", clients),
                ("loader", loaders), ("patch", HERE.parent/"ordered.patch")]), "ordered build")
    src = Path("db/flush_job.cc")
    patch = HERE/"flush.patch"
    flags = parent["flags"]
    obj = src.name+".o"
    report = dict(parent=parent, patch=sha(patch), branches={}, arms={})
    require(sp.check_output(["c++", "-dumpfullversion"], text=True).strip() == parent["compiler"],
            "engine compiler")
    for branch in ("once", "twice"):
        work = out/branch
        (work/"db").mkdir(parents=True)
        shutil.copyfile(tree/src, work/src)
        if branch == "once":
            sp.run(["patch", "--fuzz=0", "-p1", "-i", patch], cwd=work, check=True)
        # logging.h removes its own source-root prefix length from __FILE__.
        sp.run([*flags, f"-fmacro-prefix-map={work}/={tree}/", "-std=c++17", "-I", root/"route-restart-candidate/src/include", "-I", tree,
                "-I", tree/"include", "-c", work/src, "-o", obj], cwd=work, check=True)
        report["branches"][branch] = dict(source=sha(work/src), obj=sha(work/obj))
        for rep in ("hash", "sorted"):
            other = inputs/rep
            folder = out/(rep+"_"+branch)
            folder.mkdir()
            lib = "librocksdb.a"
            require(sha(other/lib) == parent["arms"][rep]["library"], "parent library")
            shutil.copyfile(other/lib, folder/lib)
            sp.run(["ar","rs",lib,work/obj], cwd=folder, check=True)
            require(sp.check_output(["ar","p",lib,obj],cwd=folder)==(work/obj).read_bytes(), "archive")
            for file, client in (("route_get", loaders), ("route_mix", clients)):
                sp.run(["g++", "-pthread", client, adapter, folder/lib, "-ldl", "-lgflags", "-lrt",
                        "-o", folder/file], check=True)
            for f in ("remix_get", "remix_mix", "disco_get", "disco_mix", "disco.so"):
                (folder/f).symlink_to(other/f)
            report["arms"][folder.name] = dict(branch=branch, rep=rep, library=sha(folder/lib),
                files={p.name:sha(p) for p in folder.iterdir() if p.name != lib})
    write(out/"build.json",report)


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--root", type=Path, default=Path("build"))
    p.add_argument("--out", type=Path, default=Path("build/route-ordered/single_bin"))
    args = p.parse_args()
    build(args.root.resolve(), args.out.resolve())

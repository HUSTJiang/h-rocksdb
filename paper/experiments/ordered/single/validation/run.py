"""Recreate the snapshot counterexample and check an isolated engine fix."""
import argparse
import fcntl
import gzip
import hashlib
import json
import os
from pathlib import Path
import resource
import shutil
import subprocess as sp

HERE = Path(__file__).resolve().parent
EX = HERE.parents[2]
ARMS = ("hash_twice", "sorted_once", "hash_once", "sorted_twice")
PROFILES = ("mixed", "native", "default")
REVISIONS = ("original", "unchanged", "fixed")
SRC = Path("db/epoch/epoch_engine.cc")
OBJ = SRC.name + ".o"
ENV = {"WRITER_POLICY": "hash", "ROUTE_TRIAL": "both"}
SOURCES = (HERE/"run.py", HERE/"ranges.cc", HERE/"snapshot.patch", HERE.parent/"flush.patch",
           HERE.parents[1]/"ordered.patch", EX/"point/adapter.h", EX/"ycsb/compiler.json")


def require(ok, why):
    if not ok:
        raise ValueError(why)


def sha(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def inputs():
    return {str(p.relative_to(EX)): sha(p) for p in SOURCES}


def member(lib, name):
    return hashlib.sha256(sp.check_output(["ar", "p", lib, name])).hexdigest()


def build(root, out):
    tree = root/"route-paper-worktree"
    base = root/"route-ordered/single_bin"
    adapter = root/"route-write-b/memory/bin/adapter.cc"
    manifest = json.loads((base/"build.json").read_text())
    parent = manifest["parent"]
    require(sha(adapter) == parent["adapter_source"], "benchmark adapter")
    require(sha(HERE.parent/"flush.patch") == manifest["patch"], "flush patch")
    require(sha(HERE.parents[1]/"ordered.patch") == parent["patch"], "sort patch")
    flags = json.loads((EX/"ycsb/compiler.json").read_text())["compile"]
    require(flags == parent["flags"], "compiler flags")
    compiler = sp.check_output([flags[0], "-dumpfullversion"], text=True).strip()
    require(compiler == parent["compiler"], "compiler version")
    baseline = sp.check_output(["git", "-C", tree, "rev-parse", "HEAD"], text=True).strip()
    source = sp.check_output(["git", "-C", tree, "show", "HEAD:"+str(SRC)])
    require(source == (tree/SRC).read_bytes(), "uncommitted frozen source")
    results = dict(inputs=inputs(), baseline=baseline, env=ENV, manifest=manifest,
                   source=sha(tree/SRC), compiled={}, variants={})
    includes = ["-std=c++17", "-I", root/"route-restart-candidate/src/include",
                "-I", tree, "-I", tree/"include"]
    sp.run([*flags, *includes, "-DROUTE", "-I", adapter.parent, "-I", EX/"point",
            "-I", EX/"writers", "-c", HERE/"ranges.cc", "-o", out/"ranges.o"], check=True)
    results["harness"] = sha(out/"ranges.o")
    # Match the two rebuilt objects to each other. Reuse the historical library
    # intact in the original arm even if a clean rebuild is not byte-identical.
    for revision in ("unchanged", "fixed"):
        work = out/revision
        (work/SRC).parent.mkdir(parents=True)
        shutil.copyfile(tree/SRC, work/SRC)
        if revision == "fixed":
            sp.run(["patch", "--fuzz=0", "-p1", "-i", HERE/"snapshot.patch"], cwd=work, check=True)
        sp.run([*flags, f"-fmacro-prefix-map={work}/={tree}/", *includes, "-c", work/SRC,
                "-o", work/OBJ], cwd=work, check=True)
        results["compiled"][revision] = dict(source=sha(work/SRC), obj=sha(work/OBJ))
    for name in ARMS:
        original = base/name/"librocksdb.a"
        arm = manifest["arms"][name]
        require(sha(original) == arm["library"], "benchmark library")
        for revision in REVISIONS:
            folder = out/revision/name
            folder.mkdir(parents=True)
            lib = original
            if revision != "original":
                lib = folder/"librocksdb.a"
                shutil.copyfile(original, lib)
                sp.run(["ar", "rs", lib, out/revision/OBJ], check=True)
                require(member(lib, OBJ) == results["compiled"][revision]["obj"], "engine object")
            objects = {obj: member(lib, obj) for obj in [OBJ, "flush_job.cc.o", "hash_linklist_rep.cc.o"]}
            require(objects["flush_job.cc.o"] == manifest["branches"][arm["branch"]]["obj"],
                    "flush object")
            require(objects["hash_linklist_rep.cc.o"] == parent["arms"][arm["rep"]]["obj"],
                    "hash object")
            exe = folder/"ranges"
            sp.run(["g++", "-pthread", out/"ranges.o", lib, "-ldl", "-lgflags", "-lrt", "-o", exe],
                   check=True)
            results["variants"][name+"/"+revision] = dict(library=sha(lib), members=objects,
                                                          executable=sha(exe), db={})
    return results


def run(args):
    root = args.root.resolve()
    out = args.out.resolve()
    out.mkdir(parents=True, exist_ok=False)
    os.sched_setaffinity(0, {16, 17, 18, 19})
    resource.setrlimit(resource.RLIMIT_CORE, (0, 0))
    data = build(root, out)
    # These are functional checks. Serialize the entire batch against timed jobs.
    with args.lock.open("rb") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        for name in ARMS:
            for revision in REVISIONS:
                folder = out/revision/name
                db = data["variants"][name+"/"+revision]["db"]
                for mode in PROFILES:
                    result = sp.run([folder/"ranges", mode, folder/mode], cwd=folder,
                                    env=os.environ | ENV, capture_output=True, text=True, timeout=180)
                    db[mode] = dict(stdout=result.stdout, stderr=result.stderr, status=result.returncode)
                    (out/"results.json").write_text(json.dumps(data, indent=2)+"\n")
                    print(name, revision, mode, result.returncode, result.stdout.strip(), flush=True)
                    require(result.returncode in (0, 3), result.stderr[-1000:])
    (out/"results.json.gz").write_bytes(gzip.compress((out/"results.json").read_bytes(), mtime=0))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path("build"))
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--lock", type=Path, default=Path("build/route-measure-dec12.lock"))
    run(parser.parse_args())

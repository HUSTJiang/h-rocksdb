"""Build the same-file test of where to continue after a proven owner."""
import argparse
from hashlib import sha256
import json
from pathlib import Path
import subprocess as sp

HERE = Path(__file__).resolve().parent
EX = HERE.parents[1]
ENGINE = Path("db/epoch/epoch_engine.cc")
WORK = Path("build/route-triptych")


def digest(path):
    return sha256(path.read_bytes()).hexdigest()


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def sources():
    paths = [HERE/f for f in ("build_resume.py", "read.cc", "resume.patch")]
    paths += [EX/"ycsb/compiler.json", EX/"engine/source.json"]
    return {str(f.relative_to(EX)):digest(f) for f in paths}


def build(root, archive, out):
    tree = root/"route-paper-worktree"
    inc = root/"route-restart-candidate/src/include"
    base = json.loads((EX/"engine/source.json").read_bytes())
    require(digest(tree/ENGINE) == base["build_input_sha256"][str(ENGINE)],"engine source")
    info = json.loads((archive.parent/"build.json").read_bytes())
    require(digest(archive) in json.dumps(info),"repaired archive")
    target = out/ENGINE
    target.parent.mkdir(parents=True)
    target.write_bytes((tree/ENGINE).read_bytes())
    sp.run(["patch","--batch","--fuzz=0","-p1","-i",HERE/"resume.patch"],cwd=out,check=True)
    flags = json.loads((EX/"ycsb/compiler.json").read_bytes())["compile"]
    units = [target, HERE/"read.cc"]
    objects = []
    for unit in units:
        o = out/(unit.name+".o")
        sp.run([*flags,"-std=c++17","-I",inc,"-I",tree,"-I",tree/"include",
                f"-fmacro-prefix-map={out}/={tree}/","-c",unit,"-o",o],check=True)
        objects.append(o)
    exe = out/"resume"
    sp.run(["g++","-pthread",*objects,archive,"-ldl","-lgflags","-lrt","-o",exe],check=True)
    record = dict(source=digest(tree/ENGINE), patched=digest(target), library=digest(archive),
                  header=digest(inc/"rocksdb/route_read_table.h"), inputs=sources(),
                  binary=digest(exe), objects={o.name:digest(o) for o in objects},
                  compiler=sp.check_output(["c++","-dumpfullversion"],text=True).strip())
    (out/"build.json").write_text(json.dumps(record,sort_keys=True,indent=2)+"\n")


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--root",type=Path,default=Path("build"))
    p.add_argument("--archive",type=Path,default=WORK/"recovery-bin/librocksdb.a")
    p.add_argument("--out",type=Path,default=WORK/"resume-bin")
    a=p.parse_args()
    build(a.root.resolve(),a.archive.resolve(),a.out.resolve())

"""Recompile one controlled reader translation unit and link the common drivers."""
import argparse
import hashlib
import json
from pathlib import Path
import shutil
from string import Template
import subprocess

HERE = Path(__file__).resolve().parent
SUITE = HERE.parent
VARIANTS = ("copy", "borrow", "copy-audit", "borrow-audit")


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def run(*args):
    subprocess.run([str(x) for x in args], check=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for flag in ("tree", "base", "adapters", "bench", "out"):
        parser.add_argument("--" + flag, type=Path, required=True)
    args = parser.parse_args()
    root, base, peers, bench, out = (path.resolve() for path in
        (args.tree, args.base, args.adapters, args.bench, args.out))
    out.mkdir(parents=True)
    flags = json.loads((SUITE / "point/native-build.json").read_text())["compile_args"]
    src = root / "table/epoch_slab/read_table.cc"
    spec = json.loads((bench / "build.json").read_text())
    if sha(src) != "66cb78e79928b7076b003314ba99dfaaf4bf223e5481d9b6e158ecdbdc71ba0b":
        raise ValueError("Unexpected read_table.cc")
    if sha(base) != spec["libraries"]["route"] or sha(peers / "route.o") != spec["adapters"]["route.o"]:
        raise ValueError("Incompatible benchmark or adapter")
    objs = [bench / "route" / f for f in
            ("db_bench.o", "simulated_hybrid_file_system.o", "db_bench_tool.o")] + [peers / "route.o"]
    for name in VARIANTS:
        dest = out / name
        dest.mkdir()
        unit = dest / "read_table.cc"
        shutil.copyfile(src, unit)
        if name != "copy":
            run("patch", "--batch", unit, HERE / (name + ".patch"))
        obj = dest / "read_table.cc.o"
        run(*(Template(s).substitute(EXACT_SOURCE_ROOT=root, OBJECT=obj, SOURCE=unit)
              for s in flags))
        lib = dest / "librocksdb.a"
        shutil.copyfile(base, lib)
        run("ar", "rs", lib, obj)
        run("g++", "-pthread", *objs, lib, "-ldl", "-lgflags", "-lrt", "-o", dest / "route_read")
        info = {p.name: sha(p) for p in dest.iterdir() if p.is_file()}
        (dest / "files.json").write_text(json.dumps(info, indent=2) + "\n")


if __name__ == "__main__":
    main()

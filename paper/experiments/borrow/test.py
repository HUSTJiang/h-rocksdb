"""Build and execute the independent fresh-database reader tests."""
import argparse
import json
from pathlib import Path
import subprocess
from string import Template

from build import HERE, SUITE, VARIANTS, run, sha


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for flag in ("tree", "readers", "out"):
        parser.add_argument("--" + flag, type=Path, required=True)
    args = parser.parse_args()
    root, readers, out = [p.resolve() for p in (args.tree, args.readers, args.out)]
    out.mkdir(parents=True)
    obj = out / "ownership.o"
    source = HERE / "ownership.cc"
    flags = json.loads((SUITE / "point/native-build.json").read_text())["compile_args"]
    run(*(Template(s).substitute(EXACT_SOURCE_ROOT=root, OBJECT=obj, SOURCE=source) for s in flags))
    results = {"ownership.cc": sha(source), "test.py": sha(HERE / "test.py"), "versions": {}}
    for name in VARIANTS:
        binary = out / name
        lib = readers / name / "librocksdb.a"
        run("g++", "-pthread", obj, lib, "-ldl", "-lgflags", "-lrt", "-o", binary)
        info = {"library": sha(lib), "binary": sha(binary)}
        for mode in ("mmap", "buffered"):
            db = out / (name + "-" + mode)
            result = subprocess.run([binary, mode, db], capture_output=True, text=True, check=True)
            info[mode] = result.stdout + result.stderr
            print(name, info[mode], end="")
        results["versions"][name] = info
    (out / "tests.json").write_text(json.dumps(results, indent=2) + "\n")


if __name__ == "__main__":
    main()

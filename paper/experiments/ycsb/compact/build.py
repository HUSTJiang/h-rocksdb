"""Rebuild the two compact YCSB drivers, including the separately confirmed C workload."""
import argparse
import hashlib
import json
from pathlib import Path
import shutil
import subprocess


HERE = Path(__file__).resolve().parent
REV = "785b78126f609a224bc8132450fd172f9d6c9978"


def sha(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--ycsb", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    for name in ("route", "upstream"):
        parser.add_argument("--" + name + "-source", type=Path, required=True)
        parser.add_argument("--" + name + "-lib", type=Path, required=True)
    args = parser.parse_args()
    out = args.out.resolve()
    core = out / "core"
    core.mkdir(parents=True, exist_ok=False)
    (out / "r2").mkdir()
    src = args.ycsb.resolve()
    if subprocess.check_output(["git", "-C", src, "rev-parse", "HEAD"], text=True).strip() != REV:
        raise ValueError(f"Expected YCSB-C at {REV}")
    for p in [*(src / "core").glob("*.h"), src / "core/core_workload.cc"]:
        shutil.copyfile(p, core / p.name)
    subprocess.run(["patch", "--batch", "-p1", "-i", HERE / "core.patch"], cwd=out, check=True)
    frozen = json.loads((HERE / "trial-provenance.json").read_text())
    for p in core.iterdir():
        if sha(p) != frozen["build/route-tune-ycsb/core/" + p.name]:
            raise ValueError(f"Mismatch in seeded CoreWorkload: {p.name}")
    flags = [arg for arg in json.loads((HERE.parent / "compiler.json").read_text())["compile"]
             if arg.startswith("-D") and arg != "-DNDEBUG"]
    manifest = {}
    for engine in ("route", "upstream"):
        engine_source = getattr(args,engine+"_source").resolve()
        library = getattr(args,engine+"_lib").resolve()
        extra = ["-DROUTE", "-DROUTE_CONFIG_RESTART"] if engine == "route" else []
        for filename, dest in [("bench.cc", "route_candidate" if engine == "route" else "upstream"),
                               ("confirm.cc", "r2/" + engine)]:
            exe = out / dest
            subprocess.run(["g++", "-std=c++17", "-O2", "-DNDEBUG", "-march=native", "-fno-rtti", "-pthread",
                            *flags, *extra, "-I", out, "-I", engine_source / "include", "-I", engine_source,
                            HERE / filename, core / "core_workload.cc", library, "-lgflags", "-lrt", "-ldl",
                            "-o", exe], check=True)
            manifest[dest] = dict(library_sha256=sha(library), binary_sha256=sha(exe))
    (out / "rebuilt.json").write_text(json.dumps(manifest, indent=2) + "\n")


if __name__ == "__main__":
    main()

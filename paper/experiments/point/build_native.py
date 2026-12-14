"""Build the two measured native db_bench front ends against the supplied engine libraries."""

import argparse
import hashlib
import json
from pathlib import Path
import shutil
from string import Template
import subprocess


HERE = Path(__file__).resolve().parent


def sha256(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def build(engine, source, library, output, spec):
    source = source.resolve()
    library = library.resolve()
    stage = output / engine
    stage.mkdir()
    audited = stage / "db_bench_tool.cc"
    shutil.copyfile(source / "tools/db_bench_tool.cc", audited)
    expected = spec["sources"][engine]
    if sha256(audited) != expected["unpatched_tool_sha256"]:
        raise ValueError(f"{engine} driver differs from the recorded revision")
    patch = "route-dbbench.patch" if engine == "baseline_route" else engine + "-dbbench.patch"
    subprocess.run(["patch", "--batch", audited, HERE / patch], check=True)
    if sha256(audited) != expected["audited_tool_sha256"]:
        raise ValueError(f"{engine} audited source digest differs")
    objects = []
    for src in (source / "tools/db_bench.cc", source / "tools/simulated_hybrid_file_system.cc", audited):
        obj = stage / (src.stem + ".o")
        values = dict(EXACT_SOURCE_ROOT=source, OBJECT=obj, SOURCE=src)
        args = [Template(arg).substitute(values) for arg in spec["compile_args"]]
        subprocess.run(args, check=True)
        objects.append(obj)
    binary = output / (engine + "_db_bench")
    link = []
    for arg in spec["link_args"]:
        if arg == "${OBJECTS}":
            link.extend(objects)
        else:
            link.append(Template(arg).substitute(EXE=binary, ENGINE_ARCHIVE=library))
    subprocess.run(link, check=True)
    return {"driver_sha256": sha256(audited), "library_sha256": sha256(library),
            "executable_sha256": sha256(binary)}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, required=True)
    for name in ("route", "upstream"):
        parser.add_argument("--" + name + "-source", type=Path, required=True)
        parser.add_argument("--" + name + "-lib", type=Path, required=True)
    parser.add_argument("--baseline-route-source", type=Path, help="Optional original-reader RouteLSM tree")
    parser.add_argument("--baseline-route-lib", type=Path, help="Engine library from the original-reader tree")
    args = parser.parse_args()
    if bool(args.baseline_route_source) != bool(args.baseline_route_lib):
        parser.error("The original reader needs both its source and its library")
    folder = args.out.resolve()
    folder.mkdir(exist_ok=False, parents=True)
    spec = json.loads((HERE / "native-build.json").read_text())
    built = {name: build(name, getattr(args, name + "_source"), getattr(args, name + "_lib"), folder, spec)
             for name in ("route", "upstream")}
    if args.baseline_route_source:
        built["baseline_route"] = build("baseline_route", args.baseline_route_source, args.baseline_route_lib, folder, spec)
    (folder / "rebuilt.json").write_text(json.dumps(built, indent=2) + "\n")

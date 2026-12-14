"""Use the native front ends, adding only two process samples per benchmark."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import subprocess
from string import Template
import sys

HERE = Path(__file__).resolve().parent
POINT = HERE.parent / "point"
sys.path.insert(0, str(POINT))
from build_native import sha256


def build(engine, src, lib, out):
    spec = json.loads((POINT / "native-build.json").read_text())
    stage = out / engine
    stage.mkdir()
    tool = stage / "db_bench_tool.cc"
    tool.write_bytes((src / "tools/db_bench_tool.cc").read_bytes())
    subprocess.run(["patch", "--batch", tool, POINT / (engine + "-dbbench.patch")], check=True)
    audited = sha256(tool)
    if audited != spec["sources"][engine]["audited_tool_sha256"]:
        raise ValueError("Native driver revision mismatch")
    body = tool.read_text()
    start = "    shared.start = true;"
    end = "    while (shared.num_done < n) {\n      shared.cv.Wait();\n    }"
    if body.count(start) != 1 or body.count(end) != 1:
        raise ValueError("Unexpected barrier")
    body = body.replace(start, "    ReadPhase phase;\n" + start)
    body = body.replace(end, end + "\n    phase.report(name.ToString().c_str());")
    tool.write_text('#include "counters.h"\n' + body)
    objects = []
    for unit in (src / "tools/db_bench.cc", src / "tools/simulated_hybrid_file_system.cc", tool):
        obj = stage / (unit.stem + ".o")
        cmd = [Template(s).substitute(EXACT_SOURCE_ROOT=src, OBJECT=obj, SOURCE=unit)
               for s in spec["compile_args"]]
        subprocess.run([*cmd, "-I", HERE], check=True)
        objects.append(obj)
    binary = out / (engine + "_db_bench")
    subprocess.run(["/usr/bin/c++", "-pthread", "-o", binary, *objects, lib, "-lgflags"], check=True)
    return engine, dict(audited=audited, instrumented=sha256(tool), binary=sha256(binary),
                        library=sha256(lib))


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--build", type=Path, default=Path("build"))
    p.add_argument("--out", type=Path, required=True)
    args = p.parse_args()
    root, out = args.build.resolve(), args.out.resolve()
    stock = root / "route-baselines/rocksdb-8.1.1-6a436150"
    out.mkdir(parents=True)
    with ThreadPoolExecutor(2) as pool:
        jobs = [pool.submit(build, "route", root / "route-paper-worktree",
                            root / "route-restart-candidate/librocksdb.a", out),
                pool.submit(build, "upstream", stock / "src", stock / "build/librocksdb.a", out)]
        ids = dict(job.result() for job in jobs)
    ids.update(counters=sha256(HERE / "counters.h"), compiler=subprocess.check_output(
        ["c++", "--version"], text=True).splitlines()[0])
    (out / "manifest.json").write_text(json.dumps(ids, indent=2) + "\n")

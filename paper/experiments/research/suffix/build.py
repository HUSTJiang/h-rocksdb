"""Relink the paper's checkpoint benchmark with an optional suffix proof."""
import argparse
import hashlib
import json
from pathlib import Path
import shutil
import subprocess as sp

HERE = Path(__file__).resolve().parent
INPUTS = ("build.py", "suffix.patch", "positions.h", "init.inc", "update.inc",
          "oracle.inc", "query.inc")
SRC = ("tools/route_paper_bench.cc", "table/epoch_slab/read_source_projection.cc",
       "table/epoch_slab/read_source_projection.h")
FLAGS = """-DGFLAGS=1 -DGFLAGS_IS_A_DLL=0 -DHAVE_PCLMUL -DHAVE_SSE42 -DOS_LINUX -DROCKSDB_FALLOCATE_PRESENT -DROCKSDB_LIB_IO_POSIX -DROCKSDB_MALLOC_USABLE_SIZE -DROCKSDB_NO_DYNAMIC_EXTENSION -DROCKSDB_PLATFORM_POSIX -DROCKSDB_PTHREAD_ADAPTIVE_MUTEX -DROCKSDB_RANGESYNC_PRESENT -DROCKSDB_SCHED_GETCPU_PRESENT -W -Wextra -Wall -pthread -Wsign-compare -Wshadow -Wno-unused-parameter -Wno-unused-variable -Woverloaded-virtual -Wnon-virtual-dtor -Wno-missing-field-initializers -Wno-strict-aliasing -Wno-invalid-offsetof -Wno-redundant-move -Wno-error=redundant-move -Wno-error=format -Wno-error=shadow -Wno-sign-compare -Wno-unused-but-set-variable -Wno-error=maybe-uninitialized -Wno-error=reorder -Wno-error=attributes -fno-omit-frame-pointer -momit-leaf-frame-pointer -march=native -Werror -fno-builtin-memcmp -O3 -DNDEBUG -fno-rtti -std=c++17""".split()
PROJ = "_ZNK7rocksdb5epoch20ReadSourceProjection14LookupIdentityEj"


def sha(p):
    with p.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def hashes():
    return {f:sha(HERE/f) for f in INPUTS}


def replace(s, old, new):
    if s.count(old) != 1:
        raise ValueError("source drift " + old)
    return s.replace(old, new)


def modify(source, output):
    source_files = {f:sha(source/f) for f in SRC}
    expected = json.loads((HERE.parents[1]/"engine/source.json").read_bytes())
    for f in SRC:
        if expected["build_input_sha256"][f] != source_files[f]:
            raise ValueError(f)
    for f in SRC[1:]:
        (output/f).parent.mkdir(exist_ok=True, parents=True)
        shutil.copyfile(source/f, output/f)
    sp.run(["patch", "--batch", "--fuzz=0", "-p1", "-i", HERE/"suffix.patch"],
           cwd=output, check=True)
    patched = {f:sha(output/f) for f in SRC[1:]}
    proj = (output/SRC[1]).read_text()
    k = "namespace epoch {"
    proj = replace(proj, k, k + """
thread_local bool keep_markers = false, record_suffix = false;
thread_local uint64_t suffix_edits = 0, suffix_erased = 0;""")
    proj = replace(proj, "const bool erase = preserve",
                   "const bool erase = !keep_markers && preserve")
    k = "  // Walk only the input evidence"
    proj = replace(proj, k, "  if (record_suffix && erase) ++suffix_edits;\n" + k)
    k = "    assert(entries_ > 0);"
    proj = replace(proj, k, "    if (record_suffix) ++suffix_erased;\n" + k)
    (output/SRC[1]).write_text(proj)
    s = (source/SRC[0]).read_text()
    k = "using namespace ROCKSDB_NAMESPACE;"
    s = replace(s, k, '#include "positions.h"\n' + k)
    for token, name in [
        ("  size_t checkpoint = 0, latest_checks = 0, projection_checks = 0, timed_checkpoints = 0;", "init"),
        ('    Require(sv->epoch_snapshot == frozen, "oracle view mismatch");', "update"),
        ("      const auto p = frozen->route_state(route)->read_source->LookupIdentity(protocol.Hash(key).identity());", "oracle"),
        ("    const bool selected = timed && pools.size() == 4;", "query")]:
        s = replace(s, token, token + "\n" + (HERE/(name+".inc")).read_text())
    (output/"bench.cc").write_text(s)
    return dict(source=source_files, patched=patched,
                unit=sha(output/"bench.cc"), projection=sha(output/SRC[1]))


def build(src, lib, out):
    out.mkdir()
    meta = modify(src, out)
    cmd = ["c++", *FLAGS, "-I", out, "-I", HERE, "-I", src, "-I", src/"include",
           "-isystem", src/"third-party/gtest-1.8.1/fused-src", out/"bench.cc",
           out/SRC[1], lib, "-Wl,--wrap="+PROJ, "-lgflags", "-ldl", "-o", out/"bench"]
    sp.run(cmd, check=True)
    meta.update(inputs=hashes(), compiler=sp.check_output(["c++","-dumpfullversion"],
                text=True).strip(), flags=FLAGS, library=sha(lib), bench=sha(out/"bench"))
    (out/"build.json").write_text(json.dumps(meta, sort_keys=True, indent=2)+"\n")


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__)
    for name in ("src", "lib", "out"):
        ap.add_argument(name, type=Path)
    args = ap.parse_args()
    build(args.src.resolve(), args.lib.resolve(), args.out.resolve())

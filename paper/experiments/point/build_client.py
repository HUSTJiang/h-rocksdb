"""Build the shared Get client and link the three point-engine adapters on Linux."""
import argparse
from pathlib import Path
import subprocess

HERE = Path(__file__).resolve().parent


def call(args):
    subprocess.run(args, check=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, required=True)
    for name in ("route", "rocks", "level"):
        parser.add_argument("--" + name + "-source", type=Path, required=True)
        parser.add_argument("--" + name + "-lib", type=Path, required=True)
    parser.add_argument("--level-generated-include", type=Path, required=True)
    parsed = parser.parse_args()
    out = parsed.out.resolve()
    out.mkdir(exist_ok=True, parents=True)
    cxx = ["g++", "-std=c++17", "-O3", "-DNDEBUG", "-march=native", "-pthread"]
    client = out / "client.o"
    call([*cxx, "-c", HERE / "e2_client.cc", "-o", client])
    # Match the Linux ABI options used by the two statically linked libraries.
    definitions = ["GFLAGS=1", "GFLAGS_IS_A_DLL=0", "HAVE_PCLMUL", "HAVE_SSE42",
                   "OS_LINUX", "ROCKSDB_FALLOCATE_PRESENT", "ROCKSDB_LIB_IO_POSIX",
                   "ROCKSDB_MALLOC_USABLE_SIZE", "ROCKSDB_NO_DYNAMIC_EXTENSION",
                   "ROCKSDB_PLATFORM_POSIX", "ROCKSDB_PTHREAD_ADAPTIVE_MUTEX",
                   "ROCKSDB_RANGESYNC_PRESENT", "ROCKSDB_SCHED_GETCPU_PRESENT"]
    for engine, src, lib in [("route", parsed.route_source, parsed.route_lib),
                             ("upstream", parsed.rocks_source, parsed.rocks_lib)]:
        flags = ["-D" + d for d in definitions]
        if engine == "route":
            flags.append("-DROUTE")
        obj = out / (engine + ".o")
        call([*cxx, *flags, "-fno-rtti", "-fno-omit-frame-pointer", "-momit-leaf-frame-pointer",
              "-fno-builtin-memcmp", "-I", src, "-I", src / "include",
              "-c", HERE / "rocks_adapter.cc", "-o", obj])
        call(["g++", "-pthread", client, obj, lib, "-ldl", "-lgflags", "-lrt",
              "-o", out / (engine + "_get")])
    src = parsed.level_source
    call([*cxx, "-fno-rtti", "-DLEVELDB_PLATFORM_POSIX=1", "-I", src,
          "-I", src / "include", "-I", parsed.level_generated_include,
          HERE / "level_adapter.cc", client, parsed.level_lib, "-lsnappy", "-o", out / "level_get"])


if __name__ == "__main__":
    main()

"""Bind the audited db_bench readrandom loop to the four full-value adapters."""
import argparse
import hashlib
import json
from pathlib import Path
from string import Template
import subprocess

HERE = Path(__file__).resolve().parent
POINT = HERE.parent / "point"


def sha(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def run(*cmd):
    subprocess.run(cmd, check=True)


def bind(tool):
    # Keep db_bench's seed selection, barrier, key generator, duration, stats
    # and histogram. The only supported invocation is a single readrandom.
    start = tool.index("  void Run() {")
    end = tool.index("    Open(&open_options_);", start)
    tool = tool[:start] + r"""
  peer_bench::Binding peer_;
  void Run() {
    peer_bench::require(FLAGS_benchmarks == "readrandom" && FLAGS_use_existing_db &&
                        FLAGS_reverse_key_bytes && key_size_ == 32 && FLAGS_value_size == 80 &&
                        FLAGS_histogram && FLAGS_duration == 0 && !FLAGS_progress_reports &&
                        FLAGS_paper_read_seed > 0 && FLAGS_num > 0 && reads_ > 0);
    peer_.population = std::stoull(std::getenv("PEER_RECORDS"));
    peer_.salt = peer_bench::mix(FLAGS_seed);
    peer_.db = e2_open(FLAGS_db.c_str(), 0);
    peer_bench::require(peer_.db);
    void* warm = e2_thread(peer_.db);
    peer_bench::require(warm);
    std::unique_ptr<const char[]> storage;
    Slice key = AllocateKey(&storage);
    for (uint64_t id = 0; id < peer_.population; ++id) {
      GenerateKeyFromInt(id, FLAGS_num, &key);
      peer_.get(warm, key.data(), id);
    }
    e2_unthread(warm);
    fprintf(stdout, "verified_warm=%llu\n", (unsigned long long)peer_.population);
    RunBenchmark(FLAGS_threads, "readrandom", &Benchmark::ReadRandom);
    e2_close(peer_.db);
    return;
""" + tool[end:]
    start = tool.index("  void ReadRandom(ThreadState* thread) {")
    stop = tool.index("  // Calls MultiGet", start)
    read = tool[start:stop]
    # SelectDBWithCfh consumes one random draw even with one database.
    # No RocksDB object is opened on behalf of an external engine.
    read = read[:read.index("    ReadOptions options")] + """
    std::unique_ptr<const char[]> storage;
    Slice key = AllocateKey(&storage);
    void* worker = e2_thread(peer_.db);
    peer_bench::require(worker);
    uint64_t digest = 0;
    Duration duration(FLAGS_duration, reads_);
    while (!duration.Done(1)) {
      thread->rand.Next();
""" + read[read.index("      if (entries_per_batch_"):read.index("      std::string ts_ret;")] + r"""
      const int hit = peer_.get(worker, key.data(), key_rand);
      found += hit;
      bytes += hit * 112;
      digest = digest * UINT64_C(11400714819323198485) + key_rand +
               (static_cast<uint64_t>(hit) << 63);
      thread->stats.FinishedOps(nullptr, nullptr, 1, kRead);
    }
    e2_unthread(worker);
    fprintf(stdout, "request_digest tid=%d hash=%llu\n", thread->tid,
            (unsigned long long)digest);
""" + read[read.index("    char msg[100];"):read.index("    thread->stats.AddMessage(msg);")] + """
    thread->stats.AddMessage(msg);
  }

"""
    return '#include "binding.h"\n' + tool[:start] + read + tool[stop:]


def main():
    p = argparse.ArgumentParser(description=__doc__)
    for flag in ("build", "adapters", "out"):
        p.add_argument("--" + flag, required=True, type=Path)
    args = p.parse_args()
    build, adapters, out = [v.resolve() for v in (args.build, args.adapters, args.out)]
    out.mkdir(parents=True)
    stock = build / "route-baselines/rocksdb-8.1.1-6a436150"
    spec = json.loads((POINT / "native-build.json").read_text())
    peer = json.loads((adapters / "build.json").read_text())
    sources = [POINT / x for x in ("native-build.json", "route-dbbench.patch",
                                    "upstream-dbbench.patch", "e2_client.cc", "adapter.h")]
    sources += [HERE / "build.py", HERE / "binding.h", HERE.parent / "tuning/hit_oracle.cc"]
    manifest = {"inputs": {x.name: sha(x) for x in sources}, "drivers": {}, "adapters": {},
                "libraries": peer["libraries"], "author": peer["peer"]["author_commit"]}
    for name in ("disco.so", "remix_open.o", "route.o", "upstream.o"):
        manifest["adapters"][name] = sha(adapters / name)
    if sha(adapters / "disco.so") != peer["files"]["disco.so"]:
        raise ValueError("disco.so changed")
    run("g++", "-std=c++17", "-O3", "-march=native", "-DNDEBUG", "-pthread",
        "-c", POINT / "e2_client.cc", "-o", out / "loader.o")
    run("g++", "-std=c++17", "-O2", sources[-1], "-o", out / "oracle")
    for engine, src, lib, targets in [
            ("route", build / "route-paper-worktree", build / "route-restart-candidate/librocksdb.a",
             ["route"]),
            ("upstream", stock / "src", stock / "build/librocksdb.a", ["upstream", "remix", "disco"])]:
        if sha(lib) != peer["libraries"][engine]:
            raise ValueError("engine archive changed")
        stage = out / engine
        stage.mkdir()
        tool = stage / "db_bench_tool.cc"
        tool.write_bytes((src / "tools/db_bench_tool.cc").read_bytes())
        run("patch", "--batch", tool, POINT / (engine + "-dbbench.patch"))
        if sha(tool) != spec["sources"][engine]["audited_tool_sha256"]:
            raise ValueError("unexpected db_bench revision")
        tool.write_text(bind(tool.read_text()))
        manifest["drivers"][engine] = sha(tool)
        objects = []
        for unit in (src / "tools/db_bench.cc", src / "tools/simulated_hybrid_file_system.cc", tool):
            obj = stage / (unit.stem + ".o")
            cmd = [Template(s).substitute(EXACT_SOURCE_ROOT=src, OBJECT=obj, SOURCE=unit)
                   for s in spec["compile_args"]]
            run(*cmd, "-I", POINT, "-I", HERE)
            objects.append(obj)
        for target in targets:
            if target in ("route", "upstream"):
                libs = [adapters / (target + ".o")]
            else:
                libs = ([adapters / "remix_open.o"] if target == "remix" else []) + [adapters / "disco.so"]
            for what, objs in (("load", [out / "loader.o"]), ("read", objects)):
                run("g++", "-pthread", *objs, *libs, lib, "-ldl", "-lgflags", "-lrt",
                    "-o", out / (target + "_" + what))
    manifest["binaries"] = {x.name: sha(x) for x in sorted(out.iterdir())
                            if x.name.endswith(("_load", "_read")) or x.name == "oracle"}
    manifest["compiler"] = subprocess.check_output(["g++", "--version"], text=True).splitlines()[0]
    (out / "build.json").write_text(json.dumps(manifest, indent=2) + "\n")


if __name__ == "__main__":
    main()

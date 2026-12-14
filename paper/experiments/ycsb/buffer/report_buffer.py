"""Export complete measurements or verify archived tables against raw output."""
import argparse
import csv
import hashlib
import json
from pathlib import Path
import shutil
from statistics import median

from build_buffer import binding
from run_buffer import HERE, ORDERS, SEEDS, collect, plan, require, save, sha


def export(build, out, dest):
    configs = plan(build, out)
    require(configs == json.loads((out / "protocol.json").read_text()), "registered plan differs")
    require(collect(configs, out) == 12, "incomplete observations")
    observations = []
    for cfg in configs:
        folder = Path(cfg["out"])
        arm = {k: v for k, v in cfg.items() if k not in ("build", "out")}
        observations.append(dict(config=arm, raw=(folder / "raw.log").read_text(),
                                 exit=json.loads((folder / "exit.json").read_text())))
    dest.mkdir(parents=True, exist_ok=True)
    save(dest / "observations.json", observations)
    for src in (build / "provenance.json", out / "windows.csv", out / "pairs.csv"):
        shutil.copyfile(src, dest / src.name)


def rows(path):
    with path.open() as source:
        return list(csv.DictReader(source))


def verify(dest):
    observations = json.loads((dest / "observations.json").read_text())
    manifest = json.loads((dest / "provenance.json").read_text())
    require(manifest["buffer_builder_sha256"] == sha(HERE / "build_buffer.py")
            and manifest["harness"]["engine.cc"] == hashlib.sha256(binding().encode()).hexdigest(),
            "generated engine binding changed")
    for name in ("client.cc", "engine.h"):
        require(sha(HERE.parent / name) == manifest["harness"][name], f"changed {name}")
    windows = rows(dest / "windows.csv")
    pairs = rows(dest / "pairs.csv")
    require(len(windows) == len(observations) == 12 and len(pairs) == 6, "incomplete matrix")
    expected = [(load, read, "route" if arm[0] == "r" else "upstream", int(arm[1:]))
                for (load, read), order in zip(SEEDS, ORDERS) for arm in order]
    for w, obs, key in zip(windows, observations, expected):
        c, status = obs["config"], obs["exit"]
        require((c["load_seed"], c["request_seed"], c["engine"], c["write_buffer_mib"]) == key,
                "wrong execution order")
        engine = c["engine"]
        require(c["phase"] == "B" and c["memory"] == 2 << 30 and c["threads"] == 8
                and c["warm"] == 524288 and c["cache_mib"] == 0 and c["target_file_mib"] == 4
                and c["restart"] == (4 if engine == "route" else 16), "wrong profile")
        require(c["sha"] == manifest["engines"][engine]["executable"]
                and c["spec_sha256"] == manifest["spec_sha256"]
                and c["runner_sha256"] == sha(HERE / "run_buffer.py"), "incorrect program identity")
        for k in ("engine", "phase", "load_seed", "request_seed", "write_buffer_mib",
                  "records", "restart", "cache_mib"):
            require(w[k] == str(c[k]), f"unexpected {k}")
        require(status["code"] == status["oom_kill"] == status["swap_bytes"] == 0
                and status["peak_bytes"] <= c["memory"], "failed fixture")
        for k in ("peak_bytes", "swap_bytes", "oom", "oom_kill"):
            require(int(w[k]) == status[k], f"memory counter {k}")
        lines = obs["raw"].splitlines()
        table = "RouteReadTable" if engine == "route" else "BlockBasedTable"
        require(lines.count(f"TABLE {table} restart={c['restart']} cache_mib=0") == 3,
                "wrong table configuration")
        require(lines.count(f"CONFIG {key[3] << 20} {4 << 20}") == 3, "bad readback")
        times = [float(s.split()[1]) for s in lines if s.startswith("LIFETIME ")]
        require(times == [float(w[k]) for k in ("load_s", "run_with_warmup_s", "verify_s")]
                and status["scope_seconds"] == float(w["scope_s"]), "lifetime mismatch")
        counters = [s for s in lines if s.startswith("EPOCH ")]
        require(len(counters) == (3 if engine == "route" else 0), "epoch statistics missing")
        if counters:
            for k, v in dict(x.split("=") for x in counters[1].split()[1:]).items():
                require(w[k] == v, f"epoch statistic {k}")
        result, = [s for s in lines if s.startswith("RESULT ")]
        for k, v in dict(x.split("=") for x in result.split()[1:]).items():
            require(float(w[k]) == float(v), f"raw metric {k}")
        for k in ("read_p99", "update_p99"):
            require(int(w[k + "_right_censored"]) == int(int(w[k]) == 2000), f"censoring {k}")
        trace = [s.split()[1:] for s in lines if s.startswith("TRACE ")]
        require([int(t[0]) for t in trace] == list(range(8))
                and w["trace_sha256"] == hashlib.sha256(json.dumps(trace).encode()).hexdigest(),
                "incorrect trace digest")
        ops = int(w["read"]) + int(w["update"])
        require(ops == c["operations"] == 8388608 and c["records"] == 1000000, "counts")
        require(float(w["qps"]) == ops / float(w["seconds"]) and
                float(w["inclusive_qps"]) == ops / float(w["inclusive_seconds"]) and
                float(w["drain_s"]) == float(w["inclusive_seconds"]) - float(w["seconds"]),
                "incorrect rate or drain time")
    for load, request in SEEDS:
        block = [w for w in windows if int(w["load_seed"]) == load]
        for k in ("read", "update", "trace_sha256"):
            require(len({w[k] for w in block}) == 1, f"unmatched {k}")
        for size in ("4", "16"):
            p, = [p for p in pairs if int(p["load_seed"]) == load and
                  int(p["request_seed"]) == request and p["write_buffer_mib"] == size]
            by_engine = {w["engine"]: w for w in block if w["write_buffer_mib"] == size}
            for prefix in ("", "inclusive_"):
                k = prefix + "qps"
                require(float(p[prefix + "ratio"]) == float(by_engine["route"][k]) /
                        float(by_engine["upstream"][k]), f"ratio {load} {size} {k}")
    return windows, pairs


def describe(windows, pairs):
    print("Verified 12 databases, 3 four-way request streams and 6 matched engine ratios.")
    for size in ("4", "16"):
        for k in ("ratio", "inclusive_ratio"):
            data = [float(p[k]) for p in pairs if p["write_buffer_mib"] == size]
            print(f"{size} MiB {k} {median(data):.3f} [{min(data):.3f}, {max(data):.3f}]")
    for engine in ("route", "upstream"):
        by_arm = {(int(w["load_seed"]), w["write_buffer_mib"]): w
                  for w in windows if w["engine"] == engine}
        for k in ("qps", "inclusive_qps"):
            data = [float(by_arm[load, "16"][k]) / float(by_arm[load, "4"][k]) for load, _ in SEEDS]
            print(f"{engine} 16/4 MiB {k} {median(data):.3f} [{min(data):.3f}, {max(data):.3f}]")
        for size in ("4", "16"):
            metrics = ["qps", "inclusive_qps", "read_p99", "update_p99", "drain_s", "scope_s",
                       "load_s", "verify_s", "read_bytes", "drain_read_bytes"]
            if engine == "route":
                metrics.extend(["flushes", "scatter_jobs", "sink_jobs", "input_sst", "output_sst"])
            print(engine, size, {k: median(float(by_arm[load, size][k]) for load, _ in SEEDS)
                                 for k in metrics})


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dest", type=Path, default=HERE / "results")
    parser.add_argument("--build", type=Path)
    parser.add_argument("--out", type=Path)
    args = parser.parse_args()
    if args.build or args.out:
        if not (args.build and args.out):
            parser.error("Export needs both --build and --out")
        export(args.build.resolve(), args.out.resolve(), args.dest)
    describe(*verify(args.dest))

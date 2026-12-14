"""Run a fixed, serial, four-arm buffer sensitivity test of ten-field YCSB B."""
import argparse
import json
import os
from pathlib import Path
import subprocess
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
from build import sha
from run import CAP, N, OPS, THREADS, WARM, require, save, scope, write_csv


SEEDS = [(7411, 8431), (7451, 8461), (7499, 8501)]
ORDERS = [("r4", "u4", "r16", "u16"), ("u16", "r16", "u4", "r4"),
          ("u4", "r4", "u16", "r16")]


def plan(build, out):
    provenance = json.loads((build / "provenance.json").read_text())
    configs = []
    for (load, read), order in zip(SEEDS, ORDERS):
        for arm in order:
            engine = "route" if arm[0] == "r" else "upstream"
            configs.append(dict(
                engine=engine, phase="B", load_seed=load, request_seed=read,
                write_buffer_mib=int(arm[1:]), target_file_mib=4, cache_mib=0,
                restart=4 if arm[0] == "r" else 16, records=N, operations=OPS["B"],
                threads=THREADS, warm=WARM, memory=CAP, build=str(build),
                out=str(out / f"{load}-{arm}"), sha=provenance["engines"][engine]["executable"],
                spec_sha256=provenance["spec_sha256"], runner_sha256=sha(Path(__file__))))
    return configs


def collect(configs, out):
    rows = []
    for cfg in configs:
        folder = Path(cfg["out"])
        if not (folder / "result.json").is_file():
            continue
        require(json.loads((folder / "config.json").read_text()) == cfg, "configuration changed")
        result = json.loads((folder / "result.json").read_text())
        info = json.loads((folder / "exit.json").read_text())
        lines = (folder / "raw.log").read_text().splitlines()
        size = cfg["write_buffer_mib"]
        require(lines.count(f"CONFIG {size << 20} {4 << 20}") == 3, "buffer or target readback")
        times = [float(s.split()[1]) for s in lines if s.startswith("LIFETIME ")]
        load, run, verify = times
        counters = [dict(part.split("=") for part in s.split()[1:])
                    for s in lines if s.startswith("EPOCH ")]
        require(len(counters) == (3 if cfg["engine"] == "route" else 0), "epoch counters")
        row = dict(write_buffer_mib=size, **result, scope_s=info["scope_seconds"], load_s=load,
                   run_with_warmup_s=run, verify_s=verify,
                   drain_s=result["inclusive_seconds"] - result["seconds"],
                   read_p99_right_censored=int(result["read_p99"] == 2000),
                   update_p99_right_censored=int(result["update_p99"] == 2000))
        for name in ("flushes", "scatter_jobs", "sink_jobs", "input_sst", "output_sst"):
            row[name] = counters[1][name] if counters else ""
        rows.append(row)
    write_csv(out / "windows.csv", rows)
    pairs = []
    for load, read in SEEDS:
        block = [w for w in rows if w["load_seed"] == load]
        if not block:
            continue
        for key in ("trace_sha256", "read", "update", "records", "request_seed"):
            require(len({w[key] for w in block}) == 1, f"mismatched {load} {key}")
        if len(block) == 4:
            for size in (4, 16):
                by_engine = {w["engine"]: w for w in block if w["write_buffer_mib"] == size}
                route, rocks = by_engine["route"], by_engine["upstream"]
                pairs.append(dict(load_seed=load, request_seed=read, write_buffer_mib=size,
                                  ratio=route["qps"] / rocks["qps"],
                                  inclusive_ratio=route["inclusive_qps"] / rocks["inclusive_qps"]))
    write_csv(out / "pairs.csv", pairs)
    return len(rows)


def suite(build, out, plan_only):
    out.mkdir(parents=True, exist_ok=True)
    protocol = out / "protocol.json"
    configs = plan(build, out)
    if protocol.exists():
        require(json.loads(protocol.read_text()) == configs, "protocol changed")
    else:
        save(protocol, configs)
    if plan_only:
        return
    collect(configs, out)
    for cfg in configs:
        folder = Path(cfg["out"])
        if (folder / "result.json").exists():
            continue
        print("Starting", folder.name, flush=True)
        subprocess.run(["systemd-run", "--user", "--scope", "--quiet", "-p", "MemoryMax=2G",
                        "-p", "MemorySwapMax=0", "taskset", "-c", "0-15", sys.executable, "-B",
                        __file__, "scope", json.dumps(cfg)], check=True)
        print("Completed", collect(configs, out), "of", len(configs), flush=True)
    require(collect(configs, out) == 12, "incomplete matrix")


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "scope":
        cfg = json.loads(sys.argv[2])
        os.environ["YCSB_BUFFER_MIB"] = str(cfg["write_buffer_mib"])
        require(sha(Path(cfg["build"]) / "workloadb.spec") == cfg["spec_sha256"], "spec changed")
        scope(cfg)
    else:
        parser = argparse.ArgumentParser(description=__doc__)
        parser.add_argument("--build", type=Path, required=True)
        parser.add_argument("--out", type=Path, required=True)
        parser.add_argument("--plan-only", action="store_true")
        args = parser.parse_args()
        suite(args.build.resolve(), args.out.resolve(), args.plan_only)

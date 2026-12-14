"""Verify independent correctness tests, then archive or replay the paired 10% experiment."""
import argparse
import csv
import hashlib
import io
import json
from pathlib import Path
import re
from statistics import median

from run import (CONFIG, ENV, EXPECTED, HERE, READERS, SOURCES, SUITE, flags, frame_counts,
                 read_json, read_result, require, save, schedule, sha)

MODES = READERS + [name + "-audit" for name in READERS]


def collect(raw, tests, bench=None):
    plan = read_json(raw / "protocol.json")
    records = {}
    for cell in plan["cells"]:
        tag = str(cell["load"])
        root = raw / tag
        steps = {}
        for phase in ["load", *MODES]:
            args = read_json(root / (phase + "-argv.json"))
            args["command"][3] = Path(args["command"][3]).name
            args["command"] = [x.replace(str(root / "db"), "{db}") for x in args["command"]]
            steps[phase] = dict(**args, stdout=(root / (phase + ".log")).read_text(),
                                stderr=(root / (phase + ".stderr")).read_text())
        records[tag] = dict(steps=steps, inventory=read_json(root / "inventory.json"),
                            results=read_json(root / "results.json"))
    if bench:
        plan["db_bench_build"] = read_json(bench / "build.json")
    return dict(protocol=plan, data=records), read_json(tests)


def verify_build(plan, tests):
    for src in ("ownership.cc", "test.py"):
        require(sha(HERE / src) == tests[src], "functional test source")
    require(plan["cells"] == schedule() and plan["config"] == CONFIG, "protocol")
    require(plan["sources"] == {name: sha(SUITE / name) for name in SOURCES}, "source digests")
    require(set(tests["versions"]) == set(plan["compiles"]) == set(MODES), "reader coverage")
    for mode, build in plan["compiles"].items():
        require(build["route_read"] == plan["binaries"][mode], "reader digest")
        if mode != "copy" and "mmap.patch" in build:
            require(sha(HERE / (mode + ".patch")) == build["mmap.patch"], "patch digest")
        result = tests["versions"][mode]
        require(result["library"] == build["librocksdb.a"], "tested library")
        for access in ("buffered", "mmap"):
            log = result[access]
            require(log.startswith(f"{access} passed 4096 snapshot reads, 16384 latest reads, "
                    "retained value after close and reopen, and CRC rejection\n"), "functional test")
            if mode in READERS:
                require("FRAME_CENSUS" not in log, "unexpected instrumentation")
                continue
            found = re.findall(r"^FRAME_CENSUS (.+)$", log, re.M)
            require(len(found) == 1, "functional audit")
            d = {k: int(v) for k, v in (word.split("=") for word in found[0].split())}
            mapping = access == "mmap"
            borrow = mapping and mode == "borrow-audit"
            require(d["total"] == d["verify"] == 8194 and d["bytes"] > 0, "CRC count")
            require(d["mapped"] == mapping * d["total"] and d["mapped_bytes"] == mapping * d["bytes"]
                    and d["borrowed"] == borrow * d["total"] and d["borrowed_bytes"] == borrow * d["bytes"],
                    "mapping/ownership")
    baseline = plan.get("db_bench_build") or read_json(SUITE / "dbbench/evidence.json")["protocol"]["build"]
    for name, digest in baseline["inputs"].items():
        folder = "dbbench" if name in ("build.py", "binding.h") else (
            "tuning" if name == "hit_oracle.cc" else "point")
        require(sha(SUITE / folder / name) == digest, f"driver input {name}")
    if "db_bench_build" not in plan:
        require(plan["compiles"]["copy"]["librocksdb.a"] == plan["base"]
                and plan["binaries"]["copy"] == baseline["binaries"]["route_read"], "recompiled baseline differs")
    elif plan["binaries"]["copy"] != baseline["binaries"]["route_read"]:
        print("Local recompiled reader differs from the local db_bench binary. Compare only within this build.")
    require(plan["base"] == baseline["libraries"]["route"] and plan["adapter"] == baseline["adapters"]["route.o"]
            and all(plan["binaries"][target] == baseline["binaries"][name]
                    for target, name in [("load", "route_load"), ("oracle", "oracle")]), "baseline mismatch")


def verify(evidence, tests):
    plan = evidence["protocol"]
    verify_build(plan, tests)
    pairs = []
    audits = []
    require(set(evidence["data"]) == {str(c["load"]) for c in schedule()}, "fixture count")
    for cell in schedule():
        load, read = cell["load"], cell["read"]
        fixture = evidence["data"][str(load)]
        steps, records, rows = fixture["steps"], fixture["inventory"], fixture["results"]
        require(set(steps) == set(["load", *MODES]) and all(
            s["environment"] == ENV | {"PEER_RECORDS": "1000000"} and EXPECTED["route"] in s["stderr"]
            for s in steps.values()), "adapter")
        require(steps["load"]["command"] == ["taskset", "-c", "0-7", "route_load",
                "load", "{db}", "1000000", str(load)], "load settings")
        require(f"load_ok n=1000000 seed={load}" in steps["load"]["stdout"], "load")
        require(records and all(k.endswith(".sst") and v["bytes"] > 0 and
                re.fullmatch("[a-f0-9]{64}", v["sha256"]) for k, v in records.items()), "inventory")
        digest = hashlib.sha256((json.dumps(records, indent=2) + "\n").encode()).hexdigest()
        order = cell["order"] + [name + "-audit" for name in cell["order"]]
        require([r["variant"] for r in rows] == order, "reader order")
        data = {}
        for row in rows:
            name = row["variant"]
            audit = name.endswith("-audit")
            total = 800_000 if audit else CONFIG["ops"]
            step = steps[name]
            require(step["command"] == ["taskset", "-c", "0-7", "route_read", *flags("{db}", load, read, total)],
                    "read arguments")
            require(row["settings"] == ["allow_mmap_reads=true", "use_direct_reads=false",
                    "manual_wal_flush=false", "block_restart_interval=4", "block_size=4096"], "DB options")
            require(row["events"]["oom"] == row["events"]["oom_kill"] == row["swap"] == 0
                    and 0 < row["peak"] <= 256 << 20, "memory")
            require(row["inventory"] == digest, "SST mismatch")
            log = step["stdout"] + "\n" + step["stderr"]
            actual = read_result(log, total, row["oracle"])
            require(actual == row["data"] and abs(actual["found"] / total - .9) < .002, "result mismatch")
            if audit:
                require(frame_counts(log, name) == row["frames"], "frame counts")
            else:
                require("FRAME_CENSUS" not in log and "frames" not in row, "instrumented time")
            data[name] = row
        for phase in ("", "-audit"):
            a, b = [data[k + phase] for k in READERS]
            require(a["oracle"] == b["oracle"] and a["data"]["worker_hashes"] == b["data"]["worker_hashes"],
                    "unpaired requests")
        c, b = [data[k]["data"] for k in READERS]
        pairs.append(dict(load=load, read=read, first=order[0], ops=c["ops"], hits=c["found"],
                    copy_qps=c["qps"], borrow_qps=b["qps"], qps_ratio=b["qps"]/c["qps"],
                    copy_p99_us=c["p99_us"], borrow_p99_us=b["p99_us"], p99_ratio=b["p99_us"]/c["p99_us"],
                    peak_bytes=rows[1]["peak"], sst_bytes=sum(v["bytes"] for v in records.values()),
                    inventory_sha256=digest))
        x, y = [data[k + "-audit"]["frames"] for k in READERS]
        require(x["total"] == y["total"] and x["bytes"] == y["bytes"], "unmatched mapped frames")
        audits.append(dict(load=load, read=read, warm=CONFIG["records"], ops=800_000,
                       hits=data["borrow-audit"]["data"]["found"], mapped_frames=x["mapped"],
                       frame_bytes=x["bytes"], verified_frames=x["verify"], copy_borrowed=x["borrowed"],
                       candidate_borrowed=y["borrowed"], candidate_bytes=y["borrowed_bytes"]))
    return pairs, audits


def table(rows):
    buf = io.StringIO()
    writer = csv.DictWriter(buf, fieldnames=rows[0], lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
    return buf.getvalue().encode()


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--raw", type=Path, help="formal run.py output")
    p.add_argument("--tests", type=Path, help="test.py tests.json file, required with --raw")
    p.add_argument("--bench", type=Path, help="dbbench/build.py output for locally rebuilt drivers")
    p.add_argument("--out", type=Path, default=HERE)
    a = p.parse_args()
    if bool(a.raw) != bool(a.tests):
        p.error("specify both --raw and --tests to archive a new run")
    if a.raw:
        evidence, tests = collect(a.raw.resolve(), a.tests, a.bench)
    else:
        evidence, tests = (read_json(a.out / f) for f in ("evidence.json", "tests.json"))
    pairs, audits = verify(evidence, tests)
    if a.raw:
        a.out.mkdir(parents=True, exist_ok=True)
        save(a.out / "evidence.json", evidence)
        save(a.out / "tests.json", tests)
    for name, rows in (("pairs.csv", pairs), ("audit.csv", audits)):
        if a.raw:
            (a.out / name).write_bytes(table(rows))
        else:
            require(table(rows) == (a.out / name).read_bytes(), f"changed {name}")
    print("Verified 8 functional tests, 4 uninstrumented pairs, and 4 count-only pairs.")
    for key in ("copy_qps", "borrow_qps", "qps_ratio", "copy_p99_us", "borrow_p99_us", "p99_ratio"):
        vals = [row[key] for row in pairs]
        print(f"{key} median={median(vals):.7g}, range=[{min(vals):.7g}, {max(vals):.7g}]")
    print("Count-only reads including warm-up",
          {k: sum(row[k] for row in audits) for k in ("mapped_frames", "frame_bytes", "verified_frames", "candidate_borrowed", "candidate_bytes")})


if __name__ == "__main__":
    main()

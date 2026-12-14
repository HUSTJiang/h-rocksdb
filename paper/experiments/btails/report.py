"""Offline worker-time bounds for the two registered, compact B studies."""
import argparse
import gzip
import json
from pathlib import Path
from statistics import median
import sys

HERE = Path(__file__).resolve().parent
ARCHIVE = HERE.parent / "targeted"
sys.path.insert(0, str(ARCHIVE))
import check_factorial
from targeted import report as original
from peers.mixed.report import histogram, phase
from peers.run import require, sha


def breakdown(bins):
    """Integer nanosecond lower bound, uncensored upper bound and quantiles."""
    total = sum(n for us, n in bins)
    def rank(permille):
        cumulative = 0
        for us, n in bins:
            cumulative += n
            if cumulative * 1000 >= permille * total:
                require(us < 2000, "quantile in overflow")
                return us
    censored = sum(n for us, n in bins if us == 2000)
    return dict(count=total, p50_us=rank(500), p95_us=rank(950), p99_us=rank(990),
                p99_9_us=rank(999), over_1999_us=censored,
                min_ns=sum(n * max(0, 1000 * (us - 1) + 1) for us, n in bins),
                max_finite_ns=sum(n * 1000 * us for us, n in bins if us < 2000))


def inspect(archive, data, summary):
    plan = data["protocol"]
    workers = plan["settings"]["threads"]
    require(workers == 8, "unexpected concurrency")
    for name, expected in plan["build"]["mixed"]["sources"].items():
        require(sha(HERE.parent / "peers/mixed" / name) == expected, "mixed client source")
    require(len(plan["cells"]) == len(data["data"]) == len(summary), "arm count")
    windows = []
    for c, arm, result in zip(plan["cells"], data["data"], summary):
        if c["workload"] != "B":
            continue
        log = original.client_output(arm["run"].replace(original.banner(c["variant"]), ""), c["engine"])
        n, m, wall, full, overlap, _ = phase(log, "timed", c["ops"])
        r = breakdown(histogram(log, "read", n))
        u = breakdown(histogram(log, "write", m))
        require(result["qps"] == c["ops"] * 1e9 / wall and result["inclusive_qps"] == c["ops"] * 1e9 / full
                and result["p99_us"] == r["p99_us"] and result["update_p99_us"] == u["p99_us"],
                "original rate or percentile mismatch")
        capacity = workers * wall
        require(r["min_ns"] + u["min_ns"] <= capacity, "worker capacity exceeded")
        for a, b in ((r, u), (u, r)):
            upper = capacity - b["min_ns"]
            if not a["over_1999_us"]:
                upper = min(upper, a["max_finite_ns"])
            a["max_ns"] = upper
            require(upper >= a["min_ns"], "inverted bounds")
        windows.append(dict(study=archive, load=c["load"], read=c["read"], variant=c["variant"],
                            operations=c["ops"], wall_ns=wall, drain_ns=full-wall, worker_ns=capacity,
                            overlap_reads=overlap,
                            **{"read_" + k: v for k, v in r.items()},
                            **{"update_" + k: v for k, v in u.items()},
                            residual_min_ns=max(0, capacity-r["max_ns"]-u["max_ns"]),
                            residual_max_ns=capacity-r["min_ns"]-u["min_ns"]))
    return windows


def comparisons(windows):
    index = {(r["study"], r["load"], r["read"], r["variant"]): r for r in windows}
    require(len(index) == len(windows), "duplicate")
    for w in windows:
        if w["variant"] in ("remix", "disco"):
            continue
        for peer in ("remix", "disco"):
            other = index[w["study"], w["load"], w["read"], peer]
            require(w["operations"] == other["operations"], "unmatched operations")
            capacity, target = w["worker_ns"], other["worker_ns"]
            read_floor = w["read_min_ns"]
            fixed_floor = capacity - w["update_max_ns"]
            require(read_floor <= fixed_floor, "inverted budget")
            count = w["update_over_1999_us"]
            tail_needed = max(0, capacity - target - w["update_max_finite_ns"])
            tail_mean_ns = max(1999001, tail_needed / count) if count else None
            yield dict(study=w["study"], load=w["load"], read=w["read"], variant=w["variant"], peer=peer,
                       route_over_peer=target / capacity, reduction_needed=max(0, 1 - target / capacity),
                       read_share_floor=read_floor / capacity,
                       update_share_floor=w["update_min_ns"] / capacity,
                       update_share_ceiling=w["update_max_ns"] / capacity,
                       peer_worker_ns=target, unchanged_read_floor_ns=read_floor,
                       fixed_residual_floor_ns=fixed_floor,
                       impossible_unchanged_reads=int(read_floor > target),
                       impossible_fixed_residual=int(fixed_floor > target),
                       required_censored_mean_ns=tail_mean_ns,
                       required_read_cut_floor=max(0, 1 - target / read_floor))


def calculate():
    windows = []
    for study, checker in (("evidence", original), ("factorial", check_factorial)):
        with gzip.open(ARCHIVE / (study + ".json.gz"), "rt") as reader:
            data = json.load(reader)
        summary, pairs = checker.summarize(data)
        prefix = "" if study == "evidence" else "factorial_"
        for name, rows in (("windows", summary), ("pairs", pairs)):
            require(original.table(rows) == (ARCHIVE / (prefix + name + ".csv")).read_text(),
                    "original table " + prefix + name)
        windows.extend(inspect(study, data, summary))
    rows = list(comparisons(windows))
    require(len(windows) == 44 and len(rows) == 56, "study dimensions")
    return windows, rows


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--write", action="store_true")
    args = parser.parse_args()
    windows, pairs = calculate()
    for name, rows in (("windows.csv", windows), ("bounds.csv", pairs)):
        data = original.table(rows).encode()
        if args.write:
            (HERE / name).write_bytes(data)
        else:
            require((HERE / name).read_bytes() == data, "stored " + name)
    print("Verified 44 compact B windows, 88 histograms and 56 paired tests.")
    for study, arm, peer in sorted({(r["study"], r["variant"], r["peer"]) for r in pairs}):
        g = [p for p in pairs if (p["study"], p["variant"], p["peer"]) == (study, arm, peer)]
        require(len(g) == 4, "replication")
        print(study, arm, peer, "unchanged reads", sum(p["impossible_unchanged_reads"] for p in g),
              "fixed residual", sum(p["impossible_fixed_residual"] for p in g),
              "median minimum read-time reduction", f"{100 * median(p['required_read_cut_floor'] for p in g):.1f}%")


if __name__ == "__main__":
    main()

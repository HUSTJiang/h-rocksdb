"""Replay the small-record YCSB measurements with matched requests and independently rebuilt databases."""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess
import sys


HERE = Path(__file__).resolve().parent


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binaries", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--mix", choices=["A", "B", "C"])
    parser.add_argument("--read-seed", type=int)
    args = parser.parse_args()
    raw = json.loads((HERE / "fixtures.json").read_text())
    selected = [cfg for cfg in raw if (not args.mix or cfg["tests"][0][0] == args.mix)
                and (args.read_seed is None or cfg["tests"][0][3] == args.read_seed)]
    if not selected:
        parser.error("No archived pair matches the selected mix and read seed")
    folder = args.out.resolve()
    folder.mkdir(parents=True, exist_ok=False)
    pairs = {}
    for original in selected:
        binary = (args.binaries / original["binary"]).resolve()
        with binary.open("rb") as stream:
            actual = hashlib.file_digest(stream, "sha256").hexdigest()
        dest = folder / original["id"]
        cfg = dict(original, out=str(dest), binary=str(binary), sha256=actual,
                   measured_sha256=original["sha256"])
        subprocess.run(["systemd-run", "--user", "--scope", "--quiet", "-p", "MemoryMax=256M",
                        "-p", "MemorySwapMax=0", "taskset", "-c", "0-15", sys.executable,
                        HERE / "scope.py", json.dumps(cfg)], check=True)
        row, = json.loads((dest / "results.json").read_text())
        key = row["phase"], cfg["load"], row["seed"]
        pairs.setdefault(key, {})[cfg["engine"]] = row
    summary = []
    for (mix, load, seed), records in pairs.items():
        route, upstream = records["route"], records["upstream"]
        for key in ("threads", "read", "update", "fixture", "workers", "ops", "trace"):
            if route[key] != upstream[key]:
                raise ValueError(f"Unmatched {key} for {mix}, {load}, {seed}")
        summary.append(dict(workload=mix, load=load, read=seed, route_qps=route["qps"],
                            upstream_qps=upstream["qps"], ratio=route["qps"] / upstream["qps"]))
    (folder / "paired.json").write_text(json.dumps(summary, indent=2) + "\n")


if __name__ == "__main__":
    main()

"""Reconstruct each distinct D/E/F transaction sequence and its final fields."""
import argparse
from pathlib import Path
import subprocess
import tempfile

from suite import CONFIG, OPS, SEEDS, sha, spec, write

HERE = Path(__file__).resolve().parent


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("peers", type=Path)
    parser.add_argument("out", type=Path)
    args = parser.parse_args()
    obj = args.peers / "core_workload.o"
    with tempfile.TemporaryDirectory() as tmp:
        binary = Path(tmp) / "replay"
        subprocess.run(["g++", "-O3", "-march=native", "-std=c++17", "-pthread", "-I", args.peers,
                        HERE / "replay.cc", obj, "-o", binary], check=True)
        data = dict(sources={p: sha(HERE / p) for p in ("replay.cc", "replay.py")},
                    generator_sha256=sha(obj), traces={})
        for workload, ops in OPS.items():
            for load, read in SEEDS:
                tag = f"{workload}-{load}"
                cmd = [binary, spec(workload), CONFIG["records"], load, read, ops, workload]
                raw = subprocess.check_output(list(map(str, cmd)), text=True)
                data["traces"][tag] = {k: int(v) for k, v in (s.split("=") for s in raw.split())}
                print(tag, raw.strip(), flush=True)
        write(args.out, data)


if __name__ == "__main__":
    main()

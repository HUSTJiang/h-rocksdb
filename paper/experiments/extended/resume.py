"""Resume a registered D/E/F plan between two databases after the driver exited."""
import argparse
from datetime import datetime
from pathlib import Path
import subprocess
import sys

import report as r
from suite import sha

HERE = Path(__file__).resolve().parent


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("peers", type=Path)
    parser.add_argument("binaries", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--lock", type=Path, required=True)
    args = parser.parse_args()
    peers, binaries, out = (p.resolve() for p in (args.peers, args.binaries, args.output))
    plan = r.read(out / "protocol.json")
    replay = r.read(HERE / "replay.json")
    r.check_protocol(plan, replay)
    r.require(plan["build"] == r.read(binaries / "extended.json"), "binary manifest")
    n = 0
    for cell in plan["cells"]:
        root = out / cell["tag"]
        if root.exists():
            r.require((root / "complete.json").is_file(), f"partial or active cell {root}")
            r.require(n == plan["cells"].index(cell), "out of order")
            r.window(r.collect_arm(root), cell, replay["traces"][f"{cell['workload']}-{cell['load']}"])
            n += 1
    print("Verified completed prefix", n, "plan SHA-256", sha(out / "protocol.json"), flush=True)
    for i, cell in enumerate(plan["cells"][n:], start=n):
        print(datetime.now().isoformat(), cell["tag"], flush=True)
        subprocess.run(["flock", args.lock, "systemd-run", "--user", "--quiet", "--scope",
                        "-p", "MemoryMax=256M", "-p", "MemorySwapMax=0",
                        "taskset", "-c", plan["settings"]["cpus"], sys.executable, "-B",
                        HERE / "suite.py", peers, binaries, out, "--lock", args.lock,
                        "--cell", str(i)], check=True)


if __name__ == "__main__":
    main()

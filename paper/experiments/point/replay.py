"""Replay fixtures from the measured manifest with the supplied benchmark binaries."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import struct
import subprocess
import sys

HERE = Path(__file__).resolve().parent


def run_fixture(spec, binaries, target):
    relative = Path("/proc/self/cgroup").read_text().strip().split("::")[1]
    group = Path("/sys/fs/cgroup") / relative.lstrip("/")
    assert (group / "memory.max").read_text().strip() == str(256 * 2**20)
    assert (group / "memory.swap.max").read_text().strip() == "0"
    assert os.sched_getaffinity(0) == set(range(16))
    target.mkdir()
    binary = binaries / spec["binary"]
    with binary.open("rb") as f:
        digest = hashlib.file_digest(f, "sha256").hexdigest()
    (target / "binary.sha256").write_text(digest + "\n")
    immutable = None
    for step in spec["steps"]:
        database = str(target / "db")
        argv = [arg.replace("{db}", database) for arg in step["args"]]
        command = ["taskset", "-c", step["cpus"], binary, *argv]
        log = target / (step["name"] + ".log")
        with log.open("x") as output:
            subprocess.run(command, env=os.environ | spec["environment"], stdout=output,
                           stderr=subprocess.STDOUT, check=True)
        result = log.read_text()
        for phrase in step["expected"]:
            if phrase not in result:
                raise ValueError(f"{log}: expected {phrase!r}")
        if "native_audit" in step:
            threads, per_thread = step["native_audit"]
            audit = re.findall(r"point_audit tid=(\d+) found=(\d+) reads=(\d+) bytes=(\d+)", result)
            assert sorted(tuple(map(int, row)) for row in audit) == [
                (i, per_thread, per_thread, 112 * per_thread) for i in range(threads)]
        if spec.get("stable_data"):
            inventory = {}
            for file in (target / "db").iterdir():
                if file.suffix in {".sst", ".btx", ".remix", ".ver"}:
                    with file.open("rb") as source:
                        inventory[file.name] = hashlib.file_digest(source, "sha256").hexdigest()
            assert inventory and (immutable is None or immutable == inventory)
            immutable = inventory
        if spec["binary"] in {"remix_get", "disco_get", "disco_bloom_get"}:
            remix = spec["binary"] == "remix_get"
            if remix:
                assert "registry=remixdb fs=bt suffix=.remix tags=1 dbits=0" in result
            indexes = list((target / "db").glob("*.remix"))
            assert indexes
            for index in indexes:
                with index.open("rb") as stream:
                    stream.seek(-288, 2)
                    runs, keys, first, klen, last, llen, tags, dbits = struct.unpack("<6I2B", stream.read(26))
                assert 0 < runs <= 16 and runs == int(index.stem) % 100 and keys
                assert first + 32 == last and klen == llen == 32 and (tags, dbits) == (1, int(not remix))
            if not remix:
                tables = list((target / "db").glob("*.btx"))
                assert tables
                for table in tables:
                    with table.open("rb") as source:
                        source.seek(-28, 2)
                        _, _, _, keys, _, bloom, leaf_bloom = struct.unpack("<7I", source.read(28))
                    assert keys and leaf_bloom == 0 and bool(bloom) == (spec["binary"] == "disco_bloom_get")
    assert "oom_kill 0" in (group / "memory.events").read_text().splitlines()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("suite", choices=["native", "screen", "formal", "remix-screen", "remix-formal",
                        "disco-screen", "disco-formal", "disco-bloom"])
    parser.add_argument("binaries", type=Path, help="Directory of named executables from README")
    parser.add_argument("output", type=Path, help="New output directory")
    parser.add_argument("--fixture", help="Select a single fixture by its manifest tag")
    parser.add_argument("--in-scope", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args()
    manifest_file = "disco-fixtures.json" if args.suite.startswith("disco-") else "fixtures.json"
    manifest = json.loads((HERE / manifest_file).read_text())
    fixtures = [s for s in manifest[args.suite] if not args.fixture or s["tag"] == args.fixture]
    if not fixtures:
        parser.error("The selected fixture is absent from this suite.")
    binaries = args.binaries.resolve()
    target = args.output.resolve()
    if args.in_scope:
        assert len(fixtures) == 1
        run_fixture(fixtures[0], binaries, target / fixtures[0]["tag"])
        return
    target.mkdir()
    for s in fixtures:
        print(s["tag"], flush=True)
        subprocess.run(["systemd-run", "--user", "--scope", "--quiet",
                        "-p", "MemoryMax=256M", "-p", "MemorySwapMax=0",
                        "taskset", "-c", "0-15", sys.executable, __file__, args.suite,
                        binaries, target, "--in-scope", "--fixture", s["tag"]], check=True)


if __name__ == "__main__":
    main()

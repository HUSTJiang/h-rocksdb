"""Stage the original locality clients against the two identified engine archives."""
import argparse
import hashlib
import json
from pathlib import Path
import shutil
import subprocess
import sys


HERE = Path(__file__).resolve().parent
SCALE = "route-e3-scale-dec01"
ENCODING = "route-e3-encoding"
UPSTREAM = "route-baselines/rocksdb-8.1.1-6a436150"


def read(path):
    return json.loads(path.read_text())


def check_hash(path, expected):
    with path.open("rb") as stream:
        actual = hashlib.file_digest(stream, "sha256").hexdigest()
    if actual != expected:
        raise ValueError(f"{path} has SHA-256 {actual}, expected {expected}")


def check_engines(build, source_built):
    archive = read(HERE / "provenance/route_archive.json")
    recorded = read(HERE / "key_encoding/provenance.json")["le"]["binaries"]
    tree = build / "route-paper-worktree"
    head = (subprocess.check_output(["git", "-C", tree, "rev-parse", "HEAD"], text=True).strip()
            if (tree / ".git").exists() else None)
    checker = HERE.parent / "engine/prepare.py"
    if head != archive["baseline_commit"]:
        if not source_built:
            raise ValueError(f"Unexpected RouteLSM source revision {head}")
        subprocess.run([sys.executable, checker, tree], check=True)
    for name, digest in read(HERE / "provenance/patched_source_sha256.json").items():
        check_hash(tree / name, digest)
    if source_built:
        source = build / UPSTREAM / "src"
        subprocess.run([sys.executable, checker, source, "--upstream"], check=True)
    libs = {"route": build / "route-restart-candidate/librocksdb.a",
            "upstream": build / UPSTREAM / "build/librocksdb.a"}
    hashes = {}
    for engine, path in libs.items():
        with path.open("rb") as stream:
            hashes[engine] = hashlib.file_digest(stream, "sha256").hexdigest()
        if not source_built and hashes[engine] != recorded[engine]["lib"]:
            raise ValueError(f"Unexpected frozen {engine} library: {hashes[engine]}")
    if not (build / UPSTREAM / "src/include/rocksdb/db.h").is_file():
        raise FileNotFoundError("Missing RocksDB 8.1.1 headers")
    return hashes


def measured_clients():
    for size, item in read(HERE / "working_set/provenance.json").items():
        for engine, digest in item["binaries"].items():
            yield Path(SCALE) / (engine + size), digest
    for kind, item in read(HERE / "key_encoding/provenance.json").items():
        for engine, values in item["binaries"].items():
            yield Path(ENCODING) / "bin" / kind / (engine + "80"), values["binary"]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("destination", type=Path, help="A new directory for drivers and measurements")
    parser.add_argument("--repo", type=Path, default=HERE.parents[2],
                        help="Storage repository containing the frozen build/ artifacts")
    parser.add_argument("--rebuild-clients", action="store_true",
                        help="Compile and relink clients instead of reusing the identified executables")
    parser.add_argument("--source-built-libraries", action="store_true",
                        help="Use freshly compiled libraries at the documented source revisions and relink clients")
    args = parser.parse_args()
    build = args.repo.resolve() / "build"
    hashes = check_engines(build, args.source_built_libraries)
    relink = args.rebuild_clients or args.source_built_libraries
    if not relink:
        for path, digest in measured_clients():
            check_hash(build / path, digest)
    target = args.destination.resolve()
    target.mkdir(parents=True, exist_ok=False)
    (target / "linked_libraries.json").write_text(json.dumps(hashes, indent=2) + "\n")
    for src, dst in (("working_set", SCALE), ("key_encoding", ENCODING)):
        loc = target / dst
        loc.mkdir()
        for name in ("adapter.h", "rocks_adapter.cc", "scale_client.cc", "build.py", "run.py",
                     "provenance.json"):
            shutil.copyfile(HERE / src / name, loc / name)
    shutil.copyfile(HERE / "key_encoding/scale_scope.py", target / ENCODING / "scale_scope.py")
    (target / "route-dec12").mkdir()
    shutil.copyfile(HERE / "working_set/boundary.py", target / "route-dec12/boundary.py")
    if relink:
        for name in ("route-paper-worktree", "route-restart-candidate", UPSTREAM):
            link = target / name
            link.parent.mkdir(parents=True, exist_ok=True)
            link.symlink_to(build / name, target_is_directory=True)
        record = target / "route-e1-path-pilot/build.json"
        record.parent.mkdir()
        args0 = [arg.replace("{ROUTE_HEADERS}", str(target / "route-paper-worktree"))
                 for arg in read(HERE / "provenance/adapter_flags.json")]
        record.write_text(json.dumps({"compile": [*args0, "-o"]}, indent=2) + "\n")
        for name in (SCALE, ENCODING):
            subprocess.run([sys.executable, target / name / "build.py"], check=True)
        matching = []
        for path, digest in measured_clients():
            with (target / path).open("rb") as stream:
                actual = hashlib.file_digest(stream, "sha256").hexdigest()
            matching.append(actual == digest)
        print(f"Rebuilt executables matching original SHA-256: {sum(matching)}/{len(matching)}")
    else:
        for path, _ in measured_clients():
            (target / path).parent.mkdir(parents=True, exist_ok=True)
            (target / path).symlink_to(build / path)
    print(f"Staged clients and drivers in {target}")


if __name__ == "__main__":
    main()

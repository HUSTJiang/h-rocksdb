"""Recover the measured RouteLSM sources from a public RocksDB 8.1.1 release archive."""
import argparse
import gzip
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tarfile
import tempfile


HERE = Path(__file__).resolve().parent
SOURCE = json.loads((HERE / "source.json").read_text())
BASE_ARCHIVE = "ab1eb00afb11535a765034ceb4e311ea53b82f2549d28985035ad7ae86d8af84"


def sha(path):
    with path.open("rb") as fd:
        return hashlib.file_digest(fd, "sha256").hexdigest()


def verify(tree, upstream=False, original_reader=False):
    expected_files = SOURCE["build_input_sha256"].copy()
    if upstream:
        for name, versions in SOURCE["changed"].items():
            expected_files[name] = versions["base"]
    else:
        expected_files.update({name: None for name, v in SOURCE["changed"].items() if v["frozen"] is None})
        if original_reader:
            expected_files.update({n: SOURCE["changed"][n]["frozen"] for n in SOURCE["restart_overlay"]})
    verified = 0
    for name, expected in expected_files.items():
        if expected is None:
            if (tree / name).exists():
                raise ValueError(f"Unexpected source file: {name}")
            continue
        if sha(tree / name) != expected:
            raise ValueError(f"Source digest mismatch: {name}")
        verified += 1
    print(f"Verified {verified} source and build inputs in {tree}")


def prepare(archive, destination, original_reader=False):
    if destination.exists() or not destination.parent.is_dir():
        raise ValueError("Specify a new directory under an existing parent")
    if sha(archive) != BASE_ARCHIVE:
        raise ValueError("The input archive differs from the recorded public release")
    overlays = [gzip.decompress((HERE / "routelsm.patch.gz").read_bytes())]
    if not original_reader:
        overlays.append((HERE.parent / "locality/provenance/restart_interval.patch").read_bytes())
    if hashlib.sha256(overlays[0]).hexdigest() != SOURCE["patch_sha256"]:
        raise ValueError("RouteLSM source patch digest mismatch")
    with tempfile.TemporaryDirectory(dir=destination.parent) as work:
        with tarfile.open(archive, "r:gz") as tar:
            tar.extractall(work, filter="data")
        tree = Path(work) / ("rocksdb-" + SOURCE["public_commit"])
        env = dict(os.environ, GIT_CEILING_DIRECTORIES=str(Path(work).resolve()))
        for patch in overlays:
            subprocess.run(["git", "-C", tree, "apply", "--whitespace=nowarn", "-"],
                           input=patch, check=True, env=env)
        verify(tree, original_reader=original_reader)
        tree.rename(destination)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("tree", type=Path, help="New source directory, or an existing tree to verify")
    parser.add_argument("--archive", type=Path, help="Public RocksDB release tarball to expand and patch")
    version = parser.add_mutually_exclusive_group()
    version.add_argument("--upstream", action="store_true", help="Verify the original upstream source tree")
    version.add_argument("--original-reader", action="store_true", help="Use the RouteLSM source preceding the writer-option change")
    args = parser.parse_args()
    if args.archive and args.upstream:
        parser.error("Use --upstream to verify an existing public tree")
    if args.archive:
        prepare(args.archive, args.tree.resolve(), args.original_reader)
    else:
        verify(args.tree.resolve(), args.upstream, args.original_reader)

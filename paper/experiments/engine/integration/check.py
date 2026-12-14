"""Verify integration tests or recover their separate engine tree from RocksDB 8.1.1."""
import argparse
import gzip
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
import prepare

INFO = json.loads((HERE / "inputs.json").read_bytes())
SOURCES = prepare.SOURCE
SUITES = ("route_read_index_test", "epoch_new_path_test", "epoch_delta_integration_test")
COUNTS = {"release": (57, 110, 2), "debug": (59, 118, 2, 6)}
BLOOM_CASES = {
    "PrefixAndWholeKeyShareOnlyIdenticalInput",
    "PointAndPrefixReadsWithSharedFilter",
}

READ_CASES = {
    "SuffixKeepsNewerOwnersAndFirstOutputAliases",
    "SuffixErasesSlotsAndStashOnlyInCleanImages",
    "UnprovenSuffixCannotEraseAPrecedingAlias",
    "RecycledSourceCodesKeepCleanMissesAndPinnedImagesValid",
}
CASES = {
    "MissingPointCountedOnceAcrossBottomBounds",
    "VersionedHashLookupSurvivesHeadReplacement",
    "VersionedHashFrozenCursorPreservesTiedPosition",
    "VersionedHashOrderAtPartitionBoundaries",
    "VersionedHashMutableCursorRetainsCapturedRows",
    "UnboundedScanPreservesOverlappingVersionsAndSeeks",
    "ProvenClassCollisionContinuesAfterItsOwner",
    "VersionedHashFactoryRejectsIncompatibleOptions",
    "VersionedHashFlushPreservesHistories",
    "SnapshotRangeInMemtableCoversFlushedPoint",
    "WalRecoveryPreservesEveryFlushInReplayOrder",
    "WalRecoveryPreservesEveryFlushAcrossOpenFailure",
    "OrderedBoundariesMatchPhysicalRangesAndReopen",
    "OrderedBoundariesValidateInputsAndOrdinalKeys",
    "LazyBottomKeepsMemtableRangeSlot",
}


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def check():
    require(INFO["relative_to"] == SOURCES["paper_commit"], "different overlay base")
    patch = gzip.decompress((HERE / "integration.patch.gz").read_bytes())
    require(hashlib.sha256(patch).hexdigest() == INFO["patch_sha256"], "patch checksum")
    names = re.findall(rb"^diff --git a/(\S+) b/\1$", patch, re.M)
    require(len(names) == len(INFO["files"]) and {n.decode() for n in names} ==
            set(INFO["files"]), "patch inventory")
    tests = HERE / "tests.json.gz"
    require(prepare.sha(tests) == INFO["logs_sha256"], "test log checksum")
    logs = json.loads(gzip.decompress(tests.read_bytes()))
    require("NotFound" in logs["regression-before.log"] and
            "WalRecoveryPreservesEveryFlushInReplayOrder" in logs["regression-before.log"],
            "missing original recovery failure")
    require("range_tombstone_iters_.size() == children_.size()" in logs["slot-red.log"],
            "missing original iterator failure")
    before = logs["owner-before.log"]
    require(before.count("attempts\n    Which is: 6") == 6 and
            before.count("[ RUN      ] EpochNewPathTest.ProvenClassCollisionContinuesAfterItsOwner") == 3,
            "original collision counts")
    second = HERE / "reconstructed.json.gz"
    require(prepare.sha(second) == INFO["reconstructed_logs_sha256"], "second run checksum")
    replay = json.loads(gzip.decompress(second.read_bytes()))
    require(len(replay) == sum(map(len, COUNTS.values())), "reconstruction suite coverage")
    require(check_suites(logs, "checkout") == check_suites(replay, "reconstruction"),
            "reconstruction ran different tests")
    return patch


def check_suites(logs, origin):
    cases = {}
    for mode, counts in COUNTS.items():
        suites = SUITES + (("db_memtable_test",) if mode == "debug" else ())
        for suite, n in zip(suites, counts, strict=True):
            s = logs[f"{mode}-check-{suite}.log"]
            ran = re.findall(r"^\[ RUN +\] (\S+)", s, re.M)
            passed = re.findall(r"^\[ +OK \] (\S+)", s, re.M)
            if (mode, suite) == ("debug", "epoch_new_path_test"):
                worker = "EpochNewPathTest.ReadSourceCrashWorker"
                require(ran.count(worker) == 6 and
                        s.count("Google Test filter = " + worker) == 5, "crash children")
                # The five deliberately terminated subprocesses emit RUN without OK.
                ran = [v for i, v in enumerate(ran) if v != worker or i == ran.index(worker)]
            require(len(set(ran)) == len(ran) == n and ran == passed and
                    f"[  PASSED  ] {n} tests." in s and "FAILED" not in s, (mode, suite))
            if suite == "route_read_index_test":
                require(READ_CASES <= {k.split(".")[-1] for k in ran}, "projection coverage")
            if suite == "epoch_new_path_test":
                require(CASES <= {k.split(".")[-1] for k in ran}, "regression coverage")
            if suite == "db_memtable_test":
                require(BLOOM_CASES <= {k.split(".")[-1] for k in ran}, "Bloom coverage")
            cases[mode, suite] = passed
        print(origin, mode, sum(counts), "passed")
    return cases


def verify(tree):
    files = SOURCES["build_input_sha256"].copy()
    for name in SOURCES["restart_overlay"]:
        files[name] = SOURCES["changed"][name]["frozen"]
    for name, change in SOURCES["changed"].items():
        if change["frozen"] is None:
            files[name] = None
    files.update(INFO["files"])
    for name, digest in files.items():
        f = tree / name
        require(not f.exists() if digest is None else prepare.sha(f) == digest, name)
    print("Verified", sum(d is not None for d in files.values()), "integration inputs")


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--tree", type=Path, help="Existing tree to verify, or a new path with --archive")
    p.add_argument("--archive", type=Path, help="Expand the recorded stock RocksDB release")
    args = p.parse_args()
    patch = check()
    if args.archive:
        if not args.tree or args.tree.exists():
            p.error("Use --tree with a new destination")
        with tempfile.TemporaryDirectory(dir=args.tree.resolve().parent) as tmp:
            project = Path(tmp) / "integration"
            prepare.prepare(args.archive, project, original_reader=True)
            subprocess.run(["git", "-C", project, "apply", "--whitespace=nowarn", "-"],
                           input=patch, check=True,
                           env=dict(os.environ, GIT_CEILING_DIRECTORIES=str(Path(tmp).resolve())))
            verify(project)
            project.rename(args.tree.resolve())
    elif args.tree:
        verify(args.tree)


if __name__ == "__main__":
    main()

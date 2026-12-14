"""Check the archived failures and the fixed results offline using a second oracle."""
import argparse
from functools import lru_cache
import gzip
import json
from pathlib import Path
import re

from run import ARMS, ENV, EX, HERE, OBJ, PROFILES, REVISIONS, inputs, require, sha


def model():
    """Yield visible revisions, snapshot ordinals, and stale keys in the unfixed oracle."""
    initial = {i: 0 for i in range(256) if i != 13}
    versions = initial | {63: 64}
    pure = {k: v for k, v in versions.items()
            if k not in {0, 255} and not 32 <= k < 64 and not 160 <= k < 191}
    first = {k: v for k, v in pure.items() if not 48 <= k <= 128}
    first.update({32: 70, 64: 71, 159: 72})
    last = {k: v for k, v in first.items() if not 208 <= k < 224}
    last.update({63: 73, 220: 74, 255: 75})
    inserted = {0: 80, 32: 81, 96: 82, 255: 83}
    for phase in ("active", "immutable", "flushed"):
        yield phase+"-versions", [initial, versions, versions], {}
    for phase in ("active", "immutable", "flushed"):
        stale = {k: versions[k] for k in versions.keys()-pure.keys()}
        yield "range-only-"+phase, [initial, versions, pure, pure], {} if phase == "flushed" else stale
    for phase in ("active", "immutable", "flushed"):
        stale = {k: 0 for k in range(65, 128)}
        yield "mixed-"+phase, [initial, versions, pure, first, last], {} if phase == "flushed" else stale
    yield "reopen", [last], {}
    yield "empty-latest", [last, {}], {}
    yield "after-reinsert", [last, inserted], {}
    yield "final-reopen", [inserted], {}


@lru_cache(None)
def expected(mode, broken):
    columns = 1 if mode == "default" else 2
    counts = dict(opens=3, puts=330*columns, deletes=2*columns, ranges=9*columns,
                  snapshots=5, flushes=5*columns, epoch_flushes=5 if mode == "mixed" else 0,
                  range_only=2*columns, pinned=columns, frozen=3*columns)
    digest = 1469598103934665603
    errors = []
    views = old = rows = 0
    for stage, revisions, stale in model():
        for index, visible in enumerate(revisions):
            for cf in range(columns):
                views += 1
                old += index < len(revisions)-1
                rows += len(visible)
                if stage == "range-only-flushed" and index == 2:
                    rows += len(visible)  # pinned traversal
                recover = stale if broken and cf == 1 and index == len(revisions)-2 else {}
                actual = visible | recover
                for method in ("Get", "MultiGet"):
                    for k in range(257):
                        if k in recover:
                            errors.append(f"{method} mixed {stage} snapshot-{index} index key={k}"
                                          " expected=missing actual=OK bytes=80")
                        digest = ((digest ^ (2*k + (k in actual))) * 1099511628211) % (1 << 64)
                        if k in actual:
                            seed = k*31+actual[k]*7+cf*41
                            for i in range(80):
                                byte = (seed+19*i) & 255
                                digest = ((digest ^ byte) * 1099511628211) % (1 << 64)
    counts.update(gets=257*views, old_gets=257*old, scans=(views+columns)*2, rows=2*rows,
                  seeks=(views+columns)*76, batches=views, batch_keys=257*views, digest=digest,
                  get_errors=len(errors)//2, batch_errors=len(errors)//2)
    return counts, errors


def check_record(record, mode, broken):
    want, failures = expected(mode, broken)
    require(record["status"] == (3 if broken else 0), "unexpected exit")
    fields = record["stdout"].split()
    got = {k: int(v) for k, v in (pair.split("=") for pair in fields)}
    require(len(fields) == len(want) and got == want, f"counts or digest {got} vs {want}")
    log = record["stderr"]
    if mode == "mixed":
        header = ("E2 index=RouteReadTable mmap=1 bloom_native=10 cache_mib=0 wb_mib=4 wal=1 sync=0\n"
                  "trial=both block=1024 restart=4 bloom=1 pipe=0\npolicy=hash concurrent=0 yield=100\n"
                  "representation=HashLinkListRepFactory whole_transform=1\n")
        require(log.count(header) == 3, "adapter configuration or reopen count")
        log = log.replace(header, "")
    require(log.splitlines() == failures, "wrong keys, phases, or unexpected diagnostics")
    return got


def verify(data, registration=None):
    require(data["inputs"] == inputs() and data["env"] == ENV, "changed inputs")
    require(data["baseline"] == "f31cb6c1bb335a772f1ff25fb133deb66c751995", "baseline")
    meta = data["manifest"]
    if registration:
        require(meta == json.loads(registration.read_text())["binaries"], "benchmark registration")
    require(meta["parent"]["flags"] == json.loads((EX/"ycsb/compiler.json").read_text())["compile"],
            "compiler flags")
    require(meta["patch"] == sha(HERE.parent/"flush.patch") and
            meta["parent"]["patch"] == sha(HERE.parents[1]/"ordered.patch"), "candidate patches")
    require(set(meta["arms"]) == set(ARMS), "benchmark arms")
    rebuilt = data["compiled"]
    require(rebuilt["unchanged"]["source"] == data["source"] != rebuilt["fixed"]["source"],
            "frozen source and fix")
    require(rebuilt["unchanged"]["obj"] != rebuilt["fixed"]["obj"], "identical rebuilds")
    original = set()
    variants = data["variants"]
    require(set(variants) == {a+"/"+r for a in ARMS for r in REVISIONS}, "factor combinations")
    for name in ARMS:
        arm = meta["arms"][name]
        rep, branch = name.split("_")
        require(arm["rep"] == rep and arm["branch"] == branch, "variant mapping")
        for revision in REVISIONS:
            record = variants[name+"/"+revision]
            members = record["members"]
            require(members["flush_job.cc.o"] == meta["branches"][branch]["obj"] and
                    members["hash_linklist_rep.cc.o"] == meta["parent"]["arms"][rep]["obj"],
                    "representation or flush object")
            if revision == "original":
                original.add(members[OBJ])
                require(record["library"] == arm["library"], "benchmark archive")
            else:
                require(members[OBJ] == rebuilt[revision]["obj"], "rebuilt engine")
            require(set(record["db"]) == set(PROFILES), "profiles")
            for mode in PROFILES:
                check_record(record["db"][mode], mode, mode == "mixed" and revision != "fixed")
        print(f"{name}  original and clean rebuild reproduced 256 stale keys per API."
              " Fixed version passed all three profiles.")
    require(len(original) == 1, "original epoch object")
    for key in ("library", "executable"):
        digests = {v[key] for v in variants.values()}
        require(all(re.fullmatch("[0-9a-f]{64}", h) for h in digests), "digest format")
        # An exact rebuild may reproduce historical bytes. Distinct arms must still be different.
        for revision in REVISIONS:
            require(len({variants[a+"/"+revision][key] for a in ARMS}) == 4, "identical arms")
    print("Verified 36 database histories, including eight expected counterexamples.")


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--archive", type=Path, default=HERE/"results.json.gz")
    p.add_argument("--registration", type=Path)
    args = p.parse_args()
    verify(json.loads(gzip.decompress(args.archive.read_bytes())), args.registration)

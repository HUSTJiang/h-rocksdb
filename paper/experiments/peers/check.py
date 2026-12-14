"""Check the packaged sources, data and rejection of unpaired worker streams."""
import argparse
import csv
from hashlib import sha256
import importlib.util
import io
import json
from pathlib import Path
import re
import sys

import report
from run import ENGINES, HERE, SEEDS, require, sha


def check_tables(root, summarizer, evidence):
    windows, pairs = summarizer(evidence)
    for filename, rows in (("windows.csv", windows), ("pairs.csv", pairs)):
        text = io.StringIO()
        w = csv.DictWriter(text, fieldnames=list(rows[0]), lineterminator="\n")
        w.writeheader()
        w.writerows(rows)
        require(text.getvalue().encode() == (root / filename).read_bytes(), filename)


def check_rejection(summarizer, evidence):
    # Corrupt one digest but recompute the log hash. Pairing itself must fail.
    arm = evidence["data"][1]
    pattern = r"^(timed worker=0 .*?digest=)(\d+)"
    corrupted, n = re.subn(pattern, lambda m: m[1] + str(int(m[2]) ^ 1), arm["run"], flags=re.M)
    require(n == 1, "worker zero digest")
    arm["run"] = corrupted
    arm["metadata"]["run"]["log_sha256"] = sha256(corrupted.encode()).hexdigest()
    try:
        summarizer(evidence)
    except ValueError as error:
        require("worker" in str(error), "unexpected failure on altered worker digest")
        return
    raise ValueError("unpaired worker accepted")


def check_diagnostics(root, plan, mixed_report):
    diagnostic = json.loads((root / "diagnostics.json").read_text())
    first = diagnostic["protocol"]
    require(first["cells"] == plan["cells"] and first["settings"] == plan["settings"],
            "replay schedule")
    require(first["build"]["sources"]["client.cc"] != plan["build"]["sources"]["client.cc"],
            "expected a corrected client")
    attempts = diagnostic["attempts"]
    require([a["cell"] for a in attempts] == plan["cells"][:5], "first attempt")
    for i, a in enumerate(attempts):
        for step in ("load", "run"):
            meta = a["statuses"][step]
            expected = -15 if i == 4 and step == "run" else 0
            require(meta["status"] == expected and
                    sha256(a["logs"][step].encode()).hexdigest() == meta["log_sha256"],
                    "interrupted batch status")
    streams = {mixed_report.phase(a["logs"]["run"], "timed", a["cell"]["ops"])[-1]
               for a in attempts[:4]}
    require(len(streams) == 1, "superseded B stream")
    preflight = diagnostic["corrected_preflight"]
    require(preflight["protocol"]["build"] == plan["build"], "preflight build mismatch")
    trial, = preflight["data"]
    require((trial["cell"]["load"], trial["cell"]["read"]) == (46, 47) and
            trial["metadata"]["run"]["status"] == 0 and "verified=1000000" in trial["run"],
            "full-size A preflight")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--c-only", action="store_true")
    args = parser.parse_args()
    compact = json.loads((HERE / "evidence.json").read_text())
    protocol = compact["protocol"]
    require(sha(HERE / "run.py") == protocol["runner_sha256"], "C runner changed")
    for source, digest in protocol["build"]["sources"].items():
        require(sha(HERE.parent / source) == digest, source)
    expected = [(load, read, e) for i, (load, read) in enumerate(SEEDS)
                for e in ENGINES[i:] + ENGINES[:i]]
    actual = [(c["load"], c["read"], c["engine"]) for c in protocol["cells"]]
    require(actual == expected, "C order")
    check_tables(HERE, report.summarize, compact)
    check_rejection(report.summarize, compact)
    print("C source, schedule, worker, histogram, table and rejection checks passed")
    if args.c_only:
        return
    root = HERE / "mixed"
    sys.path.insert(0, str(root))
    spec = importlib.util.spec_from_file_location("mixed_report", root / "report.py")
    mixed_report = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mixed_report)
    mixed = json.loads((root / "evidence.json").read_text())
    plan = mixed["protocol"]
    require(plan["common_sha256"] == protocol["runner_sha256"], "common runner changed")
    require(sha(root / "suite.py") == plan["runner_sha256"], "mixed runner changed")
    require(plan["build"]["loaded_with"] == protocol["build"], "load binary changed")
    for source, digest in plan["build"]["sources"].items():
        require(sha(root / source) == digest, source)
    for mix, digest in plan["specs"].items():
        require(sha(HERE.parent / "ycsb/compact" / f"workload{mix.lower()}.spec") == digest, mix)
    check_diagnostics(root, plan, mixed_report)
    check_tables(root, mixed_report.summarize, mixed)
    check_rejection(mixed_report.summarize, mixed)
    print("B/A source, schedule, worker, histogram, table and rejection checks passed")


if __name__ == "__main__":
    main()

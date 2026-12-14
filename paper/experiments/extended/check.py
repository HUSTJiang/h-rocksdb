"""Negative checks on the archived observations. Original files stay untouched."""
import copy
from pathlib import Path
import re

import report as r

HERE = Path(__file__).resolve().parent


def main():
    archive = r.read(HERE / "evidence.json")
    replay = r.read(HERE / "replay.json")
    r.summarize(archive, replay)

    def reject(mix, field, expected):
        original = next(a for a in archive["data"] if a["cell"]["workload"] == mix)
        arm = copy.deepcopy(original)
        cell = arm["cell"]
        trace = replay["traces"][f"{mix}-{cell['load']}"]
        pattern = rf"^(timed .*?\b{field}=)(\d+)" if field != "final_hash" else r"^(verified=\d+ final_hash=)(\d+)"
        arm["run"], n = re.subn(pattern, lambda m: m[1] + str(int(m[2]) + 1), arm["run"], flags=re.M)
        r.require(n == 1, "mutation must target one line")
        arm["metadata"]["run"]["log_sha256"] = r.digest(arm["run"])
        try:
            r.window(arm, cell, trace)
        except ValueError as error:
            r.require(expected in str(error), str(error))
        else:
            raise RuntimeError("Accepted invalid " + field)

    for mix, field in (("D", "latest"), ("D", "new_reads"), ("E", "rows"), ("E", "requested"),
                       ("F", "digest"), ("F", "final_hash")):
        reject(mix, field, "disagree with reference")
    reject("F", "rmws", "timed")
    print("Rejected seven altered frontier, scan, trace, final-state and count observations.")


if __name__ == "__main__":
    main()

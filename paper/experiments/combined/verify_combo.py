"""Abrupt exit and full replay in the same adapter used in the comparison."""
import argparse
import json
import os
from pathlib import Path
import re
import subprocess
from build_combo import HERE, EX, sources, require, sha, write

CASES = [(engine, kind) for engine in ("upstream", "route") for kind in ("star", "plus")]


def policy(kind):
    require(kind in ("star", "plus"), "unknown profile")
    plus = kind == "plus"
    return dict(MATCHED_POLICY="small", HEAD_STYLE="split" if plus else "hash",
                HEAD_SIZE="8" if plus else "4", PUT_QUEUE=str(int(plus)), LOG_MMAP="0")


def audit(d, original=True):
    b = d["build"]
    require(b["sources"] == sources() and d["driver"] == sha(Path(__file__)), "sources")
    base = b["parent"]["base"]["input"]
    require(b["clients"] == base["clients"] and b["compiler"] == b["parent"]["compiler"],
            "client objects and compiler")
    if original:
        for name in ("heads/confirm", "service"):
            require(b["parent"] == json.loads((EX / name / "checks.json").read_text())["build"]["base"],
                    "library lineage")
    require(len(d["tests"]) == len(CASES), "coverage")
    for cfg, t in zip(CASES, d["tests"], strict=True):
        engine, kind = cfg
        s = policy(kind)
        require(t["env"] == s and t["case"] == list(cfg), "engine, policy")
        size = int(s["HEAD_SIZE"])
        for phase in ("put", "read"):
            status, msg = t[phase]
            require(status == (85 if phase == "put" else 0) and
                    f"mem={s['HEAD_STYLE']} buckets={8192*size} size={size}\n" in msg and
                    "manual=0 hash=1\n" in msg, "engine configuration")
            if phase == "put":
                require("acked=131128 readback=131128 shared=0\n" in msg, "completion")
            else:
                require("recovered=131128\n" in msg and
                        f"gate enabled={s['PUT_QUEUE']} calls=0 groups=0\n" in msg and
                        re.search(r"logfs mapped=0 opened=[1-9]\d*\n", msg), "reopen")
    print("Ordinary WAL, four concurrent exit histories, 131128 acknowledged Puts each.")


def run(b, dest):
    build = json.loads((b / "build.json").read_text())
    require(all(sha(b / f) == h for f,h in build["binaries"].items()), "build")
    dest.mkdir(parents=True)
    data = dict(build=build, driver=sha(Path(__file__)), tests=[])
    for engine, kind in CASES:
        t = dict(env=policy(kind), case=[engine, kind])
        for phase in ("put", "read"):
            p = subprocess.run([b / (engine + "_exit"), phase, dest / (engine + "-" + kind)],
                               env=os.environ | t["env"], capture_output=True, text=True)
            t[phase] = [p.returncode, p.stderr]
        data["tests"].append(t)
    audit(data, False)
    write(b / "checks.json", data)


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--bin", type=Path, default=Path("build/route-triptych/combined-bin"))
    p.add_argument("--out", type=Path)
    a = p.parse_args()
    if a.out:
        run(a.bin.resolve(), a.out.resolve())
    else:
        audit(json.loads((HERE / "checks.json").read_text()))

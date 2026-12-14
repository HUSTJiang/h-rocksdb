"""Compare measured first-file precision with independent, uniform hash classes."""
import argparse
import csv
import hashlib
import io
import json
import math
from pathlib import Path
import statistics as st
from build_width import HERE, WIDTHS, SEEDS, source, sha

LAYOUTS = {
    "unique": (100000, 100000, 100000),
    "versions": (100000, 50000, 50000),
}
FAMILIES = {"original": SEEDS[:3], "additional": SEEDS[3:]}


def require(cond, msg):
    if not cond:
        raise ValueError(msg)


def prediction(width, layout):
    """Uniform among distinct members. Each preceding distinct key is one chance to collide."""
    n = LAYOUTS[layout]
    p = math.log1p(-(2.0 ** -width))
    by_file = [math.exp(p * sum(n[:i])) for i in range(len(n))]
    first = sum(size * x for size, x in zip(n, by_file)) / sum(n)
    candidate = -math.expm1(p * sum(n))
    return first, candidate, by_file


def read(filename):
    with filename.open(newline="") as f:
        return list(csv.DictReader(f))


def evaluate(root):
    info = json.loads((root / "width.json").read_text())
    require(info["driver"] == hashlib.sha256(source().encode()).hexdigest(), "driver digest")
    require(info["csv"] == sha(root / "width.csv"), "census digest")
    prev = {(int(r["seed"]), r["layout"]): r for r in read(HERE / "census.csv")
            if r["mode"] == "class_b22"}
    samples = {}
    for r in read(root / "width.csv"):
        seed, layout, bits = int(r["seed"]), r["layout"], int(r["mode"].removeprefix("class_b"))
        key = (seed, layout, bits)
        require(key not in samples and bits in WIDTHS and seed in SEEDS, key)
        n = LAYOUTS[layout]
        deleted = 10000 if layout == "versions" else 0
        correct = tuple(int(r[f"c{i}"]) for i in range(3))
        require(tuple(int(r[f"n{i}"]) for i in range(3)) == n, "first-file population")
        require(correct[0] == n[0] and all(0 <= x <= y for x, y in zip(correct, n)), "counts")
        require(sum(correct) == int(r["exact_first"]) and sum(n) == int(r["members"]), "totals")
        require(int(r["tombstones"]) == int(r["exact_tombstones"]) == deleted, "deletions")
        require(int(r["negatives"]) == 65536 and 0 <= int(r["negative_candidate"]) <= 65536,
                "absent queries")
        ref = prev[seed, layout]
        require(r["negative_fnv1a64"] == ref["negative_fnv1a64"], "changed sample")
        if bits == 22:
            require(all(v == r[k] for k, v in ref.items() if k != "directory_bytes"), "old census")
        samples[key] = [sum(correct) / sum(n), int(r["negative_candidate"]) / 65536,
                        *(x / y for x, y in zip(correct, n))]
    require(len(samples) == len(WIDTHS) * len(SEEDS) * len(LAYOUTS), "incomplete matrix")
    data = HERE.parents[1] / "figures/results_data.json"
    precision = json.loads(data.read_text())["motivation"]["precision"]
    fig = dict(zip(precision["class_bits"], precision["class_first_source_percent"], strict=True))
    results = []
    for family, seeds in FAMILIES.items():
        for layout in LAYOUTS:
            for bits in WIDTHS:
                m = [samples[s, layout, bits] for s in seeds]
                observed = [st.median(col) for col in zip(*m)]
                if family == "original" and layout == "unique" and bits in fig:
                    require(round(100 * observed[0], 3) == fig[bits], "Figure 2")
                a, b, probs = prediction(bits, layout)
                r = dict(family=family, layout=layout, bits=bits)
                for name, pred, measured in zip(("exact", "candidate", "first", "second", "third"),
                                                 (a, b, *probs), observed, strict=True):
                    r[name + "_predicted_pct"] = f"{100 * pred:.6f}"
                    r[name + "_median_pct"] = f"{100 * measured:.6f}"
                results.append(r)
    return results


def summarize(rows):
    stream = io.StringIO()
    w = csv.DictWriter(stream, fieldnames=tuple(rows[0]), lineterminator="\n")
    w.writeheader()
    w.writerows(rows)
    return stream.getvalue()


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--replay", type=Path, help="Fresh output directory from build_width.py")
    p.add_argument("--write", action="store_true", help="Regenerate the summary from archived counts")
    a = p.parse_args()
    if a.replay and a.write:
        p.error("Keep regenerated counts separate from the published census")
    rows = evaluate(a.replay or HERE)
    result = summarize(rows)
    out = HERE / "probabilities.csv"
    if a.write:
        out.write_text(result)
    else:
        require(out.read_text() == result, "probability summary")
    if a.replay:
        replay = read(a.replay / "width.csv")
        archive = read(HERE / "width.csv")
        for old, new in zip(archive, replay, strict=True):
            require(all(new[k] == v for k, v in old.items() if k != "directory_bytes"), "replay")
    for x in rows:
        if x["bits"] == 22 and x["family"] == "additional":
            print(x["layout"], *(x[k] for k in list(x)[3:7]))
    for variable in ["exact", "candidate"]:
        print("Maximum absolute median error in percentage points for", variable,
              max(abs(float(t[variable + "_predicted_pct"]) - float(t[variable + "_median_pct"]))
                  for t in rows))
    print("Verified 84 complete builds and all Figure 2 class accuracies.")

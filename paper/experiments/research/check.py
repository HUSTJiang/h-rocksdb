"""Verify the source-directory census and compare a fresh run with the archive."""
import csv
from pathlib import Path
from statistics import median
import sys

HERE = Path(__file__).resolve().parent
ORIGINAL = (101, 202, 303)
ADDITIONAL = (43001, 43013, 43037)
LAYOUTS = ("unique", "versions")
MODES = ("class_b22", "fixed_10", "combined_11", "fixed_8", "combined_9")
KEYS = {(seed, layout, mode)
        for seed in ORIGINAL + ADDITIONAL for layout in LAYOUTS for mode in MODES}


def require(ok, what):
    if not ok:
        raise ValueError(what)


def load(path, history=False):
    rows = {}
    with path.open(newline="") as f:
        for row in csv.DictReader(f):
            key = (int(row["seed"]), row["layout"], row.get("mode", "class_b22"))
            require(key not in rows, f"Duplicate entry in {path}: {key}")
            rows[key] = {k: int(v) if v else None for k, v in row.items()
                         if k not in ("seed", "layout", "mode")}
    expected = ({(seed, layout, "class_b22") for seed in ORIGINAL for layout in LAYOUTS}
                if history else KEYS)
    require(set(rows) == expected, f"Incomplete matrix in {path}")
    return rows


def verify(rows, probe=HERE / "arena.csv"):
    with probe.open(newline="") as file:
        allocation, = list(csv.DictReader(file))
    overhead = int(allocation["usable_bytes"])
    require(int(allocation["allocations"]) == 1 and
            0 < int(allocation["arena_object_bytes"]) <= int(allocation["requested_bytes"]) <= overhead,
            "arena allocation")
    charged = [r["directory_bytes"] + overhead for (seed, _, m), r in rows.items()
               if seed in ADDITIONAL and m == "class_b22"]
    print(f"Projection and dedicated arena on new seeds {min(charged)}–{max(charged)} bytes")
    history = load(HERE / "m2.csv", history=True)
    for key, row in history.items():
        for column in row.keys() - {"arena_live_bytes"}:
            require(rows[key][column] == row[column], f"M2 mismatch {key} {column}")
    for key, r in rows.items():
        seed, layout, mode = key
        reference = rows[seed, layout, "class_b22"]
        unique = layout == "unique"
        require(r["members"] == (300000 if unique else 200000), key)
        require(r["negatives"] == 65536, key)
        require(r["negative_fnv1a64"] == reference["negative_fnv1a64"], key)
        if mode != "class_b22":
            require(r["overflow_entries"] == rows[seed, layout, "combined_9"]["overflow_entries"], key)
            require(r["directory_bytes"] == 119 * 4096 <= reference["directory_bytes"], key)
            wide = mode in ("fixed_10", "combined_11")
            capacity = 512 if wide else 10240
            require(r["object_bytes"] == 96 + 80400 * (6 if wide else 5) + 8 * capacity, key)
            require(r["object_bytes"] <= r["directory_bytes"], key)
            require((r["overflow_entries"] == 0) == unique, key)
            if r["overflow_entries"] > capacity:
                require(all(r[col] is None for col in
                            ("negative_files", "negative_candidate", "exact_first",
                             "tombstones", "exact_tombstones")), key)
                require(wide and not unique, key)
                continue
            require(r["negative_candidate"] <= r["negative_files"] <= 3 * r["negative_candidate"], key)
        else:
            require(r["directory_bytes"] + overhead <= 488000, key)
            require(r["overflow_entries"] is None and r["object_bytes"] is None, key)
            require(r["negative_files"] is None, key)
        require(r["tombstones"] == r["exact_tombstones"] == (0 if unique else 10000), key)
        require(0 <= r["exact_first"] <= r["members"], key)
        require(0 <= r["negative_candidate"] <= r["negatives"], key)
    return rows


def print_report(rows):
    for label, seeds in [("M2", ORIGINAL), ("new", ADDITIONAL)]:
        for layout in LAYOUTS:
            for mode in MODES:
                selected = [rows[seed, layout, mode] for seed in seeds]
                required = [r["overflow_entries"] for r in selected if r["overflow_entries"] is not None]
                desc = f"{label:>4} {layout:8} {mode:12}"
                if any(r["exact_first"] is None for r in selected):
                    print(desc, "capacity exceeded", min(required), max(required))
                    continue
                def rate(success, count):
                    return median(100 * x[success] / x[count] for x in selected)
                print(desc, f"exact {rate('exact_first', 'members'):.4f}% "
                      f"negative candidates {rate('negative_candidate', 'negatives'):.4f}%")


if __name__ == "__main__":
    archive = verify(load(HERE / "census.csv"))
    if len(sys.argv) > 1:
        actual = verify(load(Path(sys.argv[1])), Path(sys.argv[2]) if len(sys.argv) > 2 else HERE / "arena.csv")
        for key in KEYS:
            for col in archive[key].keys():
                if key[2] == "class_b22" and col == "directory_bytes":
                    # glibc usable allocation sizes depend on the heap state.
                    if actual[key][col] != archive[key][col]:
                        print("Arena allocation changed", key, actual[key][col], archive[key][col])
                    continue
                require(archive[key][col] == actual[key][col], f"Different {key} {col}")
        print("Every source and negative count matched the archive")
    print_report(archive)

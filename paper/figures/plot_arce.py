"""Render the independent six-engine db_bench and YCSB experiments."""
import argparse
import csv
import io
from pathlib import Path
from plot_matched import HERE, TEAL, panels, plt, require, samples

DATA = HERE.parent / "experiments/arce"
PROFILES = [
    ("upstream_small", "RocksDB*", "#ad5423", ""),
    ("level", "RocksDB 11", "#707b84", "///"),
    ("arce", "ArceKV", "#bc8114", "++"),
    ("remix", "RemixDB", "#8372a1", "..."),
    ("disco", "DiscoDB", "#386fa6", "\\\\"),
    ("route_small", "RouteLSM*", TEAL, ""),
]


def read(path):
    with path.open(newline="") as f:
        rows = list(csv.DictReader(f))
    require(len(rows) == 252, "six profiles x seven workloads x six blocks")
    return samples(rows, profiles=PROFILES, buffered=False)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--check", action="store_true")
    a = p.parse_args()
    data = read(DATA / "windows.csv")
    for mixed, name in ((False, "dbbench_systems"), (True, "ycsb_systems")):
        fig = panels(data, mixed, PROFILES, reference=None)
        b = io.BytesIO()
        fig.savefig(b, format="pdf", metadata={"CreationDate": None, "ModDate": None})
        path = HERE / (name + ".pdf")
        if a.check:
            require(b.getvalue() == path.read_bytes(), name)
        else:
            path.write_bytes(b.getvalue())
        plt.close(fig)


if __name__ == "__main__":
    main()

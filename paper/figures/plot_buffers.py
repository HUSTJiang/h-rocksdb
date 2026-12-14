"""Compare buffer and Bloom settings at fixed total memory and matched seeds."""
import argparse
import csv
import io

from plot_combined import gather, write_chart
from plot_matched import HERE, TEAL, panels, plt, require

PROFILES = [
    ("upstream_plain16", "RocksDB 16", "#ad5423", ""),
    ("remix", "RemixDB", "#8372a1", "..."),
    ("disco", "DiscoDB", "#386fa6", "\\\\"),
    ("route_filtered8", "Route 8F", "#64a2a3", "..."),
    ("route_filtered16", "Route 16F", "#298889", "///"),
    ("route_plain16", "Route 16", TEAL, ""),
]
DATA = HERE.parent / "experiments/reader/buffers/windows.csv"


def charts(data):
    yield "ycsb_buffers_b", write_chart(data, PROFILES, spacing=1.35)
    for mixed, name in ((False, "dbbench_buffers"), (True, "ycsb_buffers")):
        yield name, panels(data, mixed, PROFILES, numerator="route_plain16")


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--check", action="store_true")
    a = p.parse_args()
    with DATA.open(newline="") as f:
        data = gather(list(csv.DictReader(f)), profiles=PROFILES)
    for name, fig in charts(data):
        buffer = io.BytesIO()
        fig.savefig(buffer, format="pdf", metadata={"CreationDate": None, "ModDate": None})
        f = HERE / (name+".pdf")
        if a.check:
            require(f.read_bytes() == buffer.getvalue(), name)
        else:
            f.write_bytes(buffer.getvalue())
        plt.close(fig)


if __name__ == "__main__":
    main()

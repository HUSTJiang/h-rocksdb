"""Compute per-operation percentiles and the complementary CDF of mixed YCSB."""
import argparse
import csv
import io
import importlib.util
import json
from pathlib import Path
import re
from statistics import median
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE / "peers"))
import report as read_report
sys.path.insert(0, str(HERE / "peers/mixed"))
spec = importlib.util.spec_from_file_location("mixed_report", HERE / "peers/mixed/report.py")
mixed_report = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mixed_report)


def records(directory):
    return json.loads((HERE / directory / "evidence.json").read_text())["data"]


def percentiles(hist, count):
    if sum(hist.values()) != count or min(hist) < 0 or max(hist) > 2000:
        raise ValueError("Invalid latency histogram")
    result = []
    cumulative = 0
    targets = (500, 990, 999)
    for us, n in sorted(hist.items()):
        cumulative += n
        while len(result) < 3 and cumulative * 1000 >= count * targets[len(result)]:
            result.append(us if us < 2000 else ">1999")
    return [*result, hist.get(2000, 0)]


def summarize():
    data = io.StringIO()
    writer = csv.writer(data, lineterminator="\n")
    writer.writerow(["suite", "workload", "engine", "load", "request_seed", "operation", "count",
                     "p50_us", "p99_us", "p99_9_us", "over_1999_us"])
    for tag, arm in records("dbbench").items():
        for result in arm["results"]:
            log = arm["steps"][f'miss{result["miss"]}']["stdout"]
            line = re.search(r"^Percentiles: (.*)$", log, re.M)[1]
            pts = dict(re.findall(r"(P[0-9.]+): ([0-9.]+)", line))
            if float(pts["P99"]) != result["p99_us"]:
                raise ValueError(tag)
            writer.writerow(["db_bench", str(result["miss"])+"% misses", result["engine"],
                             result["load"], result["read"], "Get", result["ops"],
                             pts["P50"], pts["P99"], pts["P99.9"], ""])
    curves = {}
    for folder in ("peers", "peers/mixed"):
        with (HERE / folder / "windows.csv").open(newline="") as f:
            windows = list(csv.DictReader(f))
        arms = records(folder)
        if len(windows) != len(arms) or len(arms) != (16 if folder == "peers" else 32):
            raise ValueError("Incomplete YCSB experiment")
        for arm, row in zip(arms, windows):
            engine, mix = row["engine"], row.get("workload", "C")
            if arm["cell"]["engine"] != engine or str(arm["cell"]["load"]) != row["load"]:
                raise ValueError("Unpaired window")
            if mix == "C":
                log = arm["run"]
                parts = [("read", "timed", "ops", "p99_us")]
                reader = read_report
            else:
                reader = mixed_report
                log = reader.client_output(arm["run"], engine)
                parts = [("read", "read", "reads", "p99_us"),
                         ("update", "write", "updates", "update_p99_us")]
            for op, label, column, p99 in parts:
                count = int(row[column])
                hist = dict(reader.histogram(log, label, count))
                summary = percentiles(hist, count)
                if summary[1] != int(row[p99]):
                    raise ValueError("P99 mismatch")
                writer.writerow(["YCSB", mix, engine, row["load"], row["read"], op, count, *summary])
                if mix != "C":
                    remaining = count - hist.get(0, 0)
                    series = []
                    for us in range(1, 2000):
                        remaining -= hist.get(us, 0)
                        series.append(100 * remaining / count)
                    if remaining != int(row[column + "_over_1999_us"]):
                        raise ValueError("Censoring mismatch")
                    curves.setdefault((mix, op, engine), []).append(series)
    return data.getvalue(), curves


def plot(curves, output):
    sys.path.insert(0, str(HERE.parent / "figures"))
    from plot_evaluation import ENGINES, plt
    from matplotlib.ticker import FuncFormatter, NullLocator
    fig, axes = plt.subplots(2, 2, figsize=(7.16, 4.42), sharex=True, sharey=True)
    for row, mix in enumerate("BA"):
        for col, op in enumerate(("read", "update")):
            ax = axes[row, col]
            for (engine, label, color, *_), style in zip(ENGINES, ["--", ":", "-.", "-"]):
                series = curves[mix, op, engine]
                if len(series) != 4:
                    raise ValueError("Expected four loads")
                points = [median(v) for v in zip(*series)]
                ax.step(range(1, 2000), points, where="post", color=color, linestyle=style,
                        lw=1.35, label=label)
            ax.set_xscale("log")
            ax.set_yscale("log", nonpositive="mask")
            ax.set_xlim(1, 1999)
            ax.set_ylim(.001, 115)
            ax.set_xticks([1, 10, 100, 500, 1999], ["1", "10", "100", "500", "1,999"])
            ax.set_yticks([.001, .01, .1, 1, 10, 100])
            ax.yaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{v:g}"))
            ax.yaxis.set_minor_locator(NullLocator())
            ax.set_title(f"YCSB {mix}   /   {op.capitalize()}s", fontsize=9, pad=5)
            ax.grid(which="major", alpha=.4, lw=.5)
            ax.tick_params(axis="both", which="major", labelsize=7.5)
            if row:
                ax.set_xlabel("Latency threshold (µs)")
            if not col:
                ax.set_ylabel("Above threshold (%)")
    fig.legend(*axes[0,0].get_legend_handles_labels(), loc="upper center", frameon=False,
               ncol=4, handlelength=2.6)
    fig.subplots_adjust(left=.1, bottom=.108, top=.846, right=.969, hspace=.34, wspace=.21)
    fig.savefig(output, metadata={"CreationDate": None})
    plt.close(fig)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--write", action="store_true", help="Regenerate the CSV and PDF with Matplotlib")
    args = parser.parse_args()
    text, data = summarize()
    csv_file = HERE / "four_engine_latency.csv"
    if args.write:
        csv_file.write_text(text)
        plot(data, HERE / "ycsb_tail.pdf")
    elif text != csv_file.read_text():
        raise ValueError("Percentile table disagrees with the archived histograms")
    print("Checked 64 db_bench and 80 YCSB latency histograms.")

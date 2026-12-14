"""Run the measured-engine, evidence and typesetting checks without running a benchmark."""
from pathlib import Path
import subprocess
import sys

HERE = Path(__file__).resolve().parent
PROOFS = (
    "engine/integration/check.py", "extended/scans/proof.py", "wal/recovery/repair.py",
    "wal/reopen.py", "wal/peers_exit.py", "heads/verify_heads.py",
    "heads/order/report.py", "heads/links/report.py", "heads/stream/report_stream.py",
    "heads/stream/bins/compare_bins.py",
)
MEASUREMENTS = (
    "matched/check.py", "scale/report_scale.py", "scale/maintenance.py",
    "extended/scans/report_scans.py", "ycsb/routes/report_routes.py", "wal/report.py",
    "heads/report_heads.py", "heads/turnover.py", "research/suffix/check.py",
    "research/continuation/report_resume.py", "heads/stream/flush/report_flush.py",
    "heads/stream/bins/flush_bins.py", "heads/stream/bins/confirm.py",
    "heads/stream/bins/summary.py", "interruptions/journal.py",
)
TEXT = (
    "mechanism.py", "heads_text.py --order-only", "partition_text.py --short-only",
    "research/suffix/manuscript.py", "scan_text.py", "iteration_text.py", "costs/legacy.py",
    "continuation_text.py", "selection_text.py", "review_results.py",
)
FIGURES = tuple(f"../figures/{name}.py --check" for name in (
    "plot_native", "plot_design", "make_results", "plot_evaluation",
    "plot_matched", "plot_review", "plot_blocks", "plot_iteration", "plot_screen"
)) + ("../figures/plot_sensitivity.py --large-only --check", "ordered/plot_compare.py --check")


def run_group(programs):
    for command in programs:
        script, *args = command.split()
        p = subprocess.run([sys.executable, "-B", HERE/script, *args], cwd=HERE.parent,
                           text=True, capture_output=True)
        if p.returncode:
            sys.stderr.write(p.stdout + p.stderr)
            raise RuntimeError(f"Failed verification of {command}")
        print("Verified", command, flush=True)


if __name__ == "__main__":
    for group in (PROOFS, MEASUREMENTS, TEXT, FIGURES):
        run_group(group)

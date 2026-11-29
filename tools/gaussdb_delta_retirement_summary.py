#!/usr/bin/env python3
"""Summarize the fixed 64-worker Delta retirement replay."""

import argparse
import json
import math
import re
from collections import Counter
from datetime import datetime
from pathlib import Path


def percentile(values, fraction):
    if not values:
        return None
    values = sorted(values)
    return values[math.ceil(fraction * len(values)) - 1]


def full_trace_shape():
    # Match the driver's fixed FULL parameters. The business delete path
    # writes event 2; physical consume targets the original event 1.
    offsets = 60000 - 4096
    calls = 73728
    groups = 384 // 8
    histories = [bytearray(offsets) for _ in range(groups * 4)]
    writes = 0
    for lane in range(64):
        for block in range(calls // 8):
            cu = ((lane + block) % groups) * 4 + lane % 4
            for command in range(block * 8 + 1, block * 8 + 8):
                offset = (lane * 229 + command * 137) % offsets
                histories[cu][offset] += 1
                writes += 1
    distinct_counts = []
    spans = []
    for history in histories:
        distinct_counts.append(sum(count > 0 for count in history))
        run = 0
        for count in history:
            if count:
                run += 1
            elif run:
                spans.append(run)
                run = 0
        if run:
            spans.append(run)
    distinct = sum(distinct_counts)
    return {
        "business_delete_cus": len(histories),
        "business_delete_calls": writes,
        "business_delete_distinct_tids": distinct,
        "business_delete_repeated_tid_versions": writes - distinct,
        "business_delete_max_versions_per_tid": max(map(max, histories)),
        "business_delete_distinct_tids_per_cu_p50": percentile(distinct_counts, 0.5),
        "business_delete_contiguous_spans": len(spans),
        "business_delete_spans_p50_rows": percentile(spans, 0.5),
        "business_delete_spans_p95_rows": percentile(spans, 0.95),
        "scan_only_transactions": (calls // 8) * 64,
        "merge_consume_cus": 160,
        "merge_consume_rows": 8_960_000,
        "merge_consume_p50_cu_rows": 60_000,
    }


def summarize_engine(path, phases):
    host = path.with_suffix(".host")
    engine = path.with_suffix(".engine.txt")
    if not host.exists() or not engine.exists():
        return {}
    host_data = host.read_text()
    anchor = re.search(r"realtime_ns (\d+) monotonic_ns (\d+)", host_data)
    if not anchor:
        return {}
    real_ns, steady_ns = map(int, anchor.groups())
    timezone = datetime.fromisoformat(host_data.splitlines()[0]).tzinfo
    windows = [
        (int(info["end_ms"]) - float(info["seconds"]) * 1000,
         int(info["end_ms"]), name)
        for name, info in phases.items()
    ]

    def phase_for(wall_time):
        seconds = wall_time.replace(tzinfo=timezone).timestamp()
        steady_ms = (seconds * 1e9 - real_ns + steady_ns) / 1e6
        return next(
            (name for start, end, name in windows if start <= steady_ms <= end),
            "outside_foreground",
        )

    timestamp = r"(\d{4}/\d{2}/\d{2}-\d{2}:\d{2}:\d{2}\.\d+) .*"
    engine_time = "%Y/%m/%d-%H:%M:%S.%f"
    data = engine.read_text()
    stop_pattern = (
        timestamp +
        r"\[([^\[\]]+)\] Stopping writes because we have (\d+) "
        r"immutable memtables"
    )
    stops = {}
    for stamp, family, count in re.findall(stop_pattern, data):
        phase = phase_for(datetime.strptime(stamp, engine_time))
        stops.setdefault(phase, Counter())[f"{family}:{count}"] += 1
    compaction_pattern = (
        r"/(db-\d+)/LOG:" + timestamp +
        r"\[delta\] \[JOB (\d+)\] Compacted (.+) files to L(\d+) => (\d+) bytes"
    )
    compactions = [
        {
            "db": bucket,
            "job": int(job),
            "inputs": inputs,
            "level": int(level),
            "output_bytes": int(size),
            "finish_phase": phase_for(datetime.strptime(stamp, engine_time)),
        }
        for bucket, stamp, job, inputs, level, size in
        re.findall(compaction_pattern, data)
    ]
    result = {
        "immutable_memtable_stop_messages": stops,
        "largest_delta_compactions": sorted(
            compactions, key=lambda x: x["output_bytes"], reverse=True
        )[:5],
    }
    vmstat = path.with_suffix(".vmstat")
    if vmstat.exists():
        host_samples = {}
        for line in vmstat.read_text().splitlines():
            fields = line.split()
            if len(fields) < 19 or not fields[0].isdigit():
                continue
            wall_time = datetime.fromisoformat(" ".join(fields[-2:]))
            host_samples.setdefault(phase_for(wall_time), []).append(
                (int(fields[0]), int(fields[1]), int(fields[15]))
            )
        result["vmstat_by_phase"] = {
            phase: {
                "samples": len(samples),
                "runnable_p95": percentile([s[0] for s in samples], 0.95),
                "blocked_io_p95": percentile([s[1] for s in samples], 0.95),
                "cpu_iowait_pct_p95": percentile([s[2] for s in samples], 0.95),
            }
            for phase, samples in host_samples.items()
        }
    return result


def summarize(path):
    rows = path.read_text().splitlines()
    if not rows or not rows[-1].endswith("RESULT COMPLETE"):
        raise ValueError(f"incomplete replay: {path}")
    phases, consumes, files, frontiers, groups = {}, {}, [], {}, {}
    latencies = {}
    result = {"run": path.stem}
    for line in rows:
        kind, _, raw = line.partition(" ")
        if kind not in {
            "measurement", "consume", "sst", "space", "frontier", "write_groups",
            "latency",
        }:
            continue
        fields = dict(field.split("=", 1) for field in raw.split())
        if kind == "measurement":
            phases[fields.pop("phase")] = fields
        elif kind == "write_groups":
            phase = fields.pop("phase")
            groups[phase] = {key: int(value) for key, value in fields.items()}
        elif kind == "latency":
            phase = fields.pop("phase")
            latencies[phase] = {key: int(value) for key, value in fields.items()}
        elif kind == "consume":
            cu = int(fields.pop("cu"))
            consumes[cu] = {key: int(value) for key, value in fields.items()}
        elif kind == "frontier":
            frontiers.setdefault(int(fields["bucket"]), []).append(
                (int(fields["sequence"]), int(fields["at_ms"]))
            )
        elif kind == "sst":
            files.append(fields)
        else:
            result.update({key: int(value) for key, value in fields.items()})
    result["phase_seconds"] = {
        name: float(info["seconds"]) for name, info in phases.items()
    }
    seconds = result["phase_seconds"]
    result["setup_seconds"] = seconds["copy"] + seconds.get("build_pk", 0)
    result["setup_rows_per_second"] = (
        int(phases["copy"]["units"]) / result["setup_seconds"]
    )
    result["foreground_seconds"] = sum(seconds.values())
    result["drain_seconds"] = float(rows[-1].split()[0].split("=")[1])
    result["units_per_second"] = {
        name: int(info["units"]) / seconds[name] for name, info in phases.items()
    }
    result["background_deletes"] = {
        name: int(info["background_deletes"]) for name, info in phases.items()
    }
    if groups:
        result["write_groups"] = groups
    if latencies:
        result["latencies"] = latencies
    result.update(summarize_engine(path, phases))
    result["consume_cus"] = len(consumes)
    result["consume_rows"] = sum(x["rows"] for x in consumes.values())
    result["publish_to_scan_p50_ms"] = percentile(
        [x["scan_ms"] - x["publish_ms"] for x in consumes.values()
         if x["publish_ms"] >= 0], 0.5
    )
    result["publish_to_scan_p95_ms"] = percentile(
        [x["scan_ms"] - x["publish_ms"] for x in consumes.values()
         if x["publish_ms"] >= 0], 0.95
    )
    result["scan_to_commit_p50_ms"] = percentile(
        [x["commit_ms"] - x["scan_ms"] for x in consumes.values()], 0.5
    )
    result["first_delete_to_commit_p50_ms"] = percentile(
        [x["commit_ms"] - x["first_delete_ms"] for x in consumes.values()], 0.5
    )
    result["first_delete_to_commit_p95_ms"] = percentile(
        [x["commit_ms"] - x["first_delete_ms"] for x in consumes.values()], 0.95
    )
    for field in ("delete_calls_cpu_us", "delete_finish_cpu_us"):
        samples = [x[field] for x in consumes.values() if x.get(field, 0) > 0]
        if samples:
            result[field + "_p50"] = percentile(samples, 0.5)
            result[field + "_sum"] = sum(samples)
    result["scan_to_first_delete_p50_ms"] = percentile(
        [x["first_delete_ms"] - x["scan_ms"] for x in consumes.values()
         if x.get("first_delete_ms", -1) >= 0], 0.5
    )
    crossed = {}
    for cu, record in consumes.items():
        if "sequence" not in record:
            continue
        for seq, at_ms in frontiers.get((cu - 1) % 4, ()):
            if seq > record["sequence"]:
                crossed[cu] = max(at_ms, record["commit_ms"])
                break
    result["consume_commit_to_sampled_frontier_count"] = len(crossed)
    result["consume_commit_to_sampled_frontier_p50_ms"] = percentile(
        [at_ms - consumes[cu]["commit_ms"] for cu, at_ms in crossed.items()], 0.5
    )
    result["consume_commit_to_sampled_frontier_p95_ms"] = percentile(
        [at_ms - consumes[cu]["commit_ms"] for cu, at_ms in crossed.items()], 0.95
    )

    output_bytes, output_files, output_by_phase = {}, {}, {}
    phase_ends = [(int(info["end_ms"]), name) for name, info in phases.items()]
    unlink_delays = []
    release_delays = []
    after_frontier_delays = []
    partial_unlink_delays = []
    partial_release_delays = []
    frontier_release_delays = []
    output_blocks = Counter()
    qualified = before_commit = censored = 0
    late_data_bytes = 0
    delay_windows_ms = (0, 100, 250, 500, 1000, 3000)
    flush_windows = dict.fromkeys(delay_windows_ms, 0)
    overlapping_flush_windows = dict.fromkeys(delay_windows_ms, 0)
    covered_flush_bytes = 0
    observed_flush_starts = False
    for file in files:
        key = f"{file['kind']}_{file['role']}"
        size = int(file["bytes"])
        created = int(file["created_ms"])
        phase = next((name for end, name in phase_ends if created <= end), "drain")
        outputs = output_by_phase.setdefault(phase, {})
        outputs[key] = outputs.get(key, 0) + size
        output_bytes[key] = output_bytes.get(key, 0) + size
        output_files[key] = output_files.get(key, 0) + 1
        if "blocks" in file:
            output_blocks[key] += int(file["blocks"])
        first, last, live, unlink = (
            int(file[key])
            for key in ("first_cu", "last_cu", "first_live_ms", "unlinked_ms")
        )
        if file["role"] != "data" or first < 1 or last < first or live < 0:
            continue
        # Each bucket contains only CUs in one residue class. Its enclosing
        # interval gives a sufficient test for complete fixed-trace coverage.
        covering_cus = range(first, last + 1, 4)
        start = int(file.get("create_start_ms", -1))
        if file["kind"] == "flush" and start >= 0:
            observed_flush_starts = True
            earliest = min(
                (crossed[cu] for cu in covering_cus if cu in crossed),
                default=None,
            )
            if earliest is not None:
                for window in delay_windows_ms:
                    if earliest <= start + window:
                        overlapping_flush_windows[window] += size
        if not all(cu in consumes for cu in covering_cus):
            continue
        commit = max(consumes[cu]["commit_ms"] for cu in covering_cus)
        whole = all(consumes[cu].get("whole_cu", 1) for cu in covering_cus)
        if whole and created > commit:
            late_data_bytes += size
        if whole and file["kind"] == "flush":
            covered_flush_bytes += size
            if start >= 0 and all(cu in crossed for cu in covering_cus):
                eligible = max(crossed[cu] for cu in covering_cus)
                for window in delay_windows_ms:
                    if eligible <= start + window:
                        flush_windows[window] += size
        if live > commit:
            continue
        if not whole:
            if unlink >= commit:
                partial_unlink_delays.append(unlink - commit)
                release = int(file.get("released_ms", -1))
                if release >= commit:
                    partial_release_delays.append(release - commit)
            continue
        qualified += 1
        if unlink < 0:
            censored += 1
        elif unlink < commit:
            before_commit += 1
        else:
            unlink_delays.append(unlink - commit)
            release = int(file.get("released_ms", -1))
            if release >= commit:
                release_delays.append(release - commit)
            if all(cu in crossed for cu in covering_cus):
                frontier = max(crossed[cu] for cu in covering_cus)
                after_frontier_delays.append(max(0, unlink - frontier))
                if release >= commit:
                    frontier_release_delays.append(max(0, release - frontier))
    result["sst_output_bytes"] = output_bytes
    result["sst_output_by_phase_bytes"] = output_by_phase
    result["sst_output_files"] = output_files
    if output_blocks:
        result["sst_output_blocks"] = dict(output_blocks)
    result["sst_output_total_bytes"] = sum(output_bytes.values())
    result["qualified_data_files"] = qualified
    result["fully_covered_data_bytes_created_after_consume_commit"] = late_data_bytes
    result["fully_covered_flush_data_bytes"] = covered_flush_bytes
    if observed_flush_starts:
        # Only observed complete-file envelopes enter this accounting. The
        # sampled frontier says nothing about same-flush consume availability.
        result["whole_flush_bytes_by_sampled_frontier_delay_ms"] = flush_windows
        # Charge the entire file on a single possible intersecting CU. This
        # reports the physical footprint of affected envelopes, not dead bytes.
        result["overlapping_flush_bytes_by_sampled_frontier_delay_ms"] = (
            overlapping_flush_windows
        )
    result["data_files_unlinked_before_cover_commit"] = before_commit
    result["covered_data_files_still_linked"] = censored
    result["cover_commit_to_unlink_count"] = len(unlink_delays)
    result["cover_commit_to_unlink_p50_ms"] = percentile(unlink_delays, 0.5)
    result["cover_commit_to_unlink_p95_ms"] = percentile(unlink_delays, 0.95)
    result["cover_commit_to_sampled_release_count"] = len(release_delays)
    result["cover_commit_to_sampled_release_p50_ms"] = percentile(release_delays, 0.5)
    result["cover_commit_to_sampled_release_p95_ms"] = percentile(release_delays, 0.95)
    result["sampled_frontier_to_unlink_p50_ms"] = percentile(after_frontier_delays, 0.5)
    result["sampled_frontier_to_unlink_p95_ms"] = percentile(after_frontier_delays, 0.95)
    result["sampled_frontier_to_release_count"] = len(frontier_release_delays)
    result["sampled_frontier_to_release_p50_ms"] = percentile(frontier_release_delays, 0.5)
    result["sampled_frontier_to_release_p95_ms"] = percentile(frontier_release_delays, 0.95)
    result["partial_files_unlinked"] = len(partial_unlink_delays)
    result["partial_commit_to_unlink_p50_ms"] = percentile(partial_unlink_delays, 0.5)
    result["partial_commit_to_sampled_release_p50_ms"] = percentile(
        partial_release_delays, 0.5
    )
    result["partial_commit_to_sampled_release_p95_ms"] = percentile(
        partial_release_delays, 0.95
    )
    proof_log = path.with_suffix(".retirement.txt")
    if not proof_log.exists():
        proof_log = path.with_name(path.stem + "-retirement.log")
    if proof_log.exists():
        pattern = (
            r"block_read_bytes=(\d+) cpu_us=(\d+) "
            r"directory_retired_file_bytes=(\d+) files=(\d+)"
            r"(?: partial_threshold_impossible=(\d+))?"
        )
        samples = [tuple(int(field or 0) for field in match) for match in
                   re.findall(pattern, proof_log.read_text())]
        if samples:
            result["retirement_proof"] = {
                "jobs": len(samples),
                **dict(zip(("block_read_bytes", "cpu_us",
                            "directory_proven_file_bytes", "file_checks",
                            "partial_threshold_impossible"),
                           map(sum, zip(*samples)))),
            }
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--trace-shape", action="store_true")
    parser.add_argument("logs", type=Path, nargs="*")
    args = parser.parse_args()
    if args.trace_shape:
        print(json.dumps(full_trace_shape(), sort_keys=True))
    for log in args.logs:
        print(json.dumps(summarize(log), sort_keys=True))

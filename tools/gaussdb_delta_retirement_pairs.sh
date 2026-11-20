#!/usr/bin/env bash
set -euo pipefail

if [[ $# -lt 4 ]]; then
    echo "usage: $0 SCRATCH OUTPUT FULL|packed|striped|sparse VARIANT:RUN[:periodic|immediate] ..." >&2
    exit 2
fi
scratch=$(realpath "$1")
out=$(realpath -m "$2")
workload=$3
shift 3
mkdir -p "$out"

samplers=()
stop_samplers() {
    if [[ ${#samplers[@]} -gt 0 ]]; then
        kill "${samplers[@]}" 2>/dev/null || true
        wait "${samplers[@]}" 2>/dev/null || true
        samplers=()
    fi
}
trap stop_samplers EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

for run in "$@"; do
    IFS=: read -r variant label schedule <<< "$run"
    if [[ ! $variant =~ ^[a-zA-Z0-9_-]+$ || ! $label =~ ^[a-zA-Z0-9_-]+$ ]]; then
        echo "invalid run label or variant: $run" >&2
        exit 2
    fi
    bin="$scratch/replay-$variant"
    dir=$(mktemp -d "$scratch/pair-$label.XXXXXX")
    case "$workload" in
        FULL) args=(384 200000 73728) ;;
        packed|striped|sparse) args=("$workload" "${schedule:-periodic}") ;;
        *) echo "unknown workload: $workload" >&2; exit 2 ;;
    esac
    printf '%s %s start %s %s\n' "$(date --iso-8601=seconds)" "$label" "$variant" "$workload" |
        tee -a "$out/run-order.tsv"
    sha256sum "$bin" > "$out/$label.sha256"
    {
        date --iso-8601=ns
        uname -a
        nproc
        findmnt -T "$dir" -o SOURCE,FSTYPE,OPTIONS
        python3 -c 'import time; print("realtime_ns", time.time_ns(), "monotonic_ns", time.monotonic_ns())'
    } > "$out/$label.host"
    if command -v vmstat >/dev/null; then
        LC_ALL=C stdbuf -oL vmstat -w -t -y 1 > "$out/$label.vmstat" &
        samplers+=("$!")
    fi
    if command -v iostat >/dev/null; then
        LC_ALL=C S_TIME_FORMAT=ISO stdbuf -oL iostat -dx -t -y 1 > "$out/$label.iostat" &
        samplers+=("$!")
    fi
    /usr/bin/time -o "$out/$label.time" \
        -f 'user=%U system=%S wall=%e peak_rss_kib=%M write_blocks=%O' \
        "$bin" "$dir/db" "${args[@]}" > "$out/$label.log" 2>&1
    stop_samplers
    if grep -R -E --include=LOG --no-messages \
        'Delta (retirement proof|scan preview)' "$dir/db" \
        > "$out/$label.retirement.txt"; then
        :
    else
        test "$?" -eq 1
    fi
    rg --no-heading --with-filename --glob LOG \
        'Stopping writes because|Stalling writes|Delaying writes|\[delta\].*(Compacted|Compacting)|"event": "compaction_finished"' \
        "$dir/db" > "$out/$label.engine.txt" || test "$?" -eq 1
    printf '%s %s finish %s\n' "$(date --iso-8601=seconds)" "$label" "$dir" |
        tee -a "$out/run-order.tsv"
done

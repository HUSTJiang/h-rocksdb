#!/usr/bin/env bash
# Run the default-only backup regression suite on the upstream baseline.
# No user database is opened or removed. Test artifacts remain in test temp dirs.
set -euo pipefail

backup_build_dir="${1:-build-debug}"
backup_log_dir="$(mktemp -d /tmp/table-backup-smoke.XXXXXX)"
printf 'Logs: %s\n' "$backup_log_dir"
for backup_test in table_backup_test table_backup_fault_test \
    table_backup_crash_test gaussdb_table_backup_test \
    table_backup_simulation_coordinator_test; do
  if [[ ! -x "$backup_build_dir/$backup_test" ]]; then
    printf 'Missing test executable: %s/%s\n' "$backup_build_dir" "$backup_test" >&2
    exit 1
  fi
  printf 'RUN %s\n' "$backup_test"
  if ! timeout 180s "$backup_build_dir/$backup_test" \
      >"$backup_log_dir/$backup_test.log" 2>&1; then
    tail -n 60 "$backup_log_dir/$backup_test.log"
    exit 1
  fi
  tail -n 3 "$backup_log_dir/$backup_test.log"
done
printf 'RUN repeated simplified API regression\n'
if ! timeout 180s "$backup_build_dir/gaussdb_table_backup_test" \
    --gtest_filter='*SimpleBackup*:*UpstreamLatestReads*:*UpstreamCommandSequence*' \
    --gtest_repeat=5 >"$backup_log_dir/repeated.log" 2>&1; then
  tail -n 60 "$backup_log_dir/repeated.log"
  exit 1
fi
printf 'All default backup regression suites passed. Logs: %s\n' "$backup_log_dir"

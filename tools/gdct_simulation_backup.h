// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
// This source code is licensed under both the GPLv2 (found in the
// COPYING file in the root directory) and Apache 2.0 License
// (found in the LICENSE.Apache file in the root directory).

#pragma once

#include <cstdint>
#include <string>
#include <vector>

#include "rocksdb/utilities/table_backup.h"

namespace ROCKSDB_NAMESPACE {

struct SimulationBackupVerificationResult {
  TableBackupResult backup;
  TableRestoreResult restored;
  // All backed-up targets are scanned and counted, including targets not
  // selected for restore. Only restore targets need a buffered KV reference.
  uint64_t reference_entries = 0;
  uint64_t reference_bytes = 0;  // Key/value bytes, excluding buffer overhead.
  uint64_t restore_reference_entries = 0;
  uint64_t restore_reference_bytes = 0;
  uint64_t acquire_us = 0;
  uint64_t reference_scan_us = 0;
  uint64_t context_hold_us = 0;
  uint64_t backup_total_us = 0;  // Includes Acquire and reference scan.
  uint64_t restore_us = 0;       // Target creation and SST restore.
  uint64_t verify_us = 0;        // Both comparisons, close and reopen.
  bool verified = false;
  std::string restore_dir;
};

// A simulation-only round trip, not an independent MVCC correctness oracle:
// the reference is read through the SAME transaction-visible request context
// subsequently used by the backup engine. Compares every key/value in both
// destination CFs, including empty unselected tables/CFs, before and after
// reopen. An empty restore_targets list restores all backed-up targets;
// otherwise each (CF, db_id, table_id) must occur exactly once and belong to
// the request's resolved targets. Validation precedes backup artifact creation.
//
// reference_max_bytes bounds reference-buffer allocations (including block
// headers, but excluding allocator metadata and the rest of the benchmark).
// Zero is invalid. The reference never spills to disk. The restore directory
// must not exist and its parent must exist. No directory is ever deleted;
// completed backups and partial restore directories remain for diagnostics.
// All input DB/CF/provider pointers are borrowed and must remain valid until
// return. Null CF handles are allowed only for unselected CFs. The provider
// must honor the normal request-time TableBackupContextProvider contract.
Status RunSimulationTableBackup(
    DB* source, ColumnFamilyHandle* default_cf, ColumnFamilyHandle* delta_cf,
    TableBackupContextProvider* provider,
    const DeltaKeyLayoutTableBackupRuntimeRequest& request,
    const std::vector<TableBackupTargetIdentity>& restore_targets,
    const std::string& restore_dir, uint64_t reference_max_bytes,
    SimulationBackupVerificationResult* result);

}  // namespace ROCKSDB_NAMESPACE

// Copyright (c) 2026. Licensed under Apache 2.0 / GPLv2.
#pragma once

#include <memory>

#include "rocksdb/file_system.h"

namespace ROCKSDB_NAMESPACE {
class DB;
class ColumnFamilyHandle;

// Immutable SST routing inside one owning process/shared backend domain.
// Location comes from MANIFEST plus a local append-only placement journal;
// read opens never probe either backend. Returned handles are the original
// backend objects with an open/close lifetime lease, without a read proxy.
// RegisterDbPaths/CreateDirIfMissing must load the journal before recovery.
// Keep this wrapper enabled on reopen, including after new outputs go remote.
// Non-SST files keep the original backend behavior. No connector is created.
// Independent processes/nodes need external reader coordination before live
// transfers; this interface does not implement cross-process leases.
//
// db_dir/wal_dir identify directories that can contain metadata. They are
// never part of the all-local directory listing fast path. Direct users that
// omit them keep the conservative merge behavior; DB open supplies both.
std::shared_ptr<FileSystem> NewTieredSstFileSystem(
    const std::shared_ptr<FileSystem>& remote_fs,
    const std::shared_ptr<FileSystem>& local_fs,
    const std::string& db_dir = "", const std::string& wal_dir = "");

struct SstTransferResult {
  // kDefault means placement could not be determined (e.g. invalid input).
  SstFilePlacement active_placement = SstFilePlacement::kDefault;
  uint64_t bytes_copied = 0;
  // Temporary old bytes protected only by in-flight reader leases or a
  // cleanup failure. Idle DB cache pins are retired by TransferSstFile.
  bool local_copy_retained = false;
  bool source_cleanup_pending = false;
  // Always empty: remote placement is irreversible, so no local staging
  // candidate can be produced for a remote SST.
  std::string staged_local_path;
};

// Stream a completed immutable SST once, require successful Sync/Close,
// publish its location with one local journal sync, then delete the source.
// No target HEAD/listing/readback and no extra whole-file checksum pass.
// Existing readers finish on their original backend; their last close
// schedules source cleanup. No permanent replica is intentionally retained.
// DB users should use TransferSstFile to also evict idle cached readers.
// SST names are exclusively owned by this DB: no out-of-band same-name data.
// Low-level callers register immutable file size to avoid a source size query.
// An error may follow publication; inspect active_placement/cleanup_pending.
// A journal Sync error can leave publication durable despite an old in-memory
// route. The source is kept in that ambiguous case; recovery selects the
// target, and any remaining local copy is reclaimed without pulling it back.
IOStatus PushSstFileToRemote(FileSystem* fs, const std::string& file_name,
                             SstTransferResult* result = nullptr,
                             const IOOptions& options = IOOptions(),
                             IODebugContext* dbg = nullptr);

// Local staging of an already-remote SST is disabled: remote placement is
// irreversible and every SST has exactly one durable medium.
IOStatus StageSstFileToLocal(FileSystem* fs, const std::string& file_name,
                             SstTransferResult* result = nullptr,
                             const IOOptions& options = IOOptions(),
                             IODebugContext* dbg = nullptr);

// Reverse transfer. Remote placement is irreversible; this succeeds only when
// the SST is already local (a no-op) and returns NotSupported for a remote SST.
IOStatus PullSstFileToLocal(FileSystem* fs, const std::string& file_name,
                            SstTransferResult* result = nullptr,
                            const IOOptions& options = IOOptions(),
                            IODebugContext* dbg = nullptr);
// Also reports cleanup still blocked by active readers; no busy waiting.
IOStatus RetrySstTransferCleanup(FileSystem* fs, const std::string& file_name,
                                 SstTransferResult* result = nullptr);

// DB-aware variants also refresh the file metadata version and evict idle
// table readers, including max_open_files=-1 pins, to release source space.
Status TransferSstFile(DB* db, ColumnFamilyHandle* cf, uint64_t file_number,
                       SstFilePlacement destination,
                       SstTransferResult* result = nullptr);

// Engine hooks: register location from MANIFEST/file metadata without any
// storage probe. Recover/register before opening a reader. Existing explicit
// push overrides take precedence; immutable contents/size never change.
// DB callers supply a stable DB/CF scope shared with SST creation hints.
IOStatus RegisterSstFilePlacement(FileSystem* fs, const std::string& file_name,
                                  SstFilePlacement placement, uint64_t size,
                                  const std::string& budget_scope = "");
IOStatus GetSstFilePlacement(FileSystem* fs, const std::string& file_name,
                             SstFilePlacement* placement);

// Checkpoint/migration barrier for one TieredSstFileSystem instance (one DB).
// While enabled, new SST outputs of this DB are forced to the original
// backend, and no new local placement is admitted. Enabling waits until every
// local output that already started has completed routing registration, so a
// caller can enumerate live files afterwards and know that the set cannot grow
// until the barrier is cleared. Pull-to-local and Stage fail with
// NotSupported because remote placement is irreversible; a LinkFile that would
// create a new local route fails with Busy. Disabling only re-enables local
// admission; it never moves existing files. Non-tiered filesystems accept both
// operations as no-ops.
//
// This barrier is process-local and scoped to the DB path wrapper. It is not a
// substitute for cross-process quiescing of writers on other nodes.
IOStatus SetSstRemoteOnly(FileSystem* fs, bool remote_only);

// Move every SST payload known to this wrapper that is currently routed local
// to the original backend. Unlike live-file enumeration this also covers a file
// that an ingestion prepared by LinkFile but has not referenced in a MANIFEST
// edit yet. Intended to run after SetSstRemoteOnly(true), when no new local DB
// output can be admitted. A missing physical copy is skipped; other transfer
// errors are returned. Non-tiered filesystems accept it as a no-op. `migrated`,
// when non-null, receives the number of successful moves.
//
// The move is irreversible: after publication the local payload is deleted
// once existing readers release it. Remote SSTs are never pulled back.
IOStatus MigrateLocalSstsToRemote(FileSystem* fs,
                                  uint64_t* migrated = nullptr);

// Capacity-triggered migration state for one DB/CF scope. Capacity is the
// actual known bytes of SSTs whose current route is local. Retired local
// copies pinned by readers are reported through local_bytes but never keep
// capacity exhausted: once a drain migrates every currently local SST, the
// next output may use local storage again. Before a local output is created
// the scope is checked without taking the routing map lock. If the budget is
// already reached, that output goes to the original backend and one
// asynchronous drain copies all currently local SSTs of the scope to that
// backend. New outputs stay remote while a drain is running; once the active
// local bytes fall below the budget, local writes resume. Empty scope in the
// query functions aggregates all scopes.
struct SstDrainStatus {
  bool draining = false;
  // Set while capacity is still reserved for a running drain. It can remain
  // true after a failed drain that left active bytes at/above the budget.
  bool remote_only = false;
  // Known physical local bytes, including retired reader-pinned copies.
  uint64_t local_bytes = 0;
  // Known bytes of SSTs currently routed to local storage (capacity metric).
  uint64_t active_bytes = 0;
  uint64_t local_peak_bytes = 0;
  uint64_t completed_drains = 0;
  uint64_t failed_transfers = 0;
};
IOStatus GetSstDrainStatus(FileSystem* fs, const std::string& budget_scope,
                           SstDrainStatus* status);
// Waits until all currently requested migrations for the scope have finished
// (successful or still retrying is reported through failed_transfers). The
// timeout is in milliseconds and zero returns the current status immediately.
IOStatus WaitForSstDrain(FileSystem* fs, const std::string& budget_scope,
                         uint64_t timeout_ms,
                         SstDrainStatus* status = nullptr);

// Metadata-only accounting of actual known SST bytes, including retired
// reader-pinned local copies and completed prefetches. Empty directory means
// all registered paths in this routing domain. No backend probes/reservations.
struct LocalSstSpace {
  uint64_t bytes = 0;
  // Lifetime high-water of known registered bytes (all directories only).
  // Pending outputs without final metadata are not estimated.
  uint64_t peak_bytes = 0;
  uint64_t unknown_size_files = 0;
};
IOStatus GetLocalSstSpace(FileSystem* fs, const std::string& directory,
                          LocalSstSpace* space);

}  // namespace ROCKSDB_NAMESPACE

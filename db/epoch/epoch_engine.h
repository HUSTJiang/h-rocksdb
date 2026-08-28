// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//
// KSE Epoch Engine (docs/physical_sst_compaction_design.md).
//
// One engine instance per open DB with `enable_epoch_system` set. The engine
// owns, for the (single) epoch column family:
//   * the partition-organized SST index (EpochSnapshot) and its manifest
//     records;
//   * the per-route Cuckoo/Journal/tombstone state;
//   * the flush builder that materializes one SST per touched L0 partition;
//   * the scatter/sink compaction executor with its serial background loop;
//   * the KSE Get path (Cuckoo -> boundary walk -> SST probe) with an
//     optional full-L0 oracle double read;
//   * KSE-window backpressure through the WriteController.
//
// Invariant: an engine snapshot is published atomically; a reader pins
// (snapshot, SuperVersion) pairs that always stay mutually readable because
// consumed physical SSTs remain in the Version until restart.

#pragma once

#include <atomic>
#include <condition_variable>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "db/epoch/epoch_manifest_records.h"
#include "db/epoch/epoch_partition_index.h"
#include "monitoring/instrumented_mutex.h"
#include "rocksdb/epoch_slab_options.h"
#include "rocksdb/rocksdb_namespace.h"
#include "rocksdb/slice.h"
#include "rocksdb/status.h"
#include "table/epoch_slab/route_state_manager.h"
#include "table/internal_iterator.h"
#include "util/autovector.h"

namespace ROCKSDB_NAMESPACE {

class ColumnFamilyData;
class DBImpl;
class FragmentedRangeTombstoneIterator;
class MemTable;
class PinnableSlice;
class ReadCallback;
class SnapshotChecker;
class SuperVersion;
class VersionEdit;
class WriteControllerToken;
struct FileMetaData;
struct FileOptions;
struct MutableCFOptions;
struct ReadOptions;

namespace epoch {

// Benchmark observability for latest-Get physical SST probes.
uint64_t EpochLookupFileCalls();
void ResetEpochLookupFileCalls();
uint64_t EpochFallbackGets();
void ResetEpochFallbackGets();

// Immutable flush delta produced by BuildAndStage() (docs/
// epoch_publication_consistency.md section 6.4). It carries everything the
// final install transaction needs but deliberately fixes no KSE: other older
// flushes or compactions may commit first, so the KSE of every insert is
// finalized inside the writer gate against the then-latest committed
// EpochSnapshot, immediately before the batch's Manifest record is encoded.
//
// The delta travels as a process-internal attachment on the flush's
// memtable VersionEdit (VersionEdit::SetEpochFlushDelta). It is never
// encoded into the Manifest itself; the EpochManifestRecords produced at
// finalize time are what reaches the Manifest.
struct FlushEpochDelta {
  // Output SSTs grouped by L0 partition, in build order.
  std::vector<std::pair<uint64_t, SstRef>> output_refs;
  // Tombstone-only SST (sorts as the oldest L0 child of this flush).
  std::optional<SstRef> tombstone_ref;
  // Full-key hash material per affected route, in build order. The KSE of
  // each entry is finalized at commit time.
  std::map<uint64_t, std::vector<RouteKeyEntry>> route_inserts;
  // Route tombstones clipped to each affected route's bottom range.
  std::map<uint64_t, std::vector<RouteTombstone>> route_tombstones;
};

// Per-flush context handed to FlushJob. Life cycle (docs/
// epoch_publication_consistency.md sections 6.1-6.4):
//   1. DBImpl calls EpochEngine::PrepareFlushLocked() after PickMemTable
//      (db mutex held).
//   2. FlushJob::WriteLevel0Table (no mutex) calls BuildAndStage(): the
//      engine groups memtable entries per L0 partition, builds one SST per
//      touched partition plus one tombstone SST, and produces an immutable
//      FlushEpochDelta. No publishable snapshot is created and no KSE is
//      fixed at this stage.
//   3. The delta is attached to the flush's memtable edit. The actual commit
//      thread (which may not be this flush's thread: TryInstallMemtableFlushResults
//      supports commit_in_progress_ and multi-flush batches) finalizes all
//      attached deltas inside the epoch writer gate, in memtable commit
//      order, applies them to the latest committed EpochSnapshot, encodes
//      the Manifest records into the edits, and commits with one
//      LogAndApply. On success the batch's final snapshot is published once.
class EpochFlushContext {
 public:
  ~EpochFlushContext();

  Status BuildAndStage(ColumnFamilyData* cfd, const MutableCFOptions& moptions,
                       const FileOptions& fopts,
                       const std::vector<MemTable*>& mems,
                       const std::vector<SequenceNumber>& existing_snapshots,
                       SequenceNumber job_snapshot,
                       SnapshotChecker* snapshot_checker,
                       const std::vector<size_t>& mem_ids = {});

  // The immutable delta produced by BuildAndStage(); nullptr when nothing
  // was built (empty flush). Ownership moves to the caller, which attaches
  // it to the flush's memtable edit.
  std::shared_ptr<FlushEpochDelta> TakeDelta();

  // First output file number (for flush bookkeeping); 0 when nothing built.
  uint64_t first_file_number() const;

 private:
  friend class EpochEngine;
  class Impl;
  std::unique_ptr<Impl> impl_;
};

class EpochEngine {
 public:
  EpochEngine(DBImpl* db, ColumnFamilyData* cfd, EpochSlabOptions options);
  ~EpochEngine();

  EpochEngine(const EpochEngine&) = delete;
  EpochEngine& operator=(const EpochEngine&) = delete;

  // Rebuild state from replayed manifest records and the current Version.
  Status Recover(const std::vector<EpochManifestRecord>& replay);

  void StartCompactionThread();
  void StopCompactionThread();
  Status WaitForCompactionDrain(uint64_t timeout_ms);

  const EpochSlabOptions& options() const { return options_; }
  ColumnFamilyData* column_family() const { return cfd_; }
  const PartitionMap& partition_map() const { return partition_map_; }
  RouteStateManager* route_states() { return route_states_.get(); }

  std::shared_ptr<const EpochSnapshot> current_snapshot() const {
    return std::atomic_load(&published_);
  }
  uint64_t compaction_count() const {
    return compaction_count_.load(std::memory_order_relaxed);
  }
  uint64_t sink_count() const {
    return sink_count_.load(std::memory_order_relaxed);
  }
  uint64_t background_sink_count() const {
    return background_sink_count_.load(std::memory_order_relaxed);
  }

  // ---- write path (db mutex held) ----

  // Stall writers when a route's cumulative slot count (the upper bound on
  // every live KSE delta) approaches the uint16 decode window and compaction
  // has fallen behind.
  Status CheckMemtableSealAllowedLocked();
  // Notifies the compaction loop after a flush install.
  void FlushInstallDoneLocked(EpochFlushContext* ctx);

  std::unique_ptr<EpochFlushContext> PrepareFlushLocked(
      const std::vector<MemTable*>& mems);

  // ---- final install transaction (db mutex held; docs/
  // epoch_publication_consistency.md sections 6.1 and 6.4) ----

  // Writer-only gate: only final install transactions take it. Waiting for
  // the gate releases the DB mutex; readers never touch it.
  void BeginEpochInstallLocked();
  void EndEpochInstallLocked();

  // Called by MemTableList right before the batch's LogAndApply, with the db
  // mutex held. Enters the writer gate, loads the latest committed
  // EpochSnapshot, finalizes the flush deltas attached to `edit_list` in
  // memtable commit order (accurate KSE/locator/record_seq), applies them to
  // a private candidate snapshot and encodes the matching Manifest records
  // into the edits. On success the candidate stays private until
  // CompleteFlushBatchLocked() publishes it after the LogAndApply commits.
  Status FinalizeFlushBatchLocked(const autovector<VersionEdit*>& edit_list);

  // Called by MemTableList right after the batch's LogAndApply (or after a
  // failed finalize), with the db mutex held. Publishes the finalized batch
  // snapshot exactly once on success; on failure it simply destroys the
  // private candidate (no old snapshot is ever restored). Always exits the
  // writer gate.
  void CompleteFlushBatchLocked(const Status& s);

  // Publishes `next` as the committed snapshot: updates the column family's
  // SuperVersion-bound view and the writer-visible latest pointer in one
  // step (db mutex held).
  void PublishSnapshotLocked(std::shared_ptr<const EpochSnapshot> next);

  // ---- read path (no db mutex) ----

  Status Get(const ReadOptions& read_options, SuperVersion* sv,
             SequenceNumber snapshot, bool is_latest, const Slice& key,
             PinnableSlice* value, ReadCallback* callback);

  Status FullL0OracleGet(const ReadOptions& read_options, SuperVersion* sv,
                         SequenceNumber snapshot, const Slice& key,
                         PinnableSlice* value, ReadCallback* callback);

  // ---- background compaction ----

  // Pick + execute one compaction (compaction thread and tests). Returns
  // false when nothing is ready.
  bool RunOneCompaction();

  // Test hooks for the transient physical-SST reservation boundary.
  bool TEST_TryReserveCompactionFiles(const std::vector<SstRef>& files) {
    return TryReserveCompactionFiles(files);
  }
  void TEST_ReleaseCompactionFiles(const std::vector<SstRef>& files) {
    ReleaseCompactionFiles(files);
  }

 private:
  friend class EpochFlushContext::Impl;
  Status ExecuteCompactionTree(const CompactionTreePlan& plan);
  bool TryReserveCompactionFiles(const std::vector<SstRef>& files);
  void ReleaseCompactionFiles(const std::vector<SstRef>& files);
  void CompactionLoop();
  void NotifyCompaction();
  void MaybeUpdateBackpressureLocked();
  void AttachPendingToEdit(VersionEdit* edit,
                           std::vector<EpochManifestRecord>* records);
  // Custom SST builder shared by flush/scatter/sink.
  Status BuildSstFromEntries(
      const MutableCFOptions& moptions, const FileOptions& fopts,
      InternalIterator* point_iter,
      std::vector<std::unique_ptr<FragmentedRangeTombstoneIterator>>
          range_del_iters,
      bool write_range_tombstones, uint64_t file_number, FileMetaData* meta,
      const std::vector<SequenceNumber>& snapshots, SequenceNumber job_snapshot,
      SnapshotChecker* snapshot_checker,
      bool preserve_range_tombstones = false);

  DBImpl* db_;
  ColumnFamilyData* cfd_;
  EpochSlabOptions options_;
  PartitionMap partition_map_;
  std::unique_ptr<RouteStateManager> route_states_;

  std::shared_ptr<const EpochSnapshot> published_;
  // Private candidate of the flush batch currently being finalized inside
  // the writer gate. Non-null only between FinalizeFlushBatchLocked() and
  // CompleteFlushBatchLocked().
  std::shared_ptr<const EpochSnapshot> flush_batch_candidate_;
  // Writer-only install gate state; guarded by the DB mutex. The cond var
  // is created lazily against the DB mutex because some unit tests build a
  // bare engine without a DBImpl.
  std::unique_ptr<InstrumentedCondVar> install_cv_;
  bool epoch_install_in_progress_ = false;

  std::thread compaction_thread_;
  std::condition_variable compaction_cv_;
  std::mutex compaction_mu_;
  bool stop_compaction_ = false;
  std::mutex compaction_exec_mu_;
  std::mutex compacting_files_mu_;
  std::set<uint64_t> compacting_files_;
  std::atomic<bool> notify_compaction_requested_{false};
  std::atomic<uint64_t> compaction_count_{0};
  std::atomic<uint64_t> sink_count_{0};
  std::atomic<uint64_t> background_sink_count_{0};
  std::atomic<uint64_t> next_record_seq_{1};

  // Deferred recovery manifest writes (a fresh config record must not
  // LogAndApply inside DBImpl::Recover; they ride along with the first
  // post-recovery manifest edit instead).
  std::mutex pending_mu_;
  std::vector<EpochManifestRecord> pending_records_;
  // L0 files that the rebuilt index proves unreachable; reclaimed via the
  // first post-recovery edit.
  std::vector<uint64_t> pending_l0_reclaim_;
  std::vector<uint64_t> pending_l0_delete_;  // physical deletions
  // Deferred records/reclaims consumed by the CURRENT flush batch's finalize
  // (writer gate). Restored to the pending lists when that batch aborts so
  // an aborted batch can never lose the Manifest config record.
  std::vector<EpochManifestRecord> batch_deferred_records_;
  std::vector<uint64_t> batch_deferred_reclaim_;
  // Restores the deferred records/reclaims consumed by the current batch
  // (writer gate held).
  void RestoreDeferredOnAbortLocked();

  // Backpressure token (db mutex protects the pointer).
  std::unique_ptr<WriteControllerToken> stop_token_;
  bool pressure_backpressure_active_ = false;
  std::atomic<uint64_t> backpressure_count_{0};
};

// RAII guard for the writer-only epoch install gate (docs/
// epoch_publication_consistency.md section 6.1). The gate serializes the
// final install transactions of flush batches and scatter/sink compactions.
// It is guarded by the DB mutex; waiting for the gate releases the DB mutex
// through the condition variable, which is what makes it safe to hold the
// gate across LogAndApply (no second mutex exists to create a lock-order
// cycle with).
class EpochInstallGuard {
 public:
  explicit EpochInstallGuard(EpochEngine* engine) : engine_(engine) {
    engine_->BeginEpochInstallLocked();
  }
  ~EpochInstallGuard() { engine_->EndEpochInstallLocked(); }
  EpochInstallGuard(const EpochInstallGuard&) = delete;
  EpochInstallGuard& operator=(const EpochInstallGuard&) = delete;

 private:
  EpochEngine* engine_;
};

}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE

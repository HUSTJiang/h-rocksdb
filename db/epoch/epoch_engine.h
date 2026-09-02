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
#include <chrono>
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

#include "db/epoch/capacity_coordinator.h"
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

// Observability (docs/epoch_get_and_cuckoo_capacity_design.md section 14).
// Get-branch counters are sampled on the hot path; the sampling shift can be
// forced to zero for exact test assertions.
void SetEpochGetStatsSamplingShift(uint32_t shift);

struct EpochEngineMetrics {
  // ---- Get branches ----
  uint64_t get_cuckoo_hit = 0;
  uint64_t get_authoritative_miss = 0;
  uint64_t get_partial_clean_lookup = 0;
  uint64_t get_partial_dirty_fallback = 0;
  uint64_t get_untrusted_fallback = 0;
  uint64_t get_direct_probe_full_key_miss = 0;
  uint64_t get_fallback_sst_probes = 0;
  uint64_t get_bottom_sst_probes = 0;
  uint64_t get_logical_slots_skipped = 0;
  // ---- route state ----
  uint64_t routes_available = 0;
  uint64_t routes_partially_untrusted = 0;
  uint64_t routes_untrusted = 0;
  uint64_t dirty_bucket_count = 0;
  uint64_t trust_loss_insert_failure = 0;
  uint64_t trust_loss_dirty_threshold = 0;
  uint64_t trust_loss_eviction = 0;
  // ---- capacity ----
  uint64_t capacity_limit_q = 0;
  uint64_t resident_capacity = 0;
  uint64_t build_reservation = 0;
  uint64_t retired_capacity = 0;
  uint64_t accounted_capacity = 0;
  uint64_t eviction_count = 0;
  uint64_t capacity_admission_failure = 0;
  // ---- rebuild ----
  uint64_t preflight_count = 0;
  uint64_t rebuild_success = 0;
  uint64_t rebuild_failure = 0;
  uint64_t catchup_overflow = 0;
  uint64_t grow_success = 0;
  uint64_t rebuild_inflight = 0;
};

// One capacity transfer recorded inside a publication transaction. Applied
// in order at publication: a fresh build's kBuild reservation is promoted to
// resident and the replaced generation is moved to retired (docs section
// 7.3: one generation belongs to exactly one account).
struct RouteCapacityTransition {
  uint64_t route = 0;
  std::shared_ptr<CapacityToken> old_token;
  std::shared_ptr<CapacityToken> new_token;
};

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

  // ---- capacity / trust management (docs/
  // epoch_get_and_cuckoo_capacity_design.md sections 7-10) ----

  const CapacityCoordinator* capacity_coordinator() const {
    return capacity_.get();
  }
  // Runs one monitor pass: eviction at the 90% watermark, then preflight +
  // formal rebuild/grow admission + build + publish for the best candidate.
  // Called by the capacity thread and by tests.
  void RunCapacityMonitorOnce();
  // Wakes the capacity monitor (watermark events, finalize completion).
  void NotifyCapacityMonitor();
  // Blocks until no rebuild job is in flight and the monitor is idle.
  void WaitForCapacityMonitorIdle();

  EpochEngineMetrics GetMetrics() const;

  // Test hooks.
  const RouteState* TEST_RouteState(uint64_t route) const {
    return current_snapshot()->route_state(route);
  }

  // Test hooks for the transient physical-SST reservation boundary.
  bool TEST_TryReserveCompactionFiles(const std::vector<SstRef>& files) {
    return TryReserveCompactionFiles(files);
  }
  void TEST_ReleaseCompactionFiles(const std::vector<SstRef>& files) {
    ReleaseCompactionFiles(files);
  }

 private:
  friend class EpochFlushContext::Impl;

  // Formal rebuild/grow job: at most one per route (rebuild_inflight dedup,
  // docs section 10.3). Guarded by capacity_mu_.
  struct RouteRebuildJob {
    uint64_t route = 0;
    uint64_t source_generation = 0;
    uint64_t build_capacity = 0;
    bool is_grow = false;
    std::shared_ptr<CapacityToken> reservation;  // kBuild account
    std::vector<RouteKeyEntry> captured_keys;    // preflight live-key set
    uint64_t captured_generation = 0;
  };

  Status ExecuteCompactionTree(const CompactionTreePlan& plan);
  bool TryReserveCompactionFiles(const std::vector<SstRef>& files);
  void ReleaseCompactionFiles(const std::vector<SstRef>& files);
  void CompactionLoop();
  void CapacityLoop();
  void NotifyCompaction();
  void MaybeUpdateBackpressureLocked();
  void AttachPendingToEdit(VersionEdit* edit,
                           std::vector<EpochManifestRecord>* records);

  // Applies the recorded capacity transitions of one publication (writer
  // gate / DB mutex held): promote fresh reservations to resident and move
  // replaced generations to retired (docs sections 6.5 and 7.3).
  void ApplyCapacityTransitions(
      const std::vector<RouteCapacityTransition>& transitions);
  // Preflight of one candidate route: dedup replay of the canonical key log
  // (the Manifest snapshot + delta equivalent), exact build capacity and
  // generation capture. Read-only: no state change, no reservation, no task
  // (docs section 10.2).
  struct PreflightResult {
    uint64_t route = 0;
    uint64_t captured_generation = 0;
    uint64_t unique_keys = 0;
    uint64_t build_capacity = 0;
    bool is_grow = false;
    std::vector<RouteKeyEntry> live_keys;
  };
  bool PreflightCandidate(const std::shared_ptr<const EpochSnapshot>& snapshot,
                          uint64_t route, bool is_grow,
                          PreflightResult* out);
  // Formal request transaction (docs section 10.3): verify watermarks,
  // reserve the exact Cbuild, publish/enforce source Untrusted when needed,
  // enqueue. All-or-nothing; dedup per (route, source generation).
  bool AdmitRebuildJob(const PreflightResult& pre);
  // Builds one table of exactly Cbuild and replays the catch-up deltas.
  // Returns false when the candidate must be discarded (overflow, insert
  // failure, generation gap) - the reservation is released and the route
  // stays Untrusted (docs section 10.4).
  bool BuildAndPublishRebuildJob(RouteRebuildJob* job);

  // Whole-route eviction until the accounted capacity drops below the
  // 75% target (docs sections 7.4 and 9.2).
  void EvictToTarget(const std::shared_ptr<const EpochSnapshot>& snapshot);
  // One eviction transaction: publish Untrusted/nullptr for the victim and
  // retire its generation, all inside the writer gate (docs section 6.5).
  Status EvictRouteOnce(uint64_t route);
  // Bounded catch-up ring replay of one route (docs section 10.4). Returns
  // false when the ring no longer covers (from_gen, current].
  static bool CollectCatchUpChanges(const RouteState* state,
                                    uint64_t from_generation,
                                    std::vector<RouteCuckooChange>* out);

  void RecordTrustLossMetrics(const RouteApplyInfo& info);

  // Hotness sampling (docs sections 5.6 and 9.1): thread-local sampled,
  // shard-free per-route counters drained by the monitor for scoring.
  void RecordRouteFallbackCost(uint64_t route, uint64_t probes);
  uint64_t DrainRouteHeat(uint64_t route);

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

  // ---- capacity / trust management state ----
  // Shared with every capacity token: route states pinned by old
  // snapshots can outlive the engine (see CapacityToken).
  std::shared_ptr<CapacityCoordinator> capacity_;
  std::thread capacity_thread_;
  std::condition_variable capacity_cv_;
  mutable std::mutex capacity_mu_;
  std::mutex capacity_exec_mu_;
  bool stop_capacity_ = false;
  std::atomic<bool> capacity_notify_{false};
  std::map<uint64_t, RouteRebuildJob> rebuild_jobs_;
  std::map<uint64_t, std::chrono::steady_clock::time_point> candidate_since_;
  // Transitions of the flush batch currently being finalized (writer gate).
  std::vector<RouteCapacityTransition> batch_transitions_;
  // Per-route sampled fallback heat (docs section 9.1).
  std::vector<std::atomic<uint64_t>> route_heat_;
  // Metrics (relaxed atomics; sampled on the Get hot path).
  struct MetricsCounters {
    std::atomic<uint64_t> get_cuckoo_hit{0};
    std::atomic<uint64_t> get_authoritative_miss{0};
    std::atomic<uint64_t> get_partial_clean_lookup{0};
    std::atomic<uint64_t> get_partial_dirty_fallback{0};
    std::atomic<uint64_t> get_untrusted_fallback{0};
    std::atomic<uint64_t> get_direct_probe_full_key_miss{0};
    std::atomic<uint64_t> get_fallback_sst_probes{0};
    std::atomic<uint64_t> get_bottom_sst_probes{0};
    std::atomic<uint64_t> get_logical_slots_skipped{0};
    std::atomic<uint64_t> trust_loss_insert_failure{0};
    std::atomic<uint64_t> trust_loss_dirty_threshold{0};
    std::atomic<uint64_t> trust_loss_eviction{0};
    std::atomic<uint64_t> eviction_count{0};
    std::atomic<uint64_t> capacity_admission_failure{0};
    std::atomic<uint64_t> preflight_count{0};
    std::atomic<uint64_t> rebuild_success{0};
    std::atomic<uint64_t> rebuild_failure{0};
    std::atomic<uint64_t> catchup_overflow{0};
    std::atomic<uint64_t> grow_success{0};
  };
  MetricsCounters metrics_;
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

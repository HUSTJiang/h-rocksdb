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
#include <deque>
#include <list>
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
#include "db/epoch/prestage_buffer.h"
#include "monitoring/instrumented_mutex.h"
#include "rocksdb/compaction_job_stats.h"
#include "rocksdb/epoch_slab_options.h"
#include "rocksdb/rocksdb_namespace.h"
#include "rocksdb/slice.h"
#include "rocksdb/status.h"
#include "table/epoch_slab/route_handle_state_manager.h"
#include "table/epoch_slab/route_state_manager.h"
#include "table/internal_iterator.h"
#include "util/autovector.h"

namespace ROCKSDB_NAMESPACE {

class ColumnFamilyData;
class Compaction;
class CompactionJob;
class DBImpl;
class JobContext;
class LogBuffer;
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

// Get fast-path rdtsc stage profiler (enabled with EPOCH_GET_PROF=1).
bool EpochGetProfEnabled();
uint64_t EpochGetProfStart();
void EpochGetProfTotal(uint64_t t0);
std::string EpochGetProfReport();

// Observability (docs/epoch_get_and_cuckoo_capacity_design.md section 14).
// Get-branch counters are sampled on the hot path; the sampling shift can be
// forced to zero for exact test assertions.
void SetEpochGetStatsSamplingShift(uint32_t shift);

struct EpochEngineMetrics {
  // ---- Get branches ----
  uint64_t get_cuckoo_hit = 0;
  uint64_t get_probe_exact_hit = 0;
  uint64_t get_probe_candidate = 0;
  uint64_t get_probe_clean_miss = 0;
  uint64_t get_probe_untrusted = 0;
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
  // ---- sink shrink (docs/route_cuckoo_collision_and_shrink_design.md) ----
  uint64_t shrink_hint_count = 0;
  uint64_t shrink_success = 0;
  uint64_t shrink_failure = 0;
  uint64_t shrink_cancelled = 0;
  // ---- compaction coordinator (docs/compaction_optimization_design.md
  // section 12) ----
  uint64_t plan_count = 0;
  uint64_t reservation_success = 0;
  uint64_t reservation_failure = 0;
  uint64_t active_jobs = 0;
  uint64_t install_queue_depth = 0;
  uint64_t stale_plan_retry = 0;
  uint64_t compaction_job_count = 0;
  uint64_t job_input_sst_count = 0;
  uint64_t job_input_sst_bytes = 0;
  uint64_t job_output_sst_count = 0;
  uint64_t job_output_sst_bytes = 0;
  uint64_t job_run_time_ns = 0;
  uint64_t trivial_move_count = 0;
  uint64_t trivial_move_bytes = 0;
  uint64_t metadata_only_count = 0;
  uint64_t worker_count = 0;
  uint64_t worker_utilization_ns = 0;
  uint64_t jobs_in_flight = 0;
  uint64_t overlap_rejection_count = 0;
  uint64_t output_backpressure_ns = 0;
  uint64_t install_count = 0;
  uint64_t install_ns = 0;
  uint64_t install_apply_ns = 0;
  uint64_t install_apply_scatter_ns = 0;
  uint64_t install_apply_sink_ns = 0;
  uint64_t install_resolve_ns = 0;
  uint64_t install_sinkloop_ns = 0;
  uint64_t install_encode_ns = 0;
  uint64_t install_logapply_ns = 0;
  uint64_t manifest_bytes = 0;
  uint64_t cow_levels_copied = 0;
  uint64_t cow_partition_directories_copied = 0;
  uint64_t cow_partition_lists_copied = 0;
  uint64_t bottom_chunks_copied = 0;
  uint64_t route_chunks_copied = 0;
  uint64_t tombstone_list_copied = 0;
  // ---- PreStage buffer (docs/prestage_buffer_design.md section 15) ----
  uint64_t prestage_get_hit = 0;
  uint64_t prestage_get_miss = 0;
  uint64_t prestage_direct_sst_probe = 0;
  uint64_t prestage_false_candidate_fallback = 0;
  uint64_t prestage_partial_dirty_fallback = 0;
  uint64_t prestage_untrusted_fallback = 0;
  uint64_t prestage_fallback_sst_probes = 0;
  uint64_t prestage_collision_groups = 0;
  uint64_t prestage_collision_keys = 0;
  uint64_t prestage_entries = 0;
  uint64_t prestage_capacity = 0;
  uint64_t prestage_dirty_buckets = 0;
  uint64_t prestage_predictive_growth = 0;
  uint64_t prestage_blocking_growth = 0;
  uint64_t prestage_growth_failed = 0;
  uint64_t prestage_visible_sst_count = 0;
  uint64_t prestage_seal_count = 0;
  uint64_t prestage_scatter_count = 0;
  // ---- flush/install segments (write-path only; never touched by Get) ----
  uint64_t flush_count = 0;
  uint64_t flush_snapshot_clone_ns = 0;
  uint64_t flush_route_apply_ns = 0;
  uint64_t manifest_encode_ns = 0;
  uint64_t manifest_encode_count = 0;
  uint64_t scatter_job_count = 0;
  uint64_t scatter_job_ns = 0;
  uint64_t sink_job_count = 0;
  uint64_t sink_job_ns = 0;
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

// Immutable physical facts produced by flush/compaction workers.  A patch is
// either committed in full at the publication point or discarded as stale.
struct FileFact {
  uint64_t file_number = 0;
  uint32_t level = 0;
  uint64_t partition = 0;
  uint64_t file_size = 0;
  uint64_t smallest_seqno = 0;
  uint64_t largest_seqno = 0;
  std::string smallest_internal_key;
  std::string largest_internal_key;
};

struct EnterDescriptor {
  uint64_t route = 0;
  KeyIdentity identity;
  std::string key;
  uint64_t source_file = 0;
  uint64_t sequence = 0;
  uint64_t ordinal = 0;
};

struct RelocateDescriptor {
  uint64_t route = 0;
  Handle handle = kHandleNull;
  uint64_t expected_file = 0;
  uint64_t output_file = 0;
  bool empty = false;
};

struct ExitDescriptor {
  uint64_t route = 0;
  KeyIdentity identity;
  std::string key;
  Handle expected_handle = kHandleNull;
  uint64_t expected_file = 0;
};

struct MetadataPatch {
  uint64_t base_record_seq = 0;
  std::map<uint64_t, uint64_t> base_route_generation;
  std::vector<FileFact> files_add;
  std::vector<FileFact> files_remove;
  std::vector<EnterDescriptor> logical_enter;
  std::vector<RelocateDescriptor> physical_relocate;
  std::vector<ExitDescriptor> logical_exit;
  std::vector<std::pair<uint64_t, uint64_t>> prestage_fifo_delta;
  std::vector<RouteTombstone> tombstones;
  std::set<uint64_t> trust_loss_routes;
};

// ---- compaction coordinator types (docs/compaction_optimization_design.md)
//
// The four reservation domains a task must hold exclusively for its whole
// lifecycle (design section 4). Two tasks may run concurrently only when all
// four domains are pairwise disjoint.
struct CompactionReservation {
  // Non-zero physical input file numbers.
  std::vector<uint64_t> physical_files;
  // (level, partition) prefixes the task consumes.
  std::vector<std::pair<uint32_t, uint64_t>> logical_inputs;
  // Routes whose bottom SST lists the task reads and rewrites.
  std::vector<uint64_t> bottom_routes;
  // Routes whose Cuckoo/sink-shift state the task mutates.
  std::vector<uint64_t> route_mutations;
};

// Internal namespace-level task record. The coordinator owns the lifetime:
// plan -> (optional physical job on a worker) -> install -> release.
struct CompactionTask {
  enum class Kind : uint32_t {
    kPhysicalTree = 0,   // merge required: runs on a worker
    kScatterTrivial = 1, // metadata-only scatter trivial move
    kSinkTrivial = 2,    // metadata-only sink trivial move
  };
  using Leaf = std::pair<uint32_t, uint64_t>;

  Kind kind = Kind::kPhysicalTree;
  CompactionTreePlan plan;
  // S0: the immutable plan snapshot. Install validation runs against the
  // latest committed snapshot; a stale plan is discarded, never rebased.
  std::shared_ptr<const EpochSnapshot> source;
  uint64_t source_record_seq = 0;
  CompactionReservation reservation;
  bool has_sink = false;
  // Standalone PickSink task (not a tree with sink leaves); background ==
  // opportunistic low-load sink (metrics routing).
  bool standalone_sink = false;
  bool background_sink = false;
  std::set<uint64_t> sink_routes;
  std::set<Leaf> leaves;
  std::vector<SstRef> merge_inputs;
  std::map<uint64_t, std::vector<SstRef>> bottom_inputs;
  std::map<uint64_t, std::vector<SstRef>> bottom_keeps;
  // One entry per final leaf, in ascending key order. Non-bottom (stage)
  // leaves hold at most one SST so FIFO slots keep their 1:1 KSE arithmetic;
  // bottom leaves hold one SST per target_file_size split of the sink
  // overlap-merge output (range-disjoint, still binary-searchable).
  std::map<Leaf, std::vector<SstRef>> outputs;
  TrivialMoveCandidate trivial;

  // Physical job state; only touched by the owning worker after Prepare
  // handed them over, cleaned up by the coordinator.
  std::unique_ptr<Compaction> compaction;
  std::unique_ptr<CompactionJob> job;
  std::unique_ptr<JobContext> job_context;
  std::unique_ptr<LogBuffer> log_buffer;
  std::unique_ptr<std::list<uint64_t>::iterator> pending_output;
  CompactionJobStats job_stats;
  bool native_registered = false;
  bool native_scheduled = false;
  Status run_status;  // CompactionJob::Run() outcome / extraction failure
  uint64_t job_run_ns = 0;

  // Section 11.2/11.3: precomputed final leaf ranges and immutable physical
  // metadata facts, all produced outside the writer gate.
  std::vector<std::pair<Leaf, KeyRange>> ordered_leaves;
  std::vector<std::string> subcompaction_boundaries;
  std::shared_ptr<MetadataPatch> metadata_patch;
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
  std::shared_ptr<MetadataPatch> metadata_patch;
  // Output SSTs grouped by L0 partition, in build order.
  std::vector<std::pair<uint64_t, SstRef>> output_refs;
  // Tombstone-only SST (sorts as the oldest L0 child of this flush).
  std::optional<SstRef> tombstone_ref;
  // Route tombstones clipped to each affected route's bottom range.
  std::map<uint64_t, std::vector<RouteTombstone>> route_tombstones;

  // ---- PreStage buffer fields (docs/prestage_buffer_design.md) ----

  // One unpartitioned PreStage SST produced by the flush, with the unique
  // slab keys it carries. A flush normally yields exactly one slot; when
  // the memtable output exceeds target_file_size_base the flush is rolled
  // into several slots (same threshold as a default flush), each counting
  // toward the fanout window independently.
  struct PrestageSlot {
    SstRef ref;
    std::vector<std::string> keys;
  };
  std::vector<PrestageSlot> prestage_slots;
  // Prebuilt scatter of a window that this flush's install completes. Built
  // outside the gate in BuildAndStage; validated against the writer state
  // (source generation + consumed file list) inside the gate.
  struct PrestageScatter {
    uint64_t source_generation = 0;
    // Fully materialized route metadata built together with the scatter SSTs.
    // Install only validates this patch against the pinned snapshot.
    std::shared_ptr<MetadataPatch> metadata_patch;
    // File numbers consumed by the scatter (the sealed PreStage slots, plus
    // this flush's own SST when the window completes with it).
    std::vector<uint64_t> consumed;
    std::vector<std::pair<uint64_t, SstRef>> partition_refs;
    // All routes that had keys in the consumed window (even if they have no
    // new data in this scatter). These routes need a retire-only sink to
    // retire handles pointing to consumed files.
    std::vector<uint64_t> affected_routes;
  };
  std::shared_ptr<PrestageScatter> prestage_scatter;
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
  HandleStateManager* handle_states() { return handle_states_.get(); }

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

  // Shared per-delta application used by both the flush writer gate and the
  // recovery-flush install: tombstone lane, stage-0 outputs, per-route
  // handle allocations (stage sources and PreStage window slots share one
  // route table) and the PreStage window scatter/slot block. Appends
  // Version AddFile/DeleteFile entries to `edit` and epoch records to
  // `records`; route-capacity transitions are returned through the out
  // vector for the caller to apply or discard. `*next_io` is cloned from
  // `current` on first use and mutated in place afterwards.
  // Record sequence numbers are NOT stamped here; the caller stamps them
  // from next_record_seq_ in true commit order.
  Status ApplyOneFlushDeltaLocked(
      VersionEdit* edit, FlushEpochDelta* delta, const EpochSnapshot& current,
      std::shared_ptr<EpochSnapshot>* next_io,
      std::vector<EpochManifestRecord>* records,
      std::vector<RouteCapacityTransition>* transitions,
      std::vector<PrestageBuffer::Undo>* undos);

  // One route's handle publication for a flush batch: allocates one handle
  // per source SST, moves the batch keys onto the new handles and advances
  // the route generation by one. On handle-namespace exhaustion the route
  // is synchronously rebased (dense handle reassignment, which also grows
  // the table) and the flush retried once; a second Aborted fails the batch
  // (the existing abort machinery retries the flush later).
  Status ApplyHandleFlushForRouteLocked(
      uint64_t route,
      std::vector<HandleStateManager::FlushSource> sources,
      std::vector<RouteTombstone> tombstones, EpochSnapshot* next,
      std::vector<EpochManifestRecord>* records,
      std::vector<RouteCapacityTransition>* transitions);

  // Synchronously rebases one route when its handle namespace is close to
  // Synchronously rebases one route when its handle namespace is close to
  // exhaustion (docs/handle_locator_design.md section 6.3): dense handle
  // reassignment over the live files, fresh right-sized table, single-node
  // log rewrite, published as one kHandleSnapshot record. No-op unless the
  // route needs it; a failed rebase keeps the old view (reads fall back)
  // and reports OK so the caller can proceed degraded.
  Status MaybeRebaseRouteLocked(
      uint64_t route, EpochSnapshot* next,
      std::vector<EpochManifestRecord>* records,
      std::vector<RouteCapacityTransition>* transitions);

  // Newest-file locator for rebase (handle design section 14.3): resolves
  // the physical SST holding the newest version of `slab_key` among the
  // route's non-bottom files, newest first. Returns NotFound when no
  // non-bottom file can hold the key (bottom-resident: legitimately dropped
  // from the rebuilt image); any other failure aborts the rebase. A stale
  // homing only costs a fallback probe, never correctness.
  Status LocateNewestInRoute(uint64_t route, const std::string& slab_key,
                             const EpochSnapshot& snap,
                             uint64_t* file_number);

  // Stamps `records` with a fresh record sequence and merges them into the
  // epoch blob already carried by `edit` (a recovery VersionEdit may
  // accumulate several installs; each call consumes a distinct sequence so
  // Manifest replay order stays deterministic). Returns the stamped
  // sequence for snapshot bookkeeping.
  Status AppendEpochRecordsToEdit(VersionEdit* edit,
                                   std::vector<EpochManifestRecord>* records,
                                   uint64_t* seq_out);

  // EncodeRecords + write-path manifest-encode accounting (skipped during
  // WAL-recovery install so open replay never pollutes live metrics).
  void EncodeRecordsCounted(const std::vector<EpochManifestRecord>& records,
                            std::string* blob);

  // Installs a recovery-flush delta (WAL-replay memtable flushed by
  // WriteLevel0TableForRecovery) into the epoch view and the recovery
  // VersionEdit. Single-threaded: no gate, no SuperVersion install; the
  // snapshot is published directly and capacity transitions applied inline.
  // The encoded records are MERGED into any epoch blob the edit already
  // carries so multiple recovery flushes sharing one VersionEdit stay
  // complete. On error the DB open must fail; no rollback is performed.
  Status InstallRecoveryFlushDelta(std::shared_ptr<FlushEpochDelta> delta,
                                   VersionEdit* edit);

  // Adopts Version-L0 SSTs that no epoch structure references (e.g. files
  // built by a pre-fix recovery flush) into stage-0 slots via a mini
  // scatter, and removes the originals from the Version. Files containing
  // range deletions are NOT adopted (the mini scatter drops them); they are
  // un-queued from the reclaim list and left visible to the vanilla path
  // with a warning. Adopted files are also un-queued from the reclaim list
  // so a later install can no longer unlink live data.
  Status AdoptUnindexedL0Files(VersionEdit* edit);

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

  // Pick + execute one compaction task synchronously (compaction test
  // driver, WaitForCompactionDrain and single-threaded executors). Returns
  // false when nothing is ready or the coordinator is busy. Trivial moves
  // and metadata-only tasks take the same pipeline as physical jobs.
  bool RunOneCompaction();

  // Number of physical CompactionJob workers the coordinator may run
  // concurrently (design section 3.2).
  uint32_t compaction_worker_count() const { return num_workers_; }

  // True when no task is planned, running, or waiting for install and no
  // reservation is held (design section 5: the drain barrier).
  bool TEST_CoordinatorIdle();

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
  // Test hook: number of routes currently holding an unconsumed sink
  // shrink hint (docs/route_cuckoo_collision_and_shrink_design.md section 7).
  uint64_t TEST_PendingShrinkHints() const {
    std::lock_guard<std::mutex> cl(capacity_mu_);
    return shrink_hints_.size();
  }
  // Test hook: reserve build capacity directly to simulate external budget
  // pressure (shrink admission tests). The caller owns the token.
  std::shared_ptr<CapacityToken> TEST_ReserveBuild(uint64_t route,
                                                   uint64_t capacity) {
    return capacity_ == nullptr
               ? nullptr
               : capacity_->TryReserveBuild(route, capacity,
                                            BuildAdmission::kForeground);
  }

  // Test hook: the currently published immutable PreStage view (nullptr
  // when the buffer is disabled or nothing has been published yet).
  std::shared_ptr<const PrestageView> TEST_PrestageView() const {
    if (!options_.enable_epoch_prestage_buffer) return nullptr;
    auto snap = current_snapshot();
    if (snap == nullptr) return nullptr;
    // Compatibility inspection object only: the prestage window is physical
    // metadata; its keys live in per-route Handle-Locator tables.  In
    // particular, this view deliberately has no independent Cuckoo index.
    auto view = std::make_shared<PrestageView>();
    view->generation = snap->record_seq();
    view->slots = snap->PrestageSlots();
    view->trust_state = RouteTrustState::kAvailable;
    return view;
  }
  // Test hook: canonical live-key count of the PreStage writer state.
  uint64_t TEST_PrestageLiveCount() const {
    return 0;
  }

  // Test hooks for the transient physical-SST reservation boundary.
  bool TEST_TryReserveCompactionFiles(const std::vector<SstRef>& files) {
    CompactionReservation r;
    for (const auto& file : files) {
      if (file.file_number != 0) r.physical_files.push_back(file.file_number);
    }
    return TryReserve(r);
  }
  void TEST_ReleaseCompactionFiles(const std::vector<SstRef>& files) {
    CompactionReservation r;
    for (const auto& file : files) {
      if (file.file_number != 0) r.physical_files.push_back(file.file_number);
    }
    ReleaseReservation(r);
  }

  // Test hooks for the full four-domain reservation surface (design
  // section 4).
  bool TEST_TryReserve(const CompactionReservation& r) { return TryReserve(r); }
  void TEST_Release(const CompactionReservation& r) { ReleaseReservation(r); }

  // Test hook: planner-visible trivial move decision for the current first
  // scatter/sink, including the physical range-tombstone proof.
  bool TEST_TryScatterTrivialMove(TrivialMoveCandidate* out);
  bool TEST_TrySinkTrivialMove(uint64_t route, TrivialMoveCandidate* out);

  // Test hooks: plan one task (holding its reservation) and validate any
  // plan against an arbitrary snapshot (design sections 5 and 13.1).
  std::unique_ptr<CompactionTask> TEST_PlanNextTask(bool allow_background_sink);
  // Stress hooks: plan a task over a caller-synthesized (still
  // prefix-consistent) scatter tree and publish it through the normal
  // install path (design section 13.1 scatter-trivial coverage: natural
  // cascades fuse closing children, so a standalone flat [e,e,e,p] root
  // is otherwise unreachable by external writes).
  std::unique_ptr<CompactionTask> TEST_StressPlanScatter(
      const CompactionTreePlan& plan);
  Status TEST_StressExecuteTask(std::unique_ptr<CompactionTask> task);
  Status TEST_ValidateTask(const CompactionTask& task,
                           const EpochSnapshot& current) const {
    return ValidateTaskAgainst(task, current);
  }

 private:
  friend class EpochFlushContext::Impl;

  // Formal rebuild/grow/shrink job: at most one per route (rebuild_inflight
  // dedup, docs section 10.3). Guarded by capacity_mu_.
  struct RouteRebuildJob {
    enum class Kind : uint8_t { kRebuild = 0, kGrow = 1, kShrink = 2 };
    uint64_t route = 0;
    uint64_t source_generation = 0;
    uint64_t build_capacity = 0;
    Kind kind = Kind::kRebuild;
    // Shrink only: the source generation's capacity tier, against which the
    // 35% re-validation runs (docs/route_cuckoo_collision_and_shrink_design.md
    // section 9).
    uint64_t source_capacity = 0;
    std::shared_ptr<CapacityToken> reservation;  // kBuild account
    std::vector<RouteKeyEntry> captured_keys;    // preflight live-key set
    uint64_t captured_generation = 0;
    bool is_grow() const { return kind == Kind::kGrow; }
  };

  // ---- compaction coordinator pipeline (design sections 3-8) ----
  uint32_t ResolveWorkerCount() const;
  // Engine/job metrics for one installed task (design section 12).
  void RecordInstalledTaskMetrics(const CompactionTask& task);
  // Plan one independent task from the latest snapshot, or nullptr when no
  // unreserved work exists. Metadata-only: never opens an SST, never takes
  // the DB mutex (section 11.7).
  std::unique_ptr<CompactionTask> PlanNextTask(bool allow_background_sink);
  // Plan one scatter task from a caller-supplied tree (shared by the
  // planner loop and the stress hook; sections 6 and 4).
  std::unique_ptr<CompactionTask> PlanScatterTask(
      const std::shared_ptr<const EpochSnapshot>& snapshot,
      CompactionTreePlan plan);
  // Builds the immutable metadata facts for a metadata-only/trivial task.
  // This is deliberately executed by the planner, outside the publication
  // gate; InstallTaskBatch only validates and applies the resulting patch.
  Status BuildTrivialTaskPatch(CompactionTask* task);
  // Coordinator-side physical job construction under the DB mutex: native
  // Compaction, registration, pending outputs and CompactionJob::Prepare.
  Status PreparePhysicalTask(CompactionTask* task);
  // Worker-side lock-free execution: CompactionJob::Run + output
  // extraction + section 11.2 dedup.
  void RunPhysicalTaskOnWorker(CompactionTask* task);
  // One DB-mutex + writer-gate transaction. Trivial tasks are batched into
  // a single publication (section 11.1); tasks that fail validation are
  // discarded without affecting the others (section 10.1).
  Status InstallTaskBatch(const std::vector<CompactionTask*>& tasks);
  // Optimistic-concurrency check of one plan against the latest committed
  // snapshot (design section 5 step 10): consumed prefixes, child removals
  // and bottom lists must still match the planned positions.
  Status ValidateTaskAgainst(const CompactionTask& task,
                             const EpochSnapshot& current) const;
  // Applies one validated task's minimal COW delta to `next` and appends
  // the matching Manifest records (section 9).
  Status ApplyTaskDelta(CompactionTask* task, const EpochSnapshot& current,
                        EpochSnapshot* next,
                        std::vector<EpochManifestRecord>* records,
                        std::vector<RouteCapacityTransition>* transitions);
  // Releases the four reservation domains of a finished task.
  void FinishTask(std::unique_ptr<CompactionTask> task);
  // One coordinator pass: install queued results (trivial batches first),
  // then plan and launch as much independent work as the workers allow.
  bool DriveCoordinator();
  // Releases native job bookkeeping of a task whose result is discarded or
  // has just been installed (unregister, pending outputs, scheduling).
  void CleanupNativeTask(CompactionTask* task);
  // Drops a task without installing: outputs are reclaimed through the
  // pending-output mechanism and reservations are released (sections 10.1
  // and 10.2).
  void DiscardTask(std::unique_ptr<CompactionTask> task);
  bool TryReserve(const CompactionReservation& r);
  // Attaches the four-domain reservation of `task` and reserves it
  // atomically (design section 4).
  bool TryReserveTask(CompactionTask* task);
  void ReleaseReservation(const CompactionReservation& r);
  // Proof required by section 7.2: the moved SST must provably carry no
  // range tombstone. Failure to prove rejects the trivial move.
  bool SstProvablyTombstoneFree(const SstRef& ref);

  // Per-publication COW counters of the flush finalize path (design
  // section 12); staged here by FinalizeFlushBatchLocked and folded into
  // cmetrics_ by CompleteFlushBatchLocked on commit.
  CowSnapshotStats flush_cow_staging_;

  void CompactionLoop();
  void WorkerLoop();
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
  // stays Untrusted (docs section 10.4). Handles all three job kinds; a
  // shrink additionally re-validates the 35%/90% capacity conditions inside
  // the publication gate and persists the committed tier
  // (docs/route_cuckoo_collision_and_shrink_design.md sections 8 and 9).
  bool BuildAndPublishRebuildJob(RouteRebuildJob* job);
  // Consumes at most one sink-created shrink hint per pass: validates the
  // hint against the latest snapshot (Available source, unchanged
  // generation and capacity, still below the 35% trigger, no inflight
  // route job), reserves Ctarget = Ccurrent/2^k and hands the job to
  // BuildAndPublishRebuildJob. A stale or invalid hint is dropped; a
  // reservation failure defers the hint to a later pass (docs sections
  // 7-9). Only runs when no trust-rebuild/grow candidate was processed, so
  // shrink can never delay a correctness rebuild.
  void ProcessShrinkHints(
      const std::shared_ptr<const EpochSnapshot>& snapshot);
  // Persists one committed route capacity tier as a capacity-only Manifest
  // route delta (writer gate + DB mutex held; docs section 11: only a
  // committed publication's tier may enter the Manifest).
  Status PersistRouteCapacityLocked(uint64_t route, uint64_t capacity);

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

  // ---- PreStage buffer (docs/prestage_buffer_design.md) ----
  // Merges the given unpartitioned SSTs (a sealed PreStage window, optionally
  // plus the completing flush SST) and builds one stage-0 partition SST per
  // touched partition. Runs outside the writer gate from BuildAndStage; the
  // in-gate retry path uses db-default file options.
  Status BuildPrestageScatter(const std::vector<SstRef>& inputs,
                              uint64_t source_generation,
                              const MutableCFOptions* moptions,
                              const FileOptions& fopts,
                              const std::vector<SequenceNumber>& snapshots,
                              SequenceNumber job_snapshot,
                              SnapshotChecker* snapshot_checker,
                              FlushEpochDelta::PrestageScatter* out,
                              const EpochSnapshot* source_snapshot = nullptr);
  // Installs a validated scatter inside the writer gate: stage-0 partition
  // appends + per-route handle moves (key -> new L0 handle) + drained-handle
  // retire + window-slot consumption in one publication. When
  // consume_window is false (orphan adoption during recovery) the live
  // window is left untouched and no slot-removal record is emitted.
  Status InstallPrestageScatterLocked(
      VersionEdit* edit, EpochSnapshot* next,
      const FlushEpochDelta::PrestageScatter& sc,
      const std::vector<uint64_t>& version_files_to_delete,
      std::vector<EpochManifestRecord>* records,
      bool consume_window = true);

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

  // Roll sorted point rows into ~target-byte chunks (same threshold as a
  // default flush rolling by target_file_size_base) and build one SST per
  // chunk. Returns the built refs with their per-chunk deduped slab keys,
  // in key order; chunks that build to zero bytes are dropped with their
  // keys. A zero target disables rolling (single chunk, historical
  // behavior).
  struct SplitChunk {
    SstRef ref;
    std::vector<std::string> keys;
  };
  Status BuildSplitSsts(
      ColumnFamilyData* cfd, const MutableCFOptions& moptions,
      const FileOptions& fopts,
      const std::vector<std::pair<std::string, std::string>>& rows,
      uint64_t target_file_size,
      const std::vector<SequenceNumber>& snapshots, SequenceNumber job_snapshot,
      SnapshotChecker* snapshot_checker, std::vector<SplitChunk>* chunks);

  DBImpl* db_;
  ColumnFamilyData* cfd_;
  EpochSlabOptions options_;
  PartitionMap partition_map_;
  std::unique_ptr<RouteStateManager> route_states_;
  // Handle-locator route builder (docs/handle_locator_design.md): the only
  // writer of per-route key -> handle indexes, locators, refcounts and the
  // allocator cursor. RouteStateManager stays for the canonical-log helpers
  // and the KSE dev-tool math; the engine no longer publishes KSE tables.
  std::unique_ptr<HandleStateManager> handle_states_;
  // PreStage buffer writer state (docs/prestage_buffer_design.md); null
  // unless enable_epoch_prestage_buffer is set. All mutations happen inside
  // the epoch writer gate; the read plane rides the EpochSnapshot.
  std::unique_ptr<PrestageBuffer> prestage_;
  // Per-batch undo records of the PreStage writer state, replayed in reverse
  // when the batch aborts (writer gate).
  std::vector<PrestageBuffer::Undo> batch_prestage_undo_;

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
  // Scheduling lock: task queues, reservations and active-task bookkeeping
  // only (design section 3.3). Physical jobs and installs never hold it.
  std::mutex compaction_exec_mu_;
  std::condition_variable worker_cv_;
  std::condition_variable coordinator_cv_;
  std::vector<std::thread> workers_;
  std::deque<std::unique_ptr<CompactionTask>> ready_jobs_;
  std::deque<std::unique_ptr<CompactionTask>> trivial_tasks_;
  std::deque<std::unique_ptr<CompactionTask>> done_jobs_;
  uint64_t jobs_in_flight_ = 0;
  bool stop_workers_ = false;
  bool workers_started_ = false;
  uint32_t num_workers_ = 0;
  // Four reservation domains (section 4), guarded by compaction_exec_mu_.
  std::set<uint64_t> reserved_physical_files_;
  std::set<std::pair<uint32_t, uint64_t>> reserved_logical_inputs_;
  std::set<uint64_t> reserved_bottom_routes_;
  std::set<uint64_t> reserved_route_mutations_;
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
  // WAL recovery accumulates every recovery flush into ONE combined
  // VersionEdit, but VersionBuilder applies a single edit's deletes before
  // its adds. A recovery scatter must therefore not DeleteFile a slot that
  // was AddFile'd by an earlier recovery flush of the same combined edit.
  // Such deletes go to recovery_deferred_ instead, which is drained ONLY by
  // AdoptUnindexedL0Files into the first post-recovery edit (background
  // compactions demonstrably install between recovery commit and Adopt, so
  // the shared pending_l0_reclaim_ channel cannot provide exactly-once
  // ownership here). recovery_added_l0_ tracks exactly the in-combined-edit
  // additions. Guarded by the DB mutex (WAL recovery runs single-threaded
  // under it); recovery_deferred_ additionally uses pending_mu_ because
  // Adopt inspects it.
  bool in_recovery_install_ = false;
  std::set<uint64_t> recovery_added_l0_;
  std::vector<uint64_t> recovery_deferred_;
  // Every physical file number ever added by a replayed epoch record
  // (stage/bottom/tombstone partition adds, PreStage slot adds). A
  // Version-resident L0 file in this set that no live structure references
  // was indexed and later consumed (e.g. a deferred recovery-scatter input
  // whose deferral was lost to a crash between recovery commit and Adopt):
  // it must be deleted, never re-adopted. Files outside this set are
  // genuinely unindexed and remain adoption candidates.
  std::set<uint64_t> epoch_indexed_files_;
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
  // Sink-created shrink opportunities (docs
  // route_cuckoo_collision_and_shrink_design.md section 7), merged by route
  // (the newest hint replaces older ones). Guarded by capacity_mu_.
  std::map<uint64_t, ShrinkHint> shrink_hints_;
  // Transitions of the flush batch currently being finalized (writer gate).
  std::vector<RouteCapacityTransition> batch_transitions_;
  // Per-route sampled fallback heat (docs section 9.1).
  std::vector<std::atomic<uint64_t>> route_heat_;
  // Metrics (relaxed atomics; sampled on the Get hot path).
  struct MetricsCounters {
    std::atomic<uint64_t> get_cuckoo_hit{0};
    std::atomic<uint64_t> get_probe_exact_hit{0};
    std::atomic<uint64_t> get_probe_candidate{0};
    std::atomic<uint64_t> get_probe_clean_miss{0};
    std::atomic<uint64_t> get_probe_untrusted{0};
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
    std::atomic<uint64_t> shrink_hint_count{0};
    std::atomic<uint64_t> shrink_success{0};
    std::atomic<uint64_t> shrink_failure{0};
    std::atomic<uint64_t> shrink_cancelled{0};
    // ---- PreStage buffer ----
    std::atomic<uint64_t> prestage_get_hit{0};
    std::atomic<uint64_t> prestage_get_miss{0};
    std::atomic<uint64_t> prestage_direct_sst_probe{0};
    std::atomic<uint64_t> prestage_false_candidate_fallback{0};
    std::atomic<uint64_t> prestage_partial_dirty_fallback{0};
    std::atomic<uint64_t> prestage_untrusted_fallback{0};
    std::atomic<uint64_t> prestage_fallback_sst_probes{0};
    std::atomic<uint64_t> prestage_predictive_growth{0};
    std::atomic<uint64_t> prestage_blocking_growth{0};
    std::atomic<uint64_t> prestage_growth_failed{0};
    std::atomic<uint64_t> prestage_seal_count{0};
    std::atomic<uint64_t> prestage_scatter_count{0};
    // ---- flush/install segments (write-path only) ----
    std::atomic<uint64_t> flush_count{0};
    std::atomic<uint64_t> flush_snapshot_clone_ns{0};
    std::atomic<uint64_t> flush_route_apply_ns{0};
    std::atomic<uint64_t> manifest_encode_ns{0};
    std::atomic<uint64_t> manifest_encode_count{0};
  };
  MetricsCounters metrics_;

  // Compaction coordinator counters (design section 12).
  struct CompactionMetrics {
    std::atomic<uint64_t> plan_count{0};
    std::atomic<uint64_t> reservation_success{0};
    std::atomic<uint64_t> reservation_failure{0};
    std::atomic<uint64_t> stale_plan_retry{0};
    std::atomic<uint64_t> compaction_job_count{0};
    std::atomic<uint64_t> job_input_sst_count{0};
    std::atomic<uint64_t> job_input_sst_bytes{0};
    std::atomic<uint64_t> job_output_sst_count{0};
    std::atomic<uint64_t> job_output_sst_bytes{0};
    std::atomic<uint64_t> job_run_time_ns{0};
    std::atomic<uint64_t> scatter_job_count{0};
    std::atomic<uint64_t> scatter_job_ns{0};
    std::atomic<uint64_t> sink_job_count{0};
    std::atomic<uint64_t> sink_job_ns{0};
    std::atomic<uint64_t> trivial_move_count{0};
    std::atomic<uint64_t> trivial_move_bytes{0};
    std::atomic<uint64_t> metadata_only_count{0};
    std::atomic<uint64_t> worker_utilization_ns{0};
    std::atomic<uint64_t> overlap_rejection_count{0};
    std::atomic<uint64_t> output_backpressure_ns{0};
    std::atomic<uint64_t> install_count{0};
    std::atomic<uint64_t> install_ns{0};
    std::atomic<uint64_t> install_apply_ns{0};
    std::atomic<uint64_t> install_apply_scatter_ns{0};
    std::atomic<uint64_t> install_apply_sink_ns{0};
    std::atomic<uint64_t> install_resolve_ns{0};
    std::atomic<uint64_t> install_sinkloop_ns{0};
    std::atomic<uint64_t> install_encode_ns{0};
    std::atomic<uint64_t> install_logapply_ns{0};
    std::atomic<uint64_t> manifest_bytes{0};
    std::atomic<uint64_t> cow_levels_copied{0};
    std::atomic<uint64_t> cow_partition_directories_copied{0};
    std::atomic<uint64_t> cow_partition_lists_copied{0};
    std::atomic<uint64_t> bottom_chunks_copied{0};
    std::atomic<uint64_t> route_chunks_copied{0};
    std::atomic<uint64_t> tombstone_list_copied{0};
  };
  CompactionMetrics cmetrics_;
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

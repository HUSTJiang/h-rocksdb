// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//
// Epoch-Slab engine (docs/epoch_simple_unified_design.md).
//
// One engine instance per open DB with `enable_epoch_system` set. The engine
// owns, for the (single) epoch column family:
//   * the partition-organized SST view (EpochSnapshot);
//   * the per-route Cuckoo and evidence state;
//   * the flush builder that materializes one SST per touched L0 partition;
//   * the scatter/sink compaction executor with its serial background loop;
//   * the Get path (route -> Cuckoo -> handle -> locator -> SST Get) with the
//     route-local FIFO fallback and an optional full-L0 oracle double read;
//   * write backpressure through the WriteController.
//
// Invariant: an engine snapshot is published atomically; a reader pins
// (snapshot, SuperVersion) pairs that always stay mutually readable because
// consumed physical SSTs remain in the Version until restart.

#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <deque>
#include <functional>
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
#include "db/epoch/epoch_partition_index.h"
#include "db/epoch/epoch_side_block_registry.h"
#include "db/range_del_aggregator.h"
#include "db/version_set.h"
#include "monitoring/instrumented_mutex.h"
#include "rocksdb/compaction_job_stats.h"
#include "rocksdb/epoch_slab_options.h"
#include "rocksdb/rocksdb_namespace.h"
#include "rocksdb/slice.h"
#include "rocksdb/status.h"
#include "table/epoch_slab/route_handle_index.h"
#include "table/epoch_slab/route_side_block.h"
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

struct FlushPendingOutputGuard;

// Benchmark observability for latest-Get physical SST probes.
uint64_t EpochLookupFileCalls();
void ResetEpochLookupFileCalls();
uint64_t EpochFallbackGets();
void ResetEpochFallbackGets();

// Get fast-path rdtsc stage profiler. The per-Get hooks are inline no-ops
// unless the library is built with -DEPOCH_GET_PROF_BUILD, so the steady
// state pays no out-of-line call around EpochEngine::Get.
#if defined(EPOCH_GET_PROF_BUILD) || defined(EPOCH_GET_PROF)
bool EpochGetProfEnabledImpl();
uint64_t EpochGetProfStartImpl();
void EpochGetProfTotalImpl(uint64_t t0);
inline bool EpochGetProfEnabled() { return EpochGetProfEnabledImpl(); }
inline uint64_t EpochGetProfStart() { return EpochGetProfStartImpl(); }
inline void EpochGetProfTotal(uint64_t t0) { EpochGetProfTotalImpl(t0); }
#else
inline bool EpochGetProfEnabled() { return false; }
inline uint64_t EpochGetProfStart() { return 0; }
inline void EpochGetProfTotal(uint64_t /*t0*/) {}
#endif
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
  // ---- sink shrink (docs/route_cuckoo_shrink_design.md) ----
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
  uint64_t worker_count = 0;
  uint64_t worker_utilization_ns = 0;
  uint64_t jobs_in_flight = 0;
  // ---- parallel leaf jobs (docs 7.5.8) ----
  uint64_t leaf_job_count = 0;
  uint64_t leaf_job_run_ns = 0;
  // Input files opened per leaf job (metadata only; observability for the
  // O(files x leaves) open cost of the per-leaf model).
  uint64_t leaf_job_open_count = 0;
  uint64_t leaf_job_peak_in_flight = 0;
  uint64_t leaf_jobs_queued = 0;
  uint64_t active_leaf_jobs = 0;
  // Phase split of leaf_job_run_ns.
  uint64_t leaf_job_iter_ns = 0;
  uint64_t leaf_job_seed_ns = 0;
  uint64_t leaf_job_build_ns = 0;
  // Sub-phases of leaf_job_build_ns and processed records.
  uint64_t leaf_build_seek_ns = 0;
  uint64_t leaf_build_loop_ns = 0;
  uint64_t leaf_build_finish_ns = 0;
  uint64_t leaf_build_records = 0;
  uint64_t overlap_rejection_count = 0;
  uint64_t output_backpressure_ns = 0;
  uint64_t install_count = 0;
  uint64_t install_ns = 0;
  uint64_t install_apply_ns = 0;
  uint64_t install_apply_scatter_ns = 0;
  uint64_t install_apply_sink_ns = 0;
  uint64_t install_resolve_ns = 0;
  uint64_t install_sinkloop_ns = 0;
  uint64_t install_logapply_ns = 0;
  uint64_t cow_levels_copied = 0;
  uint64_t cow_partition_directories_copied = 0;
  uint64_t cow_partition_lists_copied = 0;
  uint64_t bottom_chunks_copied = 0;
  uint64_t route_chunks_copied = 0;
  uint64_t tombstone_list_copied = 0;
  // ---- flush/install segments (write-path only; never touched by Get) ----
  uint64_t flush_count = 0;
  uint64_t flush_snapshot_clone_ns = 0;
  uint64_t flush_route_apply_ns = 0;
  // ---- flush delta acceptance (docs 7.5.7) ----
  // Physical SST builds (BuildAndStage) vs committed flush publications.
  uint64_t flush_build_count = 0;
  // Aborted flush applications (Incomplete/Busy) and the subset aborted
  // because a wholesale route rebuild replaced the sealed image.
  uint64_t flush_abort_count = 0;
  uint64_t flush_abort_stale_image = 0;
  uint64_t scatter_job_count = 0;
  uint64_t scatter_job_ns = 0;
  uint64_t sink_job_count = 0;
  uint64_t sink_job_ns = 0;
  // ---- file-level delta acceptance (docs/file_level_delta_metadata_design.md
  // E1; A4/A7 pins) ----
  // Sealed side-block bytes (C4; wired when seal sites report sizes).
  uint64_t side_block_bytes = 0;
  // Number of live SST side-block property reads performed by repair/recovery.
  uint64_t side_block_read_count = 0;
  // Derived: rebuild_success + rebuild_failure.
  uint64_t rebuild_count = 0;
  // Derived: shrink_success.
  uint64_t shrink_count = 0;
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
  uint32_t path_id = 0;
  uint32_t level = 0;
  uint64_t partition = 0;
  uint64_t file_size = 0;
  uint64_t smallest_seqno = 0;
  uint64_t largest_seqno = 0;
  uint64_t epoch_number = 0;
  std::string smallest_internal_key;
  std::string largest_internal_key;
};

struct RelocateDescriptor {
  uint64_t route = 0;
  Handle handle = kHandleNull;
  uint64_t expected_file = 0;  // current locator target (stale-plan guard)
  uint64_t output_file = 0;    // physical SST that now serves the handle
};

// Stage 3 removed the key-level sink exit channel (ExitDescriptor /
// logical_exit): sink publications retire file→handle segments, and stale
// per-key residue is treated as absent through retired-handle validation
// (docs/file_level_delta_metadata_design.md rule 5).

struct MetadataPatch {
  uint64_t base_record_seq = 0;
  // Highest user sequence in a flush delta. Publication uses this scalar as
  // an ordering fence for blind identity replacement; compaction patches
  // leave it zero because they do not introduce newer logical versions.
  uint64_t newest_flush_sequence = 0;
  // Per-touched-route whole-image epoch (RouteState::rebase_generation)
  // pinned when the patch was sealed. Ordinary delta publications do not
  // change it, so only a wholesale rebuild invalidates the patch.
  std::map<uint64_t, uint64_t> base_route_epoch;
  std::vector<FileFact> files_add;
  std::vector<FileFact> files_remove;
  std::vector<RelocateDescriptor> physical_relocate;
  std::set<uint64_t> trust_loss_routes;
  // Worker-produced side-block evidence keyed by output file. This is a
  // transient publication input; it is never encoded into the Manifest.
  std::map<uint64_t, std::vector<RouteSideSection>> side_blocks;
  // Sink-only: exact compact entries named by the consumed non-bottom input
  // files (fingerprint, aux, handle). The install removes those entries from
  // the route Cuckoo incrementally; there is no bucket/slot sweep and no
  // second SST scan. Entries whose side block is missing simply stay for the
  // retired-handle fallback (locator truth) to keep correctness.
  std::map<uint64_t, std::vector<RouteHandleIndex::CompactChange>>
      retire_entries;
};

// ---- compaction coordinator types (docs/compaction_optimization_design.md)
//
// The four reservation domains a task must hold exclusively for its whole
// lifecycle (design section 4). Two tasks may run concurrently only when all
// four domains are pairwise disjoint.
struct CompactionReservation {
  // Non-zero physical input file numbers.
  std::vector<uint64_t> physical_files;
  // (level, partition) real-SST prefixes the task consumes.
  std::vector<std::pair<uint32_t, uint64_t>> consumed_partitions;
  // Routes whose bottom SST lists the task reads and rewrites.
  std::vector<uint64_t> bottom_routes;
  // Routes whose retired-handle state the task mutates.
  std::vector<uint64_t> route_mutations;
};

// Internal namespace-level task record. The coordinator owns the lifetime:
// plan -> (optional physical job on a worker) -> install -> release.
struct CompactionTask {
  using Leaf = std::pair<uint32_t, uint64_t>;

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
  // leaves hold exactly one real SST; an empty output holds none. Bottom
  // leaves hold one SST per target_file_size split of the sink overlap-merge
  // output (range-disjoint, still binary-searchable).
  std::map<Leaf, std::vector<SstRef>> outputs;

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
  // One shared merge stream is dispatched to one builder per final leaf.
  // File numbers are reserved during PreparePhysicalTask and consumed by
  // the single-pass worker; native CompactionJob remains the lifecycle
  // registration/cleanup shell.
  std::vector<uint64_t> single_pass_file_numbers;
  // First physical lane and rollover chain for each logical leaf. Bottom
  // leaves may reserve several chained lanes for target-size splitting;
  // non-bottom leaves reserve exactly one.
  std::vector<size_t> single_pass_lane_roots;
  std::vector<size_t> single_pass_lane_rollover;
  bool single_pass = false;
  std::vector<FileMetaData> single_pass_metas;
  std::vector<TableProperties> single_pass_properties;
  std::vector<std::string> single_pass_side_blocks;
  uint64_t single_pass_epoch_number = 0;
  // ---- parallel leaf execution (docs 7.5.8) ----
  // Leaf jobs of this task that have not finished yet. The job that
  // decrements this to zero runs FinalizeTaskRun() (output extraction +
  // metadata patch) and hands the task to the installer.
  std::atomic<uint32_t> leaf_jobs_pending{0};
  // Summed wall time of this task's leaf job builds (used for the task-level
  // scatter/sink timing metrics).
  std::atomic<uint64_t> run_ns{0};
  // Task-level range tombstones, collected once from every physical input
  // (MakeInputIterator registration) and shared as the seed of every leaf
  // job's CompactionRangeDelAggregator. The coordinator runs the collection
  // before queueing any leaf job (docs 7.5.8), so workers never block on the
  // once_flag; the synchronous single-threaded driver paths still collect
  // lazily through the same flag. `range_del_status` is published under it.
  std::once_flag range_del_once;
  std::unique_ptr<CompactionRangeDelAggregator> merge_range_dels;
  Status range_del_status;
  // Guards concurrent run_status writes from leaf jobs (first failure wins).
  std::mutex leaf_status_mu;
  std::vector<SequenceNumber> epoch_snapshots;
  SequenceNumber epoch_earliest_write_conflict_snapshot = 0;
  SnapshotChecker* epoch_snapshot_checker = nullptr;
  std::shared_ptr<MetadataPatch> metadata_patch;
};

// Immutable flush delta produced by BuildAndStage() (docs/
// epoch_publication_consistency.md section 6.4, docs/
// write_path_sst_lifecycle_refactor_design.md section 11). It carries
// everything the final install transaction needs. Handle allocation and the
// per-key index work are prebuilt here, outside the writer gate, against the
// pinned reader snapshot; the gate installs those results verbatim when the
// route generation still matches. Other older flushes or compactions may
// commit first, and then the gate falls back to applying the carried
// descriptors against the evolved state (the prebuilt result is dropped and
// its capacity reservation released).
//
// The delta travels as a process-internal attachment on the flush's
// memtable VersionEdit (VersionEdit::SetEpochFlushDelta). It is never
// encoded into the Manifest.
struct FlushEpochDelta {
  // Keeps every physical output protected from obsolete-file cleanup until
  // the memtable edit is durably committed (or its rollback destroys this
  // delta). This mirrors native FlushJob ownership while allowing multiple
  // epoch SSTs per flush.
  std::shared_ptr<FlushPendingOutputGuard> pending_output_guard;
  std::shared_ptr<MetadataPatch> metadata_patch;
  // Output SSTs grouped by L0 partition, in build order.
  std::vector<std::pair<uint64_t, SstRef>> output_refs;
  // Tombstone-only SST (sorts as the oldest L0 child of this flush).
  std::optional<SstRef> tombstone_ref;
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
//      FlushEpochDelta. No publishable snapshot is created and no handle is
//      fixed at this stage.
//   3. The delta is attached to the flush's memtable edit. The actual commit
//      thread (which may not be this flush's thread: TryInstallMemtableFlushResults
//      supports commit_in_progress_ and multi-flush batches) finalizes all
//      attached deltas inside the epoch writer gate, in memtable commit
//      order, applies them to the latest committed EpochSnapshot, and commits
//      the file-level VersionEdits with one LogAndApply. On success the batch's
//      final snapshot is published once.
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

  // Reclaims every SST built by this context. Called by FlushJob on a failure
  // that happens before the memtable commit path can take ownership (e.g. CF
  // drop or shutdown after the build), so worker output never leaks
  // (docs/write_path_sst_lifecycle_refactor_design.md section 6).
  void DiscardBuiltOutputs();

 private:
  friend class EpochEngine;
  class Impl;
  std::unique_ptr<Impl> impl_;
};

// A Get-hot-path counter with shared-ownership-stable storage. The engine
// holds one reference and the sampling batch holds a keepalive reference for
// every counter it has pending writes to, so a thread that sampled a counter
// from one engine can never write into a destroyed engine (see
// SampledAddBatch in epoch_engine.cc). GetMetrics reads the same object.
class SampledCounter {
 public:
  SampledCounter() : value_(std::make_shared<std::atomic<uint64_t>>(0)) {}

  std::atomic<uint64_t>* raw() const { return value_.get(); }
  const std::shared_ptr<std::atomic<uint64_t>>& keepalive() const {
    return value_;
  }

  uint64_t load(std::memory_order mo = std::memory_order_seq_cst) const {
    return value_->load(mo);
  }
  void store(uint64_t v,
             std::memory_order mo = std::memory_order_seq_cst) const {
    value_->store(v, mo);
  }
  uint64_t fetch_add(uint64_t v,
                     std::memory_order mo = std::memory_order_seq_cst) const {
    return value_->fetch_add(v, mo);
  }

 private:
  std::shared_ptr<std::atomic<uint64_t>> value_;
};

class EpochEngine {
 public:
  EpochEngine(DBImpl* db, ColumnFamilyData* cfd, EpochSlabOptions options);
  ~EpochEngine();

  EpochEngine(const EpochEngine&) = delete;
  EpochEngine& operator=(const EpochEngine&) = delete;

  // Rebuild derived state from the current Version and live SST side blocks.
  Status Recover();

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

  // Releases the flush context after the batch's commit path finished.
  // Returns true when the batch committed; false when it aborted inside the
  // writer gate (a stale worker patch). On false the memtables were restored
  // by MemTableList and a retry flush is already queued, so the caller must
  // not install a SuperVersion or notify a flush for this attempt.
  bool FlushInstallDoneLocked(EpochFlushContext* ctx);
  std::unique_ptr<EpochFlushContext> PrepareFlushLocked(
      const std::vector<MemTable*>& mems, uint64_t first_file_number = 0);

  // Shared per-delta application used by both the flush writer gate and the
  // recovery-flush install: tombstone lane, stage-0 outputs, per-route
  // handle allocations for stage sources. Appends
  // Version AddFile/DeleteFile entries to `edit` and epoch records to
  // `records`; route-capacity transitions are returned through the out
  // vector for the caller to apply or discard. `*next_io` is cloned from
  // `current` on first use and mutated in place afterwards.
  // Record sequence numbers are NOT stamped here; the caller stamps them
  // from next_record_seq_ in true commit order.
  Status ApplyOneFlushDeltaLocked(
      VersionEdit* edit, FlushEpochDelta* delta, const EpochSnapshot& current,
      std::shared_ptr<EpochSnapshot>* next_io,
      std::vector<RouteCapacityTransition>* transitions);

  // Installs a recovery-flush delta (WAL-replay memtable flushed by
  // WriteLevel0TableForRecovery) into the epoch view and the recovery
  // VersionEdit. Single-threaded: no gate, no SuperVersion install; the
  // snapshot is published directly and capacity transitions applied inline.
  // Multiple recovery flushes may share one VersionEdit. On error the DB open
  // fails; no partial snapshot is published.
  Status InstallRecoveryFlushDelta(std::shared_ptr<FlushEpochDelta> delta,
                                   VersionEdit* edit);

  // Finalizes deletes deferred while several WAL-recovery flushes shared one
  // VersionEdit. No SST adoption or compatibility recovery is performed.
  Status FinalizeRecovery(VersionEdit* edit);

  // ---- final install transaction (db mutex held; docs/
  // epoch_publication_consistency.md sections 6.1 and 6.4) ----

  // Writer-only gate: only final install transactions take it. Waiting for
  // the gate releases the DB mutex; readers never touch it.
  void BeginEpochInstallLocked();
  void EndEpochInstallLocked();

  // Called by MemTableList right before the batch's LogAndApply, with the db
  // mutex held. Enters the writer gate, loads the latest committed
  // EpochSnapshot, finalizes the flush deltas attached to `edit_list` in
  // memtable commit order (accurate handle/locator/record_seq), applies them to
  // a private candidate snapshot. On success it stays private until
  // CompleteFlushBatchLocked() publishes it after the LogAndApply commits.
  Status FinalizeFlushBatchLocked(const autovector<VersionEdit*>& edit_list);

  // Deletes worker-built SSTs that never became visible because their batch
  // aborted before LogAndApply (docs/write_path_sst_lifecycle_refactor_design
  // .md section 6: Building -> failure must delete the pending output, never
  // publish it). Only patch outputs are collected; consumed inputs stay
  // untouched. Best-effort: failures are logged and ignored.
  void DeleteAbandonedFlushOutputs(const FlushEpochDelta& delta);
  void DeleteAbandonedFiles(const std::vector<uint64_t>& files);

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
  // false when nothing is ready or the coordinator is busy. Every task runs
  // as a physical merge on the same pipeline.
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
  // Explicitly exercises the normal whole-route trust-loss transaction so
  // tests can verify resident capacity is released before repair admission.
  Status TEST_EvictRouteOnce(uint64_t route) { return EvictRouteOnce(route); }
  bool TEST_PreflightCandidate(uint64_t route, bool is_grow);
  const RouteState* TEST_RouteState(uint64_t route) const {
    return current_snapshot()->route_state(route);
  }
  // Test hook: number of routes currently holding an unconsumed sink
  // shrink hint (docs/route_cuckoo_shrink_design.md section 7).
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
    // 35% re-validation runs (docs/route_cuckoo_shrink_design.md
    // section 9).
    uint64_t source_capacity = 0;
    std::shared_ptr<CapacityToken> reservation;  // kBuild account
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
  // Coordinator-side physical job construction under the DB mutex: native
  // Compaction, registration, pending outputs and CompactionJob::Prepare.
  Status PreparePhysicalTask(CompactionTask* task);
  // Synchronous whole-task execution (single-threaded driver / tests):
  // expands the task into leaf jobs, runs them inline and finalizes it.
  void RunPhysicalTaskOnWorker(CompactionTask* task);
  // ---- parallel leaf execution (docs 7.5.8) ----
  // One unit of parallel work: a contiguous span of final leaves of a task.
  // A span always has a contiguous key range, so one range-clipped merge
  // iterator feeds one builder per leaf without any re-scan or buffering.
  struct LeafJob {
    CompactionTask* task = nullptr;
    uint32_t first_leaf = 0;  // index into task->ordered_leaves
    uint32_t last_leaf = 0;   // inclusive
  };
  // Dedicated epoch_compaction pool worker body: pop one leaf job, execute it
  // and finalize the task when it was the last leaf job.
  void RunLeafJob(const LeafJob& job);
  // Build the outputs of one contiguous leaf span through one range-clipped
  // input iterator (ordered-prefix tasks). Zero-copy: every compacted record
  // is added directly to its leaf's TableBuilder.
  void RunLeafGroupBuild(CompactionTask* task, uint32_t first_leaf,
                         uint32_t last_leaf);
  // Hash-routing fallback: one range-unbounded merge stream dispatched to
  // every final leaf (the historical single-pass executor).
  void RunWholeTaskBuild(CompactionTask* task);
  // Shared task tail after every leaf job finished: output extraction, leaf
  // boundary validation, side-block decode, retire evidence and the immutable
  // MetadataPatch.
  void FinalizeTaskRun(CompactionTask* task);
  // First-failure-wins run_status update from a leaf job.
  void SetTaskRunStatus(CompactionTask* task, const Status& s);
  // Lazily collects the task's input range tombstones once (docs 7.5.8).
  Status EnsureTaskRangeDels(CompactionTask* task);
  // Expands `task` into leaf jobs (or one whole-task job for the hash
  // fallback) and moves it into tasks_in_flight_. The caller holds
  // compaction_exec_mu_.
  void EnqueueLeafJobsLocked(std::unique_ptr<CompactionTask> task);
  // Moves a fully executed task from tasks_in_flight_ to done_jobs_. The
  // caller holds compaction_exec_mu_.
  void CompleteTaskLocked(CompactionTask* task);
  // Effective leaf span per job (docs 7.5.8 scaling knob).
  uint32_t LeafGroupSize() const;
  // One DB-mutex + writer-gate transaction. Trivial tasks are batched into
  // a single publication (section 11.1); tasks that fail validation are
  // discarded without affecting the others (section 10.1).
  Status InstallTaskBatch(const std::vector<CompactionTask*>& tasks);
  // Optimistic-concurrency check of one plan against the latest committed
  // snapshot (design section 5 step 10): consumed prefixes, child removals
  // and bottom lists must still match the planned positions.
  Status ValidateTaskAgainst(const CompactionTask& task,
                             const EpochSnapshot& current) const;
  // Applies one validated task's minimal COW delta to `next`.
  Status ApplyTaskDelta(CompactionTask* task, const EpochSnapshot& current,
                        EpochSnapshot* next,
                        std::vector<RouteCapacityTransition>* transitions);
  // Releases the four reservation domains of a finished task.
  void FinishTask(std::unique_ptr<CompactionTask> task);
  // One coordinator pass: install queued results (trivial batches first),
  // then plan and launch as much independent work as the workers allow.
  bool DriveCoordinator();
  // Releases native job bookkeeping of a task whose result is discarded or
  // has just been installed (unregister, pending outputs, scheduling).
  void CleanupNativeTask(CompactionTask* task,
                         const Status& release_status = Status::OK());
  // Drops a task without installing: outputs are reclaimed through the
  // pending-output mechanism and reservations are released (sections 10.1
  // and 10.2).
  void DiscardTask(std::unique_ptr<CompactionTask> task);
  bool TryReserve(const CompactionReservation& r);
  // Attaches the four-domain reservation of `task` and reserves it
  // atomically (design section 4).
  bool TryReserveTask(CompactionTask* task);
  void ReleaseReservation(const CompactionReservation& r);

  // Per-publication COW counters of the flush finalize path (design
  // section 12); staged here by FinalizeFlushBatchLocked and folded into
  // cmetrics_ by CompleteFlushBatchLocked on commit.
  CowSnapshotStats flush_cow_staging_;

  void CompactionLoop();
  void WorkerLoop();
  // Publishes completed physical jobs (done_jobs_) through InstallTaskBatch.
  void InstallerLoop();
  void InstallBatchOnInstaller(
      std::vector<std::unique_ptr<CompactionTask>>& batch);
  void CapacityLoop();
  void NotifyCompaction();
  void AttachPendingReclaimsToEdit(VersionEdit* edit);

  // Applies the recorded capacity transitions of one publication (writer
  // gate / DB mutex held): promote fresh reservations to resident and move
  // replaced generations to retired (docs sections 6.5 and 7.3).
  void ApplyCapacityTransitions(
      const std::vector<RouteCapacityTransition>& transitions);
  // Preflight of one candidate route from resident projection counters.
  // Read-only: no key capture, state change, reservation, or task.
  struct PreflightResult {
    uint64_t route = 0;
    uint64_t captured_generation = 0;
    uint64_t unique_keys = 0;
    uint64_t build_capacity = 0;
    bool is_grow = false;
  };
  bool PreflightCandidate(const std::shared_ptr<const EpochSnapshot>& snapshot,
                          uint64_t route, bool is_grow,
                          PreflightResult* out);

  // ---- 统一套件重建接口 (docs/epoch_simple_unified_design.md) ----
  //
  // Recovery, grow, shrink and untrusted repair are the same operation over
  // different scopes and target capacities. This capability performs exactly
  // docs steps 1-5 and nothing else:
  //   1. collect the route's non-bottom point side blocks in Version/FIFO
  //      order (the caller supplies that order in `sources`);
  //   2. never read, generate or attach anything for a bottom SST - bottom
  //      files never appear in `sources`;
  //   3. invoke the existing projection builder for the Cuckoo, locator and
  //      trust/dirty planes;
  //   4. answer "unusable / must fall back" for missing or damaged evidence
  //      instead of guessing an owner, and accept a partially trusted image
  //      when some candidate bucket pair cannot take an entry;
  //   5. return the candidate projection and its required capacity.
  //
  // It deliberately does NOT publish, does NOT mutate the current snapshot and
  // does NOT touch capacity tokens. The caller owns scope + target capacity
  // and, after its own generation check, publishes once and performs the token
  // transfer. This is what keeps one recovery story instead of three, and what
  // stops a single route's rebuild from growing into a whole-snapshot COW.
  struct RouteSuiteCandidate {
    uint64_t route = 0;
    // Null iff `usable` is false.
    std::shared_ptr<const RouteProjection> projection;
    // The target tier this candidate was built at (docs "扩缩容" step 3).
    uint64_t required_capacity = 0;
    // False => point evidence for this route is unusable (a missing or
    // undecodable non-bottom side block, or a builder rejection). The caller
    // must keep the old projection / serve the route-local fallback; it must
    // never publish a guessed image.
    bool usable = false;
    // True => the range plane could not be established from the tombstone
    // lane. The returned projection carries `range->complete = false` so a
    // Cuckoo miss is never read as an authoritative miss.
    bool range_gap = false;
  };

  struct RouteSuiteRequest {
    // route -> Version/FIFO ordered (file_number, generation), newest first.
    // Bottom SSTs never appear here (docs step 2).
    std::map<uint64_t, std::vector<std::pair<uint64_t, uint64_t>>> sources;
    // route -> explicit target capacity tier. A route without an entry has no
    // committed tier and falls back to the configured C0, exactly like a
    // brand-new route.
    std::map<uint64_t, uint64_t> target_capacity;
    // Files of the independent tombstone lane. They contribute range evidence
    // only and are never required to own a point side block.
    std::set<uint64_t> range_only_files;
    // Routes already known to lack range evidence (recovery derives this from
    // tombstone geometry, which sees more than a section lookup can). ORed
    // with the gaps the loader itself reports.
    std::set<uint64_t> range_gap_routes;
    // Reads and decodes one live file's side block. Returns
    // Status::NotFound for a range-only (tombstone-lane) file whose section is
    // absent or undecodable - a range-plane evidence gap, never point-evidence
    // loss - and Status::Corruption for unusable point evidence.
    epoch::LiveSstSideBlocks::Loader loader;
  };
  Status RebuildRouteSuites(const RouteSuiteRequest& request,
                            std::vector<RouteSuiteCandidate>* out);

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
  // (docs/route_cuckoo_shrink_design.md sections 8 and 9).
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
  // Records one committed route capacity tier (route, capacity, generation)
  // into the VersionEdit that is about to publish this route's projection.
  // The persistent tier and the published projection are therefore the same
  // commit fact; a tier equal to the last committed one emits nothing, so the
  // Manifest keeps at most one record per change (docs
  // epoch_simple_unified_design.md "Reopen"). Callers invoke this only on a
  // successful publication path, never for a build reservation, a failed
  // candidate or a discarded projection.
  //
  // The tier becomes "committed" in memory only through
  // CommitStagedRouteCapacities(), which the publication path calls after its
  // LogAndApply returned OK. A failed Manifest write therefore never leaves a
  // stale in-memory tier behind (which would otherwise suppress the record of
  // the retried publication).
  void PersistRouteCapacityLocked(VersionEdit* edit, uint64_t route,
                                  uint64_t capacity, uint64_t generation);
  void CommitStagedRouteCapacities();
  void ClearStagedRouteCapacities();
  // Last committed tier known to this process (route -> capacity; an absent
  // entry means "no committed record yet", i.e. the configured C0). Guarded
  // by the writer gate: written only from publication paths.
  std::map<uint64_t, uint64_t> committed_route_capacity_;
  std::vector<std::pair<uint64_t, uint64_t>> staged_route_capacity_;

  // Whole-route eviction until the accounted capacity drops below the
  // 75% target (docs sections 7.4 and 9.2).
  void EvictToTarget(const std::shared_ptr<const EpochSnapshot>& snapshot);
  // One eviction transaction: publish Untrusted/nullptr for the victim and
  // retire its generation, all inside the writer gate (docs section 6.5).
  Status EvictRouteOnce(uint64_t route);
  void RecordTrustLossMetrics(const RouteApplyInfo& info);

  // Hotness sampling (docs sections 5.6 and 9.1): thread-local sampled,
  // shard-free per-route counters drained by the monitor for scoring.
  void RecordRouteFallbackCost(uint64_t route, uint64_t probes);
  uint64_t DrainRouteHeat(uint64_t route);

  // Installs a validated scatter inside the writer gate: stage-0 partition
  // appends + per-route handle moves (key -> new L0 handle) + drained-handle
  // retire + window-slot consumption in one publication. When
  // Custom SST builder shared by flush/scatter/sink.
  Status BuildSstFromEntries(
      const MutableCFOptions& moptions, const FileOptions& fopts,
      InternalIterator* point_iter,
      std::vector<std::unique_ptr<FragmentedRangeTombstoneIterator>>
          range_del_iters,
      bool write_range_tombstones, uint64_t file_number, FileMetaData* meta,
      const std::vector<SequenceNumber>& snapshots, SequenceNumber job_snapshot,
      SnapshotChecker* snapshot_checker,
      bool preserve_range_tombstones = false,
      std::string* route_side_block = nullptr,
      bool flush_output = false);

  DBImpl* db_;
  ColumnFamilyData* cfd_;
  EpochSlabOptions options_;
  PartitionMap partition_map_;
  std::unique_ptr<RouteStateManager> route_states_;
  // Handle-locator route builder (docs/handle_locator_design.md): the only
  // writer of per-route key -> handle indexes, locators, refcounts and the
  // allocator cursor and capacity policy.
  // Side-block claim registry + resolver (file-level delta design G3-2):
  // seals per-file (fingerprint, handle) metadata at SST-build time and
  // coordinates verbatim adoption at install. Shared with the table-builder
  // collector factory installed on the column family; declared after
  // partition_map_ (whose stable address it borrows) so it is destroyed
  // first. Collectors must not outlive the engine.
  std::shared_ptr<EpochSideBlockRegistry> sideblock_registry_;
  std::shared_ptr<const EpochSnapshot> published_;
  // Private candidate of the flush batch currently being finalized inside
  // the writer gate. Non-null only between FinalizeFlushBatchLocked() and
  // CompleteFlushBatchLocked().
  std::shared_ptr<const EpochSnapshot> flush_batch_candidate_;
  // Set when the current flush batch aborted before its Manifest write (the
  // candidate was never published). Consumed by FlushInstallDoneLocked; only
  // meaningful on the flush commit thread, under the DB mutex.
  bool last_flush_batch_aborted_ = false;
  // Worker-built output files of the flush batch currently being finalized.
  // Deleted by CompleteFlushBatchLocked when the batch aborts before its
  // VersionEdits become durable (section 6); cleared on success.
  std::vector<uint64_t> batch_flush_outputs_;
  // Matching pending-output guards are released only after the batch's
  // LogAndApply outcome is known, including flushes that finished while
  // another thread held commit_in_progress_.
  std::vector<std::shared_ptr<FlushPendingOutputGuard>> batch_flush_guards_;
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
  // Parallel leaf jobs waiting for the dedicated epoch_compaction pool
  // (docs 7.5.8). Every job names its owning task; the last finished job of a
  // task finalizes it into done_jobs_.
  std::deque<LeafJob> leaf_jobs_;
  // Tasks whose physical inputs are reserved and whose leaf jobs are queued
  // or running. Owns every task until it completes (or teardown discards it).
  std::deque<std::unique_ptr<CompactionTask>> tasks_in_flight_;
  std::deque<std::unique_ptr<CompactionTask>> done_jobs_;
  uint64_t leaf_jobs_in_flight_ = 0;
  uint64_t leaf_jobs_peak_ = 0;
  bool stop_workers_ = false;
  bool workers_started_ = false;
  uint32_t num_workers_ = 0;
  // Dedicated install executor (docs 7.5.6 point 2): completed physical jobs
  // are published on this thread so the coordinator can keep planning and
  // launching while an install waits on the DB mutex, LogAndApply and the
  // SuperVersion swap. Installs stay serialized (one executor); only the
  // planning/execution overlap with publication is new.
  std::thread installer_thread_;
  std::mutex installer_mu_;
  std::condition_variable installer_cv_;
  bool stop_installer_ = false;
  // Tasks completed by workers but not yet published. Guarded by
  // compaction_exec_mu_ (same lock as done_jobs_); used as backpressure and
  // as the drain barrier.
  uint64_t pending_installs_ = 0;
  // Four reservation domains (section 4), guarded by compaction_exec_mu_.
  std::set<uint64_t> reserved_physical_files_;
  std::set<std::pair<uint32_t, uint64_t>> reserved_consumed_partitions_;
  std::set<uint64_t> reserved_bottom_routes_;
  std::set<uint64_t> reserved_route_mutations_;
  std::atomic<bool> notify_compaction_requested_{false};
  std::atomic<uint64_t> compaction_count_{0};
  std::atomic<uint64_t> sink_count_{0};
  std::atomic<uint64_t> background_sink_count_{0};
  std::atomic<uint64_t> next_record_seq_{1};

  // Deferred file reclamation during WAL recovery.
  std::mutex pending_mu_;
  // L0 files that the rebuilt index proves unreachable; reclaimed via the
  // first post-recovery edit.
  std::vector<uint64_t> pending_l0_reclaim_;
  // WAL recovery accumulates every recovery flush into ONE combined
  // VersionEdit, but VersionBuilder applies a single edit's deletes before
  // its adds. A recovery scatter must therefore not DeleteFile a slot that
  // was AddFile'd by an earlier recovery flush of the same combined edit.
  // Such deletes go to recovery_deferred_ instead, which is drained ONLY by
  // FinalizeRecovery into the first post-recovery edit (background
  // compactions demonstrably install between recovery commit and Adopt, so
  // the shared pending_l0_reclaim_ channel cannot provide exactly-once
  // ownership here). recovery_added_l0_ tracks exactly the in-combined-edit
  // additions. Guarded by the DB mutex (WAL recovery runs single-threaded
  // under it); recovery_deferred_ additionally uses pending_mu_ because
  // Adopt inspects it.
  bool in_recovery_install_ = false;
  std::set<uint64_t> recovery_added_l0_;
  std::vector<uint64_t> recovery_deferred_;
  // Recovery-time side-block health. A degraded file is conservative: routes
  // are published Untrusted rather than risking a false Cuckoo miss.
  std::vector<uint64_t> pending_l0_delete_;  // physical deletions
  // Deferred records/reclaims consumed by the CURRENT flush batch's finalize
  // (writer gate). Restored to the pending lists when that batch aborts so
  // an aborted batch can never lose the Manifest config record.
  std::vector<uint64_t> batch_deferred_reclaim_;
  // Restores the deferred records/reclaims consumed by the current batch
  // (writer gate held).
  void RestoreDeferredOnAbortLocked();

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
  // route_cuckoo_shrink_design.md section 7), merged by route
  // (the newest hint replaces older ones). Guarded by capacity_mu_.
  std::map<uint64_t, ShrinkHint> shrink_hints_;
  // Transitions of the flush batch currently being finalized (writer gate).
  std::vector<RouteCapacityTransition> batch_transitions_;
  // Per-route sampled fallback heat (docs section 9.1).
  std::vector<std::atomic<uint64_t>> route_heat_;
  // Metrics (relaxed atomics; sampled on the Get hot path).
  struct MetricsCounters {
    SampledCounter get_cuckoo_hit;
    SampledCounter get_probe_exact_hit;
    SampledCounter get_probe_candidate;
    SampledCounter get_probe_clean_miss;
    SampledCounter get_probe_untrusted;
    SampledCounter get_authoritative_miss;
    SampledCounter get_partial_clean_lookup;
    SampledCounter get_partial_dirty_fallback;
    SampledCounter get_untrusted_fallback;
    SampledCounter get_direct_probe_full_key_miss;
    SampledCounter get_fallback_sst_probes;
    SampledCounter get_bottom_sst_probes;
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
    // ---- flush/install segments (write-path only) ----
    std::atomic<uint64_t> flush_count{0};
    std::atomic<uint64_t> flush_snapshot_clone_ns{0};
    std::atomic<uint64_t> flush_route_apply_ns{0};
    std::atomic<uint64_t> flush_build_count{0};
    std::atomic<uint64_t> flush_abort_count{0};
    std::atomic<uint64_t> flush_abort_stale_image{0};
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
    std::atomic<uint64_t> worker_utilization_ns{0};
    // Parallel leaf job accounting (docs 7.5.8): one count per executed
    // leaf/group job; peak concurrency is folded in under compaction_exec_mu_.
    std::atomic<uint64_t> leaf_job_count{0};
    std::atomic<uint64_t> leaf_job_run_ns{0};
    std::atomic<uint64_t> leaf_job_open_count{0};
    // Phase split of leaf_job_run_ns (observability for the per-leaf cost):
    // merge-iterator construction, tombstone seeding, table build.
    std::atomic<uint64_t> leaf_job_iter_ns{0};
    std::atomic<uint64_t> leaf_job_seed_ns{0};
    std::atomic<uint64_t> leaf_job_build_ns{0};
    // Sub-phases of leaf_job_build_ns (seek/loop/finish) and the number of
    // compacted records fed to the lane builders.
    std::atomic<uint64_t> leaf_build_seek_ns{0};
    std::atomic<uint64_t> leaf_build_loop_ns{0};
    std::atomic<uint64_t> leaf_build_finish_ns{0};
    std::atomic<uint64_t> leaf_build_records{0};
    std::atomic<uint64_t> overlap_rejection_count{0};
    std::atomic<uint64_t> output_backpressure_ns{0};
    std::atomic<uint64_t> install_count{0};
    std::atomic<uint64_t> install_ns{0};
    std::atomic<uint64_t> install_apply_ns{0};
    std::atomic<uint64_t> install_apply_scatter_ns{0};
    std::atomic<uint64_t> install_apply_sink_ns{0};
    std::atomic<uint64_t> install_resolve_ns{0};
    std::atomic<uint64_t> install_sinkloop_ns{0};
    std::atomic<uint64_t> install_logapply_ns{0};
    // ---- file-level delta acceptance (E1; see EpochEngineMetrics) ----
    std::atomic<uint64_t> side_block_bytes{0};
    std::atomic<uint64_t> side_block_read_count{0};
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

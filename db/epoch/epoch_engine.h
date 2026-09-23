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
//     route-local FIFO fallback and an optional full-L0 oracle double read.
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
#include <unordered_set>
#include <utility>
#include <vector>

#include "db/epoch/capacity_coordinator.h"
#include "db/epoch/epoch_delta.h"
#include "db/epoch/epoch_install_hook.h"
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

class EpochEngine;

// Temporary miss diagnostics (EPOCH_VERIFY_ORACLE): dumps the logical and
// physical state for a key whose engine Get returned NotFound while the
// full-L0 oracle found a value.
std::string DebugMissDump(EpochEngine* engine, SuperVersion* sv,
                          const Slice& key);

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
  // Bounded range scans served by the route-local iterator (T1): the merge
  // was restricted to one route's physical files.
  uint64_t route_local_iter = 0;
  // Physical files dropped by the route-local iterator's [lower, upper)
  // overlap test, summed over all served scans. Evidence that bound pruning
  // (P4) is active; correctness is covered by the differential tests.
  uint64_t route_local_pruned_files = 0;
  // Range ops (DeleteRange / kTypeRangeDeletion records) on the epoch CF whose
  // endpoints did not carry byte-identical GaussDB route keys, i.e. whole
  // relation and whole database ranges as well as genuine contract
  // violations. They are served by the generic cross-route fallback (O1), so
  // this counter measures how often the single-route fast paths were skipped.
  // See EpochSlabOptions::strict_gaussdb_range_contract.
  uint64_t range_contract_fallback = 0;
  // ---- route state ----
  uint64_t trust_loss_insert_failure = 0;
  uint64_t trust_loss_dirty_threshold = 0;
  // ---- capacity ----
  uint64_t resident_capacity = 0;
  uint64_t build_reservation = 0;
  uint64_t retired_capacity = 0;
  uint64_t accounted_capacity = 0;
  uint64_t eviction_count = 0;
  uint64_t capacity_admission_failure = 0;
  // ---- rebuild ----
  uint64_t rebuild_success = 0;
  uint64_t rebuild_failure = 0;
  uint64_t grow_success = 0;
  // ---- compaction coordinator (docs/compaction_optimization_design.md
  // section 12) ----
  uint64_t plan_count = 0;
  uint64_t reservation_failure = 0;
  uint64_t stale_plan_retry = 0;
  uint64_t job_input_sst_bytes = 0;
  uint64_t job_output_sst_bytes = 0;
  uint64_t job_run_time_ns = 0;
  uint64_t worker_utilization_ns = 0;
  // ---- parallel leaf jobs (docs 7.5.8) ----
  uint64_t leaf_job_count = 0;
  uint64_t leaf_job_run_ns = 0;
  // Input files opened per leaf job (metadata only; observability for the
  // O(files x leaves) open cost of the per-leaf model).
  uint64_t leaf_job_open_count = 0;
  uint64_t leaf_job_peak_in_flight = 0;
  uint64_t leaf_jobs_queued = 0;
  uint64_t active_leaf_jobs = 0;
  // Sub-phases of leaf_job_build_ns and processed records.
  uint64_t overlap_rejection_count = 0;
  uint64_t output_backpressure_ns = 0;
  uint64_t install_count = 0;
  uint64_t install_ns = 0;
  uint64_t install_apply_ns = 0;
  uint64_t install_apply_scatter_ns = 0;
  uint64_t install_apply_sink_ns = 0;
  uint64_t install_sinkloop_ns = 0;
  uint64_t install_logapply_ns = 0;
  uint64_t install_commit_ns = 0;
  uint64_t install_publish_ns = 0;
  uint64_t install_hook_pre_ns = 0;
  uint64_t install_refresh_views_ns = 0;
  uint64_t install_batch_count = 0;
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
  // Number of live SST side-block property reads performed by repair/recovery.
  uint64_t side_block_read_count = 0;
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
  // Standalone PickSink task (not a tree with sink leaves).
  bool standalone_sink = false;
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

  // Section 11.2/11.3: precomputed final leaf ranges and immutable physical
  // metadata facts, all produced outside the install critical section.
  std::vector<std::pair<Leaf, KeyRange>> ordered_leaves;
  // Conservative real user-key bounds parallel to `ordered_leaves` (empty =
  // no such key). `leaf_lower_user_key[i]` is the smallest input key among
  // the inputs that overlap leaf i, so it is <= every key of leaf i;
  // `leaf_next_user_key[i]` is the smallest input key among the inputs that
  // begin after leaf i, so it is > every key of leaf i. Native input-iterator
  // clipping, range-del seeding and CompactionJob separators must be real CF
  // keys: route boundaries are synthetic prefix strings and must never be
  // compared by the CF comparators.
  std::vector<std::string> leaf_lower_user_key;
  std::vector<std::string> leaf_next_user_key;
  // `leaf_incoming[i]` is set when some input overlapping leaf i starts in an
  // earlier leaf; `leaf_outgoing[i]` when one ends in a later leaf. A single
  // leaf whose bounds have neither is exactly the leaf's key span, so the
  // build may route every in-range key to that leaf without a route lookup.
  std::vector<uint8_t> leaf_incoming;
  std::vector<uint8_t> leaf_outgoing;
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
// per-key index work are prebuilt here, against the pinned reader snapshot;
// the native install hook (docs/epoch_simple_unified_design.md section 8)
// installs those results verbatim when the route generation still matches.
// Other older flushes or compactions may commit first, and then the hook
// falls back to applying the carried descriptors against the evolved state
// (the prebuilt result is dropped and its capacity reservation released).
//
// The delta travels as a process-internal attachment on the flush's
// memtable VersionEdit (VersionEdit::SetEpochDelta). It is never encoded
// into the Manifest.
struct FlushEpochDelta : public EpochDelta {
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

  EpochDeltaKind kind() const override { return EpochDeltaKind::kFlush; }
};

// One scatter/sink install transaction's epoch payload: the completed
// physical tasks (worker-owned, kept alive by the engine until the batch
// outcome is known). Validation, projection deltas and the derived Manifest
// records are produced at apply time by the install hook against the exact
// base snapshot of the batch; the tasks themselves are immutable once
// complete.
struct CompactionEpochDelta : public EpochDelta {
  std::vector<CompactionTask*> tasks;
  EpochDeltaKind kind() const override { return EpochDeltaKind::kCompaction; }
};

// Wholesale per-route reset (eviction, rebuild admission): replaces the
// route image with Untrusted/empty and, when `capacity_record` is set,
// commits capacity 0 in the same edit. The expected generation is a fence:
// a mismatch aborts the batch (the caller retries on the next monitor pass).
struct RouteResetEpochDelta : public EpochDelta {
  uint64_t route = 0;
  uint64_t expected_generation = 0;
  bool release_token = true;
  EpochDeltaKind kind() const override { return EpochDeltaKind::kRouteReset; }
};

// A successful route suite rebuild/grow/shrink candidate. The candidate was
// built outside the DB mutex against `expected_generation`; the hook only
// installs it when that generation is still current, so a racing flush can
// never be silently overwritten.
struct RebuildEpochDelta : public EpochDelta {
  uint64_t route = 0;
  uint64_t expected_generation = 0;
  uint64_t build_capacity = 0;
  std::shared_ptr<const RouteProjection> projection;
  // The engine-owned build reservation that becomes the route's resident
  // token on success. Reset by the hook after a successful commit.
  std::shared_ptr<CapacityToken> reservation;
  EpochDeltaKind kind() const override { return EpochDeltaKind::kRebuild; }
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
//      attached deltas inside the native install hook, in memtable commit
//      order, applies them to the exact commit base, and derives the
//      file-level VersionEdit facts that ride the same LogAndApply. On
//      success the batch's final snapshot is visible with the new Version.
class EpochFlushContext {
 public:
  ~EpochFlushContext();

  Status BuildAndStage(ColumnFamilyData* cfd, const MutableCFOptions& moptions,
                       const FileOptions& fopts,
                       const std::vector<MemTable*>& mems,
                       const std::vector<SequenceNumber>& existing_snapshots,
                       SequenceNumber job_snapshot,
                       SnapshotChecker* snapshot_checker);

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
  uint64_t fetch_add(uint64_t v,
                     std::memory_order mo = std::memory_order_seq_cst) const {
    return value_->fetch_add(v, mo);
  }

 private:
  std::shared_ptr<std::atomic<uint64_t>> value_;
};

class EpochEngine : public EpochInstallHook {
 public:
  EpochEngine(DBImpl* db, ColumnFamilyData* cfd, EpochSlabOptions options);
  ~EpochEngine() override;

  // ---- native install hook (docs/epoch_simple_unified_design.md section 8) ----
  Status ApplyEpochDeltas(
      ColumnFamilyData* cfd, const std::shared_ptr<const EpochSnapshot>& base,
      const autovector<VersionEdit*>& edits, VersionEdit* derived_facts,
      std::shared_ptr<const EpochSnapshot>* next) override;
  void EpochInstallCommitted() override;
  void EpochInstallRolledBack() override;
  void EpochVersionsPublished() override;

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

  // T1 trigger: resolves the single route of a bounded range read. True only
  // when the router declares the no-cross-route contract, both iterate
  // bounds are present, and their route keys are byte-identical; the caller
  // additionally requires the route's range evidence to be complete before
  // it restricts the iterator's file set (route-local scan fast path).
  bool ResolveSingleRouteRange(const ReadOptions& read_options,
                               uint64_t* route) const;
  void CountRouteLocalIter() {
    metrics_.route_local_iter.fetch_add(1, std::memory_order_relaxed);
  }
  void CountRouteLocalPrunedFiles(uint64_t n) {
    if (n != 0) {
      metrics_.route_local_pruned_files.fetch_add(n,
                                                   std::memory_order_relaxed);
    }
  }
  // O1: a range op was admitted (or considered) although its endpoints did not
  // share one route key, so the engine serves it with the generic cross-route
  // fallback.
  void CountRangeContractFallback() {
    metrics_.range_contract_fallback.fetch_add(1, std::memory_order_relaxed);
  }

  std::shared_ptr<const EpochSnapshot> current_snapshot() const {
    // The current Version is the single authority for the committed epoch
    // state (docs/epoch_simple_unified_design.md section 8): the install hook
    // attaches every snapshot to the Version it belongs to, and the
    // SuperVersion built from that Version pins the very same object. This
    // accessor reads cfd_->current() under the same contract as the other
    // background readers in the engine (Versions are reference-counted and
    // immutable after publication).
    Version* v = cfd_ != nullptr ? cfd_->current() : nullptr;
    return v != nullptr ? v->epoch_snapshot() : nullptr;
  }
  uint64_t compaction_count() const {
    return compaction_count_.load(std::memory_order_relaxed);
  }
  uint64_t sink_count() const {
    return sink_count_.load(std::memory_order_relaxed);
  }

  // ---- write path (db mutex held) ----

  std::unique_ptr<EpochFlushContext> PrepareFlushLocked(
      const std::vector<MemTable*>& mems, uint64_t first_file_number = 0);

  // Shared per-delta application used by both the native install hook and
  // the recovery-flush install: tombstone lane, stage-0 outputs, per-route
  // handle allocations for stage sources. Appends
  // Version AddFile/DeleteFile entries to `edit` and epoch records to
  // `records`; route-capacity transitions are returned through the out
  // vector for the caller to apply or discard. `*next_io` is cloned from
  // `current` on first use and mutated in place afterwards.
  // Record sequence numbers are NOT stamped here; the caller stamps them
  // from next_record_seq_ in true commit order.
  // `batch_private_routes`, when non-null, collects the routes whose state in
  // `*next_io` was created by this install batch and is therefore invisible
  // to readers: a later delta of the same batch may then mutate that route's
  // Cuckoo core in place instead of cloning the whole table.
  Status ApplyOneFlushDeltaLocked(
      VersionEdit* edit, FlushEpochDelta* delta, const EpochSnapshot& current,
      std::shared_ptr<EpochSnapshot>* next_io,
      std::vector<RouteCapacityTransition>* transitions,
      std::unordered_set<uint64_t>* batch_private_routes = nullptr);

  // Native compaction delta application (docs/epoch_simple_unified_design.md
  // section 8): validates every task against the commit base, applies the
  // accepted ones into the candidate snapshot, emits their physical file
  // facts and capacity records into `edit` (the derived-facts VersionEdit of
  // the ongoing MANIFEST batch), and stages the accepted tasks for the
  // commit-time publication work (claims, metrics, shrink hints). Rejected
  // tasks carry their per-task status in `run_status`.
  Status ApplyOneCompactionDeltaLocked(
      CompactionEpochDelta* delta,
      const std::shared_ptr<const EpochSnapshot>& base, VersionEdit* edit,
      std::shared_ptr<EpochSnapshot>* next_io,
      std::vector<RouteCapacityTransition>* transitions);

  // Native route-reset delta (eviction, untrusted admission): replaces the
  // route image with the precomputed untrusted state when the generation
  // fence still matches. No MANIFEST facts are emitted (the reset is a pure
  // in-memory publication; the committed capacity tier is not touched).
  Status ApplyOneRouteResetDeltaLocked(
      RouteResetEpochDelta* delta,
      const std::shared_ptr<const EpochSnapshot>& base,
      std::shared_ptr<EpochSnapshot>* next_io,
      std::vector<RouteCapacityTransition>* transitions);

  // Native rebuild/grow/shrink delta: installs the candidate projection only
  // when `expected_generation` is still current and commits the new capacity
  // tier in the same VersionEdit.
  Status ApplyOneRebuildDeltaLocked(
      RebuildEpochDelta* delta,
      const std::shared_ptr<const EpochSnapshot>& base, VersionEdit* edit,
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

  // Validation-only preflight of a flush batch, called by MemTableList right
  // before the batch's LogAndApply with the DB mutex held. It keeps the
  // historical failure contract (a stale patch aborts the attempt before the
  // MANIFEST write; memtables are restored and the caller reports success)
  // while the actual snapshot mutation happens in ApplyEpochDeltas.
  Status PrepareFlushBatchLocked(const autovector<VersionEdit*>& edit_list);

  // Deletes worker-built SSTs that never became visible because their batch
  // aborted before LogAndApply (docs/write_path_sst_lifecycle_refactor_design
  // .md section 6: Building -> failure must delete the pending output, never
  // publish it). Only patch outputs are collected; consumed inputs stay
  // untouched. Best-effort: failures are logged and ignored.
  void DeleteAbandonedFiles(const std::vector<uint64_t>& files);

  // Called by MemTableList right after the batch's LogAndApply with the batch
  // status. Returns true when the failure was produced by the epoch install
  // hook and has already been rolled back (the caller must then treat the
  // attempt as a non-fatal retry, exactly like the historical finalize
  // contract). Always false on success.
  bool FlushBatchOutcomeLocked(const Status& s);

  // ---- read path (no db mutex) ----

  Status Get(const ReadOptions& read_options, SuperVersion* sv,
             SequenceNumber snapshot, bool is_latest, const Slice& key,
             PinnableSlice* value, ReadCallback* callback);

  // Batched point read for the managed column family. `keys` must be sorted by
  // user key (DBImpl::MultiGetImpl guarantees it); same-route runs share one
  // resolved route read view. Per-key semantics (memtable, Cuckoo arbitration,
  // route-local fallback, bottom probe) are identical to Get.
  Status MultiGet(const ReadOptions& read_options, SuperVersion* sv,
                  SequenceNumber snapshot, bool is_latest,
                  const std::vector<Slice>& keys,
                  const std::vector<PinnableSlice*>& values,
                  std::vector<Status>* statuses, ReadCallback* callback);

  // Diagnostics for EPOCH_VERIFY_ORACLE value/miss mismatches: the
  // DebugMissDump route state plus every version of `key` found in the pinned
  // Version's live files (file number, physical/logical level, seq, type,
  // value). Never used on the hot path.
  std::string DebugKeyState(SuperVersion* sv, const Slice& key);

  Status FullL0OracleGet(const ReadOptions& read_options, SuperVersion* sv,
                         SequenceNumber snapshot, const Slice& key,
                         PinnableSlice* value, ReadCallback* callback);

  // ---- background compaction ----

  // Pick + execute one compaction task synchronously (compaction test
  // driver, WaitForCompactionDrain and single-threaded executors). Returns
  // false when nothing is ready or the coordinator is busy. Every task runs
  // as a physical merge on the same pipeline.
  bool RunOneCompaction();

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
  const RouteState* TEST_RouteState(uint64_t route) const {
    return current_snapshot()->route_state(route);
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

  // Test hooks for the full four-domain reservation surface (design
  // section 4).
  void TEST_Release(const CompactionReservation& r) { ReleaseReservation(r); }

  // Test hooks: plan one task (holding its reservation) and validate any
  // plan against an arbitrary snapshot (design sections 5 and 13.1).
  std::unique_ptr<CompactionTask> TEST_PlanNextTask();
  Status TEST_StressExecuteTask(std::unique_ptr<CompactionTask> task);
  Status TEST_ValidateTask(const CompactionTask& task,
                           const EpochSnapshot& current) const {
    return ValidateTaskAgainst(task, current);
  }

 private:
  friend class EpochFlushContext::Impl;

  // Single-key point read with the route context already resolved by the
  // caller (Get: one key; MultiGet: one route read view per same-route run).
  Status GetWithRoute(const ReadOptions& read_options, SuperVersion* sv,
                      SequenceNumber snapshot, const Slice& key, uint64_t route,
                      const EpochSnapshot* snap,
                      const EpochSnapshot::RouteReadView& route_view,
                      PinnableSlice* value, ReadCallback* callback);

  // Formal rebuild/grow/shrink job: at most one per route (rebuild_inflight
  // dedup, docs section 10.3). Guarded by capacity_mu_.
  struct RouteRebuildJob {
    enum class Kind : uint8_t { kRebuild = 0, kGrow = 1, kShrink = 2 };
    uint64_t route = 0;
    uint64_t build_capacity = 0;
    Kind kind = Kind::kRebuild;
    std::shared_ptr<CapacityToken> reservation;  // kBuild account
    uint64_t captured_generation = 0;
  };

  // ---- compaction coordinator pipeline (design sections 3-8) ----
  uint32_t ResolveWorkerCount() const;
  // Engine/job metrics for one installed task (design section 12).
  void RecordInstalledTaskMetrics(const CompactionTask& task);
  // Plan one independent task from the latest snapshot, or nullptr when no
  // unreserved work exists. Metadata-only: never opens an SST, never takes
  // the DB mutex (section 11.7).
  std::unique_ptr<CompactionTask> PlanNextTask();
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
    EpochEngine* owner = nullptr;  // set for native-pool jobs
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
  // One native install transaction (a CompactionEpochDelta through
  // LogAndApply). Trivial tasks are batched into a single publication
  // (section 11.1); tasks that fail validation are discarded without
  // affecting the others (section 10.1).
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


  // Scheduler entry points (all run on the native LOW pool).
  static void PlannerThunk(void* arg);
  static void LeafJobThunk(void* arg);
  static void InstallThunk(void* arg);
  static void CapacityThunk(void* arg);
  void RunPlannerPass();
  void RunLeafJobTask(const LeafJob& job);
  // Schedules one leaf span as a native LOW job and bumps the outstanding
  // counter. Caller holds compaction_exec_mu_.
  void ScheduleLeafLocked(CompactionTask* task, uint32_t first, uint32_t last);
  // Schedules queued leaf jobs while the native pool has room below the
  // engine's share (pool_cap_ - 1). Caller holds compaction_exec_mu_.
  void PumpLeafJobsLocked();
  void RunInstallPass();
  void RunCapacityPass();
  // Increments scheduled_jobs_ and enqueues one LOW-priority native job.
  void ScheduleJob(void (*fn)(void*), void* arg);
  static void ParallelBuildThunk(void* arg);
  // Runs fn(i) for i in [0, count) on spare background threads plus the
  // calling thread. Deadlock-free under the install slot: helpers only run
  // the same pure body and the caller always works instead of idling.
  void ParallelForRoutes(size_t count, const std::function<void(size_t)>& fn);
  void OnScheduledJobDone();
  void MaybeSchedulePlanner();
  void MaybeScheduleInstaller();
  void MaybeScheduleCapacity();
  // Native LOW pool parallelism this engine may use (max_background_compactions
  // resolved the same way DBImpl::GetBGJobLimits does).
  uint32_t ResolvePoolWorkers() const;
  void InstallBatchOnInstaller(
      std::vector<std::unique_ptr<CompactionTask>>& batch);
  void NotifyCompaction();

  // Applies the recorded capacity transitions of one publication (DB mutex
  // held, commit time): promote fresh reservations to resident and move
  // replaced generations to retired (docs sections 6.5 and 7.3).
  void ApplyCapacityTransitions(
      const std::vector<RouteCapacityTransition>& transitions);
  // Preflight of one candidate route from resident projection counters.
  // Read-only: no key capture, state change, reservation, or task.
  struct PreflightResult {
    uint64_t route = 0;
    uint64_t captured_generation = 0;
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
    // Files whose `kRouteSideDirtyIdentity` sections were reclaimed as point
    // evidence with a fresh handle at build time. The caller consumes these
    // claims after publishing (or releasing) the candidate, so a concurrent
    // writer can never claim the same handle before the public locator owns
    // it.
    std::vector<uint64_t> reclaimed_files;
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
  // the install hook and persists the committed tier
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
  // Claim lifetime (docs/epoch_simple_unified_design.md section 9): stage the
  // sealed output claims of an applied batch for consumption after the batch's
  // Version has become current, and drain claims staged by the previous batch.
  void DeferClaimConsumption(uint64_t route,
                             const std::vector<uint64_t>& files);
  void ConsumeDeferredClaims();
  // Last committed tier known to this process (route -> capacity; an absent
  // entry means "no committed record yet", i.e. the configured C0). Guarded
  // by the DB mutex: written only from publication paths.
  std::map<uint64_t, uint64_t> committed_route_capacity_;
  std::vector<std::pair<uint64_t, uint64_t>> staged_route_capacity_;

  // Whole-route eviction until the accounted capacity drops below the
  // 75% target (docs sections 7.4 and 9.2).
  void EvictToTarget(const std::shared_ptr<const EpochSnapshot>& snapshot);
  // One eviction transaction: publish Untrusted/nullptr for the victim and
  // retire its generation, all inside the native install hook (docs
  // section 6.5 / epoch_simple_unified_design.md section 8).
  Status EvictRouteOnce(uint64_t route);

  // Hotness sampling (docs sections 5.6 and 9.1): thread-local sampled,
  // shard-free per-route counters drained by the monitor for scoring.
  void RecordRouteFallbackCost(uint64_t route);
  uint64_t DrainRouteHeat(uint64_t route);

  // Installs a validated scatter inside the install hook: stage-0 partition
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
  // In-memory handoff of finalized flush side sections: the flush delta is
  // published from the same call that built the SST, so it consumes the
  // collector's sections directly instead of decoding the table property it
  // just encoded. Bounded by explicit arming per output file number.
  std::shared_ptr<epoch::RouteSideSectionSink> side_section_sink_;
  // Set by EpochInstallRolledBack() when the rolled-back batch was aborted
  // by a flush delta; consumed by FlushBatchOutcomeLocked() exactly once.
  bool last_hook_failure_swallowable_ = false;

  // ---- native install-batch staging (ProcessManifestWrites hook) ----
  // State accumulated by ApplyEpochDeltas() and consumed by
  // EpochInstallCommitted()/EpochInstallRolledBack(). Guarded by the DB
  // mutex; a batch spans exactly one ProcessManifestWrites invocation.
  bool install_batch_active_ = false;
  bool install_batch_recovering_ = false;
  // Flush outputs/guards of every applied flush delta, for rollback cleanup
  // and post-commit guard release.
  std::vector<uint64_t> install_batch_flush_outputs_;
  std::vector<std::shared_ptr<FlushPendingOutputGuard>>
      install_batch_flush_guards_;
  // Completed physical tasks accepted by the batch (compaction delta).
  std::vector<CompactionTask*> install_batch_tasks_;
  // Capacity transitions staged by the applied deltas.
  std::vector<RouteCapacityTransition> install_batch_transitions_;
  // Transient (Incomplete/Busy) hook failure: a retry flush must be queued
  // when the batch is rolled back so synchronous waiters make progress.
  bool install_batch_retry_flush_ = false;
  // COW accounting of the batch's snapshot construction (folded into
  // cmetrics_ on commit).
  CowSnapshotStats install_batch_cow_;
  // The batch's next snapshot, staged so commit-time bookkeeping (shrink
  // hints) can inspect the exact image that is being published. The Version
  // remains the single authority; this is not a second visibility path.
  std::shared_ptr<const EpochSnapshot> install_batch_next_;
  // Rebuild/grow/shrink candidate of this batch, staged for commit (the
  // reservation token becomes the route's resident token on success).
  std::shared_ptr<RebuildEpochDelta> install_batch_rebuild_;
  // Sealed output handle claims may only be recycled after the Version that
  // publishes their output is current. Consuming a claim any earlier (in the
  // hook, or after the MANIFEST write but before AppendVersion) leaves the
  // handle neither outstanding nor visible in the published locator, so a
  // concurrent build can claim it again and two live SSTs end up sharing one
  // handle; a later sink then retires that shared handle and removes the
  // resident entry of a key whose newest record lives in the other file.
  // Consumption is therefore deferred by exactly one install batch:
  // `route -> output file numbers` is staged while the batch applies and
  // drained at the next hook invocation, when the previous batch's snapshot is
  // visible through cfd_->current(). Map/vector entries are tiny and bounded
  // by the outputs of one batch.
  std::map<uint64_t, std::vector<uint64_t>> deferred_claim_consumption_;
  // Guards `deferred_claim_consumption_`. Staging happens inside publication
  // (the DB mutex may be released there) and consumption runs after the
  // batch's Versions are current, off the DB mutex, so claim bookkeeping has
  // its own lock instead of relying on the DB mutex.
  std::mutex claim_mu_;

 public:

 private:
  // ---- native background-pool scheduler ----
  // Every epoch background unit (planner pass, leaf job, install pass,
  // capacity pass) is one Env::LOW job on the native thread pool sized by
  // max_background_compactions; the engine owns no threads of its own. The
  // pool is shared with native flush/compaction work, so starvation is
  // avoided by capping concurrent epoch leaf jobs below the pool size.
  std::mutex compaction_mu_;
  std::condition_variable compaction_cv_;
  bool stop_compaction_ = false;
  // Scheduling lock: task queues, reservations and active-task bookkeeping
  // only (design section 3.3). Physical jobs and installs never hold it.
  std::mutex compaction_exec_mu_;
  // Tasks whose physical inputs are reserved and whose leaf jobs are queued
  // or running. Owns every task until it completes (or teardown discards it).
  std::deque<std::unique_ptr<CompactionTask>> tasks_in_flight_;
  std::deque<std::unique_ptr<CompactionTask>> done_jobs_;
  // Leaf jobs scheduled on the native pool but not yet finished.
  std::atomic<uint32_t> leaf_jobs_outstanding_{0};
  // Leaf jobs waiting for a free slot in the engine's share of the pool
  // (guarded by compaction_exec_mu_). Bounds queue flooding: the engine
  // never has more than pool_cap_ - 1 leaf jobs scheduled or running.
  std::deque<LeafJob> pending_leaf_jobs_;
  uint64_t leaf_jobs_peak_ = 0;
  // Single-flight flags for the scheduled passes.
  std::atomic<bool> planner_scheduled_{false};
  std::atomic<bool> installer_scheduled_{false};
  std::atomic<bool> capacity_scheduled_{false};
  // Scheduled-but-not-finished native jobs (all kinds); teardown waits on it.
  std::atomic<uint32_t> scheduled_jobs_{0};
  std::mutex jobs_mu_;
  std::condition_variable jobs_cv_;
  // Async scheduling is enabled by StartCompactionThread; tests disable it to
  // drive the pipeline deterministically.
  std::atomic<bool> async_scheduling_{false};
  // Resolved LOW-pool parallelism (max_background_compactions) at Start.
  uint32_t pool_cap_ = 1;
  // Tasks completed by leaf jobs but not yet published. Guarded by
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
  std::atomic<uint64_t> next_record_seq_{1};

  // WAL recovery accumulates every recovery flush into ONE combined
  // VersionEdit; this flag marks that install window for the hook. Guarded by
  // the DB mutex (WAL recovery runs single-threaded under it).
  bool in_recovery_install_ = false;

  // ---- capacity / trust management state ----
  // Shared with every capacity token: route states pinned by old
  // snapshots can outlive the engine (see CapacityToken).
  std::shared_ptr<CapacityCoordinator> capacity_;
  mutable std::mutex capacity_mu_;
  std::mutex capacity_exec_mu_;
  std::atomic<bool> capacity_notify_{false};
  std::map<uint64_t, RouteRebuildJob> rebuild_jobs_;
  std::map<uint64_t, std::chrono::steady_clock::time_point> candidate_since_;
  // P0 no-progress guard for the repair loop: a route whose repair could not
  // reduce its failed-pair population (dirty sections that could not be
  // reclaimed) must not be rebuilt again until its evidence generation
  // changes; otherwise the capacity monitor livelocks. Written and read only
  // by the serialized monitor pass.
  struct RepairProgress {
    uint64_t generation = 0;
    bool exhausted = false;
  };
  std::map<uint64_t, RepairProgress> repair_progress_;
  // Sink-created shrink opportunities (docs
  // route_cuckoo_shrink_design.md section 7), merged by route
  // (the newest hint replaces older ones). Guarded by capacity_mu_.
  std::map<uint64_t, ShrinkHint> shrink_hints_;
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
    std::atomic<uint64_t> route_local_iter{0};
    std::atomic<uint64_t> route_local_pruned_files{0};
    std::atomic<uint64_t> range_contract_fallback{0};
    std::atomic<uint64_t> trust_loss_insert_failure{0};
    std::atomic<uint64_t> trust_loss_dirty_threshold{0};
    std::atomic<uint64_t> eviction_count{0};
    std::atomic<uint64_t> capacity_admission_failure{0};
    std::atomic<uint64_t> rebuild_success{0};
    std::atomic<uint64_t> rebuild_failure{0};
    std::atomic<uint64_t> grow_success{0};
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
    std::atomic<uint64_t> reservation_failure{0};
    std::atomic<uint64_t> stale_plan_retry{0};
    std::atomic<uint64_t> job_input_sst_bytes{0};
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
    // merge-iterator construction, tombstone seeding, table build.
    // compacted records fed to the lane builders.
    std::atomic<uint64_t> overlap_rejection_count{0};
    std::atomic<uint64_t> output_backpressure_ns{0};
    std::atomic<uint64_t> install_count{0};
    std::atomic<uint64_t> install_ns{0};
    std::atomic<uint64_t> install_apply_ns{0};
    std::atomic<uint64_t> install_apply_scatter_ns{0};
    std::atomic<uint64_t> install_apply_sink_ns{0};
    std::atomic<uint64_t> install_sinkloop_ns{0};
    std::atomic<uint64_t> install_logapply_ns{0};
    std::atomic<uint64_t> install_commit_ns{0};
    std::atomic<uint64_t> install_publish_ns{0};
    std::atomic<uint64_t> install_hook_pre_ns{0};
    std::atomic<uint64_t> install_refresh_views_ns{0};
    std::atomic<uint64_t> install_batch_count{0};
    // ---- file-level delta acceptance (E1; see EpochEngineMetrics) ----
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
}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE

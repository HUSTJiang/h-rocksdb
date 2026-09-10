// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
// This source code is licensed under both the GPLv2 (found in the
// COPYING file in the root directory) and Apache 2.0 License
// (found in the LICENSE.Apache file in the root directory).
//
// Pure per-route handle-locator state builder (docs/handle_locator_design.md
// sections 6, 8, 11 and 13): handle allocation, key -> handle Cuckoo updates,
// locator remap/retire, refcounts, trust transitions and rebase.
//
// The canonical key log, tombstone log and sink shift stay shared with the
// KSE path (RouteKeyLogNode via RouteStateManager helpers); in handle mode
// RouteKeyEntry.kse carries the key's handle. Persistence is exclusively
// owned by the RocksDB Manifest (kHandleFlush/kHandleScatter/kHandleSink/
// kHandleRouteSnapshot records). Publication is owned by the engine: a
// builder output is folded into the next engine snapshot, which is published
// atomically together with the partition index.
//
// Invariants (design section 18):
//   * every flush touching a route advances its generation by exactly one,
//     with or without key updates;
//   * every live key has exactly one handle; every handle has exactly one
//     locator state; kFile locators carry a non-zero file number;
//   * rebase (dense rebuild) never publishes a lossy table: any unlocatable
//     live key aborts the rebase and keeps the old view.

#pragma once

#include "rocksdb/rocksdb_namespace.h"

#include <cstdint>
#include <functional>
#include <memory>
#include <set>
#include <string>
#include <vector>

#include "db/epoch/epoch_manifest_records.h"
#include "db/epoch/epoch_types.h"
#include "rocksdb/slice.h"
#include "rocksdb/status.h"
#include "table/epoch_slab/route_handle_locator.h"
#include "table/epoch_slab/route_state_manager.h"

namespace ROCKSDB_NAMESPACE {
namespace epoch {

// Newest-file locator for rebase (design section 14.3
// BuildCanonicalLatestKeyImage): resolves the physical SST holding the
// newest version of `slab_key` in the route's non-bottom files. Needed only
// for live keys whose locator truth is stale (kEmpty/kRetired or a consumed
// file); ordinary keys rebase from their locator file without any SST read.
using HandleLocateNewestFn =
    std::function<Status(const std::string& slab_key, uint64_t* file_number)>;

class HandleStateManager {
 public:
  HandleStateManager() = default;
  HandleStateManager(uint64_t hash_seed, RouteCapacityEnv env = {})
      : hash_seed_(hash_seed), env_(std::move(env)) {}

  void set_locate_newest(HandleLocateNewestFn fn) {
    locate_newest_ = std::move(fn);
  }

  // ---- pure state builders (return a new immutable RouteState) ----

  // One flush source: a fresh physical SST and the slab keys it carries for
  // this route. Sources must arrive in deterministic publication order
  // (design section 13.5); one handle is allocated per source.
  struct FlushSource {
    uint64_t file_number = 0;
    std::vector<std::string> keys;  // slab lookup keys
  };

  // Registers a flush batch: allocates one handle per source, inserts
  // (key -> handle), extends the locator and moves refcounts. Always
  // advances the generation by one, even for key-less (tombstone-only or
  // file-less) routes. On namespace exhaustion returns Aborted without
  // changing state (the engine rebases first, see NeedsRebase).
  // `payload` is the exact Manifest record content (checksum is a wire
  // field filled by EncodeRecords, not here).
  Status ApplyFlush(const RouteState* old_state,
                    std::vector<FlushSource> sources,
                    std::vector<RouteTombstone> tombstones, uint64_t route,
                    uint64_t watermark,
                    std::shared_ptr<const RouteState>* out,
                    HandleFlushPayload* payload,
                    RouteApplyInfo* info = nullptr);

  // Frozen log-only publication (docs/handle_locator_design.md section
  // 14.3): identical to the path ApplyFlush takes for a replay-poisoned
  // route, forced on by the engine when namespace exhaustion survives a
  // rebase attempt. Keys enter the canonical log with the null handle, the
  // locator/cursor do not move, the route stays Untrusted, and reads fall
  // back until a rebase re-resolves every key physically. Never fails.
  Status ApplyFlushFrozen(const RouteState* old_state,
                          const std::vector<FlushSource>& sources,
                          const std::vector<RouteTombstone>& tombstones,
                          uint64_t route,
                          std::shared_ptr<const RouteState>* out,
                          HandleFlushPayload* payload);

  // Scatter install: remaps existing handles onto output files (or kEmpty).
  // Keys keep their Cuckoo payload; refcounts are untouched. `remaps` must
  // be unique and ascending; handles must already exist.
  Status ApplyScatterRemap(const RouteState* old_state,
                           std::vector<HandleRemap> remaps, uint64_t route,
                           uint64_t watermark,
                           std::shared_ptr<const RouteState>* out,
                           HandleScatterPayload* payload);

  // Sink cleanup: removes the given keys from the handle index, decrements
  // their refcounts, retires drained handles and advances the sink shift.
  // Routes without a resident index keep their canonical log untouched but
  // still advance the shift.
  //
  // `consumed_files` (nullptr = no filtering) guards worker-precomputed
  // listings: a key whose CURRENT handle resolves to a live file outside
  // the consumed set was re-written by a racing flush after the listing
  // and must survive (section 7.3). Fresh install-time listings never trip
  // the filter (they were computed against the same state), and recovery
  // replay always passes nullptr (verbatim record application).
  Status ApplySink(const RouteState* old_state,
                   const std::vector<std::string>& delete_keys,
                   uint64_t shift_delta, uint64_t route, uint64_t watermark,
                   std::shared_ptr<const RouteState>* out,
                   HandleSinkPayload* payload, RouteApplyInfo* info = nullptr,
                   const std::set<uint64_t>* consumed_files = nullptr);

  // ---- recovery replay (verbatim, generation-validated) ----

  // Applies one decoded record. The codec already verified the checksum;
  // base_generation must equal the route's current generation, otherwise the
  // whole delta is skipped and the route publishes Untrusted with its prior
  // log (design section 11.3: never publish a possibly-lossy Cuckoo).
  // `live_files` validates referenced file numbers. Recovery supplies the
  // historical file universe (not merely the final live set), because a
  // scatter target may be consumed by a later publication.
  // `min_capacity` floors funded rebuilds (committed tier, like the KSE
  // path). `capacity_out` receives the funded tier (0 when unfunded).
  // `defer_index` (recovery pass 2): fold the canonical log, locator,
  // refcounts, allocator cursor and trust metadata only; no index is built
  // or consulted. The route keeps its recorded trust with index == nullptr
  // and readers fall back until BuildInitialHandleState funds the table
  // once per route (docs section 10.5 pattern, O(records) not O(records^2)).
  Status ApplyRecordedFlush(const RouteState* old_state,
                            const HandleFlushPayload& payload,
                            const std::set<uint64_t>& live_files,
                            uint64_t route, uint64_t min_capacity,
                            std::shared_ptr<const RouteState>* out,
                            uint64_t* capacity_out, bool defer_index = false);
  Status ApplyRecordedScatter(const RouteState* old_state,
                              const HandleScatterPayload& payload,
                              const std::set<uint64_t>& live_files,
                              uint64_t route,
                              std::shared_ptr<const RouteState>* out);
  Status ApplyRecordedSink(const RouteState* old_state,
                           const HandleSinkPayload& payload,
                           const std::set<uint64_t>& live_files, uint64_t route,
                           uint64_t min_capacity,
                           std::shared_ptr<const RouteState>* out,
                           uint64_t* capacity_out, bool defer_index = false);
  Status ApplyRecordedSnapshot(const RouteState* old_state,
                               const HandleSnapshotPayload& payload,
                               const std::set<uint64_t>& live_files,
                               uint64_t route, uint64_t min_capacity,
                               std::shared_ptr<const RouteState>* out,
                               uint64_t* capacity_out,
                               bool defer_index = false);

  // Funds and builds the route handle index once from the canonical image
  // of a (possibly deferred-replay) state (recovery pass 3, docs section
  // 10.5). The tier is the committed capacity floored at `min_capacity`,
  // or the tier that fits the live key count when nothing was committed.
  // Publishes Available with a clean bitset when the fresh build resolves
  // every live key to exactly its logged handle; a null handle in the
  // image, a budget refusal, a build failure or any validation miss
  // publishes Untrusted instead (never a lossy table).
  Status BuildInitialHandleState(
      uint64_t route, const RouteState* state, uint64_t min_capacity,
      std::shared_ptr<const RouteState>* out, uint64_t* capacity_out);

  // ---- rebase ----

  // True when the route should rebase before the next allocating flush
  // (design section 21.3: next_handle at 80% of the 8-bit namespace by
  // default; threshold_pct configurable).
  bool NeedsRebase(const RouteState* state,
                   uint32_t threshold_pct = 80) const;

  // ---- capacity tiers (shared arithmetic with the monitor) ----

  uint64_t NextGrowCapacity(uint64_t current_capacity) const;
  uint64_t BuildCapacityFor(uint64_t unique_keys) const;
  uint64_t ShrinkTargetCapacity(uint64_t current_capacity,
                                uint64_t live_entries) const;

  // Dense single-route rebuild (design sections 6.3 and 14.3): reassigns
  // handles 1..N over the live files, rebuilds the index with the full
  // canonical image (resolving every pending group exactly), and emits the
  // equivalent snapshot payload. Any unlocatable live key, build failure or
  // capacity refusal aborts with Incomplete and leaves the old view
  // untouched (rebase is an optimization; aborting is always safe).
  // `live_files` validates locator truth without SST reads; only
  // stale-homed keys consult `locate_newest_` (set via set_locate_newest).
  Status RebaseRoute(const RouteState* state, uint64_t route,
                     const std::set<uint64_t>& live_files,
                     std::shared_ptr<const RouteState>* out,
                     HandleSnapshotPayload* snapshot);

  // Serializes a resident route state into the exact kHandleSnapshot record
  // content (rebuild/grow/shrink publications persist the committed tier
  // through it; design section 11.1). The checksum is a wire field filled
  // by EncodeRecords.
  HandleSnapshotPayload SnapshotOf(const RouteState& state,
                                          uint64_t route);

  // Rebuilds a handle index from a deduplicated live-key set with an exact
  // declared capacity. Attributable failures are reported to the caller.
  static std::shared_ptr<RouteHandleIndex> BuildHandleCuckoo(
      const std::vector<std::pair<std::string, Handle>>& live_keys,
      uint64_t hash_seed, uint64_t capacity,
      std::vector<RouteHandleIndex::InsertFailure>* failures = nullptr);

  // Publishes whole-route trust loss without any key-state delta (capacity
  // monitor eviction, manual invalidation). The canonical logs, locator,
  // refcounts and allocator cursor survive; the index and its capacity token
  // are dropped and the generation advances by one (the caller retires the
  // old token in the same publication transaction).
  static Status ApplyTrustLoss(const RouteState* old_state, uint64_t route,
                               std::shared_ptr<const RouteState>* out);

  // Aggregate diagnostics over a set of published route states.
  static RouteStateStats EstimateStats(
      const std::vector<std::shared_ptr<const RouteState>>& states);

  // Collects the canonical live-key image of a handle route: slab key ->
  // latest-log handle (RouteKeyEntry.kse carries the handle in handle mode).
  static void CollectLiveHandles(
      const RouteState& state,
      std::unordered_map<std::string, Handle>* out);

  // Resolves the pre-batch live handle of every key in `keys` (kHandleNull
  // when absent) from the immutable writer owner image.  This compatibility
  // helper is O(batch) and never performs a canonical-history walk; online
  // callers must use the image carried by the snapshot.
  static Status ResolvePreBatchHandles(
      const RouteState* old_state, uint64_t hash_seed,
      const std::vector<std::string>& keys, std::vector<Handle>* handles_out);
  uint64_t hash_seed() const { return hash_seed_; }
  const RouteCapacityEnv& env() const { return env_; }

  private:
  // Shared implementation of the frozen log-only publication (also taken
  // by ApplyFlush when the route is already replay-poisoned).
  Status ApplyFlushFrozenLocked(
      const RouteState* old_state, const RouteHandleState* old_handle,
      const std::vector<FlushSource>& sources,
      const std::vector<RouteTombstone>& tombstones, uint64_t route,
      std::shared_ptr<const RouteState>* out, HandleFlushPayload* payload);

  uint64_t hash_seed_ = 0;
  RouteCapacityEnv env_;
  HandleLocateNewestFn locate_newest_;
};

}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE

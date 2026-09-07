// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
// This source code is licensed under both the GPLv2 (found in the
// COPYING file in the root directory) and Apache 2.0 License
// (found in the LICENSE.Apache file in the root directory).
//
// Pure per-route state builder (Cuckoo + Journal + Range Tombstones) with
// the three-state trust machine of
// docs/epoch_get_and_cuckoo_capacity_design.md sections 5.2 and 6.
//
// Persistence is exclusively owned by the RocksDB Manifest. Publication is
// owned by the engine: a builder output is folded into the next engine
// snapshot, which is published atomically together with the partition index.
//
// The builder never rebuilds a table inline and never grows one inside a
// publication transaction (docs section 8.2). A delta applies incrementally
// to the current generation; attributable insertion failures mark the
// candidate bucket pairs dirty (PartiallyUntrusted) or publish Untrusted at
// the 40% dirty ratio. Only a full rebuild performed by the capacity monitor
// can return a route to Available.
//
// New tables (first touch) are funded through the RouteCapacityEnv reserve
// callback; when the shared budget cannot fund one, the route publishes as
// Untrusted with a complete canonical key log and the monitor rebuilds it
// once capacity frees up.

#pragma once

#include "rocksdb/rocksdb_namespace.h"

#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <unordered_map>
#include <vector>

#include "db/epoch/capacity_coordinator.h"
#include "db/epoch/epoch_types.h"
#include "rocksdb/slice.h"
#include "rocksdb/status.h"
#include "table/epoch_slab/route_latest_index.h"
#include "table/epoch_slab/slab_types.h"

namespace ROCKSDB_NAMESPACE {
namespace epoch {

struct RouteStateStats {
  uint64_t routes = 0;
  uint64_t entries = 0;
  uint64_t tombstones = 0;
  uint64_t cuckoo_slot_bytes = 0;
  uint64_t resident_capacity = 0;
  uint64_t dirty_buckets = 0;
  uint64_t routes_available = 0;
  uint64_t routes_partially_untrusted = 0;
  uint64_t routes_untrusted = 0;
};

// Capacity environment of the route builder.
struct RouteCapacityEnv {
  // Reserve `capacity` logical entries for a new Cuckoo generation of
  // `route`. Returns nullptr when the shared budget cannot fund the table;
  // the route then publishes Untrusted (keys-only) until the capacity
  // monitor rebuilds it. Null callback = unbounded standalone builds
  // (unit tests).
  std::function<std::shared_ptr<CapacityToken>(uint64_t route,
                                               uint64_t capacity)>
      reserve;
  // C0 (docs section 7.1).
  uint64_t initial_capacity = 65536;
  uint32_t growth_factor = 2;
  // Target load factor in percent (docs section 7.1: 90).
  uint32_t target_load_factor_pct = 90;
};

// One sink-created shrink opportunity
// (docs/route_cuckoo_collision_and_shrink_design.md section 7). Created only
// by a successfully published sink that actually deleted live entries from
// the route Cuckoo; carries no key material. The capacity monitor consumes
// it and re-validates every condition against a fresh snapshot.
struct ShrinkHint {
  uint64_t route = 0;
  uint64_t post_sink_generation = 0;
  uint64_t current_capacity = 0;
  uint64_t post_sink_live_entries = 0;
  uint64_t deleted_live_entries = 0;
};

// Diagnostic output of one delta application.
struct RouteApplyInfo {
  bool built_initial_table = false;
  bool insert_failed = false;
  bool became_untrusted = false;
  bool admission_denied = false;
  uint64_t new_dirty_buckets = 0;
  // Collision groups discovered incrementally whose pre-existing member's
  // identity is not recoverable; the group's buckets were marked dirty and
  // the route published PartiallyUntrusted (or Untrusted at the threshold)
  // until a full build resolves them (docs section 4).
  uint64_t collision_pending_groups = 0;
  // Sink outputs: live entries actually deleted from the resident Cuckoo
  // and the shrink opportunity they created (docs section 7).
  uint64_t sink_deleted_live_entries = 0;
  bool shrink_hint_created = false;
  ShrinkHint shrink_hint;
  // Handle-locator pre-batch oracle diagnostics
  // (docs/handle_locator_design.md: exact O(batch) liveness resolution):
  // keys decided through the resident index, deferred identities and
  // canonical-log walks. Informational only; never drives control flow.
  uint64_t prebatch_index_decided = 0;
  uint64_t prebatch_deferred = 0;
  uint64_t prebatch_walks = 0;
};

class RouteStateManager {
 public:
  RouteStateManager() = default;
  RouteStateManager(uint64_t hash_seed, RouteCapacityEnv env = {})
      : hash_seed_(hash_seed), env_(std::move(env)) {}

  // ---- pure state builders (return a new immutable RouteState) ----

  // Registers a flush batch: inserts/updates (key, kse) entries and appends
  // range tombstones. Applies incrementally to the current Cuckoo
  // generation; attributable failures mark candidate bucket pairs dirty.
  Status ApplyFlush(const RouteState* old_state,
                    std::vector<RouteKeyEntry> inserts,
                    std::vector<RouteTombstone> tombstones, uint64_t route,
                    std::shared_ptr<const RouteState>* out,
                    RouteApplyInfo* info = nullptr);

  // Sink cleanup: removes the given keys from the Cuckoo/Journal and
  // advances the sink shift. Routes without a resident Cuckoo keep their
  // canonical log untouched (stale entries resolve to the bottom level,
  // which the sink has just refreshed) but still advance the shift.
  Status ApplySink(const RouteState* old_state,
                   const std::vector<std::string>& delete_keys,
                   uint64_t shift_delta, uint64_t route,
                   std::shared_ptr<const RouteState>* out,
                   RouteApplyInfo* info = nullptr);

  // Publishes whole-route trust loss without any key-state delta
  // (eviction, formal rebuild admission, unattributable corruption). The
  // new state keeps the canonical key log, tombstones and sink shift but
  // drops the Cuckoo generation (docs section 6.5); the caller retires the
  // old generation's capacity token in the same publication transaction.
  static Status ApplyTrustLoss(const RouteState* old_state, uint64_t route,
                               std::shared_ptr<const RouteState>* out);

  // Recovery replay: appends one committed Manifest delta to the canonical
  // state without touching any Cuckoo. Used by DB open; memory Cuckoos are
  // built once per route afterwards under the shared budget
  // (docs section 10.5).
  static Status ApplyRecoveryDelta(
      const RouteState* old_state,
      const std::vector<RouteKeyEntry>* inserts,
      const std::vector<std::string>* deletes,
      const std::vector<RouteTombstone>* tombstones, uint64_t shift_delta,
      uint64_t route, std::shared_ptr<const RouteState>* out);

  // Builds the initial Cuckoo generation for a canonical (Cuckoo-less)
  // route state and funds it through the capacity environment
  // (docs section 10.5). The result is Available, or Untrusted when the
  // budget cannot fund the table or the fresh build failed unattributably.
  // `min_capacity` floors the build capacity at a previously committed tier
  // (docs/route_cuckoo_collision_and_shrink_design.md section 11: reopening
  // must never pick a smaller capacity than the Manifest recorded).
  Status BuildInitialCuckoo(uint64_t route, const RouteState* canonical,
                            const std::vector<RouteKeyEntry>& live_keys,
                            std::shared_ptr<const RouteState>* out,
                            uint64_t min_capacity = 0);

  // Rebuilds a Cuckoo index from a deduplicated live-key set with an exact
  // declared capacity. Attributable failures are reported to the caller.
  static std::shared_ptr<RouteLatestIndex> BuildCuckoo(
      const std::vector<RouteKeyEntry>& raw_entries, uint64_t hash_seed,
      uint64_t capacity,
      std::vector<RouteLatestIndex::InsertFailure>* failures = nullptr);

  // Dedup replay of the canonical key log (latest wins per key, delete
  // markers honored, generation-ordered). Used by preflight, rebuild,
  // recovery and tests (docs section 10.2).
  static void CollectLiveKeys(const RouteState& state,
                              std::unordered_map<std::string, KSE>* out);
  static std::vector<RouteKeyEntry> DedupLiveKeys(const RouteState& state);

  // Replaces the canonical key log with a single node holding exactly the
  // live entries. The Cuckoo generation, trust state, tombstones, sink
  // shift, generation counter and catch-up ring are preserved.
  static std::shared_ptr<const RouteState> CompactKeyLog(
      const RouteState& state);

  // ---- capacity tier helpers (docs section 7.1) ----

  // ceil(unique_keys / load factor).
  static uint64_t RequiredCapacityFor(uint64_t unique_keys,
                                      uint32_t load_factor_pct);
  // Smallest legal tier C0 * growth^k >= required.
  uint64_t RoundUpCapacity(uint64_t required) const;
  // Next growth tier above `current_capacity` (docs section 8.2).
  uint64_t NextGrowCapacity(uint64_t current_capacity) const;
  // Exact build capacity for `unique_keys`, rounded to a legal tier.
  uint64_t BuildCapacityFor(uint64_t unique_keys) const;

  // ---- sink shrink (docs/route_cuckoo_collision_and_shrink_design.md
  // sections 6 and 8) ----

  // Target capacity of a sink-triggered shrink, or 0 when shrinking is not
  // allowed. The trigger requires current > C0 and a strict sub-35% load;
  // the target is the smallest legal power-of-two sub-tier Ccurrent/2^k
  // (>= C0) whose load stays at most 70%. When the C0 floor is the binding
  // constraint the resulting load may sit below 35% (documented exception).
  uint64_t ShrinkTargetCapacity(uint64_t current_capacity,
                                uint64_t live_entries) const;

  RouteStateStats EstimateStats(
      const std::vector<std::shared_ptr<const RouteState>>& states) const;

  uint64_t hash_seed() const { return hash_seed_; }
  const RouteCapacityEnv& env() const { return env_; }
  // Number of canonical live-key image scans performed for collision
  // ownership classification. Batches that discover ambiguous changes must
  // scan the canonical image exactly once (docs section 4).
  uint64_t canonical_image_scans() const { return canonical_image_scans_; }

 private:
  // Appends one node to the catch-up ring (bounded by kRouteDeltaRingMax).
  static void AppendRingDelta(
      const RouteState* old_state, uint64_t to_generation,
      std::vector<RouteCuckooChange> changes, RouteState* out);

  uint64_t hash_seed_ = 0;
  RouteCapacityEnv env_;
  uint64_t canonical_image_scans_ = 0;
};

}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE

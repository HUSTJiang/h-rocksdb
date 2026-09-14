// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
// This source code is licensed under both the GPLv2 (found in the
// COPYING file in the root directory) and Apache 2.0 License
// (found in the LICENSE.Apache file in the root directory).
//
// Pure per-route projection builder (Cuckoo + range evidence) with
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
// Untrusted and the monitor rebuilds it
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
  uint64_t initial_capacity = 131072;
  uint32_t growth_factor = 2;
  // Target load factor in percent (docs section 7.1: 90).
  uint32_t target_load_factor_pct = 90;
};

// One sink-created shrink opportunity
// (docs/route_cuckoo_shrink_design.md section 7). Created only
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
  // Sink outputs: live entries actually deleted from the resident Cuckoo
  // and the shrink opportunity they created (docs section 7).
  uint64_t sink_deleted_live_entries = 0;
  bool shrink_hint_created = false;
  ShrinkHint shrink_hint;
};

class RouteStateManager {
 public:
  RouteStateManager() = default;
  RouteStateManager(uint64_t hash_seed, RouteCapacityEnv env = {})
      : hash_seed_(hash_seed), env_(std::move(env)) {}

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

  // ---- sink shrink (docs/route_cuckoo_shrink_design.md
  // sections 6 and 8) ----

  // Target capacity of a sink-triggered shrink, or 0 when shrinking is not
  // allowed. Resize semantics are strict: shrink is exactly one halving of the
  // committed tier, bounded below by C0 ("shrink 使用当前容量除 2"), never a
  // multi-step descent re-derived from the live entry count. The trigger
  // requires current > C0 and a sub-35% load, which guarantees the halved
  // table stays under the 70% load ceiling.
  uint64_t ShrinkTargetCapacity(uint64_t current_capacity,
                                uint64_t live_entries) const;

  RouteStateStats EstimateStats(
      const std::vector<std::shared_ptr<const RouteState>>& states) const;

  uint64_t hash_seed() const { return hash_seed_; }
  const RouteCapacityEnv& env() const { return env_; }
 private:
  uint64_t hash_seed_ = 0;
  RouteCapacityEnv env_;
};

}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE

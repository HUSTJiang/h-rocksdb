// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
// This source code is licensed under both the GPLv2 (found in the
// COPYING file in the root directory) and Apache 2.0 License
// (found in the LICENSE.Apache file in the root directory).
//
// Pure per-route state builder (Cuckoo + Journal + Range Tombstones).
//
// Persistence is exclusively owned by the RocksDB Manifest. Publication is
// owned by the engine: a builder output is folded into the next engine
// snapshot, which is published atomically together with the partition index.
//
// The Cuckoo index has a fixed capacity; a batch that would overflow it
// first rebuilds a larger table from the raw entry stream (latest-wins per
// key). Rebuilding from the raw stream reproduces identical lookup
// semantics; hash collisions fall back to the index's exact side directory,
// which is the design's Journal.

#pragma once

#include "rocksdb/rocksdb_namespace.h"

#include <cstdint>
#include <memory>
#include <string>
#include <vector>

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
};

class RouteStateManager {
 public:
  explicit RouteStateManager(uint64_t hash_seed) : hash_seed_(hash_seed) {}

  // ---- pure state builders (return a new immutable RouteState) ----

  // Registers a flush batch: inserts/updates (key, kse) entries and appends
  // range tombstones.
  static Status ApplyFlush(const RouteState* old_state,
                           std::vector<RouteKeyEntry> inserts,
                           std::vector<RouteTombstone> tombstones,
                           uint64_t hash_seed,
                           std::shared_ptr<const RouteState>* out);

  // Sink cleanup: removes the given keys from the Cuckoo/Journal and
  // advances the sink shift.
  static Status ApplySink(const RouteState* old_state,
                          const std::vector<std::string>& delete_keys,
                          uint64_t shift_delta, uint64_t hash_seed,
                          std::shared_ptr<const RouteState>* out);

  // Scatter KSE re-base: appends re-based (key, kse) entries; the Cuckoo
  // picks up the new KSEs (latest wins) while the sink shift is unchanged.
  static Status ApplyKseRewrites(const RouteState* old_state,
                                 std::vector<RouteKeyEntry> rewritten,
                                 uint64_t hash_seed,
                                 std::shared_ptr<const RouteState>* out);

  // Rebuilds the Cuckoo index from a raw entry stream (latest wins per key).
  static std::shared_ptr<RouteLatestIndex> BuildCuckoo(
      const std::vector<RouteKeyEntry>& raw_entries, uint64_t hash_seed,
      uint64_t reserve_hint);

  RouteStateStats EstimateStats(
      const std::vector<std::shared_ptr<const RouteState>>& states) const;

  uint64_t hash_seed() const { return hash_seed_; }

 private:
  static constexpr uint64_t kLoadFactorPct = 75;

  uint64_t hash_seed_;
};

}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE

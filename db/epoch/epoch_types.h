// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
// This source code is licensed under both the GPLv2 (found in the
// COPYING file in the root directory) and Apache 2.0 License
// (found in the LICENSE.Apache file in the root directory).
//
// Core types of the physical-SST KSE LSM
// (docs/physical_sst_compaction_design.md,
//  docs/epoch_get_and_cuckoo_capacity_design.md).
//
// The design has exactly four structures:
//   * per-route Cuckoo hash (key -> KSE),
//   * per-route Journal (Cuckoo collision overflow, kept inside the Cuckoo
//     index as an exact side directory),
//   * per-route Range Tombstones,
//   * a global partition-organized SST index (EpochSnapshot below).
// Logical empty slots are represented by zero-file SstRef entries in the
// partition FIFO. They are not probeable files, but remain part of the epoch
// arithmetic so partial scatter cannot renumber later physical SSTs.
//
// Route trust is the three-state machine of the capacity/trust design
// (docs/epoch_get_and_cuckoo_capacity_design.md section 6):
//   Available           - clean bitset; hit and miss are both authoritative
//   PartiallyUntrusted  - damage bounded to the dirty bucket bitset; a query
//                         whose two candidate buckets are both clean still
//                         uses the fast path
//   Untrusted           - cuckoo == nullptr; every query takes the
//                         route-local fallback
// `Evicted`, `Rebuilding`, `Corrupt` and `EmptyTrusted` do not exist; they
// are actions or metadata, never reader-visible states.

#pragma once

#include "rocksdb/rocksdb_namespace.h"

#include <cassert>
#include <cstdint>
#include <cstring>
#include <memory>
#include <string>
#include <vector>

#include "db/epoch/capacity_coordinator.h"
#include "table/epoch_slab/route_latest_index.h"
#include "table/epoch_slab/slab_types.h"

namespace ROCKSDB_NAMESPACE {
namespace epoch {

// Index entry for one physical SST. Order inside a partition list is
// oldest-first; position == index in that list.
struct SstRef {
  uint64_t file_number = 0;
  uint64_t file_size = 0;
  uint32_t path_id = 0;
  uint64_t smallest_seqno = 0;
  uint64_t largest_seqno = 0;
  uint64_t epoch_number = 0;  // fork L0 ordering identity
  std::string smallest_internal_key;
  std::string largest_internal_key;
};

// Per-route range tombstone. `start` inclusive, `end` exclusive.
struct RouteTombstone {
  std::string start;
  std::string end;
  uint64_t seqno = 0;
};

// One raw (key, kse) routing entry in insertion order.
struct RouteKeyEntry {
  std::string key;  // MakeSlabLookupKey(cfid, user_key)
  KSE kse = 0;
};

// ---- append-only canonical key log -------------------------------------
//
// The canonical route state is the raw (key, kse) stream produced by
// Manifest replay (docs section 2.3). Flushes append the keys they touched
// and sinks append delete markers; rebuilding the Cuckoo replays the log
// newest-first (latest wins per key). The log is a persistent chunk list so
// a flush delta costs O(keys in the batch), never O(route size)
// (docs section 15.6).
struct RouteKeyLogNode {
  // Entries appended by one committed delta (may contain duplicates of the
  // same key; the later entry wins).
  std::shared_ptr<const std::vector<RouteKeyEntry>> appended;
  // Keys this delta removed (sink). A delete marker never resurrects an
  // older append of the same key.
  std::shared_ptr<const std::vector<std::string>> deleted;
  std::shared_ptr<const RouteKeyLogNode> prev;
  // Route state generation this delta produced. Delete markers and appends
  // are ordered by this id during replay.
  uint64_t generation = 0;
  // Cumulative number of appended entries up to and including this node.
  uint64_t cumulative = 0;
};

struct RouteTombstoneLogNode {
  std::shared_ptr<const std::vector<RouteTombstone>> tombstones;
  std::shared_ptr<const RouteTombstoneLogNode> prev;
  // Route state generation this delta produced.
  uint64_t generation = 0;
  uint64_t cumulative = 0;
};

// ---- trust states -------------------------------------------------------

enum class RouteTrustState : uint8_t {
  kAvailable = 0,
  kPartiallyUntrusted = 1,
  kUntrusted = 2,
};

// Immutable-after-publication dirty bucket bitset over one Cuckoo table's
// bucket space (docs section 6.2/6.3). The state manager mutates a private
// copy while constructing the next route state; readers only ever see the
// published shared_ptr.
class DirtyBucketBitset {
 public:
  explicit DirtyBucketBitset(uint64_t bucket_count)
      : words_((bucket_count + 63) / 64, 0), bucket_count_(bucket_count) {}

  uint64_t bucket_count() const { return bucket_count_; }

  void Mark(uint64_t bucket) {
    assert(bucket < bucket_count_);
    words_[bucket >> 6] |= (1ull << (bucket & 63));
  }

  bool Test(uint64_t bucket) const {
    assert(bucket < bucket_count_);
    return (words_[bucket >> 6] >> (bucket & 63)) & 1ull;
  }

  uint64_t PopCount() const {
    uint64_t count = 0;
    for (const uint64_t word : words_) {
      count += static_cast<uint64_t>(__builtin_popcountll(word));
    }
    return count;
  }

  // DirtyRatio = popcount / bucket_count, in percent (docs section 6.3).
  uint64_t DirtyRatioPct() const {
    if (bucket_count_ == 0) return 0;
    return PopCount() * 100 / bucket_count_;
  }

  const std::vector<uint64_t>& words() const { return words_; }

 private:
  std::vector<uint64_t> words_;
  uint64_t bucket_count_;
};

// The only reader-visible decision of the trust state machine
// (docs section 5.2): can this query use the Cuckoo fast path at all?
inline bool RouteFastPathUsable(RouteTrustState state, bool b1_dirty,
                                bool b2_dirty) {
  switch (state) {
    case RouteTrustState::kAvailable:
      return true;
    case RouteTrustState::kPartiallyUntrusted:
      // Both candidate buckets must be clean; any dirty bucket forces the
      // route-local fallback.
      return !b1_dirty && !b2_dirty;
    case RouteTrustState::kUntrusted:
      return false;
  }
  return false;
}

// Dirty threshold (docs section 6.3): DirtyRatio >= threshold% publishes
// Untrusted; anything smaller stays PartiallyUntrusted. Dirty bits are only
// ever cleared by a full Manifest rebuild.
inline RouteTrustState RouteTrustAfterDirty(uint64_t dirty_count,
                                            uint64_t bucket_count,
                                            uint64_t threshold_pct = 40) {
  if (bucket_count == 0) return RouteTrustState::kUntrusted;
  return dirty_count * 100 >= bucket_count * threshold_pct
             ? RouteTrustState::kUntrusted
             : RouteTrustState::kPartiallyUntrusted;
}

// ---- catch-up delta ring -------------------------------------------------

// One committed delta's Cuckoo-level changes, kept as a bounded ring for
// rebuild/grow catch-up (docs sections 8.2 and 10.4).
struct RouteCuckooChange {
  std::string key;
  KSE kse = 0;
  bool remove = false;
};

struct RouteDeltaNode {
  std::vector<RouteCuckooChange> changes;
  std::shared_ptr<const RouteDeltaNode> prev;
  // Generation this delta produced (== the new route state's generation).
  uint64_t to_generation = 0;
};

// Maximum catch-up depth a rebuild/grow will replay before discarding its
// candidate and re-running preflight (docs section 10.4).
constexpr uint64_t kRouteDeltaRingMax = 512;

// ---- immutable per-route lookup state -----------------------------------

// Immutable per-route lookup state published through the engine snapshot.
// `keys` is the canonical insertion-ordered entry stream (chunked, see
// RouteKeyLogNode) used for preflight/rebuild; `cuckoo` is the derived
// Cuckoo index (with exact side directory for hash collisions, which plays
// the role of the design's Journal). `cuckoo == nullptr` iff the route is
// Untrusted (docs section 6.1).
struct RouteState {
  std::shared_ptr<const RouteKeyLogNode> keys;
  std::shared_ptr<RouteLatestIndex> cuckoo;
  std::shared_ptr<const RouteTombstoneLogNode> tombstones;
  uint64_t sink_shift = 0;
  RouteTrustState trust_state = RouteTrustState::kAvailable;
  // Non-null iff trust_state == kPartiallyUntrusted.
  std::shared_ptr<const DirtyBucketBitset> dirty_buckets;
  // Declared logical entry capacity of the current Cuckoo generation
  // (0 when cuckoo == nullptr). Equal to the CapacityToken's capacity.
  uint64_t cuckoo_capacity = 0;
  // Monotonic per-route publication counter; the rebuild request dedup and
  // the catch-up chain are both expressed in generations.
  uint64_t generation = 0;
  // Catch-up ring tail (bounded by kRouteDeltaRingMax nodes).
  std::shared_ptr<const RouteDeltaNode> delta_tail;
  // Capacity token of the current Cuckoo generation (null iff cuckoo ==
  // nullptr or the table is unmanaged). Shared by every clone of this
  // generation; its destructor returns the capacity to the coordinator.
  std::shared_ptr<CapacityToken> cuckoo_token;

  bool cuckoo_trusted() const {
    return trust_state != RouteTrustState::kUntrusted;
  }
};

// Result of locating a KSE against the current partition counts.
struct KeyLocation {
  // 0 <= level < num_levels for hash levels; level == num_levels means the
  // bottom partition (scan). partition/position are only valid for hash
  // levels.
  uint32_t level = 0;
  uint64_t partition = 0;
  uint64_t position = 0;
};

// Manifest pseudo-level for tombstone-only SSTs. They never belong to a
// partition; the index tracks them so restart reclamation keeps them live.
constexpr int kTombstoneSstLevel = 254;

}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE

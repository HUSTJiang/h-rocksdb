// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
// This source code is licensed under both the GPLv2 (found in the
// COPYING file in the root directory) and Apache 2.0 License
// (found in the LICENSE.Apache file in the root directory).
//
// Static partition map and path allocator (docs/hash_slab.md section 5).
//
// The map is immutable for the lifetime of the database. It defines:
//   * non-bottom stage partitions: hash digits (hash mode) or contiguous
//     user-key ranges nested inside the bottom ranges (ordered-prefix mode);
//   * bottom ordered ranges: exactly f^H contiguous, non-overlapping,
//     key-space-covering ranges for both modes.

#pragma once

#include "rocksdb/rocksdb_namespace.h"

#include <cstdint>
#include <memory>
#include <string>
#include <vector>

#include "rocksdb/epoch_slab_options.h"
#include "rocksdb/slice.h"
#include "rocksdb/status.h"

namespace ROCKSDB_NAMESPACE {

class Comparator;

namespace epoch {

struct KeyRange {
  bool has_smallest = false;  // false => -inf
  bool has_largest = false;   // false => +inf (largest is exclusive)
  std::string smallest;
  std::string largest_exclusive;

  bool IsInfinite() const { return !has_smallest && !has_largest; }
};

class PartitionMap {
 public:
  // Build a fresh map. `bottom_splits` may be empty to derive uniform
  // base-256 boundaries for f^H ranges.
  static Status Create(const EpochSlabOptions& options, PartitionMap* out);

  PathAssignmentMode mode() const { return mode_; }

  // Custom route sharder (docs 7.5.9). nullptr => the default leading-prefix
  // rule. When set, the route key it produces drives AssignBottom(), the
  // stage ranges and the hash-mode stage partitions.
  const EpochRouteRouter* route_router() const { return route_router_.get(); }

  // True when the router takes over route assignment (table hash): route ids
  // are no longer key-ordered, so interval/span inference is unsound and
  // callers must use single-route probes or conservative all-route handling
  // (docs/epoch_gaussdb_single_table_read_design.md sections 4.3/5).
  bool route_assignment_overridden() const {
    return route_router_ != nullptr &&
           route_router_->overrides_route_assignment();
  }
  const std::string& route_router_name() const { return route_router_name_; }

  // Number of bottom ranges = f^H.
  uint64_t BottomRangeCount() const { return fanout_pow_h_; }

  // Bottom range id in [0, f^H). Deterministic over the raw user key.
  uint64_t AssignBottom(const Slice& user_key) const;

  // Stable route of a key: the common routing prefix of every stage path, i.e.
  // the final bottom partition the key belongs to (slab_enhance.md section 2.1).
  uint64_t AssignStableRoute(const Slice& user_key) const {
    return AssignBottom(user_key);
  }

  // Route key of `user_key` (docs 7.5.9): the routed prefix that the synthetic
  // bottom/stage boundaries are expressed in. Boundary comparisons must stay
  // in this bytewise domain and never reach the CF comparators. The returned
  // slice borrows user_key or thread-local scratch storage. Consume it before
  // user_key is modified/destroyed or the next RouteKeyFor call on this thread.
  Slice RouteKeyFor(const Slice& user_key) const {
    return ExtractPrefix(user_key);
  }

  // Stage-local path of a stable route (slab_enhance.md section 2.1):the
  // stage-s partition containing route_id (both modes: route_id / f^(H-s)).
  uint64_t PathForRoute(uint64_t route_id, uint32_t stage) const;

  // Single-route range probe for the GaussDB no-cross-table contract
  // (docs/epoch_gaussdb_single_table_read_design.md section 5). Returns true
  // and writes the unique route when the router declares
  // range_ops_are_single_route() and the range is covered by one route key:
  // either both endpoints carry byte-identical route keys (same
  // (db_id, table_id)), or the range is the packed whole-relation shape
  // [P, P+1) where P is exactly the lower endpoint's route key. Callers treat
  // false as "use the generic cross-route fallback".
  bool SingleRouteRange(const Slice& begin, const Slice& end,
                        uint64_t* route) const;

  const KeyRange& BottomRange(uint64_t id) const {
    assert(id < BottomRangeCount());
    return bottom_ranges_[id];
  }

  // Non-bottom stage partitions.
  uint64_t StagePartitionCount(uint32_t stage) const;

  // Contiguous range of an ordered-prefix stage partition. Undefined (empty)
  // in hash mode.
  const KeyRange& StageRange(uint32_t stage, uint64_t partition) const {
    assert(mode_ == PathAssignmentMode::kOrderedPrefix);
    assert(stage < non_bottom_stages_);
    return stage_ranges_[stage][partition];
  }

  // Serialize / deserialize for the Manifest config record.
  void Encode(std::string* out) const;
  static Status Decode(const Slice& in, PartitionMap* out);

 private:
  uint32_t fanout_ = 0;
  uint32_t non_bottom_stages_ = 0;
  PathAssignmentMode mode_ = PathAssignmentMode::kOrderedPrefix;
  uint32_t ordered_prefix_bytes_ = 0;
  uint64_t path_hash_seed_ = 0;
  // Optional custom route sharder and its persisted identity. `Decode()`
  // recovers the identity strings but not the router object; routing with a
  // decoded map requires re-binding the same router via Create().
  std::shared_ptr<const EpochRouteRouter> route_router_;
  std::string route_router_name_;
  std::string route_router_config_;
  uint64_t version_ = 1;
  uint64_t fanout_pow_h_ = 0;
  // Uniform generated split points permit O(1) route assignment in ordered
  // mode. Zero means the persisted map uses non-uniform/custom splits.
  uint32_t uniform_split_bytes_ = 0;

  // f^H - 1 split points, strictly increasing under the user comparator.
  std::vector<std::string> bottom_splits_;
  std::vector<KeyRange> bottom_ranges_;

  // ordered-prefix mode only: per-stage contiguous ranges.
  std::vector<std::vector<KeyRange>> stage_ranges_;

  Slice ExtractPrefix(const Slice& user_key) const;
  static uint64_t Hash64(const Slice& cfid_user_key, uint64_t seed);
};

// Doc section 15 interface. Thin wrapper around PartitionMap.
class PathAllocator {
 public:
  explicit PathAllocator(const PartitionMap* map) : map_(map) {
    assert(map_ != nullptr);
  }
  Status ValidateComparator(const ROCKSDB_NAMESPACE::Comparator& comparator) const;

 private:
  const PartitionMap* map_;
};

}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE

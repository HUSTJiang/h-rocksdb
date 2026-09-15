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

  uint32_t fanout() const { return fanout_; }
  uint32_t non_bottom_stages() const { return non_bottom_stages_; }
  PathAssignmentMode mode() const { return mode_; }
  uint64_t version() const { return version_; }
  uint32_t ordered_prefix_bytes() const { return ordered_prefix_bytes_; }
  uint64_t path_hash_seed() const { return path_hash_seed_; }

  // Custom route sharder (docs 7.5.9). nullptr => the default leading-prefix
  // rule. When set, the route key it produces drives AssignBottom(), the
  // stage ranges and the hash-mode stage partitions.
  const EpochRouteRouter* route_router() const { return route_router_.get(); }
  const std::string& route_router_name() const { return route_router_name_; }
  const std::string& route_router_config() const {
    return route_router_config_;
  }

  // Number of bottom ranges = f^H.
  uint64_t BottomRangeCount() const { return fanout_pow_h_; }

  // Bottom range id in [0, f^H). Deterministic over the raw user key.
  uint64_t AssignBottom(const Slice& user_key) const;

  // Stable route of a key: the common routing prefix of every stage path, i.e.
  // the final bottom partition the key belongs to (slab_enhance.md section 2.1).
  uint64_t AssignStableRoute(const Slice& user_key) const {
    return AssignBottom(user_key);
  }

  // Stage-local path of a stable route (slab_enhance.md section 2.1):the
  // stage-s partition containing route_id (both modes: route_id / f^(H-s)).
  uint64_t PathForRoute(uint64_t route_id, uint32_t stage) const;

  const KeyRange& BottomRange(uint64_t id) const {
    assert(id < BottomRangeCount());
    return bottom_ranges_[id];
  }

  // Non-bottom stage partitions.
  uint64_t StagePartitionCount(uint32_t stage) const;

  // Path assignment for non-bottom stages. stage 0 is always partition 0.
  uint64_t AssignForStage(const Slice& user_key, uint32_t stage) const;

  // Contiguous range of an ordered-prefix stage partition. Undefined (empty)
  // in hash mode.
  const KeyRange& StageRange(uint32_t stage, uint64_t partition) const {
    assert(mode_ == PathAssignmentMode::kOrderedPrefix);
    assert(stage < non_bottom_stages_);
    return stage_ranges_[stage][partition];
  }

  // Bottom range covered by an ordered-prefix stage-H-1 partition's f-way
  // split: bottom child index in [0, f).
  uint64_t BottomChildIndex(uint32_t stage, uint64_t partition,
                            uint32_t child) const;

  // Serialize / deserialize for the Manifest config record.
  void Encode(std::string* out) const;
  static Status Decode(const Slice& in, PartitionMap* out);

  // Compatibility check against persisted config (docs section 5.4).
  Status ValidateAgainst(const PartitionMap& persisted) const;

  std::string DebugString() const;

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
  uint64_t AssignForStage(const Slice& user_key, uint32_t stage) const {
    return map_->AssignForStage(user_key, stage);
  }
  uint64_t AssignBottom(const Slice& user_key) const {
    return map_->AssignBottom(user_key);
  }
  Status ValidateComparator(const ROCKSDB_NAMESPACE::Comparator& comparator) const;

 private:
  const PartitionMap* map_;
};

}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE

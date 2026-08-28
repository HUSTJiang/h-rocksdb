// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
// This source code is licensed under both the GPLv2 (found in the
// COPYING file in the root directory) and Apache 2.0 License
// (found in the LICENSE.Apache file in the root directory).
//
// Partition-organized SST index (docs/physical_sst_compaction_design.md,
// "VersionStorageInfo" + "Scatter/Sink Compaction").
//
// `EpochSnapshot` is the single immutable global state published atomically
// before/with the matching Version install:
//   * levels[i][p]  : ordered (oldest-first) SST list of partition p at
//                     hash level i (f^(i+1) partitions per level),
//   * bottom[r]     : ordered SST list of the bottom partition of route r,
//   * tombstone_ssts: append-only list of tombstone-carrying SSTs,
//   * routes[r]     : per-route Cuckoo/Journal/tombstone/shift state.
//
// A zero-file SstRef is an explicit logical empty slot produced by scatter;
// it participates in KSE counts while SstAt() treats it as non-probeable.
// Readers pin one snapshot per Get, so every probe sees a mutually
// consistent (index, route state) pair. Consumed input SSTs stay in the
// RocksDB Version until restart; the index alone decides logical position.

#pragma once

#include "rocksdb/rocksdb_namespace.h"

#include <cstdint>
#include <memory>
#include <vector>

#include "db/epoch/epoch_algebra.h"
#include "db/epoch/epoch_types.h"
#include "rocksdb/comparator.h"
#include "rocksdb/status.h"

namespace ROCKSDB_NAMESPACE {
namespace epoch {

class EpochSnapshot {
 public:
  EpochSnapshot(uint32_t fanout, uint32_t num_levels, uint64_t route_count);

  uint32_t fanout() const { return fanout_; }
  uint32_t num_levels() const { return num_levels_; }
  uint64_t route_count() const { return route_count_; }
  uint64_t record_seq() const { return record_seq_; }
  void set_record_seq(uint64_t seq) { record_seq_ = seq; }

  // Partition id of `route` at `level`: route / f^(H-1-level).
  uint64_t PathPartition(uint64_t route, uint32_t level) const;
  uint64_t PartitionCount(uint32_t level) const;

  uint64_t CountAt(uint64_t route, uint32_t level) const;
  const SstRef* SstAt(uint32_t level, uint64_t partition,
                      uint64_t position) const;
  const std::vector<SstRef>& PartitionFiles(uint32_t level,
                                            uint64_t partition) const;

  uint64_t BottomCount(uint64_t route) const;
  const std::vector<SstRef>& BottomFiles(uint64_t route) const;
  const std::vector<SstRef>& TombstoneSsts() const {
    return *tombstone_ssts_;
  }

  // Test/diagnostic identity hooks. Equal identities across snapshots prove
  // an untouched directory chunk was shared rather than copied.
  const void* BottomChunkIdentity(uint64_t route) const;
  const void* RouteChunkIdentity(uint64_t route) const;
  const void* LevelDirectoryIdentity(uint32_t level) const;
  const void* TombstoneDirectoryIdentity() const {
    return tombstone_ssts_.get();
  }

  // Single-value bottom lookup (docs/epoch_publication_consistency.md
  // section 8.5). Bottom ranges are ordered and non-overlapping by
  // construction, so exactly 0 or 1 file can cover `user_key`. Never
  // allocates and never scans: 0 candidates returns nullptr immediately,
  // 1-2 candidates compare directly, larger lists binary search on the
  // smallest user key.
  const SstRef* FindBottomFile(uint64_t route, const Comparator& ucmp,
                               const Slice& user_key) const;

  const RouteState* route_state(uint64_t route) const {
    return route < route_count_
               ? (*(*routes_)[ChunkIndex(route)])[ChunkOffset(route)].get()
               : nullptr;
  }

  // counts[i] = CountAt(route, i) for i in [0, H).
  void CountsAlongPath(uint64_t route, uint64_t* counts) const;
  uint64_t ComputeEAdjForRoute(uint64_t route) const;

  // Locate a KSE along the route's partition path. Bottom (level == H) is
  // returned for stale/deleted entries that walk past every hash level.
  KeyLocation LocateKse(uint64_t route, KSE kse) const;

  // Deep-ish copy: shares unchanged per-partition lists (COW semantics).
  std::shared_ptr<EpochSnapshot> Clone() const;

  // ---- builder mutations (clone-on-write per partition) ----

  void AppendSst(uint32_t level, uint64_t partition, const SstRef& ref);
  // Reserve the logical position of a scatter output that produced no SST.
  // The zero-file slot participates in KSE arithmetic but is never probed.
  void AppendEmptySlot(uint32_t level, uint64_t partition);
  // Removes the `count` oldest SSTs of the partition. Returns false when the
  // current oldest entries do not match `expected_file_numbers` (stale plan).
  bool RemoveOldestSsts(uint32_t level, uint64_t partition,
                        const std::vector<uint64_t>& expected_file_numbers);
  void SetBottom(uint64_t route, std::vector<SstRef> files);
  void AppendTombstoneSst(const SstRef& ref);
  void SetRouteState(uint64_t route, std::shared_ptr<const RouteState> state);

 private:
  using FileList = std::vector<SstRef>;
  using PartitionDirectory =
      std::vector<std::shared_ptr<const FileList>>;
  using LevelsDirectory =
      std::vector<std::shared_ptr<PartitionDirectory>>;
  using BottomDirectory = std::vector<std::shared_ptr<const FileList>>;
  using RouteDirectory = std::vector<std::shared_ptr<const RouteState>>;
  static constexpr size_t kDirectoryChunk = 64;
  using BottomChunk = std::vector<std::shared_ptr<const FileList>>;
  using RouteChunk = std::vector<std::shared_ptr<const RouteState>>;

  void EnsureLevelsUnique();
  void EnsureLevelUnique(uint32_t level);
  void EnsureBottomUnique();
  void EnsureRoutesUnique();
  size_t ChunkIndex(uint64_t id) const { return id / kDirectoryChunk; }
  size_t ChunkOffset(uint64_t id) const { return id % kDirectoryChunk; }

  uint32_t fanout_;
  uint32_t num_levels_;
  uint64_t route_count_;
  uint64_t record_seq_ = 0;

  std::shared_ptr<LevelsDirectory> levels_;
  std::shared_ptr<std::vector<std::shared_ptr<BottomChunk>>> bottom_;
  std::shared_ptr<const std::vector<SstRef>> tombstone_ssts_;
  std::shared_ptr<std::vector<std::shared_ptr<RouteChunk>>> routes_;
};

// Compaction plans over a snapshot.
struct ScatterPlan {
  uint32_t level = 0;
  uint64_t partition = 0;
  std::vector<SstRef> inputs;  // the f oldest SSTs
};

// Logical-slot compaction tree planned from one root closure.  `inputs` are
// the slots consumed at this node (zero-file entries are intentional).  A
// node at H-1 is a sink leaf; lower-level nodes have one child entry per
// partition which becomes full after this node contributes its slot.
struct CompactionTreeNode {
  uint32_t level = 0;
  uint64_t partition = 0;
  std::vector<SstRef> inputs;
  std::vector<CompactionTreeNode> children;
  bool sink_leaf = false;
};

struct CompactionTreePlan {
  CompactionTreeNode root;
  bool valid = false;
};

struct SinkPlan {
  uint64_t route = 0;
  bool background = false;  // count < fanout when picked
  std::vector<SstRef> inputs;          // all SSTs of (H-1, route)
  std::vector<SstRef> bottom_overlaps; // bottom SSTs merged away
  std::vector<SstRef> bottom_keeps;    // bottom SSTs kept untouched
};

// First (level, partition) in scan order with count >= fanout, scanning
// shallow levels first. Empty inputs vector when nothing is ready.
ScatterPlan PickScatter(const EpochSnapshot& snapshot);

// Build the recursive logical-slot plan rooted at the first eligible
// scatter. This planner is metadata-only and never opens an SST.
CompactionTreePlan BuildCompactionTree(const EpochSnapshot& snapshot);

// A route at level H-1 with count >= fanout is a mandatory closure sink. When
// `allow_background` is set and no mandatory work exists, pick the route
// with the fewest (>= 1) logical slots and consume one oldest slot for an
// incremental background sink.
SinkPlan PickSink(const EpochSnapshot& snapshot, bool allow_background);

}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE

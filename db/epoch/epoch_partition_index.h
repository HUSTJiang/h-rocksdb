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
//   * routes[r]     : per-route Cuckoo/tombstone state.
//
// Every entry is a real, live SST: an empty scatter leaf contributes no
// record at all, so the FIFO only ever counts physical files. Readers pin one
// snapshot per Get, so every probe sees a mutually consistent (index, route
// state) pair. Consumed input SSTs stay in the RocksDB Version until restart;
// the index alone decides logical position.

#pragma once

#include "db/epoch/partition_map.h"
#include "rocksdb/rocksdb_namespace.h"

#include <atomic>
#include <cstdint>
#include <memory>
#include <mutex>
#include <set>
#include <unordered_map>
#include <utility>
#include <vector>

#include "db/epoch/epoch_algebra.h"
#include "db/epoch/epoch_types.h"
#include "rocksdb/comparator.h"
#include "rocksdb/status.h"

namespace ROCKSDB_NAMESPACE {

class InternalKeyComparator;

namespace epoch {

// Copy-on-write work of one install transaction
// (docs/compaction_optimization_design.md section 12). A snapshot candidate
// is always built by exactly one thread, so collection is thread-local and
// lock-free.
struct CowSnapshotStats {
  uint64_t levels_copied = 0;
  uint64_t partition_directories_copied = 0;
  uint64_t partition_lists_copied = 0;
  uint64_t bottom_chunks_copied = 0;
  uint64_t route_chunks_copied = 0;
  uint64_t tombstone_lists_copied = 0;
};

// Install a thread-local COW collector around candidate construction. Only
// one collector may be active per thread; Begin replaces any previous one.
void BeginCowCollection(CowSnapshotStats* stats);
// Removes and returns the active collector (nullptr when none).
CowSnapshotStats* EndCowCollection();

class EpochSnapshot {
 public:
  EpochSnapshot(uint32_t fanout, uint32_t num_levels, uint64_t route_count);
  ~EpochSnapshot();

  // Debug-only live-object counter (env-gated memory attribution).
  static uint64_t DebugLiveSnapshots();
  static void DebugSnapshotIds(std::vector<uint64_t>* out);

  uint32_t fanout() const { return fanout_; }
  uint32_t num_levels() const { return num_levels_; }
  uint64_t route_count() const { return route_count_; }
  uint64_t record_seq() const { return record_seq_; }
  void set_record_seq(uint64_t seq) { record_seq_ = seq; }
  // Highest user sequence represented by a committed flush. This scalar is
  // an ordering fence for blind identity upserts; it is not per-key state.
  uint64_t newest_flush_sequence() const { return newest_flush_sequence_; }
  void set_newest_flush_sequence(uint64_t seq) {
    newest_flush_sequence_ = seq;
  }

  // Partition id of `route` at `level`: route / f^(H-1-level). Both helpers
  // live in the header because the flush/compaction/read paths call them per
  // route and per level; a power-of-two fanout (the configured case) turns
  // the 64-bit division into a shift.
  uint64_t PathPartition(uint64_t route, uint32_t level) const {
    if (fanout_pow2_) {
      const uint32_t steps = level < num_levels_ ? num_levels_ - 1 - level : 0;
      return route >> (fanout_shift_ * steps);
    }
    uint64_t divisor = 1;
    for (uint32_t i = level + 1; i < num_levels_; i++) divisor *= fanout_;
    return route / divisor;
  }
  uint64_t PartitionCount(uint32_t level) const {
    // stage0 is the shared root: stage s has f^s partitions.
    if (fanout_pow2_) {
      return uint64_t{1} << (fanout_shift_ * level);
    }
    uint64_t count = 1;
    for (uint32_t i = 0; i < level; i++) count *= fanout_;
    return count;
  }

  const std::vector<SstRef>& PartitionFiles(uint32_t level,
                                            uint64_t partition) const;

  uint64_t BottomCount(uint64_t route) const;
  const std::vector<SstRef>& BottomFiles(uint64_t route) const;
  const std::vector<SstRef>& TombstoneSsts() const {
    return *tombstone_ssts_;
  }

  // Snapshot-consistent file lookup by number over partitions, bottom,
  // tombstones. Returns nullptr for unknown numbers (and for the defensive
  // zero-file case, which is never a valid live SST). The result points into
  // this snapshot's immutable lists and stays valid while the snapshot lives.
  // Built lazily once per snapshot; Get never blocks on the mutex after
  // the build.
  const SstRef* FindFile(uint64_t file_number) const;

  // Single-value bottom lookup (docs/epoch_publication_consistency.md
  // section 8.5). Bottom ranges are ordered and non-overlapping by
  // construction, so exactly 0 or 1 file can cover `user_key`. Never
  // allocates and never scans: 0 candidates returns nullptr immediately,
  // 1-2 candidates compare directly, larger lists binary search on the
  // smallest user key.
  const SstRef* FindBottomFile(uint64_t route, const Comparator& ucmp,
                               const Slice& user_key) const;

  // 16-byte big-endian prefix of a bottom boundary's user key. The numeric
  // array keeps the binary search inside one or two cache lines; the probe
  // result is always re-verified with the user comparator, so a divergent
  // prefix order can only cost the string search, never correctness.
  struct BottomPrefixEntry {
    uint64_t smallest;
    uint64_t largest;
  };
  struct BottomPrefixTable {
    bool usable = false;
    std::vector<uint64_t> offsets;  // route_count + 1 entries
    std::vector<BottomPrefixEntry> entries;
  };

  const RouteState* route_state(uint64_t route) const {
    return route < route_count_
               ? (*(*routes_)[ChunkIndex(route)])[ChunkOffset(route)].get()
               : nullptr;
  }

  // Pre-resolved per-route read view: raw pointers into this snapshot's
  // immutable projection objects plus POD flags, so the Get hot path does
  // not walk RouteState -> RouteProjection -> member shared_ptr chains per
  // probe. Built exactly once by RefreshReadViews() on the publication gate
  // and immutable afterwards (the pointed-to objects are owned by the route
  // states, so they live as long as this snapshot). A snapshot that was
  // never refreshed (unpublished candidate) reports route_present=false.
  struct RouteReadView {
    const RouteHandleIndex* cuckoo = nullptr;
    const LocatorDirectory* locator = nullptr;
    const DirtyBucketBitset* dirty = nullptr;
    const RouteRangeEvidence* range = nullptr;
    const RouteOverlay* overlay = nullptr;
    uint8_t trust = 0;  // RouteTrustState
    bool route_present = false;
    bool point_fast_path = false;
    bool location_complete = false;
    bool range_complete = false;
    bool has_range_fragments = false;
    // True when any non-bottom partition of this route holds a file (or the
    // route carries pending overlay evidence). Precomputed here so Get never
    // walks the level directories: a false value makes the bottom probe the
    // complete answer.
    bool has_resident_files = false;
  };
  void RefreshReadViews() const;
  const RouteReadView& read_view(uint64_t route) const {
    static const RouteReadView kEmpty;
    return route < read_views_.size() ? read_views_[route] : kEmpty;
  }

  // Deep-ish copy: shares unchanged per-partition lists (COW semantics).
  std::shared_ptr<EpochSnapshot> Clone() const;

  // ---- builder mutations (clone-on-write per partition) ----

  void AppendSst(uint32_t level, uint64_t partition, const SstRef& ref);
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
  static constexpr size_t kDirectoryChunk = 64;
  using BottomChunk = std::vector<std::shared_ptr<const FileList>>;
  using RouteChunk = std::vector<std::shared_ptr<const RouteState>>;

  void EnsureLevelsUnique();
  void EnsureLevelUnique(uint32_t level);
  void EnsureBottomUnique();
  void EnsureRoutesUnique();
  // Lazily-built numeric boundary prefixes for the bottom binary search
  // (built once on the first FindBottomFile, shared by every later Get).
  const BottomPrefixTable* EnsureBottomPrefixes() const;
  size_t ChunkIndex(uint64_t id) const { return id / kDirectoryChunk; }
  size_t ChunkOffset(uint64_t id) const { return id % kDirectoryChunk; }

  uint32_t fanout_;
  uint32_t num_levels_;
  uint64_t route_count_;
  bool fanout_pow2_ = false;
  uint32_t fanout_shift_ = 0;
  uint64_t record_seq_ = 0;
  uint64_t newest_flush_sequence_ = 0;
  uint64_t debug_id_ = 0;

  std::shared_ptr<LevelsDirectory> levels_;
  std::shared_ptr<std::vector<std::shared_ptr<BottomChunk>>> bottom_;
  std::shared_ptr<const std::vector<SstRef>> tombstone_ssts_;
  std::shared_ptr<std::vector<std::shared_ptr<RouteChunk>>> routes_;

  // Bottom-search prefix cache: lazily built on first FindBottomFile,
  // immutable afterwards. Get never blocks on the mutex after the build.
  mutable std::mutex bottom_prefixes_mutex_;
  mutable std::atomic<BottomPrefixTable*> bottom_prefixes_{nullptr};
  // File-number index cache for FindFile: same lazy discipline.
  mutable std::mutex file_index_mutex_;
  mutable std::atomic<std::unordered_map<uint64_t, const SstRef*>*>
      file_index_{nullptr};
  // Per-route read views; refreshed once on the publication gate. Mutable so
  // the const publication path can fill it before the snapshot is exposed.
  mutable std::vector<RouteReadView> read_views_;
};

// Compaction plans over a snapshot.
struct ScatterPlan {
  uint32_t level = 0;
  uint64_t partition = 0;
  std::vector<SstRef> inputs;  // the f oldest SSTs
};

// Logical compaction tree planned from one root closure.  `inputs` are the
// real SSTs consumed at this node (never placeholders).  A node at H-1 is a
// sink leaf; lower-level nodes have one child entry per partition which
// becomes full after this node contributes its output SST.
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
  std::vector<SstRef> inputs;  // the consumed oldest prefix of (H-1, route)
};

// First (level, partition) in scan order with count >= fanout, scanning
// shallow levels first. Empty inputs vector when nothing is ready.
// `skip` excludes (level, partition) roots already reserved by another
// in-flight task so one coordinator round can plan several independent
// trees (docs/compaction_optimization_design.md section 8.1).
ScatterPlan PickScatter(
    const EpochSnapshot& snapshot,
    const std::set<std::pair<uint32_t, uint64_t>>& skip);

// Build the recursive closure plan rooted at the first eligible scatter.
// Planning reads only directory metadata and never opens an SST.
CompactionTreePlan BuildCompactionTree(const EpochSnapshot& snapshot);
CompactionTreePlan BuildCompactionTree(
    const EpochSnapshot& snapshot,
    const std::set<std::pair<uint32_t, uint64_t>>& skip);

// A route at level H-1 with count >= fanout is a mandatory closure sink: pick
// the first such route (or the one with the shortest closure queue) and
// consume exactly one closure. Routes in `skip_routes` are reserved. There is
// no opportunistic/background variant: a partial queue is stable topology
// until enough siblings arrive to form the next closure.
SinkPlan PickSink(const EpochSnapshot& snapshot);
SinkPlan PickSink(const EpochSnapshot& snapshot,
                  const std::set<uint64_t>& skip_routes);

// Physical reservation surface of a tree: the partitions whose real SST
// prefixes the task consumes.
void CollectTreeConsumedPartitions(
    const CompactionTreeNode& node,
    std::vector<std::pair<uint32_t, uint64_t>>* partitions);
void CollectTreeLeaves(
    const EpochSnapshot& snapshot, const CompactionTreeNode& node,
    std::set<std::pair<uint32_t, uint64_t>>* leaves);

}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE

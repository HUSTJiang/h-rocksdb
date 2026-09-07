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
#include "db/epoch/prestage_buffer.h"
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
  uint64_t prestage_slot_lists_copied = 0;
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

  // Unpartitioned PreStage window slots (handle mode only), oldest-first.
  // Empty when the PreStage window is disabled or drained.
  const std::vector<SstRef>& PrestageSlots() const { return *prestage_slots_; }

  // Snapshot-consistent file lookup by number over partitions, bottom,
  // tombstones and prestage slots. Returns nullptr for unknown numbers
  // (including the zero-file logical slots). The result points into this
  // snapshot's immutable lists and stays valid while the snapshot lives.
  // Built lazily once per snapshot; Get never blocks on the mutex after
  // the build.
  const SstRef* FindFile(uint64_t file_number) const;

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

  // Immutable PreStage view published in the same transaction as this
  // snapshot (nullptr when the PreStage buffer is disabled or empty).
  const PrestageView* prestage() const { return prestage_.get(); }
  void SetPrestage(std::shared_ptr<const PrestageView> view) {
    prestage_ = std::move(view);
  }

  const RouteState* route_state(uint64_t route) const {
    return route < route_count_
               ? (*(*routes_)[ChunkIndex(route)])[ChunkOffset(route)].get()
               : nullptr;
  }

  // counts[i] = CountAt(route, i) for i in [0, H).
  void CountsAlongPath(uint64_t route, uint64_t* counts) const;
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
  void AppendPrestageSlot(const SstRef& ref);
  // Removes the `count` oldest prestage slots. Returns false when the
  // current oldest entries do not match `expected_file_numbers` (stale
  // plan); zero entries are never valid slots and always fail.
  bool RemoveOldestPrestageSlots(
      const std::vector<uint64_t>& expected_file_numbers);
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
  // Lazily-built numeric boundary prefixes for the bottom binary search
  // (built once on the first FindBottomFile, shared by every later Get).
  const BottomPrefixTable* EnsureBottomPrefixes() const;
  size_t ChunkIndex(uint64_t id) const { return id / kDirectoryChunk; }
  size_t ChunkOffset(uint64_t id) const { return id % kDirectoryChunk; }

  uint32_t fanout_;
  uint32_t num_levels_;
  uint64_t route_count_;
  uint64_t record_seq_ = 0;

  std::shared_ptr<LevelsDirectory> levels_;
  std::shared_ptr<std::vector<std::shared_ptr<BottomChunk>>> bottom_;
  std::shared_ptr<const std::vector<SstRef>> tombstone_ssts_;
  std::shared_ptr<const std::vector<SstRef>> prestage_slots_;
  std::shared_ptr<std::vector<std::shared_ptr<RouteChunk>>> routes_;
  std::shared_ptr<const PrestageView> prestage_;

  // Bottom-search prefix cache: lazily built on first FindBottomFile,
  // immutable afterwards. Get never blocks on the mutex after the build.
  mutable std::mutex bottom_prefixes_mutex_;
  mutable std::atomic<BottomPrefixTable*> bottom_prefixes_{nullptr};
  // File-number index cache for FindFile: same lazy discipline.
  mutable std::mutex file_index_mutex_;
  mutable std::atomic<std::unordered_map<uint64_t, const SstRef*>*>
      file_index_{nullptr};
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
// `skip` excludes (level, partition) roots already reserved by another
// in-flight task so one coordinator round can plan several independent
// trees (docs/compaction_optimization_design.md section 8.1).
ScatterPlan PickScatter(const EpochSnapshot& snapshot);
ScatterPlan PickScatter(
    const EpochSnapshot& snapshot,
    const std::set<std::pair<uint32_t, uint64_t>>& skip);

// Build the recursive logical-slot plan rooted at the first eligible
// scatter. This planner is metadata-only and never opens an SST.
CompactionTreePlan BuildCompactionTree(const EpochSnapshot& snapshot);
CompactionTreePlan BuildCompactionTree(
    const EpochSnapshot& snapshot,
    const std::set<std::pair<uint32_t, uint64_t>>& skip);

// A route at level H-1 with count >= fanout is a mandatory closure sink. When
// `allow_background` is set and no mandatory work exists, pick the route
// with the fewest (>= 1) logical slots and consume one oldest slot for an
// incremental background sink. Routes in `skip_routes` are reserved.
SinkPlan PickSink(const EpochSnapshot& snapshot, bool allow_background);
SinkPlan PickSink(const EpochSnapshot& snapshot, bool allow_background,
                  const std::set<uint64_t>& skip_routes);

// ---- trivial move planning (docs/compaction_optimization_design.md
// sections 6.2 and 7.1) ----
//
// A task whose complete physical payload is a single SST that already lies
// inside its final leaf range needs no merge: the move only rewrites logical
// slots. The planner proves the metadata side of the conditions here; the
// executor additionally proves the range-tombstone and reservation sides.
enum class TrivialMoveKind : uint32_t {
  kNone = 0,
  // A flat scatter tree consuming exactly one physical SST whose full user
  // key range is contained in exactly one target child partition.
  kScatterToPartition = 1,
  // An H-1 sink consuming exactly one physical SST whose full user key
  // range is contained in the route's bottom range and that overlaps no
  // existing bottom file.
  kSinkToBottom = 2,
};

struct TrivialMoveCandidate {
  TrivialMoveKind kind = TrivialMoveKind::kNone;
  uint32_t target_level = 0;      // scatter: destination child level
  uint64_t target_partition = 0;  // scatter child partition / sink route
  SstRef ref;                     // the single physical input moved as-is
};

// Ordered-prefix mode only (hash mode has no provable range nesting).
// `plan` must be a flat scatter tree; returns false unless every metadata
// condition of section 6.2 holds.
bool TryScatterTrivialMove(const EpochSnapshot& snapshot,
                           const PartitionMap& map, const Comparator& ucmp,
                           const CompactionTreePlan& plan,
                           TrivialMoveCandidate* out);

// Returns false unless every metadata condition of section 7.1 holds for
// `route` consuming exactly `inputs` (the whole oldest prefix of the H-1
// partition): exactly one physical SST, range inside the route's bottom
// range, no bottom overlap.
bool TrySinkTrivialMove(const EpochSnapshot& snapshot, const PartitionMap& map,
                        const Comparator& ucmp, uint64_t route,
                        const std::vector<SstRef>& inputs,
                        TrivialMoveCandidate* out);

// Physical and logical reservation surfaces of a tree (sections 4 and 8):
// the consumed partition prefixes and the final leaf append sites.
void CollectTreeConsumedPartitions(
    const CompactionTreeNode& node, bool root,
    std::vector<std::pair<uint32_t, uint64_t>>* partitions);
void CollectTreeLeaves(
    const EpochSnapshot& snapshot, const CompactionTreeNode& node,
    std::set<std::pair<uint32_t, uint64_t>>* leaves);

}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE

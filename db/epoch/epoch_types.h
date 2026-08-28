// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
// This source code is licensed under both the GPLv2 (found in the
// COPYING file in the root directory) and Apache 2.0 License
// (found in the LICENSE.Apache file in the root directory).
//
// Core types of the physical-SST KSE LSM
// (docs/physical_sst_compaction_design.md).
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

#pragma once

#include "rocksdb/rocksdb_namespace.h"

#include <cstdint>
#include <memory>
#include <string>
#include <vector>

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

// One raw (key, kse) routing entry in insertion order. Duplicates of the
// same key may appear; the last one wins on rebuild.
struct RouteKeyEntry {
  std::string key;  // MakeSlabLookupKey(cfid, user_key)
  KSE kse = 0;
};

// Immutable per-route lookup state published through the engine snapshot.
// `keys` is the raw insertion-ordered entry stream used for incremental
// rebuilds; `cuckoo` is the derived Cuckoo index (with exact side directory for hash
// collisions, which plays the role of the design's Journal).
struct RouteState {
  std::shared_ptr<const std::vector<RouteKeyEntry>> keys;
  std::shared_ptr<RouteLatestIndex> cuckoo;
  std::shared_ptr<const std::vector<RouteTombstone>> tombstones;
  uint64_t sink_shift = 0;
  // Set to false when Cuckoo insert fails, is resizing, or is corrupted.
  // When false, all lookups fallback to scanning the route's partitions.
  bool cuckoo_trusted = true;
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

// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
// This source code is licensed under both the GPLv2 (found in the
// COPYING file in the root directory) and Apache 2.0 License
// (found in the LICENSE.Apache file in the root directory).
//
// Immutable Route-LSM file facts and source images. The native Version owns
// the physical files; its matching EpochSnapshot owns the routing directory
// and capsule-derived source authority.

#pragma once

#include "rocksdb/rocksdb_namespace.h"

#include <cassert>
#include <cstdint>
#include <cstring>
#include <memory>
#include <string>
#include <vector>


namespace ROCKSDB_NAMESPACE {
namespace epoch {
class ReadSourceProjection;

// Index entry for one physical SST. Order inside a partition list is
// oldest-first; position == index in that list.
struct SstRef {
  uint64_t file_number = 0;
  uint64_t file_size = 0;
  uint32_t path_id = 0;
  uint64_t smallest_seqno = 0;
  uint64_t largest_seqno = 0;
  uint64_t epoch_number = 0;  // fork L0 ordering identity
  int32_t logical_level = INT32_MIN;
  uint64_t logical_partition = 0;
  std::string smallest_internal_key;
  std::string largest_internal_key;
};

// Canonical recency order of two live Epoch files (docs
// epoch_simple_unified_design.md "FIFO 顺序"). Recency has exactly two
// persisted facts: the stage depth and the file's epoch number. A shallower
// stage always holds newer data than a deeper one - a stage slot only ever
// comes from the closure its own shallower stage retired - and inside one
// stage a higher epoch number is newer. File numbers are opaque: a scatter
// output takes a fresh number *and* a fresh epoch number while carrying older
// data, so recency may never be inferred from the number; the file-number
// tiebreak only keeps the order total and deterministic.
inline bool EpochFileNewerThan(const SstRef& a, const SstRef& b) {
  if (a.logical_level != b.logical_level) {
    return a.logical_level < b.logical_level;
  }
  if (a.epoch_number != b.epoch_number) {
    return a.epoch_number > b.epoch_number;
  }
  return a.file_number > b.file_number;
}

// ---- immutable per-route lookup state -----------------------------------

// Immutable per-route lookup state published through the engine snapshot.
// The same Version live-file set and verified capsules are the persistent
// input. The sealed source image is shared by readers of this snapshot.
struct RouteState {
  std::shared_ptr<const ReadSourceProjection> read_source;
  uint64_t generation = 0;
};

// Manifest pseudo-level for tombstone-only SSTs. They never belong to a
// partition; the index tracks them so restart reclamation keeps them live.
constexpr int kTombstoneSstLevel = 254;

}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE

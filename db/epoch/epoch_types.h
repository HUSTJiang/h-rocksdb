// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
// This source code is licensed under both the GPLv2 (found in the
// COPYING file in the root directory) and Apache 2.0 License
// (found in the LICENSE.Apache file in the root directory).
//
// Core types of the Epoch-Slab LSM
// (docs/epoch_simple_unified_design.md,
//  docs/epoch_get_and_cuckoo_capacity_design.md).
//
// The design has exactly four structures:
//   * per-route Cuckoo hash (key -> route-local 8-bit handle),
//   * per-route Range Tombstones,
//   * a global partition-organized SST index (EpochSnapshot below).
// Every partition FIFO entry is a real live SST; an empty scatter output
// appends no record.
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
#include "table/epoch_slab/route_handle_locator.h"
#include "table/epoch_slab/route_projection.h"
#include "table/epoch_slab/slab_trust.h"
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
  int32_t logical_level = INT32_MIN;
  uint64_t logical_partition = 0;
  std::string smallest_internal_key;
  std::string largest_internal_key;
};

// Per-route range tombstone. `start` inclusive, `end` exclusive.
struct RouteTombstone {
  std::string start;
  std::string end;
  uint64_t seqno = 0;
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

// ---- trust states -------------------------------------------------------
// Route trust is the three-state machine shared with the handle-locator
// route table (docs/epoch_get_and_cuckoo_capacity_design.md section 6,
// docs/handle_locator_design.md section 5.2). The single definition lives
// in table/epoch_slab/slab_trust.h so both the Cuckoo index and the handle
// index use it without pulling in db/epoch types:
//   Available           - clean bitset; hit and miss are both authoritative
//   PartiallyUntrusted  - damage bounded to the dirty bucket bitset; a query
//                         whose two candidate buckets are both clean still
//                         uses the fast path
//   Untrusted           - cuckoo == nullptr; every query takes the
//                         route-local fallback
// `Evicted`, `Rebuilding`, `Corrupt` and `EmptyTrusted` do not exist; they
// are actions or metadata, never reader-visible states.

// ---- immutable per-route lookup state -----------------------------------


// Immutable per-route lookup state published through the engine snapshot.
// Version/live SST side blocks are the sole persistent input; projection
// contains the derived Cuckoo and evidence planes.
struct RouteState {
  // New-protocol immutable read projection: the single reader-visible image
  // of this route (Cuckoo, locator and range evidence).
  std::shared_ptr<const RouteProjection> projection;
  RouteTrustState trust_state = RouteTrustState::kAvailable;
  // Non-null iff trust_state == kPartiallyUntrusted.
  std::shared_ptr<const DirtyBucketBitset> dirty_buckets;
  // Declared logical entry capacity of the current Cuckoo generation
  // (0 when cuckoo == nullptr). Equal to the CapacityToken's capacity.
  uint64_t cuckoo_capacity = 0;
  // Monotonic per-route publication counter; the rebuild request dedup and
  // the catch-up chain are both expressed in generations.
  uint64_t generation = 0;
  // Monotonic *whole-image replacement* counter (trust-loss reset, eviction,
  // recovery/rebuild install). Ordinary delta publications (flush / scatter /
  // sink) never bump it. In-flight deltas pin this value and abort only when a
  // wholesale rebuild actually replaced the route image, so concurrent
  // ordinary flushes cannot invalidate each other
  // (docs/epoch_simple_unified_design.md 7.5.7).
  uint64_t rebase_generation = 0;
  // Capacity token of the current Cuckoo generation (null iff cuckoo ==
  // nullptr or the table is unmanaged). Shared by every clone of this
  // generation; its destructor returns the capacity to the coordinator.
  std::shared_ptr<CapacityToken> cuckoo_token;

  bool projection_available() const {
    return projection != nullptr && projection->point_fast_path();
  }

  bool projection_range_complete() const {
    return projection != nullptr && projection->range_complete();
  }

  bool cuckoo_trusted() const {
    return trust_state != RouteTrustState::kUntrusted;
  }
};

// Manifest pseudo-level for tombstone-only SSTs. They never belong to a
// partition; the index tracks them so restart reclamation keeps them live.
constexpr int kTombstoneSstLevel = 254;

}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE

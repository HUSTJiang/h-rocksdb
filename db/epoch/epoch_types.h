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
#include "table/epoch_slab/route_handle_locator.h"
#include "table/epoch_slab/route_latest_index.h"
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
// Route trust is the three-state machine shared with the handle-locator
// route table (docs/epoch_get_and_cuckoo_capacity_design.md section 6,
// docs/handle_locator_design.md section 5.2). The single definition lives
// in table/epoch_slab/slab_trust.h so both the KSE index and the handle
// index use it without pulling in db/epoch types:
//   Available           - clean bitset; hit and miss are both authoritative
//   PartiallyUntrusted  - damage bounded to the dirty bucket bitset; a query
//                         whose two candidate buckets are both clean still
//                         uses the fast path
//   Untrusted           - cuckoo == nullptr; every query takes the
//                         route-local fallback
// `Evicted`, `Rebuilding`, `Corrupt` and `EmptyTrusted` do not exist; they
// are actions or metadata, never reader-visible states.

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
  // Generation this delta produced (== the new route state's generation).
  uint64_t to_generation = 0;
};

// Bounded catch-up chain: the newest-first suffix (at most
// kRouteDeltaRingMax nodes) of a route's publication history. Immutable
// and suffix-shared by pointer: every publication builds a fresh chain
// object referencing the retained node objects, so older snapshots keep
// their exact chains (and their readers their exact verdicts) while total
// retention stays flat no matter how many publications accumulate.
struct RouteDeltaChain {
  // Newest first; generations strictly consecutive within a chain.
  std::vector<std::shared_ptr<const RouteDeltaNode>> nodes;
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
  // Handle-locator view (docs/handle_locator_design.md section 4.2): the
  // per-route key -> handle Cuckoo, handle -> file locator, refcounts and
  // allocator cursor. In handle mode RouteKeyEntry.kse carries the key's
  // handle and `cuckoo` (the KSE table) stays null; in KSE mode `handle`
  // stays null. Non-null `handle` with a null index means Untrusted with
  // surviving locator/refs/cursor (docs section 5.2).
  std::shared_ptr<RouteHandleState> handle;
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
  std::shared_ptr<const RouteDeltaChain> delta_tail;
  // Capacity token of the current Cuckoo generation (null iff cuckoo ==
  // nullptr or the table is unmanaged). Shared by every clone of this
  // generation; its destructor returns the capacity to the coordinator.
  std::shared_ptr<CapacityToken> cuckoo_token;

  bool cuckoo_trusted() const {
    return trust_state != RouteTrustState::kUntrusted;
  }
};

// Manifest pseudo-level for tombstone-only SSTs. They never belong to a
// partition; the index tracks them so restart reclamation keeps them live.
constexpr int kTombstoneSstLevel = 254;

// Manifest pseudo-level for the unpartitioned PreStage window slot SSTs in
// handle mode (docs/handle_locator_design.md section 8.1). Slot files are
// physical L0 SSTs (added to the Version like any flush output) but live
// outside the partition FIFOs: each slot is addressed per-route through the
// handle locators until the window scatter partitions it into stage files.
// The snapshot tracks them as one global oldest-first window list.
constexpr int kPrestageSlotLevel = 253;

}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE

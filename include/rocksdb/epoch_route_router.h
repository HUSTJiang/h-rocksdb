// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
// This source code is licensed under both the GPLv2 (found in the
// COPYING file in the root directory) and Apache 2.0 License
// (found in the LICENSE.Apache file in the root directory).
//
// Custom route sharder for the Epoch-Slab layer (docs/hash_slab.md section 5,
// docs/epoch_simple_unified_design.md section 7.5).
//
// The epoch layer partitions the key space into f^(H-1) ordered bottom routes
// and derives every non-bottom stage range from the same boundaries. By
// default a key's route is decided by the leading
// EpochSlabOptions::ordered_prefix_bytes bytes of the user key compared
// bytewise against the persisted boundaries. A route router replaces that
// "leading bytes" rule with a deterministic, user-defined mapping, for
// example routing GaussDB index keys by their (db_id, table_id) metadata
// prefix.

#pragma once

#include <cstdint>
#include <memory>
#include <string>

#include "rocksdb/rocksdb_namespace.h"
#include "rocksdb/slice.h"
#include "rocksdb/status.h"

namespace ROCKSDB_NAMESPACE {

class Comparator;

// Pluggable route sharder (docs/epoch_simple_unified_design.md section 7.5.9).
//
// Contract:
//   * RouteKey() is a pure, deterministic function of the user key and must
//     stay stable for the lifetime of the database.
//   * The route key must be a leading byte prefix of the user key. The epoch
//     layer turns route boundaries into user-key bounds that are compared
//     against real stored keys under the user comparator (leaf clipping and
//     file-overlap checks), so a router that rewrites bytes (e.g. a
//     little-endian to big-endian id swap) would break range membership.
//     Bytewise route-key order therefore must agree with the user
//     comparator's order on the leading bytes, which holds for bytewise
//     comparators and for comparators that compare the metadata prefix with
//     memcmp (e.g. GaussDB's index tuple comparator).
//   * RouteKey() must handle arbitrary user keys (including keys shorter
//     than the metadata it inspects) deterministically; the epoch read path
//     cannot report an error from route assignment.
//   * Name() plus EncodeConfig() identify the router in the persisted epoch
//     config. Reopening a database with a different identity is rejected.
//   * RouteKey() may be called concurrently from many reader threads; the
//     implementation must be immutable/thread-safe. `out` is caller-owned
//     scratch storage (the caller does not retain the slice).
class EpochRouteRouter {
 public:
  virtual ~EpochRouteRouter() = default;

  virtual const char* Name() const = 0;

  // Opaque, deterministic configuration bytes persisted with the database.
  virtual void EncodeConfig(std::string* out) const { out->clear(); }

  // Writes the ordered routing key of `user_key` into `out`.
  virtual void RouteKey(const Slice& user_key, std::string* out) const = 0;

  // Optional hook: reject a user comparator that cannot be reconciled with
  // this router. Called once at open time (not on the hot path).
  virtual Status ValidateComparator(const Comparator& /*comparator*/) const {
    return Status::OK();
  }
};

// Built-in GaussDB index-key router.
//
// GaussDB index keys carry an 8-byte metadata prefix: a 4-byte database id
// followed by a 4-byte table id (fixed32, little-endian on disk). The router
// returns the leading metadata prefix through the end of the table-id field,
// so every key of one table shares a route while different tables spread
// across the route boundaries. Raw bytewise order is what index comparators
// that memcmp the metadata prefix order by; if the ids are stored big-endian,
// raw bytewise order is also numeric order.
struct GaussdbRouteRouterOptions {
  // Byte offsets of the two ids inside the user key.
  uint32_t db_id_offset = 0;
  uint32_t table_id_offset = 4;
  // Width of each id in bytes (1..8). 4 matches the GaussDB index key.
  uint32_t id_bytes = 4;
};

// Returns nullptr when the options are invalid (id_bytes outside 1..8).
std::shared_ptr<const EpochRouteRouter> NewGaussdbRouteRouter(
    const GaussdbRouteRouterOptions& options = GaussdbRouteRouterOptions());

}  // namespace ROCKSDB_NAMESPACE

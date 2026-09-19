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
  // Sentinel returned by AssignRoute() when the router keeps the default
  // ordered route-key mapping.
  static constexpr uint64_t kNoRouteOverride = ~uint64_t{0};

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

  // Optional route override (GaussDB table-hash routing). When a router
  // returns a value other than kNoRouteOverride, that value is the key's
  // bottom route and the ordered route-key mapping is bypassed entirely.
  // `route_count` is the persisted f^(H-1). Implementations must be pure,
  // deterministic, thread-safe and stable for the life of the database.
  virtual uint64_t AssignRoute(const Slice& /*user_key*/,
                               uint64_t /*route_count*/) const {
    return kNoRouteOverride;
  }

  // True when the router takes over route assignment (AssignRoute()).
  virtual bool overrides_route_assignment() const { return false; }

  // Contract capability (docs/epoch_gaussdb_route_design.md section 3):
  // every range/batch operation stays inside one (db_id, table_id), so a
  // DeleteRange / bounded scan covers exactly one route. Enables the
  // single-route fast paths; violating the contract degrades to the generic
  // (correct) fallbacks because callers verify route-key equality first.
  virtual bool range_ops_are_single_route() const { return false; }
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
  // Route assignment mode.
  //
  //   * kOrderedMetadataPrefix: the route key (db_id+table_id prefix) is
  //     ordered and mapped onto the uniform bottom boundaries. Keeps every
  //     key of one table on one route, but table distribution follows the
  //     byte order of the metadata prefix (default; byte-compatible with
  //     databases created before table hashing existed).
  //   * kTableHash: route = hash(route key) % route_count, so tables spread
  //     uniformly across the routes while each table stays on exactly one
  //     route. Requires PathAssignmentMode::kHash (validated at Create).
  enum class Mode : uint8_t {
    kOrderedMetadataPrefix = 0,
    kTableHash = 1,
  };
  Mode mode = Mode::kOrderedMetadataPrefix;
};

// Returns nullptr when the options are invalid (id_bytes outside 1..8).
std::shared_ptr<const EpochRouteRouter> NewGaussdbRouteRouter(
    const GaussdbRouteRouterOptions& options = GaussdbRouteRouterOptions());

}  // namespace ROCKSDB_NAMESPACE

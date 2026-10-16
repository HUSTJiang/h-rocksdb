// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
// This source code is licensed under both the GPLv2 (found in the
// COPYING file in the root directory) and Apache 2.0 License
// (found in the LICENSE.Apache file in the root directory).
//
// Custom route sharder for the Epoch-Slab layer (docs/hash_slab.md section 5,
// docs/epoch_simple_unified_design.md section 7.5).
//
// The epoch layer partitions the key space into f^(H-1) ordered bottom routes
// and derives every non-bottom stage range from the same boundaries. A route
// router replaces the default route-key rule with a deterministic mapping; the
// built-in GaussDB router uses the first 8 bytes of the user key, and a custom
// router may implement any other deterministic rule.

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

  // An optional borrowed representation with exactly the same bytes as
  // RouteKey(). The result may reference user_key or caller-owned scratch;
  // consume it before either is modified or destroyed. Existing routers
  // retain their materialized implementation through this default.
  virtual Slice RouteKeyView(const Slice& user_key,
                             std::string* scratch) const {
    RouteKey(user_key, scratch);
    return Slice(*scratch);
  }

  // Optional hook: reject a user comparator that cannot be reconciled with
  // this router. Called once at open time (not on the hot path).
  virtual Status ValidateComparator(const Comparator& /*comparator*/) const {
    return Status::OK();
  }

  // Optional route override. When a router returns a value other than
  // kNoRouteOverride, that value is the key's bottom route and the ordered
  // route-key mapping is bypassed entirely.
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
// The route key is the first 8 bytes of the user key, zero padded when the
// key is shorter. There are no offsets, widths, modes or validation: every
// key routes deterministically from those bytes alone.
std::shared_ptr<const EpochRouteRouter> NewGaussdbRouteRouter();

}  // namespace ROCKSDB_NAMESPACE

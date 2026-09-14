// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
// This source code is licensed under both the GPLv2 (found in the
// COPYING file in the root directory) and Apache 2.0 License
// (found in the LICENSE.Apache file in the root directory).
//
// Route-level committed capacity record
// (docs/epoch_simple_unified_design.md, "Reopen" and "缩容").
//
// The committed capacity tier of a route is Manifest metadata, never a fact
// derived from live side-block key counts. One record is a constant-size
// tuple `(route, capacity, generation)`; it is written only inside the same
// VersionEdit that successfully publishes the route's projection. Recovery
// reads the last record of each route in Version order and rebuilds that
// route's projection at exactly that tier; a route that never produced a
// record is a brand-new route and uses the configured C0.

#pragma once

#include "rocksdb/rocksdb_namespace.h"

#include <cstdint>
#include <map>
#include <vector>

namespace ROCKSDB_NAMESPACE {
namespace epoch {

struct RouteCapacityRecord {
  uint64_t route = 0;
  // Declared logical entry capacity of the committed Cuckoo generation.
  // 0 means "the route has no resident table" (evicted / trust loss); such a
  // route is rebuilt at C0 on reopen, exactly like a brand-new route.
  uint64_t capacity = 0;
  // Route generation of the publication that committed this tier.
  uint64_t generation = 0;
};

// Last committed record per route, keyed by route id.
using RouteCapacityMap = std::map<uint64_t, RouteCapacityRecord>;

// Folds records in Version order into the last-record-per-route map. A later
// record always replaces an earlier one for the same route; nothing merges.
inline void MergeRouteCapacityRecords(
    const std::vector<RouteCapacityRecord>& records,
    RouteCapacityMap* out) {
  for (const auto& record : records) {
    (*out)[record.route] = record;
  }
}

}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE

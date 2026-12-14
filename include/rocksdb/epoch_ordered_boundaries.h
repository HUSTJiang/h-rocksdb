// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
// This source code is licensed under both the GPLv2 (found in the
// COPYING file in the root directory) and Apache 2.0 License
// (found in the LICENSE.Apache file in the root directory).

#pragma once

#include <memory>
#include <string>
#include <vector>

#include "rocksdb/epoch_route_router.h"

namespace ROCKSDB_NAMESPACE {

// Partition the full bytewise user-key order at fixed, exclusive upper bounds.
// The first range ends at boundaries[0]. A key equal to a boundary goes
// into the following range. Boundaries must be nonempty, strictly increasing
// and number fanout^(non_bottom_stages - 1) - 1. The open path checks the
// count, BytewiseComparator(), kOrderedPrefix and ordered_prefix_bytes == 0.
//
// Pass the result as EpochSlabOptions::route_router at creation and on every
// reopen. The router copies the bounds. The manifest records the boundaries
// and the reserved router identity "OrderedBoundaries.v1". This option cannot
// repartition an existing database. Omitting the router keeps the default
// GaussDB mapping.
Status NewOrderedBoundaryRouter(
    const std::vector<std::string>& boundaries,
    std::shared_ptr<const EpochRouteRouter>* result);

}  // namespace ROCKSDB_NAMESPACE

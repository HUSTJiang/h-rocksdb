// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
// This source code is licensed under both the GPLv2 (found in the
// COPYING file in the root directory) and Apache 2.0 License
// (found in the LICENSE.Apache file in the root directory).
//
// Fanout/route-count validation for the partition topology
// (docs/epoch_simple_unified_design.md "拓扑与 Flush").
//
// The topology needs no slot arithmetic: stage FIFO position and Version/file
// bounds already carry the physical order, and non-bottom sources are located
// through handle/locator facts. These helpers only bound the derived fan-in
// so the partition topology is representable.

#pragma once

#include <cstdint>

#include "db/epoch/epoch_types.h"
#include "rocksdb/rocksdb_namespace.h"
#include "rocksdb/status.h"
#include "table/epoch_slab/slab_types.h"

namespace ROCKSDB_NAMESPACE {
namespace epoch {

// fanout >= 2 and non_bottom_stages >= 1, with representable route count.
Status ValidateFanoutConfig(uint32_t fanout, uint32_t non_bottom_levels);

// f^levels with overflow rejection.
Status CheckedPow(uint32_t fanout, uint32_t levels, uint64_t* out);

}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE

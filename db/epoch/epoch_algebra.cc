// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
// This source code is licensed under both the GPLv2 (found in the
// COPYING file in the root directory) and Apache 2.0 License
// (found in the LICENSE.Apache file in the root directory).

#include "db/epoch/epoch_algebra.h"

#include <limits>

#include "db/epoch/epoch_types.h"

namespace ROCKSDB_NAMESPACE {
namespace epoch {

Status CheckedPow(uint32_t fanout, uint32_t levels, uint64_t* out) {
  uint64_t result = 1;
  for (uint32_t i = 0; i < levels; i++) {
    if (result > std::numeric_limits<uint64_t>::max() / fanout) {
      return Status::InvalidArgument("fanout^levels overflows uint64");
    }
    result *= fanout;
  }
  *out = result;
  return Status::OK();
}

Status ValidateFanoutConfig(uint32_t fanout, uint32_t non_bottom_levels) {
  if (fanout < 2) {
    return Status::InvalidArgument("epoch slab: fanout must be >= 2");
  }
  if (non_bottom_levels < 1) {
    return Status::InvalidArgument("epoch slab: non_bottom_stages must be >= 1");
  }
  uint64_t routes = 0;
  Status s = CheckedPow(fanout, non_bottom_levels, &routes);
  if (!s.ok()) return s;
  if (routes > 32768) {
    return Status::InvalidArgument(
        "epoch slab: fanout^non_bottom_stages must be <= 32768 so every "
        "KSE delta fits the uint16 window");
  }
  return Status::OK();
}

}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE

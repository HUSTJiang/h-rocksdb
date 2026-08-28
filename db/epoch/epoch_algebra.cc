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

uint64_t ComputeEAdj(const uint64_t* counts, uint32_t num_levels,
                     uint32_t fanout, uint64_t sink_shift) {
  uint64_t epoch = sink_shift;
  uint64_t power = 1;
  for (uint32_t i = 0; i < num_levels; i++) {
    epoch += counts[i] * power;
    power *= fanout;
  }
  return epoch;
}

KeyLocation LocateByDelta(uint64_t delta, const uint64_t* counts,
                          const uint64_t* partition_of, uint32_t num_levels,
                          uint32_t fanout) {
  KeyLocation loc;
  // delta == 0 cannot happen for a live entry; treat it defensively as a
  // bottom scan.
  if (delta == 0) {
    loc.level = num_levels;
    return loc;
  }
  uint64_t cumulative = 0;
  uint64_t power = 1;
  for (uint32_t level = 0; level < num_levels; level++) {
    cumulative += counts[level] * power;
    if (delta <= cumulative) {
      const uint64_t offset = cumulative - delta;
      loc.level = level;
      loc.partition = partition_of[level];
      loc.position = offset / power;
      return loc;
    }
    power *= fanout;
  }
  loc.level = num_levels;
  return loc;
}

}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE

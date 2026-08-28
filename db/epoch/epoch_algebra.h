// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
// This source code is licensed under both the GPLv2 (found in the
// COPYING file in the root directory) and Apache 2.0 License
// (found in the LICENSE.Apache file in the root directory).
//
// KSE algebra (docs/physical_sst_compaction_design.md sections
// "KSE", "ComputeEpoch" and "Locate").
//
// Along one key's partition path the SST lists define a mixed-radix slot
// space: a level-i SST covers f^i consecutive logical slots and the list is
// ordered oldest-first. The adjusted epoch
//
//     E_adj(route) = sum_i n_i(route) * f^i + sink_shift(route)
//
// never decreases: flush +1, scatter 0, sink 0 (the sink drops the counts by
// c*f^(H-1) and advances the per-route shift by the same amount). A key's
// KSE is E_adj at its flush (before the flush SST is appended); its delta
//     delta = (E_adj_now - kse) mod 2^16
// is its distance from the newest end, and the boundary walk below maps the
// delta back to (level, partition, position). Scatter preserves positions
// because delta and every cumulative boundary D_i = sum_{j<=i} n_j f^j move
// together; sink preserves positions of surviving keys because it only
// rewrites the deepest level and the shift.

#pragma once

#include <cstdint>

#include "db/epoch/epoch_types.h"
#include "rocksdb/rocksdb_namespace.h"
#include "rocksdb/status.h"
#include "table/epoch_slab/slab_types.h"

namespace ROCKSDB_NAMESPACE {
namespace epoch {

// f^H must fit half of the uint16 KSE window so that every live delta
// (bounded by the cumulative slot count along a path) stays far below 2^16.
Status ValidateFanoutConfig(uint32_t fanout, uint32_t non_bottom_levels);

// f^levels with overflow rejection.
Status CheckedPow(uint32_t fanout, uint32_t levels, uint64_t* out);

// E_adj = sum_i counts[i] * f^i + sink_shift.
uint64_t ComputeEAdj(const uint64_t* counts, uint32_t num_levels,
                     uint32_t fanout, uint64_t sink_shift);

// delta of a key against the current state.
inline uint64_t KseDelta(uint64_t e_adj, KSE kse) {
  return (e_adj + kKseWindow - static_cast<uint64_t>(kse)) & (kKseWindow - 1);
}

// Boundary walk. `delta` must be the true (unwrapped) distance from the
// newest end, 1 <= delta <= D_{H-1}. `partition_of[level]` is the key's
// partition id at that level. Returns level == num_levels (bottom scan) when
// the delta does not fall inside any hash level (stale/deleted entry or
// bottom-resident key).
KeyLocation LocateByDelta(uint64_t delta, const uint64_t* counts,
                          const uint64_t* partition_of, uint32_t num_levels,
                          uint32_t fanout);

}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE

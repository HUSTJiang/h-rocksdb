// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
// This source code is licensed under both the GPLv2 (found in the
// COPYING file in the root directory) and Apache 2.0 License
// (found in the LICENSE.Apache file in the root directory).
//
// Route trust states and the dirty-bucket bitset shared by the route Cuckoo
// table and the handle-locator route table
// (docs/epoch_get_and_cuckoo_capacity_design.md section 6,
// docs/handle_locator_design.md section 5.2).
//
// Lives in table/epoch_slab (dependency-free) so both the route Cuckoo index
// and the handle-locator index can use it without pulling in db/epoch types:
//   Available           - clean bitset; hit and miss are both authoritative
//   PartiallyUntrusted  - damage bounded to the dirty bucket bitset; a query
//                         whose two candidate buckets are both clean still
//                         uses the fast path
//   Untrusted           - index == nullptr; every query takes the
//                         route-local fallback
// `Evicted`, `Rebuilding`, `Corrupt` and `EmptyTrusted` do not exist; they
// are actions or metadata, never reader-visible states.

#pragma once

#include "rocksdb/rocksdb_namespace.h"

#include <cassert>
#include <cstdint>
#include <utility>
#include <vector>

namespace ROCKSDB_NAMESPACE {
namespace epoch {

enum class RouteTrustState : uint8_t {
  kAvailable = 0,
  kPartiallyUntrusted = 1,
  kUntrusted = 2,
};

// Immutable-after-publication dirty bucket bitset over one Cuckoo table's
// bucket space. The state manager mutates a private copy while constructing
// the next route state; readers only ever see the published shared_ptr.
//
// Damage is always discovered pair-wise: a record whose two candidate buckets
// cannot take it makes the whole pair unavailable, and the read path forces
// the route-local fallback when either bucket is dirty. The bitset therefore
// records the buckets (cheap read-side test) *and* the distinct failed pairs
// (the plan-side metric of docs/epoch_simple_unified_design.md "统一套件重建
// 接口"). The two are not interchangeable: one failed pair dirties two
// buckets, so a bucket count is not a pair count.
class DirtyBucketBitset {
 public:
  explicit DirtyBucketBitset(uint64_t bucket_count)
      : words_((bucket_count + 63) / 64, 0), bucket_count_(bucket_count) {}

  uint64_t bucket_count() const { return bucket_count_; }

  // Marks both buckets of one failed candidate pair and records the pair.
  // Repeated marks of the same pair count once.
  void MarkPair(uint64_t b1, uint64_t b2) {
    Mark(b1);
    Mark(b2);
    const uint64_t low = b1 <= b2 ? b1 : b2;
    const uint64_t high = b1 <= b2 ? b2 : b1;
    const std::pair<uint64_t, uint64_t> pair{low, high};
    for (const auto& seen : failed_pairs_) {
      if (seen == pair) return;
    }
    failed_pairs_.push_back(pair);
  }

  bool Test(uint64_t bucket) const {
    assert(bucket < bucket_count_);
    return (words_[bucket >> 6] >> (bucket & 63)) & 1ull;
  }

  uint64_t PopCount() const {
    uint64_t count = 0;
    for (const uint64_t word : words_) {
      count += static_cast<uint64_t>(__builtin_popcountll(word));
    }
    return count;
  }

  // DirtyRatio = popcount / bucket_count, in percent.
  uint64_t DirtyRatioPct() const {
    if (bucket_count_ == 0) return 0;
    return PopCount() * 100 / bucket_count_;
  }

  // Distinct failed candidate pairs. Never derived from PopCount().
  uint64_t FailedPairCount() const {
    return static_cast<uint64_t>(failed_pairs_.size());
  }

  // Candidate pair space of this table: the bucket space partitioned into
  // pairs, so a pair is the unit a query can be locked out of.
  uint64_t CandidatePairCount() const { return bucket_count_ / 2; }

  // Plan threshold of the rebuild interface: the route may enter a
  // background repair/rebuild plan only once the unusable pair ratio reaches
  // `threshold_pct` (default 10%). Below it the unaffected pairs keep serving
  // the fast path and the dirty pairs fall back; nothing is rebuilt merely
  // because one pair is dirty. This gates background plans only - the read
  // path never consults it.
  bool ExceedsRebuildPairThreshold(uint64_t threshold_pct = 10) const {
    const uint64_t total = CandidatePairCount();
    if (total == 0) return false;
    return FailedPairCount() * 100 >= total * threshold_pct;
  }

  const std::vector<uint64_t>& words() const { return words_; }

 private:
  void Mark(uint64_t bucket) {
    assert(bucket < bucket_count_);
    words_[bucket >> 6] |= (1ull << (bucket & 63));
  }

  std::vector<uint64_t> words_;
  // Bounded by the number of failed insertions, not by the key count.
  std::vector<std::pair<uint64_t, uint64_t>> failed_pairs_;
  uint64_t bucket_count_;
};

// The only reader-visible decision of the trust state machine: can this
// query use the Cuckoo fast path at all?
inline bool RouteFastPathUsable(RouteTrustState state, bool b1_dirty,
                                bool b2_dirty) {
  switch (state) {
    case RouteTrustState::kAvailable:
      return true;
    case RouteTrustState::kPartiallyUntrusted:
      // Both candidate buckets must be clean; any dirty bucket forces the
      // route-local fallback.
      return !b1_dirty && !b2_dirty;
    case RouteTrustState::kUntrusted:
      return false;
  }
  return false;
}

// Dirty threshold: DirtyRatio >= threshold% publishes Untrusted; anything
// smaller stays PartiallyUntrusted. Dirty bits are only ever cleared by a
// full rebuild (or a handle rebase, which rebuilds the route table).
inline RouteTrustState RouteTrustAfterDirty(uint64_t dirty_count,
                                            uint64_t bucket_count,
                                            uint64_t threshold_pct = 40) {
  if (bucket_count == 0) return RouteTrustState::kUntrusted;
  return dirty_count * 100 >= bucket_count * threshold_pct
             ? RouteTrustState::kUntrusted
             : RouteTrustState::kPartiallyUntrusted;
}

}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE

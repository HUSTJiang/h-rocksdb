// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
// This source code is licensed under both the GPLv2 (found in the
// COPYING file in the root directory) and Apache 2.0 License
// (found in the LICENSE.Apache file in the root directory).
//
// Basic types of the KSE (Key Sequence Encoding) lookup plane
// (docs/physical_sst_compaction_design.md section "KSE").
//
// A key's KSE is its absolute logical slot inside its route's partition
// path, assigned once at flush time and never rewritten afterwards.
// Scatter compaction preserves the physical meaning of every stored KSE;
// sink compaction retires KSEs by deleting their keys from the route
// Cuckoo index and advancing the per-route sink shift.

#pragma once

#include "rocksdb/rocksdb_namespace.h"

#include <cstdint>
#include <cstring>
#include <string>

#include "rocksdb/slice.h"
#include "rocksdb/status.h"
#include "util/xxhash.h"

namespace ROCKSDB_NAMESPACE {
namespace epoch {

// KSE is stored as uint16_t. The decode window is the full 16-bit space
// (65536); the fanout guard f^H <= 32768 plus backpressure keep every live
// delta strictly below it.
using KSE = uint16_t;
constexpr uint64_t kKseWindow = 1ull << 16;

// Lookup key material: (CFID, user key). Single-CF deployments still keep
// the CFID in the hash input.
inline std::string MakeSlabLookupKey(uint32_t cf_id, const Slice& user_key) {
  std::string out;
  out.reserve(4 + user_key.size());
  out.push_back(static_cast<char>(cf_id & 0xFF));
  out.push_back(static_cast<char>((cf_id >> 8) & 0xFF));
  out.push_back(static_cast<char>((cf_id >> 16) & 0xFF));
  out.push_back(static_cast<char>((cf_id >> 24) & 0xFF));
  out.append(user_key.data(), user_key.size());
  return out;
}

// Heap-free builder for the read path: fills `buf` (capacity
// `4 + kSlabLookupKeyInlineMax` or the exact size when larger) and returns
// the byte view. The result is only valid while the backing storage lives.
constexpr size_t kSlabLookupKeyInlineMax = 256;

class SlabLookupKeyScratch {
 public:
  // Returns the (CFID, user_key) concatenation as a Slice backed by this
  // object (inline buffer, or a heap string for oversized keys).
  const Slice& Make(uint32_t cf_id, const Slice& user_key) {
    const size_t total = 4 + user_key.size();
    if (total <= sizeof(inline_buf_)) {
      char* dst = inline_buf_;
      dst[0] = static_cast<char>(cf_id & 0xFF);
      dst[1] = static_cast<char>((cf_id >> 8) & 0xFF);
      dst[2] = static_cast<char>((cf_id >> 16) & 0xFF);
      dst[3] = static_cast<char>((cf_id >> 24) & 0xFF);
      memcpy(dst + 4, user_key.data(), user_key.size());
      view_ = Slice(dst, total);
    } else {
      heap_.clear();
      heap_.reserve(total);
      heap_.push_back(static_cast<char>(cf_id & 0xFF));
      heap_.push_back(static_cast<char>((cf_id >> 8) & 0xFF));
      heap_.push_back(static_cast<char>((cf_id >> 16) & 0xFF));
      heap_.push_back(static_cast<char>((cf_id >> 24) & 0xFF));
      heap_.append(user_key.data(), user_key.size());
      view_ = Slice(heap_);
    }
    return view_;
  }

 private:
  char inline_buf_[4 + kSlabLookupKeyInlineMax];
  std::string heap_;
  Slice view_;
};

struct SlabKeyHash {
  uint64_t low64;
  uint64_t high64;
};

// XXH3-64 with the slab seed; the second word is a splitmix64 finalizer
// over (hash ^ seed). The XXH3-128 high64 was itself a nonlinear merge of
// the same lane state rather than an independent digest, so a derived
// second word keeps the bucket range (low64), the 16-bit tag and the
// 28-bit fingerprint independent in the same practical sense while
// skipping the 128-bit merge round on every probe. Both tables stay
// decorrelated through their distinct seeds.
inline SlabKeyHash SlabHash(const Slice& cfid_user_key, uint64_t seed) {
  const uint64_t h =
      XXH3_64bits_withSeed(cfid_user_key.data(), cfid_user_key.size(), seed);
  uint64_t m = h ^ (seed + 0x9E3779B97F4A7C15ull);
  m = (m ^ (m >> 30)) * 0xBF58476D1CE4E5B9ull;
  m = (m ^ (m >> 27)) * 0x94D049BB133111EBull;
  m = m ^ (m >> 31);
  return SlabKeyHash{h, m};
}

// Tag derivation modes.
enum class SlabTagMode {
  kAligned16,  // tag spans the full aligned 16-bit field
};

inline uint16_t TagFromHigh64(uint64_t high64, SlabTagMode /*mode*/) {
  // Top 16 bits of the XXH3-128 hash: uniform over the whole aligned
  // 16-bit field. Zero is folded away by the caller (empty-slot marker).
  return static_cast<uint16_t>(high64 >> 48);
}

// Result of one route Cuckoo probe.
struct RouteCuckooHit {
  bool found = false;
  KSE kse = 0;
};

// Cuckoo probe result used by the index itself.
struct SlabLookupResult {
  bool found = false;  // tag match; verify at the SST level
  KSE kse = 0;
};

// The true collision identity shared by the KSE route table and the
// handle-locator route table (docs/route_cuckoo_collision_and_shrink_design.md
// section 2, docs/handle_locator_design.md section 5.1). A reader probes
// exactly the two candidate buckets b1 = FirstBucket(hash.low64) and
// b2 = AlternateBucket(b1, tag/fingerprint), matching stored entries by the
// 16-bit tag alone. Two keys are therefore indistinguishable by the main
// table iff they share the tag AND the same *unordered* candidate bucket
// pair; a key whose first bucket is the other key's alternate bucket lands
// on the same pair (the alternate reflection is an involution). Same tag
// with a different normalized pair is not a collision: the two keys never
// share a probed bucket (an entry with tag t only ever lives inside its
// own pair).
struct CollisionGroupId {
  uint16_t tag = 0;
  uint64_t low_bucket = 0;   // min(b1, b2)
  uint64_t high_bucket = 0;  // max(b1, b2)

  bool operator==(const CollisionGroupId& other) const {
    return tag == other.tag && low_bucket == other.low_bucket &&
           high_bucket == other.high_bucket;
  }
  bool operator!=(const CollisionGroupId& other) const {
    return !(*this == other);
  }
  bool operator<(const CollisionGroupId& other) const {
    if (tag != other.tag) return tag < other.tag;
    if (low_bucket != other.low_bucket) return low_bucket < other.low_bucket;
    return high_bucket < other.high_bucket;
  }
};

// 128-bit key identity as a value type (no per-key allocation on the
// write hot path; SlabKeyHash packs into it directly). The packed 16-byte
// string form (HashIdentityOf) is bit-identical and remains the index
// Apply callback form; prefer this value type for all new batch code.
struct KeyIdentity {
  uint64_t lo = 0;
  uint64_t hi = 0;
  bool operator==(const KeyIdentity& o) const {
    return lo == o.lo && hi == o.hi;
  }
};
struct KeyIdentityHash {
  size_t operator()(const KeyIdentity& h) const noexcept {
    return static_cast<size_t>(h.lo * 0x9e3779b97f4a7c15ull ^ h.hi);
  }
};
inline KeyIdentity IdentityOfHash(const SlabKeyHash& hash) {
  return KeyIdentity{hash.low64, hash.high64};
}
// Parses a 16-byte hash128 identity string (the index Apply callback form).
inline bool IdentityOfString(const std::string& identity, KeyIdentity* out) {
  if (identity.size() != 2 * sizeof(uint64_t)) return false;
  std::memcpy(&out->lo, identity.data(), sizeof(out->lo));
  std::memcpy(&out->hi, identity.data() + sizeof(out->lo), sizeof(out->hi));
  return true;
}

}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE

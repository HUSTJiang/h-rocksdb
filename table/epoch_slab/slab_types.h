// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
// This source code is licensed under both the GPLv2 (found in the
// COPYING file in the root directory) and Apache 2.0 License
// (found in the LICENSE.Apache file in the root directory).
//
// Basic types of the epoch point lookup plane
// (docs/epoch_simple_unified_design.md "route 索引").
//
// A key's per-route lookup identity is the 32-bit (fingerprint16, aux16)
// pair stored in the route's Cuckoo index; the locator turns that identity
// into the containing SST and the SST probe turns it into the entry. No
// absolute slot, no window and no shift is ever stored.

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

// Handle-index fingerprint shared by the online index and the side block
// (G3-1): the tag with zero folded to one, so the all-zero slot keeps
// meaning "empty" and every stored fingerprint is a valid placement input.
inline uint16_t HandleFingerprint(uint64_t high64) {
  const uint16_t fp = TagFromHigh64(high64, SlabTagMode::kAligned16);
  return fp == 0 ? 1 : fp;
}

// Bucket-input aux shared by the online index and the side block (D-001):
// the low 16 bits of high64. high64 is a uniform 64-bit word, so two
// disjoint 16-bit slices (top = fingerprint, bottom = aux) are jointly
// uniform: identity is 32 bits (fp16 + aux16) while the slot keeps only the
// tag. Zero is a legal bucket input (it never participates in slot
// comparison), so unlike the fingerprint there is no folding.
inline uint16_t HandleAuxBits(uint64_t high64) {
  return static_cast<uint16_t>(high64);
}

}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE

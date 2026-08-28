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

struct SlabKeyHash {
  uint64_t low64;
  uint64_t high64;
};

// XXH3-128 with the slab seed: low 64 bits feed the cuckoo buckets, high 64
// bits generate the 16-bit tag.
inline SlabKeyHash SlabHash(const Slice& cfid_user_key, uint64_t seed) {
  XXH128_hash_t h =
      XXH3_128bits_withSeed(cfid_user_key.data(), cfid_user_key.size(), seed);
  return SlabKeyHash{h.low64, h.high64};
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

}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE

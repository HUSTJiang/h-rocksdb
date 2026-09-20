// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
// This source code is licensed under both the GPLv2 (found in the
// COPYING file in the root directory) and Apache 2.0 License
// (found in the LICENSE.Apache file in the root directory).
//
// Handle-Locator basic types (docs/epoch_simple_unified_design.md section 1).
//
// A Handle is a route-local, snapshot-local logical source identifier. It is
// NOT a file number, absolute epoch, level/path number, sequence number, or
// a globally comparable ID. The logical type is uint16_t but the Cuckoo
// payload fixes the namespace to 8 bits: handle 0 is never allocated (null),
// the wire code is handle + 1 (so the all-zero slot stays the empty marker),
// and 255 is the largest allocatable handle.

#pragma once

#include "rocksdb/rocksdb_namespace.h"

#include <cstdint>
#include <cstdio>
#include <cstdlib>

#include "table/epoch_slab/slab_types.h"

namespace ROCKSDB_NAMESPACE {
namespace epoch {

// Logical handle type. Only the low 8 bits enter the Cuckoo payload.
using Handle = uint16_t;
constexpr Handle kHandleNull = 0;
// The wire code is handle + 1 (code 0 marks the empty slot), so the largest
// allocatable handle is 254 (code 255). Code 1 (handle 0) is never stored.
constexpr Handle kHandleMax = 254;
// Wire code stored in bits [7:0] of the 24-bit entry; 0 marks an empty slot.
constexpr uint32_t kHandleCodeEmpty = 0;
// Wire code 1 (handle 0, never allocated) marks a tombstone seal (D-003): the
// slot stays occupied so later probes hit it, and readers treat it as
// "must fall back" (HandleProbe::kUntrusted), letting the SST-level full-key
// check arbitrate the delete. DecodeHandleCode(1) == kHandleNull, so a marker
// naturally reads as a null handle.
constexpr uint32_t kHandleCodeMarker = 1;

inline uint8_t EncodeHandleCode(Handle h) {
  return static_cast<uint8_t>(h + 1);
}
inline Handle DecodeHandleCode(uint8_t code) {
  return static_cast<Handle>(code - 1);
}

// Route entry traits: the stored 24-bit value is fingerprint16 (high) +
// handle_code8 (low). The fingerprint doubles as the alternate-bucket hint,
// so it must be recoverable from the entry alone (relocation during
// insertion). Wire order is little-endian bytes via the core's packed
// storage; see Pack/Unpack (memcpy-based, never an unaligned uint32_t*).
struct HandleCuckooTraits {
  static uint16_t HintOf(uint32_t entry) {
    return static_cast<uint16_t>(entry >> 8);
  }
  static uint8_t CodeOf(uint32_t entry) {
    return static_cast<uint8_t>(entry & 0xffu);
  }
  static uint32_t Pack(uint16_t fingerprint, uint8_t code) {
    return (static_cast<uint32_t>(fingerprint) << 8) | code;
  }
};

// Debug-only identity tracing: EPOCH_TRACE_IDENTITY=<fp><aux> (hex). Off by
// default; used to follow one compact identity through every projection
// mutation (rebuild pick, overlay, core put, scatter remap, sink retire).
inline uint32_t IdentityTraceFilter() {
  static const uint32_t filter = [] {
    const char* s = getenv("EPOCH_TRACE_IDENTITY");
    return s == nullptr ? 0u : static_cast<uint32_t>(strtoul(s, nullptr, 16));
  }();
  return filter;
}
inline bool IdentityTraced(uint16_t fingerprint, uint16_t aux) {
  const uint32_t filter = IdentityTraceFilter();
  if (filter == 0) return false;
  // A 4-hex-digit filter selects the whole 16-bit tag group; 8 hex digits
  // select one compact identity.
  if (filter <= 0xffffu) return filter == fingerprint;
  return filter == ((static_cast<uint32_t>(fingerprint) << 16) | aux);
}
inline void TraceIdentityEvent(const char* where, uint16_t fingerprint,
                               uint16_t aux, uint64_t file_number,
                               Handle handle) {
  if (!IdentityTraced(fingerprint, aux)) return;
  std::fprintf(stderr,
               "[idtrace] %s fp=%04x aux=%04x file=%llu handle=%u\n", where,
               static_cast<unsigned>(fingerprint), static_cast<unsigned>(aux),
               static_cast<unsigned long long>(file_number),
               static_cast<unsigned>(handle));
}

// Spec API (docs section 13.1): the probe verdict of key -> handle.
struct HandleProbe {
  enum class Kind : uint8_t {
    kExactHit = 0,  // unambiguous owner; still needs the SST full-key check
    kCleanMiss = 1, // authoritative non-bottom miss (latest reads only)
    kCandidate = 2, // tag hit without group authority; SST check decides
    kUntrusted = 3, // tombstone marker or dirty buckets; caller must fall back
  };
  Kind kind = Kind::kCleanMiss;
  Handle handle = kHandleNull;  // meaningful for kExactHit/kCandidate only
};

}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE

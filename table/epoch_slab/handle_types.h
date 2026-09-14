// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
// This source code is licensed under both the GPLv2 (found in the
// COPYING file in the root directory) and Apache 2.0 License
// (found in the LICENSE.Apache file in the root directory).
//
// Handle-Locator basic types (docs/handle_locator_design.md sections 3.1,
// 4.1 and 4.4).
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

#include "rocksdb/status.h"
#include "table/epoch_slab/slab_types.h"

namespace ROCKSDB_NAMESPACE {
namespace epoch {

// Logical handle type. Only the low 8 bits enter the Cuckoo payload.
using Handle = uint16_t;
constexpr Handle kHandleNull = 0;
// The wire code is handle + 1 (code 0 marks the empty slot), so the largest
// allocatable handle is 254 (code 255). Code 1 (handle 0) is never stored.
constexpr Handle kHandleMax = 254;
constexpr uint32_t kHandleBits = 8;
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

// Single-route active-handle budget for the H ordinary non-bottom stages:
//   Amax = c_rebase * c_bank * H * (f - 1)
// `+2` covers the null handle and the empty-slot code; the result must fit
// the 8-bit namespace, i.e. Amax <= kHandleMax (254).
inline uint64_t HandleBudgetAmax(uint32_t fanout, uint32_t non_bottom_stages,
                                 uint32_t c_rebase, uint32_t c_bank) {
  return static_cast<uint64_t>(c_rebase) * c_bank * non_bottom_stages *
         (fanout - 1);
}

inline Status ValidateHandleBudget(uint32_t fanout, uint32_t non_bottom_stages,
                                   uint32_t c_rebase, uint32_t c_bank) {
  if (fanout < 2 || non_bottom_stages == 0 || c_rebase == 0 || c_bank == 0) {
    return Status::InvalidArgument("handle-locator: bad topology factors");
  }
  const uint64_t used =
      HandleBudgetAmax(fanout, non_bottom_stages, c_rebase, c_bank) + 2;
  if (used > 256) {
    char buf[192];
    std::snprintf(buf, sizeof(buf),
                  "handle-locator: Amax+2=%llu exceeds the 8-bit handle "
                  "namespace (f=%u H=%u c_rebase=%u c_bank=%u)",
                  static_cast<unsigned long long>(used), fanout,
                  non_bottom_stages, c_rebase, c_bank);
    return Status::InvalidArgument(buf);
  }
  return Status::OK();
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
  static uint16_t FingerprintOf(uint32_t entry) {
    return static_cast<uint16_t>(entry >> 8);
  }
  static uint8_t CodeOf(uint32_t entry) {
    return static_cast<uint8_t>(entry & 0xffu);
  }
  static uint32_t Pack(uint16_t fingerprint, uint8_t code) {
    return (static_cast<uint32_t>(fingerprint) << 8) | code;
  }
};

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

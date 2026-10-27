// Copyright (c) 2026. Licensed under Apache 2.0 / GPLv2.
#pragma once

#include <cstddef>
#include <cstdint>

#include "util/coding.h"
#include "util/math.h"

namespace ROCKSDB_NAMESPACE {

// Called only by the existing index-CF deferred point-lookup path.
// DecodeFixed64 is unaligned-safe and gives little-endian bit positions on
// every host. Both inputs must have at least length bytes; no padding or
// overread is required.
inline size_t IndexPointPrefixMatchLength(const char* a, const char* b,
                                          size_t length) {
  size_t matched = 0;
  while (length - matched >= sizeof(uint64_t)) {
    const uint64_t different =
        DecodeFixed64(a + matched) ^ DecodeFixed64(b + matched);
    if (different != 0) {
      return matched +
             static_cast<size_t>(CountTrailingZeroBits(different) / 8);
    }
    matched += sizeof(uint64_t);
  }
  while (matched < length && a[matched] == b[matched]) ++matched;
  return matched;
}

}  // namespace ROCKSDB_NAMESPACE

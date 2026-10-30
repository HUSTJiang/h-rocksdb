// Copyright (c) 2026. Licensed under Apache 2.0 / GPLv2.
#pragma once
#include <cstring>

#include "rocksdb/slice.h"
#include "util/coding.h"
namespace ROCKSDB_NAMESPACE {
// Original native encoding. The caller supplies its checksum tail separately.
// Concrete reps inline this into their existing allocation dispatch.
inline void EncodeNativeMemTableEntry(char* destination, const Slice& key,
                                      const Slice& value, uint64_t packed) {
  char* p = EncodeVarint32(destination, static_cast<uint32_t>(key.size() + 8));
  memcpy(p, key.data(), key.size());
  p += key.size();
  EncodeFixed64(p, packed);
  p = EncodeVarint32(p + 8, static_cast<uint32_t>(value.size()));
  memcpy(p, value.data(), value.size());
}
}  // namespace ROCKSDB_NAMESPACE

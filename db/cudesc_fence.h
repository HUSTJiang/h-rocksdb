// Copyright (c) 2026. Licensed under Apache 2.0 / GPLv2.
#pragma once

#include <array>
#include <cstdint>
#include <cstring>
#include <string>
#include <vector>

#include "rocksdb/slice.h"
#include "util/coding.h"

namespace ROCKSDB_NAMESPACE {

// A cudesc key is 24 bytes:
//   [relation 16B][column 4B][CU 4B]
// A 20-byte prefix therefore identifies one (relation, column) pair. The
// fence below records the exact CU interval of one such prefix inside a file.
// Writers emit them in bytewise prefix order; readers validate that order so a
// malformed or unknown property falls back to the original file loop.
struct CudescColumnCuFence {
  std::array<char, 20> column{};
  uint32_t min_cu = 0;
  uint32_t max_cu = 0;
};

constexpr size_t kCudescColumnFenceBytes = 20 + 2 * sizeof(uint32_t);
// Bounded metadata: a cudesc file normally has one entry per column (tens),
// not one per key. Refuse pathological files rather than growing a Version or
// manifest record without limit.
constexpr uint32_t kMaxCudescColumnFences = 4096;

// Encodes a sorted fence list. Returns false when the list is empty, too
// large, or unsorted; callers then omit the property/field and keep fallback.
inline bool EncodeCudescColumnCuFences(
    const std::vector<CudescColumnCuFence>& fences, std::string* out) {
  out->clear();
  if (fences.empty() || fences.size() > kMaxCudescColumnFences) {
    return false;
  }
  PutVarint32(out, static_cast<uint32_t>(fences.size()));
  for (size_t i = 0; i < fences.size(); ++i) {
    const auto& fence = fences[i];
    if (fence.min_cu > fence.max_cu) return false;
    if (i != 0 && memcmp(fences[i - 1].column.data(), fence.column.data(),
                         fence.column.size()) >= 0) {
      return false;
    }
    out->append(fence.column.data(), fence.column.size());
    PutFixed32(out, fence.min_cu);
    PutFixed32(out, fence.max_cu);
  }
  return true;
}

inline bool DecodeCudescColumnCuFences(
    const Slice& encoded, std::vector<CudescColumnCuFence>* fences) {
  fences->clear();
  Slice input = encoded;
  uint32_t count = 0;
  if (!GetVarint32(&input, &count) || count == 0 ||
      count > kMaxCudescColumnFences ||
      input.size() != static_cast<size_t>(count) * kCudescColumnFenceBytes) {
    return false;
  }
  fences->reserve(count);
  for (uint32_t i = 0; i < count; ++i) {
    CudescColumnCuFence fence;
    memcpy(fence.column.data(), input.data(), fence.column.size());
    fence.min_cu = DecodeFixed32(input.data() + fence.column.size());
    fence.max_cu = DecodeFixed32(input.data() + fence.column.size() + 4);
    if (fence.min_cu > fence.max_cu) {
      fences->clear();
      return false;
    }
    if (i != 0 && memcmp(fences->back().column.data(), fence.column.data(),
                         fence.column.size()) >= 0) {
      fences->clear();
      return false;
    }
    fences->push_back(fence);
    input.remove_prefix(kCudescColumnFenceBytes);
  }
  return true;
}

// Derives the exact fence of a single-column file without table properties.
// Files that span columns, contain tombstones, or have non-24-byte bounds
// return false and keep the fallback path.
inline bool DeriveSingleColumnCudescFence(const Slice& smallest_user_key,
                                          const Slice& largest_user_key,
                                          CudescColumnCuFence* fence) {
  if (smallest_user_key.size() != 24 || largest_user_key.size() != 24 ||
      memcmp(smallest_user_key.data(), largest_user_key.data(), 20) != 0) {
    return false;
  }
  auto decode_cu = [](const Slice& key) {
    return (static_cast<uint32_t>(static_cast<unsigned char>(key[20])) << 24) |
           (static_cast<uint32_t>(static_cast<unsigned char>(key[21])) << 16) |
           (static_cast<uint32_t>(static_cast<unsigned char>(key[22])) << 8) |
           static_cast<uint32_t>(static_cast<unsigned char>(key[23]));
  };
  fence->min_cu = decode_cu(smallest_user_key);
  fence->max_cu = decode_cu(largest_user_key);
  if (fence->min_cu > fence->max_cu) {
    return false;
  }
  memcpy(fence->column.data(), smallest_user_key.data(), fence->column.size());
  return true;
}

inline bool CudescFenceMayContain(
    const std::vector<CudescColumnCuFence>& fences, const Slice& column,
    uint32_t cu) {
  if (column.size() != 20) return true;
  for (const auto& fence : fences) {
    const int cmp = memcmp(fence.column.data(), column.data(), 20);
    if (cmp < 0) continue;
    if (cmp > 0) return false;
    return cu >= fence.min_cu && cu <= fence.max_cu;
  }
  return false;
}

}  // namespace ROCKSDB_NAMESPACE

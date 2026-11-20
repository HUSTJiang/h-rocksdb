// Copyright (c) 2026. Licensed under Apache 2.0 / GPLv2.
#pragma once

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <memory>
#include <string>

#include "rocksdb/slice.h"
#include "util/coding.h"

namespace ROCKSDB_NAMESPACE {

// A native immutable SST is the pack. A range identifies CU/Page extents by
// the full namespace/CU and the high 24 offset bits (256 offsets per Page).
// Only records of this particular file are retired, never future CU writes.
// The Version owns the map; the physical file and its block cache are shared
// with older Versions. Empty maps allocate nothing on ordinary read paths.
class DeltaRetiredExtents {
 public:
  static constexpr size_t kPrefix = 19;
  static constexpr size_t kRange = 2 * kPrefix;
  static constexpr size_t kMaxRangesBytes = 64U << 10;

  // Returns the inclusive range containing this Delta user key.
  const char* Find(const Slice& user) const {
    if (user.size() != 28) return nullptr;
    size_t lo = 0, hi = ranges_.size() / kRange;
    while (lo < hi) {
      const size_t mid = lo + (hi - lo) / 2;
      if (memcmp(ranges_.data() + mid * kRange, user.data(), kPrefix) <= 0)
        lo = mid + 1;
      else
        hi = mid;
    }
    if (lo == 0) return nullptr;
    const char* range = ranges_.data() + (lo - 1) * kRange;
    return memcmp(user.data(), range + kPrefix, kPrefix) <= 0 ? range : nullptr;
  }

  // Called with ordered, fully proven Page groups. Adjacent proven groups
  // share a range even when the immutable file has no rows in between them.
  // A live or opaque group starts a new range. No per-row persistent map.
  bool AddPage(const Slice& page, bool extend) {
    bool adjacent = false;
    if (extend && !ranges_.empty()) {
      const char* previous = ranges_.data() + ranges_.size() - kPrefix;
      adjacent = memcmp(previous, page.data(), 16) == 0;
      // Carry from the low offset byte through the three-byte page number.
      if (adjacent) {
        uint32_t old_page = (uint32_t(uint8_t(previous[16])) << 16) |
                             (uint32_t(uint8_t(previous[17])) << 8) |
                             uint8_t(previous[18]);
        uint32_t new_page = (uint32_t(uint8_t(page[16])) << 16) |
                             (uint32_t(uint8_t(page[17])) << 8) |
                             uint8_t(page[18]);
        adjacent = new_page == old_page + 1;
      }
    }
    if (adjacent) {
      memcpy(&ranges_[ranges_.size() - kPrefix], page.data(), kPrefix);
      return true;
    }
    if (ranges_.size() + kRange > kMaxRangesBytes) return false;
    ranges_.append(page.data(), kPrefix);
    ranges_.append(page.data(), kPrefix);
    return true;
  }

  bool empty() const { return ranges_.empty(); }
  size_t count() const { return ranges_.size() / kRange; }
  size_t MemoryUsage() const { return sizeof(*this) + ranges_.capacity(); }
  uint64_t retired_bytes = 0;  // physical estimate, still charged until rewrite

  // A new proof sees only the rows exposed by the preceding mask. Carry
  // forward its proven ranges when installing the next Version of this file.
  bool UnionWith(const DeltaRetiredExtents& previous) {
    std::string combined;
    size_t a = 0, b = 0;
    while (a < ranges_.size() || b < previous.ranges_.size()) {
      const bool take_new =
          b == previous.ranges_.size() ||
          (a < ranges_.size() &&
           memcmp(ranges_.data() + a, previous.ranges_.data() + b, kPrefix) <= 0);
      size_t& offset = take_new ? a : b;
      const char* range =
          (take_new ? ranges_ : previous.ranges_).data() + offset;
      offset += kRange;
      if (!combined.empty() &&
          memcmp(combined.data() + combined.size() - kPrefix, range, kPrefix) >=
              0) {
        char* last = combined.data() + combined.size() - kPrefix;
        if (memcmp(last, range + kPrefix, kPrefix) < 0) {
          memcpy(last, range + kPrefix, kPrefix);
        }
        continue;
      }
      if (combined.size() + kRange > kMaxRangesBytes) return false;
      combined.append(range, kRange);
    }
    ranges_ = std::move(combined);
    return true;
  }

  std::string Encode() const {
    std::string result(1, char(1));
    PutFixed64(&result, retired_bytes);
    result.append(ranges_);
    return result;
  }
  static bool Decode(const Slice& input,
                     std::shared_ptr<const DeltaRetiredExtents>* result) {
    if (input.size() < 9 + kRange || input[0] != 1 ||
        (input.size() - 9) % kRange != 0 ||
        input.size() - 9 > kMaxRangesBytes) return false;
    auto map = std::make_shared<DeltaRetiredExtents>();
    map->retired_bytes = DecodeFixed64(input.data() + 1);
    map->ranges_.assign(input.data() + 9, input.size() - 9);
    for (size_t n = 0; n < map->ranges_.size(); n += kRange) {
      const char* range = map->ranges_.data() + n;
      if (memcmp(range, range + kPrefix, kPrefix) > 0 ||
          (n != 0 && memcmp(range - kPrefix, range, kPrefix) >= 0)) return false;
    }
    *result = std::move(map);
    return true;
  }

 private:
  std::string ranges_;
};

}  // namespace ROCKSDB_NAMESPACE

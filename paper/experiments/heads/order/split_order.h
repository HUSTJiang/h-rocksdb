#pragma once
// A single most-significant-digit partition followed by a comparison sort
// within each bin. Only the frozen iterator pays for this temporary index.
#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <vector>
#include "rocksdb/slice.h"
#include "port/port.h"

namespace ROCKSDB_NAMESPACE {
namespace split_order {

inline uint64_t SecondWord(const Slice& s) {
  uint64_t word = 0;
  if (s.size() > 8) {
    std::memcpy(&word, s.data() + 8, std::min<size_t>(8, s.size() - 8));
  }
  if (port::kLittleEndian) word = __builtin_bswap64(word);
  return word;
}

// A common first word can include zero padding for short keys. A shorter
// key's next word is then zero, which cannot put it after a matching longer
// prefix. Resolve every tie with the original internal key comparator.
template<class Head, class User, class Less>
void Sort(std::vector<Head>& v, User user, Less less) {
  if (v.size() < 2048) {
    std::sort(v.begin(), v.end(), less);
    return;
  }
  uint64_t diff = 0;
  for (const auto& h : v) diff |= h.prefix ^ v[0].prefix;
  if (!diff) {
    for (auto& h : v) h.prefix = SecondWord(user(h));
    for (const auto& h : v) diff |= h.prefix ^ v[0].prefix;
  }
  if (!diff) {
    std::sort(v.begin(), v.end(), less);
    return;
  }
  unsigned bits = 7;
  while (bits < 12 && (v.size() >> bits) > 24) ++bits;
  // All words agree above the most significant differing bit. Only
  // contiguous bits below that boundary are used for partitioning.
  unsigned shift = 0;
  while ((diff >> bits) != 0) {
    ++shift;
    diff >>= 1;
  }
  const size_t bins = size_t{1} << bits;
  const auto bin = [&](const Head& h) {
    return static_cast<size_t>((h.prefix >> shift) & (bins - 1));
  };
  struct Region { size_t next = 0, end = 0; };
  std::vector<Region> ranges(bins);
  for (const auto& h : v) ++ranges[bin(h)].end;
  size_t offset = 0;
  for (auto& r : ranges) {
    r.next = offset;
    offset += r.end;
    r.end = offset;
  }
  // Within each bin, [begin, next) has already been placed. A swap
  // fills one unplaced slot in the destination even across a cycle.
  size_t begin = 0;
  for (size_t i = 0; i < bins; ++i) {
    auto& r = ranges[i];
    while (r.next != r.end) {
      const size_t j = bin(v[r.next]);
      if (j == i) {
        ++r.next;
      } else {
        std::swap(v[r.next], v[ranges[j].next++]);
      }
    }
    std::sort(v.begin() + begin, v.begin() + r.end, less);
    begin = r.end;
  }
}

}  // namespace split_order
}  // namespace ROCKSDB_NAMESPACE

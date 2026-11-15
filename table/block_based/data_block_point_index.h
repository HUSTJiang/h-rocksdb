// Copyright (c) 2026. Licensed under Apache 2.0 / GPLv2.
#pragma once

#include <cstdint>
#include <string>
#include <vector>

#include "rocksdb/slice.h"
#include "util/coding.h"
#include "util/hash.h"

namespace ROCKSDB_NAMESPACE {

// Builder for a persisted, per-data-block point hash. Each bucket stores the
// exact entry offset and restart index for a user key. A lookup can jump
// straight to the candidate entry instead of binary-searching restarts and
// linearly scanning a restart interval. The full key is always verified by
// the caller.
//
// Slot layout (32 bits):
//   [31:24] 8-bit hash tag
//   [23:16] restart index (0..255)
//   [15:0]  entry offset + 1 (0 means empty)
class DataBlockPointIndexBuilder {
 public:
  void Initialize(double util_ratio) {
    bucket_per_key_ = util_ratio > 0 ? 1.0 / util_ratio : 1.5;
    valid_ = true;
    entries_.clear();
  }

  bool Valid() const { return valid_; }

  void Add(const Slice& user_key, uint32_t offset, uint32_t restart_index) {
    if (!valid_) return;
    if (offset > 0xFFFE || restart_index > 0xFF) {
      valid_ = false;
      return;
    }
    Entry entry;
    entry.hash = GetSliceHash(user_key);
    entry.offset = static_cast<uint16_t>(offset);
    entry.restart = static_cast<uint8_t>(restart_index);
    entries_.push_back(entry);
  }

  size_t EstimateSize() const {
    if (!valid_) return 0;
    uint32_t slots = 2;
    const size_t wanted =
        static_cast<size_t>(entries_.size() * bucket_per_key_) + 1;
    while (slots < wanted && slots < (1u << 14)) slots <<= 1;
    return sizeof(uint16_t) + static_cast<size_t>(slots) * sizeof(uint32_t);
  }

  void Finish(std::string& buffer) {
    uint32_t slots = 2;
    const size_t wanted =
        static_cast<size_t>(entries_.size() * bucket_per_key_) + 1;
    while (slots < wanted && slots < (1u << 14)) slots <<= 1;
    std::vector<uint32_t> table(slots, 0);
    const uint32_t mask = slots - 1;
    for (const Entry& entry : entries_) {
      uint32_t index = entry.hash & mask;
      const uint32_t packed = (static_cast<uint32_t>(entry.hash >> 24) << 24) |
                              (static_cast<uint32_t>(entry.restart) << 16) |
                              (static_cast<uint32_t>(entry.offset) + 1);
      while (table[index] != 0) {
        index = (index + 1) & mask;
      }
      table[index] = packed;
    }
    for (uint32_t value : table) PutFixed32(&buffer, value);
    PutFixed16(&buffer, static_cast<uint16_t>(slots));
  }

  void Reset() { entries_.clear(); }

 private:
  struct Entry {
    uint32_t hash;
    uint16_t offset;
    uint8_t restart;
  };
  double bucket_per_key_ = 1.5;
  bool valid_ = false;
  std::vector<Entry> entries_;
};

class DataBlockPointIndex {
 public:
  void Initialize(const char* data, uint16_t size, uint16_t* map_offset) {
    if (size < sizeof(uint16_t)) return;
    num_slots_ = DecodeFixed16(data + size - sizeof(uint16_t));
    if (num_slots_ == 0 || (num_slots_ & (num_slots_ - 1)) != 0 ||
        static_cast<uint64_t>(num_slots_) * sizeof(uint32_t) +
                sizeof(uint16_t) >
            size) {
      num_slots_ = 0;
      return;
    }
    slots_ = data + size - sizeof(uint16_t) - num_slots_ * sizeof(uint32_t);
    *map_offset = static_cast<uint16_t>(data + size - sizeof(uint16_t) -
                                        num_slots_ * sizeof(uint32_t) - data);
  }

  bool Valid() const { return num_slots_ != 0; }

  // Iterates tag matches. `*cursor` starts at zero for a new lookup and is
  // advanced past each returned candidate. A false return with
  // *cursor == num_slots_ means an empty slot was reached; no later key can
  // match.
  bool Lookup(uint32_t hash, uint32_t* cursor, uint32_t* packed) const {
    if (num_slots_ == 0) return false;
    const uint32_t mask = num_slots_ - 1;
    const uint8_t tag = static_cast<uint8_t>(hash >> 24);
    for (uint32_t probe = *cursor; probe < num_slots_; ++probe) {
      const uint32_t index = (hash + probe) & mask;
      const uint32_t value = DecodeFixed32(slots_ + index * sizeof(uint32_t));
      if (value == 0) {
        *cursor = num_slots_;
        return false;
      }
      if (static_cast<uint8_t>(value >> 24) == tag) {
        *packed = value;
        *cursor = probe + 1;
        return true;
      }
    }
    *cursor = num_slots_;
    return false;
  }

 private:
  uint16_t num_slots_ = 0;
  const char* slots_ = nullptr;
};

}  // namespace ROCKSDB_NAMESPACE

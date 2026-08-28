// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
// This source code is licensed under both the GPLv2 (found in the
// COPYING file in the root directory) and Apache 2.0 License
// (found in the LICENSE.Apache file in the root directory).
//
// Immutable tag storage layouts (docs/hash_slab.md section 7.3):
//   * PackedTagArray: 12-bit tags densely packed into 64-bit words with
//     cross-word accessor support.
//   * AlignedTagArray: one uint16_t per tag using the full 16 bits.

#pragma once

#include "rocksdb/rocksdb_namespace.h"

#include <cstring>
#include <cstdint>
#include <vector>

#include "table/epoch_slab/slab_types.h"

namespace ROCKSDB_NAMESPACE {
namespace epoch {

class TagArray {
 public:
  virtual ~TagArray() = default;
  virtual uint16_t Get(size_t slot) const = 0;
  virtual void Set(size_t slot, uint16_t tag) = 0;
  virtual size_t Slots() const = 0;
  virtual size_t Bytes() const = 0;
  virtual SlabTagMode Mode() const = 0;
  virtual const void* RawData() const = 0;
};

class PackedTagArray final : public TagArray {
 public:
  explicit PackedTagArray(size_t slots) : slots_(slots) {
    // 12 bits per tag.
    words_.assign((slots * 12 + 63) / 64, 0);
  }

  uint16_t Get(size_t slot) const override {
    assert(slot < slots_);
    const size_t bit = slot * 12;
    const size_t word = bit >> 6;
    const uint32_t off = static_cast<uint32_t>(bit & 63);
    uint64_t w = words_[word];
    if (off + 12 <= 64) {
      return static_cast<uint16_t>((w >> off) & 0xFFFull);
    }
    // Cross-word read (last word may be absent if the tag fits exactly).
    uint64_t next = word + 1 < words_.size() ? words_[word + 1] : 0;
    const uint32_t low_bits = 64 - off;
    uint64_t v = (w >> off) | (next << low_bits);
    return static_cast<uint16_t>(v & 0xFFFull);
  }

  void Set(size_t slot, uint16_t tag) override {
    assert(slot < slots_);
    assert(tag < (1 << 12));
    const size_t bit = slot * 12;
    const size_t word = bit >> 6;
    const uint32_t off = static_cast<uint32_t>(bit & 63);
    words_[word] |= (static_cast<uint64_t>(tag) & 0xFFFull) << off;
    if (off + 12 > 64 && word + 1 < words_.size()) {
      const uint32_t low_bits = 64 - off;
      words_[word + 1] |=
          (static_cast<uint64_t>(tag) & 0xFFFull) >> low_bits;
    }
  }

  size_t Slots() const override { return slots_; }
  size_t Bytes() const override { return words_.size() * sizeof(uint64_t); }
  SlabTagMode Mode() const override { return SlabTagMode::kPacked12; }
  const void* RawData() const override { return words_.data(); }
  uint64_t* MutableWords() { return words_.data(); }

 private:
  size_t slots_;
  std::vector<uint64_t> words_;
};

class AlignedTagArray final : public TagArray {
 public:
  explicit AlignedTagArray(size_t slots) : tags_(slots, 0) {}

  uint16_t Get(size_t slot) const override {
    assert(slot < tags_.size());
    return tags_[slot];
  }
  void Set(size_t slot, uint16_t tag) override {
    assert(slot < tags_.size());
    tags_[slot] = tag;
  }
  size_t Slots() const override { return tags_.size(); }
  size_t Bytes() const override { return tags_.size() * sizeof(uint16_t); }
  SlabTagMode Mode() const override { return SlabTagMode::kAligned16; }
  const void* RawData() const override { return tags_.data(); }
  uint16_t* MutableTags() { return tags_.data(); }

 private:
  std::vector<uint16_t> tags_;
};

inline std::unique_ptr<TagArray> CreateTagArray(size_t slots,
                                                SlabTagMode mode) {
  if (mode == SlabTagMode::kPacked12) {
    return std::make_unique<PackedTagArray>(slots);
  }
  return std::make_unique<AlignedTagArray>(slots);
}

}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE

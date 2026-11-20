// Copyright (c) 2026. Licensed under Apache 2.0 / GPLv2.
#pragma once

#include <array>
#include <cstring>
#include <vector>

#include "db/dbformat.h"
#include "util/coding.h"

namespace ROCKSDB_NAMESPACE {

// Optional proof input for ordinary Delta DATA. Each run lists observed keys,
// including their on-disk sequence. A gap or version change ends the run.
class DeltaDataDirectory {
 public:
  static constexpr char kProperty[] = "rocksdb.delta.data.directory.v1";

  struct Run {
    std::array<char, 28> first_key;
    uint32_t count;
    SequenceNumber sequence;

    Slice FirstKey() const { return Slice(first_key.data(), first_key.size()); }

    static uint32_t Offset(const char* key) {
      uint32_t offset = 0;
      for (size_t i = 16; i < 20; ++i) {
        offset = (offset << 8) | uint8_t(key[i]);
      }
      return offset;
    }
    uint32_t FirstOffset() const { return Offset(first_key.data()); }

    std::array<char, 28> KeyAt(uint32_t offset) const {
      auto key = first_key;
      for (unsigned i = 0; i != 4; ++i) {
        key[16 + i] = char(offset >> (24 - 8 * i));
      }
      return key;
    }
  };

  void Add(const Slice& key, ValueType type) {
    if (incomplete_) return;
    if (type != kTypeValue || key.size() != 36) {
      incomplete_ = true;
      runs_.clear();
      return;
    }
    const SequenceNumber sequence = DecodeFixed64(key.data() + 28) >> 8;
    if (!runs_.empty()) {
      Run& prev = runs_.back();
      if (prev.sequence == sequence && prev.count != UINT32_MAX &&
          uint64_t(prev.FirstOffset()) + prev.count ==
              Run::Offset(key.data()) &&
          memcmp(prev.first_key.data(), key.data(), 16) == 0 &&
          memcmp(prev.first_key.data() + 20, key.data() + 20, 8) == 0) {
        ++prev.count;
        ++entries_;
        return;
      }
    }
    if (runs_.size() == kMaxRuns) {
      incomplete_ = true;
      runs_.clear();
      return;
    }
    Run run;
    memcpy(run.first_key.data(), key.data(), run.first_key.size());
    run.count = 1;
    run.sequence = sequence;
    runs_.push_back(run);
    ++entries_;
  }

  bool Encode(uint64_t expected_entries, std::string* result) const {
    if (incomplete_ || runs_.empty() || entries_ != expected_entries) {
      return false;
    }
    for (const auto& run : runs_) {
      result->append(run.first_key.data(), run.first_key.size());
      PutVarint32Varint64(result, run.count, run.sequence);
    }
    return true;
  }

  static bool Decode(Slice encoded, uint64_t expected_entries,
                     SequenceNumber smallest_sequence,
                     SequenceNumber largest_sequence, const Slice& smallest,
                     const Slice& largest, std::vector<Run>* runs) {
    uint64_t entries = 0;
    std::array<char, 28> last_key;
    SequenceNumber last_sequence = 0;
    while (!encoded.empty()) {
      if (encoded.size() < last_key.size() || runs->size() == kMaxRuns) {
        return false;
      }
      Run run;
      memcpy(run.first_key.data(), encoded.data(), run.first_key.size());
      encoded.remove_prefix(run.first_key.size());
      if (!GetVarint32(&encoded, &run.count) || run.count == 0 ||
          !GetVarint64(&encoded, &run.sequence) ||
          run.sequence < smallest_sequence || run.sequence > largest_sequence ||
          uint64_t(run.FirstOffset()) + run.count - 1 > UINT32_MAX) {
        return false;
      }
      if (runs->empty()) {
        if (run.FirstKey() != smallest) return false;
      } else {
        const int order =
            Slice(last_key.data(), last_key.size()).compare(run.FirstKey());
        if (order > 0 || (order == 0 && last_sequence <= run.sequence)) {
          return false;
        }
      }
      last_key = run.KeyAt(run.FirstOffset() + (run.count - 1));
      last_sequence = run.sequence;
      entries += run.count;
      runs->push_back(run);
    }
    return !runs->empty() && entries == expected_entries &&
           Slice(last_key.data(), last_key.size()) == largest;
  }

 private:
  static constexpr size_t kMaxRuns = 1024;
  std::vector<Run> runs_;
  uint64_t entries_ = 0;
  bool incomplete_ = false;
};

}  // namespace ROCKSDB_NAMESPACE

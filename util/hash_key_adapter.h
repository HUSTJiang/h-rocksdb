#pragma once

#include <cassert>
#include <cstdint>
#include <string>
#include <vector>

#include "rocksdb/slice.h"
#include "util/hash.h"
#include "util/hash_tree_routing.h"

namespace ROCKSDB_NAMESPACE {

class HashKeyAdapter {
 public:
  static constexpr size_t kPrefixLen = 4;

  struct FlushPartitionRange {
    FlushPartitionRange() {
      start_user_key.reserve(kPrefixLen);
      limit_user_key.reserve(kPrefixLen);
    }

    uint64_t file_number = 0;
    std::string start_user_key;  // inclusive
    std::string limit_user_key;  // exclusive
  };

  static uint32_t GetHashValue(const Slice& user_key) {
    return BloomHash(user_key);
  }

  static uint32_t ExtractHashValue(const Slice& stored_user_key) {
    assert(stored_user_key.size() >= kPrefixLen);
    return DecodePrefix(stored_user_key.data());
  }

  // Use this at boundaries that receive keys from a caller or from an
  // on-disk iterator. Those paths must report malformed physical keys instead
  // of turning a bad prefix into a process abort through ExtractHashValue().
  static bool TryExtractHashValue(const Slice& stored_user_key,
                                  uint32_t* hash_value) {
    if (hash_value == nullptr || stored_user_key.size() < kPrefixLen) {
      return false;
    }
    *hash_value = DecodePrefix(stored_user_key.data());
    return true;
  }

  static bool IsValidStoredUserKey(const Slice& stored_user_key) {
    uint32_t stored_hash = 0;
    if (!TryExtractHashValue(stored_user_key, &stored_hash)) {
      return false;
    }
    return stored_hash ==
           GetHashValue(Slice(stored_user_key.data() + kPrefixLen,
                              stored_user_key.size() - kPrefixLen));
  }

  static Slice StripStoredUserKey(const Slice& stored_user_key) {
    assert(stored_user_key.size() >= kPrefixLen);
    return {stored_user_key.data() + kPrefixLen,
            stored_user_key.size() - kPrefixLen};
  }

  static void MakeStoredUserKey(std::string* out, const Slice& user_key) {
    out->clear();
    out->reserve(kPrefixLen + user_key.size());
    AppendPrefix(out, GetHashValue(user_key));
    out->append(user_key.data(), user_key.size());
  }

  // Keep the original 32-bit hash intact. Hash-route Cuckoo filters encode a
  // reversible permutation of this value into (tag, bucket-edge), making the
  // route identity exact without storing another per-key hash in the slot.
  static uint64_t MakeFilterKey(const uint32_t hash_value) {
    return static_cast<uint64_t>(hash_value);
  }

  static std::vector<FlushPartitionRange> ComputePartitionRanges(
      const uint32_t fanout) {
    if (fanout == 0) {
      return {};
    }
    assert(HashTreeRouting::IsValidFanout(fanout));

    std::vector<FlushPartitionRange> ranges;

    const auto shift = 32 - FloorLog2(fanout);
    ranges.resize(fanout);

    for (uint32_t bucket = 0; bucket < fanout; ++bucket) {
      auto& range = ranges[bucket];
      AppendPrefix(&range.start_user_key, bucket << shift);
      if (bucket + 1 < fanout) {
        AppendPrefix(&range.limit_user_key, (bucket + 1) << shift);
      }
    }

    return ranges;
  }

 private:
  static void AppendPrefix(std::string* out, const uint32_t hash_value) {
    out->push_back(static_cast<char>((hash_value >> 24) & 0xff));
    out->push_back(static_cast<char>((hash_value >> 16) & 0xff));
    out->push_back(static_cast<char>((hash_value >> 8) & 0xff));
    out->push_back(static_cast<char>(hash_value & 0xff));
  }

  static uint32_t DecodePrefix(const char* buf) {
    const auto* p = reinterpret_cast<const uint8_t*>(buf);
    return (static_cast<uint32_t>(p[0]) << 24) |
           (static_cast<uint32_t>(p[1]) << 16) |
           (static_cast<uint32_t>(p[2]) << 8) | static_cast<uint32_t>(p[3]);
  }
};

}  // namespace ROCKSDB_NAMESPACE

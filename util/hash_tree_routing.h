#pragma once

#include <cassert>
#include <cstdint>
#include "util/math.h"

namespace ROCKSDB_NAMESPACE {

class HashTreeRouting {
 public:
  static constexpr uint32_t kPartitionLevelBits = 4;
  static constexpr uint32_t kPartitionBucketBits = 28;

  static bool IsValidFanout(const uint32_t fanout) {
    return fanout > 1 && (fanout & (fanout - 1)) == 0;
  }

  static uint32_t GlobalPartitionIndex(const uint32_t fanout,
                                       const uint32_t level,
                                       const uint32_t hash_value) {
    const auto bits = BitsPerLevel(fanout) * (level + 1);
    assert(bits <= kPartitionBucketBits);
    const uint32_t bucket_index = hash_value >> (32 - bits);
    return EncodePartitionId(level, bucket_index);
  }

  static uint32_t PartitionLevel(const uint32_t partition_id) {
    return partition_id >> kPartitionBucketBits;
  }

  static uint32_t PartitionBucketIndex(const uint32_t partition_id) {
    return partition_id & ((1u << kPartitionBucketBits) - 1);
  }

  static uint32_t EncodePartitionId(const uint32_t level,
                                    const uint32_t bucket_index) {
    assert(level < (1u << kPartitionLevelBits));
    assert(bucket_index < (1u << kPartitionBucketBits));
    return (level << kPartitionBucketBits) | bucket_index;
  }

  static uint32_t ProjectPartitionIdToLevel(const uint32_t fanout,
                                            const uint32_t partition_id,
                                            const uint32_t target_level) {
    const uint32_t current_level = PartitionLevel(partition_id);
    assert(target_level <= current_level);
    if (target_level == current_level) {
      return partition_id;
    }

    const auto current_bits = BitsPerLevel(fanout) * (current_level + 1);
    const auto target_bits = BitsPerLevel(fanout) * (target_level + 1);
    const uint32_t bucket_index =
        PartitionBucketIndex(partition_id) >> (current_bits - target_bits);
    return EncodePartitionId(target_level, bucket_index);
  }

 private:
  static uint32_t BitsPerLevel(const uint32_t fanout) {
    assert(IsValidFanout(fanout));
    return FloorLog2(fanout);
  }
};

}  // namespace ROCKSDB_NAMESPACE

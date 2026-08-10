#include "util/hash_tree_routing.h"

#include <cstdint>

#include "test_util/testharness.h"

namespace ROCKSDB_NAMESPACE {
namespace {

void AssertGlobalPartitionIndexMatchesLeadingBits(const uint32_t fanout,
                                                  const uint32_t level) {
  const auto bits = FloorLog2(fanout) * (level + 1);
  const uint32_t bucket_count = 1u << bits;
  for (uint32_t bucket = 0; bucket < bucket_count; ++bucket) {
    const uint32_t hash_value = bucket << (32 - bits);
    const uint32_t partition_id =
        HashTreeRouting::GlobalPartitionIndex(fanout, level, hash_value);
    ASSERT_EQ(HashTreeRouting::PartitionLevel(partition_id), level);
    ASSERT_EQ(HashTreeRouting::PartitionBucketIndex(partition_id), bucket);
  }
}

}  // namespace

TEST(HashTreeRoutingTest, EncodesAndDecodesPartitionIds) {
  const uint32_t partition_id =
      HashTreeRouting::EncodePartitionId(3, 0x00ABCDEFu);
  ASSERT_EQ(HashTreeRouting::PartitionLevel(partition_id), 3u);
  ASSERT_EQ(HashTreeRouting::PartitionBucketIndex(partition_id), 0x00ABCDEFu);
}

TEST(HashTreeRoutingTest, GlobalPartitionIndexUsesLeadingHashBits) {
  AssertGlobalPartitionIndexMatchesLeadingBits(2, 0);
  AssertGlobalPartitionIndexMatchesLeadingBits(4, 0);
  AssertGlobalPartitionIndexMatchesLeadingBits(4, 1);
  AssertGlobalPartitionIndexMatchesLeadingBits(8, 1);
  AssertGlobalPartitionIndexMatchesLeadingBits(16, 0);
}

TEST(HashTreeRoutingTest, HigherLevelsPreserveParentBuckets) {
  for (uint32_t fanout : {2u, 4u, 8u}) {
    for (uint32_t h = 0; h < 256; ++h) {
      const uint32_t hash_value = h << 24;
      const uint32_t level0_partition =
          HashTreeRouting::GlobalPartitionIndex(fanout, 0, hash_value);
      const uint32_t level1_partition =
          HashTreeRouting::GlobalPartitionIndex(fanout, 1, hash_value);
      ASSERT_EQ(HashTreeRouting::PartitionBucketIndex(level1_partition) / fanout,
                HashTreeRouting::PartitionBucketIndex(level0_partition))
          << "fanout=" << fanout << " hash=0x" << std::hex << hash_value;
    }
  }
}

TEST(HashTreeRoutingTest, ProjectPartitionIdToLevelKeepsHierarchy) {
  constexpr uint32_t fanout = 8;
  constexpr uint32_t hash_value = 0xABCDEF01u;

  const uint32_t level4_partition =
      HashTreeRouting::GlobalPartitionIndex(fanout, 4, hash_value);

  ASSERT_EQ(HashTreeRouting::ProjectPartitionIdToLevel(fanout,
                                                       level4_partition, 4),
            level4_partition);
  ASSERT_EQ(HashTreeRouting::ProjectPartitionIdToLevel(fanout,
                                                       level4_partition, 2),
            HashTreeRouting::GlobalPartitionIndex(fanout, 2, hash_value));
}

TEST(HashTreeRoutingTest, CheckedRoutingRejectsInvalidGeometry) {
  uint32_t partition_id = 0;
  ASSERT_FALSE(HashTreeRouting::TryGlobalPartitionIndex(
      /*fanout=*/4, /*level=*/15, /*hash=*/0, &partition_id));
  ASSERT_FALSE(HashTreeRouting::TryGlobalPartitionIndex(
      /*fanout=*/4, /*level=*/0, /*hash=*/0, nullptr));
  ASSERT_FALSE(HashTreeRouting::IsValidLayout(/*fanout=*/4,
                                              /*num_levels=*/1));
  ASSERT_TRUE(HashTreeRouting::IsValidLayout(/*fanout=*/4,
                                             /*num_levels=*/8));
}

}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}

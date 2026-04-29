#include "util/hash_key_adapter.h"

#include <cstdint>
#include <string>

#include "test_util/testharness.h"

namespace ROCKSDB_NAMESPACE {
namespace {

void AssertPartitionRangesCoverHashSpace(const uint32_t fanout) {
  const auto ranges = HashKeyAdapter::ComputePartitionRanges(fanout);
  ASSERT_EQ(ranges.size(), static_cast<size_t>(fanout));

  const uint32_t shift = 32 - FloorLog2(fanout);
  for (uint32_t bucket = 0; bucket < fanout; ++bucket) {
    const auto& range = ranges[bucket];
    ASSERT_EQ(range.file_number, 0u);
    ASSERT_EQ(HashKeyAdapter::ExtractHashValue(Slice(range.start_user_key)),
              bucket << shift);

    if (bucket + 1 < fanout) {
      ASSERT_EQ(range.limit_user_key, ranges[bucket + 1].start_user_key);
      ASSERT_EQ(HashKeyAdapter::ExtractHashValue(Slice(range.limit_user_key)),
                (bucket + 1) << shift);
    } else {
      ASSERT_TRUE(range.limit_user_key.empty());
    }
  }
}

uint32_t Level0BucketForHash(const uint32_t fanout, const uint32_t hash_value) {
  return HashTreeRouting::PartitionBucketIndex(
      HashTreeRouting::GlobalPartitionIndex(fanout, 0, hash_value));
}

}  // namespace

TEST(HashKeyAdapterTest, StoredUserKeyEncodesHashAndPayload) {
  std::string stored_key;
  const Slice user_key("adapter-key");

  HashKeyAdapter::MakeStoredUserKey(&stored_key, user_key);

  ASSERT_EQ(stored_key.size(), HashKeyAdapter::kPrefixLen + user_key.size());
  ASSERT_EQ(HashKeyAdapter::StripStoredUserKey(Slice(stored_key)).ToString(),
            user_key.ToString());
  ASSERT_EQ(HashKeyAdapter::ExtractHashValue(Slice(stored_key)),
            HashKeyAdapter::GetHashValue(user_key));
}

TEST(HashKeyAdapterTest, HashValuesAreDeterministic) {
  const Slice key1("test_key_1");
  const Slice key2("test_key_2");
  const Slice key1_dup("test_key_1");

  const uint32_t h1 = HashKeyAdapter::GetHashValue(key1);
  const uint32_t h2 = HashKeyAdapter::GetHashValue(key2);
  const uint32_t h1_dup = HashKeyAdapter::GetHashValue(key1_dup);

  ASSERT_EQ(h1, h1_dup);
  ASSERT_NE(h1, h2);
}

TEST(HashKeyAdapterTest, FilterKeysAreDeterministicAndDistinct) {
  const uint64_t filter_key = HashKeyAdapter::MakeFilterKey(0x12345678u);

  ASSERT_EQ(filter_key, HashKeyAdapter::MakeFilterKey(0x12345678u));
  ASSERT_NE(filter_key, HashKeyAdapter::MakeFilterKey(0x12345679u));
}

TEST(HashKeyAdapterTest, PartitionRangesCoverHashSpace) {
  for (uint32_t fanout : {2u, 4u, 8u, 16u}) {
    AssertPartitionRangesCoverHashSpace(fanout);
  }
}

TEST(HashKeyAdapterTest, PartitionRangesMatchLevelZeroRouting) {
  for (uint32_t fanout : {2u, 4u, 8u, 16u}) {
    const auto ranges = HashKeyAdapter::ComputePartitionRanges(fanout);
    ASSERT_EQ(ranges.size(), static_cast<size_t>(fanout));

    for (uint32_t bucket = 0; bucket < fanout; ++bucket) {
      const uint32_t start_hash =
          HashKeyAdapter::ExtractHashValue(Slice(ranges[bucket].start_user_key));
      ASSERT_EQ(Level0BucketForHash(fanout, start_hash), bucket);

      if (bucket + 1 < fanout) {
        const uint32_t limit_hash = HashKeyAdapter::ExtractHashValue(
            Slice(ranges[bucket].limit_user_key));
        ASSERT_EQ(Level0BucketForHash(fanout, limit_hash - 1), bucket);
        ASSERT_EQ(Level0BucketForHash(fanout, limit_hash), bucket + 1);
      }
    }
  }
}

}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}

#include <cstring>
#include <string>

#include "delta/delta_cuid_collector.h"
#include "delta/delta_key.h"
#include "port/stack_trace.h"
#include "test_util/testharness.h"

namespace ROCKSDB_NAMESPACE {
namespace {

void AppendBigEndian32(std::string* dst, uint32_t value) {
  for (int shift = 24; shift >= 0; shift -= 8) {
    dst->push_back(static_cast<char>((value >> shift) & 0xff));
  }
}

void AppendBigEndian64(std::string* dst, uint64_t value) {
  for (int shift = 56; shift >= 0; shift -= 8) {
    dst->push_back(static_cast<char>((value >> shift) & 0xff));
  }
}

std::string MakeDeltaKey(uint32_t dbid, uint32_t tableid, uint64_t cuid,
                         uint32_t rowid, uint64_t udseq) {
  std::string key;
  key.reserve(kDeltaBinaryKeySize);
  AppendBigEndian32(&key, dbid);
  AppendBigEndian32(&key, tableid);
  AppendBigEndian64(&key, cuid);
  AppendBigEndian32(&key, rowid);
  AppendBigEndian64(&key, udseq);
  return key;
}

TEST(DeltaCUIDCollectorTest, SameCuidKeepsMinimumSequenceNumber) {
  DeltaCUIDCollector collector;
  UserCollectedProperties properties;

  ASSERT_OK(collector.AddUserKey(MakeDeltaKey(1, 1, 9, 1, 1), "v",
                                 kEntryPut, 200, 0));
  ASSERT_OK(collector.AddUserKey(MakeDeltaKey(1, 1, 9, 2, 1), "v",
                                 kEntryPut, 80, 0));
  ASSERT_OK(collector.AddUserKey(MakeDeltaKey(1, 1, 9, 3, 1), "v",
                                 kEntryDelete, 120, 0));
  ASSERT_OK(collector.Finish(&properties));

  const auto refs =
      DeserializeGDCTSSTFileRefs(properties.at(kGDCTCUIDsPropertyKey));
  ASSERT_EQ(refs.size(), 1U);
  EXPECT_EQ(refs[0].key.cuid, 9U);
  EXPECT_EQ(refs[0].min_seq, 80U);
}

TEST(DeltaCUIDCollectorTest, MultipleCuidsRoundTripInSortedOrder) {
  DeltaCUIDCollector collector;
  UserCollectedProperties properties;

  ASSERT_OK(collector.AddUserKey(MakeDeltaKey(1, 1, 30, 1, 1), "v",
                                 kEntryPut, 300, 0));
  ASSERT_OK(collector.AddUserKey(MakeDeltaKey(1, 1, 10, 1, 1), "v",
                                 kEntryPut, 100, 0));
  ASSERT_OK(collector.AddUserKey(MakeDeltaKey(1, 1, 20, 1, 1), "v",
                                 kEntryPut, 200, 0));
  ASSERT_OK(collector.AddUserKey(MakeDeltaKey(1, 1, 20, 2, 1), "v",
                                 kEntryPut, 150, 0));
  ASSERT_OK(collector.Finish(&properties));

  const auto refs =
      DeserializeGDCTSSTFileRefs(properties.at(kGDCTCUIDsPropertyKey));
  ASSERT_EQ(refs.size(), 3U);
  EXPECT_EQ(refs[0].key.cuid, 10U);
  EXPECT_EQ(refs[0].min_seq, 100U);
  EXPECT_EQ(refs[1].key.cuid, 20U);
  EXPECT_EQ(refs[1].min_seq, 150U);
  EXPECT_EQ(refs[2].key.cuid, 30U);
  EXPECT_EQ(refs[2].min_seq, 300U);
}

TEST(DeltaCUIDCollectorTest, EmptyAndInvalidKeysProduceEmptyDecodedRefs) {
  DeltaCUIDCollector collector;
  UserCollectedProperties properties;

  ASSERT_OK(collector.AddUserKey("not-a-delta-key", "v", kEntryPut, 77, 0));
  ASSERT_OK(collector.Finish(&properties));

  const auto refs =
      DeserializeGDCTSSTFileRefs(properties.at(kGDCTCUIDsPropertyKey));
  EXPECT_TRUE(refs.empty());
}

TEST(DeltaCUIDCollectorTest, DeserializeRejectsMalformedBlobs) {
  EXPECT_TRUE(DeserializeGDCTSSTFileRefs("").empty());

  std::string truncated(sizeof(uint32_t), '\0');
  EXPECT_TRUE(DeserializeGDCTSSTFileRefs(truncated).empty());

  std::string wrong_count(sizeof(uint32_t) + sizeof(uint64_t), '\0');
  uint32_t count = 1;
  memcpy(&wrong_count[0], &count, sizeof(count));
  EXPECT_TRUE(DeserializeGDCTSSTFileRefs(wrong_count).empty());
}

TEST(DeltaCUIDCollectorTest, NamespaceSummarySeparatesEqualCuidsAcrossTables) {
  DeltaCUIDCollector collector;
  UserCollectedProperties properties;
  const auto first = MakeDeltaKey(1, 2, 9, 1, 1);
  const auto second = MakeDeltaKey(1, 3, 9, 1, 1);
  const auto third = MakeDeltaKey(2, 2, 9, 1, 1);
  ASSERT_OK(collector.AddUserKey(first, "v", kEntryPut, 80, 0));
  ASSERT_OK(collector.AddUserKey(first, "v", kEntryPut, 90, 0));
  ASSERT_OK(
      collector.AddUserKey(first.substr(0, 16), "invalid", kEntryPut, 1, 0));
  ASSERT_OK(collector.AddUserKey(second, "v", kEntryPut, 10, 0));
  ASSERT_OK(collector.AddUserKey(third, "v", kEntryPut, 30, 0));
  ASSERT_OK(collector.Finish(&properties));
  const auto encoded = properties.at(kGDCTNamespacesPropertyKey);
  GDCTNamespaceSequences namespaces;
  ASSERT_OK(DecodeGDCTNamespaceSequences(encoded, &namespaces));
  ASSERT_EQ(namespaces.size(), 3U);
  EXPECT_EQ(namespaces.at(first.substr(0, 16)), 80U);
  EXPECT_EQ(namespaces.at(second.substr(0, 16)), 10U);
  EXPECT_EQ(namespaces.at(third.substr(0, 16)), 30U);
  EXPECT_TRUE(DecodeGDCTNamespaceSequences(
                  encoded.substr(0, encoded.size() - 1), &namespaces)
                  .IsCorruption());
  EXPECT_TRUE(DecodeGDCTNamespaceSequences(encoded + "x", &namespaces)
                  .IsCorruption());
}

TEST(DeltaCUIDCollectorTest, BinaryKeyPrefixUsesFixedFieldLayout) {
  const std::string key = MakeDeltaKey(7, 11, 13, 17, 19);
  uint32_t dbid = 0;
  uint32_t relid = 0;
  uint64_t cuid = 0;
  ASSERT_TRUE(TryParseDeltaBinaryKeyPrefix(key, &dbid, &relid, &cuid));
  EXPECT_EQ(dbid, 7U);
  EXPECT_EQ(relid, 11U);
  EXPECT_EQ(cuid, 13U);
  EXPECT_FALSE(TryParseDeltaBinaryKeyPrefix(key.substr(0, key.size() - 1),
                                             &dbid, &relid, &cuid));
}

}  // namespace
}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ROCKSDB_NAMESPACE::port::InstallStackTraceHandler();
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}

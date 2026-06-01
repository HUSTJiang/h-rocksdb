#include "util/kse_helper.h"

#include <cstdint>
#include <vector>

#include "test_util/testharness.h"

namespace ROCKSDB_NAMESPACE {

class KSEHelperTest : public testing::Test {};

TEST_F(KSEHelperTest, OneRoundMatchesFanoutPower) {
  EXPECT_EQ(KSEHelper::OneRound(2, 3), 8u);
  EXPECT_EQ(KSEHelper::OneRound(4, 3), 64u);
}

TEST_F(KSEHelperTest, ComputeEpochCases) {
  struct TestCase {
    uint32_t fanout;
    int num_hash_levels;
    std::vector<uint32_t> counts;
    uint16_t expected_epoch;
  };

  const std::vector<TestCase> cases = {
      {4, 3, {3, 2, 1}, 27u},
      {4, 3, {0, 0, 0}, 0u},
      {4, 3, {5, 0, 0}, 5u},
      {4, 3, {0, 0, 4375},
       static_cast<uint16_t>((4375u * 16u) & 0xFFFF)},
  };

  for (const auto& test_case : cases) {
    EXPECT_EQ(KSEHelper::ComputeEpoch(test_case.fanout, test_case.num_hash_levels,
                                      test_case.counts),
              test_case.expected_epoch);
  }
}

TEST_F(KSEHelperTest, LocateWeightedDeltaCases) {
  const std::vector<uint32_t> counts = {3, 2, 1};
  const uint16_t current_epoch = KSEHelper::ComputeEpoch(4, 3, counts);

  struct TestCase {
    uint16_t delta;
    int expected_level;
    uint32_t expected_sst_index;
    bool expected_is_bottom;
  };

  const std::vector<TestCase> cases = {
      {0, 0, 2u, false},
      {1, 0, 2u, false},
      {3, 0, 0u, false},
      {4, 1, 1u, false},
      {11, 1, 0u, false},
      {12, 2, 0u, false},
      {27, 2, 0u, false},
      {28, 3, 0u, true},
  };

  for (const auto& test_case : cases) {
    const KSE kse =
        KSEHelper::Encode(static_cast<uint16_t>(current_epoch - test_case.delta));
    const auto loc = KSEHelper::Locate(4, 3, kse, current_epoch, counts);
    EXPECT_EQ(loc.level, test_case.expected_level);
    EXPECT_EQ(loc.sst_index, test_case.expected_sst_index);
    EXPECT_EQ(loc.is_bottom, test_case.expected_is_bottom);
  }
}

TEST_F(KSEHelperTest, LocateWraparoundAndBottomTransitionCases) {
  {
    const std::vector<uint32_t> counts = {3, 2, 1};
    const auto loc = KSEHelper::Locate(
        4, 3, KSEHelper::Encode(static_cast<uint16_t>(65534)),
        /*current_epoch=*/5, counts);
    EXPECT_EQ(loc.level, 1);
    EXPECT_EQ(loc.sst_index, 1u);
    EXPECT_FALSE(loc.is_bottom);
  }

  {
    const std::vector<uint32_t> counts = {2, 1, 1};
    const auto loc = KSEHelper::Locate(
        2, 3, KSEHelper::Encode(static_cast<uint16_t>(0xFFFF)),
        /*current_epoch=*/2, counts);
    EXPECT_EQ(loc.level, 1);
    EXPECT_EQ(loc.sst_index, 0u);
    EXPECT_FALSE(loc.is_bottom);
  }

  {
    const std::vector<uint32_t> counts = {1, 1, 1};
    const uint16_t epoch = KSEHelper::ComputeEpoch(2, 3, counts);
    const auto loc =
        KSEHelper::Locate(2, 3, KSEHelper::Encode(epoch - 7), epoch, counts);
    EXPECT_EQ(loc.level, 2);
    EXPECT_EQ(loc.sst_index, 0u);
    EXPECT_FALSE(loc.is_bottom);
  }

  {
    const std::vector<uint32_t> counts_after = {1, 1, 0};
    const uint16_t epoch_after = KSEHelper::ComputeEpoch(2, 3, counts_after);
    const auto loc = KSEHelper::Locate(2, 3, KSEHelper::Encode(epoch_after - 4),
                                       epoch_after, counts_after);
    EXPECT_TRUE(loc.is_bottom);
  }

  {
    const std::vector<uint32_t> counts_before = {1, 1, 2};
    const uint16_t epoch_before = KSEHelper::ComputeEpoch(2, 3, counts_before);
    const KSE kse_l1 = KSEHelper::Encode(static_cast<uint16_t>(9));
    auto loc = KSEHelper::Locate(2, 3, kse_l1, epoch_before, counts_before);
    EXPECT_EQ(loc.level, 1);
    EXPECT_EQ(loc.sst_index, 0u);
    EXPECT_FALSE(loc.is_bottom);

    const std::vector<uint32_t> counts_after = {1, 1, 0};
    const uint16_t epoch_after = KSEHelper::ComputeEpoch(2, 3, counts_after);
    loc = KSEHelper::Locate(2, 3, kse_l1, epoch_after, counts_after);
    EXPECT_EQ(loc.level, 1);
    EXPECT_EQ(loc.sst_index, 0u);
    EXPECT_FALSE(loc.is_bottom);

    loc = KSEHelper::Locate(2, 3, KSEHelper::Encode(static_cast<uint16_t>(3)),
                            epoch_after, counts_after);
    EXPECT_EQ(loc.level, 0);
    EXPECT_EQ(loc.sst_index, 0u);
    EXPECT_FALSE(loc.is_bottom);
  }
}

TEST_F(KSEHelperTest, LocateL0SstIndexUsesOldestBasedOffsets) {
  const std::vector<uint32_t> counts = {4, 0, 0};
  const uint16_t current_epoch = KSEHelper::ComputeEpoch(4, 3, counts);

  struct TestCase {
    uint16_t delta;
    uint32_t expected_sst_index;
  };

  const std::vector<TestCase> cases = {
      {0, 3u},
      {1, 3u},
      {2, 2u},
      {3, 1u},
      {4, 0u},
  };

  for (const auto& test_case : cases) {
    const auto loc = KSEHelper::Locate(
        4, 3, KSEHelper::Encode(static_cast<uint16_t>(current_epoch - test_case.delta)),
        current_epoch, counts);
    EXPECT_EQ(loc.level, 0);
    EXPECT_EQ(loc.sst_index, test_case.expected_sst_index);
    EXPECT_FALSE(loc.is_bottom);
  }
}

TEST_F(KSEHelperTest, LocateDeltaZeroWithEmptyL0FallsBackToIndexZero) {
  const std::vector<uint32_t> counts = {0, 2, 1};
  const uint16_t epoch = KSEHelper::ComputeEpoch(4, 3, counts);
  const auto loc = KSEHelper::Locate(4, 3, KSEHelper::Encode(epoch), epoch,
                                     counts);
  EXPECT_EQ(loc.level, 0);
  EXPECT_EQ(loc.sst_index, 0u);
  EXPECT_FALSE(loc.is_bottom);
}

}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ROCKSDB_NAMESPACE::port::InstallStackTraceHandler();
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}

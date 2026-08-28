// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
// This source code is licensed under both the GPLv2 (found in the
// COPYING file in the root directory) and Apache 2.0 License
// (found in the LICENSE.Apache file in the root directory).
//
// Correctness tests for the per-route Cuckoo/Journal/tombstone state builder.

#include <gtest/gtest.h>

#include "test_util/testharness.h"

#include <map>
#include <random>
#include <string>
#include <unordered_map>
#include <vector>

#include "table/epoch_slab/route_state_manager.h"

namespace ROCKSDB_NAMESPACE {
namespace epoch {

namespace {
std::string KeyName(uint64_t i) { return "k" + std::to_string(i); }

RouteKeyEntry Entry(const std::string& key, KSE kse) {
  return RouteKeyEntry{key, kse};
}
}  // namespace

class RouteStateManagerTest : public ::testing::Test {
 public:
  RouteStateManagerTest() : mgr_(/*hash_seed=*/0x5eed1234) {}

  RouteStateManager mgr_;
};

TEST_F(RouteStateManagerTest, FlushInsertsAreVisibleThroughCuckoo) {
  std::shared_ptr<const RouteState> state;
  ASSERT_OK(RouteStateManager::ApplyFlush(
      nullptr,
      {Entry(MakeSlabLookupKey(0, "a"), 10), Entry(MakeSlabLookupKey(0, "b"), 20),
       Entry(MakeSlabLookupKey(0, "c"), 30)},
      {}, 0x5eed1234, &state));
  ASSERT_NE(state, nullptr);
  const auto probe = [&](const std::string& key) {
    const std::string full = MakeSlabLookupKey(0, key);
    return state->cuckoo->Lookup(full, SlabHash(full, mgr_.hash_seed()));
  };
  ASSERT_TRUE(probe("a").found);
  ASSERT_EQ(probe("a").kse, 10);
  ASSERT_TRUE(probe("b").found);
  ASSERT_EQ(probe("b").kse, 20);
  ASSERT_TRUE(probe("c").found);
  ASSERT_EQ(probe("c").kse, 30);
  ASSERT_FALSE(probe("d").found);
}

TEST_F(RouteStateManagerTest, RepeatedFlushUpdatesLatestKse) {
  std::shared_ptr<const RouteState> state;
  ASSERT_OK(RouteStateManager::ApplyFlush(
      nullptr, {Entry(MakeSlabLookupKey(0, "a"), 10)}, {}, 0x5eed1234, &state));
  ASSERT_OK(RouteStateManager::ApplyFlush(
      state.get(), {Entry(MakeSlabLookupKey(0, "a"), 55)}, {}, 0x5eed1234, &state));
  const std::string full = MakeSlabLookupKey(0, "a");
  const auto hit = state->cuckoo->Lookup(full, SlabHash(full, mgr_.hash_seed()));
  ASSERT_TRUE(hit.found);
  ASSERT_EQ(hit.kse, 55);
  // The raw stream carries both entries; latest wins on rebuild.
  ASSERT_EQ(state->keys->size(), 2u);
}

TEST_F(RouteStateManagerTest, SinkRemovesExactlyTheSinkedKeys) {
  std::shared_ptr<const RouteState> state;
  std::vector<RouteKeyEntry> inserts;
  for (uint64_t i = 0; i < 64; i++) {
    inserts.push_back(Entry(MakeSlabLookupKey(0, KeyName(i)),
                            static_cast<KSE>(i + 1)));
  }
  ASSERT_OK(RouteStateManager::ApplyFlush(nullptr, inserts, {}, 0x5eed1234, &state));
  std::vector<std::string> doomed;
  for (uint64_t i = 0; i < 64; i += 2) doomed.push_back(MakeSlabLookupKey(0, KeyName(i)));
  ASSERT_OK(RouteStateManager::ApplySink(state.get(), doomed, 3 * 16, 0x5eed1234, &state));
  ASSERT_EQ(state->sink_shift, 48u);
  for (uint64_t i = 0; i < 64; i++) {
    const std::string full = MakeSlabLookupKey(0, KeyName(i));
    const auto hit = state->cuckoo->Lookup(full, SlabHash(full, mgr_.hash_seed()));
    if (i % 2 == 0) {
      ASSERT_FALSE(hit.found) << "key " << i << " should be sinked";
    } else {
      ASSERT_TRUE(hit.found) << "key " << i << " should survive";
      ASSERT_EQ(hit.kse, i + 1);
    }
  }
  ASSERT_EQ(state->keys->size(), 32u);
}

TEST_F(RouteStateManagerTest, EmptyLogicalSinkCreatesShiftState) {
  std::shared_ptr<const RouteState> state;
  ASSERT_OK(RouteStateManager::ApplySink(
      nullptr, {}, /*shift_delta=*/64, mgr_.hash_seed(), &state));
  ASSERT_NE(state, nullptr);
  ASSERT_NE(state->cuckoo, nullptr);
  EXPECT_EQ(state->cuckoo->NumEntries(), 0u);
  EXPECT_EQ(state->sink_shift, 64u);
  EXPECT_TRUE(state->cuckoo_trusted);
}

TEST_F(RouteStateManagerTest, MassiveInsertsForceRebuildWithoutLoss) {
  std::shared_ptr<const RouteState> state;
  std::mt19937_64 rng(2024);
  std::map<std::string, KSE> expect;
  for (int round = 0; round < 20; round++) {
    std::vector<RouteKeyEntry> inserts;
    for (int i = 0; i < 500; i++) {
      const std::string key = MakeSlabLookupKey(0, KeyName(rng() % 2000));
      const KSE kse = static_cast<KSE>(rng() & 0xffff);
      inserts.push_back(Entry(key, kse));
      expect[key] = kse;  // last write wins
    }
    ASSERT_OK(RouteStateManager::ApplyFlush(state.get(), inserts, {}, 0x5eed1234, &state));
  }
  ASSERT_EQ(state->cuckoo->NumEntries(), expect.size());
  for (const auto& item : expect) {
    const auto hit = state->cuckoo->Lookup(item.first,
                                           SlabHash(item.first, mgr_.hash_seed()));
    ASSERT_TRUE(hit.found);
    ASSERT_EQ(hit.kse, item.second) << item.first;
  }
}

TEST_F(RouteStateManagerTest, CollidingKeysStayExact) {
  // 16-bit tags collide well before 20000 keys; the exact side directory
  // (the design's Journal) must keep every key resolvable.
  std::shared_ptr<const RouteState> state;
  std::map<std::string, KSE> expect;
  for (int round = 0; round < 40; round++) {
    std::vector<RouteKeyEntry> inserts;
    for (int i = 0; i < 500; i++) {
      const uint64_t id = round * 500 + i;
      const std::string key = MakeSlabLookupKey(0, KeyName(id));
      const KSE kse = static_cast<KSE>((id * 7919) & 0xffff);
      inserts.push_back(Entry(key, kse));
      expect[key] = kse;
    }
    ASSERT_OK(RouteStateManager::ApplyFlush(state.get(), inserts, {}, 0x5eed1234, &state));
  }
  ASSERT_EQ(state->cuckoo->NumEntries(), expect.size());
  // A collided tag keeps one representative on the direct path; every other
  // key sharing that tag is explicitly classified for ordered fallback.
  std::unordered_map<uint16_t, std::vector<std::string>> by_tag;
  for (const auto& item : expect) {
    const SlabKeyHash hash = SlabHash(item.first, mgr_.hash_seed());
    by_tag[TagFromHigh64(hash.high64, SlabTagMode::kAligned16)].push_back(
        item.first);
  }
  bool checked_collision = false;
  for (const auto& group : by_tag) {
    if (group.second.size() < 2 || !state->cuckoo->HasCollisionTag(group.first)) {
      continue;
    }
    const std::string& first = group.second[0];
    const SlabKeyHash first_hash = SlabHash(first, mgr_.hash_seed());
    ASSERT_FALSE(state->cuckoo->IsNonRepresentativeCollision(first, first_hash));
    const std::string& second = group.second[1];
    const SlabKeyHash second_hash = SlabHash(second, mgr_.hash_seed());
    ASSERT_TRUE(
        state->cuckoo->IsNonRepresentativeCollision(second, second_hash));
    checked_collision = true;
    break;
  }
  ASSERT_TRUE(checked_collision);
  for (const auto& item : expect) {
    const auto hit = state->cuckoo->Lookup(item.first,
                                           SlabHash(item.first, mgr_.hash_seed()));
    ASSERT_TRUE(hit.found);
    ASSERT_EQ(hit.kse, item.second);
  }
}

TEST_F(RouteStateManagerTest, TombstonesAccumulate) {
  std::shared_ptr<const RouteState> state;
  ASSERT_OK(RouteStateManager::ApplyFlush(
      nullptr, {Entry(MakeSlabLookupKey(0, "a"), 1)},
      {RouteTombstone{"a", "m", 5}, RouteTombstone{"x", "z", 9}}, 0x5eed1234, &state));
  ASSERT_EQ(state->tombstones->size(), 2u);
  ASSERT_OK(RouteStateManager::ApplyFlush(
      state.get(), {}, {RouteTombstone{"m2", "q", 11}}, 0x5eed1234, &state));
  ASSERT_EQ(state->tombstones->size(), 3u);
}

}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ROCKSDB_NAMESPACE::port::InstallStackTraceHandler();
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}

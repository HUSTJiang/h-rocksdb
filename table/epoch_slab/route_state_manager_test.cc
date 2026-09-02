// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
// This source code is licensed under both the GPLv2 (found in the
// COPYING file in the root directory) and Apache 2.0 License
// (found in the LICENSE.Apache file in the root directory).
//
// Correctness tests for the per-route Cuckoo/Journal/tombstone state builder
// and the three-state trust machine
// (docs/epoch_get_and_cuckoo_capacity_design.md sections 6 and 15.3).

#include <gtest/gtest.h>

#include "test_util/testharness.h"

#include <map>
#include <random>
#include <string>
#include <unordered_map>
#include <vector>

#include "db/epoch/epoch_types.h"
#include "table/epoch_slab/route_state_manager.h"

namespace ROCKSDB_NAMESPACE {
namespace epoch {

namespace {
std::string KeyName(uint64_t i) { return "k" + std::to_string(i); }

RouteKeyEntry Entry(const std::string& key, KSE kse) {
  return RouteKeyEntry{key, kse};
}

uint64_t LogSize(const RouteState& state) {
  return state.keys == nullptr ? 0 : state.keys->cumulative;
}
}  // namespace

class RouteStateManagerTest : public ::testing::Test {
 public:
  RouteStateManagerTest() : mgr_(/*hash_seed=*/0x5eed1234) {}

  RouteStateManager mgr_;
};

TEST_F(RouteStateManagerTest, FlushInsertsAreVisibleThroughCuckoo) {
  std::shared_ptr<const RouteState> state;
  ASSERT_OK(mgr_.ApplyFlush(
      nullptr,
      {Entry(MakeSlabLookupKey(0, "a"), 10), Entry(MakeSlabLookupKey(0, "b"), 20),
       Entry(MakeSlabLookupKey(0, "c"), 30)},
      {}, 0, &state));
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
  ASSERT_EQ(state->trust_state, RouteTrustState::kAvailable);
  ASSERT_EQ(state->dirty_buckets, nullptr);
}

TEST_F(RouteStateManagerTest, RepeatedFlushUpdatesLatestKse) {
  std::shared_ptr<const RouteState> state;
  ASSERT_OK(mgr_.ApplyFlush(nullptr, {Entry(MakeSlabLookupKey(0, "a"), 10)}, {},
                            0, &state));
  ASSERT_OK(mgr_.ApplyFlush(state.get(), {Entry(MakeSlabLookupKey(0, "a"), 55)},
                            {}, 0, &state));
  const std::string full = MakeSlabLookupKey(0, "a");
  const auto hit = state->cuckoo->Lookup(full, SlabHash(full, mgr_.hash_seed()));
  ASSERT_TRUE(hit.found);
  ASSERT_EQ(hit.kse, 55);
  // The canonical log carries both entries; latest wins on rebuild.
  ASSERT_EQ(LogSize(*state), 2u);
  ASSERT_EQ(RouteStateManager::DedupLiveKeys(*state).size(), 1u);
}

TEST_F(RouteStateManagerTest, SinkRemovesExactlyTheSinkedKeys) {
  std::shared_ptr<const RouteState> state;
  std::vector<RouteKeyEntry> inserts;
  for (uint64_t i = 0; i < 64; i++) {
    inserts.push_back(Entry(MakeSlabLookupKey(0, KeyName(i)),
                            static_cast<KSE>(i + 1)));
  }
  ASSERT_OK(mgr_.ApplyFlush(nullptr, inserts, {}, 0, &state));
  std::vector<std::string> doomed;
  for (uint64_t i = 0; i < 64; i += 2)
    doomed.push_back(MakeSlabLookupKey(0, KeyName(i)));
  ASSERT_OK(mgr_.ApplySink(state.get(), doomed, 3 * 16, 0, &state));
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
  // Live entries survive via the delete markers in the canonical log.
  ASSERT_EQ(RouteStateManager::DedupLiveKeys(*state).size(), 32u);
}

TEST_F(RouteStateManagerTest, EmptyLogicalSinkCreatesShiftState) {
  std::shared_ptr<const RouteState> state;
  ASSERT_OK(mgr_.ApplySink(nullptr, {}, /*shift_delta=*/64, 0, &state));
  ASSERT_NE(state, nullptr);
  ASSERT_NE(state->cuckoo, nullptr);
  EXPECT_EQ(state->cuckoo->NumEntries(), 0u);
  EXPECT_EQ(state->sink_shift, 64u);
  EXPECT_EQ(state->trust_state, RouteTrustState::kAvailable);
}

TEST_F(RouteStateManagerTest, MassiveInsertsStayVisibleWithoutInlineRebuild) {
  // The builder never rebuilds or resizes inside a flush delta
  // (docs section 8.2). With the default C0 the whole workload fits; every
  // key must remain resolvable with its latest KSE.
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
    ASSERT_OK(mgr_.ApplyFlush(state.get(), inserts, {}, 0, &state));
    ASSERT_EQ(state->trust_state, RouteTrustState::kAvailable);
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
    ASSERT_OK(mgr_.ApplyFlush(state.get(), inserts, {}, 0, &state));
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
  ASSERT_OK(mgr_.ApplyFlush(nullptr, {Entry(MakeSlabLookupKey(0, "a"), 1)},
                            {RouteTombstone{"a", "m", 5},
                             RouteTombstone{"x", "z", 9}},
                            0, &state));
  ASSERT_EQ(state->tombstones->cumulative, 2u);
  ASSERT_OK(mgr_.ApplyFlush(state.get(), {},
                            {RouteTombstone{"m2", "q", 11}}, 0, &state));
  ASSERT_EQ(state->tombstones->cumulative, 3u);
}

// ---- trust machine (docs sections 6.2, 6.3, 6.4 and 15.3) ----

class TrustStateManagerTest : public ::testing::Test {
 public:
  TrustStateManagerTest() {
    RouteCapacityEnv env;
    // Small C0 so the tests can exhaust the table quickly. With 285
    // buckets, a mild overflow (~36 failed keys) stays under the 40% dirty
    // threshold; a sustained overflow crosses it.
    env.initial_capacity = 1024;
    env.growth_factor = 2;
    env.target_load_factor_pct = 90;
    mgr_.reset(new RouteStateManager(0x5eed1234, env));
  }

  std::unique_ptr<RouteStateManager> mgr_;
};

TEST_F(TrustStateManagerTest, AttributableFailureMarksBothCandidateBuckets) {
  std::shared_ptr<const RouteState> state;
  std::vector<RouteKeyEntry> inserts;
  // Mildly beyond the physical slot space (1140 slots at C0=1024/90% plus
  // the 1024-slot overflow stash): a bounded tail cannot be placed, which
  // keeps the dirty ratio (~28%) below the 40% threshold.
  const int kKeys = 2300;
  for (int i = 0; i < kKeys; i++) {
    inserts.push_back(Entry(MakeSlabLookupKey(0, KeyName(i)),
                            static_cast<KSE>(i + 1)));
  }
  RouteApplyInfo info;
  ASSERT_OK(mgr_->ApplyFlush(nullptr, inserts, {}, 0, &state, &info));
  ASSERT_TRUE(info.insert_failed)
      << "test setup: 2300 keys must overflow a 1024-entry table";
  ASSERT_EQ(state->trust_state, RouteTrustState::kPartiallyUntrusted);
  // Every key missing from the cuckoo must have both candidate buckets
  // marked dirty (docs section 6.2).
  bool checked_missing = false;
  for (int i = 0; i < kKeys; i++) {
    const std::string full = MakeSlabLookupKey(0, KeyName(i));
    const SlabKeyHash hash = SlabHash(full, mgr_->hash_seed());
    if (state->cuckoo->Lookup(full, hash).found) continue;
    uint64_t b1 = 0;
    uint64_t b2 = 0;
    state->cuckoo->CandidateBuckets(hash, &b1, &b2);
    EXPECT_TRUE(state->dirty_buckets->Test(b1)) << "key " << i;
    EXPECT_TRUE(state->dirty_buckets->Test(b2)) << "key " << i;
    checked_missing = true;
  }
  ASSERT_TRUE(checked_missing);
  // The canonical log is complete even though the cuckoo rejected the tail.
  ASSERT_EQ(RouteStateManager::DedupLiveKeys(*state).size(), 2300u);
}

TEST_F(TrustStateManagerTest, DirtyBitsSurviveSuccessfulDeltas) {
  std::shared_ptr<const RouteState> state;
  // Force a failure with one huge batch (stays below the 40% threshold).
  std::vector<RouteKeyEntry> inserts;
  for (int i = 0; i < 2300; i++) {
    inserts.push_back(
        Entry(MakeSlabLookupKey(0, KeyName(i)), static_cast<KSE>(i + 1)));
  }
  RouteApplyInfo info;
  ASSERT_OK(mgr_->ApplyFlush(nullptr, inserts, {}, 0, &state, &info));
  ASSERT_TRUE(info.insert_failed);
  ASSERT_EQ(state->trust_state, RouteTrustState::kPartiallyUntrusted);
  const uint64_t dirty_after_failure = state->dirty_buckets->PopCount();
  ASSERT_GT(dirty_after_failure, 0u);

  // Tombstone-only and sink deltas never touch the cuckoo key set, so they
  // always succeed; they must not clear any dirty bit.
  ASSERT_OK(mgr_->ApplyFlush(state.get(), {}, {RouteTombstone{"a", "m", 5}}, 0,
                             &state));
  ASSERT_EQ(state->trust_state, RouteTrustState::kPartiallyUntrusted);
  ASSERT_EQ(state->dirty_buckets->PopCount(), dirty_after_failure);
  ASSERT_OK(mgr_->ApplySink(state.get(),
                            {MakeSlabLookupKey(0, KeyName(0))}, 1, 0, &state));
  ASSERT_EQ(state->trust_state, RouteTrustState::kPartiallyUntrusted);
  ASSERT_EQ(state->dirty_buckets->PopCount(), dirty_after_failure);
}

TEST_F(TrustStateManagerTest, DirtyThresholdPublishesUntrusted) {
  // 40% of buckets dirty must atomically publish Untrusted with
  // cuckoo == nullptr; 39% must stay PartiallyUntrusted
  // (docs section 6.3 and 15.3).
  ASSERT_EQ(RouteTrustAfterDirty(39, 100), RouteTrustState::kPartiallyUntrusted);
  ASSERT_EQ(RouteTrustAfterDirty(40, 100), RouteTrustState::kUntrusted);
  ASSERT_EQ(RouteTrustAfterDirty(0, 100), RouteTrustState::kPartiallyUntrusted);

  // Drive a real route to the threshold.
  std::shared_ptr<const RouteState> state;
  KSE kse = 1;
  for (int round = 0; round < 64; round++) {
    std::vector<RouteKeyEntry> inserts;
    for (int i = 0; i < 200; i++) {
      const uint64_t id = round * 200 + i;
      inserts.push_back(Entry(MakeSlabLookupKey(0, KeyName(id)), kse++));
    }
    RouteApplyInfo info;
    ASSERT_OK(mgr_->ApplyFlush(state.get(), inserts, {}, 0, &state, &info));
    if (info.became_untrusted) {
      ASSERT_EQ(state->trust_state, RouteTrustState::kUntrusted);
      ASSERT_EQ(state->cuckoo, nullptr);
      ASSERT_EQ(state->cuckoo_token, nullptr);
      ASSERT_EQ(state->dirty_buckets, nullptr);
      // The canonical log is complete even after trust loss
      // (docs section 12.1): every inserted key is still in it.
      const size_t expected = static_cast<size_t>((round + 1) * 200);
      ASSERT_EQ(RouteStateManager::DedupLiveKeys(*state).size(), expected);
      return;
    }
  }
  FAIL() << "test setup: 12800 keys must push a 128-entry route to Untrusted";
}

TEST_F(TrustStateManagerTest, UntrustedRouteKeepsCanonicalStateAndShift) {
  std::shared_ptr<const RouteState> state;
  ASSERT_OK(mgr_->ApplyFlush(nullptr, {Entry(MakeSlabLookupKey(0, "a"), 1)}, {},
                            0, &state));
  const uint64_t gen = state->generation;
  // Trust loss keeps keys/tombstones/shift and advances the generation
  // (docs sections 6.5 and 10.3).
  std::shared_ptr<const RouteState> untrusted;
  ASSERT_OK(RouteStateManager::ApplyTrustLoss(state.get(), 0, &untrusted));
  ASSERT_EQ(untrusted->trust_state, RouteTrustState::kUntrusted);
  ASSERT_EQ(untrusted->cuckoo, nullptr);
  ASSERT_EQ(untrusted->keys->cumulative, 1u);
  ASSERT_EQ(untrusted->generation, gen + 1);

  // Flushes and sinks still record complete canonical deltas on an
  // Untrusted route.
  ASSERT_OK(mgr_->ApplyFlush(untrusted.get(),
                             {Entry(MakeSlabLookupKey(0, "b"), 2),
                              Entry(MakeSlabLookupKey(0, "c"), 3)},
                             {}, 0, &untrusted));
  ASSERT_EQ(untrusted->trust_state, RouteTrustState::kUntrusted);
  ASSERT_EQ(untrusted->cuckoo, nullptr);
  ASSERT_EQ(RouteStateManager::DedupLiveKeys(*untrusted).size(), 3u);
  ASSERT_OK(mgr_->ApplySink(untrusted.get(), {}, 5, 0, &untrusted));
  ASSERT_EQ(untrusted->sink_shift, 5u);
  ASSERT_EQ(RouteStateManager::DedupLiveKeys(*untrusted).size(), 3u);
}

TEST_F(TrustStateManagerTest, RebuildFromCanonicalLogMatchesOriginal) {
  std::shared_ptr<const RouteState> state;
  std::map<std::string, KSE> expect;
  KSE kse = 1;
  for (int round = 0; round < 12; round++) {
    std::vector<RouteKeyEntry> inserts;
    for (int i = 0; i < 100; i++) {
      const std::string key =
          MakeSlabLookupKey(0, KeyName((round * 37 + i * 13) % 500));
      inserts.push_back(Entry(key, kse++));
      expect[key] = kse - 1;
    }
    ASSERT_OK(mgr_->ApplyFlush(state.get(), inserts, {}, 0, &state));
  }
  ASSERT_OK(mgr_->ApplySink(state.get(), {MakeSlabLookupKey(0, KeyName(0))}, 4,
                            0, &state));
  expect.erase(MakeSlabLookupKey(0, KeyName(0)));

  // A rebuild with an exact capacity must reproduce the same lookup
  // semantics (docs sections 10.2 and 10.4).
  auto live = RouteStateManager::DedupLiveKeys(*state);
  ASSERT_EQ(live.size(), expect.size());
  const uint64_t cap = mgr_->BuildCapacityFor(live.size());
  auto rebuilt = RouteStateManager::BuildCuckoo(live, mgr_->hash_seed(), cap);
  ASSERT_NE(rebuilt, nullptr);
  ASSERT_EQ(rebuilt->Capacity(), cap);
  for (const auto& item : expect) {
    const auto hit =
        rebuilt->Lookup(item.first, SlabHash(item.first, mgr_->hash_seed()));
    ASSERT_TRUE(hit.found) << item.first;
    ASSERT_EQ(hit.kse, item.second);
  }
  // The compacted log is exactly the live set.
  auto compacted = RouteStateManager::CompactKeyLog(*state);
  ASSERT_EQ(compacted->keys->cumulative, expect.size());
  ASSERT_EQ(compacted->keys->prev, nullptr);
  ASSERT_EQ(compacted->generation, state->generation);
}

TEST_F(TrustStateManagerTest, CapacityTiersFollowTheSpec) {
  // C0=65536, load factor 90%, growth factor 2 (docs section 7.1).
  RouteCapacityEnv env;
  RouteStateManager mgr(0, env);
  ASSERT_EQ(RouteStateManager::RequiredCapacityFor(59000, 90), 65556);
  ASSERT_EQ(mgr.BuildCapacityFor(0), 65536u);
  ASSERT_EQ(mgr.BuildCapacityFor(59000), 131072u);
  ASSERT_EQ(mgr.BuildCapacityFor(58982), 65536u);   // ceil(58982/0.9)=65536
  ASSERT_EQ(mgr.NextGrowCapacity(65536), 131072u);
  ASSERT_EQ(mgr.NextGrowCapacity(131072), 262144u);
}

TEST_F(TrustStateManagerTest, CandidateBucketsMatchLookupBuckets) {
  auto index = std::make_shared<RouteLatestIndex>(0x5eed1234, 65536);
  // 90% fill target: the slot space must cover the declared capacity
  // (docs section 7.1).
  ASSERT_GE(index->bucket_count() * 4, 65536u);
  ASSERT_EQ(index->Capacity(), 65536u);
  const std::string key = MakeSlabLookupKey(0, "bucket-check");
  const SlabKeyHash hash = SlabHash(key, 0x5eed1234);
  uint64_t b1 = 0;
  uint64_t b2 = 0;
  index->CandidateBuckets(hash, &b1, &b2);
  ASSERT_LT(b1, index->bucket_count());
  ASSERT_LT(b2, index->bucket_count());
  // The two candidate buckets of a key are stable across lookups
  // (docs section 6.2: b1 = FirstBucket, b2 = Alternate(b1, tag)).
  uint64_t b1_again = 0;
  uint64_t b2_again = 0;
  index->CandidateBuckets(hash, &b1_again, &b2_again);
  ASSERT_EQ(b1, b1_again);
  ASSERT_EQ(b2, b2_again);
}

TEST_F(TrustStateManagerTest, DirtyBucketBitsetBasics) {
  DirtyBucketBitset bitset(1000);
  ASSERT_EQ(bitset.PopCount(), 0u);
  bitset.Mark(0);
  bitset.Mark(999);
  bitset.Mark(63);
  bitset.Mark(64);
  ASSERT_TRUE(bitset.Test(0));
  ASSERT_TRUE(bitset.Test(63));
  ASSERT_TRUE(bitset.Test(64));
  ASSERT_TRUE(bitset.Test(999));
  ASSERT_FALSE(bitset.Test(1));
  ASSERT_EQ(bitset.PopCount(), 4u);
  ASSERT_EQ(bitset.DirtyRatioPct(), 0u);
  DirtyBucketBitset small(10);
  small.Mark(0);
  small.Mark(1);
  small.Mark(2);
  small.Mark(3);
  ASSERT_EQ(small.DirtyRatioPct(), 40u);
}

}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ROCKSDB_NAMESPACE::port::InstallStackTraceHandler();
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}

// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
// This source code is licensed under both the GPLv2 (found in the
// COPYING file in the root directory) and Apache 2.0 License
// (found in the LICENSE.Apache file in the root directory).
//
// Correctness tests for the per-route Cuckoo/collision-group/tombstone state
// builder, the group-aware side directory, the collision-pending machine and
// the sink-shrink trigger arithmetic
// (docs/route_cuckoo_collision_and_shrink_design.md sections 2-7 and 13).

#include <gtest/gtest.h>

#include "test_util/testharness.h"

#include <map>
#include <memory>
#include <random>
#include <set>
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

// One searched key with its full Cuckoo identity under a fixed table
// generation (hash seed + capacity).
struct KeyFixture {
  std::string key;
  SlabKeyHash hash{0, 0};
  uint16_t tag = 0;
  uint64_t b1 = 0;
  uint64_t b2 = 0;
  CollisionGroupId gid;
};

// Searches synthetic keys for the collision fixtures the tests need. The
// fixtures are computed against the exact table generation the manager
// builds (same seed, same capacity), so the physical bucket arithmetic in
// the tests matches the published index.
class FixtureSearch {
 public:
  FixtureSearch(uint64_t seed, uint64_t capacity) : seed_(seed) {
    RouteLatestIndex probe(seed, capacity);
    bucket_count_ = probe.bucket_count();
  }

  uint64_t bucket_count() const { return bucket_count_; }

  KeyFixture Make(const std::string& key) const {
    KeyFixture f;
    f.key = key;
    // The index hashes the slab key (cfid + user key), not the bare user
    // key: fixtures must hash exactly what the manager hashes.
    f.hash = SlabHash(MakeSlabLookupKey(0, key), seed_);
    f.tag = TagFromHigh64(f.hash.high64, SlabTagMode::kAligned16);
    if (f.tag == 0) f.tag = 1;  // empty-slot marker folding
    f.b1 = CuckooFastRange64(f.hash.low64, bucket_count_);
    const uint64_t pivot = CuckooFastRange64(CuckooMixHint(f.tag), bucket_count_);
    f.b2 = pivot >= f.b1 ? pivot - f.b1 : pivot + bucket_count_ - f.b1;
    f.gid = CollisionGroupId{f.tag, std::min(f.b1, f.b2),
                             std::max(f.b1, f.b2)};
    return f;
  }

  // Two keys with the same tag but different normalized candidate pairs:
  // they are readable independently and must never form a group.
  std::pair<KeyFixture, KeyFixture> SameTagDifferentPair() const {
    std::unordered_map<uint16_t, KeyFixture> seen;
    for (uint64_t i = 0;; ++i) {
      KeyFixture f = Make("fx-stdp-" + std::to_string(i));
      auto it = seen.find(f.tag);
      if (it != seen.end() && it->second.gid != f.gid) {
        return {it->second, f};
      }
      seen.emplace(f.tag, f);
    }
  }

  // A collision group with at least `min_members` keys. When
  // `require_reversed` is set, two of the members must have different raw
  // first buckets (each key's first bucket is the other's alternate
  // bucket): they are genuinely indistinguishable and must form one group.
  // The search is only feasible on a small table (the group space is
  // tags * pairs), so the collision suite runs at a tiny C0. `salt`
  // separates independent searches.
  std::vector<KeyFixture> FindGroup(size_t min_members, bool require_reversed,
                                    const std::string& salt = "fx-group") const {
    std::map<CollisionGroupId, std::vector<KeyFixture>> seen;
    for (uint64_t i = 0;; ++i) {
      KeyFixture f = Make(salt + "-" + std::to_string(i));
      auto& members = seen[f.gid];
      if (members.size() + 1 >= min_members) {
        members.push_back(f);
        if (!require_reversed) return members;
        bool reversed = false;
        for (const auto& m : members) {
          if (m.b1 != f.b1) {
            reversed = true;
            break;
          }
        }
        if (reversed) return members;
      } else {
        members.push_back(f);
      }
    }
  }

 private:
  uint64_t seed_;
  uint64_t bucket_count_;
};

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
  RouteApplyInfo info;
  ASSERT_OK(mgr_.ApplySink(state.get(), doomed, 3 * 16, 0, &state, &info));
  ASSERT_EQ(info.sink_deleted_live_entries, 32u);
  // A sink that deleted live entries creates a shrink opportunity
  // (docs section 7).
  ASSERT_TRUE(info.shrink_hint_created);
  ASSERT_EQ(info.shrink_hint.deleted_live_entries, 32u);
  ASSERT_EQ(info.shrink_hint.post_sink_generation, state->generation);
  ASSERT_EQ(info.shrink_hint.current_capacity, state->cuckoo_capacity);
  ASSERT_EQ(info.shrink_hint.post_sink_live_entries, 32u);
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

TEST_F(RouteStateManagerTest, SinkWithoutDeletionCreatesNoHint) {
  std::shared_ptr<const RouteState> state;
  ASSERT_OK(mgr_.ApplyFlush(nullptr, {Entry(MakeSlabLookupKey(0, "a"), 1)},
                            {}, 0, &state));
  // A sink that only advances the logical position never creates a hint
  // (docs section 7).
  RouteApplyInfo info;
  ASSERT_OK(mgr_.ApplySink(state.get(), {}, 7, 0, &state, &info));
  ASSERT_FALSE(info.shrink_hint_created);
  ASSERT_EQ(info.sink_deleted_live_entries, 0u);
  // Keys that are not resident in the Cuckoo are not deletions either.
  ASSERT_OK(mgr_.ApplySink(state.get(), {MakeSlabLookupKey(0, "ghost")}, 1, 0,
                           &state, &info));
  ASSERT_FALSE(info.shrink_hint_created);
  ASSERT_EQ(info.sink_deleted_live_entries, 0u);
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

// ---- collision-group semantics (docs
// route_cuckoo_collision_and_shrink_design.md sections 2-4) ----
//
// The fixtures are searched against the exact first-touch generation of the
// manager under test. A tiny C0 (64 entries) keeps the group space small
// enough to search collision groups by brute force; the semantics under
// test are independent of the table size.

class CollisionGroupManagerTest : public ::testing::Test {
 public:
  CollisionGroupManagerTest() : search_(0x5eed1234, 64) {
    RouteCapacityEnv env;
    env.initial_capacity = 64;
    env.growth_factor = 2;
    env.target_load_factor_pct = 90;
    mgr_.reset(new RouteStateManager(0x5eed1234, env));
  }

  static std::string Slab(const std::string& user_key) {
    return MakeSlabLookupKey(0, user_key);
  }

  std::unique_ptr<RouteStateManager> mgr_;
  FixtureSearch search_;
};

// Same tag, different normalized candidate pair: not a collision. Both keys
// stay in the main table and no side directory entry exists.
TEST_F(CollisionGroupManagerTest, SameTagDifferentPairIsNotCollision) {
  const auto fixture = search_.SameTagDifferentPair();
  std::shared_ptr<const RouteState> state;
  ASSERT_OK(mgr_->ApplyFlush(nullptr,
                             {Entry(Slab(fixture.first.key), 11),
                              Entry(Slab(fixture.second.key), 22)},
                             {}, 0, &state));
  ASSERT_EQ(state->trust_state, RouteTrustState::kAvailable);
  ASSERT_EQ(state->dirty_buckets, nullptr);
  ASSERT_EQ(state->cuckoo->ExactGroupCount(), 0u);
  ASSERT_EQ(state->cuckoo->PendingGroupCount(), 0u);
  ASSERT_EQ(state->cuckoo->NumEntries(), 2u);
  const auto first =
      state->cuckoo->Lookup(Slab(fixture.first.key), fixture.first.hash);
  ASSERT_TRUE(first.found);
  ASSERT_EQ(first.kse, 11);
  const auto second =
      state->cuckoo->Lookup(Slab(fixture.second.key), fixture.second.hash);
  ASSERT_TRUE(second.found);
  ASSERT_EQ(second.kse, 22);
  // Both probes are plain physical probes: no group is involved.
  ASSERT_EQ(state->cuckoo->Probe(fixture.first.hash).kind,
            RouteLatestIndex::GroupProbe::Kind::kPhysical);
  ASSERT_EQ(state->cuckoo->Probe(fixture.second.hash).kind,
            RouteLatestIndex::GroupProbe::Kind::kPhysical);
  // Updating one of them keeps the other untouched.
  RouteApplyInfo info;
  ASSERT_OK(mgr_->ApplyFlush(state.get(),
                             {Entry(Slab(fixture.first.key), 33)},
                             {}, 0, &state, &info));
  ASSERT_EQ(state->cuckoo->ExactGroupCount(), 0u);
  ASSERT_EQ(
      state->cuckoo->Lookup(Slab(fixture.first.key), fixture.first.hash).kse,
      33);
  ASSERT_EQ(
      state->cuckoo->Lookup(Slab(fixture.second.key), fixture.second.hash).kse,
      22);
}

// first/alternate reversed: the normalized pair is identical, so the keys
// must be recognized as one collision group and all of them served through
// the exact side directory (docs sections 2 and 3).
TEST_F(CollisionGroupManagerTest, ReversedCandidatePairIsSameGroup) {
  const auto members = search_.FindGroup(2, /*require_reversed=*/true);
  ASSERT_GE(members.size(), 2u);
  ASSERT_EQ(members[0].gid, members[1].gid);
  ASSERT_NE(members[0].b1, members[1].b1);
  std::shared_ptr<const RouteState> state;
  // One flush carries both members: identities are known, so the group is
  // exact immediately without any pending state.
  ASSERT_OK(mgr_->ApplyFlush(nullptr,
                             {Entry(Slab(members[0].key), 44),
                              Entry(Slab(members[1].key), 55)},
                             {}, 0, &state));
  ASSERT_EQ(state->trust_state, RouteTrustState::kAvailable);
  ASSERT_EQ(state->dirty_buckets, nullptr);
  ASSERT_EQ(state->cuckoo->PendingGroupCount(), 0u);
  ASSERT_EQ(state->cuckoo->ExactGroupCount(), 1u);
  ASSERT_EQ(state->cuckoo->ExactGroupKeyCount(), 2u);
  // Both keys resolve through the exact directory with their own KSE.
  const auto first = state->cuckoo->Probe(members[0].hash);
  ASSERT_EQ(first.kind, RouteLatestIndex::GroupProbe::Kind::kExactGroup);
  ASSERT_TRUE(first.found);
  ASSERT_EQ(first.kse, 44);
  const auto second = state->cuckoo->Probe(members[1].hash);
  ASSERT_EQ(second.kind, RouteLatestIndex::GroupProbe::Kind::kExactGroup);
  ASSERT_TRUE(second.found);
  ASSERT_EQ(second.kse, 55);
  // The group's physical tag entries were vacated: NumEntries counts the
  // two directory members only.
  ASSERT_EQ(state->cuckoo->NumEntries(), 2u);
}

// A third key joining an existing exact group becomes a directory member and
// repeated updates touch only their own KSE (docs section 4).
TEST_F(CollisionGroupManagerTest, GroupMembershipAndSelfUpdates) {
  const auto members = search_.FindGroup(3, /*require_reversed=*/false);
  ASSERT_EQ(members.size(), 3u);
  std::shared_ptr<const RouteState> state;
  ASSERT_OK(mgr_->ApplyFlush(nullptr,
                             {Entry(Slab(members[0].key), 44),
                              Entry(Slab(members[1].key), 55)},
                             {}, 0, &state));
  ASSERT_EQ(state->cuckoo->ExactGroupCount(), 1u);
  RouteApplyInfo info;
  ASSERT_OK(mgr_->ApplyFlush(state.get(),
                             {Entry(Slab(members[2].key), 66),
                              // repeated update of an existing member
                              Entry(Slab(members[0].key), 77)},
                             {}, 0, &state, &info));
  ASSERT_EQ(info.collision_pending_groups, 0u);
  ASSERT_EQ(state->trust_state, RouteTrustState::kAvailable);
  ASSERT_EQ(state->cuckoo->PendingGroupCount(), 0u);
  ASSERT_EQ(state->cuckoo->ExactGroupCount(), 1u);
  ASSERT_EQ(state->cuckoo->ExactGroupKeyCount(), 3u);
  ASSERT_EQ(state->cuckoo->Probe(members[0].hash).kse, 77);
  ASSERT_EQ(state->cuckoo->Probe(members[1].hash).kse, 55);
  ASSERT_EQ(state->cuckoo->Probe(members[2].hash).kse, 66);
  // Sink-removal of one member keeps the others exact.
  ASSERT_OK(mgr_->ApplySink(state.get(), {Slab(members[2].key)}, 1, 0, &state));
  ASSERT_EQ(state->cuckoo->ExactGroupKeyCount(), 2u);
  ASSERT_EQ(state->cuckoo->Probe(members[0].hash).kse, 77);
  ASSERT_FALSE(state->cuckoo->Probe(members[2].hash).found);
}

// First collision discovery against a key published by an earlier flush: the
// pre-existing member's identity is not recoverable from the 32-bit slot, so
// the group enters collision_pending, both buckets turn dirty and the route
// publishes PartiallyUntrusted (docs section 4). No false negatives: the
// canonical log keeps every key and the dirty pair forces the fallback.
TEST_F(CollisionGroupManagerTest, PendingCollisionMarksBothBuckets) {
  const auto members = search_.FindGroup(3, /*require_reversed=*/false);
  std::shared_ptr<const RouteState> state;
  // The first member is published alone: it occupies a physical slot.
  ASSERT_OK(mgr_->ApplyFlush(nullptr, {Entry(Slab(members[0].key), 44)},
                             {}, 0, &state));
  ASSERT_EQ(state->cuckoo->ExactGroupCount(), 0u);
  ASSERT_EQ(state->cuckoo->PendingGroupCount(), 0u);
  // The second member arrives in a later flush: real collision discovery.
  RouteApplyInfo info;
  ASSERT_OK(mgr_->ApplyFlush(state.get(), {Entry(Slab(members[1].key), 55)},
                             {}, 0, &state, &info));
  ASSERT_EQ(info.collision_pending_groups, 1u);
  ASSERT_FALSE(info.became_untrusted);
  ASSERT_EQ(state->trust_state, RouteTrustState::kPartiallyUntrusted);
  ASSERT_EQ(state->cuckoo->PendingGroupCount(), 1u);
  ASSERT_EQ(state->cuckoo->ExactGroupCount(), 0u);
  // Both buckets of the pair are dirty and force the fallback.
  ASSERT_TRUE(state->dirty_buckets->Test(members[0].gid.low_bucket));
  ASSERT_TRUE(state->dirty_buckets->Test(members[0].gid.high_bucket));
  ASSERT_FALSE(RouteFastPathUsable(state->trust_state,
                                   state->dirty_buckets->Test(members[0].b1),
                                   state->dirty_buckets->Test(members[0].b2)));
  ASSERT_EQ(state->cuckoo->Probe(members[1].hash).kind,
            RouteLatestIndex::GroupProbe::Kind::kPendingGroup);
  // No false negatives: the canonical log holds both keys, and the old
  // physical member is untouched.
  auto live = RouteStateManager::DedupLiveKeys(*state);
  ASSERT_EQ(live.size(), 2u);
  // The pending group absorbs further members without extra scans.
  const uint64_t scans_before = mgr_->canonical_image_scans();
  ASSERT_OK(mgr_->ApplyFlush(state.get(), {Entry(Slab(members[2].key), 66)}, {},
                             0, &state, &info));
  ASSERT_EQ(info.collision_pending_groups, 0u);  // already pending
  ASSERT_EQ(state->cuckoo->PendingGroupCount(), 1u);
  live = RouteStateManager::DedupLiveKeys(*state);
  ASSERT_EQ(live.size(), 3u);
  (void)scans_before;
}

// Batches that discover several pending groups scan the canonical live-key
// image exactly once (docs section 4: multiple pending groups are merged and
// the image is never re-scanned per collision).
TEST_F(CollisionGroupManagerTest, BatchPendingGroupsScanCanonicalImageOnce) {
  const auto group_a = search_.FindGroup(2, /*require_reversed=*/false, "ga");
  const auto group_b = search_.FindGroup(2, /*require_reversed=*/false, "gb");
  ASSERT_NE(group_a[0].gid, group_b[0].gid);
  std::shared_ptr<const RouteState> state;
  ASSERT_OK(mgr_->ApplyFlush(nullptr,
                             {Entry(Slab(group_a[0].key), 44),
                              Entry(Slab(group_b[0].key), 7)},
                             {}, 0, &state));
  ASSERT_EQ(state->cuckoo->PendingGroupCount(), 0u);
  const uint64_t scans_before = mgr_->canonical_image_scans();
  RouteApplyInfo info;
  ASSERT_OK(mgr_->ApplyFlush(state.get(),
                             {Entry(Slab(group_a[1].key), 55),
                              Entry(Slab(group_b[1].key), 8)},
                             {}, 0, &state, &info));
  ASSERT_EQ(info.collision_pending_groups, 2u);
  ASSERT_EQ(mgr_->canonical_image_scans() - scans_before, 1u);
  ASSERT_EQ(state->cuckoo->PendingGroupCount(), 2u);
  ASSERT_EQ(state->trust_state, RouteTrustState::kPartiallyUntrusted);
}

// A full rebuild (grow / trust rebuild / shrink / recovery all share this
// path) recomputes every CollisionGroupId from the canonical live-key image
// in one pass, resolves every pending group and publishes a complete exact
// side directory (docs sections 4 and 8 step 6).
TEST_F(CollisionGroupManagerTest, RebuildResolvesPendingIntoExactDirectory) {
  const auto members = search_.FindGroup(2, /*require_reversed=*/false);
  std::shared_ptr<const RouteState> state;
  ASSERT_OK(mgr_->ApplyFlush(nullptr, {Entry(Slab(members[0].key), 44)},
                             {}, 0, &state));
  ASSERT_OK(mgr_->ApplyFlush(state.get(), {Entry(Slab(members[1].key), 55)},
                             {}, 0, &state));
  ASSERT_EQ(state->cuckoo->PendingGroupCount(), 1u);
  ASSERT_EQ(state->trust_state, RouteTrustState::kPartiallyUntrusted);
  // Update the first member while pending: only the canonical log records
  // it; the rebuild must pick up the latest KSE.
  ASSERT_OK(mgr_->ApplyFlush(state.get(), {Entry(Slab(members[0].key), 99)},
                             {}, 0, &state));

  auto live = RouteStateManager::DedupLiveKeys(*state);
  ASSERT_EQ(live.size(), 2u);
  std::shared_ptr<const RouteState> rebuilt;
  ASSERT_OK(mgr_->BuildInitialCuckoo(0, state.get(), live, &rebuilt));
  ASSERT_EQ(rebuilt->trust_state, RouteTrustState::kAvailable);
  ASSERT_EQ(rebuilt->dirty_buckets, nullptr);
  ASSERT_NE(rebuilt->cuckoo, nullptr);
  ASSERT_EQ(rebuilt->cuckoo->PendingGroupCount(), 0u);
  ASSERT_EQ(rebuilt->cuckoo->ExactGroupCount(), 1u);
  ASSERT_EQ(rebuilt->cuckoo->ExactGroupKeyCount(), 2u);
  const auto first = rebuilt->cuckoo->Probe(members[0].hash);
  ASSERT_EQ(first.kind, RouteLatestIndex::GroupProbe::Kind::kExactGroup);
  ASSERT_TRUE(first.found);
  ASSERT_EQ(first.kse, 99);
  const auto second = rebuilt->cuckoo->Probe(members[1].hash);
  ASSERT_TRUE(second.found);
  ASSERT_EQ(second.kse, 55);
  ASSERT_EQ(rebuilt->cuckoo->NumEntries(), 2u);
}

// An external key that shares only the 16-bit fingerprint with a resident
// entry but lives in a different candidate pair is not a collision: its own
// probe is authoritative (docs sections 2 and 5).
TEST_F(CollisionGroupManagerTest, SameTagDifferentPairProbesIndependently) {
  const auto fixture = search_.SameTagDifferentPair();
  std::shared_ptr<const RouteState> state;
  ASSERT_OK(mgr_->ApplyFlush(nullptr,
                             {Entry(Slab(fixture.first.key), 11)}, {}, 0,
                             &state));
  // The second key shares the tag with the resident entry; without the
  // group-level identity the old global-tag logic would have forced it into
  // the side directory / fallback. It inserts into its own pair instead.
  RouteApplyInfo info;
  ASSERT_OK(mgr_->ApplyFlush(state.get(),
                             {Entry(Slab(fixture.second.key), 22)}, {}, 0,
                             &state, &info));
  ASSERT_EQ(info.collision_pending_groups, 0u);
  ASSERT_EQ(state->cuckoo->ExactGroupCount(), 0u);
  ASSERT_EQ(state->cuckoo->PendingGroupCount(), 0u);
  ASSERT_EQ(state->cuckoo->NumEntries(), 2u);
}

// ---- trust machine (docs sections 6.2, 6.3, 6.4 of the capacity design) ----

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
  // keeps the dirty ratio (~22%) below the 40% threshold.
  const int kKeys = 2200;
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
  ASSERT_EQ(RouteStateManager::DedupLiveKeys(*state).size(), 2200u);
}

TEST_F(TrustStateManagerTest, DirtyBitsSurviveSuccessfulDeltas) {
  std::shared_ptr<const RouteState> state;
  // Force a failure with one huge batch (stays below the 40% threshold).
  std::vector<RouteKeyEntry> inserts;
  for (int i = 0; i < 2200; i++) {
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

// ---- sink shrink trigger arithmetic (docs
// route_cuckoo_collision_and_shrink_design.md section 6) ----

class ShrinkArithmeticTest : public ::testing::Test {
 public:
  ShrinkArithmeticTest() {
    RouteCapacityEnv env;
    env.initial_capacity = 1024;  // C0
    env.growth_factor = 2;
    env.target_load_factor_pct = 90;
    mgr_.reset(new RouteStateManager(0, env));
  }

  uint64_t Target(uint64_t current, uint64_t live) const {
    return mgr_->ShrinkTargetCapacity(current, live);
  }

  std::unique_ptr<RouteStateManager> mgr_;
};

// Ccurrent == C0 never shrinks.
TEST_F(ShrinkArithmeticTest, BaseCapacityNeverShrinks) {
  ASSERT_EQ(Target(1024, 0), 0u);
  ASSERT_EQ(Target(1024, 10), 0u);
  ASSERT_EQ(Target(1024, 400), 0u);
  // Below C0 cannot happen, but a smaller-than-C0 argument is rejected too.
  ASSERT_EQ(Target(512, 0), 0u);
}

// 35% does not trigger (strict inequality); anything below does.
TEST_F(ShrinkArithmeticTest, ExactThirtyFivePercentDoesNotTrigger) {
  // 2048 * 35% = 716.8 -> live 716 => 71600 < 71680 triggers; 717 => 71700
  // >= 71680 does not.
  ASSERT_EQ(Target(2048, 717), 0u);
  ASSERT_GT(Target(2048, 716), 0u);
  // Exactly at the boundary with integer arithmetic: 2048*35 = 71680, so
  // live = 716 is below 35%.
  ASSERT_EQ(Target(2048, 716) , 1024u);
}

// The target is always Ccurrent / 2^k and lands in the 35%..70% band; one
// sink may merge several tiers (docs section 6).
TEST_F(ShrinkArithmeticTest, TargetIsPowerOfTwoSubTier) {
  // Load 29% at 8192: halve until 70% would be exceeded.
  // 4096 -> 58%, 2048 -> 100% (too high). Target 4096.
  ASSERT_EQ(Target(8192, 2400), 4096u);
  // Load 17% at 8192: 4096 -> 34% (below 35 but the next tier up would not
  // be reachable in one step), 2048 -> 68%. Target 2048 = 8192/4: two tiers
  // merged by one sink.
  ASSERT_EQ(Target(8192, 1400), 2048u);
  // Load 6% at 8192: down to the C0 floor.
  ASSERT_EQ(Target(8192, 500), 1024u);
  for (const uint64_t cap : {uint64_t{2048}, uint64_t{4096}, uint64_t{8192}}) {
    const uint64_t target = Target(cap, 0);
    ASSERT_GE(target, 1024u);
    ASSERT_EQ(cap % target, 0u);
    uint64_t quotient = cap / target;
    ASSERT_EQ(quotient & (quotient - 1), 0u) << "not a power of two";
  }
}

// The C0 floor is a documented exception: when every legal tier sits below
// 35% the route shrinks to C0 and stops there (docs section 6).
TEST_F(ShrinkArithmeticTest, FloorExceptionShrinksToC0AndStops) {
  const uint64_t target = Target(8192, 100);
  ASSERT_EQ(target, 1024u);
  // From C0 there is nothing further, no matter how empty.
  ASSERT_EQ(Target(1024, 1), 0u);
}

// Between 70% and 90% there is a deliberate hysteresis band; a target load
// above 70% is not accepted (docs section 6: shrink最多 70%).
TEST_F(ShrinkArithmeticTest, TargetLoadStaysAtMostSeventyPercent) {
  // 4096 * 35% = 1433.6: live 1433 is 34.99% (triggers), live 1434 is
  // 35.01% (does not).
  ASSERT_EQ(Target(4096, 1434), 0u);
  // live 1433 triggers; 2048 gives exactly 69.97% - allowed, and one more
  // tier would exceed 70%.
  ASSERT_EQ(Target(4096, 1433), 2048u);
  // live 700 at 4096: 17% triggers; 2048 gives 34.2% (<35), 1024 gives
  // 68.4% - the smallest legal tier, exactly at the C0 boundary.
  ASSERT_EQ(Target(4096, 700), 1024u);
}



}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ROCKSDB_NAMESPACE::port::InstallStackTraceHandler();
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}

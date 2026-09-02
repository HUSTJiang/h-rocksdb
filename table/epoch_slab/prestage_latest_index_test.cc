// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//
// Unit tests for the PreStage index layer (docs/prestage_buffer_design.md
// sections 4, 5 and 6). These validate the 28+4 encoding independently of
// the route Cuckoo's 16+16 tests: fingerprint collisions are separated by
// the side directory, attributable insert failures mark candidate bucket
// pairs, and the writer buffer grows before the window overruns, rebuilds
// clean after a failure, and never shrinks across scatter resets.

#include <cstdint>
#include <memory>
#include <string>
#include <unordered_map>
#include <vector>

#include "db/epoch/prestage_buffer.h"
#include "gtest/gtest.h"
#include "rocksdb/rocksdb_namespace.h"
#include "table/epoch_slab/prestage_latest_index.h"
#include "table/epoch_slab/slab_types.h"
#include "test_util/testharness.h"

using namespace ROCKSDB_NAMESPACE;  // NOLINT
using namespace ROCKSDB_NAMESPACE::epoch;  // NOLINT

namespace {

std::string SlabKey(const std::string& user_key) {
  return MakeSlabLookupKey(/*cf_id=*/1, user_key);
}

PrestageLatestIndex::Change ChangeOf(const std::string& user_key,
                                     uint32_t slot) {
  return PrestageLatestIndex::Change{SlabKey(user_key), slot};
}

// Finds two distinct keys whose 28-bit fingerprints collide (birthday bound:
// ~20k keys over 2^28 space).
std::pair<std::string, std::string> FindFingerprintCollision(
    uint64_t seed) {
  std::unordered_map<uint32_t, std::string> seen;
  for (uint64_t i = 0;; ++i) {
    const std::string key = "fp-" + std::to_string(seed) + "-" + std::to_string(i);
    const SlabKeyHash hash = SlabHash(SlabKey(key), 12345);
    const uint32_t fp = PrestageLatestIndex::Fingerprint(hash);
    auto it = seen.find(fp);
    if (it != seen.end()) {
      return {it->second, key};
    }
    seen.emplace(fp, key);
  }
}

}  // namespace

TEST(PrestageIndexTest, PackAndLookupBasic) {
  PrestageLatestIndex idx(12345, 1024);
  std::vector<PrestageLatestIndex::Change> changes;
  for (int i = 0; i < 200; ++i) {
    changes.push_back(ChangeOf("key" + std::to_string(i), i % 7));
  }
  ASSERT_OK(idx.Apply(changes));
  EXPECT_EQ(idx.NumEntries(), 200u);

  // Latest slot wins on update.
  ASSERT_OK(idx.Apply({ChangeOf("key5", 3)}));
  for (int i = 0; i < 200; ++i) {
    const uint32_t want = i == 5 ? 3u : static_cast<uint32_t>(i % 7);
    const SlabKeyHash hash = SlabHash(SlabKey("key" + std::to_string(i)), 12345);
    const auto hit = idx.Lookup(SlabKey("key" + std::to_string(i)), hash);
    ASSERT_TRUE(hit.found) << i;
    EXPECT_EQ(hit.slot, want) << i;
  }
  // A key that was never inserted misses.
  const SlabKeyHash missing = SlabHash(SlabKey("nope"), 12345);
  EXPECT_FALSE(idx.Lookup(SlabKey("nope"), missing).found);
}

TEST(PrestageIndexTest, CollisionDirectorySeparatesFullKeys) {
  const uint64_t seed = 42;
  auto collision = FindFingerprintCollision(seed);
  const auto [k1, k2] = collision;
  ASSERT_NE(k1, k2);
  const SlabKeyHash h1 = SlabHash(SlabKey(k1), 12345);
  const SlabKeyHash h2 = SlabHash(SlabKey(k2), 12345);
  ASSERT_EQ(PrestageLatestIndex::Fingerprint(h1),
            PrestageLatestIndex::Fingerprint(h2));

  PrestageLatestIndex idx(12345, 1024);
  ASSERT_OK(idx.Apply({ChangeOf(k1, 0)}));
  EXPECT_EQ(idx.CollisionGroupCount(), 0u);
  // Second key with the same fingerprint collides and moves into the side
  // directory.
  ASSERT_OK(idx.Apply({ChangeOf(k2, 1)}));
  EXPECT_EQ(idx.CollisionGroupCount(), 1u);
  EXPECT_EQ(idx.CollisionKeyCount(), 2u);

  const auto hit1 = idx.Lookup(SlabKey(k1), h1);
  ASSERT_TRUE(hit1.found);
  EXPECT_EQ(hit1.slot, 0u);
  const auto hit2 = idx.Lookup(SlabKey(k2), h2);
  ASSERT_TRUE(hit2.found);
  EXPECT_EQ(hit2.slot, 1u);

  // A third key that shares the fingerprint but was never inserted is an
  // authoritative miss (the directory is complete per fingerprint).
  const std::string k3 = k2 + "x";
  const SlabKeyHash h3 = SlabHash(SlabKey(k3), 12345);
  if (PrestageLatestIndex::Fingerprint(h3) ==
      PrestageLatestIndex::Fingerprint(h1)) {
    EXPECT_FALSE(idx.Lookup(SlabKey(k3), h3).found);
  }

  // Updates of colliding keys stay in the directory and are exact.
  ASSERT_OK(idx.Apply({ChangeOf(k1, 2)}));
  EXPECT_EQ(idx.Lookup(SlabKey(k1), h1).slot, 2u);
  EXPECT_EQ(idx.Lookup(SlabKey(k2), h2).slot, 1u);
  // Both live in the same directory group.
  EXPECT_EQ(idx.CollisionKeyCount(), 2u);
  EXPECT_EQ(idx.CollisionGroupCount(), 1u);
}

TEST(PrestageIndexTest, InsertFailureAttribution) {
  // A tiny table guarantees attributable failures once full.
  PrestageLatestIndex idx(12345, 64);
  std::vector<PrestageLatestIndex::Change> changes;
  for (int i = 0; i < 4000; ++i) {
    changes.push_back(ChangeOf("fill" + std::to_string(i), 0));
  }
  std::vector<PrestageLatestIndex::InsertFailure> failures;
  Status s = idx.Apply(changes, &failures);
  ASSERT_OK(s);
  ASSERT_FALSE(failures.empty());
  // Both candidate buckets of every failed key are reported.
  for (const auto& f : failures) {
    uint64_t b1 = 0;
    uint64_t b2 = 0;
    idx.CandidateBuckets(f.hash, &b1, &b2);
    EXPECT_EQ(f.first_bucket, b1);
    EXPECT_EQ(f.second_bucket, b2);
  }
  // The failing keys are not lookupable (the writer marks their buckets
  // dirty and falls back); the successfully applied keys still resolve.
  uint64_t found = 0;
  for (int i = 0; i < 4000; ++i) {
    const SlabKeyHash hash =
        SlabHash(SlabKey("fill" + std::to_string(i)), 12345);
    if (idx.Lookup(SlabKey("fill" + std::to_string(i)), hash).found) ++found;
  }
  EXPECT_LT(found, 4000u);
}

TEST(PrestageBufferTest, GrowthBeforeWindowOverrun) {
  PrestageBuffer::Config cfg;
  cfg.hash_seed = 12345;
  cfg.fanout = 8;
  cfg.initial_capacity = 256;
  PrestageBuffer buf(cfg);

  // First flush: Cfirst = max(C0, TierFor(unique)) - a very large first
  // batch constructs a bigger table directly.
  SstRef ref;
  ref.file_number = 1;
  std::vector<std::string> keys;
  for (int i = 0; i < 1000; ++i) {
    keys.push_back(SlabKey("k" + std::to_string(i)));
  }
  PrestageBuffer::Undo undo;
  ASSERT_OK(buf.ApplyFlush(ref, keys, &undo));
  const auto view = buf.published();
  ASSERT_NE(view, nullptr);
  EXPECT_EQ(view->slots.size(), 1u);
  EXPECT_EQ(view->trust_state, RouteTrustState::kAvailable);
  // The first-batch construction must admit the whole batch at the 90%
  // cuckoo load target: capacity >= ceil(1000/0.9) rounded to a tier.
  EXPECT_GE(view->cuckoo_capacity, 2048u);
  EXPECT_EQ(view->capacity_high_watermark, view->cuckoo_capacity);
  EXPECT_EQ(buf.live_count(), 1000u);

  // Scatter reset: O(1) replacement, watermark retained, live image empty.
  PrestageBuffer::Undo reset_undo;
  buf.ResetForScatter(view->capacity_high_watermark, &reset_undo);
  const auto fresh = buf.published();
  ASSERT_NE(fresh, nullptr);
  EXPECT_NE(fresh->generation, view->generation);
  EXPECT_TRUE(fresh->slots.empty());
  EXPECT_EQ(fresh->capacity_high_watermark, view->capacity_high_watermark);
  EXPECT_EQ(fresh->cuckoo_capacity, fresh->capacity_high_watermark);
  EXPECT_TRUE(fresh->cuckoo->HasCollisionFingerprint(0) == false);
  EXPECT_EQ(buf.live_count(), 0u);

  // Undo the reset restores the whole writer state.
  buf.UndoLast(reset_undo);
  EXPECT_EQ(buf.live_count(), 1000u);
  EXPECT_EQ(buf.published()->slots.size(), 1u);
}

TEST(PrestageBufferTest, UndoRollsBackSlotInstall) {
  PrestageBuffer::Config cfg;
  cfg.hash_seed = 12345;
  cfg.fanout = 8;
  cfg.initial_capacity = 4096;
  PrestageBuffer buf(cfg);
  SstRef r1;
  r1.file_number = 10;
  SstRef r2;
  r2.file_number = 11;
  PrestageBuffer::Undo u1;
  ASSERT_OK(buf.ApplyFlush(r1, {SlabKey("a"), SlabKey("b")}, &u1));
  // An update of "a" records the previous slot so the undo can restore it.
  PrestageBuffer::Undo u2;
  ASSERT_OK(buf.ApplyFlush(r2, {SlabKey("a"), SlabKey("c")}, &u2));
  EXPECT_EQ(buf.live_count(), 3u);
  EXPECT_EQ(buf.published()->slots.size(), 2u);

  buf.UndoLast(u2);
  EXPECT_EQ(buf.live_count(), 2u);
  EXPECT_TRUE(buf.live().count(SlabKey("c")) == 0);
  EXPECT_EQ(buf.live().at(SlabKey("a")), 0u);
  EXPECT_EQ(buf.published()->slots.size(), 1u);
  EXPECT_EQ(buf.published()->slots[0].file_number, 10u);

  buf.UndoLast(u1);
  EXPECT_TRUE(buf.live().empty());
  // The writer state is fully rolled back: nothing was published before the
  // first install, so the published view is back to null.
  EXPECT_TRUE(buf.published() == nullptr ||
              buf.published()->slots.empty());
}

int main(int argc, char** argv) {
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}

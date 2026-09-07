// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
// This source code is licensed under both the GPLv2 (found in the
// COPYING file in the root directory) and Apache 2.0 License
// (found in the LICENSE.Apache file in the root directory).
//
// Unit tests for the handle-locator substrate (docs/handle_locator_design.md
// sections 15.1 and 23): 8-bit namespace, 24-bit pack/unpack, 12 B bucket
// stride, CRUD against a map oracle, collision groups (exact + pending),
// locator chunk COW, aliasing, refcounts and the PreStage handle lifecycle.

#include <gtest/gtest.h>

#include <cstring>
#include <map>
#include <random>
#include <set>
#include <string>
#include <utility>
#include <vector>

#include "table/epoch_slab/handle_types.h"
#include "table/epoch_slab/route_handle_index.h"
#include "table/epoch_slab/route_handle_locator.h"
#include "table/epoch_slab/slab_types.h"
#include "test_util/testharness.h"

namespace ROCKSDB_NAMESPACE {
namespace epoch {
namespace {

constexpr uint64_t kSeed = 0x12345678u;

std::string SlabKey(const std::string& user_key) {
  return MakeSlabLookupKey(/*cf_id=*/1, Slice(user_key));
}

SlabKeyHash HashOf(const std::string& slab_key) {
  return SlabHash(slab_key, kSeed);
}

std::string IdentOf(const std::string& slab_key) {
  const SlabKeyHash h = HashOf(slab_key);
  std::string id(sizeof(h.low64) + sizeof(h.high64), '\0');
  std::memcpy(id.data(), &h.low64, sizeof(h.low64));
  std::memcpy(id.data() + sizeof(h.low64), &h.high64, sizeof(h.high64));
  return id;
}

TEST(HandleBudgetTest, DocTableFitsEightBits) {
  // docs/handle_locator_design.md section 3.1 budget table (c_rebase = 2).
  EXPECT_OK(ValidateHandleBudget(4, 2, 2, 1));
  EXPECT_OK(ValidateHandleBudget(4, 2, 2, 2));
  EXPECT_OK(ValidateHandleBudget(4, 4, 2, 1));
  EXPECT_OK(ValidateHandleBudget(4, 4, 2, 2));
  EXPECT_OK(ValidateHandleBudget(8, 6, 2, 1));
  EXPECT_OK(ValidateHandleBudget(8, 6, 2, 2));
  EXPECT_OK(ValidateHandleBudget(4, 8, 2, 1));
  EXPECT_OK(ValidateHandleBudget(4, 8, 2, 2));
  // Over-budget topologies must fail loudly, never truncate silently.
  EXPECT_OK(ValidateHandleBudget(8, 8, 2, 2));
  EXPECT_TRUE(ValidateHandleBudget(16, 8, 2, 2).IsInvalidArgument());
  EXPECT_TRUE(ValidateHandleBudget(64, 8, 2, 2).IsInvalidArgument());
  EXPECT_TRUE(ValidateHandleBudget(0, 2, 2, 1).IsInvalidArgument());
  // Wire code is handle + 1: handle 0 is null (code 1 never stored), code 0
  // is the empty slot, so 254 is the largest allocatable handle.
  EXPECT_EQ(EncodeHandleCode(1), 2u);
  EXPECT_EQ(EncodeHandleCode(254), 255u);
  EXPECT_EQ(DecodeHandleCode(2), 1u);
  EXPECT_EQ(DecodeHandleCode(255), 254u);
}

TEST(HandlePackTest, PackUnpackRoundTrip) {
  EXPECT_EQ(HandleCuckooTraits::Pack(0xABCD, 7), (0xABCDu << 8) | 7u);
  EXPECT_EQ(HandleCuckooTraits::HintOf((0x1234u << 8) | 42u), 0x1234u);
  EXPECT_EQ(HandleCuckooTraits::FingerprintOf((0x1234u << 8) | 42u), 0x1234u);
  EXPECT_EQ(HandleCuckooTraits::CodeOf((0x1234u << 8) | 42u), 42u);
  // The largest entry still fits 24 bits.
  EXPECT_LT(HandleCuckooTraits::Pack(0xFFFF, 255), 1u << 24);
}

TEST(HandleIndexTest, BucketStrideIsTwelveBytes) {
  RouteHandleIndex index(kSeed, 1024);
  ASSERT_GT(index.bucket_count(), 0u);
  // 4 slots x 3 bytes = 12 B per bucket, 4-byte aligned, zero padding.
  EXPECT_EQ(index.SlotBytes(), index.bucket_count() * 12u);
  EXPECT_EQ(index.SlotBytes() % 4u, 0u);
  EXPECT_EQ(index.SlotCount(), index.bucket_count() * 4u);
}

TEST(HandleIndexTest, RejectsBadHandles) {
  RouteHandleIndex index(kSeed, 64);
  auto clone = index.Clone();
  EXPECT_TRUE(
      clone->Apply({RouteHandleIndex::Change{SlabKey("a"), kHandleNull, false}})
          .IsInvalidArgument());
  EXPECT_TRUE(
      clone
          ->Apply({RouteHandleIndex::Change{SlabKey("a"),
                                            static_cast<Handle>(256), false}})
          .IsInvalidArgument());
  // Removes never carry a handle.
  EXPECT_OK(clone->Apply(
      {RouteHandleIndex::Change{SlabKey("a"), kHandleNull, true}}));
  // Boundary handles are fine (254 max: 254 + 1 = code 255).
  auto ok = index.Clone();
  EXPECT_OK(ok->Apply({RouteHandleIndex::Change{SlabKey("a"), 1, false},
                       RouteHandleIndex::Change{SlabKey("b"), 254, false}}));
  EXPECT_EQ(ok->NumEntries(), 2u);
}

// Random upsert/remove stream against a std::map oracle. The model only
// tracks provably placed entries (verified by probing the writer after each
// batch); unplaced updates (pending groups) stay out of the model. Strict
// rule (no false negatives): every model key resolves to its exact handle
// under kExactHit/kCandidate, or to kUntrusted (fallback stays correct).
// Absent keys must never fabricate a kExactHit.
TEST(HandleIndexTest, OracleDifferential) {
  std::mt19937_64 rng(42);
  std::map<std::string, Handle> model;  // slab key -> handle (placed only)
  std::map<std::string, std::string> ident_to_key;  // hash128 -> slab key
  auto index = std::make_shared<RouteHandleIndex>(kSeed, 4096);
  std::function<bool(const std::string&, Handle*)> live =
      [&](const std::string& identity, Handle* h) {
        const auto it = ident_to_key.find(identity);
        if (it == ident_to_key.end()) return false;
        const auto m = model.find(it->second);
        if (m == model.end()) return false;
        *h = m->second;
        return true;
      };
  for (int round = 0; round < 30; ++round) {
    // One raw batch, then fold to last-op-per-key (mirrors Apply's own
    // collapse; the folded op is what the model tracks).
    std::vector<RouteHandleIndex::Change> batch;
    for (int i = 0; i < 100; ++i) {
      const std::string key = SlabKey("key-" + std::to_string(rng() % 600));
      ident_to_key.emplace(IdentOf(key), key);
      if (rng() % 5 == 0) {
        batch.push_back({key, kHandleNull, true});
      } else {
        batch.push_back({key, static_cast<Handle>(1 + rng() % 200), false});
      }
    }
    auto writer = index->Clone();
    RouteHandleIndex::ApplyContext ctx;
    std::vector<RouteHandleIndex::InsertFailure> failures;
    std::vector<CollisionGroupId> pending;
    ctx.failures = &failures;
    ctx.pending_discovered = &pending;
    ctx.is_live = &live;
    ASSERT_OK(writer->Apply(batch, &ctx));
    EXPECT_TRUE(failures.empty());
    EXPECT_TRUE(pending.empty());
    std::map<std::string, RouteHandleIndex::Change> folded;
    for (const auto& ch : batch) folded[ch.key] = ch;
    for (const auto& item : folded) {
      const auto& ch = item.second;
      const HandleProbe p = writer->ProbeHandle(HashOf(ch.key));
      if (ch.remove) {
        if (p.kind == HandleProbe::Kind::kCleanMiss) model.erase(ch.key);
      } else if ((p.kind == HandleProbe::Kind::kExactHit ||
                  p.kind == HandleProbe::Kind::kCandidate) &&
                 p.handle == ch.handle) {
        model[ch.key] = ch.handle;
      }
    }
    index = writer;
    SCOPED_TRACE(testing::Message() << "round=" << round);
    EXPECT_EQ(index->NumEntries(), model.size());
    for (const auto& kv : model) {
      const HandleProbe p = index->ProbeHandle(HashOf(kv.first));
      if (p.kind == HandleProbe::Kind::kExactHit ||
          p.kind == HandleProbe::Kind::kCandidate) {
        EXPECT_EQ(p.handle, kv.second) << "key=" << kv.first;
      } else {
        EXPECT_EQ(p.kind, HandleProbe::Kind::kUntrusted) << "key=" << kv.first;
      }
    }
    for (const auto& item : ident_to_key) {
      if (model.count(item.second) != 0) continue;
      const HandleProbe p = index->ProbeHandle(HashOf(item.second));
      EXPECT_NE(p.kind, HandleProbe::Kind::kExactHit)
          << "key=" << item.second;
    }
  }
}

// Finds `need` distinct slab keys sharing one CollisionGroupId.
std::vector<std::string> FindCollidingKeys(const RouteHandleIndex& index,
                                           int need) {
  std::map<CollisionGroupId, std::vector<std::string>> by_group;
  for (int i = 0; i < 500000; ++i) {
    const std::string key = SlabKey("collide-" + std::to_string(i));
    const CollisionGroupId g = index.CollisionGroup(HashOf(key));
    auto& vec = by_group[g];
    vec.push_back(key);
    if (static_cast<int>(vec.size()) >= need) return vec;
  }
  return {};
}

TEST(HandleIndexTest, ExactGroupFormationAndShrink) {
  RouteHandleIndex probe(kSeed, 64);
  const std::vector<std::string> keys = FindCollidingKeys(probe, 2);
  ASSERT_GE(keys.size(), 2u);
  const std::string ka = keys[0];
  const std::string kb = keys[1];
  RouteHandleIndex index(kSeed, 64);
  auto writer = index.Clone();
  // Both identities known from the batch: the group forms directly.
  ASSERT_OK(writer->Apply({RouteHandleIndex::Change{ka, 5, false},
                           RouteHandleIndex::Change{kb, 9, false}}));
  EXPECT_EQ(writer->ExactGroupCount(), 1u);
  EXPECT_EQ(writer->NumEntries(), 2u);
  HandleProbe pa = writer->ProbeHandle(HashOf(ka));
  EXPECT_EQ(pa.kind, HandleProbe::Kind::kExactHit);
  EXPECT_EQ(pa.handle, 5u);
  HandleProbe pb = writer->ProbeHandle(HashOf(kb));
  EXPECT_EQ(pb.kind, HandleProbe::Kind::kExactHit);
  EXPECT_EQ(pb.handle, 9u);
  // Sink-style remove shrinks the group; the removed key clean-misses.
  auto writer2 = writer->Clone();
  ASSERT_OK(writer2->Apply({RouteHandleIndex::Change{ka, kHandleNull, true}}));
  EXPECT_EQ(writer2->ExactGroupCount(), 1u);
  EXPECT_EQ(writer2->NumEntries(), 1u);
  EXPECT_EQ(writer2->ProbeHandle(HashOf(ka)).kind,
            HandleProbe::Kind::kCleanMiss);
  pb = writer2->ProbeHandle(HashOf(kb));
  EXPECT_EQ(pb.kind, HandleProbe::Kind::kExactHit);
  EXPECT_EQ(pb.handle, 9u);
  auto writer3 = writer2->Clone();
  ASSERT_OK(writer3->Apply({RouteHandleIndex::Change{kb, kHandleNull, true}}));
  EXPECT_EQ(writer3->ExactGroupCount(), 0u);
  EXPECT_EQ(writer3->NumEntries(), 0u);
  // The published writer was never mutated in place.
  EXPECT_EQ(writer->NumEntries(), 2u);
  EXPECT_EQ(writer->ExactGroupCount(), 1u);
}

TEST(HandleIndexTest, PendingGroupAndRebuildResolution) {
  RouteHandleIndex probe(kSeed, 64);
  const std::vector<std::string> keys = FindCollidingKeys(probe, 2);
  ASSERT_GE(keys.size(), 2u);
  const std::string ka = keys[0];
  const std::string kb = keys[1];
  RouteHandleIndex index(kSeed, 64);
  auto w1 = index.Clone();
  ASSERT_OK(w1->Apply({RouteHandleIndex::Change{ka, 5, false}}));
  // A colliding newcomer with unknown ownership goes pending, unplaced.
  auto w2 = w1->Clone();
  RouteHandleIndex::ApplyContext ctx;
  std::vector<CollisionGroupId> pending;
  ctx.pending_discovered = &pending;
  ASSERT_OK(w2->Apply({RouteHandleIndex::Change{kb, 9, false}}, &ctx));
  ASSERT_EQ(pending.size(), 1u);
  EXPECT_EQ(w2->PendingGroupCount(), 1u);
  EXPECT_EQ(w2->NumEntries(), 1u);
  EXPECT_EQ(w2->ProbeHandle(HashOf(ka)).kind,
            HandleProbe::Kind::kUntrusted);
  EXPECT_EQ(w2->ProbeHandle(HashOf(kb)).kind,
            HandleProbe::Kind::kUntrusted);
  // A full build with the canonical image resolves the group exactly.
  RouteHandleIndex rebuilt(kSeed, 64);
  auto w3 = rebuilt.Clone();
  std::map<std::string, Handle> live{{ka, 5}, {kb, 9}};
  std::function<bool(const std::string&, Handle*)> is_live =
      [&](const std::string& identity, Handle* h) {
        for (const auto& kv : live) {
          if (IdentOf(kv.first) == identity) {
            *h = kv.second;
            return true;
          }
        }
        return false;
      };
  RouteHandleIndex::ApplyContext ctx3;
  ctx3.is_live = &is_live;
  ASSERT_OK(w3->Apply({RouteHandleIndex::Change{ka, 5, false},
                       RouteHandleIndex::Change{kb, 9, false}},
                      &ctx3));
  EXPECT_EQ(w3->PendingGroupCount(), 0u);
  EXPECT_EQ(w3->ExactGroupCount(), 1u);
  EXPECT_EQ(w3->ProbeHandle(HashOf(ka)).handle, 5u);
  EXPECT_EQ(w3->ProbeHandle(HashOf(kb)).handle, 9u);
}

TEST(HandleIndexTest, PreexistingResidentForcesPending) {
  RouteHandleIndex probe(kSeed, 64);
  const std::vector<std::string> keys = FindCollidingKeys(probe, 3);
  ASSERT_GE(keys.size(), 3u);
  RouteHandleIndex index(kSeed, 64);
  auto w1 = index.Clone();
  // An unrelated earlier key occupies the class physically.
  ASSERT_OK(w1->Apply({RouteHandleIndex::Change{keys[0], 5, false}}));
  // A later batch with two new identities cannot recover the resident's
  // identity: the whole class goes pending.
  auto w2 = w1->Clone();
  RouteHandleIndex::ApplyContext ctx;
  std::vector<CollisionGroupId> pending;
  ctx.pending_discovered = &pending;
  ASSERT_OK(w2->Apply({RouteHandleIndex::Change{keys[1], 6, false},
                       RouteHandleIndex::Change{keys[2], 7, false}},
                      &ctx));
  EXPECT_EQ(pending.size(), 1u);
  EXPECT_EQ(w2->PendingGroupCount(), 1u);
}

TEST(LocatorDirectoryTest, ExtendRemapAndGet) {
  LocatorDirectory dir;
  LocatorDirectory next;
  ASSERT_OK(dir.ExtendAndRemap(
      3,
      {HandleRemap{1, 100, false}, HandleRemap{2, 200, false},
       HandleRemap{3, 0, true}},
      /*new_generation=*/1, &next));
  EXPECT_EQ(next.size(), 3u);
  EXPECT_EQ(next.generation(), 1u);
  EXPECT_EQ(next.Get(1).file_number, 100u);
  EXPECT_EQ(next.Get(1).state, HandleLocatorState::kFile);
  EXPECT_EQ(next.Get(2).file_number, 200u);
  EXPECT_EQ(next.Get(3).state, HandleLocatorState::kEmpty);
  // Fixed error semantics: 0, out-of-range and never-assigned are kInvalid.
  EXPECT_EQ(next.Get(0).state, HandleLocatorState::kInvalid);
  EXPECT_EQ(next.Get(4).state, HandleLocatorState::kInvalid);
  EXPECT_EQ(LocatorDirectory().Get(1).state,
            HandleLocatorState::kInvalid);
}

TEST(LocatorDirectoryTest, ChunkCowSharesUntouchedChunks) {
  LocatorDirectory dir;
  LocatorDirectory v1;
  std::vector<HandleRemap> first;
  for (Handle h = 1; h <= 130; ++h) {
    first.push_back({h, static_cast<uint64_t>(1000) + h, false});
  }
  ASSERT_OK(dir.ExtendAndRemap(130, first, 1, &v1));
  EXPECT_NE(v1.ChunkIdentity(0), nullptr);
  EXPECT_NE(v1.ChunkIdentity(1), nullptr);
  EXPECT_NE(v1.ChunkIdentity(2), nullptr);
  EXPECT_EQ(v1.ChunkIdentity(3), nullptr);
  // Remap a handle in chunk 1 only: chunks 0 and 2 must be shared.
  LocatorDirectory v2;
  ASSERT_OK(v1.ApplyRemap({HandleRemap{70, 2000, false}}, 2, &v2));
  EXPECT_EQ(v2.ChunkIdentity(0), v1.ChunkIdentity(0));
  EXPECT_NE(v2.ChunkIdentity(1), v1.ChunkIdentity(1));
  EXPECT_EQ(v2.ChunkIdentity(2), v1.ChunkIdentity(2));
  EXPECT_EQ(v2.Get(70).file_number, 2000u);
  EXPECT_EQ(v2.Get(69).file_number, 1069u);
  // The published v1 was never mutated in place.
  EXPECT_EQ(v1.Get(70).file_number, 1070u);
}

TEST(LocatorDirectoryTest, AliasAndRetire) {
  LocatorDirectory dir;
  LocatorDirectory v1;
  // Scatter merge: two input handles alias onto one output SST.
  ASSERT_OK(dir.ExtendAndRemap(
      2, {HandleRemap{1, 500, false}, HandleRemap{2, 500, false}}, 1, &v1));
  EXPECT_EQ(v1.Get(1).file_number, 500u);
  EXPECT_EQ(v1.Get(2).file_number, 500u);
  LocatorDirectory v2;
  ASSERT_OK(v1.Retire({2}, 2, &v2));
  EXPECT_EQ(v2.Get(2).state, HandleLocatorState::kRetired);
  EXPECT_EQ(v2.Get(1).state, HandleLocatorState::kFile);
}

TEST(LocatorDirectoryTest, RejectsBadDeltas) {
  LocatorDirectory dir;
  LocatorDirectory v1;
  ASSERT_OK(dir.ExtendAndRemap(2,
                               {HandleRemap{1, 100, false},
                                HandleRemap{2, 200, false}},
                               1, &v1));
  LocatorDirectory out;
  // Unsorted / duplicate handles.
  EXPECT_TRUE(
      v1.ApplyRemap({HandleRemap{2, 1, false}, HandleRemap{1, 1, false}}, 2,
                    &out)
          .IsInvalidArgument());
  EXPECT_TRUE(
      v1.ApplyRemap({HandleRemap{1, 1, false}, HandleRemap{1, 2, false}}, 2,
                    &out)
          .IsInvalidArgument());
  // Out of namespace.
  EXPECT_TRUE(v1.ApplyRemap({HandleRemap{3, 1, false}}, 2, &out)
                  .IsInvalidArgument());
  // Generation must advance.
  EXPECT_TRUE(v1.ApplyRemap({HandleRemap{1, 1, false}}, 1, &out)
                  .IsInvalidArgument());
  // kFile needs a file number.
  EXPECT_TRUE(v1.ApplyRemap({HandleRemap{1, 0, false}}, 2, &out)
                  .IsInvalidArgument());
  // Unsorted retire.
  EXPECT_TRUE(v1.Retire({2, 1}, 2, &out).IsInvalidArgument());
}

TEST(HandleRefTableTest, BatchIncDec) {
  HandleRefTable refs;
  HandleRefTable r1;
  ASSERT_OK(refs.ApplyBatch(3, {1, 1, 2}, {}, &r1));
  EXPECT_EQ(r1.Get(1), 2u);
  EXPECT_EQ(r1.Get(2), 1u);
  EXPECT_EQ(r1.Get(3), 0u);
  HandleRefTable r2;
  ASSERT_OK(r1.ApplyBatch(5, {5}, {1, 2}, &r2));
  EXPECT_EQ(r2.Get(1), 1u);
  EXPECT_EQ(r2.Get(2), 0u);
  EXPECT_EQ(r2.Get(5), 1u);
  // Namespace growth preserves old counts; the published table is intact.
  EXPECT_EQ(r1.Get(1), 2u);
  HandleRefTable out;
  EXPECT_TRUE(r2.ApplyBatch(5, {}, {2}, &out).IsInvalidArgument());
  EXPECT_TRUE(r2.ApplyBatch(5, {0}, {}, &out).IsInvalidArgument());
  EXPECT_TRUE(r2.ApplyBatch(2, {}, {}, &out).IsInvalidArgument());
}

// The PreStage handle lifecycle at substrate level (design section 15.1):
// one unpartitioned SST is aliased per touched route, then a partition
// scatter moves each route's keys onto its own handle, then a sink deletes
// and retires.
TEST(HandleLifecycleTest, PrestageFlushScatterSink) {
  const Handle kR1H1 = 1;  // route-local namespaces; same numeric value is a
  const Handle kR2H1 = 1;  // coincidence, like two routes' first handles.
  auto r1 = std::make_shared<RouteHandleIndex>(kSeed, 64);
  auto r2 = std::make_shared<RouteHandleIndex>(kSeed, 64);
  LocatorDirectory loc1;
  LocatorDirectory loc2;
  HandleRefTable refs1;
  HandleRefTable refs2;
  const std::string k1 = SlabKey("user-1");  // route 1 key
  const std::string k2 = SlabKey("user-2");  // route 2 key
  constexpr uint64_t kPrestageFile = 100;

  // ---- flush: one PreStage SST aliased onto both routes ----
  {
    auto w1 = r1->Clone();
    auto w2 = r2->Clone();
    ASSERT_OK(w1->Apply({RouteHandleIndex::Change{k1, kR1H1, false}}));
    ASSERT_OK(w2->Apply({RouteHandleIndex::Change{k2, kR2H1, false}}));
    r1 = w1;
    r2 = w2;
    LocatorDirectory n1;
    LocatorDirectory n2;
    ASSERT_OK(loc1.ExtendAndRemap(1, {HandleRemap{kR1H1, kPrestageFile, false}},
                                  1, &n1));
    ASSERT_OK(loc2.ExtendAndRemap(1, {HandleRemap{kR2H1, kPrestageFile, false}},
                                  1, &n2));
    loc1 = n1;
    loc2 = n2;
    HandleRefTable f1;
    HandleRefTable f2;
    ASSERT_OK(refs1.ApplyBatch(1, {kR1H1}, {}, &f1));
    ASSERT_OK(refs2.ApplyBatch(1, {kR2H1}, {}, &f2));
    refs1 = f1;
    refs2 = f2;
  }
  // Single probe per route reaches the shared PreStage SST.
  EXPECT_EQ(r1->ProbeHandle(HashOf(k1)).handle, kR1H1);
  EXPECT_EQ(loc1.Get(kR1H1).file_number, kPrestageFile);
  EXPECT_EQ(loc2.Get(kR2H1).file_number, kPrestageFile);

  // ---- scatter: per-route partition outputs get fresh handles ----
  constexpr uint64_t kPartFile1 = 201;
  constexpr uint64_t kPartFile2 = 202;
  {
    // Updates of live keys: ownership resolves through the canonical image.
    std::function<bool(const std::string&, Handle*)> live1 =
        [&](const std::string& identity, Handle* h) {
          if (identity == IdentOf(k1)) {
            *h = kR1H1;
            return true;
          }
          return false;
        };
    std::function<bool(const std::string&, Handle*)> live2 =
        [&](const std::string& identity, Handle* h) {
          if (identity == IdentOf(k2)) {
            *h = kR2H1;
            return true;
          }
          return false;
        };
    auto w1 = r1->Clone();
    auto w2 = r2->Clone();
    RouteHandleIndex::ApplyContext ctx1;
    RouteHandleIndex::ApplyContext ctx2;
    ctx1.is_live = &live1;
    ctx2.is_live = &live2;
    ASSERT_OK(w1->Apply({RouteHandleIndex::Change{k1, 2, false}}, &ctx1));
    ASSERT_OK(w2->Apply({RouteHandleIndex::Change{k2, 2, false}}, &ctx2));
    r1 = w1;
    r2 = w2;
    LocatorDirectory n1;
    LocatorDirectory n2;
    ASSERT_OK(loc1.ExtendAndRemap(2, {HandleRemap{2, kPartFile1, false}}, 2,
                                  &n1));
    ASSERT_OK(loc2.ExtendAndRemap(2, {HandleRemap{2, kPartFile2, false}}, 2,
                                  &n2));
    loc1 = n1;
    loc2 = n2;
    HandleRefTable f1;
    HandleRefTable f2;
    ASSERT_OK(refs1.ApplyBatch(2, {2}, {kR1H1}, &f1));
    ASSERT_OK(refs2.ApplyBatch(2, {2}, {kR2H1}, &f2));
    refs1 = f1;
    refs2 = f2;
  }
  EXPECT_EQ(r1->ProbeHandle(HashOf(k1)).handle, 2u);
  EXPECT_EQ(loc1.Get(2).file_number, kPartFile1);
  EXPECT_EQ(loc2.Get(2).file_number, kPartFile2);
  EXPECT_EQ(refs1.Get(kR1H1), 0u);
  // Retire the drained PreStage handles.
  {
    LocatorDirectory n1;
    LocatorDirectory n2;
    ASSERT_OK(loc1.Retire({kR1H1}, 3, &n1));
    ASSERT_OK(loc2.Retire({kR2H1}, 3, &n2));
    loc1 = n1;
    loc2 = n2;
  }
  EXPECT_EQ(loc1.Get(kR1H1).state, HandleLocatorState::kRetired);

  // ---- sink: the key enters the bottom, entry deleted, handle retired ----
  {
    // Removes prove ownership through the canonical image, like updates.
    std::function<bool(const std::string&, Handle*)> live1 =
        [&](const std::string& identity, Handle* h) {
          if (identity == IdentOf(k1)) {
            *h = 2;
            return true;
          }
          return false;
        };
    auto w1 = r1->Clone();
    RouteHandleIndex::ApplyContext ctx1;
    ctx1.is_live = &live1;
    ASSERT_OK(
        w1->Apply({RouteHandleIndex::Change{k1, kHandleNull, true}}, &ctx1));
    r1 = w1;
    HandleRefTable f1;
    ASSERT_OK(refs1.ApplyBatch(2, {}, {2}, &f1));
    refs1 = f1;
    LocatorDirectory n1;
    ASSERT_OK(loc1.Retire({2}, 4, &n1));
    loc1 = n1;
  }
  EXPECT_EQ(r1->ProbeHandle(HashOf(k1)).kind,
            HandleProbe::Kind::kCleanMiss);
  EXPECT_EQ(refs1.Get(2), 0u);
  EXPECT_EQ(loc1.Get(2).state, HandleLocatorState::kRetired);
  // The other route is untouched.
  EXPECT_EQ(r2->ProbeHandle(HashOf(k2)).handle, 2u);
  EXPECT_EQ(loc2.Get(2).file_number, kPartFile2);
}

}  // namespace
}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}

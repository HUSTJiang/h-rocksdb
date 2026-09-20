// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
// This source code is licensed under both the GPLv2 (found in the
// COPYING file in the root directory) and Apache 2.0 License
// (found in the LICENSE.Apache file in the root directory).
//
// Unit tests for the handle-locator substrate (docs/handle_locator_design.md
// sections 15.1 and 23): 8-bit namespace, 24-bit pack/unpack, 12 B bucket
// stride, CRUD against a map oracle, blind newest-wins replace, tombstone
// markers, precise (fp, h) deletes, locator chunk COW, aliasing, refcounts
// and the stage flush/scatter/sink handle lifecycle.

#include <gtest/gtest.h>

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

TEST(HandleCodeTest, WireCodeRoundTrip) {
  // Wire code is handle + 1: handle 0 is null (code 1 is the tombstone
  // marker, never a stored handle), code 0 is the empty slot, so 254 is the
  // largest allocatable handle.
  EXPECT_EQ(EncodeHandleCode(1), 2u);
  EXPECT_EQ(EncodeHandleCode(254), 255u);
  EXPECT_EQ(DecodeHandleCode(2), 1u);
  EXPECT_EQ(DecodeHandleCode(255), 254u);
  EXPECT_EQ(DecodeHandleCode(static_cast<uint8_t>(kHandleCodeMarker)),
            kHandleNull);
}

TEST(HandlePackTest, PackUnpackRoundTrip) {
  EXPECT_EQ(HandleCuckooTraits::Pack(0xABCD, 7), (0xABCDu << 8) | 7u);
  EXPECT_EQ(HandleCuckooTraits::HintOf((0x1234u << 8) | 42u), 0x1234u);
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
  // A null-handle remove of an absent key is a no-op, not an error.
  EXPECT_OK(clone->Apply(
      {RouteHandleIndex::Change{SlabKey("a"), kHandleNull, true}}));
  // Boundary handles are fine (254 max: 254 + 1 = code 255).
  auto ok = index.Clone();
  EXPECT_OK(ok->Apply({RouteHandleIndex::Change{SlabKey("a"), 1, false},
                       RouteHandleIndex::Change{SlabKey("b"), 254, false}}));
  EXPECT_EQ(ok->NumEntries(), 2u);
}

// Class identity of a key: (fingerprint, b1, b2). Same (fp, aux) always
// yields the same class, so grouping by the packed (fp, aux) word is exact.
uint32_t ClassOf(const std::string& slab_key) {
  const SlabKeyHash h = HashOf(slab_key);
  return (static_cast<uint32_t>(HandleFingerprint(h.high64)) << 16) |
         HandleAuxBits(h.high64);
}

// Key universe with pairwise-distinct fingerprints (deterministic scan).
// Distinct fp implies distinct classes, so every key owns its slot alone:
// no cross-key replace/seal is possible and the model below is exact.
std::vector<std::string> UniqueFpUniverse(const std::string& prefix, int n) {
  std::vector<std::string> out;
  std::set<uint16_t> seen;
  for (int i = 0; static_cast<int>(out.size()) < n; ++i) {
    const std::string key = SlabKey(prefix + std::to_string(i));
    const uint16_t fp = HandleFingerprint(HashOf(key).high64);
    if (seen.insert(fp).second) out.push_back(key);
  }
  return out;
}
// Random upsert/remove stream against a per-key oracle. Batch keys come
// from a fingerprint-unique universe, so cross-key interference is
// impossible by construction and the model mirrors Apply op-for-op in raw
// batch order: upsert sets the handle, null-remove seals a present key,
// dual-remove seals only on handle match (production sink shape).
TEST(HandleIndexTest, OracleDifferential) {
  const std::vector<std::string> universe = UniqueFpUniverse("ou-", 600);
  ASSERT_EQ(universe.size(), 600u);
  std::mt19937_64 rng(42);
  // slab key -> handle (kHandleNull models the sealed marker state).
  std::map<std::string, Handle> model;
  std::map<std::string, Handle> last_put;
  auto index = std::make_shared<RouteHandleIndex>(kSeed, 4096);
  for (int round = 0; round < 30; ++round) {
    std::vector<RouteHandleIndex::Change> batch;
    for (int i = 0; i < 100; ++i) {
      const std::string key = universe[rng() % universe.size()];
      const uint64_t dice = rng() % 10;
      if (dice < 2) {
        batch.push_back({key, kHandleNull, true});
      } else if (dice < 3) {
        const auto it = last_put.find(key);
        const Handle h = it == last_put.end() ? kHandleNull : it->second;
        batch.push_back({key, h, true});
      } else {
        const Handle h = static_cast<Handle>(1 + rng() % 200);
        batch.push_back({key, h, false});
        last_put[key] = h;
      }
    }
    auto writer = index->Clone();
    RouteHandleIndex::ApplyContext ctx;
    std::vector<RouteHandleIndex::InsertFailure> failures;
    ctx.failures = &failures;
    ASSERT_OK(writer->Apply(batch, &ctx));
    EXPECT_TRUE(failures.empty());
    std::set<std::string> touched;
    for (const auto& ch : batch) {
      touched.insert(ch.key);
      if (!ch.remove) {
        model[ch.key] = ch.handle;
      } else if (ch.handle == kHandleNull) {
        const auto it = model.find(ch.key);
        if (it != model.end()) it->second = kHandleNull;
      } else {
        const auto it = model.find(ch.key);
        if (it != model.end() && it->second == ch.handle) {
          it->second = kHandleNull;
        }
      }
    }
    for (const auto& key : touched) {
      const HandleProbe p = writer->ProbeHandle(HashOf(key));
      const auto it = model.find(key);
      if (it == model.end()) {
        EXPECT_EQ(p.kind, HandleProbe::Kind::kCleanMiss)
            << "round=" << round << " key=" << key;
      } else if (it->second == kHandleNull) {
        EXPECT_EQ(p.kind, HandleProbe::Kind::kUntrusted)
            << "round=" << round << " key=" << key;
      } else {
        ASSERT_EQ(p.kind, HandleProbe::Kind::kCandidate)
            << "round=" << round << " key=" << key;
        EXPECT_EQ(p.handle, it->second) << "round=" << round << " key=" << key;
      }
    }
    index = writer;
    SCOPED_TRACE(testing::Message() << "round=" << round);
    EXPECT_EQ(index->NumEntries(), model.size());
    uint64_t markers = 0;
    for (const auto& kv : model) {
      if (kv.second == kHandleNull) ++markers;
    }
    // Logical size stays honest: live = entries - markers.
    EXPECT_EQ(index->MarkerSlots(), markers);
  }
}

// Finds `need` distinct slab keys sharing one (fp, aux) class.
std::vector<std::string> FindCollidingKeys(const RouteHandleIndex& index,
                                           int need) {
  (void)index;
  std::map<uint32_t, std::vector<std::string>> by_class;
  for (int i = 0; i < 500000; ++i) {
    const std::string key = SlabKey("collide-" + std::to_string(i));
    auto& vec = by_class[ClassOf(key)];
    vec.push_back(key);
    if (static_cast<int>(vec.size()) >= need) return vec;
  }
  return {};
}

TEST(HandleIndexTest, BlindReplaceLastWriterWins) {
  RouteHandleIndex probe(kSeed, 64);
  const std::vector<std::string> keys = FindCollidingKeys(probe, 2);
  ASSERT_GE(keys.size(), 2u);
  const std::string ka = keys[0];
  const std::string kb = keys[1];
  RouteHandleIndex index(kSeed, 64);
  auto writer = index.Clone();
  // Same class, two writers: the newest wins the single slot.
  ASSERT_OK(writer->Apply({RouteHandleIndex::Change{ka, 5, false},
                           RouteHandleIndex::Change{kb, 9, false}}));
  EXPECT_EQ(writer->NumEntries(), 1u);
  HandleProbe pa = writer->ProbeHandle(HashOf(ka));
  EXPECT_EQ(pa.kind, HandleProbe::Kind::kCandidate);
  // Shared fate: ka reads kb's handle; the SST full-key check arbitrates
  // (miss + fallback), so this is slow-correct, never silent loss.
  EXPECT_EQ(pa.handle, 9u);
  HandleProbe pb = writer->ProbeHandle(HashOf(kb));
  EXPECT_EQ(pb.kind, HandleProbe::Kind::kCandidate);
  EXPECT_EQ(pb.handle, 9u);
  // A null-handle remove seals the class with the marker; both keys fall
  // back, and the slot stays counted.
  auto writer2 = writer->Clone();
  ASSERT_OK(writer2->Apply({RouteHandleIndex::Change{ka, kHandleNull, true}}));
  EXPECT_EQ(writer2->NumEntries(), 1u);
  EXPECT_EQ(writer2->MarkerSlots(), 1u);
  EXPECT_EQ(writer2->ProbeHandle(HashOf(ka)).kind,
            HandleProbe::Kind::kUntrusted);
  EXPECT_EQ(writer2->ProbeHandle(HashOf(kb)).kind,
            HandleProbe::Kind::kUntrusted);
  // A later upsert overwrites the marker (marker lifecycle is automatic).
  auto writer3 = writer2->Clone();
  ASSERT_OK(writer3->Apply({RouteHandleIndex::Change{kb, 7, false}}));
  EXPECT_EQ(writer3->NumEntries(), 1u);
  EXPECT_EQ(writer3->MarkerSlots(), 0u);
  pb = writer3->ProbeHandle(HashOf(kb));
  EXPECT_EQ(pb.kind, HandleProbe::Kind::kCandidate);
  EXPECT_EQ(pb.handle, 7u);
  // The published writers were never mutated in place.
  EXPECT_EQ(writer->NumEntries(), 1u);
  EXPECT_EQ(writer->ProbeHandle(HashOf(kb)).handle, 9u);
  EXPECT_EQ(writer2->ProbeHandle(HashOf(ka)).kind,
            HandleProbe::Kind::kUntrusted);
}

TEST(HandleIndexTest, CollidingNewcomerReplacesWithoutPending) {
  RouteHandleIndex probe(kSeed, 64);
  const std::vector<std::string> keys = FindCollidingKeys(probe, 2);
  ASSERT_GE(keys.size(), 2u);
  const std::string ka = keys[0];
  const std::string kb = keys[1];
  RouteHandleIndex index(kSeed, 64);
  auto w1 = index.Clone();
  ASSERT_OK(w1->Apply({RouteHandleIndex::Change{ka, 5, false}}));
  // A colliding newcomer blindly replaces: no pending, no failure, the loser
  // reads via fallback. Exactly one slot is occupied.
  auto w2 = w1->Clone();
  RouteHandleIndex::ApplyContext ctx;
  std::vector<RouteHandleIndex::InsertFailure> failures;
  ctx.failures = &failures;
  ASSERT_OK(w2->Apply({RouteHandleIndex::Change{kb, 9, false}}, &ctx));
  EXPECT_TRUE(failures.empty());
  EXPECT_EQ(w2->NumEntries(), 1u);
  EXPECT_EQ(w2->ProbeHandle(HashOf(ka)).handle, 9u);
  EXPECT_EQ(w2->ProbeHandle(HashOf(kb)).handle, 9u);
  // A fresh build over the same image reaches the identical state: recovery
  // and online rebuild are the same keyless function.
  RouteHandleIndex rebuilt(kSeed, 64);
  auto w3 = rebuilt.Clone();
  ASSERT_OK(w3->Apply({RouteHandleIndex::Change{ka, 5, false},
                       RouteHandleIndex::Change{kb, 9, false}}));
  EXPECT_EQ(w3->NumEntries(), 1u);
  EXPECT_EQ(w3->ProbeHandle(HashOf(ka)).handle, 9u);
  EXPECT_EQ(w3->ProbeHandle(HashOf(kb)).handle, 9u);
}

TEST(HandleIndexTest, PreciseDeleteSealsOnlyMatchingHandle) {
  RouteHandleIndex probe(kSeed, 64);
  const std::vector<std::string> keys = FindCollidingKeys(probe, 2);
  ASSERT_GE(keys.size(), 2u);
  RouteHandleIndex index(kSeed, 64);
  auto w1 = index.Clone();
  // An unrelated earlier key occupies the class physically.
  ASSERT_OK(w1->Apply({RouteHandleIndex::Change{keys[0], 5, false}}));
  // Isolation guard: the bystander key must not share the class fp, so all
  // expectations below are exact (no scan-order coincidence possible).
  std::string bystander = SlabKey("unrelated-0");
  for (int i = 1;
       HandleFingerprint(HashOf(bystander).high64) ==
           HandleFingerprint(HashOf(keys[0]).high64);
       ++i) {
    bystander = SlabKey("unrelated-" + std::to_string(i));
  }
  // A colliding upsert replaces; an unrelated key in the same batch still
  // places cleanly.
  auto w2 = w1->Clone();
  ASSERT_OK(w2->Apply({RouteHandleIndex::Change{keys[1], 6, false},
                       RouteHandleIndex::Change{bystander, 7, false}}));
  EXPECT_EQ(w2->NumEntries(), 2u);
  EXPECT_EQ(w2->ProbeHandle(HashOf(keys[1])).handle, 6u);
  EXPECT_EQ(w2->ProbeHandle(HashOf(bystander)).handle, 7u);
  // A remove naming the stored handle seals the class (sink merge pass).
  auto w3 = w2->Clone();
  ASSERT_OK(
      w3->Apply({RouteHandleIndex::Change{keys[1], 6, true}}));
  EXPECT_EQ(w3->NumEntries(), 2u);
  EXPECT_EQ(w3->ProbeHandle(HashOf(keys[1])).kind,
            HandleProbe::Kind::kUntrusted);
  EXPECT_EQ(w3->ProbeHandle(HashOf(bystander)).handle, 7u);
  // A remove naming a handle the slot does not carry leaves it untouched
  // (re-homed/collided entry): no seal, no count change.
  auto w4 = w3->Clone();
  ASSERT_OK(w4->Apply({RouteHandleIndex::Change{bystander, 99, true}}));
  EXPECT_EQ(w4->ProbeHandle(HashOf(bystander)).handle, 7u);
  // A remove of an absent key is a no-op (no marker is fabricated). The
  // probe key avoids both fps, so the expected clean miss is exact.
  std::string ghost = SlabKey("never-inserted");
  for (int i = 1;
       HandleFingerprint(HashOf(ghost).high64) ==
               HandleFingerprint(HashOf(keys[0]).high64) ||
           HandleFingerprint(HashOf(ghost).high64) ==
               HandleFingerprint(HashOf(bystander).high64);
       ++i) {
    ghost = SlabKey("never-inserted-" + std::to_string(i));
  }
  auto w5 = w4->Clone();
  ASSERT_OK(w5->Apply({RouteHandleIndex::Change{ghost, 8, true}}));
  EXPECT_EQ(w5->ProbeHandle(HashOf(ghost)).kind,
            HandleProbe::Kind::kCleanMiss);
}

TEST(HandleIndexTest, RemoveCompactHandlesRemovesOnlyMatchingEntries) {
  // Isolation guard: pairwise-distinct fps, so every probe below is exact.
  std::vector<std::string> keys;
  std::set<uint16_t> seen_fp;
  for (int i = 0; static_cast<int>(keys.size()) < 3; ++i) {
    const std::string k = SlabKey("compact-remove-" + std::to_string(i));
    if (seen_fp.insert(HandleFingerprint(HashOf(k).high64)).second) {
      keys.push_back(k);
    }
  }
  ASSERT_EQ(keys.size(), 3u);
  RouteHandleIndex index(kSeed, 64);
  auto w = index.Clone();
  ASSERT_OK(w->Apply({RouteHandleIndex::Change{keys[0], 5, false},
                      RouteHandleIndex::Change{keys[1], 6, false},
                      RouteHandleIndex::Change{keys[2], 7, false}}));
  EXPECT_EQ(w->NumEntries(), 3u);
  EXPECT_EQ(w->MarkerSlots(), 0u);
  auto change_for = [](const std::string& k, Handle h) {
    const SlabKeyHash hash = HashOf(k);
    return RouteHandleIndex::CompactChange{
        HandleFingerprint(hash.high64), HandleAuxBits(hash.high64), h};
  };
  // The locator's retired-handle set is the removal authority: a compact
  // entry whose stored handle is not retired keeps serving even when its
  // sealed witness names another handle.
  EXPECT_EQ(w->RemoveCompactHandles({change_for(keys[0], 6)}, {6u}), 0u);
  EXPECT_EQ(w->ProbeHandle(HashOf(keys[0])).handle, 5u);
  // The identity's resident entry carries a retired handle: the bucket slot is
  // sealed with a marker instead of zeroed, because the slot may also serve
  // fingerprint-aliased identities whose newest records live elsewhere. Every
  // probe of the class therefore falls back; zeroing would have produced an
  // authoritative clean miss for such an alias (the fixed false negative).
  EXPECT_EQ(w->RemoveCompactHandles({change_for(keys[1], 6)}, {6u}), 1u);
  EXPECT_EQ(w->ProbeHandle(HashOf(keys[1])).kind,
            HandleProbe::Kind::kUntrusted);
  EXPECT_EQ(w->MarkerSlots(), 1u);
  EXPECT_EQ(w->ProbeHandle(HashOf(keys[0])).handle, 5u);
  EXPECT_EQ(w->ProbeHandle(HashOf(keys[2])).handle, 7u);
  EXPECT_EQ(w->NumEntries(), 3u);
  // The witness handle stored in the side block is ignored: retirement keys
  // off the resident entry's handle against the retired set. Absent handles
  // and invalid/null records retire nothing.
  EXPECT_EQ(w->RemoveCompactHandles({change_for(keys[2], 123)}, {9u, 255u}),
            0u);
  EXPECT_EQ(w->ProbeHandle(HashOf(keys[2])).handle, 7u);
  EXPECT_EQ(w->RemoveCompactHandles({change_for(keys[2], 123)}, {7u}), 1u);
  EXPECT_EQ(w->ProbeHandle(HashOf(keys[2])).kind,
            HandleProbe::Kind::kUntrusted);
  EXPECT_EQ(w->MarkerSlots(), 2u);
  // An empty retired set retires nothing, and retiring an already-sealed
  // class is a no-op.
  EXPECT_EQ(w->RemoveCompactHandles({change_for(keys[0], 5)}, {}), 0u);
  EXPECT_EQ(w->ProbeHandle(HashOf(keys[0])).handle, 5u);
  EXPECT_EQ(w->RemoveCompactHandles({change_for(keys[1], 6)}, {6u}), 0u);
  // A later record of a sealed class resurrects the slot (markers are
  // cuckoo-level tombstones, not structural removals).
  ASSERT_OK(w->Apply({RouteHandleIndex::Change{keys[1], 9, false}}));
  EXPECT_EQ(w->MarkerSlots(), 1u);
  EXPECT_EQ(w->ProbeHandle(HashOf(keys[1])).handle, 9u);
}

TEST(HandleIndexTest, RemapCompactHandlesRewritesOnlyConsumedResidents) {
  // Handle retire on file death (docs section 9): a scatter output rewrites
  // exactly the resident entries that still name a consumed file; entries
  // already re-homed by a concurrent writer (handle not consumed) and absent
  // identities are skipped without insert or dirty marking.
  std::vector<std::string> keys;
  std::set<uint16_t> seen_fp;
  for (int i = 0; static_cast<int>(keys.size()) < 3; ++i) {
    const std::string k = SlabKey("compact-remap-" + std::to_string(i));
    if (seen_fp.insert(HandleFingerprint(HashOf(k).high64)).second) {
      keys.push_back(k);
    }
  }
  ASSERT_EQ(keys.size(), 3u);
  RouteHandleIndex index(kSeed, 64);
  auto w = index.Clone();
  ASSERT_OK(w->Apply({RouteHandleIndex::Change{keys[0], 5, false},
                      RouteHandleIndex::Change{keys[1], 6, false},
                      RouteHandleIndex::Change{keys[2], 7, false}}));
  auto remap_for = [](const std::string& k, Handle h) {
    const SlabKeyHash hash = HashOf(k);
    return RouteHandleIndex::CompactChange{
        HandleFingerprint(hash.high64), HandleAuxBits(hash.high64), h};
  };
  // keys[0] is consumed -> rewritten to the output handle 9; keys[1] was
  // re-homed by a concurrent flush (resident 6 not consumed) -> untouched.
  EXPECT_EQ(w->RemapCompactHandles({remap_for(keys[0], 9), remap_for(keys[1], 9)},
                                   {5u}),
            1u);
  EXPECT_EQ(w->ProbeHandle(HashOf(keys[0])).handle, 9u);
  EXPECT_EQ(w->ProbeHandle(HashOf(keys[1])).handle, 6u);
  EXPECT_EQ(w->NumEntries(), 3u);
  // Absent identities and null/out-of-range replacement handles are no-ops.
  const std::string absent = SlabKey("compact-remap-absent");
  EXPECT_EQ(w->RemapCompactHandles({remap_for(absent, 9)}, {7u}), 0u);
  EXPECT_EQ(w->RemapCompactHandles({remap_for(keys[2], kHandleNull)}, {7u}), 0u);
  EXPECT_EQ(w->ProbeHandle(HashOf(keys[2])).handle, 7u);
  // An empty consumed set (or empty records) rewrites nothing.
  EXPECT_EQ(w->RemapCompactHandles({remap_for(keys[2], 9)}, {}), 0u);
  EXPECT_EQ(w->RemapCompactHandles({}, {7u}), 0u);
  EXPECT_EQ(w->ProbeHandle(HashOf(keys[2])).handle, 7u);
}

TEST(LocatorDirectoryTest, ExtendRemapAndGet) {
  LocatorDirectory dir;
  LocatorDirectory next;
  ASSERT_OK(dir.ExtendAndRemap(
      3, {HandleRemap{1, 100}, HandleRemap{2, 200}, HandleRemap{3, 300}},
      /*new_generation=*/1, &next));
  EXPECT_EQ(next.size(), 3u);
  EXPECT_EQ(next.generation(), 1u);
  EXPECT_EQ(next.Get(1).file_number, 100u);
  EXPECT_EQ(next.Get(1).state, HandleLocatorState::kFile);
  EXPECT_EQ(next.Get(2).file_number, 200u);
  EXPECT_EQ(next.Get(3).state, HandleLocatorState::kFile);
  EXPECT_EQ(next.Get(3).file_number, 300u);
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
    first.push_back({h, static_cast<uint64_t>(1000) + h});
  }
  ASSERT_OK(dir.ExtendAndRemap(130, first, 1, &v1));
  EXPECT_NE(v1.ChunkIdentity(0), nullptr);
  EXPECT_NE(v1.ChunkIdentity(1), nullptr);
  EXPECT_NE(v1.ChunkIdentity(2), nullptr);
  EXPECT_EQ(v1.ChunkIdentity(3), nullptr);
  // Remap a handle in chunk 1 only: chunks 0 and 2 must be shared.
  LocatorDirectory v2;
  ASSERT_OK(v1.ApplyRemap({HandleRemap{70, 2000}}, 2, &v2));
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
      2, {HandleRemap{1, 500}, HandleRemap{2, 500}}, 1, &v1));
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
                               {HandleRemap{1, 100},
                                HandleRemap{2, 200}},
                               1, &v1));
  LocatorDirectory out;
  // Unsorted / duplicate handles.
  EXPECT_TRUE(
      v1.ApplyRemap({HandleRemap{2, 1}, HandleRemap{1, 1}}, 2,
                    &out)
          .IsInvalidArgument());
  EXPECT_TRUE(
      v1.ApplyRemap({HandleRemap{1, 1}, HandleRemap{1, 2}}, 2,
                    &out)
          .IsInvalidArgument());
  // Out of namespace.
  EXPECT_TRUE(v1.ApplyRemap({HandleRemap{3, 1}}, 2, &out)
                  .IsInvalidArgument());
  // Generation must advance.
  EXPECT_TRUE(v1.ApplyRemap({HandleRemap{1, 1}}, 1, &out)
                  .IsInvalidArgument());
  // A remap needs a file number.
  EXPECT_TRUE(v1.ApplyRemap({HandleRemap{1, 0}}, 2, &out)
                  .IsInvalidArgument());
  // Unsorted retire.
  EXPECT_TRUE(v1.Retire({2, 1}, 2, &out).IsInvalidArgument());
}

// The stage handle lifecycle at substrate level: a stage SST is indexed per
// touched route, scatter moves each route's keys to its output handle, and a
// sink retires the handle once the key enters bottom.
TEST(HandleLifecycleTest, StageFlushScatterSink) {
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
  constexpr uint64_t kStageFile = 100;

  // ---- flush: one stage SST aliased onto both routes ----
  {
    auto w1 = r1->Clone();
    auto w2 = r2->Clone();
    ASSERT_OK(w1->Apply({RouteHandleIndex::Change{k1, kR1H1, false}}));
    ASSERT_OK(w2->Apply({RouteHandleIndex::Change{k2, kR2H1, false}}));
    r1 = w1;
    r2 = w2;
    LocatorDirectory n1;
    LocatorDirectory n2;
    ASSERT_OK(loc1.ExtendAndRemap(1, {HandleRemap{kR1H1, kStageFile}},
                                  1, &n1));
    ASSERT_OK(loc2.ExtendAndRemap(1, {HandleRemap{kR2H1, kStageFile}},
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
  // Single probe per route reaches the shared stage SST.
  EXPECT_EQ(r1->ProbeHandle(HashOf(k1)).handle, kR1H1);
  EXPECT_EQ(loc1.Get(kR1H1).file_number, kStageFile);
  EXPECT_EQ(loc2.Get(kR2H1).file_number, kStageFile);

  // ---- scatter: per-route partition outputs get fresh handles (blind
  // replace needs no liveness oracle) ----
  constexpr uint64_t kPartFile1 = 201;
  constexpr uint64_t kPartFile2 = 202;
  {
    auto w1 = r1->Clone();
    auto w2 = r2->Clone();
    ASSERT_OK(w1->Apply({RouteHandleIndex::Change{k1, 2, false}}));
    ASSERT_OK(w2->Apply({RouteHandleIndex::Change{k2, 2, false}}));
    r1 = w1;
    r2 = w2;
    LocatorDirectory n1;
    LocatorDirectory n2;
    ASSERT_OK(loc1.ExtendAndRemap(2, {HandleRemap{2, kPartFile1}}, 2,
                                  &n1));
    ASSERT_OK(loc2.ExtendAndRemap(2, {HandleRemap{2, kPartFile2}}, 2,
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
  // Retire the drained stage handles.
  {
    LocatorDirectory n1;
    LocatorDirectory n2;
    ASSERT_OK(loc1.Retire({kR1H1}, 3, &n1));
    ASSERT_OK(loc2.Retire({kR2H1}, 3, &n2));
    loc1 = n1;
    loc2 = n2;
  }
  EXPECT_EQ(loc1.Get(kR1H1).state, HandleLocatorState::kRetired);

  // ---- sink: the key enters the bottom, the entry is sealed with the
  // precise (fp, h) delete, the handle retires ----
  {
    auto w1 = r1->Clone();
    // A remove naming a foreign handle is a no-op (re-homed entry guard).
    ASSERT_OK(
        w1->Apply({RouteHandleIndex::Change{k1, 99, true}}));
    EXPECT_EQ(w1->ProbeHandle(HashOf(k1)).handle, 2u);
    // The precise delete seals the class; reads fall back to the bottom.
    ASSERT_OK(w1->Apply({RouteHandleIndex::Change{k1, 2, true}}));
    r1 = w1;
    HandleRefTable f1;
    ASSERT_OK(refs1.ApplyBatch(2, {}, {2}, &f1));
    refs1 = f1;
    LocatorDirectory n1;
    ASSERT_OK(loc1.Retire({2}, 4, &n1));
    loc1 = n1;
  }
  EXPECT_EQ(r1->ProbeHandle(HashOf(k1)).kind,
            HandleProbe::Kind::kUntrusted);
  EXPECT_EQ(refs1.Get(2), 0u);
  EXPECT_EQ(loc1.Get(2).state, HandleLocatorState::kRetired);
  // The other route is untouched.
  EXPECT_EQ(r2->ProbeHandle(HashOf(k2)).handle, 2u);
  EXPECT_EQ(loc2.Get(2).file_number, kPartFile2);
}

// G3-1: bucket placement is a pure function of the fingerprint, so a 3B
// side block (fingerprint + handle code) rebuilds placement without keys.
TEST(HandleIndexTest, PlacementDependsOnFingerprintAndAux) {
  RouteHandleIndex index(kSeed, 4096);
  // Same (fingerprint, aux) always yields the same buckets (determinism is
  // exact, no search needed).
  const SlabKeyHash h0 = HashOf(SlabKey("placement-anchor"));
  uint64_t a1 = 0, a2 = 0, b1 = 0, b2 = 0;
  index.CandidateBuckets(h0, &a1, &a2);
  index.CandidateBuckets(h0, &b1, &b2);
  EXPECT_EQ(a1, b1);
  EXPECT_EQ(a2, b2);
  // Same fingerprint with different aux selects disjoint reflection orbits
  // (D-001'): one fingerprint fixes the pivot, the aux stream selects the
  // orbit ordinal, and distinct ordinals cannot share a bucket. Collect
  // same-fp keys and require wide spread; the only same-pair coincidence is an
  // orbit collision (same ordinal), which is a benign full-key collision
  // class.
  const uint16_t want = HandleFingerprint(HashOf(SlabKey("placement-anchor")).high64);
  std::vector<std::string> same_fp;
  for (uint64_t i = 0; i < 1000000 && same_fp.size() < 15; ++i) {
    std::string cand = SlabKey("placement-" + std::to_string(i));
    if (cand == SlabKey("placement-anchor")) continue;
    if (HandleFingerprint(HashOf(cand).high64) == want) same_fp.push_back(cand);
  }
  ASSERT_GE(same_fp.size(), 12u);
  std::set<uint64_t> same_fp_b1;
  std::vector<std::pair<uint64_t, uint64_t>> same_fp_pairs;
  for (const auto& k : same_fp) {
    uint64_t x1 = 0, x2 = 0;
    index.CandidateBuckets(HashOf(k), &x1, &x2);
    same_fp_b1.insert(x1);
    for (const auto& prior : same_fp_pairs) {
      const bool identical = (prior.first == x1 && prior.second == x2) ||
                             (prior.first == x2 && prior.second == x1);
      if (identical) continue;
      EXPECT_NE(prior.first, x1);
      EXPECT_NE(prior.first, x2);
      EXPECT_NE(prior.second, x1);
      EXPECT_NE(prior.second, x2);
    }
    same_fp_pairs.push_back({x1, x2});
  }
  // 15 balls into 569+ bins: fewer than 12 distinct bins is ~3e-8 likely.
  EXPECT_GE(same_fp_b1.size(), 12u);
  // Distinct fingerprints spread across buckets (b1 == b2 is legal for a
  // single key; the core skips the duplicate probe).
  std::set<uint64_t> seen_b1;
  for (uint64_t i = 0; i < 5000; ++i) {
    uint64_t x1 = 0, x2 = 0;
    index.CandidateBuckets(HashOf(SlabKey("spread-" + std::to_string(i))), &x1,
                           &x2);
    seen_b1.insert(x1);
  }
  EXPECT_GT(seen_b1.size(), 100u);
}

// Bulk insert/find smoke under fingerprint-derived addressing: keys come
// from a fingerprint-unique universe, so every placed key probes back to
// exactly its handle (SST-decided candidate), with zero cross-talk.
TEST(HandleIndexTest, BulkInsertFindStable) {
  const std::vector<std::string> universe = UniqueFpUniverse("bulk-u-", 20000);
  ASSERT_EQ(universe.size(), 20000u);
  RouteHandleIndex index(kSeed, 65536);
  auto w = index.Clone();
  std::vector<RouteHandleIndex::Change> changes;
  for (uint64_t i = 0; i < universe.size(); ++i) {
    changes.push_back(RouteHandleIndex::Change{
        universe[i], static_cast<Handle>(1 + (i % 254)), false});
  }
  RouteHandleIndex::ApplyContext ctx;
  std::vector<RouteHandleIndex::InsertFailure> failures;
  ctx.failures = &failures;
  ASSERT_OK(w->Apply(changes, &ctx));
  EXPECT_TRUE(failures.empty());
  EXPECT_EQ(w->NumEntries(), universe.size());
  EXPECT_EQ(w->MarkerSlots(), 0u);
  for (uint64_t i = 0; i < universe.size(); ++i) {
    HandleProbe p = w->ProbeHandle(HashOf(universe[i]));
    ASSERT_EQ(p.kind, HandleProbe::Kind::kCandidate) << "i=" << i;
    EXPECT_EQ(p.handle, static_cast<Handle>(1 + (i % 254))) << "i=" << i;
  }
}

// The static seal-time twin must agree bit-for-bit with the resident table:
// recovery seals and replays placements without a funded index.
TEST(HandleIndexTest, StaticCandidateBucketsMatchInstance) {
  RouteHandleIndex index(kSeed, 4096);
  const uint64_t buckets = index.bucket_count();
  ASSERT_GT(buckets, 0u);
  // D-001 identity floor lock: the twin consumes (fingerprint, aux) and must
  // agree bit-for-bit, including aux == 0 (legal bucket input).
  std::mt19937_64 rng(kSeed ^ 0x9e3779b97f4a7c15ull);
  for (uint64_t i = 0; i < 20000; ++i) {
    const SlabKeyHash h{rng(), rng()};
    const uint16_t fp = HandleFingerprint(h.high64);
    const uint16_t aux = HandleAuxBits(h.high64);
    uint64_t a1 = 0, a2 = 0, b1 = 0, b2 = 0;
    index.CandidateBuckets(h, &a1, &a2);
    RouteHandleIndex::CandidateBucketsFor(buckets, fp, aux, &b1, &b2);
    EXPECT_EQ(a1, b1) << "i=" << i;
    EXPECT_EQ(a2, b2) << "i=" << i;
  }
  // Degenerate and odd counts stay in range and deterministic.
  for (uint64_t b : {0u, 1u, 2u, 3u, 7u, 100u, 65535u}) {
    uint64_t x1 = 0, x2 = 0, y1 = 0, y2 = 0;
    RouteHandleIndex::CandidateBucketsFor(b, 12345, 0, &x1, &x2);
    RouteHandleIndex::CandidateBucketsFor(b, 12345, 0, &y1, &y2);
    EXPECT_EQ(x1, y1);
    EXPECT_EQ(x2, y2);
    if (b == 0) {
      EXPECT_EQ(x1, 0u);
      EXPECT_EQ(x2, 0u);
    } else {
      EXPECT_LT(x1, b);
      EXPECT_LT(x2, b);
    }
  }
}

}  // namespace
}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}

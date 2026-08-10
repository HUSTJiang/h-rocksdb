#include "util/hash_cuckoo_filter_manager.h"

#include <algorithm>
#include <array>
#include <atomic>
#include <future>
#include <limits>
#include <memory>
#include <string>
#include <thread>
#include <unordered_set>
#include <vector>

#include "db/version_set.h"
#include "kse_helper.h"
#include "rocksdb/comparator.h"
#include "rocksdb/env.h"
#include "rocksdb/options.h"
#include "test_util/testharness.h"
#include "test_util/sync_point.h"
#include "util/hash_key_adapter.h"
#include "util/hash_tree_routing.h"

namespace ROCKSDB_NAMESPACE {

class HashCuckooFilterManagerTest : public testing::Test {
 protected:
  Env* env_ = Env::Default();
};

namespace {

struct FilterUpsert {
  uint32_t partition_id;
  uint64_t filter_key;
  uint16_t kse_value;
};

using FilterDelete = std::pair<uint32_t, uint64_t>;

std::shared_ptr<HashFilterVersionState> ApplyFilterDelta(
    const HashCuckooFilterManager* mgr,
    const std::shared_ptr<HashFilterVersionState>& base_state,
    const uint64_t generation, std::initializer_list<FilterUpsert> upserts,
    std::initializer_list<FilterDelete> deletes = {}) {
  HashFilterDelta delta;
  for (const auto& [partition_id, filter_key, kse_value] : upserts) {
    delta.AddUpsert(partition_id, filter_key, KSE{kse_value});
  }
  for (const auto& [partition_id, hash_key] : deletes) {
    delta.AddDelete(partition_id, hash_key);
  }
  return mgr->ApplyDelta(base_state, delta, generation);
}

void AssertLookupHit(const HashCuckooFilterManager* mgr,
                     const std::shared_ptr<HashFilterVersionState>& state,
                     const uint32_t partition_id, const uint64_t filter_key,
                     const uint16_t expected_kse) {
  KSE kse{};
  ASSERT_EQ(mgr->LookupInFilter(state, partition_id, filter_key, &kse),
            HashFilterLookupResult::kHit);
  ASSERT_EQ(kse.value, expected_kse);
}

void AssertLookupMiss(const HashCuckooFilterManager* mgr,
                      const std::shared_ptr<HashFilterVersionState>& state,
                      uint32_t partition_id, uint64_t filter_key) {
  ASSERT_EQ(mgr->LookupInFilter(state, partition_id, filter_key, nullptr),
            HashFilterLookupResult::kMiss);
}

std::shared_ptr<const CuckooFilter> MakeSharedFilter(
    std::initializer_list<std::pair<uint64_t, uint16_t>> items) {
  CuckooFilter filter(32);
  for (const auto& [item, kse_value] : items) {
    EXPECT_EQ(cuckoofilter::Ok, filter.Add(/*item=*/item, KSE{kse_value}));
  }
  return std::shared_ptr<const CuckooFilter>(std::move(filter.Clone()));
}

}  // namespace

TEST_F(HashCuckooFilterManagerTest, ApplyDeltaMaintainsVersionIsolation) {
  HashCuckooFilterManager mgr(/*default_capacity=*/10000);
  const auto base = mgr.NewVersionState(/*generation=*/0);
  ASSERT_EQ(base->generation, 0U);

  const auto v1 =
      ApplyFilterDelta(&mgr, base, /*generation=*/1,
                       {{/*partition_id=*/0, /*hash_key=*/50, /*kse=*/42},
                        {/*partition_id=*/1, /*hash_key=*/1050, /*kse=*/99},
                        {/*partition_id=*/0, /*hash_key=*/123, /*kse=*/11}});
  const auto v2 = ApplyFilterDelta(&mgr, v1, /*generation=*/2,
                                   {{/*partition_id=*/0, /*hash_key=*/123,
                                     /*kse=*/22}},
                                   {{/*partition_id=*/1, /*hash_key=*/1050}});
  ASSERT_EQ(v1->generation, 1U);
  ASSERT_EQ(v2->generation, 2U);

  AssertLookupHit(&mgr, v1, /*partition_id=*/0, /*hash_key=*/50, /*kse=*/42);
  AssertLookupHit(&mgr, v1, /*partition_id=*/1, /*hash_key=*/1050,
                  /*kse=*/99);
  AssertLookupHit(&mgr, v1, /*partition_id=*/0, /*hash_key=*/123, /*kse=*/11);
  AssertLookupMiss(&mgr, v1, /*partition_id=*/0, /*hash_key=*/9999);
  AssertLookupMiss(&mgr, v1, /*partition_id=*/999, /*hash_key=*/0);

  AssertLookupHit(&mgr, v2, /*partition_id=*/0, /*hash_key=*/123, /*kse=*/22);
  ASSERT_EQ(mgr.LookupInFilter(v2, /*partition_id=*/1,
                               /*filter_key=*/1050, nullptr),
            HashFilterLookupResult::kUnavailable);
}

TEST_F(HashCuckooFilterManagerTest,
       ExactRouteEncodingKeepsSameTagEntriesAndUpdatesTheirOwnSlots) {
  // Find two different raw hashes with the same 16-bit tag. Their edges must
  // remain distinct, otherwise a tag-only update/delete would corrupt one of
  // them. A 1M-key filter has 2^18 buckets and can encode every uint32 hash.
  CuckooFilter probe(/*max_num_keys=*/1000000);
  constexpr uint64_t kFirstHash = 0;
  ASSERT_EQ(cuckoofilter::Ok, probe.Add(kFirstHash, KSE{11}));

  std::array<CuckooFilter::SlotMatch, CuckooFilter::kMaxSlotMatches> matches;
  size_t first_match_count = 0;
  ASSERT_EQ(cuckoofilter::Ok,
            probe.FindAll(kFirstHash, matches.data(), matches.size(),
                          &first_match_count));
  ASSERT_EQ(first_match_count, 1U);
  const uint32_t shared_tag = matches[0].tag;

  uint64_t second_hash = 0;
  bool found = false;
  for (uint64_t candidate = (uint64_t{1} << 16);
       candidate <= std::numeric_limits<uint32_t>::max(); ++candidate) {
    ASSERT_EQ(cuckoofilter::Ok, probe.Add(candidate, KSE{22}));
    size_t match_count = 0;
    ASSERT_EQ(cuckoofilter::Ok,
              probe.FindAll(candidate, matches.data(), matches.size(),
                            &match_count));
    ASSERT_EQ(match_count, 1U);
    if (matches[0].tag == shared_tag) {
      second_hash = candidate;
      found = true;
      break;
    }
    ASSERT_EQ(cuckoofilter::Ok, probe.DeleteAt(matches[0]));
  }
  ASSERT_TRUE(found);

  size_t first_count = 0;
  size_t second_count = 0;
  ASSERT_EQ(cuckoofilter::Ok,
            probe.FindAll(kFirstHash, matches.data(), matches.size(),
                          &first_count));
  ASSERT_EQ(first_count, 1U);
  ASSERT_EQ(matches[0].data.kse.value, 11U);
  ASSERT_EQ(cuckoofilter::Ok,
            probe.FindAll(second_hash, matches.data(), matches.size(),
                          &second_count));
  ASSERT_EQ(second_count, 1U);
  ASSERT_EQ(matches[0].data.kse.value, 22U);

  const size_t size_before_update = probe.Size();
  const auto second_match = matches[0];
  ASSERT_EQ(cuckoofilter::Ok,
            probe.UpdateAt(second_match, HashFilterEntry(KSE{44})));
  ASSERT_EQ(probe.Size(), size_before_update);
  ASSERT_EQ(cuckoofilter::Ok,
            probe.FindAll(second_hash, matches.data(), matches.size(),
                          &second_count));
  ASSERT_EQ(second_count, 1U);
  ASSERT_EQ(matches[0].data.kse.value, 44U);

  bool insert_attempted = true;
  ASSERT_EQ(cuckoofilter::Ok,
            probe.UpsertUniqueExact(second_hash, HashFilterEntry(KSE{55}),
                                    &insert_attempted));
  ASSERT_FALSE(insert_attempted);
  ASSERT_EQ(probe.Size(), size_before_update);
  ASSERT_EQ(cuckoofilter::Ok,
            probe.FindAll(second_hash, matches.data(), matches.size(),
                          &second_count));
  ASSERT_EQ(second_count, 1U);
  ASSERT_EQ(matches[0].data.kse.value, 55U);

  const uint64_t third_hash = second_hash + 1;
  ASSERT_EQ(cuckoofilter::Ok,
            probe.UpsertUniqueExact(third_hash, HashFilterEntry(KSE{66}),
                                    &insert_attempted));
  ASSERT_TRUE(insert_attempted);
  ASSERT_EQ(probe.Size(), size_before_update + 1);

  HashCuckooFilterManager mgr(/*default_capacity=*/1000000);
  HashFilterDelta initial_delta;
  initial_delta.AddUpsert(/*partition_id=*/0, kFirstHash, KSE{11});
  initial_delta.AddUpsert(/*partition_id=*/0, second_hash, KSE{22});
  const auto initial = mgr.ApplyDelta(mgr.NewVersionState(/*generation=*/0),
                                      initial_delta, /*generation=*/1);
  AssertLookupHit(&mgr, initial, /*partition_id=*/0, kFirstHash, /*kse=*/11);
  AssertLookupHit(&mgr, initial, /*partition_id=*/0, second_hash,
                  /*kse=*/22);

  HashFilterDelta update_delta;
  update_delta.AddUpsert(/*partition_id=*/0, kFirstHash, KSE{33});
  const auto updated = mgr.ApplyDelta(initial, update_delta,
                                      /*generation=*/2);
  AssertLookupHit(&mgr, updated, /*partition_id=*/0, kFirstHash,
                  /*kse=*/33);
  AssertLookupHit(&mgr, updated, /*partition_id=*/0, second_hash,
                  /*kse=*/22);
}

TEST_F(HashCuckooFilterManagerTest,
       PartitionLocalRouteEncodingFitsMediumCapacityAndSurvivesSnapshot) {
  // F=4 level-0 routing fixes two leading raw-hash bits, leaving a 30-bit
  // suffix. With 65,536 configured keys the existing 4-slot table has 32,768
  // buckets, whose 16-bit tag+edge identity space covers 99.9985% of it.
  CuckooFilter filter(/*max_num_keys=*/65536,
                      /*exact_route_hash_bits=*/30);
  constexpr uint32_t kPartitionPrefix = 0xc0000000U;
  for (uint32_t suffix = 0; suffix < 65536; ++suffix) {
    ASSERT_EQ(cuckoofilter::Ok,
              filter.Add(static_cast<uint64_t>(kPartitionPrefix | suffix),
                         KSE{static_cast<uint16_t>(suffix)}));
  }
  ASSERT_EQ(filter.Size(), 65536U);
  ASSERT_TRUE(filter.CanEncodeExactHash32RouteItem(
      static_cast<uint64_t>(kPartitionPrefix | 0x01234567U)));
  ASSERT_EQ(filter.ExactRouteHashBits(), 30U);

  std::string snapshot;
  ASSERT_OK(filter.SerializeSnapshot(&snapshot));
  std::unique_ptr<CuckooFilter> restored;
  ASSERT_OK(CuckooFilter::DeserializeSnapshot(snapshot, &restored));
  ASSERT_NE(restored, nullptr);
  ASSERT_EQ(restored->ExactRouteHashBits(), 30U);
  ASSERT_TRUE(restored->SpreadsExactRouteDomain());
  HashFilterEntry entry;
  ASSERT_EQ(cuckoofilter::Ok,
            restored->Contain(static_cast<uint64_t>(kPartitionPrefix | 17U),
                              &entry));
  ASSERT_EQ(entry.kse.value, 17U);
}

TEST_F(HashCuckooFilterManagerTest,
       PartitionLocalEncodingUsesConfiguredCapacityAcrossHashLevels) {
  constexpr size_t kCapacity = 131072;
  constexpr uint32_t kMultiplier = 0x5bd1e995U;

  for (const uint8_t hash_bits : {uint8_t{30}, uint8_t{28}, uint8_t{26}}) {
    CuckooFilter filter(kCapacity, hash_bits);
    const uint32_t suffix_mask = (uint32_t{1} << hash_bits) - 1;
    const uint32_t partition_prefix = ~suffix_mask;
    for (uint32_t i = 0; i < kCapacity; ++i) {
      const uint32_t suffix = (i * kMultiplier + 0x9e3779b9U) & suffix_mask;
      ASSERT_EQ(cuckoofilter::Ok,
                filter.Add(static_cast<uint64_t>(partition_prefix | suffix),
                           KSE{static_cast<uint16_t>(i)}));
    }
    ASSERT_EQ(filter.Size(), kCapacity);
    ASSERT_FALSE(filter.HasVictim());
    ASSERT_FALSE(filter.HasRejectedInserts());
  }
}

TEST_F(HashCuckooFilterManagerTest,
       PartitionLocalEncodingRetainsCapacityAcrossDeleteInsertChurn) {
  constexpr size_t kCapacity = 131072;
  constexpr size_t kBatch = kCapacity / 3;
  constexpr uint32_t kSuffixMask = (uint32_t{1} << 30) - 1;
  constexpr uint32_t kPartitionPrefix = ~kSuffixMask;
  constexpr uint32_t kMultiplier = 0x5bd1e995U;
  CuckooFilter filter(kCapacity, /*exact_route_hash_bits=*/30);

  const auto key_for = [](const uint32_t i) {
    return static_cast<uint64_t>(
        kPartitionPrefix |
        ((i * kMultiplier + 0x85ebca6bU) & kSuffixMask));
  };
  for (uint32_t i = 0; i < 3 * kBatch; ++i) {
    ASSERT_EQ(cuckoofilter::Ok,
              filter.Add(key_for(i), KSE{static_cast<uint16_t>(i)}));
  }
  for (uint32_t round = 0; round < 3; ++round) {
    const uint32_t delete_begin = round * kBatch;
    const uint32_t insert_begin = (round + 3) * kBatch;
    for (uint32_t i = 0; i < kBatch; ++i) {
      ASSERT_EQ(cuckoofilter::Ok, filter.Delete(key_for(delete_begin + i)));
      ASSERT_EQ(cuckoofilter::Ok,
                filter.Add(key_for(insert_begin + i),
                           KSE{static_cast<uint16_t>(insert_begin + i)}));
    }
    ASSERT_FALSE(filter.HasVictim());
    ASSERT_FALSE(filter.HasRejectedInserts());
  }
  ASSERT_EQ(filter.Size(), 3 * kBatch);
}

TEST_F(HashCuckooFilterManagerTest,
       HashCollisionMarkerMakesOnlyItsPartitionBitUnavailable) {
  HashCuckooFilterManager mgr(/*default_capacity=*/10000);
  constexpr uint32_t kPartition = 7;
  constexpr uint64_t kCollisionHash = 0x12345678U;
  constexpr uint64_t kCleanHash = 0x1234U;

  HashFilterDelta delta;
  delta.AddUpsert(kPartition, kCollisionHash, KSE{11});
  delta.AddUpsert(kPartition, kCleanHash, KSE{12});
  delta.RecordHashCollision(kPartition, kCollisionHash);
  const auto state = mgr.ApplyDelta(mgr.NewVersionState(/*generation=*/0),
                                    delta, /*generation=*/1);

  ASSERT_FALSE(state->IsBucketMissAuthoritative(kPartition, kCollisionHash));
  ASSERT_EQ(mgr.LookupInFilter(state, kPartition, kCollisionHash, nullptr),
            HashFilterLookupResult::kUnavailable);
  AssertLookupHit(&mgr, state, kPartition, kCleanHash, /*kse=*/12);
  ASSERT_EQ(mgr.LookupInFilter(state, kPartition + 1, kCollisionHash,
                               nullptr),
            HashFilterLookupResult::kMiss);
}

TEST_F(HashCuckooFilterManagerTest,
       ApplyDeltaUsesExplicitFanoutBeforeStorageInfoIsPrepared) {
  HashCuckooFilterManager mgr(/*default_capacity=*/65536);
  constexpr uint32_t kPartition = 0;
  constexpr uint64_t kRawHash = 0xc0123456U;
  HashFilterDelta delta;
  delta.AddUpsert(kPartition, kRawHash, KSE{7});

  const auto state = mgr.ApplyDelta(mgr.NewVersionState(/*generation=*/0),
                                    delta, /*generation=*/1,
                                    /*storage_info=*/nullptr,
                                    /*hash_fanout=*/4);
  const auto filter = state->FindPartitionBaseFilter(kPartition);
  ASSERT_NE(filter, nullptr);
  ASSERT_EQ(filter->ExactRouteHashBits(), 30U);
  AssertLookupHit(&mgr, state, kPartition, kRawHash, /*kse=*/7);
}

TEST_F(HashCuckooFilterManagerTest,
       ApplyDeltaExpandsF2FilterForFullRouteSuffix) {
  // F=2 level-0 routing leaves 31 hash bits. A nominal capacity of 100,000
  // otherwise allocates only 32,768 buckets, which cannot encode this valid
  // high suffix and would silently turn its route entry into a miss.
  HashCuckooFilterManager mgr(/*default_capacity=*/100000);
  constexpr uint32_t kPartition = 1;
  constexpr uint64_t kRawHash = 0xfbf7b239U;
  HashFilterDelta delta;
  delta.AddUpsert(kPartition, kRawHash, KSE{7});

  const auto state = mgr.ApplyDelta(mgr.NewVersionState(/*generation=*/0),
                                    delta, /*generation=*/1,
                                    /*storage_info=*/nullptr,
                                    /*hash_fanout=*/2);
  const auto filter = state->FindPartitionBaseFilter(kPartition);
  ASSERT_NE(filter, nullptr);
  ASSERT_EQ(filter->ExactRouteHashBits(), 31U);
  AssertLookupHit(&mgr, state, kPartition, kRawHash, /*kse=*/7);
}

TEST_F(HashCuckooFilterManagerTest,
       CompactionStyleMoveKeepsNewSourceWhenSourceChanged) {
  HashCuckooFilterManager mgr(/*default_capacity=*/10000);

  auto state = ApplyFilterDelta(&mgr, mgr.NewVersionState(/*generation=*/0),
                                /*generation=*/1,
                                {{/*partition_id=*/0, /*hash_key=*/100,
                                  /*kse=*/11}});
  // Simulate a newer flush updating the same key in the source partition.
  state = ApplyFilterDelta(&mgr, state, /*generation=*/2,
                           {{/*partition_id=*/0, /*hash_key=*/100,
                             /*kse=*/22}});

  HashFilterDelta stale_compaction_delta;
  stale_compaction_delta.AddDeleteIfMatch(/*partition_id=*/0, /*hash_key=*/100,
                                          HashFilterEntry(KSE{11}),
                                          /*no_older_same_hash_route=*/true);
  stale_compaction_delta.AddUpsert(/*partition_id=*/1, /*hash_key=*/100,
                                   KSE{11});

  const auto next_state = mgr.ApplyDelta(state, stale_compaction_delta,
                                         /*generation=*/3);
  AssertLookupHit(&mgr, next_state, /*partition_id=*/0, /*hash_key=*/100,
                  /*kse=*/22);
  AssertLookupHit(&mgr, next_state, /*partition_id=*/1, /*hash_key=*/100,
                  /*kse=*/11);
}

TEST_F(HashCuckooFilterManagerTest,
       CompactionStyleMoveDeletesSourceWhenSourceMatches) {
  HashCuckooFilterManager mgr(/*default_capacity=*/10000);

  const auto state = ApplyFilterDelta(
      &mgr, mgr.NewVersionState(/*generation=*/0),
      /*generation=*/1,
      {{/*partition_id=*/0, /*hash_key=*/100, /*kse=*/11}});

  HashFilterDelta compaction_delta;
  compaction_delta.AddDeleteIfMatch(/*partition_id=*/0, /*hash_key=*/100,
                                    HashFilterEntry(KSE{11}),
                                    /*no_older_same_hash_route=*/true);
  compaction_delta.AddUpsert(/*partition_id=*/1, /*hash_key=*/100, KSE{11});

  const auto next_state = mgr.ApplyDelta(state, compaction_delta,
                                         /*generation=*/2);
  ASSERT_TRUE(next_state->IsBucketMissAuthoritative(
      /*partition_id=*/0,
      HashKeyAdapter::MakeFilterKey(/*hash_value=*/100)));
  AssertLookupHit(&mgr, next_state, /*partition_id=*/1, /*hash_key=*/100,
                  /*kse=*/11);
}

TEST_F(HashCuckooFilterManagerTest,
       DeleteWithoutOldestInputProofMarksHashCollision) {
  HashCuckooFilterManager mgr(/*default_capacity=*/10000);

  const auto state = ApplyFilterDelta(
      &mgr, mgr.NewVersionState(/*generation=*/0),
      /*generation=*/1,
      {{/*partition_id=*/0, /*hash_key=*/100, /*kse=*/11}});

  HashFilterDelta delta;
  delta.AddDeleteIfMatch(/*partition_id=*/0, /*hash_key=*/100, KSE{11});

  const auto next_state = mgr.ApplyDelta(state, delta, /*generation=*/2);
  ASSERT_FALSE(next_state->IsBucketMissAuthoritative(
      /*partition_id=*/0,
      HashKeyAdapter::MakeFilterKey(/*hash_value=*/100)));
}

TEST_F(HashCuckooFilterManagerTest,
       MergeFromCombinesPartitionsAndLatestUpsertWins) {
  HashCuckooFilterManager mgr(/*default_capacity=*/10000);

  HashFilterDelta left;
  left.AddUpsert(/*partition_id=*/0, /*hash_key=*/50, KSE{11});
  left.AddUpsert(/*partition_id=*/1, /*hash_key=*/100, KSE{21});

  HashFilterDelta right;
  right.AddDelete(/*partition_id=*/0, /*hash_key=*/50);
  right.AddUpsert(/*partition_id=*/0, /*hash_key=*/50, KSE{12});
  right.AddUpsert(/*partition_id=*/2, /*hash_key=*/200, KSE{31});

  left.MergeFrom(right);

  auto state = mgr.ApplyDelta(mgr.NewVersionState(/*generation=*/0), left,
                              /*generation=*/1);
  ASSERT_EQ(state->generation, 1U);
  AssertLookupHit(&mgr, state, /*partition_id=*/0, /*hash_key=*/50,
                  /*kse=*/12);
  AssertLookupHit(&mgr, state, /*partition_id=*/1, /*hash_key=*/100,
                  /*kse=*/21);
  AssertLookupHit(&mgr, state, /*partition_id=*/2, /*hash_key=*/200,
                  /*kse=*/31);
}

TEST_F(HashCuckooFilterManagerTest, ApplyDeltaDropsEmptyPartitionFilters) {
  HashCuckooFilterManager mgr(/*default_capacity=*/10000);

  const auto state = ApplyFilterDelta(
  &mgr, mgr.NewVersionState(/*generation=*/0),
      /*generation=*/1,
      {{/*partition_id=*/5, /*hash_key=*/101, /*kse=*/17},
       {/*partition_id=*/5, /*hash_key=*/102, /*kse=*/19}});
  const auto emptied =
      ApplyFilterDelta(&mgr, state, /*generation=*/2, {},
                       {{/*partition_id=*/5, /*hash_key=*/101},
                        {/*partition_id=*/5, /*hash_key=*/102}});

  ASSERT_FALSE(emptied->IsBucketMissAuthoritative(
      /*partition_id=*/5,
      HashKeyAdapter::MakeFilterKey(/*hash_value=*/101)));
  const auto [filter_partitions, filter_entries, filter_bytes] =
      mgr.GetVersionStateMemoryStats(emptied);
  ASSERT_EQ(filter_partitions, 0U);
  ASSERT_EQ(filter_entries, 0U);
  ASSERT_EQ(filter_bytes, emptied->BucketMissCacheBytes());
}

TEST_F(HashCuckooFilterManagerTest, PruneToActivePartitionsDropsStaleState) {
  HashCuckooFilterManager mgr(/*default_capacity=*/10000);

  constexpr uint32_t kActivePartition = 3;
  constexpr uint32_t kStalePartition = 9;
  constexpr uint64_t kActiveOverflowKey = 111;
  constexpr uint64_t kStaleOverflowKey = 222;

  auto state = std::make_shared<HashFilterVersionState>(
      /*generation=*/1,
      /*bucket_miss_bucket_counts=*/std::vector<size_t>{64});

  auto active_filter = std::make_shared<CuckooFilter>(32);
  ASSERT_EQ(cuckoofilter::Ok, active_filter->Add(/*item=*/101, KSE{7}));
  state->SetPartitionBaseFilter(kActivePartition, active_filter);
  state->RecordBucketMissInexact(kActivePartition, kActiveOverflowKey);

  auto stale_filter = std::make_shared<CuckooFilter>(32);
  ASSERT_EQ(cuckoofilter::Ok, stale_filter->Add(/*item=*/201, KSE{9}));
  state->SetPartitionBaseFilter(kStalePartition, stale_filter);
  state->RecordBucketMissInexact(kStalePartition, kStaleOverflowKey);
  state->MarkPartitionInexactMiss(kStalePartition);
  state->MarkPartitionUnavailable(kStalePartition);

  const std::unordered_set<uint32_t> active_partitions = {kActivePartition};
  ASSERT_TRUE(state->HasInactivePartitionState(active_partitions));

  state->PruneToActivePartitions(active_partitions);

  ASSERT_FALSE(state->HasInactivePartitionState(active_partitions));

  const auto active_it = state->partitions.find(kActivePartition);
  ASSERT_NE(active_it, state->partitions.end());
  ASSERT_NE(active_it->second, nullptr);
  HashFilterEntry entry;
  ASSERT_EQ(cuckoofilter::Ok, active_it->second->Contain(101, &entry));
  ASSERT_EQ(KSE{7}, entry.kse);
  ASSERT_FALSE(state->IsBucketMissAuthoritative(kActivePartition,
                                                kActiveOverflowKey));
  ASSERT_EQ(1U, state->BucketMissSetCount(kActivePartition));

  ASSERT_EQ(state->partitions.end(), state->partitions.find(kStalePartition));
  ASSERT_TRUE(state->IsPartitionMissAuthoritative(kStalePartition));
  ASSERT_TRUE(state->IsBucketMissAuthoritative(kStalePartition,
                                               kStaleOverflowKey));
  ASSERT_EQ(0U, state->BucketMissSetCount(kStalePartition));

  const HashFilterMemoryStats memory_stats =
      mgr.GetVersionStateMemoryStats(state);
  ASSERT_EQ(1U, memory_stats.filter_partitions);
  ASSERT_EQ(1U, memory_stats.filter_entries);
}

TEST_F(HashCuckooFilterManagerTest, LookupsAndLoadedFilterMemoryStats) {
  HashCuckooFilterManager mgr(/*default_capacity=*/10000);

  auto state = ApplyFilterDelta(
  &mgr, mgr.NewVersionState(/*generation=*/0),
      /*generation=*/1,
      {{/*partition_id=*/3, /*hash_key=*/101, /*kse=*/17},
       {/*partition_id=*/3, /*hash_key=*/102, /*kse=*/19}});

  KSE kse{};
  ASSERT_EQ(
      mgr.LookupInFilter(state, /*partition_id=*/3, /*hash_key=*/101, &kse),
      HashFilterLookupResult::kHit);
  ASSERT_EQ(kse.value, 17);
  ASSERT_EQ(
      mgr.LookupInFilter(state, /*partition_id=*/3, /*hash_key=*/999, nullptr),
      HashFilterLookupResult::kMiss);
  auto empty_state = mgr.NewVersionState(/*generation=*/1);
  ASSERT_EQ(mgr.LookupInFilter(empty_state, /*partition_id=*/99,
                               /*hash_key=*/123, nullptr),
            HashFilterLookupResult::kMiss);
  ASSERT_EQ(mgr.LookupInFilter(state, /*partition_id=*/7, /*hash_key=*/123,
                               nullptr),
            HashFilterLookupResult::kMiss);
  ASSERT_EQ(mgr.LookupInFilter(nullptr, /*partition_id=*/99,
                               /*hash_key=*/123, nullptr),
            HashFilterLookupResult::kUnavailable);

  const HashFilterMemoryStats memory_stats =
      mgr.GetVersionStateMemoryStats(state);
  ASSERT_EQ(memory_stats.filter_partitions, 1U);
  ASSERT_EQ(memory_stats.filter_entries, 2U);
  ASSERT_GT(memory_stats.filter_bytes, 0U);
}

TEST_F(HashCuckooFilterManagerTest, CapacityOverflowTracksDrops) {
  HashCuckooFilterManager mgr(/*default_capacity=*/16);

  HashFilterDelta delta;
  for (uint64_t i = 0; i < 1000; ++i) {
    delta.AddUpsert(/*partition_id=*/0, i, KSE{0});
  }
  const auto state = mgr.ApplyDelta(mgr.NewVersionState(/*generation=*/0),
                                    delta, /*generation=*/1);
  ASSERT_NE(state, nullptr);

  ASSERT_TRUE(state->IsPartitionMissAuthoritative(/*partition_id=*/0));
  ASSERT_TRUE(state->HasBucketMissEntries());

  bool found_overflowed_key = false;
  for (uint64_t i = 0; i < 1000; ++i) {
    KSE kse{};
    if (mgr.LookupInFilter(state, /*partition_id=*/0, i, &kse) ==
        HashFilterLookupResult::kMiss) {
      ASSERT_FALSE(state->IsBucketMissAuthoritative(/*partition_id=*/0, i));
      found_overflowed_key = true;
      break;
    }
  }
  ASSERT_TRUE(found_overflowed_key);
}

TEST_F(HashCuckooFilterManagerTest,
       UnencodableHashMarksItsOverflowBitEvenWhenFilterStaysEmpty) {
  HashCuckooFilterManager mgr(/*default_capacity=*/16);
  CuckooFilter probe(/*max_num_keys=*/16);
  uint64_t unencodable_key = uint64_t{1} << 16;
  while (probe.CanEncodeExactHash32RouteItem(unencodable_key)) {
    ++unencodable_key;
  }

  HashFilterDelta delta;
  delta.AddUpsert(/*partition_id=*/0, unencodable_key, KSE{17});
  const auto state = mgr.ApplyDelta(mgr.NewVersionState(/*generation=*/0),
                                    delta, /*generation=*/1);
  ASSERT_NE(state, nullptr);
  ASSERT_FALSE(state->IsBucketMissAuthoritative(/*partition_id=*/0,
                                                unencodable_key));
  ASSERT_FALSE(state->HasHashCollision(/*partition_id=*/0, unencodable_key));
}

TEST_F(HashCuckooFilterManagerTest,
     BucketMissBitsetFootprintTracksCapacity) {
  HashCuckooFilterManager tiny_mgr(/*default_capacity=*/1);
  HashCuckooFilterManager non_power_two_mgr(/*default_capacity=*/1000000);
  HashCuckooFilterManager power_two_mgr(/*default_capacity=*/1048576);
  HashFilterManagerRuntimeOptions runtime_options;
  runtime_options.bucket_miss_bitset_capacity_by_level = {123};
  HashCuckooFilterManager configured_mgr(
      /*capacity_by_level=*/{1000000}, runtime_options);

  const auto tiny = tiny_mgr.NewVersionState(/*generation=*/0);
  const auto non_power_two = non_power_two_mgr.NewVersionState(/*generation=*/0);
  const auto power_two = power_two_mgr.NewVersionState(/*generation=*/0);
  const auto configured = configured_mgr.NewVersionState(/*generation=*/0);

  ASSERT_EQ(tiny->BucketMissBucketCount(/*partition_id=*/0), 4U);
  ASSERT_EQ(non_power_two->BucketMissBucketCount(/*partition_id=*/0),
            4000000U);
  ASSERT_EQ(power_two->BucketMissBucketCount(/*partition_id=*/0), 4194304U);
  ASSERT_EQ(configured->BucketMissBucketCount(/*partition_id=*/0), 123U);

  ASSERT_EQ(tiny->BucketMissCacheBytes(), 0U);
  ASSERT_EQ(non_power_two->BucketMissCacheBytes(), 0U);
  ASSERT_EQ(power_two->BucketMissCacheBytes(), 0U);

  tiny->RecordBucketMissInexact(/*partition_id=*/0, /*filter_key=*/123);
  non_power_two->RecordBucketMissInexact(/*partition_id=*/0,
                                         /*filter_key=*/123);
  power_two->RecordBucketMissInexact(/*partition_id=*/0, /*filter_key=*/123);

  ASSERT_GT(tiny->BucketMissCacheBytes(), 0U);
  ASSERT_LT(tiny->BucketMissCacheBytes(),
            non_power_two->BucketMissCacheBytes());
  ASSERT_LT(non_power_two->BucketMissCacheBytes(),
            power_two->BucketMissCacheBytes());

  const size_t before = non_power_two->BucketMissCacheBytes();
  non_power_two->RecordBucketMissInexact(/*partition_id=*/0,
                                         /*filter_key=*/456);
  ASSERT_EQ(non_power_two->BucketMissCacheBytes(), before);
}

TEST_F(HashCuckooFilterManagerTest, CapacityAndBitsetProfilesFollowLevel) {
  HashFilterManagerRuntimeOptions runtime_options;
  runtime_options.bucket_miss_bitset_capacity_by_level = {8, 16, 24};
  HashCuckooFilterManager mgr(/*capacity_by_level=*/{100, 200, 300},
                              runtime_options);

  const uint32_t level0 = HashTreeRouting::EncodePartitionId(0, 0);
  const uint32_t level1 = HashTreeRouting::EncodePartitionId(1, 0);
  const uint32_t level2 = HashTreeRouting::EncodePartitionId(2, 0);
  ASSERT_EQ(mgr.CapacityForPartition(level0), 100U);
  ASSERT_EQ(mgr.CapacityForPartition(level1), 200U);
  ASSERT_EQ(mgr.CapacityForPartition(level2), 300U);

  const auto state = mgr.NewVersionState(/*generation=*/0);
  ASSERT_EQ(state->BucketMissBucketCount(level0), 8U);
  ASSERT_EQ(state->BucketMissBucketCount(level1), 16U);
  ASSERT_EQ(state->BucketMissBucketCount(level2), 24U);
  ASSERT_EQ(state->SerializeBucketMissBits(level0).size(), 2U);
  ASSERT_EQ(state->SerializeBucketMissBits(level1).size(), 3U);
  ASSERT_EQ(state->SerializeBucketMissBits(level2).size(), 4U);
}

TEST_F(HashCuckooFilterManagerTest,
       FilterConstructionAndDefaultBitsetsFollowLevel) {
  HashCuckooFilterManager mgr(/*capacity_by_level=*/{16, 64, 256});
  const uint32_t level0 = HashTreeRouting::EncodePartitionId(0, 0);
  const uint32_t level1 = HashTreeRouting::EncodePartitionId(1, 0);
  const uint32_t level2 = HashTreeRouting::EncodePartitionId(2, 0);

  HashFilterDelta delta;
  delta.AddUpsert(level0, /*hash_key=*/1, KSE{1});
  delta.AddUpsert(level1, /*hash_key=*/2, KSE{2});
  delta.AddUpsert(level2, /*hash_key=*/3, KSE{3});
  const auto state = mgr.ApplyDelta(mgr.NewVersionState(/*generation=*/0),
                                    delta, /*generation=*/1,
                                    /*storage_info=*/nullptr,
                                    /*hash_fanout=*/0);

  ASSERT_EQ(state->FindPartitionBaseFilter(level0)->NumBuckets(), 8U);
  ASSERT_EQ(state->FindPartitionBaseFilter(level1)->NumBuckets(), 32U);
  ASSERT_EQ(state->FindPartitionBaseFilter(level2)->NumBuckets(), 128U);
  ASSERT_EQ(state->BucketMissBucketCount(level0), 64U);
  ASSERT_EQ(state->BucketMissBucketCount(level1), 256U);
  ASSERT_EQ(state->BucketMissBucketCount(level2), 1024U);
}

TEST_F(HashCuckooFilterManagerTest,
     PartitionMissAuthoritativenessIgnoresOverflowedBuckets) {
  HashCuckooFilterManager mgr(/*default_capacity=*/10000);
  const auto empty = mgr.NewVersionState(/*generation=*/0);
  ASSERT_TRUE(empty->IsPartitionMissAuthoritative(/*partition_id=*/7));
  ASSERT_TRUE(
    empty->IsBucketMissAuthoritative(/*partition_id=*/7, /*filter_key=*/0x1234u));

  const auto complete =
      ApplyFilterDelta(&mgr, empty, /*generation=*/1,
                       {{/*partition_id=*/7, /*hash_key=*/101, /*kse=*/11}});
  ASSERT_TRUE(complete->IsPartitionMissAuthoritative(/*partition_id=*/7));
  ASSERT_TRUE(complete->IsBucketMissAuthoritative(/*partition_id=*/7,
                          /*filter_key=*/0x1234u));

  const auto emptied =
      ApplyFilterDelta(&mgr, complete, /*generation=*/2, {},
                       {{/*partition_id=*/7, /*hash_key=*/101}});
  ASSERT_TRUE(emptied->IsPartitionMissAuthoritative(/*partition_id=*/7));
  ASSERT_FALSE(emptied->IsBucketMissAuthoritative(
      /*partition_id=*/7, HashKeyAdapter::MakeFilterKey(/*hash_value=*/101)));
  ASSERT_TRUE(emptied->IsBucketMissAuthoritative(/*partition_id=*/7,
                                                 /*filter_key=*/0x1234u));

  auto overflowed = mgr.NewVersionState(/*generation=*/0);
  constexpr uint64_t overflow_filter_key = 0x1234u;
  constexpr uint64_t other_bucket_key = 0x5678u;
  overflowed->RecordBucketMissInexact(/*partition_id=*/3,
                    overflow_filter_key);

  ASSERT_TRUE(overflowed->IsPartitionMissAuthoritative(/*partition_id=*/3));
  ASSERT_FALSE(overflowed->IsBucketMissAuthoritative(/*partition_id=*/3,
                           overflow_filter_key));
  ASSERT_TRUE(overflowed->IsBucketMissAuthoritative(/*partition_id=*/3,
                          other_bucket_key));
  ASSERT_TRUE(overflowed->IsBucketMissAuthoritative(/*partition_id=*/7,
                          overflow_filter_key));

  const auto overflowed_next =
      ApplyFilterDelta(&mgr, overflowed, /*generation=*/3,
                       {{/*partition_id=*/3, overflow_filter_key, /*kse=*/9}});
  ASSERT_TRUE(
      overflowed_next->IsPartitionMissAuthoritative(/*partition_id=*/3));
  ASSERT_FALSE(overflowed_next->IsBucketMissAuthoritative(/*partition_id=*/3,
                              overflow_filter_key));
  ASSERT_TRUE(overflowed_next->IsBucketMissAuthoritative(/*partition_id=*/3,
                             other_bucket_key));
  ASSERT_TRUE(overflowed_next->IsBucketMissAuthoritative(/*partition_id=*/7,
                             overflow_filter_key));
}

TEST_F(HashCuckooFilterManagerTest,
       OverflowInOneBucketKeepsOtherBucketsAuthoritativeInSamePartition) {
  HashCuckooFilterManager mgr(/*default_capacity=*/256);
  auto state = mgr.NewVersionState(/*generation=*/0);

  constexpr uint32_t kPartitionId = 5;
  constexpr uint64_t kOverflowFilterKey = 0x12345678ULL;
  state->RecordBucketMissInexact(kPartitionId, kOverflowFilterKey);

  ASSERT_FALSE(
      state->IsBucketMissAuthoritative(kPartitionId, kOverflowFilterKey));
  ASSERT_TRUE(
      state->IsBucketMissAuthoritative(kPartitionId + 1, kOverflowFilterKey));

  const uint64_t bucket_count =
      static_cast<uint64_t>(state->BucketMissBucketCount(kPartitionId));
  const uint64_t overflow_bucket = kOverflowFilterKey % bucket_count;
  std::vector<uint64_t> clean_bucket_keys;
  clean_bucket_keys.reserve(32);

  for (uint64_t i = 1; i < bucket_count * 4 && clean_bucket_keys.size() < 32;
       ++i) {
    const uint64_t candidate_key = kOverflowFilterKey + i;
    if (candidate_key % bucket_count == overflow_bucket) {
      continue;
    }
    clean_bucket_keys.push_back(candidate_key);
  }

  ASSERT_GE(clean_bucket_keys.size(), 16U);
  for (const uint64_t clean_key : clean_bucket_keys) {
    ASSERT_TRUE(state->IsBucketMissAuthoritative(kPartitionId, clean_key))
        << "clean bucket unexpectedly became non-authoritative, key="
        << clean_key;
  }

  HashFilterDelta noop_delta;
  auto carried = mgr.ApplyDelta(state, noop_delta, /*generation=*/1);
  ASSERT_FALSE(
      carried->IsBucketMissAuthoritative(kPartitionId, kOverflowFilterKey));
  for (const uint64_t clean_key : clean_bucket_keys) {
    ASSERT_TRUE(carried->IsBucketMissAuthoritative(kPartitionId, clean_key));
  }

  auto with_upsert =
      ApplyFilterDelta(&mgr, carried, /*generation=*/2,
                       {{kPartitionId, kOverflowFilterKey, /*kse=*/11}});
  ASSERT_FALSE(with_upsert->IsBucketMissAuthoritative(kPartitionId,
                                                       kOverflowFilterKey));
  for (const uint64_t clean_key : clean_bucket_keys) {
    ASSERT_TRUE(with_upsert->IsBucketMissAuthoritative(kPartitionId,
                                                       clean_key));
  }
}

TEST_F(HashCuckooFilterManagerTest,
     BucketMissBitsTrackBucketCollisions) {
  HashCuckooFilterManager mgr(/*default_capacity=*/10000);
  auto state = mgr.NewVersionState(/*generation=*/0);

  const uint64_t key_a = 0x1234ULL;
  const uint64_t key_b =
      key_a + static_cast<uint64_t>(
                  state->BucketMissBucketCount(/*partition_id=*/0));
  const uint64_t key_c = key_a + 1ULL;

  ASSERT_TRUE(state->IsBucketMissAuthoritative(/*partition_id=*/0, key_a));
  ASSERT_TRUE(state->IsBucketMissAuthoritative(/*partition_id=*/0, key_b));
  ASSERT_TRUE(state->IsBucketMissAuthoritative(/*partition_id=*/0, key_c));

  state->RecordBucketMissInexact(/*partition_id=*/0, key_a);
  ASSERT_FALSE(state->IsBucketMissAuthoritative(/*partition_id=*/0, key_a));
  ASSERT_FALSE(state->IsBucketMissAuthoritative(/*partition_id=*/0, key_b));
  ASSERT_TRUE(state->IsBucketMissAuthoritative(/*partition_id=*/0, key_c));

  state->RecordBucketMissInexact(/*partition_id=*/0, key_c);
  ASSERT_FALSE(state->IsBucketMissAuthoritative(/*partition_id=*/0, key_c));
}

TEST_F(HashCuckooFilterManagerTest,
     BucketMissBitsSupportConcurrentRecords) {
  HashCuckooFilterManager mgr(/*default_capacity=*/1048576);
  auto state = mgr.NewVersionState(/*generation=*/0);

  constexpr size_t num_threads = 4;
  constexpr size_t records_per_thread = 4096;
  std::vector<std::thread> threads;
  threads.reserve(num_threads);
  std::atomic<bool> start{false};

  for (size_t thread_idx = 0; thread_idx < num_threads; ++thread_idx) {
    threads.emplace_back([state, &start, thread_idx, records_per_thread]() {
      while (!start.load(std::memory_order_acquire)) {
      }
      const uint32_t base =
          static_cast<uint32_t>(thread_idx * records_per_thread);
      for (size_t i = 0; i < records_per_thread; ++i) {
        state->RecordBucketMissInexact(
            /*partition_id=*/0, base + static_cast<uint32_t>(i));
      }
    });
  }

  start.store(true, std::memory_order_release);
  for (auto& thread : threads) {
    thread.join();
  }

  for (size_t thread_idx = 0; thread_idx < num_threads; ++thread_idx) {
    const uint32_t base = static_cast<uint32_t>(thread_idx * records_per_thread);
    for (size_t i = 0; i < records_per_thread; ++i) {
      ASSERT_FALSE(state->IsBucketMissAuthoritative(
          /*partition_id=*/0, base + static_cast<uint32_t>(i)));
    }
  }

  ASSERT_TRUE(state->IsBucketMissAuthoritative(/*partition_id=*/0,
                                                /*filter_key=*/20000));
}

TEST_F(HashCuckooFilterManagerTest,
       BucketMissBitsCarryAcrossVersions) {
  HashCuckooFilterManager mgr(/*default_capacity=*/10000);

  auto base = mgr.NewVersionState(/*generation=*/0);
  base->RecordBucketMissInexact(/*partition_id=*/4,
                                /*filter_key=*/0x12345678U);
  ASSERT_FALSE(base->IsBucketMissAuthoritative(/*partition_id=*/4,
                                               /*filter_key=*/0x12345678U));

  HashFilterDelta delta;
  auto derived = mgr.ApplyDelta(base, delta, /*generation=*/1);
  ASSERT_FALSE(derived->IsBucketMissAuthoritative(/*partition_id=*/4,
                                                  /*filter_key=*/0x12345678U));
  ASSERT_TRUE(derived->IsBucketMissAuthoritative(/*partition_id=*/4,
                                                 /*filter_key=*/0x87654321U));

  derived->RecordBucketMissInexact(/*partition_id=*/4,
                                  /*filter_key=*/0x87654321U);
  ASSERT_FALSE(derived->IsBucketMissAuthoritative(/*partition_id=*/4,
                                                  /*filter_key=*/0x87654321U));
  ASSERT_TRUE(base->IsBucketMissAuthoritative(/*partition_id=*/4,
                                              /*filter_key=*/0x87654321U));
}

TEST_F(HashCuckooFilterManagerTest, ConcurrentLookupsReturnStableKSE) {
  HashCuckooFilterManager mgr(/*default_capacity=*/10000);
  constexpr int num_threads = 4;
  constexpr int iterations = 5000;
  auto state = ApplyFilterDelta(
  &mgr, mgr.NewVersionState(/*generation=*/0),
      /*generation=*/1, {{/*partition_id=*/0, /*hash_key=*/123, /*kse=*/77}});

  std::vector<std::thread> threads;
  threads.reserve(num_threads);
  std::atomic<bool> lookup_failed{false};
  for (int t = 0; t < num_threads; ++t) {
    threads.emplace_back([&mgr, state, &lookup_failed]() {
      for (int i = 0; i < iterations; ++i) {
        KSE kse{};
        if (mgr.LookupInFilter(state, /*partition_id=*/0, /*hash_key=*/123,
                               &kse) != HashFilterLookupResult::kHit ||
            kse.value != 77u) {
          lookup_failed.store(true, std::memory_order_relaxed);
        }
      }
    });
  }

  for (auto& th : threads) {
    th.join();
  }

  ASSERT_FALSE(lookup_failed.load(std::memory_order_relaxed));
}

TEST_F(HashCuckooFilterManagerTest,
       ConcurrentLookupWhileApplyingDeltaPreservesBaseState) {
  HashCuckooFilterManager mgr(/*default_capacity=*/10000);
  auto base = ApplyFilterDelta(
  &mgr, mgr.NewVersionState(/*generation=*/0),
      /*generation=*/1, {{/*partition_id=*/0, /*hash_key=*/123, /*kse=*/11}});

  constexpr int num_threads = 4;
  constexpr int iterations = 500;
  std::vector<std::thread> threads;
  threads.reserve(num_threads);
  std::atomic<bool> start{false};
  std::atomic<bool> failed{false};
  for (int t = 0; t < num_threads; ++t) {
    threads.emplace_back([&mgr, base, &start, &failed]() {
      while (!start.load(std::memory_order_acquire)) {
      }
      for (int i = 0; i < iterations; ++i) {
        KSE kse{};
        if (mgr.LookupInFilter(base, /*partition_id=*/0, /*hash_key=*/123,
                               &kse) != HashFilterLookupResult::kHit ||
            kse.value != 11u) {
          failed.store(true, std::memory_order_relaxed);
        }
      }
    });
  }

  start.store(true, std::memory_order_release);
  for (int i = 0; i < iterations; ++i) {
    const uint16_t next_kse = static_cast<uint16_t>(100 + i);
    auto derived = ApplyFilterDelta(
        &mgr, base, /*generation=*/static_cast<uint64_t>(i + 2),
        {{/*partition_id=*/0, /*hash_key=*/123, next_kse}});
    AssertLookupHit(&mgr, derived, /*partition_id=*/0, /*hash_key=*/123,
                    next_kse);
  }

  for (auto& th : threads) {
    th.join();
  }

  ASSERT_FALSE(failed.load(std::memory_order_relaxed));
  AssertLookupHit(&mgr, base, /*partition_id=*/0, /*hash_key=*/123,
                  /*kse=*/11);
}

TEST_F(HashCuckooFilterManagerTest,
       ConcurrentApplyDeltaFromSharedBaseKeepsVersionsIndependent) {
  HashCuckooFilterManager mgr(/*default_capacity=*/10000);
  auto base = ApplyFilterDelta(
  &mgr, mgr.NewVersionState(/*generation=*/0),
      /*generation=*/1, {{/*partition_id=*/0, /*hash_key=*/123, /*kse=*/11}});

  std::shared_ptr<HashFilterVersionState> left;
  std::shared_ptr<HashFilterVersionState> right;
  std::thread left_thread([&]() {
    left =
        ApplyFilterDelta(&mgr, base, /*generation=*/2,
                         {{/*partition_id=*/0, /*hash_key=*/123, /*kse=*/21},
                          {/*partition_id=*/0, /*hash_key=*/200, /*kse=*/31}});
  });
  std::thread right_thread([&]() {
    right =
        ApplyFilterDelta(&mgr, base, /*generation=*/3,
                         {{/*partition_id=*/0, /*hash_key=*/123, /*kse=*/22},
                          {/*partition_id=*/0, /*hash_key=*/300, /*kse=*/32}});
  });

  left_thread.join();
  right_thread.join();

  AssertLookupHit(&mgr, base, /*partition_id=*/0, /*hash_key=*/123,
                  /*kse=*/11);
  AssertLookupMiss(&mgr, base, /*partition_id=*/0, /*hash_key=*/200);
  AssertLookupMiss(&mgr, base, /*partition_id=*/0, /*hash_key=*/300);

  AssertLookupHit(&mgr, left, /*partition_id=*/0, /*hash_key=*/123,
                  /*kse=*/21);
  AssertLookupHit(&mgr, left, /*partition_id=*/0, /*hash_key=*/200,
                  /*kse=*/31);
  AssertLookupMiss(&mgr, left, /*partition_id=*/0, /*hash_key=*/300);

  AssertLookupHit(&mgr, right, /*partition_id=*/0, /*hash_key=*/123,
                  /*kse=*/22);
  AssertLookupMiss(&mgr, right, /*partition_id=*/0, /*hash_key=*/200);
  AssertLookupHit(&mgr, right, /*partition_id=*/0, /*hash_key=*/300,
                  /*kse=*/32);
}

TEST_F(HashCuckooFilterManagerTest,
       SubmitAuthoritativeRebuildAsyncSkipsWhenNotAfterCompaction) {
  HashFilterManagerRuntimeOptions runtime_options;
  runtime_options.env = env_;
  HashCuckooFilterManager mgr(/*capacity_by_level=*/{32}, runtime_options);
  auto state = mgr.NewVersionState(/*generation=*/100);
  state->SetPartitionBaseFilter(/*partition_id=*/3,
                                MakeSharedFilter({{333, 19}}));
  for (uint64_t filter_key = 0; filter_key < 53; ++filter_key) {
    state->RecordBucketMissInexact(/*partition_id=*/3, filter_key);
  }
  std::shared_ptr<HashFilterVersionState> current_state = state;
  InternalKeyComparator internal_comparator(BytewiseComparator());
  VersionStorageInfo storage_info(&internal_comparator, BytewiseComparator(),
                                  /*num_levels=*/2,
                                  kCompactionStyleLevel,
                                  /*src_vstorage=*/nullptr,
                                  /*force_consistency_checks=*/false);
  HashFilterAuthoritativeRebuildOptions rebuild_options;
  rebuild_options.expected_generation = 100;
  bool submitted = true;
  ASSERT_OK(mgr.SubmitAuthoritativeRebuildAsync(
      &current_state, /*partition_id=*/3, storage_info,
      /*table_cache=*/nullptr, internal_comparator,
      /*prefix_extractor=*/std::shared_ptr<const SliceTransform>(),
      rebuild_options, /*after_compaction=*/false, &submitted));
  ASSERT_FALSE(submitted);
}

TEST_F(HashCuckooFilterManagerTest,
       SubmitAuthoritativeRebuildUsesPartitionLevelBitsetCapacity) {
  HashFilterManagerRuntimeOptions runtime_options;
  runtime_options.env = env_;
  runtime_options.bucket_miss_bitset_capacity_by_level = {128, 8};
  HashCuckooFilterManager mgr(/*capacity_by_level=*/{32, 32},
                              runtime_options);
  const uint32_t partition_id = HashTreeRouting::EncodePartitionId(
      /*level=*/1, /*bucket_index=*/0);
  auto state = mgr.NewVersionState(/*generation=*/100);
  state->SetPartitionBaseFilter(partition_id,
                                MakeSharedFilter({{333, 19}}));
  for (uint64_t filter_key = 0; filter_key < 4; ++filter_key) {
    state->RecordBucketMissInexact(partition_id, filter_key);
  }

  std::shared_ptr<HashFilterVersionState> current_state = state;
  InternalKeyComparator internal_comparator(BytewiseComparator());
  VersionStorageInfo storage_info(&internal_comparator, BytewiseComparator(),
                                  /*num_levels=*/3,
                                  kCompactionStyleLevel,
                                  /*src_vstorage=*/nullptr,
                                  /*force_consistency_checks=*/false);
  HashFilterAuthoritativeRebuildOptions rebuild_options;
  rebuild_options.expected_generation = 100;
  std::promise<void> task_done;
  auto done_future = task_done.get_future();
  SyncPoint::GetInstance()->SetCallBack(
      "HashCuckooFilterManager::SubmitAuthoritativeRebuildAsync:TaskDone",
      [&](void*) { task_done.set_value(); });
  SyncPoint::GetInstance()->EnableProcessing();
  bool submitted = false;
  ASSERT_OK(mgr.SubmitAuthoritativeRebuildAsync(
      &current_state, partition_id, storage_info,
      /*table_cache=*/nullptr, internal_comparator,
      /*prefix_extractor=*/std::shared_ptr<const SliceTransform>(),
      rebuild_options, /*after_compaction=*/true, &submitted));
  ASSERT_TRUE(submitted);
  done_future.wait();
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
}

TEST_F(HashCuckooFilterManagerTest,
       SubmitAuthoritativeRebuildAsyncUsesSingleFlightAndDoubleCheck) {
  HashFilterManagerRuntimeOptions runtime_options;
  runtime_options.env = env_;
  HashCuckooFilterManager mgr(/*capacity_by_level=*/{32}, runtime_options);
  auto state = mgr.NewVersionState(/*generation=*/100);
  state->SetPartitionBaseFilter(/*partition_id=*/3,
                                MakeSharedFilter({{333, 19}}));
  for (uint64_t filter_key = 0; filter_key < 53; ++filter_key) {
    state->RecordBucketMissInexact(/*partition_id=*/3, filter_key);
  }
  std::shared_ptr<HashFilterVersionState> current_state = state;
  InternalKeyComparator internal_comparator(BytewiseComparator());
  VersionStorageInfo storage_info(&internal_comparator, BytewiseComparator(),
                                  /*num_levels=*/2,
                                  kCompactionStyleLevel,
                                  /*src_vstorage=*/nullptr,
                                  /*force_consistency_checks=*/false);
  HashFilterAuthoritativeRebuildOptions rebuild_options;
  rebuild_options.expected_generation = 100;
  std::promise<void> task_entered;
  std::promise<void> release_task;
  std::promise<void> task_done;
  auto entered_future = task_entered.get_future().share();
  auto release_future = release_task.get_future().share();
  auto done_future = task_done.get_future().share();
  SyncPoint::GetInstance()->SetCallBack(
      "HashCuckooFilterManager::SubmitAuthoritativeRebuildAsync:TaskStart",
      [&](void*) {
        task_entered.set_value();
        release_future.wait();
      });
  SyncPoint::GetInstance()->SetCallBack(
      "HashCuckooFilterManager::SubmitAuthoritativeRebuildAsync:TaskDone",
      [&](void*) { task_done.set_value(); });
  SyncPoint::GetInstance()->EnableProcessing();
  bool first_submitted = false;
  ASSERT_OK(mgr.SubmitAuthoritativeRebuildAsync(
      &current_state, /*partition_id=*/3, storage_info,
      /*table_cache=*/nullptr, internal_comparator,
      /*prefix_extractor=*/std::shared_ptr<const SliceTransform>(),
      rebuild_options, /*after_compaction=*/true, &first_submitted));
  ASSERT_TRUE(first_submitted);
  entered_future.wait();
  bool second_submitted = true;
  const Status second = mgr.SubmitAuthoritativeRebuildAsync(
      &current_state, /*partition_id=*/3, storage_info,
      /*table_cache=*/nullptr, internal_comparator,
      /*prefix_extractor=*/std::shared_ptr<const SliceTransform>(),
      rebuild_options, /*after_compaction=*/true, &second_submitted);
  ASSERT_TRUE(second.IsTryAgain());
  ASSERT_FALSE(second_submitted);
  auto bumped_state = mgr.NewVersionState(/*generation=*/101);
  bumped_state->SetPartitionBaseFilter(/*partition_id=*/3,
                                       MakeSharedFilter({{333, 19}}));
  std::atomic_store(&current_state, bumped_state);
  release_task.set_value();
  done_future.wait();
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
  auto final_state = std::atomic_load(&current_state);
  ASSERT_NE(final_state, nullptr);
  ASSERT_EQ(final_state->generation, 101U);
  bool third_submitted = false;
  ASSERT_OK(mgr.SubmitAuthoritativeRebuildAsync(
      &current_state, /*partition_id=*/3, storage_info,
      /*table_cache=*/nullptr, internal_comparator,
      /*prefix_extractor=*/std::shared_ptr<const SliceTransform>(),
      rebuild_options, /*after_compaction=*/true, &third_submitted));
  ASSERT_FALSE(third_submitted);
}

}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}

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

#include "file/file_util.h"
#include "db/version_set.h"
#include "kse_helper.h"
#include "rocksdb/comparator.h"
#include "rocksdb/env.h"
#include "rocksdb/options.h"
#include "test_util/testharness.h"
#include "test_util/testutil.h"
#include "test_util/sync_point.h"
#include "util/hash_key_adapter.h"
#include "util/hash_filter_mmap_store.h"
#include "util/hash_tree_routing.h"

namespace ROCKSDB_NAMESPACE {

class HashCuckooFilterManagerTest : public testing::Test {
 protected:
  Env* env_ = Env::Default();
  std::string temp_dir_;

  void TearDown() override {
    if (!temp_dir_.empty()) {
      DestroyDir(env_, temp_dir_).PermitUncheckedError();
      temp_dir_.clear();
    }
  }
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

std::string MakeStoredUserKeyForPartition(const uint32_t fanout,
                                          const uint32_t partition_id,
                                          const std::string& prefix) {
  for (uint64_t suffix = 0; suffix < 1000000; ++suffix) {
    std::string user_key = prefix + std::to_string(suffix);
    const uint32_t hash_value = HashKeyAdapter::GetHashValue(Slice(user_key));
    if (HashTreeRouting::GlobalPartitionIndex(fanout, /*level=*/0,
                                              hash_value) == partition_id) {
      std::string stored_user_key;
      HashKeyAdapter::MakeStoredUserKey(&stored_user_key, Slice(user_key));
      return stored_user_key;
    }
  }
  ADD_FAILURE() << "Unable to synthesize stored user key for partition "
                << partition_id;
  return {};
}

std::unique_ptr<FileMetaData> MakeTestFileMetaData(
    const uint64_t file_number, const uint32_t path_id, const uint64_t file_size,
    const std::string& stored_user_key, const uint32_t logical_level) {
  auto file = std::make_unique<FileMetaData>();
  file->fd = FileDescriptor(file_number, path_id, file_size, 100, 90);
  file->smallest = InternalKey(Slice(stored_user_key), 100, kTypeValue);
  file->largest = InternalKey(Slice(stored_user_key), 90, kTypeValue);
  file->logical_level = logical_level;
  file->compensated_file_size = file_size;
  return file;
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
                                          KSE{11});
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
                                    KSE{11});
  compaction_delta.AddUpsert(/*partition_id=*/1, /*hash_key=*/100, KSE{11});

  const auto next_state = mgr.ApplyDelta(state, compaction_delta,
                                         /*generation=*/2);
  ASSERT_FALSE(next_state->IsBucketMissAuthoritative(
      /*partition_id=*/0,
      HashKeyAdapter::MakeFilterKey(/*hash_value=*/100)));
  AssertLookupHit(&mgr, next_state, /*partition_id=*/1, /*hash_key=*/100,
                  /*kse=*/11);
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
      /*generation=*/1, /*bucket_miss_bucket_count=*/64);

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
  ASSERT_TRUE(state->TryBeginPartitionLoad(kStalePartition));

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
  ASSERT_TRUE(state->FindPartitionRuntimeState(kActivePartition).has_value());
  ASSERT_FALSE(state->IsBucketMissAuthoritative(kActivePartition,
                                                kActiveOverflowKey));
  ASSERT_EQ(1U, state->BucketMissSetCount(kActivePartition));

  ASSERT_EQ(state->partitions.end(), state->partitions.find(kStalePartition));
  ASSERT_FALSE(state->FindPartitionRuntimeState(kStalePartition).has_value());
  ASSERT_TRUE(state->IsPartitionMissAuthoritative(kStalePartition));
  ASSERT_TRUE(state->IsBucketMissAuthoritative(kStalePartition,
                                               kStaleOverflowKey));
  ASSERT_FALSE(state->IsPartitionLoading(kStalePartition));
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
  HashFilterPartitionState cold_partition;
  cold_partition.partition_id = 7;
  cold_partition.runtime.residency_state =
      HashFilterPartitionResidencyState::kCold;
  cold_partition.runtime.base_loaded = false;
  state->ApplyPartitionState(cold_partition);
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

TEST_F(HashCuckooFilterManagerTest,
       LookupReturnsUnavailableForColdPartitionWithGenerationStore) {
  temp_dir_ = test::PerThreadDBPath(
      env_, "hash_cuckoo_filter_lookup_cold_partition_test");
  DestroyDir(env_, temp_dir_).PermitUncheckedError();
  ASSERT_OK(env_->CreateDirIfMissing(temp_dir_));

  HashFilterManagerRuntimeOptions runtime_options;
  runtime_options.env = env_;
  runtime_options.generation_store_dir = temp_dir_;

  HashCuckooFilterManager mgr(/*default_capacity=*/10000,
                              runtime_options);
  auto state = mgr.NewVersionState(/*generation=*/1);

  HashFilterPartitionState cold_partition;
  cold_partition.partition_id = 7;
  cold_partition.runtime.residency_state =
      HashFilterPartitionResidencyState::kCold;
  cold_partition.runtime.base_loaded = false;
  state->ApplyPartitionState(cold_partition);

  ASSERT_EQ(mgr.LookupInFilter(state, /*partition_id=*/7, /*hash_key=*/123,
                               nullptr),
            HashFilterLookupResult::kUnavailable);
}

TEST_F(HashCuckooFilterManagerTest,
       LookupReturnsUnavailableWhilePartitionIsLoadingWithGenerationStore) {
  temp_dir_ = test::PerThreadDBPath(
      env_, "hash_cuckoo_filter_lookup_loading_partition_test");
  DestroyDir(env_, temp_dir_).PermitUncheckedError();
  ASSERT_OK(env_->CreateDirIfMissing(temp_dir_));

  HashFilterManagerRuntimeOptions runtime_options;
  runtime_options.env = env_;
  runtime_options.generation_store_dir = temp_dir_;

  HashCuckooFilterManager mgr(/*default_capacity=*/10000,
                              runtime_options);
  auto state = mgr.NewVersionState(/*generation=*/2);

  ASSERT_TRUE(mgr.TryStartPartitionLoad(state, /*partition_id=*/9));
  ASSERT_EQ(mgr.LookupInFilter(state, /*partition_id=*/9, /*hash_key=*/123,
                               nullptr),
            HashFilterLookupResult::kUnavailable);

  mgr.FinishPartitionLoad(state, /*partition_id=*/9,
                          /*load_succeeded=*/false);
  ASSERT_FALSE(state->IsPartitionLoading(/*partition_id=*/9));
}

TEST_F(HashCuckooFilterManagerTest,
       LookupReturnsUnavailableForDemotedPartitionWithGenerationStore) {
  temp_dir_ = test::PerThreadDBPath(
      env_, "hash_cuckoo_filter_lookup_demoted_partition_test");
  DestroyDir(env_, temp_dir_).PermitUncheckedError();
  ASSERT_OK(env_->CreateDirIfMissing(temp_dir_));

  HashFilterManagerRuntimeOptions runtime_options;
  runtime_options.env = env_;
  runtime_options.generation_store_dir = temp_dir_;

  HashFilterResidencyManagerOptions options;
  options.min_residency_time_micros = 0;
  HashFilterResidencyManager manager(options);

  HashCuckooFilterManager mgr(/*default_capacity=*/10000,
                              runtime_options);
  auto state = mgr.NewVersionState(/*generation=*/3);

  HashFilterPartitionState partition;
  partition.partition_id = 12;
  partition.AttachBaseView(MakeSharedFilter({{100, 7}}));
  partition.runtime.residency_state = HashFilterPartitionResidencyState::kHot;
  partition.runtime.SetLastPromoteMicros(10);
  partition.runtime.SetLastAccessMicros(10);

  ASSERT_TRUE(manager.DemotePartition(&partition, /*now_micros=*/1000));
  ASSERT_EQ(partition.runtime.residency_state,
            HashFilterPartitionResidencyState::kCold);
  ASSERT_FALSE(partition.HasReadableView());

  state->ApplyPartitionState(partition);
  ASSERT_EQ(mgr.LookupInFilter(state, /*partition_id=*/12, /*hash_key=*/100,
                               nullptr),
            HashFilterLookupResult::kUnavailable);
}

TEST_F(HashCuckooFilterManagerTest, PartitionLoadGateIsSingleFlight) {
  HashCuckooFilterManager mgr(/*default_capacity=*/10000);
  auto state = mgr.NewVersionState(/*generation=*/3);

  std::atomic<int> winner_count{0};
  std::vector<std::thread> workers;
  workers.reserve(8);

  for (int i = 0; i < 8; ++i) {
    workers.emplace_back([&mgr, &state, &winner_count]() {
      if (mgr.TryStartPartitionLoad(state, /*partition_id=*/11)) {
        winner_count.fetch_add(1, std::memory_order_relaxed);
      }
    });
  }

  for (auto& worker : workers) {
    worker.join();
  }

  ASSERT_EQ(winner_count.load(std::memory_order_relaxed), 1);
  ASSERT_TRUE(state->IsPartitionLoading(/*partition_id=*/11));

  mgr.FinishPartitionLoad(state, /*partition_id=*/11,
                          /*load_succeeded=*/false);
  ASSERT_FALSE(state->IsPartitionLoading(/*partition_id=*/11));

  ASSERT_TRUE(mgr.TryStartPartitionLoad(state, /*partition_id=*/11));
  mgr.FinishPartitionLoad(state, /*partition_id=*/11,
                          /*load_succeeded=*/false);
}

TEST_F(HashCuckooFilterManagerTest,
       ApplyDeltaMarksColdPartitionUnavailableWithGenerationStoreAndNoKey) {
  temp_dir_ = test::PerThreadDBPath(
      env_, "hash_cuckoo_filter_apply_delta_no_generation_key_test");
  DestroyDir(env_, temp_dir_).PermitUncheckedError();
  ASSERT_OK(env_->CreateDirIfMissing(temp_dir_));

  HashFilterManagerRuntimeOptions runtime_options;
  runtime_options.env = env_;
  runtime_options.generation_store_dir = temp_dir_;

  HashCuckooFilterManager mgr(/*default_capacity=*/10000,
                              runtime_options);

  auto base_state = mgr.NewVersionState(/*generation=*/7);
  HashFilterPartitionState cold_partition;
  cold_partition.partition_id = 5;
  cold_partition.runtime.residency_state =
      HashFilterPartitionResidencyState::kCold;
  cold_partition.runtime.base_loaded = false;
  base_state->ApplyPartitionState(cold_partition);

  HashFilterDelta delta;
  delta.AddUpsert(/*partition_id=*/5, /*hash_key=*/12345, KSE{33});

  auto next_state = mgr.ApplyDelta(base_state, delta, /*generation=*/8);
  ASSERT_NE(next_state, nullptr);
  ASSERT_TRUE(next_state->IsPartitionUnavailable(/*partition_id=*/5));
  ASSERT_EQ(mgr.LookupInFilter(next_state, /*partition_id=*/5,
                               /*hash_key=*/12345, nullptr),
            HashFilterLookupResult::kUnavailable);
}

  TEST_F(HashCuckooFilterManagerTest,
       ApplyDeltaMaterializesColdPartitionFromGenerationStoreBeforeDelta) {
    temp_dir_ =
      test::PerThreadDBPath(env_, "hash_cuckoo_filter_apply_delta_load_test");
    DestroyDir(env_, temp_dir_).PermitUncheckedError();
    ASSERT_OK(env_->CreateDirIfMissing(temp_dir_));

    HashFilterManagerRuntimeOptions runtime_options;
    runtime_options.env = env_;
    runtime_options.generation_store_dir = temp_dir_;

    HashCuckooFilterManager mgr(/*default_capacity=*/10000,
                  runtime_options);

    CuckooFilter filter(32);
    ASSERT_EQ(cuckoofilter::Ok, filter.Add(/*item=*/100, KSE{7}));
    std::string snapshot;
    ASSERT_OK(filter.SerializeSnapshot(&snapshot));

    const uint64_t generation_key = 991122ULL;
    HashFilterMmapStore store(env_, temp_dir_);
    ASSERT_OK(store.Init());
    ASSERT_OK(store.PublishPartitionSnapshots(
      generation_key,
      {HashFilterPartitionSnapshot{5, false, Slice(snapshot)}}));

    auto base_state = mgr.NewVersionState(/*generation=*/7, generation_key);
    HashFilterPartitionState cold_partition;
    cold_partition.partition_id = 5;
    cold_partition.runtime.residency_state =
      HashFilterPartitionResidencyState::kCold;
    cold_partition.runtime.base_loaded = false;
    base_state->ApplyPartitionState(cold_partition);

    HashFilterDelta delta;
    delta.AddDelete(/*partition_id=*/5, /*hash_key=*/100);
    delta.AddUpsert(/*partition_id=*/5, /*hash_key=*/200, KSE{33});

    auto next_state = mgr.ApplyDelta(base_state, delta, /*generation=*/8);
    ASSERT_NE(next_state, nullptr);
    ASSERT_FALSE(next_state->IsPartitionUnavailable(/*partition_id=*/5));
    ASSERT_EQ(mgr.LookupInFilter(next_state, /*partition_id=*/5,
                   /*hash_key=*/100, nullptr),
        HashFilterLookupResult::kMiss);
    AssertLookupHit(&mgr, next_state, /*partition_id=*/5, /*hash_key=*/200,
            /*kse=*/33);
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
      ASSERT_FALSE(state->IsBucketMissAuthoritative(i));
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
  runtime_options.bucket_miss_bitset_capacity = 123;
  HashCuckooFilterManager configured_mgr(/*default_capacity=*/1000000, runtime_options);

  const auto tiny = tiny_mgr.NewVersionState(/*generation=*/0);
  const auto non_power_two = non_power_two_mgr.NewVersionState(/*generation=*/0);
  const auto power_two = power_two_mgr.NewVersionState(/*generation=*/0);
  const auto configured = configured_mgr.NewVersionState(/*generation=*/0);

  ASSERT_EQ(tiny->BucketMissBucketCount(), 4U);
  ASSERT_EQ(non_power_two->BucketMissBucketCount(), 4000000U);
  ASSERT_EQ(power_two->BucketMissBucketCount(), 4194304U);
  ASSERT_EQ(configured->BucketMissBucketCount(), 123U);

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
      static_cast<uint64_t>(state->BucketMissBucketCount());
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
      key_a + static_cast<uint64_t>(state->BucketMissBucketCount());
  const uint64_t key_c = key_a + 1ULL;

  ASSERT_TRUE(state->IsBucketMissAuthoritative(key_a));
  ASSERT_TRUE(state->IsBucketMissAuthoritative(key_b));
  ASSERT_TRUE(state->IsBucketMissAuthoritative(key_c));

  state->RecordBucketMissInexact(key_a);
  ASSERT_FALSE(state->IsBucketMissAuthoritative(key_a));
  ASSERT_FALSE(state->IsBucketMissAuthoritative(key_b));
  ASSERT_TRUE(state->IsBucketMissAuthoritative(key_c));

  state->RecordBucketMissInexact(key_c);
  ASSERT_FALSE(state->IsBucketMissAuthoritative(key_c));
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
        state->RecordBucketMissInexact(base + static_cast<uint32_t>(i));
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
          base + static_cast<uint32_t>(i)));
    }
  }

  ASSERT_TRUE(state->IsBucketMissAuthoritative(/*filter_key=*/20000));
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
       BuildVersionStateFromSnapshotLoadsPartitionBase) {
  HashCuckooFilterManager mgr(/*default_capacity=*/10000);

  temp_dir_ = test::PerThreadDBPath(env_, "hash_cuckoo_filter_snapshot_test");
  DestroyDir(env_, temp_dir_).PermitUncheckedError();
  ASSERT_OK(env_->CreateDirIfMissing(temp_dir_));

  HashFilterMmapStore store(env_, temp_dir_);
  ASSERT_OK(store.Init());

  CuckooFilter filter(32);
  ASSERT_EQ(cuckoofilter::Ok, filter.Add(/*item=*/100, KSE{7}));
  ASSERT_EQ(cuckoofilter::Ok, filter.Add(/*item=*/200, KSE{9}));

  std::string snapshot;
  ASSERT_OK(filter.SerializeSnapshot(&snapshot));

  const std::vector<HashFilterFileFormat::PartitionEntry> entries = {
      {4 /* partition_id */, 0 /* flags */, 0 /* offset */,
       static_cast<uint64_t>(snapshot.size()), 0 /* checksum */},
  };
  ASSERT_OK(store.PublishGeneration(/*generation=*/88, entries, Slice(snapshot)));

  std::unique_ptr<HashFilterMmapStore::MappedGeneration> mapped;
  ASSERT_OK(store.OpenGeneration(/*generation=*/88, &mapped));
  ASSERT_NE(mapped, nullptr);
  ASSERT_EQ(mapped->partition_entries.size(), 1U);

  std::shared_ptr<HashFilterVersionState> state;
  ASSERT_OK(mgr.BuildVersionStateFromSnapshot(
      mapped->header.generation,
      mapped->partition_entries[0].partition_id, mapped->payload, &state));
  ASSERT_NE(state, nullptr);
  ASSERT_EQ(state->generation, 88U);

  AssertLookupHit(&mgr, state, /*partition_id=*/4, /*hash_key=*/100,
                  /*kse=*/7);
  AssertLookupHit(&mgr, state, /*partition_id=*/4, /*hash_key=*/200,
                  /*kse=*/9);
  AssertLookupMiss(&mgr, state, /*partition_id=*/4, /*hash_key=*/300);
  ASSERT_TRUE(state->IsPartitionMissAuthoritative(/*partition_id=*/4));
}

TEST_F(HashCuckooFilterManagerTest,
       BuildVersionStateFromSnapshotKeepsVictimExactWithoutSyntheticBits) {
  HashCuckooFilterManager mgr(/*default_capacity=*/16);
  CuckooFilter filter(/*max_num_keys=*/16);

  bool has_victim = false;
  uint64_t victim_key = 0;
  const auto matches_victim = [&](const uint64_t key) {
    const HashFilterEntry entry{KSE{static_cast<uint16_t>(key)}};
    return filter.MatchesVictim(key, &entry);
  };
  for (uint64_t key = 0; key < 1000; ++key) {
    const HashFilterEntry entry{KSE{static_cast<uint16_t>(key)}};
    ASSERT_EQ(cuckoofilter::Ok, filter.Add(key, entry));
    if (filter.HasVictim()) {
      has_victim = true;
      for (uint64_t candidate = 0; candidate <= key; ++candidate) {
        const HashFilterEntry candidate_entry{
            KSE{static_cast<uint16_t>(candidate)}};
        if (filter.MatchesVictim(candidate, &candidate_entry)) {
          victim_key = candidate;
          break;
        }
      }
      if (matches_victim(victim_key)) {
        break;
      }
    }
  }
  ASSERT_TRUE(has_victim);
  ASSERT_TRUE(matches_victim(victim_key));

  std::string snapshot;
  ASSERT_OK(filter.SerializeSnapshot(&snapshot));

  std::shared_ptr<HashFilterVersionState> state;
  ASSERT_OK(mgr.BuildVersionStateFromSnapshot(
      /*generation=*/1, /*partition_id=*/0, Slice(snapshot), &state));
  ASSERT_NE(state, nullptr);
  ASSERT_TRUE(state->IsPartitionMissAuthoritative(/*partition_id=*/0));
  AssertLookupHit(&mgr, state, /*partition_id=*/0, victim_key,
                  /*kse=*/static_cast<uint16_t>(victim_key));
  ASSERT_TRUE(state->IsBucketMissAuthoritative(/*partition_id=*/0,
                                               victim_key));
}

TEST_F(HashCuckooFilterManagerTest,
       SnapshotWithoutOverflowBitmapMakesOnlyOverflowMissesConservative) {
  HashCuckooFilterManager mgr(/*default_capacity=*/16);
  CuckooFilter filter(/*max_num_keys=*/16);

  uint64_t key = 0;
  for (; !filter.HasVictim(); ++key) {
    ASSERT_EQ(cuckoofilter::Ok,
              filter.Add(key, KSE{static_cast<uint16_t>(key)}));
  }
  ASSERT_EQ(cuckoofilter::NotEnoughSpace,
            filter.Add(key, KSE{static_cast<uint16_t>(key)}));
  ASSERT_TRUE(filter.HasRejectedInserts());

  std::string snapshot;
  ASSERT_OK(filter.SerializeSnapshot(&snapshot));
  std::shared_ptr<HashFilterVersionState> state;
  ASSERT_OK(mgr.BuildVersionStateFromSnapshot(
      /*generation=*/1, /*partition_id=*/0, Slice(snapshot), &state));
  ASSERT_NE(state, nullptr);
  ASSERT_FALSE(state->IsPartitionMissAuthoritative(/*partition_id=*/0));
}

TEST_F(HashCuckooFilterManagerTest,
       BuildVersionStateFromSnapshotsLoadsMultiplePartitions) {
  HashCuckooFilterManager mgr(/*default_capacity=*/10000);

  temp_dir_ = test::PerThreadDBPath(env_, "hash_cuckoo_filter_snapshot_multi_test");
  DestroyDir(env_, temp_dir_).PermitUncheckedError();
  ASSERT_OK(env_->CreateDirIfMissing(temp_dir_));

  HashFilterMmapStore store(env_, temp_dir_);
  ASSERT_OK(store.Init());

  CuckooFilter filter_a(32);
  ASSERT_EQ(cuckoofilter::Ok, filter_a.Add(/*item=*/100, KSE{7}));
  ASSERT_EQ(cuckoofilter::Ok, filter_a.Add(/*item=*/101, KSE{8}));

  CuckooFilter filter_b(32);
  ASSERT_EQ(cuckoofilter::Ok, filter_b.Add(/*item=*/200, KSE{11}));
  ASSERT_EQ(cuckoofilter::Ok, filter_b.Add(/*item=*/201, KSE{12}));

  std::string snapshot_a;
  std::string snapshot_b;
  ASSERT_OK(filter_a.SerializeSnapshot(&snapshot_a));
  ASSERT_OK(filter_b.SerializeSnapshot(&snapshot_b));

  ASSERT_OK(store.PublishPartitionSnapshots(
      /*generation=*/89,
      {HashFilterPartitionSnapshot{4, false, Slice(snapshot_a)},
       HashFilterPartitionSnapshot{9, false, Slice(snapshot_b)}}));

  std::unique_ptr<HashFilterMmapStore::MappedGeneration> mapped;
  ASSERT_OK(store.OpenGeneration(/*generation=*/89, &mapped));
  ASSERT_NE(mapped, nullptr);
  ASSERT_EQ(mapped->partition_entries.size(), 2U);

  std::vector<HashFilterPartitionSnapshot> partition_snapshots;
  partition_snapshots.emplace_back(HashFilterPartitionSnapshot{
      mapped->partition_entries[0].partition_id,
      false,
      Slice(mapped->payload.data() + mapped->partition_entries[0].offset,
            static_cast<size_t>(mapped->partition_entries[0].length))});
  partition_snapshots.emplace_back(HashFilterPartitionSnapshot{
      mapped->partition_entries[1].partition_id,
      false,
      Slice(mapped->payload.data() + mapped->partition_entries[1].offset,
            static_cast<size_t>(mapped->partition_entries[1].length))});

  std::shared_ptr<HashFilterVersionState> state;
  ASSERT_OK(mgr.BuildVersionStateFromSnapshots(mapped->generation,
                                               partition_snapshots, &state));
  ASSERT_NE(state, nullptr);
  ASSERT_EQ(state->generation, 89U);

  AssertLookupHit(&mgr, state, /*partition_id=*/4, /*hash_key=*/100,
                  /*kse=*/7);
  AssertLookupHit(&mgr, state, /*partition_id=*/4, /*hash_key=*/101,
                  /*kse=*/8);
  AssertLookupHit(&mgr, state, /*partition_id=*/9, /*hash_key=*/200,
                  /*kse=*/11);
  AssertLookupHit(&mgr, state, /*partition_id=*/9, /*hash_key=*/201,
                  /*kse=*/12);
  AssertLookupMiss(&mgr, state, /*partition_id=*/4, /*hash_key=*/999);
  AssertLookupMiss(&mgr, state, /*partition_id=*/9, /*hash_key=*/999);
}

TEST_F(HashCuckooFilterManagerTest,
       BuildVersionStateFromSnapshotsPreservesUnavailablePartitions) {
  HashCuckooFilterManager mgr(/*default_capacity=*/10000);

  temp_dir_ =
      test::PerThreadDBPath(env_, "hash_cuckoo_filter_snapshot_unavailable_test");
  DestroyDir(env_, temp_dir_).PermitUncheckedError();
  ASSERT_OK(env_->CreateDirIfMissing(temp_dir_));

  HashFilterMmapStore store(env_, temp_dir_);
  ASSERT_OK(store.Init());

  CuckooFilter filter_a(32);
  ASSERT_EQ(cuckoofilter::Ok, filter_a.Add(/*item=*/100, KSE{7}));

  std::string snapshot_a;
  ASSERT_OK(filter_a.SerializeSnapshot(&snapshot_a));

  ASSERT_OK(store.PublishPartitionSnapshots(
      /*generation=*/90,
      {HashFilterPartitionSnapshot{4, false, Slice(snapshot_a)},
       HashFilterPartitionSnapshot{9, true, Slice()}}));

  std::unique_ptr<HashFilterMmapStore::MappedGeneration> mapped;
  ASSERT_OK(store.OpenGeneration(/*generation=*/90, &mapped));
  ASSERT_NE(mapped, nullptr);

  std::vector<HashFilterPartitionSnapshot> partition_snapshots;
  partition_snapshots.emplace_back(HashFilterPartitionSnapshot{
      mapped->partition_entries[0].partition_id,
      (mapped->partition_entries[0].flags &
       HashFilterFileFormat::kPartitionEntryFlagUnavailable) != 0,
      Slice(mapped->payload.data() + mapped->partition_entries[0].offset,
            static_cast<size_t>(mapped->partition_entries[0].length))});
  partition_snapshots.emplace_back(HashFilterPartitionSnapshot{
      mapped->partition_entries[1].partition_id,
      (mapped->partition_entries[1].flags &
       HashFilterFileFormat::kPartitionEntryFlagUnavailable) != 0,
      Slice()});

  std::shared_ptr<HashFilterVersionState> state;
  ASSERT_OK(mgr.BuildVersionStateFromSnapshots(mapped->generation,
                                               partition_snapshots, &state));
  ASSERT_NE(state, nullptr);
  ASSERT_EQ(state->generation, 90U);

  AssertLookupHit(&mgr, state, /*partition_id=*/4, /*hash_key=*/100,
                  /*kse=*/7);
  ASSERT_EQ(mgr.LookupInFilter(state, /*partition_id=*/9, /*hash_key=*/200,
                               nullptr),
            HashFilterLookupResult::kUnavailable);
  ASSERT_FALSE(state->IsPartitionMissAuthoritative(/*partition_id=*/9));
}

  TEST_F(HashCuckooFilterManagerTest,
       LoadPartitionFromGenerationStoreMaterializesColdPartition) {
    temp_dir_ = test::PerThreadDBPath(env_,
                    "hash_cuckoo_filter_partition_load_test");
    DestroyDir(env_, temp_dir_).PermitUncheckedError();
    ASSERT_OK(env_->CreateDirIfMissing(temp_dir_));

    HashFilterManagerRuntimeOptions runtime_options;
    runtime_options.env = env_;
    runtime_options.generation_store_dir = temp_dir_;

    HashCuckooFilterManager mgr(/*default_capacity=*/10000,
                  runtime_options);

    CuckooFilter filter(32);
    ASSERT_EQ(cuckoofilter::Ok, filter.Add(/*item=*/100, KSE{7}));
    ASSERT_EQ(cuckoofilter::Ok, filter.Add(/*item=*/101, KSE{8}));

    std::string snapshot;
    ASSERT_OK(filter.SerializeSnapshot(&snapshot));

    HashFilterMmapStore store(env_, temp_dir_);
    ASSERT_OK(store.Init());
    const uint64_t generation_key = 998877ULL;
    ASSERT_OK(store.PublishPartitionSnapshots(
      generation_key,
      {HashFilterPartitionSnapshot{4, false, Slice(snapshot)}}));

    auto state = mgr.NewVersionState(/*generation=*/123);
    HashFilterPartitionState cold_partition;
    cold_partition.partition_id = 4;
    cold_partition.runtime.residency_state =
      HashFilterPartitionResidencyState::kCold;
    cold_partition.runtime.base_loaded = false;
    state->ApplyPartitionState(cold_partition);

    bool loaded = false;
    ASSERT_OK(mgr.LoadPartitionFromGenerationStore(
      state, generation_key, /*partition_id=*/4, &loaded));
    ASSERT_TRUE(loaded);
    ASSERT_FALSE(state->IsPartitionLoading(/*partition_id=*/4));

    const auto runtime_state =
        state->FindPartitionRuntimeState(/*partition_id=*/4);
    ASSERT_TRUE(runtime_state.has_value());
    ASSERT_TRUE(runtime_state->base_loaded);
    ASSERT_EQ(runtime_state->residency_state,
        HashFilterPartitionResidencyState::kHot);

    AssertLookupHit(&mgr, state, /*partition_id=*/4, /*hash_key=*/100,
            /*kse=*/7);
    AssertLookupHit(&mgr, state, /*partition_id=*/4, /*hash_key=*/101,
            /*kse=*/8);
  }

    TEST_F(HashCuckooFilterManagerTest,
         LoadPartitionFromGenerationStoreEvictsResidentPartitionWhenOverBudget) {
      temp_dir_ = test::PerThreadDBPath(
        env_, "hash_cuckoo_filter_partition_budget_load_test");
      DestroyDir(env_, temp_dir_).PermitUncheckedError();
      ASSERT_OK(env_->CreateDirIfMissing(temp_dir_));

      HashFilterManagerRuntimeOptions runtime_options;
      runtime_options.min_residency_time_micros = 0;
      runtime_options.env = env_;
      runtime_options.generation_store_dir = temp_dir_;

      HashCuckooFilterManager state_mgr(/*default_capacity=*/10000,
                                        runtime_options);

      CuckooFilter resident_filter(32);
      ASSERT_EQ(cuckoofilter::Ok, resident_filter.Add(/*item=*/300, KSE{17}));
      ASSERT_EQ(cuckoofilter::Ok, resident_filter.Add(/*item=*/301, KSE{18}));
      std::string resident_snapshot;
      ASSERT_OK(resident_filter.SerializeSnapshot(&resident_snapshot));

      CuckooFilter incoming_filter(32);
      ASSERT_EQ(cuckoofilter::Ok, incoming_filter.Add(/*item=*/400, KSE{27}));
      std::string incoming_snapshot;
      ASSERT_OK(incoming_filter.SerializeSnapshot(&incoming_snapshot));

      std::shared_ptr<HashFilterVersionState> state;
        ASSERT_OK(state_mgr.BuildVersionStateFromSnapshots(
        /*generation=*/200,
        {HashFilterPartitionSnapshot{4, false, Slice(resident_snapshot)}},
        &state));
      ASSERT_NE(state, nullptr);

      const HashFilterMemoryStats resident_memory =
          state_mgr.GetVersionStateMemoryStats(state);
      ASSERT_GT(resident_memory.filter_bytes, 0U);

      HashFilterMmapStore store(env_, temp_dir_);
      ASSERT_OK(store.Init());
      const uint64_t generation_key = 555666ULL;
      ASSERT_OK(store.PublishPartitionSnapshots(
        generation_key,
        {HashFilterPartitionSnapshot{9, false, Slice(incoming_snapshot)}}));

        HashFilterManagerRuntimeOptions budget_runtime_options = runtime_options;
        budget_runtime_options.max_resident_filter_bytes =
          resident_memory.filter_bytes + incoming_snapshot.size() - 1;
        HashCuckooFilterManager budget_mgr(/*default_capacity=*/10000,
                         budget_runtime_options);

      bool loaded = false;
        ASSERT_OK(budget_mgr.LoadPartitionFromGenerationStore(state, generation_key,
                                  /*partition_id=*/9,
                                  &loaded));
      ASSERT_TRUE(loaded);

      const HashFilterPartitionState evicted_partition =
        state->GetPartitionState(/*partition_id=*/4);
      ASSERT_FALSE(evicted_partition.HasReadableView());
      ASSERT_EQ(evicted_partition.runtime.residency_state,
          HashFilterPartitionResidencyState::kCold);

      const HashFilterPartitionState loaded_partition =
        state->GetPartitionState(/*partition_id=*/9);
      ASSERT_TRUE(loaded_partition.HasReadableView());
      ASSERT_EQ(loaded_partition.runtime.residency_state,
          HashFilterPartitionResidencyState::kHot);

      KSE kse{};
    ASSERT_EQ(budget_mgr.LookupInFilter(state, /*partition_id=*/9,
                                        /*hash_key=*/400, &kse),
          HashFilterLookupResult::kHit);
  }

  TEST_F(HashCuckooFilterManagerTest,
       LoadPartitionFromGenerationStoreForceEvictsYoungResidentPartition) {
    temp_dir_ = test::PerThreadDBPath(
        env_, "hash_cuckoo_filter_partition_force_load_test");
    DestroyDir(env_, temp_dir_).PermitUncheckedError();
    ASSERT_OK(env_->CreateDirIfMissing(temp_dir_));

    HashFilterManagerRuntimeOptions runtime_options;
    runtime_options.min_residency_time_micros = 24ULL * 60ULL * 60ULL * 1000ULL *
                                                1000ULL;
    runtime_options.env = env_;
    runtime_options.generation_store_dir = temp_dir_;

    HashCuckooFilterManager state_mgr(/*default_capacity=*/10000,
                                      runtime_options);

    CuckooFilter resident_filter(32);
    ASSERT_EQ(cuckoofilter::Ok, resident_filter.Add(/*item=*/300, KSE{17}));
    ASSERT_EQ(cuckoofilter::Ok, resident_filter.Add(/*item=*/301, KSE{18}));
    std::string resident_snapshot;
    ASSERT_OK(resident_filter.SerializeSnapshot(&resident_snapshot));

    CuckooFilter incoming_filter(32);
    ASSERT_EQ(cuckoofilter::Ok, incoming_filter.Add(/*item=*/400, KSE{27}));
    std::string incoming_snapshot;
    ASSERT_OK(incoming_filter.SerializeSnapshot(&incoming_snapshot));

    std::shared_ptr<HashFilterVersionState> state;
    ASSERT_OK(state_mgr.BuildVersionStateFromSnapshots(
        /*generation=*/201,
        {HashFilterPartitionSnapshot{4, false, Slice(resident_snapshot)}},
        &state));
    ASSERT_NE(state, nullptr);

    const HashFilterMemoryStats resident_memory =
        state_mgr.GetVersionStateMemoryStats(state);
    ASSERT_GT(resident_memory.filter_bytes, 0U);

    HashFilterMmapStore store(env_, temp_dir_);
    ASSERT_OK(store.Init());
    const uint64_t generation_key = 555777ULL;
    ASSERT_OK(store.PublishPartitionSnapshots(
        generation_key,
        {HashFilterPartitionSnapshot{9, false, Slice(incoming_snapshot)}}));

    HashFilterManagerRuntimeOptions budget_runtime_options = runtime_options;
    budget_runtime_options.max_resident_filter_bytes =
        resident_memory.filter_bytes + incoming_snapshot.size() - 1;
    HashCuckooFilterManager budget_mgr(/*default_capacity=*/10000,
                                       budget_runtime_options);

    bool loaded = false;
    ASSERT_OK(budget_mgr.LoadPartitionFromGenerationStore(
        state, generation_key, /*partition_id=*/9, &loaded));
    ASSERT_TRUE(loaded);

    const HashFilterPartitionState evicted_partition =
        state->GetPartitionState(/*partition_id=*/4);
    ASSERT_FALSE(evicted_partition.HasReadableView());
    ASSERT_EQ(evicted_partition.runtime.residency_state,
              HashFilterPartitionResidencyState::kCold);

    const HashFilterPartitionState loaded_partition =
        state->GetPartitionState(/*partition_id=*/9);
    ASSERT_TRUE(loaded_partition.HasReadableView());
    ASSERT_EQ(loaded_partition.runtime.residency_state,
              HashFilterPartitionResidencyState::kHot);

    KSE kse{};
    ASSERT_EQ(budget_mgr.LookupInFilter(state, /*partition_id=*/9,
                                        /*hash_key=*/400, &kse),
              HashFilterLookupResult::kHit);
  }

      TEST_F(HashCuckooFilterManagerTest,
           ConcurrentPartitionLoadReturnsTryAgainForFollowers) {
        temp_dir_ = test::PerThreadDBPath(
          env_, "hash_cuckoo_filter_partition_concurrent_load_test");
        DestroyDir(env_, temp_dir_).PermitUncheckedError();
        ASSERT_OK(env_->CreateDirIfMissing(temp_dir_));

        HashFilterManagerRuntimeOptions runtime_options;
        runtime_options.min_residency_time_micros = 0;
        runtime_options.env = env_;
        runtime_options.generation_store_dir = temp_dir_;

        HashCuckooFilterManager mgr(/*default_capacity=*/10000,
                      runtime_options);

        CuckooFilter filter(32);
        ASSERT_EQ(cuckoofilter::Ok, filter.Add(/*item=*/500, KSE{31}));
        std::string snapshot;
        ASSERT_OK(filter.SerializeSnapshot(&snapshot));

        HashFilterMmapStore store(env_, temp_dir_);
        ASSERT_OK(store.Init());
        const uint64_t generation_key = 777888ULL;
        ASSERT_OK(store.PublishPartitionSnapshots(
          generation_key, {HashFilterPartitionSnapshot{12, false, Slice(snapshot)}}));

        auto state = mgr.NewVersionState(/*generation=*/300);
        HashFilterPartitionState cold_partition;
        cold_partition.partition_id = 12;
        cold_partition.runtime.residency_state =
          HashFilterPartitionResidencyState::kCold;
        cold_partition.runtime.base_loaded = false;
        state->ApplyPartitionState(cold_partition);

        std::promise<void> loader_entered;
        std::promise<void> loader_release;
        auto entered_future = loader_entered.get_future().share();
        auto release_future = loader_release.get_future().share();

        SyncPoint::GetInstance()->SetCallBack(
          "HashCuckooFilterManager::LoadPartitionFromGenerationStore:AfterBegin",
          [&](void*) {
          loader_entered.set_value();
          release_future.wait();
          });
        SyncPoint::GetInstance()->EnableProcessing();

        bool first_loaded = false;
        Status first_status;
        std::thread first_loader([&]() {
        first_status = mgr.LoadPartitionFromGenerationStore(
          state, generation_key, /*partition_id=*/12, &first_loaded);
        });

        entered_future.wait();

        bool second_loaded = true;
        const Status second_status = mgr.LoadPartitionFromGenerationStore(
          state, generation_key, /*partition_id=*/12, &second_loaded);
        ASSERT_TRUE(second_status.IsTryAgain());
        ASSERT_FALSE(second_loaded);

        loader_release.set_value();
        first_loader.join();

        SyncPoint::GetInstance()->DisableProcessing();
        SyncPoint::GetInstance()->ClearAllCallBacks();

        ASSERT_OK(first_status);
        ASSERT_TRUE(first_loaded);
        ASSERT_FALSE(state->IsPartitionLoading(/*partition_id=*/12));

        KSE kse{};
        ASSERT_EQ(mgr.LookupInFilter(state, /*partition_id=*/12, /*hash_key=*/500,
                       &kse),
            HashFilterLookupResult::kHit);
      }

  TEST_F(HashCuckooFilterManagerTest,
       LoadPartitionFromGenerationStoreMarksUnavailableWhenSnapshotMissing) {
    temp_dir_ = test::PerThreadDBPath(
      env_, "hash_cuckoo_filter_partition_load_missing_test");
    DestroyDir(env_, temp_dir_).PermitUncheckedError();
    ASSERT_OK(env_->CreateDirIfMissing(temp_dir_));

    HashFilterManagerRuntimeOptions runtime_options;
    runtime_options.env = env_;
    runtime_options.generation_store_dir = temp_dir_;

    HashCuckooFilterManager mgr(/*default_capacity=*/10000,
                  runtime_options);

    auto state = mgr.NewVersionState(/*generation=*/124);
    HashFilterPartitionState cold_partition;
    cold_partition.partition_id = 5;
    cold_partition.runtime.residency_state =
      HashFilterPartitionResidencyState::kCold;
    cold_partition.runtime.base_loaded = false;
    state->ApplyPartitionState(cold_partition);

    bool loaded = true;
    Status s = mgr.LoadPartitionFromGenerationStore(
      state, /*generation_key=*/111222ULL, /*partition_id=*/5, &loaded);
    ASSERT_TRUE(s.IsNotFound());
    ASSERT_FALSE(loaded);
    ASSERT_FALSE(state->IsPartitionLoading(/*partition_id=*/5));
    ASSERT_TRUE(state->IsPartitionUnavailable(/*partition_id=*/5));
    ASSERT_EQ(mgr.LookupInFilter(state, /*partition_id=*/5, /*hash_key=*/500,
                   nullptr),
        HashFilterLookupResult::kUnavailable);
  }

  TEST_F(HashCuckooFilterManagerTest,
       LoadPartitionFromGenerationStoreMarksUnavailableOnCorruptedSnapshot) {
    temp_dir_ = test::PerThreadDBPath(
      env_, "hash_cuckoo_filter_partition_load_corrupted_test");
    DestroyDir(env_, temp_dir_).PermitUncheckedError();
    ASSERT_OK(env_->CreateDirIfMissing(temp_dir_));

    HashFilterManagerRuntimeOptions runtime_options;
    runtime_options.env = env_;
    runtime_options.generation_store_dir = temp_dir_;

    HashCuckooFilterManager mgr(/*default_capacity=*/10000,
                  runtime_options);

    HashFilterMmapStore store(env_, temp_dir_);
    ASSERT_OK(store.Init());
    const uint64_t generation_key = 333444ULL;
    std::string corrupted_snapshot = "not-a-valid-cuckoo-filter-snapshot";
    ASSERT_OK(store.PublishPartitionSnapshots(
      generation_key,
      {HashFilterPartitionSnapshot{6, false, Slice(corrupted_snapshot)}}));

    auto state = mgr.NewVersionState(/*generation=*/200);
    HashFilterPartitionState cold_partition;
    cold_partition.partition_id = 6;
    cold_partition.runtime.residency_state =
      HashFilterPartitionResidencyState::kCold;
    cold_partition.runtime.base_loaded = false;
    state->ApplyPartitionState(cold_partition);

    bool loaded = true;
    const Status load_status = mgr.LoadPartitionFromGenerationStore(
      state, generation_key, /*partition_id=*/6, &loaded);
    ASSERT_TRUE(load_status.IsCorruption());
    ASSERT_FALSE(loaded);
    ASSERT_TRUE(state->IsPartitionUnavailable(/*partition_id=*/6));
    ASSERT_EQ(mgr.LookupInFilter(state, /*partition_id=*/6,
                   /*hash_key=*/999, nullptr),
        HashFilterLookupResult::kUnavailable);
  }

TEST_F(HashCuckooFilterManagerTest,
       PublishLoadAndRebalanceBaseOnlyStateThroughMmapStore) {
  temp_dir_ =
      test::PerThreadDBPath(env_, "hash_cuckoo_filter_mmap_rebalance_test");
  DestroyDir(env_, temp_dir_).PermitUncheckedError();
  ASSERT_OK(env_->CreateDirIfMissing(temp_dir_));

  HashFilterManagerRuntimeOptions runtime_options;
  runtime_options.env = env_;
  runtime_options.generation_store_dir = temp_dir_;

  HashCuckooFilterManager mgr(/*default_capacity=*/10000,
                              runtime_options);

  CuckooFilter hot_filter(32);
  ASSERT_EQ(cuckoofilter::Ok, hot_filter.Add(/*item=*/100, KSE{7}));
  ASSERT_EQ(cuckoofilter::Ok, hot_filter.Add(/*item=*/101, KSE{8}));

  CuckooFilter cold_filter(32);
  ASSERT_EQ(cuckoofilter::Ok, cold_filter.Add(/*item=*/200, KSE{11}));

  std::string hot_snapshot;
  std::string cold_snapshot;
  ASSERT_OK(hot_filter.SerializeSnapshot(&hot_snapshot));
  ASSERT_OK(cold_filter.SerializeSnapshot(&cold_snapshot));

  std::shared_ptr<HashFilterVersionState> state;
  ASSERT_OK(mgr.BuildVersionStateFromSnapshots(
      /*generation=*/91,
      {HashFilterPartitionSnapshot{4, false, Slice(hot_snapshot)},
       HashFilterPartitionSnapshot{9, false, Slice(cold_snapshot)}},
      &state));
  ASSERT_NE(state, nullptr);

  ASSERT_OK(mgr.PublishVersionState(*state, /*generation_key=*/424242ULL));

  HashFilterMmapStore store(env_, temp_dir_);
  std::unique_ptr<HashFilterMmapStore::MappedGeneration> mapped;
  ASSERT_OK(store.OpenGeneration(/*generation=*/424242ULL, &mapped));
  ASSERT_NE(mapped, nullptr);
  ASSERT_EQ(mapped->partition_entries.size(), 2U);

  std::vector<HashFilterPartitionSnapshot> partition_snapshots;
  partition_snapshots.reserve(mapped->partition_entries.size());
  for (const auto& entry : mapped->partition_entries) {
    partition_snapshots.push_back(HashFilterPartitionSnapshot{
        entry.partition_id,
        (entry.flags & HashFilterFileFormat::kPartitionEntryFlagUnavailable) != 0,
        Slice(mapped->payload.data() + static_cast<size_t>(entry.offset),
              static_cast<size_t>(entry.length))});
  }

  std::shared_ptr<HashFilterVersionState> loaded_state;
  ASSERT_OK(mgr.BuildVersionStateFromSnapshots(mapped->header.generation,
                                               partition_snapshots,
                                               &loaded_state));
  ASSERT_NE(loaded_state, nullptr);
  ASSERT_EQ(loaded_state->generation, 424242ULL);

  AssertLookupHit(&mgr, loaded_state, /*partition_id=*/4, /*hash_key=*/100,
                  /*kse=*/7);
  AssertLookupHit(&mgr, loaded_state, /*partition_id=*/4, /*hash_key=*/101,
                  /*kse=*/8);
  AssertLookupHit(&mgr, loaded_state, /*partition_id=*/9, /*hash_key=*/200,
                  /*kse=*/11);
  AssertLookupMiss(&mgr, loaded_state, /*partition_id=*/4, /*hash_key=*/999);
  ASSERT_TRUE(loaded_state->IsPartitionMissAuthoritative(/*partition_id=*/4));
  ASSERT_TRUE(loaded_state->IsPartitionMissAuthoritative(/*partition_id=*/9));

  const HashFilterMemoryStats memory_stats =
      mgr.GetVersionStateMemoryStats(loaded_state);
  ASSERT_EQ(memory_stats.filter_partitions, 2U);
  ASSERT_EQ(memory_stats.filter_entries, 3U);
  ASSERT_GT(memory_stats.filter_bytes, 0U);

  HashFilterResidencyManagerOptions residency_options;
  residency_options.max_resident_bytes =
      loaded_state->GetPartitionState(/*partition_id=*/4).ResidentBytes();
  residency_options.min_residency_time_micros = 1;
  HashFilterResidencyManager residency_manager(residency_options);

  auto hot_partition = loaded_state->GetPartitionState(/*partition_id=*/4);
  auto cold_partition = loaded_state->GetPartitionState(/*partition_id=*/9);
  hot_partition.runtime.residency_state = HashFilterPartitionResidencyState::kHot;
  hot_partition.runtime.SetBenefitProfile(/*count=*/10,
                                          /*bytes=*/64ULL << 20);
  cold_partition.runtime.residency_state = HashFilterPartitionResidencyState::kHot;
  cold_partition.runtime.SetBenefitProfile(/*count=*/1,
                                           /*bytes=*/4ULL << 20);

  HashFilterResidencyManager::PartitionStateMap partitions;
  partitions.emplace(hot_partition.partition_id, hot_partition);
  partitions.emplace(cold_partition.partition_id, cold_partition);

  residency_manager.ApplyBudget(&partitions, /*now_micros=*/2000);
  ASSERT_EQ(partitions[9].runtime.residency_state,
            HashFilterPartitionResidencyState::kCold);
  ASSERT_NE(partitions[4].runtime.residency_state,
            HashFilterPartitionResidencyState::kUnavailable);
  ASSERT_TRUE(partitions[4].HasReadableView());
}

TEST_F(HashCuckooFilterManagerTest,
       ApplyBudgetPrefersHigherSstCountWhenAccessAgeMatches) {
  HashFilterResidencyManagerOptions options;
  options.min_residency_time_micros = 1;

  HashFilterPartitionState few_ssts;
  few_ssts.partition_id = 1;
  few_ssts.AttachBaseView(MakeSharedFilter({{100, 7}}));
  few_ssts.runtime.residency_state = HashFilterPartitionResidencyState::kHot;
  few_ssts.runtime.SetBenefitProfile(/*count=*/1, /*bytes=*/4ULL << 20);
  few_ssts.runtime.SetLastAccessMicros(1000);
  few_ssts.runtime.SetLastPromoteMicros(1000);

  HashFilterPartitionState many_ssts;
  many_ssts.partition_id = 2;
  many_ssts.AttachBaseView(MakeSharedFilter({{200, 8}}));
  many_ssts.runtime.residency_state = HashFilterPartitionResidencyState::kHot;
  many_ssts.runtime.SetBenefitProfile(/*count=*/8, /*bytes=*/4ULL << 20);
  many_ssts.runtime.SetLastAccessMicros(1000);
  many_ssts.runtime.SetLastPromoteMicros(1000);

  ASSERT_EQ(few_ssts.ResidentBytes(), many_ssts.ResidentBytes());
  options.max_resident_bytes = few_ssts.ResidentBytes();
  HashFilterResidencyManager residency_manager(options);

  HashFilterResidencyManager::PartitionStateMap partitions;
  partitions.emplace(few_ssts.partition_id, few_ssts);
  partitions.emplace(many_ssts.partition_id, many_ssts);

  residency_manager.ApplyBudget(&partitions, /*now_micros=*/5000);

  ASSERT_EQ(partitions[1].runtime.residency_state,
            HashFilterPartitionResidencyState::kCold);
  ASSERT_NE(partitions[2].runtime.residency_state,
            HashFilterPartitionResidencyState::kUnavailable);
  ASSERT_TRUE(partitions[2].HasReadableView());
}

TEST_F(HashCuckooFilterManagerTest,
       BucketMissPollutionLowersResidencyScoreAfterVersionSync) {
  HashCuckooFilterManager mgr(/*default_capacity=*/10000);
  auto state = mgr.NewVersionState(/*generation=*/0);

  HashFilterPartitionState partition;
  partition.partition_id = 7;
  partition.AttachBaseView(MakeSharedFilter({{100, 7}}));
  partition.runtime.residency_state = HashFilterPartitionResidencyState::kHot;
  partition.runtime.SetBenefitProfile(/*count=*/4, /*bytes=*/4ULL << 20);
  partition.runtime.SetBucketMissProfile(/*count=*/0, /*bucket_count=*/1024);
  partition.runtime.SetLastAccessMicros(1000);
  partition.runtime.SetLastPromoteMicros(1000);
  state->ApplyPartitionState(partition);

  const double before = state->GetPartitionState(/*partition_id=*/7)
                            .runtime.BaseBenefitScore();
  state->RecordBucketMissInexact(/*partition_id=*/7, /*filter_key=*/0x12345678);
  state->SyncPartitionResidencyProfile(/*partition_id=*/7);
  const double after = state->GetPartitionState(/*partition_id=*/7)
                           .runtime.BaseBenefitScore();

  ASSERT_LT(after, before);
}

TEST_F(HashCuckooFilterManagerTest,
       ApplyBudgetPrefersLowerPollutionRateWhenSstProfileMatches) {
  HashFilterResidencyManagerOptions options;
  options.min_residency_time_micros = 1;

  HashFilterPartitionState clean_partition;
  clean_partition.partition_id = 1;
  clean_partition.AttachBaseView(MakeSharedFilter({{100, 7}}));
  clean_partition.runtime.residency_state = HashFilterPartitionResidencyState::kHot;
  clean_partition.runtime.SetBenefitProfile(/*count=*/4, /*bytes=*/4ULL << 20);
  clean_partition.runtime.SetBucketMissProfile(/*count=*/0, /*bucket_count=*/1024);
  clean_partition.runtime.SetLastAccessMicros(1000);
  clean_partition.runtime.SetLastPromoteMicros(1000);

  HashFilterPartitionState polluted_partition = clean_partition;
  polluted_partition.partition_id = 2;
  polluted_partition.runtime.SetBucketMissProfile(/*count=*/768,
                                                  /*bucket_count=*/1024);

  ASSERT_EQ(clean_partition.ResidentBytes(), polluted_partition.ResidentBytes());
  ASSERT_GT(clean_partition.runtime.BaseBenefitScore(),
            polluted_partition.runtime.BaseBenefitScore());

  options.max_resident_bytes = clean_partition.ResidentBytes();
  HashFilterResidencyManager residency_manager(options);

  HashFilterResidencyManager::PartitionStateMap partitions;
  partitions.emplace(clean_partition.partition_id, clean_partition);
  partitions.emplace(polluted_partition.partition_id, polluted_partition);

  residency_manager.ApplyBudget(&partitions, /*now_micros=*/5000);

  ASSERT_EQ(partitions[2].runtime.residency_state,
            HashFilterPartitionResidencyState::kCold);
  ASSERT_NE(partitions[1].runtime.residency_state,
            HashFilterPartitionResidencyState::kUnavailable);
  ASSERT_TRUE(partitions[1].HasReadableView());
}

TEST_F(HashCuckooFilterManagerTest,
       ApplyBudgetEvictsUnavailablePartitionsBeforeHotOnes) {
  HashFilterResidencyManagerOptions options;
  options.min_residency_time_micros = 1;

  HashFilterPartitionState unavailable_partition;
  unavailable_partition.partition_id = 3;
  unavailable_partition.AttachBaseView(MakeSharedFilter({{300, 9}}));
  unavailable_partition.MarkUnavailable();
  unavailable_partition.runtime.SetBenefitProfile(/*count=*/10,
                                                  /*bytes=*/64ULL << 20);
  unavailable_partition.runtime.SetBucketMissProfile(/*count=*/0,
                                                     /*bucket_count=*/1024);
  unavailable_partition.runtime.SetLastAccessMicros(1000);
  unavailable_partition.runtime.SetLastPromoteMicros(1000);

  HashFilterPartitionState hot_partition;
  hot_partition.partition_id = 4;
  hot_partition.AttachBaseView(MakeSharedFilter({{200, 8}}));
  hot_partition.runtime.residency_state = HashFilterPartitionResidencyState::kHot;
  hot_partition.runtime.SetBenefitProfile(/*count=*/1, /*bytes=*/4ULL << 20);
  hot_partition.runtime.SetBucketMissProfile(/*count=*/0, /*bucket_count=*/1024);
  hot_partition.runtime.SetLastAccessMicros(1000);
  hot_partition.runtime.SetLastPromoteMicros(1000);

  ASSERT_EQ(unavailable_partition.ResidentBytes(), hot_partition.ResidentBytes());
  options.max_resident_bytes = hot_partition.ResidentBytes();
  HashFilterResidencyManager residency_manager(options);

  HashFilterResidencyManager::PartitionStateMap partitions;
  partitions.emplace(unavailable_partition.partition_id, unavailable_partition);
  partitions.emplace(hot_partition.partition_id, hot_partition);

  residency_manager.ApplyBudget(&partitions, /*now_micros=*/5000);

  ASSERT_TRUE(partitions[3].unavailable);
  ASSERT_FALSE(partitions[3].HasReadableView());
  ASSERT_NE(partitions[4].runtime.residency_state,
            HashFilterPartitionResidencyState::kUnavailable);
  ASSERT_TRUE(partitions[4].HasReadableView());
}

TEST_F(HashCuckooFilterManagerTest,
       ApplyDeltaRefreshesBenefitProfileAndPrefersLargerSstBytesOnTies) {
  HashCuckooFilterManager mgr(/*default_capacity=*/10000);

  auto base_state = mgr.NewVersionState(/*generation=*/1);

  HashFilterPartitionState small_partition;
  small_partition.partition_id = 0;
  small_partition.AttachBaseView(MakeSharedFilter({{100, 7}}));
  small_partition.runtime.residency_state = HashFilterPartitionResidencyState::kHot;
  small_partition.runtime.SetBenefitProfile(/*count=*/7, /*bytes=*/128ULL << 10);
  small_partition.runtime.SetLastAccessMicros(1000);
  small_partition.runtime.SetLastPromoteMicros(1000);
  base_state->ApplyPartitionState(small_partition);

  HashFilterPartitionState large_partition;
  large_partition.partition_id = 1;
  large_partition.AttachBaseView(MakeSharedFilter({{200, 8}}));
  large_partition.runtime.residency_state = HashFilterPartitionResidencyState::kHot;
  large_partition.runtime.SetBenefitProfile(/*count=*/7, /*bytes=*/8ULL << 20);
  large_partition.runtime.SetLastAccessMicros(1000);
  large_partition.runtime.SetLastPromoteMicros(1000);
  base_state->ApplyPartitionState(large_partition);

  InternalKeyComparator internal_comparator(BytewiseComparator());
  VersionStorageInfo storage_info(&internal_comparator, BytewiseComparator(),
                                  /*num_levels=*/2, kCompactionStyleLevel,
                                  /*src_vstorage=*/nullptr,
                                  /*force_consistency_checks=*/false);

  Options options;
  options.comparator = BytewiseComparator();
  options.compaction_style = kCompactionStyleLevel;
  options.hash_fanout = 2;
  options.hash_cuckoo_filter_enabled = true;
  ImmutableOptions immutable_options(options);
  MutableCFOptions mutable_cf_options(options);

  std::vector<std::unique_ptr<FileMetaData>> files;
  const std::string partition0_key =
      MakeStoredUserKeyForPartition(/*fanout=*/2, /*partition_id=*/0,
                                    "partition-zero-");
  const std::string partition1_key =
      MakeStoredUserKeyForPartition(/*fanout=*/2, /*partition_id=*/1,
                                    "partition-one-");
  files.push_back(MakeTestFileMetaData(/*file_number=*/101,
                                       /*path_id=*/0, /*file_size=*/128,
                                       partition0_key, /*logical_level=*/0));
  files.push_back(MakeTestFileMetaData(/*file_number=*/102,
                                       /*path_id=*/0, /*file_size=*/4096,
                                       partition1_key, /*logical_level=*/0));
  for (const auto& file : files) {
    storage_info.AddFile(/*level=*/0, file.get());
  }
  storage_info.PrepareForVersionAppend(immutable_options, mutable_cf_options,
                                       /*enable_hash_partitioning=*/true);

  HashFilterDelta noop_delta;
  const auto updated_state =
      mgr.ApplyDelta(base_state, noop_delta, /*generation=*/2, &storage_info);

  const HashFilterPartitionState refreshed_small =
      updated_state->GetPartitionState(/*partition_id=*/0);
  const HashFilterPartitionState refreshed_large =
      updated_state->GetPartitionState(/*partition_id=*/1);

  ASSERT_EQ(refreshed_small.runtime.sst_count, 1U);
  ASSERT_EQ(refreshed_small.runtime.sst_bytes, 128U);
  ASSERT_EQ(refreshed_large.runtime.sst_count, 1U);
  ASSERT_EQ(refreshed_large.runtime.sst_bytes, 4096U);

  ASSERT_EQ(refreshed_small.ResidentBytes(), refreshed_large.ResidentBytes());

  HashFilterResidencyManagerOptions residency_options;
  residency_options.min_residency_time_micros = 1;
  residency_options.max_resident_bytes = refreshed_small.ResidentBytes();
  HashFilterResidencyManager residency_manager(residency_options);

  HashFilterResidencyManager::PartitionStateMap partitions;
  partitions.emplace(refreshed_small.partition_id, refreshed_small);
  partitions.emplace(refreshed_large.partition_id, refreshed_large);

  residency_manager.ApplyBudget(&partitions, /*now_micros=*/5000);

  ASSERT_EQ(partitions[0].runtime.residency_state,
            HashFilterPartitionResidencyState::kCold);
  ASSERT_NE(partitions[1].runtime.residency_state,
            HashFilterPartitionResidencyState::kUnavailable);
  ASSERT_TRUE(partitions[1].HasReadableView());
}

TEST_F(HashCuckooFilterManagerTest,
       LookupRefreshesRecencyBeforeBudgetEvictionWithGenerationStore) {
  temp_dir_ = test::PerThreadDBPath(
      env_, "hash_cuckoo_filter_lookup_recency_test");
  DestroyDir(env_, temp_dir_).PermitUncheckedError();
  ASSERT_OK(env_->CreateDirIfMissing(temp_dir_));

  HashFilterManagerRuntimeOptions runtime_options;
  runtime_options.env = env_;
  runtime_options.generation_store_dir = temp_dir_;
  HashCuckooFilterManager mgr(/*default_capacity=*/10000,
                              runtime_options);

  auto version_state = std::make_shared<HashFilterVersionState>(
      /*generation=*/17, /*bucket_miss_bucket_count=*/32);

  HashFilterPartitionState stale_partition;
  stale_partition.partition_id = 4;
  stale_partition.AttachBaseView(MakeSharedFilter({{100, 7}}));
  stale_partition.runtime.residency_state = HashFilterPartitionResidencyState::kHot;
  stale_partition.runtime.SetBenefitProfile(/*count=*/4,
                                            /*bytes=*/4ULL << 20);
  stale_partition.runtime.SetLastAccessMicros(1000);
  stale_partition.runtime.SetLastPromoteMicros(1000);
  version_state->ApplyPartitionState(stale_partition);

  HashFilterPartitionState fresh_partition;
  fresh_partition.partition_id = 9;
  fresh_partition.AttachBaseView(MakeSharedFilter({{200, 8}}));
  fresh_partition.runtime.residency_state = HashFilterPartitionResidencyState::kHot;
  fresh_partition.runtime.SetBenefitProfile(/*count=*/4,
                                            /*bytes=*/4ULL << 20);
  fresh_partition.runtime.SetLastAccessMicros(1000);
  fresh_partition.runtime.SetLastPromoteMicros(1000);
  version_state->ApplyPartitionState(fresh_partition);

  KSE kse{};
  ASSERT_EQ(mgr.LookupInFilter(version_state,
                               /*partition_id=*/9, /*hash_key=*/200, &kse),
            HashFilterLookupResult::kHit);
  ASSERT_EQ(kse.value, 8);

  HashFilterPartitionState touched_partition =
      version_state->GetPartitionState(/*partition_id=*/9);
  HashFilterPartitionState stale_snapshot =
      version_state->GetPartitionState(/*partition_id=*/4);
  ASSERT_GT(touched_partition.runtime.LastAccessMicros(),
            stale_snapshot.runtime.LastAccessMicros());

  HashFilterResidencyManagerOptions options;
  options.min_residency_time_micros = 1;
  options.max_resident_bytes = touched_partition.ResidentBytes();
  HashFilterResidencyManager residency_manager(options);

  HashFilterResidencyManager::PartitionStateMap partitions;
  partitions.emplace(stale_snapshot.partition_id, stale_snapshot);
  partitions.emplace(touched_partition.partition_id, touched_partition);

  residency_manager.ApplyBudget(&partitions, env_->NowMicros());

  ASSERT_EQ(partitions[4].runtime.residency_state,
            HashFilterPartitionResidencyState::kCold);
  ASSERT_NE(partitions[9].runtime.residency_state,
            HashFilterPartitionResidencyState::kUnavailable);
  ASSERT_TRUE(partitions[9].HasReadableView());
}

  TEST_F(HashCuckooFilterManagerTest,
    PartitionStateAttachDetachStaysPartitionLocal) {
    HashFilterVersionState version_state(/*generation=*/7,
                      /*bucket_miss_bucket_count=*/32);

    HashFilterPartitionState partition_four;
    partition_four.partition_id = 4;
    partition_four.AttachBaseView(MakeSharedFilter({{100, 7}}));
    partition_four.runtime.residency_state = HashFilterPartitionResidencyState::kHot;
    partition_four.runtime.SetBenefitProfile(/*count=*/2,
                                             /*bytes=*/8ULL << 20);
    partition_four.runtime.SetLastAccessMicros(1000);
    version_state.ApplyPartitionState(partition_four);

    HashFilterPartitionState partition_nine;
    partition_nine.partition_id = 9;
    partition_nine.runtime.residency_state =
      HashFilterPartitionResidencyState::kWarm;
    partition_nine.MarkUnavailable();
    version_state.ApplyPartitionState(partition_nine);

    const HashFilterPartitionState snapshot_four =
      version_state.GetPartitionState(/*partition_id=*/4);
    const HashFilterPartitionState snapshot_nine =
      version_state.GetPartitionState(/*partition_id=*/9);

    ASSERT_TRUE(snapshot_four.HasReadableView());
    ASSERT_TRUE(snapshot_four.base_view != nullptr);
    ASSERT_FALSE(snapshot_four.unavailable);
    ASSERT_TRUE(snapshot_nine.unavailable);
    ASSERT_EQ(snapshot_nine.runtime.residency_state,
        HashFilterPartitionResidencyState::kUnavailable);

    HashFilterPartitionState updated_four = snapshot_four;
    updated_four.DetachBaseView();
    updated_four.runtime.SetBenefitProfile(/*count=*/1,
                                           /*bytes=*/2ULL << 20);
    version_state.ApplyPartitionState(updated_four);

    const HashFilterPartitionState after_update_four =
      version_state.GetPartitionState(/*partition_id=*/4);
    const HashFilterPartitionState after_update_nine =
      version_state.GetPartitionState(/*partition_id=*/9);

    ASSERT_TRUE(after_update_four.base_view == nullptr);
    ASSERT_FALSE(after_update_four.HasReadableView());
    ASSERT_TRUE(after_update_nine.unavailable);
    ASSERT_EQ(after_update_nine.runtime.residency_state,
        HashFilterPartitionResidencyState::kUnavailable);
    ASSERT_TRUE(after_update_nine.base_view == nullptr);
    ASSERT_FALSE(after_update_nine.HasReadableView());
  }

  TEST_F(HashCuckooFilterManagerTest,
       BucketMissBitsRoundTripThroughGenerationStore) {
    temp_dir_ =
      test::PerThreadDBPath(env_, "hash_cuckoo_filter_bucket_miss_round_trip");
    DestroyDir(env_, temp_dir_).PermitUncheckedError();
    ASSERT_OK(env_->CreateDirIfMissing(temp_dir_));

    HashFilterManagerRuntimeOptions runtime_options;
    runtime_options.env = env_;
    runtime_options.generation_store_dir = temp_dir_;

    HashCuckooFilterManager mgr(/*default_capacity=*/10000,
                  runtime_options);

    HashFilterMmapStore store(env_, temp_dir_);
    ASSERT_OK(store.Init());

    CuckooFilter filter(32);
    ASSERT_EQ(cuckoofilter::Ok, filter.Add(/*item=*/100, KSE{7}));

    std::string snapshot;
    ASSERT_OK(filter.SerializeSnapshot(&snapshot));

    std::shared_ptr<HashFilterVersionState> state;
    ASSERT_OK(mgr.BuildVersionStateFromSnapshots(
      /*generation=*/77,
      {HashFilterPartitionSnapshot{0, false, Slice(snapshot)}}, &state));
    ASSERT_NE(state, nullptr);

    state->RecordBucketMissInexact(/*partition_id=*/4,
                                   /*filter_key=*/1234567);
    state->RecordBucketMissInexact(/*partition_id=*/7,
                                   /*filter_key=*/7654321);
    ASSERT_FALSE(state->IsBucketMissAuthoritative(/*partition_id=*/4,
                                                  /*filter_key=*/1234567));
    ASSERT_FALSE(state->IsBucketMissAuthoritative(/*partition_id=*/7,
                                                  /*filter_key=*/7654321));

    const uint64_t generation_key = 424242ULL;
    ASSERT_OK(mgr.PublishVersionState(*state, generation_key));

    std::unique_ptr<HashFilterMmapStore::MappedGeneration> mapped;
    ASSERT_OK(store.OpenGeneration(generation_key, &mapped));
    ASSERT_NE(mapped, nullptr);

    std::vector<HashFilterPartitionSnapshot> partition_snapshots;
    partition_snapshots.reserve(mapped->partition_entries.size());
    for (const auto& entry : mapped->partition_entries) {
    if ((entry.flags & HashFilterFileFormat::kPartitionEntryFlagBucketMissBits) !=
      0) {
      partition_snapshots.push_back(HashFilterPartitionSnapshot{
        entry.partition_id, false,
        Slice(mapped->payload.data() + static_cast<size_t>(entry.offset),
          static_cast<size_t>(entry.length)),
        true});
      continue;
    }
    partition_snapshots.push_back(HashFilterPartitionSnapshot{
      entry.partition_id,
      (entry.flags & HashFilterFileFormat::kPartitionEntryFlagUnavailable) != 0,
      entry.flags & HashFilterFileFormat::kPartitionEntryFlagUnavailable
        ? Slice()
        : Slice(mapped->payload.data() + static_cast<size_t>(entry.offset),
            static_cast<size_t>(entry.length))});
    }

    std::shared_ptr<HashFilterVersionState> loaded_state;
    ASSERT_OK(mgr.BuildVersionStateFromSnapshots(mapped->header.generation,
                           partition_snapshots,
                           &loaded_state));
    ASSERT_NE(loaded_state, nullptr);
    ASSERT_FALSE(
      loaded_state->IsBucketMissAuthoritative(/*partition_id=*/4,
                                             /*filter_key=*/1234567));
    ASSERT_FALSE(loaded_state->IsBucketMissAuthoritative(/*partition_id=*/7,
                                                         /*filter_key=*/7654321));
    ASSERT_TRUE(loaded_state->IsBucketMissAuthoritative(/*partition_id=*/4,
                                                        /*filter_key=*/7654321));
    AssertLookupHit(&mgr, loaded_state, /*partition_id=*/0, /*hash_key=*/100,
            /*kse=*/7);
  }

TEST_F(HashCuckooFilterManagerTest,
       BuildVersionStateFromRouteShardsFallsBackWhenSnapshotMissing) {
  temp_dir_ =
      test::PerThreadDBPath(env_, "hash_cuckoo_filter_missing_snapshot_test");
  DestroyDir(env_, temp_dir_).PermitUncheckedError();
  ASSERT_OK(env_->CreateDirIfMissing(temp_dir_));

  HashFilterManagerRuntimeOptions runtime_options;
  runtime_options.env = env_;
  runtime_options.generation_store_dir = temp_dir_;

  HashCuckooFilterManager mgr(/*default_capacity=*/10000,
                              runtime_options);

  InternalKeyComparator internal_comparator(BytewiseComparator());
  VersionStorageInfo storage_info(&internal_comparator, BytewiseComparator(),
                                  /*num_levels=*/2,
                                  kCompactionStyleLevel,
                                  /*src_vstorage=*/nullptr,
                                  /*force_consistency_checks=*/false);

  Options options;
  options.comparator = BytewiseComparator();
  options.compaction_style = kCompactionStyleLevel;
  options.hash_fanout = 2;
  options.hash_cuckoo_filter_enabled = true;
  ImmutableOptions immutable_options(options);
  MutableCFOptions mutable_cf_options(options);

  std::vector<std::unique_ptr<FileMetaData>> files;
  const std::string partition0_key =
      MakeStoredUserKeyForPartition(/*fanout=*/2, /*partition_id=*/0,
                                    "partition-zero-");
  files.push_back(MakeTestFileMetaData(/*file_number=*/101,
                       /*path_id=*/0, /*file_size=*/128,
                       partition0_key, /*logical_level=*/0));
  for (const auto& file : files) {
    storage_info.AddFile(/*level=*/0, file.get());
  }
  storage_info.PrepareForVersionAppend(immutable_options, mutable_cf_options,
                                       /*enable_hash_partitioning=*/true);

  std::shared_ptr<HashFilterVersionState> state =
      mgr.BuildVersionStateFromRouteShards(
          /*generation=*/93, storage_info, /*table_cache=*/nullptr,
          internal_comparator,
          /*prefix_extractor=*/std::shared_ptr<const SliceTransform>());

  ASSERT_NE(state, nullptr);
  ASSERT_EQ(state->generation, 93U);
  ASSERT_TRUE(state->partitions.empty());
  ASSERT_TRUE(state->IsPartitionUnavailable(/*partition_id=*/0));
  ASSERT_TRUE(state->inexact_miss_partitions.count(0) > 0);
}

TEST_F(HashCuckooFilterManagerTest,
       BuildVersionStateFromRouteShardsDoesNotRebuildWithoutGenerationStore) {
  HashCuckooFilterManager mgr(/*default_capacity=*/10000);

  InternalKeyComparator internal_comparator(BytewiseComparator());
  VersionStorageInfo storage_info(&internal_comparator, BytewiseComparator(),
                                  /*num_levels=*/2,
                                  kCompactionStyleLevel,
                                  /*src_vstorage=*/nullptr,
                                  /*force_consistency_checks=*/false);

  Options options;
  options.comparator = BytewiseComparator();
  options.compaction_style = kCompactionStyleLevel;
  options.hash_fanout = 2;
  options.hash_cuckoo_filter_enabled = true;
  ImmutableOptions immutable_options(options);
  MutableCFOptions mutable_cf_options(options);

  std::vector<std::unique_ptr<FileMetaData>> files;
  const std::string partition0_key =
      MakeStoredUserKeyForPartition(/*fanout=*/2, /*partition_id=*/0,
                                    "partition-zero-");
  files.push_back(MakeTestFileMetaData(/*file_number=*/101,
                       /*path_id=*/0, /*file_size=*/128,
                       partition0_key, /*logical_level=*/0));
  for (const auto& file : files) {
    storage_info.AddFile(/*level=*/0, file.get());
  }
  storage_info.PrepareForVersionAppend(immutable_options, mutable_cf_options,
                                       /*enable_hash_partitioning=*/true);

  std::shared_ptr<HashFilterVersionState> state =
      mgr.BuildVersionStateFromRouteShards(
          /*generation=*/94, storage_info, /*table_cache=*/nullptr,
          internal_comparator,
          /*prefix_extractor=*/std::shared_ptr<const SliceTransform>());

  ASSERT_NE(state, nullptr);
  ASSERT_EQ(state->generation, 94U);
  ASSERT_TRUE(state->partitions.empty());
  ASSERT_TRUE(state->IsPartitionUnavailable(/*partition_id=*/0));
  ASSERT_TRUE(state->inexact_miss_partitions.count(0) > 0);
}

TEST_F(HashCuckooFilterManagerTest,
       SubmitAuthoritativeRebuildAsyncSkipsWhenNotAfterCompaction) {
  HashFilterManagerRuntimeOptions runtime_options;
  runtime_options.env = env_;
  HashCuckooFilterManager mgr(/*default_capacity=*/32,
                              runtime_options);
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
       SubmitAuthoritativeRebuildAsyncUsesSingleFlightAndDoubleCheck) {
  HashFilterManagerRuntimeOptions runtime_options;
  runtime_options.env = env_;
  HashCuckooFilterManager mgr(/*default_capacity=*/32,
                              runtime_options);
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

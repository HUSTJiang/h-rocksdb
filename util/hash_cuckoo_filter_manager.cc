#include "util/hash_cuckoo_filter_manager.h"

#include <algorithm>
#include <array>
#include <cctype>
#include <cstdint>
#include <cstring>
#include <limits>
#include <mutex>
#include <unordered_map>
#include <unordered_set>
#include <utility>

#include "db/table_cache.h"
#include "db/version_set.h"
#include "table/block_based/block_based_table_reader.h"
#include "util/autovector.h"
#include "util/cast_util.h"
#include "util/hash_key_adapter.h"
#include "util/hash_tree_routing.h"
#include "test_util/sync_point.h"

namespace ROCKSDB_NAMESPACE {
namespace {

template <typename Filter>
uint64_t ApproximateFilterMemoryUsage(const Filter& filter) {
  return ApproximateCuckooFilterMemoryUsage(filter);
}

template <typename FilterPtr>
void AccumulateFilterStats(FilterPtr* filter, size_t* partitions,
                           uint64_t* entries, uint64_t* bytes) {
  if (filter == nullptr) {
    return;
  }
  ++(*partitions);
  *entries += static_cast<uint64_t>(filter->Size());
  *bytes += ApproximateFilterMemoryUsage(*filter);
}

size_t ResolveBucketMissBitsetCapacity(const uint32_t filter_capacity,
                                       const uint32_t configured_capacity) {
  if (configured_capacity != 0) {
    return static_cast<size_t>(configured_capacity);
  }
  return std::max<size_t>(1, static_cast<size_t>(filter_capacity) * 4);
}

std::vector<size_t> ResolveBucketMissBitsetCapacities(
    const std::vector<uint32_t>& filter_capacities,
    const std::vector<uint32_t>& configured_capacities) {
  assert(!filter_capacities.empty());
  if (!configured_capacities.empty()) {
    assert(configured_capacities.size() == filter_capacities.size());
  }
  std::vector<size_t> result;
  result.reserve(filter_capacities.size());
  for (size_t level = 0; level < filter_capacities.size(); ++level) {
    const uint32_t configured = configured_capacities.empty()
                                    ? 0
                                    : configured_capacities[level];
    result.push_back(ResolveBucketMissBitsetCapacity(
        filter_capacities[level], configured));
  }
  return result;
}

uint8_t ExactRouteHashBitsForPartition(const uint32_t fanout,
                                       const uint32_t partition_id) {
  if (!HashTreeRouting::IsValidFanout(fanout)) {
    return 32;
  }
  const uint32_t prefix_bits =
      FloorLog2(fanout) * (HashTreeRouting::PartitionLevel(partition_id) + 1);
  // Hash compaction validates this prefix against the 28-bit partition-id
  // range. Keep a defensive full-domain fallback for malformed metadata.
  return prefix_bits < 32 ? static_cast<uint8_t>(32 - prefix_bits) : 32;
}

size_t ExactRouteFilterCapacityForPartition(const uint32_t level_capacity,
                                            const uint32_t fanout,
                                            const uint32_t partition_id) {
  if (!HashTreeRouting::IsValidFanout(fanout)) {
    return level_capacity;
  }

  // Keep explicitly small filters bounded: callers use them to keep the
  // filter small and rely on overflow fallback. The default 100,000-entry
  // route filter is the compatibility case that needs the exact-domain floor
  // below.
  constexpr uint32_t kDefaultRouteFilterCapacity = 100000;
  if (level_capacity < kDefaultRouteFilterCapacity) {
    return level_capacity;
  }

  const uint8_t hash_bits =
      ExactRouteHashBitsForPartition(fanout, partition_id);
  // A route filter represents a hash by a 16-bit tag and one endpoint of a
  // cuckoo edge.  Four slots per bucket mean this capacity yields enough
  // buckets to cover the partition-local hash domain, except for the tiny
  // unavoidable tag-zero gap.  Without this floor, F=2 level-0 filters with
  // a nominal capacity of 100,000 receive only 32,768 buckets, although they
  // need 65,536 to encode a 31-bit suffix.
  constexpr uint8_t kTagBits = 16;
  constexpr uint8_t kSlotsPerBucketBits = 2;
  if (hash_bits <= kTagBits - kSlotsPerBucketBits) {
    return level_capacity;
  }
  const uint8_t capacity_bits =
      static_cast<uint8_t>(hash_bits - kTagBits + kSlotsPerBucketBits);
  const size_t minimum_capacity = size_t{1} << capacity_bits;
  return std::max(static_cast<size_t>(level_capacity), minimum_capacity);
}

std::shared_ptr<HashFilterVersionState> MakeUnavailableFallbackState(
    const HashCuckooFilterManager& mgr, const uint64_t generation,
    const VersionStorageInfo& storage_info) {
  auto fallback_state = mgr.NewVersionState(generation);
  const auto num_levels = static_cast<uint32_t>(storage_info.num_levels());
  if (num_levels <= 1) {
    return fallback_state;
  }

  const uint32_t bottom_level = num_levels - 1;
  for (const auto& [partition_id, files] : storage_info.FilesByPartition()) {
    if (files.empty()) {
      continue;
    }
    if (HashTreeRouting::PartitionLevel(partition_id) >= bottom_level) {
      continue;
    }
    fallback_state->MarkPartitionInexactMiss(partition_id);
    fallback_state->MarkPartitionUnavailable(partition_id);
  }
  return fallback_state;
}

std::shared_ptr<HashFilterVersionState> CloneVersionStateForCow(
    const HashCuckooFilterManager& mgr,
    const std::shared_ptr<HashFilterVersionState>& base_state) {
  if (base_state == nullptr) {
    return nullptr;
  }
  auto cloned = mgr.NewVersionState(base_state->generation);
  HashFilterVersionState::StateLock base_lock(*base_state);
  cloned->partitions = base_state->partitions;
  cloned->last_authoritative_rebuild_generations =
      base_state->last_authoritative_rebuild_generations;
  cloned->CopyPartitionMissStateFrom(*base_state);
  cloned->CopyBucketMissBitsFrom(*base_state);
  return cloned;
}

bool IsOverflowBitsetPastRebuildThreshold(const uint32_t set_bits,
                                          const size_t bucket_count) {
  constexpr uint64_t kThresholdNumerator = 2;
  constexpr uint64_t kThresholdDenominator = 5;
  if (bucket_count == 0) {
    return false;
  }
  return static_cast<uint64_t>(set_bits) * kThresholdDenominator >
         static_cast<uint64_t>(bucket_count) * kThresholdNumerator;
}

bool ShouldTriggerAuthoritativeRebuild(
    const HashCuckooFilterManager& mgr,
    const std::shared_ptr<HashFilterVersionState>& state,
    const uint32_t partition_id,
    const HashFilterAuthoritativeRebuildOptions& options,
    const bool after_compaction) {
  (void)mgr;
  if (state == nullptr) {
    return false;
  }
  if (!after_compaction) {
    return false;
  }
  if (options.expected_generation != 0 &&
      state->generation != options.expected_generation) {
    return false;
  }
  const auto filter = state->FindPartitionBaseFilter(partition_id);
  const bool insertion_saturated =
      filter != nullptr &&
      (filter->HasVictim() || filter->HasRejectedInserts());
  const size_t bucket_count = state->BucketMissBucketCount(partition_id);
  const uint32_t polluted_buckets =
      bucket_count == 0 ? 0 : state->BucketMissSetCount(partition_id);
  if (!insertion_saturated &&
      !IsOverflowBitsetPastRebuildThreshold(polluted_buckets, bucket_count)) {
    return false;
  }
  const uint64_t last_rebuild_generation =
      state->LastAuthoritativeRebuildGeneration(partition_id);
  if (last_rebuild_generation != 0 && options.min_generation_gap > 0 &&
      state->generation <=
          last_rebuild_generation + options.min_generation_gap - 1) {
    return false;
  }
  return true;
}

struct AuthoritativeRebuildResult {
  Status status;
  std::unique_ptr<CuckooFilter> filter;
  std::vector<uint64_t> bucket_miss_inexact_keys;
  uint32_t sst_count = 0;
  uint64_t sst_bytes = 0;
  uint64_t total_sst_entries = 0;
  uint64_t post_compaction_unique_entries = 0;
  bool rebuilt = false;
};

struct AuthoritativeRebuildInputSnapshot {
  int num_levels = 0;
  uint32_t hash_fanout = 0;
  std::vector<FileMetaData> partition_files;
};

template <typename EntryVisitor>
Status ReadHashRouteEntriesFromTableCache(
    TableCache* table_cache, const ReadOptions& options,
    const InternalKeyComparator& internal_comparator,
    const FileMetaData& file_meta, uint32_t partition_id,
    EntryVisitor&& visitor,
    const std::shared_ptr<const SliceTransform>& prefix_extractor,
    uint64_t* table_entry_count = nullptr) {
  if (table_cache == nullptr || !table_cache->IsBlockBasedTableFactory()) {
    return Status::NotSupported("hash route shard requires block-based table");
  }

  Status s;
  TableReader* reader = file_meta.fd.table_reader;
  TableCache::TypedHandle* handle = nullptr;
  if (reader == nullptr) {
    s = table_cache->FindHashRouteDirectTable(
        options, internal_comparator, file_meta, &handle, prefix_extractor,
        options.read_tier == kBlockCacheTier /* no_io */,
        true /* record_read_stats */, nullptr /* file_read_hist */,
        /*level=*/-1, file_meta.temperature,
        true /* allow_hash_route_handle_rebuild_from_index */);
    if (s.IsNotSupported()) {
      s = Status::NotFound("hash route shard unavailable");
    }
    if (s.ok()) {
      if (handle == nullptr) {
        return Status::Corruption(
            "hash route table lookup returned a null cache handle");
      }
      reader = table_cache->get_cache().Value(handle);
      if (reader == nullptr) {
        table_cache->get_cache().Release(handle);
        handle = nullptr;
        return Status::Corruption(
            "hash route table lookup returned a null table reader");
      }
    }
  }
  if (s.ok()) {
    if (reader == nullptr) {
      if (handle != nullptr) {
        table_cache->get_cache().Release(handle);
      }
      return Status::Corruption("hash route table reader is null");
    }
    auto* block_based_table = static_cast_with_check<BlockBasedTable>(reader);
    s = block_based_table->EnsureHashRouteDataBlockHandlesForRebuild(options);
    if (!s.ok()) {
      if (s.IsNotFound()) {
        s = Status::NotFound("hash route data block handles unavailable");
      }
      if (handle != nullptr) {
        table_cache->get_cache().Release(handle);
      }
      return s;
    }
    if (table_entry_count != nullptr) {
      *table_entry_count = 0;
      if (auto props = reader->GetTableProperties(); props != nullptr) {
        if (props->num_range_deletions > props->num_entries) {
          if (handle != nullptr) {
            table_cache->get_cache().Release(handle);
          }
          return Status::Corruption(
              "hash route table properties have invalid deletion counts");
        }
        *table_entry_count = props->num_entries - props->num_range_deletions;
      }
    }
    s = block_based_table->VisitHashRouteEntries(
        options, partition_id, std::forward<EntryVisitor>(visitor));
  }
  if (handle != nullptr) {
    table_cache->get_cache().Release(handle);
  }
  return s;
}

AuthoritativeRebuildResult BuildAuthoritativeFilterFromSst(
    const HashCuckooFilterManager& mgr,
    const AuthoritativeRebuildInputSnapshot& input_snapshot,
    TableCache* table_cache,
    const InternalKeyComparator& internal_comparator,
    const std::shared_ptr<const SliceTransform>& prefix_extractor,
    const uint32_t partition_id) {
  AuthoritativeRebuildResult result;
  result.status = Status::OK();
  if (table_cache == nullptr || !table_cache->IsBlockBasedTableFactory()) {
    result.status = Status::NotSupported("hash route shard requires block-based table");
    return result;
  }
  if (input_snapshot.num_levels <= 1) {
    result.status = Status::InvalidArgument("storage has insufficient levels");
    return result;
  }
  if (!HashTreeRouting::IsValidLayout(input_snapshot.hash_fanout,
                                      input_snapshot.num_levels)) {
    result.status = Status::Corruption(
        "authoritative rebuild has invalid hash geometry");
    return result;
  }
  const uint32_t bottom_level =
      static_cast<uint32_t>(input_snapshot.num_levels - 1);
  if (HashTreeRouting::PartitionLevel(partition_id) >= bottom_level) {
    result.status = Status::InvalidArgument("partition belongs to bottom level");
    return result;
  }

  autovector<const FileMetaData*, 8> partition_files;
  partition_files.reserve(input_snapshot.partition_files.size());
  for (const auto& file_meta : input_snapshot.partition_files) {
    partition_files.push_back(&file_meta);
    result.sst_bytes += file_meta.fd.GetFileSize();
  }
  result.sst_count = static_cast<uint32_t>(partition_files.size());

  std::unordered_map<uint32_t, HashFilterEntry> latest_entries;
  std::unordered_set<uint32_t> collision_hashes;
  // FilesByPartition() orders non-bottom files newest-first. Merge in the
  // opposite direction so a later assignment always represents the newest
  // route entry, matching BuildVersionStateFromRouteShards().
  for (auto file_it = partition_files.rbegin();
       file_it != partition_files.rend(); ++file_it) {
    const FileMetaData* file = *file_it;
    std::unordered_set<uint32_t> file_hashes;
    ReadOptions read_options;
    size_t entries_in_file = 0;
    uint64_t table_entry_count = 0;
    Status s = ReadHashRouteEntriesFromTableCache(
        table_cache, read_options, internal_comparator, *file, partition_id,
        [&](uint32_t hash_value, const HashFilterEntry& entry) {
          if (!file_hashes.insert(hash_value).second) {
            // A table builder suppresses repeated versions of one user key
            // within an SST. A repeated raw hash in this same SST therefore
            // represents distinct logical keys and cannot use direct routing.
            collision_hashes.insert(hash_value);
          }
          const auto [it, inserted] = latest_entries.emplace(hash_value, entry);
          if (!inserted) {
            // Route shards do not retain the logical key, so a repeated hash
            // across SSTs cannot be distinguished from a real 32-bit hash
            // collision. Keep the newest route for positive probes, but make
            // misses for this hash non-authoritative. Otherwise deleting the
            // newest route could hide an older, distinct logical key.
            collision_hashes.insert(hash_value);
            it->second = entry;
          }
          ++entries_in_file;
          return Status::OK();
        },
        prefix_extractor, &table_entry_count);
    if (s.IsNotFound()) {
      // Route shard metadata is missing on at least one post-compaction file.
      // Rebuilding from incomplete routing data would risk incorrect
      // authoritative misses, so skip rebuild for safety.
      return result;
    }
    if (!s.ok()) {
      result.status = s;
      return result;
    }
    if (table_entry_count != 0 &&
        static_cast<uint64_t>(entries_in_file) < table_entry_count) {
      return result;
    }
    result.total_sst_entries += static_cast<uint64_t>(entries_in_file);
  }

  result.post_compaction_unique_entries =
      static_cast<uint64_t>(latest_entries.size());
  for (const uint32_t hash_value : collision_hashes) {
    result.bucket_miss_inexact_keys.push_back(
        HashFilterDelta::kHashCollisionMarker |
        HashKeyAdapter::MakeFilterKey(hash_value));
  }
  if (result.post_compaction_unique_entries == 0) {
    // Empty partition is safe: publish an empty filter and clear miss bits.
    result.filter = std::make_unique<CuckooFilter>(
        ExactRouteFilterCapacityForPartition(
            mgr.CapacityForPartition(partition_id),
            input_snapshot.hash_fanout, partition_id),
        ExactRouteHashBitsForPartition(input_snapshot.hash_fanout,
                                       partition_id));
    result.rebuilt = true;
    return result;
  }
  result.filter = std::make_unique<CuckooFilter>(
      ExactRouteFilterCapacityForPartition(
          mgr.CapacityForPartition(partition_id),
          input_snapshot.hash_fanout, partition_id),
      ExactRouteHashBitsForPartition(input_snapshot.hash_fanout,
                                     partition_id));
  for (const auto& [hash_value, entry] : latest_entries) {
    const uint64_t filter_key = HashKeyAdapter::MakeFilterKey(hash_value);
    const auto add_status = result.filter->Add(filter_key, entry);
    if (add_status == cuckoofilter::NotSupported ||
        add_status == cuckoofilter::NotEnoughSpace) {
      // Retain the representable part of the rebuilt filter and carry a
      // precise fallback bit for every non-representable or rejected key.
      result.bucket_miss_inexact_keys.push_back(filter_key);
      continue;
    }
    if (add_status != cuckoofilter::Ok) {
      result.filter.reset();
      return result;
    }
  }
  if (result.filter->HasVictim()) {
    for (const auto& [hash_value, entry] : latest_entries) {
      const uint64_t filter_key = HashKeyAdapter::MakeFilterKey(hash_value);
      if (result.filter->MatchesVictim(filter_key, &entry)) {
        result.bucket_miss_inexact_keys.push_back(filter_key);
      }
    }
  }
  result.rebuilt = true;
  return result;
}

struct AuthoritativeRebuildTaskContext {
  ~AuthoritativeRebuildTaskContext() {
    if (mgr != nullptr) {
      // Release the Version/TableCache lifetime anchor before notifying the
      // manager. The manager destructor uses that notification as the point
      // at which it is safe for the owning ColumnFamilyData to destroy its
      // remaining members.
      keep_alive_token.reset();
      uint32_t completed_partition = partition_id;
      TEST_SYNC_POINT_CALLBACK(
          "HashCuckooFilterManager::SubmitAuthoritativeRebuildAsync:TaskDone",
          &completed_partition);
      mgr->FinishAuthoritativeRebuild(partition_id);
    }
  }

  const HashCuckooFilterManager* mgr = nullptr;
  std::shared_ptr<HashFilterVersionState>* current_state = nullptr;
  uint32_t partition_id = 0;
  AuthoritativeRebuildInputSnapshot input_snapshot;
  TableCache* table_cache = nullptr;
  const InternalKeyComparator* internal_comparator = nullptr;
  std::shared_ptr<const SliceTransform> prefix_extractor;
  HashFilterAuthoritativeRebuildOptions options;
  bool after_compaction = false;
  std::shared_ptr<void> keep_alive_token;
};

// Env::UnSchedule() invokes the registered callback only for work that was
// still queued. The callback must own the same cleanup path as the worker:
// deleting the context releases the Version keep-alive and clears the
// manager's in-flight marker.
void CancelAuthoritativeRebuildTask(void* arg) {
  delete static_cast<AuthoritativeRebuildTaskContext*>(arg);
}

void RecordBucketMissInexactMark(
    const std::shared_ptr<HashFilterVersionState>& state,
    const uint32_t partition_id, const uint64_t filter_key) {
  if (state == nullptr) {
    return;
  }
  state->RecordBucketMissInexact(partition_id, filter_key);
}

void RecordHashCollisionMark(
    const std::shared_ptr<HashFilterVersionState>& state,
    const uint32_t partition_id, const uint64_t filter_key) {
  if (state == nullptr) {
    return;
  }
  state->RecordHashCollision(partition_id, filter_key);
}

// HashFilterVersionState indexes overflow bits by filter_key modulo the
// configured bitset size. The Cuckoo filter retains the victim fingerprint,
// but old snapshots and cold filters do not retain the victim's original key.
// Mark every bit that can contain a key with this fingerprint. For the normal
// 4x-capacity bitset this is only a handful of bits, and it is still exact at
// the overflow-bitset level rather than poisoning the whole partition.
void RecordVictimTagBitsetMisses(
    const std::shared_ptr<HashFilterVersionState>& state,
    const uint32_t partition_id, const CuckooFilter& filter) {
  if (state == nullptr || !filter.HasVictim()) {
    return;
  }

  // Exact-route filters persist the precise overflow bitmap. The victim is
  // searchable in the filter itself, while every later rejected Add is marked
  // with its own key. Reconstructing bits from a fingerprint would be both
  // unnecessary and wrong for the tag+edge encoding.
  if (filter.UsesExactHash32RouteEncoding()) {
    return;
  }

  const size_t bitset_size = state->BucketMissBucketCount(partition_id);
  constexpr size_t kTagModulus = 1u << 16;
  size_t divisor = bitset_size;
  size_t remainder = kTagModulus;
  while (remainder != 0) {
    const size_t next = divisor % remainder;
    divisor = remainder;
    remainder = next;
  }

  const uint32_t victim_tag = filter.VictimTag();
  const auto can_have_tag = [&](const size_t bucket_index,
                                const uint32_t low_tag) {
    return bucket_index % divisor == low_tag % divisor;
  };
  for (size_t bucket_index = 0; bucket_index < bitset_size;
       ++bucket_index) {
    if (can_have_tag(bucket_index, victim_tag) ||
        (victim_tag == 1 && can_have_tag(bucket_index, 0))) {
      state->RecordBucketMissInexactBucketIndex(partition_id, bucket_index);
    }
  }
}

HashFilterLookupResult LookupExactRouteFilter(const CuckooFilter& filter,
                                              const uint64_t hash_key,
                                              KSE* kse,
                                              uint16_t* block_ordinal) {
  HashFilterEntry entry;
  const auto status = filter.FindUniqueExact(hash_key, &entry);
  if (status == cuckoofilter::NotFound) {
    return HashFilterLookupResult::kMiss;
  }
  // NotSupported means an old snapshot or a hash outside the exact encoding
  // capacity. More than one matching physical slot is also unsafe: route via
  // the ordinary path rather than selecting an arbitrary payload.
  if (status != cuckoofilter::Ok) {
    return HashFilterLookupResult::kUnavailable;
  }
  if (kse != nullptr) {
    *kse = entry.kse;
  }
  if (block_ordinal != nullptr) {
    *block_ordinal = entry.block_ordinal;
  }
  return HashFilterLookupResult::kHit;
}

void RunAuthoritativeRebuildTask(void* arg) {
  std::unique_ptr<AuthoritativeRebuildTaskContext> context(
      static_cast<AuthoritativeRebuildTaskContext*>(arg));
  if (context == nullptr || context->mgr == nullptr) {
    return;
  }
  if (context->current_state == nullptr ||
      context->internal_comparator == nullptr) {
    return;
  }
  const HashCuckooFilterManager* mgr = context->mgr;
  const uint32_t partition_id = context->partition_id;
  TEST_SYNC_POINT_CALLBACK(
      "HashCuckooFilterManager::SubmitAuthoritativeRebuildAsync:TaskStart",
      const_cast<uint32_t*>(&partition_id));

  const std::shared_ptr<HashFilterVersionState> current_snapshot =
      std::atomic_load(context->current_state);
  if (current_snapshot != nullptr) {
    HashFilterVersionState::StateLock state_lock(*current_snapshot);
    if (!ShouldTriggerAuthoritativeRebuild(*mgr, current_snapshot, partition_id,
                                           context->options,
                                           context->after_compaction)) {
      return;
    }
  }

  AuthoritativeRebuildResult rebuild_result = BuildAuthoritativeFilterFromSst(
      *mgr, context->input_snapshot, context->table_cache,
      *context->internal_comparator, context->prefix_extractor,
      partition_id);
  if (!rebuild_result.status.ok()) {
    return;
  }
  if (!rebuild_result.rebuilt) {
    return;
  }

  std::shared_ptr<HashFilterVersionState> before_cas =
      std::atomic_load(context->current_state);
  if (before_cas != nullptr) {
    HashFilterVersionState::StateLock state_lock(*before_cas);
    if (!ShouldTriggerAuthoritativeRebuild(*mgr, before_cas, partition_id,
                                           context->options,
                                           context->after_compaction)) {
      return;
    }
  }

  auto new_state = CloneVersionStateForCow(*mgr, before_cas);
  if (new_state == nullptr) {
    return;
  }
  if (rebuild_result.filter != nullptr && rebuild_result.filter->Size() > 0) {
    new_state->SetPartitionBaseFilter(
        partition_id,
        std::shared_ptr<const CuckooFilter>(rebuild_result.filter.release()));
  } else {
    new_state->SetPartitionBaseFilter(partition_id, nullptr);
  }
  new_state->ClearPartitionUnavailable(partition_id);
  new_state->ClearPartitionInexactMiss(partition_id);
  new_state->ClearBucketMissBits(partition_id);
  for (const uint64_t encoded_key : rebuild_result.bucket_miss_inexact_keys) {
    const uint64_t filter_key = HashFilterDelta::DecodeFilterKey(encoded_key);
    if (HashFilterDelta::IsHashCollisionMarker(encoded_key)) {
      RecordHashCollisionMark(new_state, partition_id, filter_key);
    } else {
      RecordBucketMissInexactMark(new_state, partition_id, filter_key);
    }
  }
  new_state->SetLastAuthoritativeRebuildGeneration(partition_id,
                                                   new_state->generation);
  std::shared_ptr<HashFilterVersionState> expected = before_cas;
  std::atomic_compare_exchange_strong(context->current_state, &expected,
                                      new_state);
}

std::shared_ptr<HashFilterVersionState> BuildVersionStateFromRouteShardsImpl(
    const HashCuckooFilterManager& mgr, const uint64_t generation,
    const VersionStorageInfo& storage_info, TableCache* table_cache,
    const InternalKeyComparator& internal_comparator,
    const std::shared_ptr<const SliceTransform>& prefix_extractor) {
  auto state = mgr.NewVersionState(generation);
  HashFilterOperationStats op_stats;
  const auto num_levels = static_cast<uint32_t>(storage_info.num_levels());

  const uint32_t bottom_level = num_levels - 1;
  for (const auto& [partition_id, files] : storage_info.FilesByPartition()) {
    if (files.empty()) {
      continue;
    }
    if (HashTreeRouting::PartitionLevel(partition_id) >= bottom_level) {
      continue;
    }

    auto filter = std::make_shared<CuckooFilter>(
        ExactRouteFilterCapacityForPartition(
            mgr.CapacityForPartition(partition_id),
            storage_info.hash_fanout(), partition_id),
        ExactRouteHashBitsForPartition(storage_info.hash_fanout(),
                                       partition_id));
    std::unordered_map<uint32_t, HashFilterEntry> latest_entries;
    std::unordered_set<uint32_t> collision_hashes;
    bool unavailable = false;
    bool missing_route_shard = false;
    bool partition_materialized = true;

    autovector<FileMetaData*, 8> fallback_ordered_files;
    const auto read_ordered_files = [&](const auto& ordered_files) {
      for (FileMetaData* file : ordered_files) {
        std::unordered_set<uint32_t> file_hashes;
        ReadOptions read_options;
        size_t entries_in_file = 0;
        uint64_t table_entry_count = 0;
        Status s = ReadHashRouteEntriesFromTableCache(
            table_cache, read_options, internal_comparator, *file, partition_id,
            [&](uint32_t hash_value, const HashFilterEntry& entry) {
              if (!file_hashes.insert(hash_value).second) {
                // Repeated versions of one user key are suppressed by the
                // table builder within an SST. A same-SST duplicate raw hash
                // is consequently a distinct-key collision.
                collision_hashes.insert(hash_value);
              }
              const auto [it, inserted] =
                  latest_entries.emplace(hash_value, entry);
              if (!inserted) {
                // Without a logical-key identity in the route shard, repeated
                // hashes across SSTs might be distinct keys. Retain the newest
                // positive route but prohibit authoritative misses.
                collision_hashes.insert(hash_value);
                it->second = entry;
              }
              ++entries_in_file;
              return Status::OK();
            },
            prefix_extractor, &table_entry_count);
        if (s.IsNotFound()) {
          // This SST has no route shard materialized (e.g. written when hash
          // filters were disabled). Keep whatever entries we have, but treat
          // misses as inexact for safety.
          missing_route_shard = true;
          continue;
        }
        if (!s.ok()) {
          unavailable = true;
          partition_materialized = false;
          break;
        }
        if (table_entry_count != 0 &&
            static_cast<uint64_t>(entries_in_file) < table_entry_count) {
          missing_route_shard = true;
        }
      }
    };
    fallback_ordered_files.reserve(files.size());
    for (FileMetaData* file : files) {
      if (file != nullptr) {
        fallback_ordered_files.push_back(file);
      }
    }
    std::reverse(fallback_ordered_files.begin(), fallback_ordered_files.end());
    read_ordered_files(fallback_ordered_files);

    if (missing_route_shard) {
      state->MarkPartitionInexactMiss(partition_id);
    }

    for (const uint32_t hash_value : collision_hashes) {
      RecordHashCollisionMark(
          state, partition_id, HashKeyAdapter::MakeFilterKey(hash_value));
    }

    for (const auto& [hash_value, entry] : latest_entries) {
      const uint64_t filter_key = HashKeyAdapter::MakeFilterKey(hash_value);
      const auto add_status = filter->Add(filter_key, entry);
      const bool overflow = add_status == cuckoofilter::NotEnoughSpace;
      op_stats.RecordFilterAddAttempt(overflow);
      if (overflow || add_status == cuckoofilter::NotSupported) {
        // This key was rejected because the victim slot was already full.
        // A non-encodable key is likewise known exactly. Both must make only
        // their overflow-bitset position non-authoritative.
        RecordBucketMissInexactMark(state, partition_id, filter_key);
      }
    }
    bool marked_victim_key = false;
    if (filter->HasVictim()) {
      for (const auto& [hash_value, entry] : latest_entries) {
        const uint64_t filter_key = HashKeyAdapter::MakeFilterKey(hash_value);
        if (filter->MatchesVictim(filter_key, &entry)) {
          RecordBucketMissInexactMark(state, partition_id, filter_key);
          marked_victim_key = true;
        }
      }
      if (!marked_victim_key) {
        RecordVictimTagBitsetMisses(state, partition_id, *filter);
      }
    }

    if (!partition_materialized) {
      state->MarkPartitionInexactMiss(partition_id);
      state->MarkPartitionUnavailable(partition_id);
    }
    if (unavailable || filter->Size() == 0) {
      continue;
    }
    state->SetPartitionBaseFilter(partition_id, std::move(filter));
    state->ClearPartitionUnavailable(partition_id);
  }

  mgr.RecordOperationStats(op_stats);
  return state;
}

}  // namespace

void HashCuckooFilterManager::PerCoreOperationStats::ApplyDelta(
    const HashFilterOperationStats& stats) {
  if (stats.filter_add_attempts != 0) {
    filter_add_attempts.fetch_add(stats.filter_add_attempts,
                                  std::memory_order_relaxed);
  }
  if (stats.filter_overflow_drops != 0) {
    filter_overflow_drops.fetch_add(stats.filter_overflow_drops,
                                    std::memory_order_relaxed);
  }
  if (stats.filter_probe_hits != 0) {
    filter_probe_hits.fetch_add(stats.filter_probe_hits,
                                std::memory_order_relaxed);
  }
  if (stats.filter_probe_misses != 0) {
    filter_probe_misses.fetch_add(stats.filter_probe_misses,
                                  std::memory_order_relaxed);
  }
  if (stats.filter_probe_overflow_misses != 0) {
    filter_probe_overflow_misses.fetch_add(
        stats.filter_probe_overflow_misses, std::memory_order_relaxed);
  }
  if (stats.filter_probe_unavailable != 0) {
    filter_probe_unavailable.fetch_add(stats.filter_probe_unavailable,
                                       std::memory_order_relaxed);
  }
  if (stats.authoritative_notfound_shortcuts != 0) {
    authoritative_notfound_shortcuts.fetch_add(
        stats.authoritative_notfound_shortcuts, std::memory_order_relaxed);
  }
  if (stats.bottom_probe_misses != 0) {
    bottom_probe_misses.fetch_add(stats.bottom_probe_misses,
                                  std::memory_order_relaxed);
  }
  if (stats.bottom_probe_version_mismatches != 0) {
    bottom_probe_version_mismatches.fetch_add(
        stats.bottom_probe_version_mismatches, std::memory_order_relaxed);
  }
  if (stats.route_fallback_metadata_unavailable != 0) {
    route_fallback_metadata_unavailable.fetch_add(
        stats.route_fallback_metadata_unavailable, std::memory_order_relaxed);
  }
  if (stats.route_fallback_block_key_mismatch != 0) {
    route_fallback_block_key_mismatch.fetch_add(
        stats.route_fallback_block_key_mismatch, std::memory_order_relaxed);
  }
}

void HashCuckooFilterManager::PerCoreOperationStats::MergeInto(
    HashFilterOperationStats* stats) const {
  if (stats == nullptr) {
    return;
  }
  stats->filter_add_attempts +=
      filter_add_attempts.load(std::memory_order_relaxed);
  stats->filter_overflow_drops +=
      filter_overflow_drops.load(std::memory_order_relaxed);
  stats->filter_probe_hits += filter_probe_hits.load(std::memory_order_relaxed);
  stats->filter_probe_misses +=
      filter_probe_misses.load(std::memory_order_relaxed);
  stats->filter_probe_overflow_misses +=
      filter_probe_overflow_misses.load(std::memory_order_relaxed);
  stats->filter_probe_unavailable +=
      filter_probe_unavailable.load(std::memory_order_relaxed);
  stats->authoritative_notfound_shortcuts +=
      authoritative_notfound_shortcuts.load(std::memory_order_relaxed);
  stats->bottom_probe_misses +=
      bottom_probe_misses.load(std::memory_order_relaxed);
  stats->bottom_probe_version_mismatches +=
      bottom_probe_version_mismatches.load(std::memory_order_relaxed);
  stats->route_fallback_metadata_unavailable +=
      route_fallback_metadata_unavailable.load(std::memory_order_relaxed);
  stats->route_fallback_block_key_mismatch +=
      route_fallback_block_key_mismatch.load(std::memory_order_relaxed);
}

HashCuckooFilterManager::HashCuckooFilterManager(
    const uint32_t single_level_capacity)
    : HashCuckooFilterManager(std::vector<uint32_t>{single_level_capacity},
                              HashFilterManagerRuntimeOptions()) {}

HashCuckooFilterManager::HashCuckooFilterManager(
    std::vector<uint32_t> capacity_by_level)
    : HashCuckooFilterManager(std::move(capacity_by_level),
                              HashFilterManagerRuntimeOptions()) {}

HashCuckooFilterManager::HashCuckooFilterManager(
    std::vector<uint32_t> capacity_by_level,
    const HashFilterManagerRuntimeOptions& runtime_options)
    : capacity_by_level_(std::move(capacity_by_level)),
      runtime_options_(runtime_options) {
  assert(!capacity_by_level_.empty());
  if (!runtime_options_.bucket_miss_bitset_capacity_by_level.empty()) {
    assert(runtime_options_.bucket_miss_bitset_capacity_by_level.size() ==
           capacity_by_level_.size());
  }
}

uint32_t HashCuckooFilterManager::CapacityForPartition(
    const uint32_t partition_id) const {
  const size_t level = HashTreeRouting::PartitionLevel(partition_id);
  assert(level < capacity_by_level_.size());
  return capacity_by_level_[level];
}

HashCuckooFilterManager::~HashCuckooFilterManager() {
  // Authoritative rebuild tasks retain raw pointers into the owning column
  // family (TableCache, comparator, and Version state). The manager is a CF
  // member, so its destruction is the last point at which those tasks can be
  // synchronized before the CF-owned objects are released.
  if (runtime_options_.env != nullptr) {
    // Queued tasks use the manager as their tag. Remove them before waiting;
    // Env invokes CancelAuthoritativeRebuildTask for each removed context.
    runtime_options_.env->UnSchedule(this, Env::Priority::LOW);
  }
  std::unique_lock<std::mutex> lock(authoritative_rebuild_mutex_);
  authoritative_rebuild_cv_.wait(
      lock, [this] { return authoritative_rebuild_inflight_.empty(); });
}

void HashCuckooFilterManager::RecordOperationStats(
    const HashFilterOperationStats& stats) const {
  per_core_stats_.Access()->ApplyDelta(stats);
}

bool HashCuckooFilterManager::IsOperationStatsEnabled() const {
  return true;
}

std::shared_ptr<HashFilterVersionState>
HashCuckooFilterManager::NewVersionState(const uint64_t generation) const {
  const auto bitset_capacities = ResolveBucketMissBitsetCapacities(
      capacity_by_level_,
      runtime_options_.bucket_miss_bitset_capacity_by_level);
  return std::make_shared<HashFilterVersionState>(
      generation, bitset_capacities);
}

std::shared_ptr<HashFilterVersionState>
HashCuckooFilterManager::BuildVersionStateFromRouteShards(
    const uint64_t generation, const VersionStorageInfo& storage_info,
    TableCache* table_cache, const InternalKeyComparator& internal_comparator,
    const std::shared_ptr<const SliceTransform>& prefix_extractor) const {
  if (table_cache == nullptr ||
      !HashTreeRouting::IsValidFanout(storage_info.hash_fanout()) ||
      storage_info.num_levels() <= 1) {
    return MakeUnavailableFallbackState(*this, generation, storage_info);
  }

  return BuildVersionStateFromRouteShardsImpl(
      *this, generation, storage_info, table_cache, internal_comparator,
      prefix_extractor);
}

std::shared_ptr<HashFilterVersionState> HashCuckooFilterManager::ApplyDelta(
    const std::shared_ptr<HashFilterVersionState>& base_state,
    const HashFilterDelta& delta, const uint64_t generation,
    const VersionStorageInfo* storage_info,
    uint32_t hash_fanout) const {
  if (storage_info != nullptr &&
      HashTreeRouting::IsValidFanout(storage_info->hash_fanout())) {
    hash_fanout = storage_info->hash_fanout();
  }
  auto new_state = NewVersionState(generation);
  HashFilterOperationStats op_stats;
  if (base_state) {
    HashFilterVersionState::StateLock base_lock(*base_state);
    new_state->partitions = base_state->partitions;
    new_state->CopyPartitionMissStateFrom(*base_state);
    new_state->CopyBucketMissBitsFrom(*base_state);
  }

  for (const uint32_t partition_id : delta.inexact_miss_partitions()) {
    new_state->MarkPartitionInexactMiss(partition_id);
  }

  if (delta.empty()) {
    RecordOperationStats(op_stats);
    return new_state;
  }

  for (const auto& [partition_id, partition_delta] : delta.partitions()) {
    for (const uint64_t encoded_key : partition_delta.bucket_miss_inexact_keys) {
      const uint64_t filter_key = HashFilterDelta::DecodeFilterKey(encoded_key);
      if (HashFilterDelta::IsHashCollisionMarker(encoded_key)) {
        RecordHashCollisionMark(new_state, partition_id, filter_key);
      } else {
        RecordBucketMissInexactMark(new_state, partition_id, filter_key);
      }
    }
    if (partition_delta.upserts.empty() && partition_delta.deletes.empty()) {
      continue;
    }

    auto base_filter = new_state->FindPartitionBaseFilter(partition_id);

    const bool has_base_filter = base_filter != nullptr &&
                                 base_filter->Size() > 0;
    std::unordered_set<uint64_t> replacement_hashes;
    if (!partition_delta.deletes.empty() &&
        !partition_delta.upserts.empty()) {
      replacement_hashes.reserve(partition_delta.upserts.size());
      for (const auto& upsert_op : partition_delta.upserts) {
        replacement_hashes.insert(upsert_op.hash_key);
      }
    }
    const auto mark_deleted_route_inexact = [&](const uint64_t hash_key) {
      if (replacement_hashes.find(hash_key) == replacement_hashes.end()) {
        RecordHashCollisionMark(new_state, partition_id, hash_key);
      }
    };
    if (partition_delta.upserts.empty() &&
        (!has_base_filter || partition_delta.deletes.empty())) {
      if (!has_base_filter) {
        for (const auto& delete_op : partition_delta.deletes) {
          mark_deleted_route_inexact(delete_op.hash_key);
        }
      }
      continue;
    }

    std::unique_ptr<CuckooFilter> next_filter;
    if (has_base_filter) {
      next_filter = base_filter->Clone();
    } else {
      const uint8_t route_hash_bits =
          ExactRouteHashBitsForPartition(hash_fanout, partition_id);
      next_filter = std::make_unique<CuckooFilter>(
          ExactRouteFilterCapacityForPartition(
              CapacityForPartition(partition_id), hash_fanout, partition_id),
          route_hash_bits);
    }
    const auto find_unique_slot = [&](const uint64_t hash_key,
                                      CuckooFilter::SlotMatch* match) {
      return next_filter->FindUniqueExactSlot(hash_key, match);
    };
    const auto record_lookup_uncertainty = [&](const uint64_t hash_key) {
      // Exact-route filters return NotSupported for raw hashes that cannot be
      // represented by their current capacity. That is an overflow miss, not
      // proof of a distinct-key collision. Only an otherwise encodable key
      // with an ambiguous/invalid slot should poison the collision namespace.
      if (next_filter->CanEncodeExactHash32RouteItem(hash_key)) {
        RecordHashCollisionMark(new_state, partition_id, hash_key);
      } else {
        RecordBucketMissInexactMark(new_state, partition_id, hash_key);
      }
    };

    for (const auto& delete_op : partition_delta.deletes) {
      CuckooFilter::SlotMatch current_slot;
      const auto lookup_status =
          find_unique_slot(delete_op.hash_key, &current_slot);
      if (lookup_status != cuckoofilter::Ok) {
        if (lookup_status == cuckoofilter::NotFound) {
          mark_deleted_route_inexact(delete_op.hash_key);
        } else {
          // An ambiguous or non-representable slot cannot be safely removed.
          record_lookup_uncertainty(delete_op.hash_key);
        }
        continue;
      }
      const HashFilterEntry& current_entry = current_slot.data;
      if (delete_op.require_existing_entry &&
          (current_entry.kse != delete_op.expected_entry.kse ||
           (delete_op.expected_entry.HasValidBlockOrdinal() &&
            current_entry.block_ordinal !=
                delete_op.expected_entry.block_ordinal))) {
        // A newer route entry has superseded the entry targeted by this stale
        // compaction delete. Keep the newer source entry intact.
        continue;
      }
      if (next_filter->DeleteAt(current_slot) != cuckoofilter::Ok) {
        RecordHashCollisionMark(new_state, partition_id, delete_op.hash_key);
      } else if (!delete_op.no_older_same_hash_route) {
        // Removing the newest route can expose an older SST entry with the
        // same 32-bit hash. The route payload has no logical-key identity with
        // which to prove that entry is another version of the same key, so the
        // hash must remain on ordinary fallback until a rebuild proves that
        // only one route remains. A same-delta replacement keeps a positive
        // route and will be guarded when that replacement is later removed.
        mark_deleted_route_inexact(delete_op.hash_key);
      }
    }

    for (const auto& upsert_op : partition_delta.upserts) {
      bool insert_attempted = false;
      const auto upsert_status = next_filter->UpsertUniqueExact(
          upsert_op.hash_key, upsert_op.entry, &insert_attempted);
      if (insert_attempted) {
        op_stats.RecordFilterAddAttempt(
            upsert_status == cuckoofilter::NotEnoughSpace);
      }
      if (upsert_status == cuckoofilter::Ok) {
        continue;
      }
      if (upsert_status == cuckoofilter::NotSupported) {
        // This raw hash is not representable by this capacity, belongs to a
        // legacy snapshot, or has an unexpected duplicate. Lookup will take
        // the safe ordinary path, so do not mutate any approximate slot.
        record_lookup_uncertainty(upsert_op.hash_key);
        continue;
      }
      if (upsert_status == cuckoofilter::NotEnoughSpace) {
        // The Add call rejected this exact key after the victim was occupied.
        RecordBucketMissInexactMark(new_state, partition_id,
                                    upsert_op.hash_key);
      }
    }

    if (next_filter->HasVictim()) {
      bool marked_victim_key = false;
      for (const auto& upsert_op : partition_delta.upserts) {
        if (next_filter->MatchesVictim(upsert_op.hash_key,
                                       &upsert_op.entry)) {
          RecordBucketMissInexactMark(new_state, partition_id,
                                      upsert_op.hash_key);
          marked_victim_key = true;
        }
      }
      if (!marked_victim_key) {
        RecordVictimTagBitsetMisses(new_state, partition_id, *next_filter);
      }
    }

    if (next_filter->Size() == 0) {
      new_state->SetPartitionBaseFilter(partition_id, nullptr);
      new_state->ClearPartitionUnavailable(partition_id);
      continue;
    }

    new_state->SetPartitionBaseFilter(
        partition_id,
        std::shared_ptr<const CuckooFilter>(next_filter.release()));
    new_state->ClearPartitionUnavailable(partition_id);
  }

  RecordOperationStats(op_stats);
  return new_state;
}

HashFilterLookupResult HashCuckooFilterManager::LookupInFilter(
    const std::shared_ptr<HashFilterVersionState>& state,
    const uint32_t partition_id, const uint64_t hash_key, KSE* kse,
    uint16_t* block_ordinal) const {
  if (block_ordinal != nullptr) {
    *block_ordinal = kHashInvalidBlockOrdinal;
  }
  if (!state) {
    return HashFilterLookupResult::kUnavailable;
  }

  const auto view = state->GetImmutableLookupView(partition_id, hash_key);
  if (view.hash_collision || view.unavailable) {
    return HashFilterLookupResult::kUnavailable;
  }
  if (view.base_filter == nullptr) {
    return HashFilterLookupResult::kMiss;
  }
  return LookupExactRouteFilter(*view.base_filter, hash_key, kse,
                                block_ordinal);
}

HashFilterLookupResult HashCuckooFilterManager::LookupInFilter(
    const HashFilterVersionState::ImmutablePartitionLookupView& view,
    const uint64_t hash_key, KSE* kse, uint16_t* block_ordinal) const {
  if (block_ordinal != nullptr) {
    *block_ordinal = kHashInvalidBlockOrdinal;
  }
  if (view.unavailable || view.HasHashCollision(hash_key)) {
    return HashFilterLookupResult::kUnavailable;
  }
  if (view.base_filter == nullptr) {
    return HashFilterLookupResult::kMiss;
  }
  return LookupExactRouteFilter(*view.base_filter, hash_key, kse,
                                block_ordinal);
}

bool HashCuckooFilterManager::TryBeginAuthoritativeRebuild(
    const uint32_t partition_id) const {
  std::lock_guard<std::mutex> lock(authoritative_rebuild_mutex_);
  return authoritative_rebuild_inflight_.insert(partition_id).second;
}

void HashCuckooFilterManager::FinishAuthoritativeRebuild(
    const uint32_t partition_id) const {
  {
    std::lock_guard<std::mutex> lock(authoritative_rebuild_mutex_);
    authoritative_rebuild_inflight_.erase(partition_id);
  }
  authoritative_rebuild_cv_.notify_all();
}

Status HashCuckooFilterManager::SubmitAuthoritativeRebuildAsync(
    std::shared_ptr<HashFilterVersionState>* current_state,
    const uint32_t partition_id, const VersionStorageInfo& storage_info,
    TableCache* table_cache,
    const InternalKeyComparator& internal_comparator,
    const std::shared_ptr<const SliceTransform>& prefix_extractor,
    const HashFilterAuthoritativeRebuildOptions& options,
    const bool after_compaction, bool* submitted,
    std::shared_ptr<void> keep_alive_token) const {
  if (submitted != nullptr) {
    *submitted = false;
  }
  if (current_state == nullptr) {
    return Status::InvalidArgument("current_state is null");
  }
  if (runtime_options_.env == nullptr) {
    return Status::NotSupported("runtime env is null");
  }
  if (!after_compaction) {
    return Status::OK();
  }
  const uint32_t bottom_level =
      static_cast<uint32_t>(storage_info.num_levels() - 1);
  if (HashTreeRouting::PartitionLevel(partition_id) >= bottom_level) {
    return Status::InvalidArgument(
        "authoritative rebuild partition is at or below bottom level");
  }

  const std::shared_ptr<HashFilterVersionState> current_snapshot =
      std::atomic_load(current_state);
  if (!ShouldTriggerAuthoritativeRebuild(*this, current_snapshot, partition_id,
                                         options, after_compaction)) {
    return Status::OK();
  }

  if (!TryBeginAuthoritativeRebuild(partition_id)) {
    return Status::TryAgain("authoritative rebuild already in progress");
  }

  auto* context = new AuthoritativeRebuildTaskContext();
  context->mgr = this;
  context->current_state = current_state;
  context->partition_id = partition_id;
  context->input_snapshot.num_levels = storage_info.num_levels();
  context->input_snapshot.hash_fanout = storage_info.hash_fanout();
  const auto& files_by_partition = storage_info.FilesByPartition();
  const auto files_it = files_by_partition.find(partition_id);
  if (files_it != files_by_partition.end()) {
    context->input_snapshot.partition_files.reserve(files_it->second.size());
    for (const auto* file : files_it->second) {
      if (file != nullptr) {
        FileMetaData copied = *file;
        copied.fd.table_reader = nullptr;
        copied.table_reader_handle = nullptr;
        context->input_snapshot.partition_files.push_back(std::move(copied));
      }
    }
  }
  context->table_cache = table_cache;
  context->internal_comparator = &internal_comparator;
  context->prefix_extractor = prefix_extractor;
  context->options = options;
  context->after_compaction = after_compaction;
  context->keep_alive_token = std::move(keep_alive_token);
  // Ensure the LOW-priority thread pool has at least one worker so the
  // scheduled rebuild task can make progress in unit-test-only setups.
  runtime_options_.env->IncBackgroundThreadsIfNeeded(
      1, Env::Priority::LOW);
  runtime_options_.env->Schedule(
      &RunAuthoritativeRebuildTask, context, Env::Priority::LOW,
      const_cast<HashCuckooFilterManager*>(this) /* tag */,
      &CancelAuthoritativeRebuildTask);
  if (submitted != nullptr) {
    *submitted = true;
  }
  return Status::OK();
}

bool HashCuckooFilterManager::IsPartitionMissAuthoritative(
    const std::shared_ptr<HashFilterVersionState>& state,
    const uint32_t partition_id) {
  return state != nullptr && state->IsPartitionMissAuthoritative(partition_id);
}

HashFilterMemoryStats HashCuckooFilterManager::GetVersionStateMemoryStats(
    const std::shared_ptr<HashFilterVersionState>& state) {
  HashFilterMemoryStats stats;
  if (!state) {
    return stats;
  }
  HashFilterVersionState::StateLock state_lock(*state);

  std::unordered_set<const CuckooFilter*> seen_filters;

  for (const auto& [_, filter] : state->partitions) {
    if (filter != nullptr && seen_filters.insert(filter.get()).second) {
      AccumulateFilterStats(filter.get(), &stats.filter_partitions,
                            &stats.filter_entries, &stats.filter_bytes);
    }
  }

  stats.filter_bytes += state->BucketMissCacheBytes();

  return stats;
}

HashFilterOperationStats HashCuckooFilterManager::GetOperationStats() const {
  HashFilterOperationStats stats;
  for (size_t core_idx = 0; core_idx < per_core_stats_.Size(); ++core_idx) {
    per_core_stats_.AccessAtCore(core_idx)->MergeInto(&stats);
  }
  stats.filter_probe_queries =
      stats.filter_probe_hits + stats.filter_probe_misses +
      stats.filter_probe_overflow_misses + stats.filter_probe_unavailable;
  return stats;
}

}  // namespace ROCKSDB_NAMESPACE

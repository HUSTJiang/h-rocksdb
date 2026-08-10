#include "util/hash_cuckoo_filter_manager.h"

#include <algorithm>
#include <array>
#include <cctype>
#include <cstdint>
#include <cstring>
#include <limits>
#include <mutex>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <utility>

#include "db/table_cache.h"
#include "db/version_set.h"
#include "table/block_based/block_based_table_reader.h"
#include "util/autovector.h"
#include "util/cast_util.h"
#include "util/coding.h"
#include "util/hash.h"
#include "util/hash_key_adapter.h"
#include "util/hash_filter_mmap_store.h"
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

struct PartitionSnapshotRecord {
  uint32_t partition_id = 0;
  bool unavailable = false;
  bool bucket_miss_bits = false;
  std::string snapshot;
};

uint64_t Hash64(const Slice& data) {
  const uint32_t low = Hash(data.data(), data.size(), 0x9e3779b9U);
  const uint32_t high = Hash(data.data(), data.size(), 0x85ebca6bU);
  return (static_cast<uint64_t>(high) << 32) | low;
}

size_t ResolveBucketMissBitsetCapacity(const uint32_t filter_capacity,
                                       const uint32_t configured_capacity) {
  if (configured_capacity != 0) {
    return static_cast<size_t>(configured_capacity);
  }
  return std::max<size_t>(1, static_cast<size_t>(filter_capacity) * 4);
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

size_t ExactRouteFilterCapacityForPartition(const uint32_t default_capacity,
                                            const uint32_t fanout,
                                            const uint32_t partition_id) {
  if (!HashTreeRouting::IsValidFanout(fanout)) {
    return default_capacity;
  }

  // Keep explicitly small filters bounded: callers use them to trade filter
  // residency for overflow fallback. The default 100,000-entry route filter
  // is the compatibility case that needs the exact-domain floor below.
  constexpr uint32_t kDefaultRouteFilterCapacity = 100000;
  if (default_capacity < kDefaultRouteFilterCapacity) {
    return default_capacity;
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
    return default_capacity;
  }
  const uint8_t capacity_bits =
      static_cast<uint8_t>(hash_bits - kTagBits + kSlotsPerBucketBits);
  const size_t minimum_capacity = size_t{1} << capacity_bits;
  return std::max(static_cast<size_t>(default_capacity), minimum_capacity);
}

uint64_t CurrentMicros(const HashCuckooFilterManager& mgr) {
  if (mgr.runtime_options().env != nullptr) {
    return mgr.runtime_options().env->NowMicros();
  }
  return Env::Default()->NowMicros();
}

uint64_t ComputePartitionBytes(const std::vector<FileMetaData*>& files) {
  uint64_t total_bytes = 0;
  for (const FileMetaData* file : files) {
    if (file == nullptr) {
      continue;
    }
    total_bytes += file->fd.GetFileSize();
  }
  return total_bytes;
}

void UpdatePartitionBenefitProfile(HashFilterVersionState* state,
                                   const uint32_t partition_id,
                                   const uint32_t sst_count,
                                   const uint64_t sst_bytes) {
  if (state == nullptr) {
    return;
  }
  state->UpdatePartitionRuntimeState(partition_id, [&](auto& runtime_state) {
    runtime_state.SetBenefitProfile(sst_count, sst_bytes);
  });
  state->SyncPartitionResidencyProfile(partition_id);
}

std::string EncodeStorageFingerprint(const VersionStorageInfo& storage_info) {
  std::string fingerprint;
  fingerprint.reserve(storage_info.FilesByPartition().size() * 64 + 32);

  PutFixed32(&fingerprint, storage_info.hash_fanout());
  PutFixed32(&fingerprint, static_cast<uint32_t>(storage_info.num_levels()));

  std::vector<std::pair<uint32_t, std::vector<FileMetaData*>>> partitions;
  partitions.reserve(storage_info.FilesByPartition().size());
  for (const auto& [partition_id, files] : storage_info.FilesByPartition()) {
    partitions.emplace_back(partition_id, files);
  }
  std::sort(partitions.begin(), partitions.end(),
            [](const auto& left, const auto& right) {
              return left.first < right.first;
            });

  for (const auto& [partition_id, files] : partitions) {
    PutFixed32(&fingerprint, partition_id);
    PutFixed32(&fingerprint, static_cast<uint32_t>(files.size()));

    std::vector<FileMetaData*> ordered_files = files;
    std::sort(ordered_files.begin(), ordered_files.end(),
              [](const FileMetaData* left, const FileMetaData* right) {
                if (left == nullptr || right == nullptr) {
                  return left == nullptr && right != nullptr;
                }
                if (left->fd.GetNumber() != right->fd.GetNumber()) {
                  return left->fd.GetNumber() < right->fd.GetNumber();
                }
                if (left->fd.GetPathId() != right->fd.GetPathId()) {
                  return left->fd.GetPathId() < right->fd.GetPathId();
                }
                if (left->fd.GetFileSize() != right->fd.GetFileSize()) {
                  return left->fd.GetFileSize() < right->fd.GetFileSize();
                }
                if (left->logical_level != right->logical_level) {
                  return left->logical_level < right->logical_level;
                }
                return left < right;
              });

    for (const auto* file : ordered_files) {
      if (file == nullptr) {
        // Keep malformed metadata fingerprints deterministic. The normal
        // version-build path rejects null FileMetaData, but generation keys
        // are also computed while handling recovery/error paths.
        PutFixed32(&fingerprint, 0);
        continue;
      }
      PutFixed64(&fingerprint, file->fd.GetNumber());
      PutFixed32(&fingerprint, file->fd.GetPathId());
      PutFixed64(&fingerprint, file->fd.GetFileSize());
      PutFixed64(&fingerprint, file->fd.smallest_seqno);
      PutFixed64(&fingerprint, file->fd.largest_seqno);
      PutFixed32(&fingerprint, file->logical_level);
    }
  }

  return fingerprint;
}

Status PublishStateSnapshots(
    const HashFilterVersionState& state, const uint64_t generation,
    HashFilterMmapStore* store) {
  if (store == nullptr) {
    return Status::InvalidArgument("store is null");
  }

  std::vector<PartitionSnapshotRecord> records;
  records.reserve(state.partitions.size() + state.unavailable_partitions.size() +
                  state.BucketMissPartitionIds().size());

  for (const auto& [partition_id, filter] : state.partitions) {
    if (filter == nullptr) {
      continue;
    }

    PartitionSnapshotRecord record;
    record.partition_id = partition_id;
    record.unavailable = false;
    Status s = filter->SerializeSnapshot(&record.snapshot);
    if (!s.ok()) {
      return s;
    }
    records.push_back(std::move(record));
  }

  for (const auto partition_id : state.unavailable_partitions) {
    if (state.partitions.find(partition_id) != state.partitions.end()) {
      continue;
    }
    PartitionSnapshotRecord record;
    record.partition_id = partition_id;
    record.unavailable = true;
    records.push_back(std::move(record));
  }

  for (const uint32_t partition_id : state.BucketMissPartitionIds()) {
    PartitionSnapshotRecord bucket_miss_record;
    bucket_miss_record.partition_id = partition_id;
    bucket_miss_record.bucket_miss_bits = true;
    bucket_miss_record.snapshot = state.SerializeBucketMissBits(partition_id);
    records.push_back(std::move(bucket_miss_record));
  }

  std::stable_sort(records.begin(), records.end(),
                   [](const PartitionSnapshotRecord& left,
                      const PartitionSnapshotRecord& right) {
                     return left.partition_id < right.partition_id;
                   });

  std::vector<HashFilterPartitionSnapshot> partition_snapshots;
  partition_snapshots.reserve(records.size());
  for (const auto& record : records) {
    partition_snapshots.push_back(HashFilterPartitionSnapshot{
      record.partition_id, record.unavailable, Slice(record.snapshot),
      record.bucket_miss_bits});
  }

  return store->PublishPartitionSnapshots(generation, partition_snapshots);
}

std::shared_ptr<HashFilterVersionState> MakeUnavailableFallbackState(
    const HashCuckooFilterManager& mgr, const uint64_t generation,
    const VersionStorageInfo& storage_info) {
  const uint64_t generation_key =
      HashCuckooFilterManager::ComputeGenerationKeyFromStorageInfo(storage_info);
  auto fallback_state = mgr.NewVersionState(generation, generation_key);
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
    fallback_state->UpdatePartitionRuntimeState(
        partition_id, [](auto& runtime_state) {
          runtime_state.base_loaded = false;
          runtime_state.residency_state =
              HashFilterPartitionResidencyState::kUnavailable;
        });
  }
  return fallback_state;
}

void ApplyResidentBudgetUnified(const HashCuckooFilterManager& mgr,
                                const std::shared_ptr<HashFilterVersionState>& state,
                                const uint64_t reserve_bytes,
                                const uint32_t excluded_partition_id) {
  if (state == nullptr) {
    return;
  }

  const auto& runtime_options = mgr.runtime_options();
  if (runtime_options.env == nullptr ||
      runtime_options.generation_store_dir.empty() ||
      runtime_options.max_resident_filter_bytes == 0) {
    return;
  }

  const uint64_t trigger_budget_bytes =
      runtime_options.max_resident_filter_bytes > reserve_bytes
          ? runtime_options.max_resident_filter_bytes - reserve_bytes
          : 0;
  const HashFilterMemoryStats memory_stats =
      HashCuckooFilterManager::GetVersionStateMemoryStats(state);
  if (memory_stats.filter_bytes <= trigger_budget_bytes) {
    return;
  }

  const uint64_t now_micros = CurrentMicros(mgr);

  HashFilterResidencyManagerOptions residency_options;
  residency_options.max_resident_bytes =
      runtime_options.max_resident_filter_bytes;
  residency_options.min_residency_time_micros =
      runtime_options.min_residency_time_micros;

  HashFilterResidencyManager residency_manager(residency_options);
  HashFilterResidencyManager::PartitionStateMap partition_states;
  partition_states.reserve(state->partitions.size());
  for (const auto& [resident_partition_id, resident_filter] : state->partitions) {
    if (resident_partition_id == excluded_partition_id) {
      continue;
    }
    if (resident_filter == nullptr) {
      continue;
    }
    partition_states.emplace(resident_partition_id,
                             state->GetPartitionState(resident_partition_id));
  }

  const uint64_t bucket_miss_bytes = state->BucketMissCacheBytes();
  const uint64_t target_budget_bytes =
      runtime_options.max_resident_filter_bytes > bucket_miss_bytes
          ? runtime_options.max_resident_filter_bytes - bucket_miss_bytes
          : 0;
  residency_manager.EvictToBudgetBytes(&partition_states, now_micros,
                                       target_budget_bytes);
  for (const auto& [resident_partition_id, resident_state] : partition_states) {
    (void)resident_partition_id;
    state->ApplyPartitionState(resident_state);
  }
}

std::shared_ptr<HashFilterVersionState> CloneVersionStateForCow(
    const HashCuckooFilterManager& mgr,
    const std::shared_ptr<HashFilterVersionState>& base_state) {
  if (base_state == nullptr) {
    return nullptr;
  }
  auto cloned =
      mgr.NewVersionState(base_state->generation, base_state->generation_store_key);
  HashFilterVersionState::StateLock base_lock(*base_state);
  cloned->partitions = base_state->partitions;
  cloned->partition_runtime_states = base_state->partition_runtime_states;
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
  const size_t bucket_count = state->BucketMissBucketCount();
  if (bucket_count == 0) {
    return false;
  }
  const uint32_t polluted_buckets = state->BucketMissSetCount(partition_id);
  if (!IsOverflowBitsetPastRebuildThreshold(polluted_buckets, bucket_count)) {
    return false;
  }
  const auto runtime_state = state->FindPartitionRuntimeState(partition_id);
  if (runtime_state.has_value() &&
      runtime_state->last_authoritative_rebuild_generation != 0 &&
      options.min_generation_gap > 0 &&
      state->generation <=
          runtime_state->last_authoritative_rebuild_generation +
              options.min_generation_gap - 1) {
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
            // Across SSTs, repeated hashes are normally successive versions
            // of the same logical key. The reverse traversal makes the later
            // assignment the newest route entry.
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
        ExactRouteFilterCapacityForPartition(mgr.default_capacity(),
                                             input_snapshot.hash_fanout,
                                             partition_id),
        ExactRouteHashBitsForPartition(input_snapshot.hash_fanout,
                                       partition_id));
    result.rebuilt = true;
    return result;
  }
  constexpr double kSafetyLoadFactor = 0.88;
  const uint64_t safe_entries_limit = static_cast<uint64_t>(
      static_cast<double>(mgr.default_capacity()) * kSafetyLoadFactor);
  if (result.post_compaction_unique_entries > safe_entries_limit) {
    return result;
  }
  result.filter = std::make_unique<CuckooFilter>(
      ExactRouteFilterCapacityForPartition(mgr.default_capacity(),
                                           input_snapshot.hash_fanout,
                                           partition_id),
      ExactRouteHashBitsForPartition(input_snapshot.hash_fanout,
                                     partition_id));
  for (const auto& [hash_value, entry] : latest_entries) {
    const uint64_t filter_key = HashKeyAdapter::MakeFilterKey(hash_value);
    const auto add_status = result.filter->Add(filter_key, entry);
    if (add_status == cuckoofilter::NotSupported) {
      // This capacity cannot encode this raw hash exactly. Retain the rest of
      // the rebuilt filter and carry the precise fallback bit for this key.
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
  uint64_t expected_generation_key = 0;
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

  const size_t bitset_size = state->BucketMissBucketCount();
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
  std::array<CuckooFilter::SlotMatch, CuckooFilter::kMaxSlotMatches> matches;
  size_t match_count = 0;
  const auto status =
      filter.FindAll(hash_key, matches.data(), matches.size(), &match_count);
  if (status == cuckoofilter::NotFound) {
    return HashFilterLookupResult::kMiss;
  }
  // NotSupported means an old snapshot or a hash outside the exact encoding
  // capacity. More than one matching physical slot is also unsafe: route via
  // the ordinary path rather than selecting an arbitrary payload.
  if (status != cuckoofilter::Ok || match_count != 1) {
    return HashFilterLookupResult::kUnavailable;
  }
  if (kse != nullptr) {
    *kse = matches[0].data.kse;
  }
  if (block_ordinal != nullptr) {
    *block_ordinal = matches[0].data.block_ordinal;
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
    if (context->expected_generation_key != 0 &&
        current_snapshot->generation_store_key != 0 &&
        current_snapshot->generation_store_key !=
            context->expected_generation_key) {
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
    if (context->expected_generation_key != 0 &&
        before_cas->generation_store_key != 0 &&
        before_cas->generation_store_key != context->expected_generation_key) {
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
  const auto rebuilt_base_filter =
      new_state->FindPartitionBaseFilter(partition_id);
  new_state->UpdatePartitionRuntimeState(
      partition_id, [&](auto& runtime_state) {
        runtime_state.base_loaded = rebuilt_base_filter != nullptr;
        runtime_state.residency_state =
            HashFilterPartitionResidencyState::kHot;
        runtime_state.last_authoritative_rebuild_generation =
            new_state->generation;
      });
  const uint64_t now_micros = CurrentMicros(*mgr);
  new_state->UpdatePartitionRuntimeState(
      partition_id, [&](auto& runtime_state) {
        runtime_state.SetLastAccessMicros(now_micros);
        runtime_state.SetLastPromoteMicros(now_micros);
      });
  UpdatePartitionBenefitProfile(new_state.get(), partition_id,
                                rebuild_result.sst_count,
                                rebuild_result.sst_bytes);
  new_state->SyncPartitionResidencyProfile(partition_id);
  ApplyResidentBudgetUnified(*mgr, new_state,
                             /*reserve_bytes=*/0,
                             /*excluded_partition_id=*/partition_id);
  if (context->expected_generation_key != 0) {
    const Status publish_status =
        mgr->PublishVersionState(*new_state, context->expected_generation_key);
    if (!publish_status.ok()) {
      return;
    }
  }
  std::shared_ptr<HashFilterVersionState> expected = before_cas;
  std::atomic_compare_exchange_strong(context->current_state, &expected,
                                      new_state);
}

void RefreshPartitionBenefitScoresFromStorageInfo(
    HashFilterVersionState* state, const VersionStorageInfo& storage_info) {
  if (state == nullptr) {
    return;
  }

  const uint32_t bottom_level =
      static_cast<uint32_t>(std::max(0, storage_info.num_levels() - 1));
  for (const auto& [partition_id, files] : storage_info.FilesByPartition()) {
    if (files.empty()) {
      continue;
    }
    if (HashTreeRouting::PartitionLevel(partition_id) >= bottom_level) {
      continue;
    }

    const auto base_filter = state->FindPartitionBaseFilter(partition_id);
    const auto runtime_state = state->FindPartitionRuntimeState(partition_id);
    if (base_filter == nullptr && !runtime_state.has_value()) {
      continue;
    }

    UpdatePartitionBenefitProfile(state, partition_id,
                                  static_cast<uint32_t>(files.size()),
                                  ComputePartitionBytes(files));
  }
}

std::shared_ptr<HashFilterVersionState> BuildVersionStateFromRouteShardsImpl(
    const HashCuckooFilterManager& mgr, const uint64_t generation,
    const VersionStorageInfo& storage_info, TableCache* table_cache,
    const InternalKeyComparator& internal_comparator,
    const std::shared_ptr<const SliceTransform>& prefix_extractor) {
  const uint64_t generation_key =
      HashCuckooFilterManager::ComputeGenerationKeyFromStorageInfo(storage_info);
  auto state = mgr.NewVersionState(generation, generation_key);
  HashFilterOperationStats op_stats;
  const auto num_levels = static_cast<uint32_t>(storage_info.num_levels());
  const uint64_t now_micros = CurrentMicros(mgr);

  const uint32_t bottom_level = num_levels - 1;
  for (const auto& [partition_id, files] : storage_info.FilesByPartition()) {
    if (files.empty()) {
      continue;
    }
    if (HashTreeRouting::PartitionLevel(partition_id) >= bottom_level) {
      continue;
    }

    auto filter = std::make_shared<CuckooFilter>(
        ExactRouteFilterCapacityForPartition(mgr.default_capacity(),
                                             storage_info.hash_fanout(),
                                             partition_id),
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
                // Across SSTs, repeated hashes are normally successive
                // versions of the same logical key. Files are visited
                // oldest-to-newest, so retain the newest route entry.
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
    state->UpdatePartitionRuntimeState(partition_id, [](auto& runtime_state) {
      runtime_state.base_loaded = true;
      runtime_state.residency_state = HashFilterPartitionResidencyState::kHot;
    });
    UpdatePartitionBenefitProfile(state.get(), partition_id,
                                  static_cast<uint32_t>(files.size()),
                                  ComputePartitionBytes(files));
    state->UpdatePartitionRuntimeState(
        partition_id, [&](auto& runtime_state) {
          runtime_state.SetLastAccessMicros(now_micros);
          runtime_state.SetLastPromoteMicros(now_micros);
        });
  }

  const auto& runtime_options = mgr.runtime_options();
  if (runtime_options.env != nullptr &&
      !runtime_options.generation_store_dir.empty()) {
    const Status publish_status = mgr.PublishVersionState(*state, generation_key);
    if (publish_status.ok()) {
      ApplyResidentBudgetUnified(
          mgr, state,
          /*reserve_bytes=*/0,
          /*excluded_partition_id=*/std::numeric_limits<uint32_t>::max());
    }
  }

  mgr.RecordOperationStats(op_stats);
  return state;
}

}  // namespace

void HashCuckooFilterManager::PerCoreOperationStats::ApplyDelta(
    const HashFilterOperationStats& stats) {
  filter_add_attempts.fetch_add(stats.filter_add_attempts,
                                std::memory_order_relaxed);
  filter_overflow_drops.fetch_add(stats.filter_overflow_drops,
                                  std::memory_order_relaxed);
  filter_probe_queries.fetch_add(stats.filter_probe_queries,
                                 std::memory_order_relaxed);
  filter_probe_hits.fetch_add(stats.filter_probe_hits,
                              std::memory_order_relaxed);
  filter_probe_misses.fetch_add(stats.filter_probe_misses,
                                std::memory_order_relaxed);
  filter_probe_overflow_misses.fetch_add(
      stats.filter_probe_overflow_misses, std::memory_order_relaxed);
  filter_probe_unavailable.fetch_add(stats.filter_probe_unavailable,
                                     std::memory_order_relaxed);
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
  stats->filter_probe_queries +=
      filter_probe_queries.load(std::memory_order_relaxed);
  stats->filter_probe_hits += filter_probe_hits.load(std::memory_order_relaxed);
  stats->filter_probe_misses +=
      filter_probe_misses.load(std::memory_order_relaxed);
  stats->filter_probe_overflow_misses +=
      filter_probe_overflow_misses.load(std::memory_order_relaxed);
  stats->filter_probe_unavailable +=
      filter_probe_unavailable.load(std::memory_order_relaxed);
}

HashCuckooFilterManager::HashCuckooFilterManager(
    const uint32_t default_capacity)
    : HashCuckooFilterManager(default_capacity,
                              HashFilterManagerRuntimeOptions()) {}

HashCuckooFilterManager::HashCuckooFilterManager(
    const uint32_t default_capacity,
    const HashFilterManagerRuntimeOptions& runtime_options)
    : default_capacity_(default_capacity),
      bucket_miss_bitset_capacity_(ResolveBucketMissBitsetCapacity(
          default_capacity, runtime_options.bucket_miss_bitset_capacity)),
      generation_store_enabled_(runtime_options.env != nullptr &&
                                !runtime_options.generation_store_dir.empty()),
      runtime_options_(runtime_options) {}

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
HashCuckooFilterManager::NewVersionState(const uint64_t generation,
                                         const uint64_t generation_store_key) const {
  auto state = std::make_shared<HashFilterVersionState>(
      generation, bucket_miss_bitset_capacity_);
  state->generation_store_key = generation_store_key;
  return state;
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

uint64_t HashCuckooFilterManager::ComputeGenerationKeyFromStorageInfo(
    const VersionStorageInfo& storage_info) {
  return Hash64(Slice(EncodeStorageFingerprint(storage_info)));
}

Status HashCuckooFilterManager::PublishVersionState(
    const HashFilterVersionState& state, const uint64_t generation_key) const {
  HashFilterVersionState::StateLock state_lock(state);
  if (runtime_options_.env == nullptr ||
      runtime_options_.generation_store_dir.empty()) {
    return Status::OK();
  }

  HashFilterMmapStore store(runtime_options_.env,
                            runtime_options_.generation_store_dir);
  Status s = store.Init();
  if (!s.ok()) {
    return s;
  }
  s = PublishStateSnapshots(state, generation_key, &store);
  if (!s.ok()) {
    return s;
  }
  return Status::OK();
}

Status HashCuckooFilterManager::BuildVersionStateFromSnapshot(
    const uint64_t generation, const uint32_t partition_id,
    const Slice& snapshot, std::shared_ptr<HashFilterVersionState>* state,
    const uint64_t generation_store_key) const {
  const std::vector<HashFilterPartitionSnapshot> partition_snapshots = {
      HashFilterPartitionSnapshot{partition_id, false, snapshot}};
  return BuildVersionStateFromSnapshots(generation, partition_snapshots, state,
                                        generation_store_key);
}

Status HashCuckooFilterManager::BuildVersionStateFromSnapshots(
    const uint64_t generation,
    const std::vector<HashFilterPartitionSnapshot>& partition_snapshots,
    std::shared_ptr<HashFilterVersionState>* state,
    const uint64_t generation_store_key) const {
  if (state == nullptr) {
    return Status::InvalidArgument("state output is null");
  }

  auto new_state = NewVersionState(generation, generation_store_key);
  std::unordered_set<uint32_t> seen_bucket_miss_bit_partitions;
  const uint64_t now_micros = CurrentMicros(*this);

  for (const auto& partition_snapshot : partition_snapshots) {
    if (partition_snapshot.bucket_miss_bits) {
      if (!seen_bucket_miss_bit_partitions
               .insert(partition_snapshot.partition_id)
               .second) {
        return Status::Corruption("duplicate bucket miss bitmap snapshot");
      }
      Status s = new_state->DeserializeBucketMissBits(
          partition_snapshot.partition_id, partition_snapshot.snapshot);
      if (!s.ok()) {
        return s;
      }
      continue;
    }

    if (partition_snapshot.unavailable) {
      new_state->MarkPartitionUnavailable(partition_snapshot.partition_id);
      new_state->UpdatePartitionRuntimeState(
          partition_snapshot.partition_id, [](auto& runtime_state) {
            runtime_state.base_loaded = false;
            runtime_state.residency_state =
                HashFilterPartitionResidencyState::kUnavailable;
          });
      UpdatePartitionBenefitProfile(new_state.get(), partition_snapshot.partition_id,
                                    /*sst_count=*/0, /*sst_bytes=*/0);
      new_state->UpdatePartitionRuntimeState(
          partition_snapshot.partition_id, [&](auto& runtime_state) {
            runtime_state.SetLastAccessMicros(now_micros);
            runtime_state.SetLastPromoteMicros(now_micros);
          });
      continue;
    }

    std::unique_ptr<CuckooFilter> filter;
    Status s = CuckooFilter::DeserializeSnapshot(partition_snapshot.snapshot,
                                                 &filter);
    if (!s.ok()) {
      return s;
    }
    if (filter == nullptr) {
      return Status::Corruption(
          "cuckoo filter snapshot produced null filter");
    }

    new_state->SetPartitionBaseFilter(
        partition_snapshot.partition_id,
        std::shared_ptr<const CuckooFilter>(filter.release()));
    new_state->ClearPartitionUnavailable(partition_snapshot.partition_id);
    new_state->UpdatePartitionRuntimeState(
        partition_snapshot.partition_id, [](auto& runtime_state) {
          runtime_state.base_loaded = true;
          runtime_state.residency_state =
              HashFilterPartitionResidencyState::kHot;
        });
    UpdatePartitionBenefitProfile(new_state.get(), partition_snapshot.partition_id,
                                  /*sst_count=*/1, /*sst_bytes=*/0);
    new_state->UpdatePartitionRuntimeState(
        partition_snapshot.partition_id, [&](auto& runtime_state) {
          runtime_state.SetLastAccessMicros(now_micros);
          runtime_state.SetLastPromoteMicros(now_micros);
        });
  }

  // A separately persisted bitmap is more precise than the fingerprint-only
  // reconstruction. Only synthesize possible victim bits when no bitmap was
  // supplied for that partition.
  for (const auto& [partition_id, filter] : new_state->partitions) {
    if (filter != nullptr && filter->HasVictim() &&
        seen_bucket_miss_bit_partitions.find(partition_id) ==
            seen_bucket_miss_bit_partitions.end()) {
      if (filter->UsesExactHash32RouteEncoding() &&
          filter->HasRejectedInserts()) {
        // A standalone filter snapshot can omit the separate precise bitmap.
        // Once it has rejected an insert, the missing hashes are unknowable
        // from the filter alone, so only misses (not hits) must fall back.
        new_state->MarkPartitionInexactMiss(partition_id);
      } else {
        RecordVictimTagBitsetMisses(new_state, partition_id, *filter);
      }
    }
  }

  *state = std::move(new_state);
  return Status::OK();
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
  uint64_t generation_store_key =
      base_state != nullptr ? base_state->generation_store_key : 0;
  if (storage_info != nullptr && IsGenerationStoreEnabled()) {
    generation_store_key =
        ComputeGenerationKeyFromStorageInfo(*storage_info);
  }
  auto new_state = NewVersionState(generation, generation_store_key);
  HashFilterOperationStats op_stats;
  const uint64_t now_micros = CurrentMicros(*this);
  if (base_state) {
    HashFilterVersionState::StateLock base_lock(*base_state);
    new_state->partitions = base_state->partitions;
    new_state->partition_runtime_states = base_state->partition_runtime_states;
    new_state->CopyPartitionMissStateFrom(*base_state);
    new_state->CopyBucketMissBitsFrom(*base_state);
  }

  for (const uint32_t partition_id : delta.inexact_miss_partitions()) {
    new_state->MarkPartitionInexactMiss(partition_id);
  }

  if (delta.empty()) {
    if (storage_info != nullptr) {
      RefreshPartitionBenefitScoresFromStorageInfo(new_state.get(), *storage_info);
    }
    ApplyResidentBudgetUnified(*this, new_state,
                               /*reserve_bytes=*/0,
                               /*excluded_partition_id=*/
                                   std::numeric_limits<uint32_t>::max());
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
    const auto runtime_state =
        new_state->FindPartitionRuntimeState(partition_id);
    const bool needs_materialization =
        runtime_state.has_value() &&
        runtime_state->residency_state ==
            HashFilterPartitionResidencyState::kCold &&
        !new_state->IsPartitionUnavailable(partition_id) &&
        base_filter == nullptr;

    if (needs_materialization && generation_store_key == 0) {
      new_state->MarkPartitionInexactMiss(partition_id);
      new_state->MarkPartitionUnavailable(partition_id);
      continue;
    }

    if (needs_materialization) {
      if (generation_store_key != 0) {
        bool loaded = false;
        const Status load_status = LoadPartitionFromGenerationStore(
            new_state, generation_store_key, partition_id, &loaded);
        if (!load_status.ok() || !loaded) {
          new_state->MarkPartitionInexactMiss(partition_id);
          new_state->MarkPartitionUnavailable(partition_id);
          continue;
        }
        base_filter = new_state->FindPartitionBaseFilter(partition_id);
      }
    }

    const bool has_base_filter = base_filter != nullptr &&
                                 base_filter->Size() > 0;
    if (partition_delta.upserts.empty() &&
        (!has_base_filter || partition_delta.deletes.empty())) {
      continue;
    }

    std::unique_ptr<CuckooFilter> next_filter;
    if (has_base_filter) {
      next_filter = base_filter->Clone();
    } else {
      const uint8_t route_hash_bits =
          ExactRouteHashBitsForPartition(hash_fanout, partition_id);
      next_filter = std::make_unique<CuckooFilter>(
          ExactRouteFilterCapacityForPartition(default_capacity_, hash_fanout,
                                               partition_id),
          route_hash_bits);
    }
    const auto find_unique_slot = [&](const uint64_t hash_key,
                                      CuckooFilter::SlotMatch* match) {
      std::array<CuckooFilter::SlotMatch, CuckooFilter::kMaxSlotMatches>
          matches;
      size_t match_count = 0;
      const auto status = next_filter->FindAll(hash_key, matches.data(),
                                               matches.size(), &match_count);
      if (status == cuckoofilter::Ok && match_count == 1 && match != nullptr) {
        *match = matches[0];
      }
      // More than one physical match is deliberately treated as unsupported.
      // An ambiguous hash must fall back, never cause a best-effort delete.
      return status == cuckoofilter::Ok && match_count != 1
                 ? cuckoofilter::NotSupported
                 : status;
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
        if (lookup_status != cuckoofilter::NotFound) {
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
      }
    }

    for (const auto& upsert_op : partition_delta.upserts) {
      CuckooFilter::SlotMatch current_slot;
      const auto lookup_status =
          find_unique_slot(upsert_op.hash_key, &current_slot);
      if (lookup_status == cuckoofilter::Ok) {
        if (next_filter->DeleteAt(current_slot) != cuckoofilter::Ok) {
          RecordHashCollisionMark(new_state, partition_id, upsert_op.hash_key);
          continue;
        }
      } else if (lookup_status != cuckoofilter::NotFound) {
        // This raw hash is not representable by this capacity, belongs to a
        // legacy snapshot, or has an unexpected duplicate. Lookup will take
        // the safe ordinary path, so do not mutate any approximate slot.
        record_lookup_uncertainty(upsert_op.hash_key);
        continue;
      }

      const auto add_status =
          next_filter->Add(upsert_op.hash_key, upsert_op.entry);
      const bool overflow = add_status == cuckoofilter::NotEnoughSpace;
      op_stats.RecordFilterAddAttempt(overflow);
      if (overflow || add_status == cuckoofilter::NotSupported) {
        // The Add call rejected this exact key after the victim was occupied.
        // A key outside the exact encoding capacity is also tracked at the
        // same bitset granularity, so an empty filter cannot claim its miss.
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
      new_state->UpdatePartitionRuntimeState(
          partition_id, [](auto& updated_runtime_state) {
            updated_runtime_state.base_loaded = false;
            updated_runtime_state.residency_state =
                HashFilterPartitionResidencyState::kHot;
          });
      UpdatePartitionBenefitProfile(new_state.get(), partition_id,
                                    /*sst_count=*/0, /*sst_bytes=*/0);
      continue;
    }

    new_state->SetPartitionBaseFilter(
        partition_id,
        std::shared_ptr<const CuckooFilter>(next_filter.release()));
    new_state->ClearPartitionUnavailable(partition_id);

    new_state->UpdatePartitionRuntimeState(
        partition_id, [&](auto& updated_runtime_state) {
          updated_runtime_state.base_loaded = true;
          updated_runtime_state.SetLastAccessMicros(now_micros);
          updated_runtime_state.SetLastPromoteMicros(now_micros);
          if (updated_runtime_state.residency_state ==
              HashFilterPartitionResidencyState::kUnavailable) {
            updated_runtime_state.residency_state =
                HashFilterPartitionResidencyState::kHot;
          }
        });
    UpdatePartitionBenefitProfile(new_state.get(), partition_id,
                                  runtime_state.has_value()
                                      ? runtime_state->sst_count
                                      : 0,
                                  runtime_state.has_value()
                                      ? runtime_state->sst_bytes
                                      : 0);
  }

  if (storage_info != nullptr) {
    RefreshPartitionBenefitScoresFromStorageInfo(new_state.get(), *storage_info);
  }
  ApplyResidentBudgetUnified(*this, new_state,
                             /*reserve_bytes=*/0,
                             /*excluded_partition_id=*/
                                 std::numeric_limits<uint32_t>::max());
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
  HashFilterVersionState::StateLock state_lock(*state);

  // Collision markers occupy their own logical half of the existing overflow
  // bitmap. Such a position cannot trust either a miss or a hit: a hit may
  // belong to the other full user key with the same 32-bit hash. Ordinary
  // overflow bits remain miss-only guards, so unmarked direct hits keep their
  // original no-extra-IO path.
  if (state->HasHashCollision(partition_id, hash_key)) {
    return HashFilterLookupResult::kUnavailable;
  }

  const bool generation_store_enabled = IsGenerationStoreEnabled();
  if (!generation_store_enabled) {
    if (state->HasUnavailablePartitions() &&
        state->IsPartitionUnavailable(partition_id)) {
      return HashFilterLookupResult::kUnavailable;
    }

    const auto base_filter = state->FindPartitionBaseFilter(partition_id);
    if (base_filter == nullptr) {
      return HashFilterLookupResult::kMiss;
    }

    return LookupExactRouteFilter(*base_filter, hash_key, kse,
                                  block_ordinal);
  }

  if (state->HasUnavailablePartitions() &&
      state->IsPartitionUnavailable(partition_id)) {
    return HashFilterLookupResult::kUnavailable;
  }
  if (state->IsPartitionLoading(partition_id)) {
    return HashFilterLookupResult::kUnavailable;
  }

  const auto base_filter = state->FindPartitionBaseFilter(partition_id);
  if (base_filter == nullptr) {
    const auto runtime_state = state->FindPartitionRuntimeState(partition_id);
    if (runtime_state.has_value() &&
        (runtime_state->residency_state ==
             HashFilterPartitionResidencyState::kCold ||
         runtime_state->residency_state ==
             HashFilterPartitionResidencyState::kEvicting) &&
        !state->IsPartitionUnavailable(partition_id)) {
      // A cold or evicting partition means the in-memory filter is not
      // readable yet. Report unavailable so the caller can take the fallback
      // path or trigger a load.
      return HashFilterLookupResult::kUnavailable;
    }
    return HashFilterLookupResult::kMiss;
  }
  const auto lookup_result =
      LookupExactRouteFilter(*base_filter, hash_key, kse, block_ordinal);
  // The runtime map itself stays immutable on the read path. Its recency
  // counters are atomic and may be updated without inserting or rehashing a
  // map entry.
  state->TouchPartitionLastAccess(partition_id, CurrentMicros(*this));
  return lookup_result;
}

bool HashCuckooFilterManager::TryStartPartitionLoad(
    const std::shared_ptr<HashFilterVersionState>& state,
    const uint32_t partition_id) const {
  if (!state) {
    return false;
  }
  HashFilterVersionState::StateLock state_lock(*state);
  return state->TryBeginPartitionLoad(partition_id);
}

void HashCuckooFilterManager::FinishPartitionLoad(
    const std::shared_ptr<HashFilterVersionState>& state,
    const uint32_t partition_id, const bool load_succeeded) const {
  if (!state) {
    return;
  }
  HashFilterVersionState::StateLock state_lock(*state);
  state->FinishPartitionLoad(partition_id, load_succeeded);
}

struct LoadPartitionEvictionContext {
  explicit LoadPartitionEvictionContext(
      HashFilterResidencyManagerOptions residency_options)
      : residency_manager(std::move(residency_options)) {}

  LoadPartitionEvictionContext(const LoadPartitionEvictionContext&) = delete;
  LoadPartitionEvictionContext& operator=(const LoadPartitionEvictionContext&) =
      delete;

  ~LoadPartitionEvictionContext() { Join(); }

  void Start(uint64_t now_micros, uint64_t target_resident_bytes) {
    try {
      worker = std::thread([this, now_micros, target_resident_bytes]() {
        residency_manager.EvictToBudgetBytes(&partition_states, now_micros,
                                             target_resident_bytes);
      });
    } catch (...) {
      residency_manager.EvictToBudgetBytes(&partition_states, now_micros,
                                           target_resident_bytes);
    }
  }

  void Join() {
    if (worker.joinable()) {
      worker.join();
    }
  }

  HashFilterResidencyManager residency_manager;
  HashFilterResidencyManager::PartitionStateMap partition_states;
  std::thread worker;
};

Status HashCuckooFilterManager::LoadPartitionFromGenerationStore(
    const std::shared_ptr<HashFilterVersionState>& state,
    const uint64_t generation_key, const uint32_t partition_id,
    bool* loaded) const {
  if (loaded != nullptr) {
    *loaded = false;
  }
  if (!state) {
    return Status::InvalidArgument("state is null");
  }
  const uint64_t now_micros = CurrentMicros(*this);

  const auto base_filter = state->FindPartitionBaseFilter(partition_id);
  if (base_filter != nullptr) {
    state->UpdatePartitionRuntimeState(
        partition_id, [&](auto& runtime_state) {
          runtime_state.base_loaded = true;
          runtime_state.residency_state =
              HashFilterPartitionResidencyState::kHot;
          runtime_state.SetLastAccessMicros(now_micros);
          runtime_state.SetLastPromoteMicros(now_micros);
        });
    if (loaded != nullptr) {
      *loaded = true;
    }
    return Status::OK();
  }

  if (runtime_options_.env == nullptr ||
      runtime_options_.generation_store_dir.empty()) {
    state->MarkPartitionUnavailable(partition_id);
    return Status::NotFound("generation store is unavailable");
  }

  if (!state->TryBeginPartitionLoad(partition_id)) {
    return Status::TryAgain("partition load already in progress");
  }

  TEST_SYNC_POINT_CALLBACK(
      "HashCuckooFilterManager::LoadPartitionFromGenerationStore:AfterBegin",
      const_cast<uint32_t*>(&partition_id));

  bool load_succeeded = false;
  const auto finish_guard = [&]() {
    state->FinishPartitionLoad(partition_id, load_succeeded);
  };

  HashFilterMmapStore store(runtime_options_.env,
                            runtime_options_.generation_store_dir);
  std::unique_ptr<HashFilterMmapStore::MappedGeneration> mapped;
  Status s = store.OpenGeneration(generation_key, &mapped);
  if (!s.ok() || mapped == nullptr) {
    state->MarkPartitionUnavailable(partition_id);
    finish_guard();
    return s.ok() ? Status::NotFound("generation snapshot is unavailable") : s;
  }

  Slice partition_snapshot;
  Slice bucket_miss_snapshot;
  bool snapshot_found = false;
  bool partition_unavailable = false;
  bool bucket_miss_found = false;

  for (const auto& entry : mapped->partition_entries) {
    if (entry.partition_id != partition_id) {
      continue;
    }

    const Slice entry_payload(
        mapped->payload.data() + static_cast<size_t>(entry.offset),
        static_cast<size_t>(entry.length));
    if ((entry.flags & HashFilterFileFormat::kPartitionEntryFlagBucketMissBits) !=
        0) {
      bucket_miss_snapshot = entry_payload;
      bucket_miss_found = true;
      continue;
    }

    snapshot_found = true;
    if ((entry.flags & HashFilterFileFormat::kPartitionEntryFlagUnavailable) !=
        0) {
      partition_unavailable = true;
      break;
    }
    partition_snapshot = entry_payload;
    break;
  }

  if (!snapshot_found || partition_unavailable || partition_snapshot.empty()) {
    state->MarkPartitionUnavailable(partition_id);
    finish_guard();
    return Status::NotFound("partition snapshot is unavailable");
  }

  const size_t estimated_bytes = partition_snapshot.size() +
                                 (bucket_miss_found ? bucket_miss_snapshot.size()
                                                    : 0);
  const uint64_t estimated_bytes64 = static_cast<uint64_t>(estimated_bytes);
  {
    HashFilterVersionState::StateLock state_lock(*state);
    ApplyResidentBudgetUnified(*this, state, estimated_bytes64, partition_id);
  }
  const HashFilterMemoryStats current_memory_stats =
      GetVersionStateMemoryStats(state);
  std::unique_ptr<LoadPartitionEvictionContext> eviction_context;

  if (runtime_options_.max_resident_filter_bytes > 0) {
    const bool budget_would_be_exceeded =
        estimated_bytes64 > runtime_options_.max_resident_filter_bytes ||
        current_memory_stats.filter_bytes >
            runtime_options_.max_resident_filter_bytes - estimated_bytes64;
    if (budget_would_be_exceeded) {
      HashFilterResidencyManagerOptions residency_options;
      residency_options.min_residency_time_micros =
          runtime_options_.min_residency_time_micros;

      eviction_context = std::make_unique<LoadPartitionEvictionContext>(
          residency_options);
      HashFilterVersionState::StateLock state_lock(*state);
      eviction_context->partition_states.reserve(state->partitions.size());
      for (const auto& [resident_partition_id, resident_filter] :
           state->partitions) {
        if (resident_partition_id == partition_id || resident_filter == nullptr) {
          continue;
        }
        eviction_context->partition_states.emplace(
            resident_partition_id,
            state->GetPartitionState(resident_partition_id));
      }

      const uint64_t bucket_miss_bytes = state->BucketMissCacheBytes();
      uint64_t resident_budget_bytes = 0;
      if (runtime_options_.max_resident_filter_bytes > bucket_miss_bytes) {
        const uint64_t budget_after_bucket_miss =
            runtime_options_.max_resident_filter_bytes - bucket_miss_bytes;
        if (budget_after_bucket_miss > estimated_bytes64) {
          resident_budget_bytes = budget_after_bucket_miss - estimated_bytes64;
        }
      }
      eviction_context->Start(now_micros, resident_budget_bytes);
    }
  }

  auto ApplyPendingEvictions = [&]() {
    if (eviction_context == nullptr) {
      return;
    }
    eviction_context->Join();
    HashFilterVersionState::StateLock state_lock(*state);
    for (const auto& [resident_partition_id, resident_state] :
         eviction_context->partition_states) {
      if (resident_state.base_view == nullptr) {
        state->ApplyPartitionState(resident_state);
      }
    }
    eviction_context.reset();
  };

  auto FailWithCleanup = [&](const Status& result, bool mark_unavailable) {
    ApplyPendingEvictions();
    if (mark_unavailable) {
      state->MarkPartitionUnavailable(partition_id);
    }
    finish_guard();
    return result;
  };

  ApplyPendingEvictions();
  std::unique_ptr<CuckooFilter> filter;
  s = CuckooFilter::DeserializeSnapshot(partition_snapshot, &filter);
  if (!s.ok() || filter == nullptr) {
    return FailWithCleanup(
        s.ok() ? Status::Corruption("partition snapshot is invalid") : s,
        /*mark_unavailable=*/true);
  }

  state->SetPartitionBaseFilter(
      partition_id, std::shared_ptr<const CuckooFilter>(filter.release()));
  state->ClearPartitionUnavailable(partition_id);
  state->UpdatePartitionRuntimeState(partition_id, [&](auto& runtime_state) {
    runtime_state.base_loaded = true;
    runtime_state.residency_state = HashFilterPartitionResidencyState::kHot;
    runtime_state.SetLastAccessMicros(now_micros);
    runtime_state.SetLastPromoteMicros(now_micros);
  });

  if (bucket_miss_found) {
    s = state->DeserializeBucketMissBits(partition_id, bucket_miss_snapshot);
    if (!s.ok()) {
      state->SetPartitionBaseFilter(partition_id, nullptr);
      return FailWithCleanup(s, /*mark_unavailable=*/true);
    }
  } else {
    const auto restored_filter = state->FindPartitionBaseFilter(partition_id);
    if (restored_filter != nullptr && restored_filter->HasVictim()) {
      if (restored_filter->UsesExactHash32RouteEncoding() &&
          restored_filter->HasRejectedInserts()) {
        state->MarkPartitionInexactMiss(partition_id);
      } else {
        RecordVictimTagBitsetMisses(state, partition_id, *restored_filter);
      }
    }
  }

  load_succeeded = true;
  finish_guard();
  if (loaded != nullptr) {
    *loaded = true;
  }
  return Status::OK();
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

  const uint64_t expected_generation_key =
      ComputeGenerationKeyFromStorageInfo(storage_info);
  if (current_snapshot != nullptr &&
      current_snapshot->generation_store_key != 0 &&
      current_snapshot->generation_store_key != expected_generation_key) {
    return Status::Aborted("generation_store_key mismatch");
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
  context->expected_generation_key = expected_generation_key;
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
  return stats;
}

}  // namespace ROCKSDB_NAMESPACE

#include "util/hash_cuckoo_filter_manager.h"

#include <algorithm>
#include <cctype>
#include <cstdint>
#include <cstring>
#include <limits>
#include <mutex>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <thread>

#include "db/table_cache.h"
#include "db/version_set.h"
#include "rocksdb/statistics.h"
#include "table/block_based/block_based_table_reader.h"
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
  auto& runtime_state = state->MutablePartitionRuntimeState(partition_id);
  runtime_state.SetBenefitProfile(sst_count, sst_bytes);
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
                  state.BucketMissBitSets().size());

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

  for (const auto& [partition_id, _] : state.BucketMissBitSets()) {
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
    auto& runtime_state =
        fallback_state->MutablePartitionRuntimeState(partition_id);
    runtime_state.base_loaded = false;
    runtime_state.residency_state = HashFilterPartitionResidencyState::kUnavailable;
  }
  return fallback_state;
}

void ApplyResidentBudgetAfterPublish(const HashCuckooFilterManager& mgr,
                                    std::shared_ptr<HashFilterVersionState>& state) {
  if (state == nullptr) {
    return;
  }

  const auto& runtime_options = mgr.runtime_options();
  if (runtime_options.env == nullptr ||
      runtime_options.generation_store_dir.empty() ||
      runtime_options.max_resident_filter_bytes == 0) {
    return;
  }

  const HashFilterMemoryStats memory_stats =
      HashCuckooFilterManager::GetVersionStateMemoryStats(state);
  if (memory_stats.filter_bytes <= runtime_options.max_resident_filter_bytes) {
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
    if (resident_filter == nullptr) {
      continue;
    }
    partition_states.emplace(resident_partition_id,
                             state->GetPartitionState(resident_partition_id));
  }

  const uint64_t bucket_miss_bytes = state->BucketMissCacheBytes();
  const uint64_t resident_budget_bytes =
      runtime_options.max_resident_filter_bytes > bucket_miss_bytes
          ? runtime_options.max_resident_filter_bytes - bucket_miss_bytes
          : 0;
  residency_manager.EvictToBudgetBytes(&partition_states, now_micros,
                                       resident_budget_bytes);
  for (const auto& [resident_partition_id, resident_state] : partition_states) {
    (void)resident_partition_id;
    state->ApplyPartitionState(resident_state);
  }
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

    const auto* base_filter = state->FindPartitionBaseFilter(partition_id);
    const auto* runtime_state = state->FindPartitionRuntimeState(partition_id);
    if ((base_filter == nullptr || *base_filter == nullptr) &&
        runtime_state == nullptr) {
      continue;
    }

    UpdatePartitionBenefitProfile(state, partition_id,
                                  static_cast<uint32_t>(files.size()),
                                  ComputePartitionBytes(files));
  }
}

Status ReadHashRouteEntriesFromTableCache(
    TableCache* table_cache, const ReadOptions& options,
    const InternalKeyComparator& internal_comparator,
    const FileMetaData& file_meta, uint32_t partition_id,
    std::vector<HashRouteEntry>* entries,
    const std::shared_ptr<const SliceTransform>& prefix_extractor,
    uint64_t max_file_size_for_l0_meta_pin);

std::shared_ptr<HashFilterVersionState> BuildVersionStateFromRouteShardsImpl(
    const HashCuckooFilterManager& mgr, const uint64_t generation,
    const VersionStorageInfo& storage_info, TableCache* table_cache,
    const InternalKeyComparator& internal_comparator,
    const std::shared_ptr<const SliceTransform>& prefix_extractor,
    const uint64_t max_file_size_for_l0_meta_pin) {
  const uint64_t generation_key =
      HashCuckooFilterManager::ComputeGenerationKeyFromStorageInfo(storage_info);
  auto state = mgr.NewVersionState(generation, generation_key);
  HashFilterOperationStats op_stats;
  HashFilterOperationStats* stats =
      mgr.IsOperationStatsEnabled() ? &op_stats : nullptr;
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

    auto filter = std::make_shared<CuckooFilter>(mgr.default_capacity());
    std::unordered_map<uint32_t, KSE> latest_entries;
    bool unavailable = false;
    bool partition_materialized = true;

    std::vector<const FileMetaData*> ordered_files;
    ordered_files.reserve(files.size());
    for (const FileMetaData* file : files) {
      if (file != nullptr) {
        ordered_files.push_back(file);
      }
    }
    std::sort(ordered_files.begin(), ordered_files.end(),
              [](const FileMetaData* left, const FileMetaData* right) {
                if (left->fd.largest_seqno != right->fd.largest_seqno) {
                  return left->fd.largest_seqno < right->fd.largest_seqno;
                }
                if (left->fd.smallest_seqno != right->fd.smallest_seqno) {
                  return left->fd.smallest_seqno < right->fd.smallest_seqno;
                }
                return left->fd.GetNumber() < right->fd.GetNumber();
              });

    for (const FileMetaData* file : ordered_files) {
      ReadOptions read_options;
      std::vector<HashRouteEntry> entries;
      Status s = ReadHashRouteEntriesFromTableCache(
          table_cache, read_options, internal_comparator, *file, partition_id,
          &entries, prefix_extractor, max_file_size_for_l0_meta_pin);
      if (s.IsNotFound()) {
        continue;
      }
      if (!s.ok()) {
        unavailable = true;
        partition_materialized = false;
        break;
      }
      for (const auto& [hash_value, kse] : entries) {
        latest_entries[hash_value] = kse;
      }
    }

    for (const auto& [hash_value, kse] : latest_entries) {
      const uint64_t filter_key = HashKeyAdapter::MakeFilterKey(hash_value);
      const auto add_status = filter->Add(filter_key, kse);
      const bool overflow = add_status == cuckoofilter::NotEnoughSpace;
      if (stats != nullptr) {
        stats->RecordFilterAddAttempt(overflow);
      }
      if (overflow) {
        state->RecordBucketMissInexact(partition_id, filter_key);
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
    auto& runtime_state = state->MutablePartitionRuntimeState(partition_id);
    runtime_state.base_loaded = true;
    runtime_state.residency_state = HashFilterPartitionResidencyState::kHot;
    UpdatePartitionBenefitProfile(state.get(), partition_id,
                                  static_cast<uint32_t>(files.size()),
                                  ComputePartitionBytes(files));
    runtime_state.SetLastAccessMicros(now_micros);
    runtime_state.SetLastPromoteMicros(now_micros);
  }

  if (stats != nullptr) {
    mgr.RecordOperationStats(op_stats);
  }

  const auto& runtime_options = mgr.runtime_options();
  if (runtime_options.env != nullptr &&
      !runtime_options.generation_store_dir.empty()) {
    const Status publish_status = mgr.PublishVersionState(*state, generation_key);
    if (publish_status.ok()) {
      ApplyResidentBudgetAfterPublish(mgr, state);
    }
  }

  return state;
}

Status ReadHashRouteEntriesFromTableCache(
    TableCache* table_cache, const ReadOptions& options,
    const InternalKeyComparator& internal_comparator,
    const FileMetaData& file_meta, uint32_t partition_id,
    std::vector<HashRouteEntry>* entries,
    const std::shared_ptr<const SliceTransform>& prefix_extractor,
    uint64_t max_file_size_for_l0_meta_pin) {
  if (entries == nullptr) {
    return Status::InvalidArgument("entries is null");
  }
  entries->clear();
  if (table_cache == nullptr || !table_cache->IsBlockBasedTableFactory()) {
    return Status::NotSupported("hash route shard requires block-based table");
  }

  Status s;
  TableReader* reader = file_meta.fd.table_reader;
  TableCache::TypedHandle* handle = nullptr;
  if (reader == nullptr) {
    s = table_cache->FindTable(
        options, internal_comparator, file_meta, &handle, prefix_extractor,
        options.read_tier == kBlockCacheTier /* no_io */,
        true /* record_read_stats */, nullptr /* file_read_hist */,
        false /* skip_filters */, /*level=*/-1,
        true /* prefetch_index_and_filter_in_cache */,
        max_file_size_for_l0_meta_pin, file_meta.temperature);
    if (s.ok()) {
      reader = table_cache->get_cache().Value(handle);
    }
  }
  if (s.ok()) {
    auto* block_based_table = static_cast_with_check<BlockBasedTable>(reader);
    s = block_based_table->GetHashRouteEntries(partition_id, entries);
  }
  if (handle != nullptr) {
    table_cache->get_cache().Release(handle);
  }
  return s;
}

}  // namespace

inline void RecordFilterAddAttempt(HashFilterOperationStats* stats,
                                   const bool overflow) {
  if (stats != nullptr) {
    stats->RecordFilterAddAttempt(overflow);
  }
}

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
  if (stats.filter_probe_queries != 0) {
    filter_probe_queries.fetch_add(stats.filter_probe_queries,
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
    filter_probe_overflow_misses.fetch_add(stats.filter_probe_overflow_misses,
                                           std::memory_order_relaxed);
  }
  if (stats.filter_probe_unavailable != 0) {
    filter_probe_unavailable.fetch_add(stats.filter_probe_unavailable,
                                       std::memory_order_relaxed);
  }
}

void HashCuckooFilterManager::PerCoreOperationStats::MergeInto(
    HashFilterOperationStats* stats) const {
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
    const uint32_t default_capacity, Statistics* statistics)
    : HashCuckooFilterManager(default_capacity, statistics,
                              HashFilterManagerRuntimeOptions()) {}

HashCuckooFilterManager::HashCuckooFilterManager(
    const uint32_t default_capacity, Statistics* statistics,
    const HashFilterManagerRuntimeOptions& runtime_options)
    : default_capacity_(default_capacity),
      statistics_(statistics),
      generation_store_enabled_(runtime_options.env != nullptr &&
                                !runtime_options.generation_store_dir.empty()),
      runtime_options_(runtime_options) {}

HashCuckooFilterManager::~HashCuckooFilterManager() = default;

bool HashCuckooFilterManager::IsOperationStatsEnabled() const {
  return statistics_ != nullptr &&
         statistics_->get_stats_level() > StatsLevel::kExceptTickers;
}

std::shared_ptr<HashFilterVersionState>
HashCuckooFilterManager::NewVersionState(const uint64_t generation,
                                         const uint64_t generation_store_key) const {
  auto state = std::make_shared<HashFilterVersionState>(generation, default_capacity_);
  state->generation_store_key = generation_store_key;
  return state;
}

std::shared_ptr<HashFilterVersionState>
HashCuckooFilterManager::BuildVersionStateFromRouteShards(
    const uint64_t generation, const VersionStorageInfo& storage_info,
    TableCache* table_cache, const InternalKeyComparator& internal_comparator,
    const std::shared_ptr<const SliceTransform>& prefix_extractor,
    const uint64_t max_file_size_for_l0_meta_pin) const {
  if (table_cache == nullptr ||
      !HashTreeRouting::IsValidFanout(storage_info.hash_fanout()) ||
      storage_info.num_levels() <= 1) {
    return MakeUnavailableFallbackState(*this, generation, storage_info);
  }

  return BuildVersionStateFromRouteShardsImpl(
      *this, generation, storage_info, table_cache, internal_comparator,
      prefix_extractor, max_file_size_for_l0_meta_pin);
}

uint64_t HashCuckooFilterManager::ComputeGenerationKeyFromStorageInfo(
    const VersionStorageInfo& storage_info) {
  return Hash64(Slice(EncodeStorageFingerprint(storage_info)));
}

Status HashCuckooFilterManager::PublishVersionState(
    const HashFilterVersionState& state, const uint64_t generation_key) const {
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
      auto& runtime_state =
          new_state->MutablePartitionRuntimeState(partition_snapshot.partition_id);
      runtime_state.base_loaded = false;
      runtime_state.residency_state = HashFilterPartitionResidencyState::kUnavailable;
      UpdatePartitionBenefitProfile(new_state.get(), partition_snapshot.partition_id,
                                    /*sst_count=*/0, /*sst_bytes=*/0);
      runtime_state.SetLastAccessMicros(now_micros);
      runtime_state.SetLastPromoteMicros(now_micros);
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
    auto& runtime_state =
        new_state->MutablePartitionRuntimeState(partition_snapshot.partition_id);
    runtime_state.base_loaded = true;
    runtime_state.residency_state = HashFilterPartitionResidencyState::kHot;
    UpdatePartitionBenefitProfile(new_state.get(), partition_snapshot.partition_id,
                                  /*sst_count=*/1, /*sst_bytes=*/0);
    runtime_state.SetLastAccessMicros(now_micros);
    runtime_state.SetLastPromoteMicros(now_micros);
  }

  *state = std::move(new_state);
  return Status::OK();
}

std::shared_ptr<HashFilterVersionState> HashCuckooFilterManager::ApplyDelta(
    const std::shared_ptr<HashFilterVersionState>& base_state,
    const HashFilterDelta& delta, const uint64_t generation,
    const VersionStorageInfo* storage_info) const {
  uint64_t generation_store_key =
      base_state != nullptr ? base_state->generation_store_key : 0;
  if (storage_info != nullptr && IsGenerationStoreEnabled()) {
    generation_store_key =
        ComputeGenerationKeyFromStorageInfo(*storage_info);
  }
  auto new_state = NewVersionState(generation, generation_store_key);
  HashFilterOperationStats op_stats;
  HashFilterOperationStats* stats =
      IsOperationStatsEnabled() ? &op_stats : nullptr;
  const uint64_t now_micros = CurrentMicros(*this);
  if (base_state) {
    new_state->partitions = base_state->partitions;
    new_state->partition_runtime_states = base_state->partition_runtime_states;
    new_state->CopyPartitionMissStateFrom(*base_state);
    new_state->CopyBucketMissBitsFrom(*base_state);
  }

  for (const auto& [partition_id, partition_delta] : delta.partitions()) {
    if (partition_delta.upserts.empty() && partition_delta.deletes.empty()) {
      continue;
    }

    const auto* base_filter = new_state->FindPartitionBaseFilter(partition_id);
    const auto* runtime_state_ptr =
        new_state->FindPartitionRuntimeState(partition_id);
    const bool needs_materialization =
        runtime_state_ptr != nullptr &&
        runtime_state_ptr->residency_state ==
            HashFilterPartitionResidencyState::kCold &&
        !new_state->IsPartitionUnavailable(partition_id) &&
        (base_filter == nullptr || *base_filter == nullptr);

    if (needs_materialization && generation_store_key == 0) {
      new_state->MarkPartitionInexactMiss(partition_id);
      new_state->MarkPartitionUnavailable(partition_id);
      continue;
    }

    if (needs_materialization && generation_store_key != 0) {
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

    std::unique_ptr<CuckooFilter> next_filter;
    if (base_filter != nullptr && *base_filter != nullptr) {
      next_filter = (*base_filter)->Clone();
    } else {
      next_filter = std::make_unique<CuckooFilter>(default_capacity_);
    }

    for (uint64_t key : partition_delta.deletes) {
      next_filter->Delete(key);
    }

    for (const auto& [key, kse] : partition_delta.upserts) {
      next_filter->Delete(key);
      const auto add_status = next_filter->Add(key, kse);
      const bool overflow = add_status == cuckoofilter::NotEnoughSpace;
      RecordFilterAddAttempt(stats, overflow);
      if (overflow) {
        new_state->RecordBucketMissInexact(partition_id, key);
      }
    }

    if (next_filter->Size() == 0) {
      new_state->SetPartitionBaseFilter(partition_id, nullptr);
      new_state->ClearPartitionUnavailable(partition_id);
      auto& updated_runtime_state =
          new_state->MutablePartitionRuntimeState(partition_id);
      updated_runtime_state.base_loaded = false;
      updated_runtime_state.residency_state =
          HashFilterPartitionResidencyState::kHot;
      UpdatePartitionBenefitProfile(new_state.get(), partition_id,
                                    /*sst_count=*/0, /*sst_bytes=*/0);
      continue;
    }

    new_state->SetPartitionBaseFilter(
        partition_id,
        std::shared_ptr<const CuckooFilter>(next_filter.release()));
    new_state->ClearPartitionUnavailable(partition_id);

    auto& updated_runtime_state =
        new_state->MutablePartitionRuntimeState(partition_id);
    updated_runtime_state.base_loaded = true;
    updated_runtime_state.SetLastAccessMicros(now_micros);
    updated_runtime_state.SetLastPromoteMicros(now_micros);
    if (updated_runtime_state.residency_state ==
        HashFilterPartitionResidencyState::kUnavailable) {
      updated_runtime_state.residency_state =
          HashFilterPartitionResidencyState::kHot;
    }
    UpdatePartitionBenefitProfile(new_state.get(), partition_id,
                                  updated_runtime_state.sst_count,
                                  updated_runtime_state.sst_bytes);
  }

  if (storage_info != nullptr) {
    RefreshPartitionBenefitScoresFromStorageInfo(new_state.get(), *storage_info);
  }

  if (stats != nullptr) {
    RecordOperationStats(op_stats);
  }

  // Enforce resident-budget continuously on runtime deltas as well, not only
  // during full snapshot rebuilds. Otherwise partitions can remain hot and
  // resident indefinitely, and strict cold/load paths never get exercised.
  if (runtime_options_.env != nullptr &&
      !runtime_options_.generation_store_dir.empty() &&
      runtime_options_.max_resident_filter_bytes > 0) {
    const HashFilterMemoryStats memory_stats =
        GetVersionStateMemoryStats(new_state);
    if (memory_stats.filter_bytes > runtime_options_.max_resident_filter_bytes) {
      HashFilterResidencyManager::PartitionStateMap partition_states;
      partition_states.reserve(new_state->partitions.size());
      for (const auto& [partition_id, filter] : new_state->partitions) {
        if (filter == nullptr) {
          continue;
        }
        partition_states.emplace(partition_id,
                                 new_state->GetPartitionState(partition_id));
      }

      HashFilterResidencyManagerOptions residency_options;
      residency_options.min_residency_time_micros =
          runtime_options_.min_residency_time_micros;

      HashFilterResidencyManager residency_manager(residency_options);
      const uint64_t bucket_miss_bytes = new_state->BucketMissCacheBytes();
      const uint64_t resident_budget_bytes =
          runtime_options_.max_resident_filter_bytes > bucket_miss_bytes
              ? runtime_options_.max_resident_filter_bytes - bucket_miss_bytes
              : 0;
      residency_manager.EvictToBudgetBytes(&partition_states, now_micros,
                                           resident_budget_bytes);

      for (const auto& [partition_id, partition_state] : partition_states) {
        (void)partition_id;
        new_state->ApplyPartitionState(partition_state);
      }
    }
  }
  return new_state;
}

void HashCuckooFilterManager::RecordOperationStats(
    const HashFilterOperationStats& stats) const {
  if (!IsOperationStatsEnabled()) {
    return;
  }
  per_core_stats_.Access()->ApplyDelta(stats);
}

HashFilterLookupResult HashCuckooFilterManager::LookupInFilter(
    const std::shared_ptr<HashFilterVersionState>& state,
    const uint32_t partition_id, const uint64_t hash_key, KSE* kse) const {
  if (!state) {
    return HashFilterLookupResult::kUnavailable;
  }

  const bool generation_store_enabled = IsGenerationStoreEnabled();
  if (!generation_store_enabled) {
    if (state->HasUnavailablePartitions() &&
        state->IsPartitionUnavailable(partition_id)) {
      return HashFilterLookupResult::kUnavailable;
    }

    const auto* base_filter = state->FindPartitionBaseFilter(partition_id);
    if (base_filter == nullptr || *base_filter == nullptr) {
      return HashFilterLookupResult::kMiss;
    }

    const auto s = (*base_filter)->Contain(hash_key, kse);
    return s == cuckoofilter::Ok ? HashFilterLookupResult::kHit
                                 : HashFilterLookupResult::kMiss;
  }

  if (state->HasUnavailablePartitions() &&
      state->IsPartitionUnavailable(partition_id)) {
    return HashFilterLookupResult::kUnavailable;
  }
  if (state->IsPartitionLoading(partition_id)) {
    return HashFilterLookupResult::kUnavailable;
  }

  const auto* base_filter = state->FindPartitionBaseFilter(partition_id);
  if (base_filter == nullptr || *base_filter == nullptr) {
    const auto* runtime_state = state->FindPartitionRuntimeState(partition_id);
    if (runtime_state != nullptr &&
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
  const auto s = (*base_filter)->Contain(hash_key, kse);
  state->MutablePartitionRuntimeState(partition_id).SetLastAccessMicros(
      CurrentMicros(*this));
  return s == cuckoofilter::Ok ? HashFilterLookupResult::kHit
                               : HashFilterLookupResult::kMiss;
}

bool HashCuckooFilterManager::TryStartPartitionLoad(
    const std::shared_ptr<HashFilterVersionState>& state,
    const uint32_t partition_id) const {
  if (!state) {
    return false;
  }
  return state->TryBeginPartitionLoad(partition_id);
}

void HashCuckooFilterManager::FinishPartitionLoad(
    const std::shared_ptr<HashFilterVersionState>& state,
    const uint32_t partition_id, const bool load_succeeded) const {
  if (!state) {
    return;
  }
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

  const auto* base_filter = state->FindPartitionBaseFilter(partition_id);
  if (base_filter != nullptr && *base_filter != nullptr) {
    auto& runtime_state = state->MutablePartitionRuntimeState(partition_id);
    runtime_state.base_loaded = true;
    runtime_state.residency_state = HashFilterPartitionResidencyState::kHot;
    runtime_state.SetLastAccessMicros(now_micros);
    runtime_state.SetLastPromoteMicros(now_micros);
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
  auto& runtime_state = state->MutablePartitionRuntimeState(partition_id);
  runtime_state.base_loaded = true;
  runtime_state.residency_state = HashFilterPartitionResidencyState::kHot;
  runtime_state.SetLastAccessMicros(now_micros);
  runtime_state.SetLastPromoteMicros(now_micros);

  if (bucket_miss_found) {
    s = state->DeserializeBucketMissBits(partition_id, bucket_miss_snapshot);
    if (!s.ok()) {
      state->SetPartitionBaseFilter(partition_id, nullptr);
      return FailWithCleanup(s, /*mark_unavailable=*/true);
    }
  }

  load_succeeded = true;
  finish_guard();
  if (loaded != nullptr) {
    *loaded = true;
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

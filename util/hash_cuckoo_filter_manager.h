#pragma once

#include <atomic>
#include <cstdint>
#include <condition_variable>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_set>

#include "port/port.h"
#include "rocksdb/slice.h"
#include "util/core_local.h"
#include "util/hash_filter_types.h"

namespace ROCKSDB_NAMESPACE {

class InternalKeyComparator;
class SliceTransform;
class TableCache;
class VersionStorageInfo;
class Env;

struct HashFilterManagerRuntimeOptions {
    uint64_t max_resident_filter_bytes = 0;
    uint64_t min_residency_time_micros = 30ULL * 1000 * 1000;
    uint32_t bucket_miss_bitset_capacity = 0;
    Env* env = nullptr;
    std::string generation_store_dir;
};

struct HashFilterAuthoritativeRebuildOptions {
    uint64_t expected_generation = 0;
    uint64_t min_generation_gap = 2;
};

// Manages per-logical-partition routing Cuckoo Filters for hash compaction.
// Each non-bottom hash partition maintains an independent filter containing
// the newest known KSE for hashes whose latest non-bottom version currently
// resides in that partition.
//
// Thread safety: published partition filters are immutable, so unchanged
// filters can be shared across versions without per-lookup locking. The
// manager itself is effectively stateless aside from configuration and
// counters.
//
// Error handling: Filter failures are non-fatal — they are logged but never
// block RocksDB main operations (flush, compaction).
class HashCuckooFilterManager {
 public:
  explicit HashCuckooFilterManager(uint32_t default_capacity);
  HashCuckooFilterManager(
      uint32_t default_capacity,
      const HashFilterManagerRuntimeOptions& runtime_options);
  ~HashCuckooFilterManager();

  // Disallow copy
  HashCuckooFilterManager(const HashCuckooFilterManager&) = delete;
  HashCuckooFilterManager& operator=(const HashCuckooFilterManager&) = delete;

  std::shared_ptr<HashFilterVersionState> NewVersionState(
      uint64_t generation,
      uint64_t generation_store_key = 0) const;
  std::shared_ptr<HashFilterVersionState> BuildVersionStateFromRouteShards(
      uint64_t generation, const VersionStorageInfo& storage_info,
      TableCache* table_cache, const InternalKeyComparator& internal_comparator,
      const std::shared_ptr<const SliceTransform>& prefix_extractor) const;
  static uint64_t ComputeGenerationKeyFromStorageInfo(
      const VersionStorageInfo& storage_info);
  Status PublishVersionState(const HashFilterVersionState& state,
                             uint64_t generation_key) const;
  Status BuildVersionStateFromSnapshot(
      uint64_t generation, uint32_t partition_id, const Slice& snapshot,
      std::shared_ptr<HashFilterVersionState>* state,
      uint64_t generation_store_key = 0) const;
  Status BuildVersionStateFromSnapshots(
      uint64_t generation,
      const std::vector<HashFilterPartitionSnapshot>& partition_snapshots,
      std::shared_ptr<HashFilterVersionState>* state,
      uint64_t generation_store_key = 0) const;
  std::shared_ptr<HashFilterVersionState> ApplyDelta(
      const std::shared_ptr<HashFilterVersionState>& base_state,
      const HashFilterDelta& delta, uint64_t generation,
      const VersionStorageInfo* storage_info = nullptr,
      uint32_t hash_fanout = 0) const;

  HashFilterLookupResult LookupInFilter(
      const std::shared_ptr<HashFilterVersionState>& state,
      uint32_t partition_id, uint64_t hash_key, KSE* kse,
      uint16_t* block_ordinal = nullptr) const;
  HashFilterLookupResult LookupInFilter(
      const HashFilterVersionState::ImmutablePartitionLookupView& view,
      uint64_t hash_key, KSE* kse,
      uint16_t* block_ordinal = nullptr) const;
  bool TryStartPartitionLoad(
      const std::shared_ptr<HashFilterVersionState>& state,
      uint32_t partition_id) const;
  void FinishPartitionLoad(
      const std::shared_ptr<HashFilterVersionState>& state,
      uint32_t partition_id, bool load_succeeded) const;
  Status LoadPartitionFromGenerationStore(
      const std::shared_ptr<HashFilterVersionState>& state,
      uint64_t generation_key, uint32_t partition_id, bool* loaded) const;
  Status SubmitAuthoritativeRebuildAsync(
      std::shared_ptr<HashFilterVersionState>* current_state,
      uint32_t partition_id, const VersionStorageInfo& storage_info,
      TableCache* table_cache,
      const InternalKeyComparator& internal_comparator,
      const std::shared_ptr<const SliceTransform>& prefix_extractor,
      const HashFilterAuthoritativeRebuildOptions& options,
      bool after_compaction,
      bool* submitted,
      std::shared_ptr<void> keep_alive_token = nullptr) const;
  static bool IsPartitionMissAuthoritative(
      const std::shared_ptr<HashFilterVersionState>& state,
      uint32_t partition_id);

  static HashFilterMemoryStats GetVersionStateMemoryStats(
      const std::shared_ptr<HashFilterVersionState>& state);
  HashFilterOperationStats GetOperationStats() const;
  bool IsOperationStatsEnabled() const;
  bool IsGenerationStoreEnabled() const {
    return generation_store_enabled_;
  }
  const HashFilterManagerRuntimeOptions& runtime_options() const {
    return runtime_options_;
  }
  uint32_t default_capacity() const { return default_capacity_; }
  // Flush a request-local stats batch into the manager's per-core counters.
  void RecordOperationStats(const HashFilterOperationStats& stats) const;

  bool TryBeginAuthoritativeRebuild(uint32_t partition_id) const;
  void FinishAuthoritativeRebuild(uint32_t partition_id) const;

 private:
  struct ALIGN_AS(CACHE_LINE_SIZE) PerCoreOperationStats {
    void ApplyDelta(const HashFilterOperationStats& stats);
    void MergeInto(HashFilterOperationStats* stats) const;

    std::atomic<uint64_t> filter_add_attempts{0};
    std::atomic<uint64_t> filter_overflow_drops{0};
    std::atomic<uint64_t> filter_probe_queries{0};
    std::atomic<uint64_t> filter_probe_hits{0};
    std::atomic<uint64_t> filter_probe_misses{0};
    std::atomic<uint64_t> filter_probe_overflow_misses{0};
    std::atomic<uint64_t> filter_probe_unavailable{0};
    std::atomic<uint64_t> authoritative_notfound_shortcuts{0};
    std::atomic<uint64_t> bottom_probe_misses{0};
    std::atomic<uint64_t> bottom_probe_version_mismatches{0};
    std::atomic<uint64_t> route_fallback_metadata_unavailable{0};
    std::atomic<uint64_t> route_fallback_block_key_mismatch{0};
  };

  uint32_t default_capacity_;
  size_t bucket_miss_bitset_capacity_;
  const bool generation_store_enabled_;
  HashFilterManagerRuntimeOptions runtime_options_;
  mutable CoreLocalArray<PerCoreOperationStats> per_core_stats_;
  mutable std::mutex authoritative_rebuild_mutex_;
  mutable std::condition_variable authoritative_rebuild_cv_;
  mutable std::unordered_set<uint32_t> authoritative_rebuild_inflight_;
};

}  // namespace ROCKSDB_NAMESPACE

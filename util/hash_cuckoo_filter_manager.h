#pragma once

#include <atomic>
#include <cstdint>
#include <condition_variable>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_set>
#include <vector>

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
  std::vector<uint32_t> bucket_miss_bitset_capacity_by_level;
  Env* env = nullptr;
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
  explicit HashCuckooFilterManager(
      std::vector<uint32_t> capacity_by_level);
  HashCuckooFilterManager(
      std::vector<uint32_t> capacity_by_level,
      const HashFilterManagerRuntimeOptions& runtime_options);

  // Compatibility constructor for unit tests and callers that operate on a
  // single logical level. Production hash-CF construction supplies the full
  // num_levels - 1 profile.
  explicit HashCuckooFilterManager(uint32_t single_level_capacity);
  ~HashCuckooFilterManager();

  // Disallow copy
  HashCuckooFilterManager(const HashCuckooFilterManager&) = delete;
  HashCuckooFilterManager& operator=(const HashCuckooFilterManager&) = delete;

  std::shared_ptr<HashFilterVersionState> NewVersionState(
      uint64_t generation) const;
  std::shared_ptr<HashFilterVersionState> BuildVersionStateFromRouteShards(
      uint64_t generation, const VersionStorageInfo& storage_info,
      TableCache* table_cache, const InternalKeyComparator& internal_comparator,
      const std::shared_ptr<const SliceTransform>& prefix_extractor) const;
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
  const HashFilterManagerRuntimeOptions& runtime_options() const {
    return runtime_options_;
  }
  uint32_t CapacityForPartition(uint32_t partition_id) const;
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

  std::vector<uint32_t> capacity_by_level_;
  HashFilterManagerRuntimeOptions runtime_options_;
  mutable CoreLocalArray<PerCoreOperationStats> per_core_stats_;
  mutable std::mutex authoritative_rebuild_mutex_;
  mutable std::condition_variable authoritative_rebuild_cv_;
  mutable std::unordered_set<uint32_t> authoritative_rebuild_inflight_;
};

}  // namespace ROCKSDB_NAMESPACE

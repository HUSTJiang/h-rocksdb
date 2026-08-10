#pragma once

#include <algorithm>
#include <atomic>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <iterator>
#include <memory>
#include <mutex>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "folly/ConcurrentBitSet.h"
#include "cuckoofilter/cuckoofilter.h"
#include "rocksdb/slice.h"
#include "rocksdb/status.h"
#include "kse_helper.h"
#include "util/hash_tree_routing.h"

namespace ROCKSDB_NAMESPACE {

enum class HashRouteFallbackReason : uint8_t {
  kNone = 0,
  kMetadataUnavailable,
  kBlockKeyMismatch,
};

enum class HashFilterLookupResult : uint8_t {
  kHit,
  kMiss,
  kUnavailable,
};

enum class HashFilterProbeResult : uint8_t {
  kHit,
  kMiss,
  kOverflowMiss,
  kUnavailable,
};

struct HashFilterMemoryStats {
  size_t filter_partitions = 0;
  uint64_t filter_entries = 0;
  uint64_t filter_bytes = 0;
};

struct HashFilterOperationStats {
  uint64_t filter_add_attempts = 0;
  uint64_t filter_overflow_drops = 0;
  uint64_t filter_probe_queries = 0;
  uint64_t filter_probe_hits = 0;
  uint64_t filter_probe_misses = 0;
  uint64_t filter_probe_overflow_misses = 0;
  uint64_t filter_probe_unavailable = 0;
  uint64_t authoritative_notfound_shortcuts = 0;
  uint64_t bottom_probe_misses = 0;
  uint64_t bottom_probe_version_mismatches = 0;
  uint64_t route_fallback_metadata_unavailable = 0;
  uint64_t route_fallback_block_key_mismatch = 0;

  void RecordFilterAddAttempt(const bool overflow) {
    ++filter_add_attempts;
    if (overflow) {
      ++filter_overflow_drops;
    }
  }

  void RecordFilterProbe(const HashFilterProbeResult result) {
    ++filter_probe_queries;
    switch (result) {
      case HashFilterProbeResult::kHit:
        ++filter_probe_hits;
        break;
      case HashFilterProbeResult::kMiss:
        ++filter_probe_misses;
        break;
      case HashFilterProbeResult::kOverflowMiss:
        ++filter_probe_overflow_misses;
        break;
      case HashFilterProbeResult::kUnavailable:
        ++filter_probe_unavailable;
        break;
    }
  }
};

struct HashFilterEntry {
  KSE kse;
  uint16_t block_ordinal = kHashInvalidBlockOrdinal;

  HashFilterEntry() = default;
  HashFilterEntry(const KSE& kse_in)
      : kse(kse_in), block_ordinal(kHashInvalidBlockOrdinal) {}
  HashFilterEntry(const KSE& kse_in, const uint16_t block_ordinal_in)
      : kse(kse_in), block_ordinal(block_ordinal_in) {}

  bool HasValidBlockOrdinal() const {
    return block_ordinal != kHashInvalidBlockOrdinal;
  }

  bool operator==(const HashFilterEntry& other) const {
    return kse == other.kse && block_ordinal == other.block_ordinal;
  }

  bool operator!=(const HashFilterEntry& other) const {
    return !(*this == other);
  }
};
static_assert(sizeof(HashFilterEntry) == 4,
              "HashFilterEntry must stay a compact 4-byte cuckoo payload");

class HashFilterDelta {
 public:
  // Hash-filter keys are the original 32-bit raw hash, so the high marker bit
  // is available in this transient delta representation.
  static constexpr uint64_t kHashCollisionMarker = uint64_t{1} << 63;

  struct UpsertOp {
    uint64_t hash_key = 0;
    HashFilterEntry entry;
  };

  struct DeleteOp {
    uint64_t hash_key = 0;
    bool require_existing_entry = false;
    // The compaction input is the oldest FIFO prefix through the matched
    // route, so removing it cannot expose an older route with this hash.
    bool no_older_same_hash_route = false;
    HashFilterEntry expected_entry;
  };

  struct PartitionDelta {
    std::vector<UpsertOp> upserts;
    std::vector<DeleteOp> deletes;
    std::vector<uint64_t> bucket_miss_inexact_keys;
  };

  void MarkPartitionInexactMiss(const uint32_t partition_id) {
    inexact_miss_partitions_.insert(partition_id);
  }

  void AddUpsert(const uint32_t partition_id, uint64_t hash_key,
                 const KSE& kse) {
    AddUpsert(partition_id, hash_key, HashFilterEntry(kse));
  }

  void AddUpsert(const uint32_t partition_id, uint64_t hash_key,
                 const KSE& kse, const uint16_t block_ordinal) {
    AddUpsert(partition_id, hash_key,
              HashFilterEntry(kse, block_ordinal));
  }

  void AddUpsert(const uint32_t partition_id, uint64_t hash_key,
                 const HashFilterEntry& entry) {
    auto& upserts = partitions_[partition_id].upserts;
    UpsertOp op;
    op.hash_key = hash_key;
    op.entry = entry;
    upserts.emplace_back(std::move(op));
  }

  void AddDelete(const uint32_t partition_id, uint64_t hash_key) {
    auto& deletes = partitions_[partition_id].deletes;
    DeleteOp op;
    op.hash_key = hash_key;
    deletes.emplace_back(std::move(op));
  }

  void AddDeleteIfMatch(const uint32_t partition_id, uint64_t hash_key,
                        const KSE& expected_kse) {
    AddDeleteIfMatch(partition_id, hash_key, HashFilterEntry(expected_kse));
  }

  void AddDeleteIfMatch(const uint32_t partition_id, uint64_t hash_key,
                        const HashFilterEntry& expected_entry) {
    AddDeleteIfMatch(partition_id, hash_key, expected_entry,
                     /*no_older_same_hash_route=*/false);
  }

  void AddDeleteIfMatch(const uint32_t partition_id, uint64_t hash_key,
                        const HashFilterEntry& expected_entry,
                        const bool no_older_same_hash_route) {
    auto& deletes = partitions_[partition_id].deletes;
    DeleteOp op;
    op.hash_key = hash_key;
    op.require_existing_entry = true;
    op.no_older_same_hash_route = no_older_same_hash_route;
    op.expected_entry = expected_entry;
    deletes.emplace_back(std::move(op));
  }

  void RecordBucketMissInexact(const uint32_t partition_id, uint64_t hash_key) {
    auto& entries = partitions_[partition_id].bucket_miss_inexact_keys;
    entries.push_back(hash_key);
  }

  // A 32-bit raw-hash collision is unsafe for both positive and negative
  // filter answers. Reuse the existing per-partition overflow bitmap: lookup
  // treats this marked position as unavailable and takes the ordinary path.
  // This adds no per-key memory beyond the bitmap already allocated for
  // overflow handling.
  void RecordHashCollision(const uint32_t partition_id,
                           const uint64_t hash_key) {
    RecordBucketMissInexact(partition_id, hash_key | kHashCollisionMarker);
  }

  static bool IsHashCollisionMarker(const uint64_t encoded_hash_key) {
    return (encoded_hash_key & kHashCollisionMarker) != 0;
  }

  static uint64_t DecodeFilterKey(const uint64_t encoded_hash_key) {
    return encoded_hash_key & ~kHashCollisionMarker;
  }

  void ReserveUpserts(const uint32_t partition_id, size_t count) {
    partitions_[partition_id].upserts.reserve(count);
  }

  void ReserveDeletes(const uint32_t partition_id, size_t count) {
    partitions_[partition_id].deletes.reserve(count);
  }

  void MergeFrom(const HashFilterDelta& other) {
    from_compaction_ = from_compaction_ || other.from_compaction_;
    inexact_miss_partitions_.insert(other.inexact_miss_partitions_.begin(),
                                    other.inexact_miss_partitions_.end());
    for (const auto& [partition_id, delta] : other.partitions_) {
      auto& target = partitions_[partition_id];
      target.upserts.insert(target.upserts.end(), delta.upserts.begin(),
                            delta.upserts.end());
      target.deletes.insert(target.deletes.end(), delta.deletes.begin(),
                            delta.deletes.end());
      target.bucket_miss_inexact_keys.insert(
          target.bucket_miss_inexact_keys.end(),
          delta.bucket_miss_inexact_keys.begin(),
          delta.bucket_miss_inexact_keys.end());
    }
  }

  void MergeFrom(HashFilterDelta&& other) {
    from_compaction_ = from_compaction_ || other.from_compaction_;
    inexact_miss_partitions_.insert(
        std::make_move_iterator(other.inexact_miss_partitions_.begin()),
        std::make_move_iterator(other.inexact_miss_partitions_.end()));
    for (auto& [partition_id, delta] : other.partitions_) {
      auto [it, inserted] =
          partitions_.try_emplace(partition_id, std::move(delta));
      if (inserted) {
        continue;
      }
      auto& target = it->second;
      target.upserts.insert(target.upserts.end(),
                            std::make_move_iterator(delta.upserts.begin()),
                            std::make_move_iterator(delta.upserts.end()));
      target.deletes.insert(target.deletes.end(),
                            std::make_move_iterator(delta.deletes.begin()),
                            std::make_move_iterator(delta.deletes.end()));
      target.bucket_miss_inexact_keys.insert(
          target.bucket_miss_inexact_keys.end(),
          std::make_move_iterator(delta.bucket_miss_inexact_keys.begin()),
          std::make_move_iterator(delta.bucket_miss_inexact_keys.end()));
    }
    other.partitions_.clear();
    other.inexact_miss_partitions_.clear();
  }

  void MarkFromCompaction() { from_compaction_ = true; }
  bool FromCompaction() const { return from_compaction_; }

  bool empty() const {
    return partitions_.empty() && inexact_miss_partitions_.empty();
  }
  const std::unordered_map<uint32_t, PartitionDelta>& partitions() const {
    return partitions_;
  }
  const std::unordered_set<uint32_t>& inexact_miss_partitions() const {
    return inexact_miss_partitions_;
  }

 private:
  std::unordered_map<uint32_t, PartitionDelta> partitions_;
  std::unordered_set<uint32_t> inexact_miss_partitions_;
  bool from_compaction_ = false;
};

using CuckooFilter =
    cuckoofilter::CuckooFilter<uint64_t, 16, HashFilterEntry,
                               cuckoofilter::SingleTable,
                               cuckoofilter::ExactHash32RouteHasher>;

inline uint64_t ApproximateCuckooFilterMemoryUsage(const CuckooFilter& filter) {
  uint64_t bytes = sizeof(filter);
  if (filter.table() != nullptr) {
    bytes += static_cast<uint64_t>(sizeof(*filter.table()));
  }
  bytes += static_cast<uint64_t>(filter.SizeInBytes());
  return bytes;
}

struct HashFilterVersionState {
  using BucketMissBitSet = folly::ConcurrentBitSet;

  // A version state is shared by readers and asynchronous authoritative
  // rebuilds. Most of the state is copy-on-write, but miss metadata still
  // updates the current object. Keep those updates from racing with readers
  // or snapshot writers.
  class StateLock {
   public:
    explicit StateLock(const HashFilterVersionState& state)
        : lock_(state.state_mutex_) {}

   private:
    std::lock_guard<std::recursive_mutex> lock_;
  };

  explicit HashFilterVersionState(
      const uint64_t generation_in,
      std::vector<size_t> bucket_miss_bucket_counts)
      : generation(generation_in),
        bucket_miss_bucket_counts_(std::move(bucket_miss_bucket_counts)) {
    assert(!bucket_miss_bucket_counts_.empty());
    assert(std::all_of(bucket_miss_bucket_counts_.begin(),
                       bucket_miss_bucket_counts_.end(),
                       [](const size_t count) { return count > 0; }));
  }

  std::string SerializeBucketMissBits(const uint32_t partition_id) const {
    StateLock state_lock(*this);
    constexpr char kSnapshotLayoutVersion = static_cast<char>(0xa1);
    const size_t bucket_miss_bucket_count =
        BucketMissBucketCount(partition_id);
    std::string encoded(1 + (bucket_miss_bucket_count + 7) / 8, '\0');
    encoded[0] = kSnapshotLayoutVersion;
    if (!HasBucketMissEntries()) {
      return encoded;
    }
    const auto it = bucket_miss_buckets_.find(partition_id);
    if (it == bucket_miss_buckets_.end()) {
      return encoded;
    }

    const auto& bucket_miss_buckets = it->second;
    for (size_t bit_index = 0; bit_index < bucket_miss_bucket_count;
         ++bit_index) {
      if (!bucket_miss_buckets.test(bit_index, std::memory_order_relaxed)) {
        continue;
      }
      encoded[1 + bit_index / 8] |= static_cast<char>(1u << (bit_index % 8));
    }
    return encoded;
  }

  Status DeserializeBucketMissBits(const uint32_t partition_id,
                                   const Slice& encoded) {
    StateLock state_lock(*this);
    const size_t bucket_miss_bucket_count =
        BucketMissBucketCount(partition_id);
    const size_t expected_bytes = (bucket_miss_bucket_count + 7) / 8;
    constexpr char kSnapshotLayoutVersion = static_cast<char>(0xa1);
    if (encoded.size() == expected_bytes) {
      // Old snapshots used one undifferentiated bitmap. Its entries cannot be
      // safely reinterpreted as the split overflow/collision layout below, so
      // make misses conservative until the next authoritative rebuild.
      ClearBucketMissBits(partition_id);
      MarkPartitionInexactMiss(partition_id);
      return Status::OK();
    }
    if (encoded.size() != expected_bytes + 1 ||
        encoded[0] != kSnapshotLayoutVersion) {
      return Status::Corruption("bucket miss bitmap size mismatch");
    }

    BucketMissBitSet bucket_miss_buckets(bucket_miss_bucket_count);
    bool any_bit_set = false;
    uint32_t set_count = 0;
    for (size_t bit_index = 0; bit_index < bucket_miss_bucket_count;
         ++bit_index) {
      const bool bit_set =
          (static_cast<unsigned char>(encoded[1 + bit_index / 8]) >>
           (bit_index % 8)) &
          1u;
      if (bit_set) {
        bucket_miss_buckets.set(bit_index, true, std::memory_order_relaxed);
        any_bit_set = true;
        ++set_count;
      }
    }

    if (!any_bit_set) {
      std::lock_guard<std::mutex> lock(bucket_miss_mutex_);
      if (bucket_miss_buckets_.erase(partition_id) > 0) {
        bucket_miss_partition_count_.fetch_sub(1, std::memory_order_relaxed);
      }
      bucket_miss_counts_.erase(partition_id);
      return Status::OK();
    }

    std::lock_guard<std::mutex> lock(bucket_miss_mutex_);
    const auto result = bucket_miss_buckets_.insert_or_assign(
        partition_id, std::move(bucket_miss_buckets));
    if (result.second) {
      bucket_miss_partition_count_.fetch_add(1, std::memory_order_relaxed);
    }
    bucket_miss_counts_.insert_or_assign(partition_id, set_count);
    return Status::OK();
  }

  bool HasUnavailablePartitions() const {
    return unavailable_partition_count_.load(std::memory_order_relaxed) != 0;
  }

  bool HasInexactMissPartitions() const {
    return inexact_miss_partition_count_.load(std::memory_order_relaxed) != 0;
  }

  bool HasPartitionMissExceptions() const {
    return HasUnavailablePartitions() || HasInexactMissPartitions();
  }

  bool HasBucketMissEntries() const {
    return bucket_miss_partition_count_.load(std::memory_order_relaxed) != 0;
  }

  bool IsPartitionMissAuthoritative(const uint32_t partition_id) const {
    return IsPartitionMissAuthoritative(partition_id,
                                        HasUnavailablePartitions(),
                                        HasInexactMissPartitions());
  }

  bool IsPartitionMissAuthoritative(const uint32_t partition_id,
                                    const bool has_unavailable_partitions,
                                    const bool has_inexact_miss_partitions) const {
    if (!has_unavailable_partitions && !has_inexact_miss_partitions) {
      return true;
    }
    if (has_unavailable_partitions &&
        unavailable_partitions.find(partition_id) !=
            unavailable_partitions.end()) {
      return false;
    }
    if (!has_inexact_miss_partitions) {
      return true;
    }
    return inexact_miss_partitions.find(partition_id) ==
           inexact_miss_partitions.end();
  }

  bool IsBucketMissAuthoritative(const uint32_t partition_id,
                                 const uint64_t filter_key) const {
    return IsBucketMissAuthoritative(partition_id, filter_key,
                                     HasBucketMissEntries());
  }

  bool IsBucketMissAuthoritative(const uint32_t partition_id,
                                 const uint64_t filter_key,
                                 const bool has_bucket_miss_entries) const {
    if (!has_bucket_miss_entries) {
      return true;
    }
    const auto it = bucket_miss_buckets_.find(partition_id);
    if (it == bucket_miss_buckets_.end()) {
      return true;
    }
    return !it->second.test(BucketMissOverflowBitIndex(partition_id, filter_key),
                            std::memory_order_relaxed) &&
           !it->second.test(BucketMissCollisionBitIndex(partition_id, filter_key),
                            std::memory_order_relaxed);
  }

  bool HasHashCollision(const uint32_t partition_id,
                        const uint64_t filter_key) const {
    if (!HasBucketMissEntries()) {
      return false;
    }
    const auto it = bucket_miss_buckets_.find(partition_id);
    return it != bucket_miss_buckets_.end() &&
           it->second.test(BucketMissCollisionBitIndex(partition_id, filter_key),
                           std::memory_order_relaxed);
  }

  struct ImmutableLookupView {
    const CuckooFilter* base_filter = nullptr;
    bool hash_collision = false;
    bool unavailable = false;
  };

  struct ImmutablePartitionLookupView {
    const CuckooFilter* base_filter = nullptr;
    const BucketMissBitSet* bucket_miss_bits = nullptr;
    size_t bucket_miss_bucket_count = 0;
    bool unavailable = false;

    bool HasHashCollision(const uint64_t filter_key) const {
      if (bucket_miss_bits == nullptr) {
        return false;
      }
      const size_t collision_bit =
          bucket_miss_bucket_count == 1
              ? 0
              : 2 * static_cast<size_t>(
                        filter_key %
                        std::max<size_t>(1, bucket_miss_bucket_count / 2)) +
                    1;
      return bucket_miss_bits->test(collision_bit,
                                    std::memory_order_relaxed);
    }
  };

  ImmutablePartitionLookupView GetImmutablePartitionLookupView(
      const uint32_t partition_id) const {
    ImmutablePartitionLookupView view;
    view.bucket_miss_bucket_count = BucketMissBucketCount(partition_id);
    if (HasBucketMissEntries()) {
      const auto miss_it = bucket_miss_buckets_.find(partition_id);
      if (miss_it != bucket_miss_buckets_.end()) {
        view.bucket_miss_bits = &miss_it->second;
      }
    }
    if (HasUnavailablePartitions()) {
      view.unavailable = unavailable_partitions.find(partition_id) !=
                         unavailable_partitions.end();
    }
    const auto filter_it = partitions.find(partition_id);
    if (filter_it != partitions.end()) {
      view.base_filter = filter_it->second.get();
    }
    return view;
  }

  // Published states are immutable by copy-on-write. Keep this read-only path
  // lock-free; the owning shared_ptr held by the caller keeps the state and
  // its filters alive for the duration of the lookup.
  ImmutableLookupView GetImmutableLookupView(
      const uint32_t partition_id, const uint64_t filter_key) const {
    ImmutableLookupView view;
    if (HasBucketMissEntries()) {
      const auto miss_it = bucket_miss_buckets_.find(partition_id);
      if (miss_it != bucket_miss_buckets_.end()) {
        view.hash_collision = miss_it->second.test(
            BucketMissCollisionBitIndex(partition_id, filter_key),
            std::memory_order_relaxed);
      }
    }
    if (HasUnavailablePartitions()) {
      view.unavailable = unavailable_partitions.find(partition_id) !=
                         unavailable_partitions.end();
    }
    const auto filter_it = partitions.find(partition_id);
    if (filter_it != partitions.end()) {
      view.base_filter = filter_it->second.get();
    }
    return view;
  }

  // Return a shared_ptr copy so the filter object remains alive after the
  // state lock is released. A pointer into `partitions` can dangle when a
  // concurrent prune changes that map.
  std::shared_ptr<const CuckooFilter> FindPartitionBaseFilter(
      const uint32_t partition_id) const {
    StateLock state_lock(*this);
    const auto it = partitions.find(partition_id);
    return it == partitions.end() ? nullptr : it->second;
  }

  void SetPartitionBaseFilter(const uint32_t partition_id,
                              std::shared_ptr<const CuckooFilter> filter) {
    StateLock state_lock(*this);
    if (filter == nullptr) {
      partitions.erase(partition_id);
    } else {
      partitions[partition_id] = std::move(filter);
    }
  }

  bool IsPartitionUnavailable(const uint32_t partition_id) const {
    StateLock state_lock(*this);
    return unavailable_partitions.find(partition_id) !=
           unavailable_partitions.end();
  }

  void MarkPartitionUnavailable(const uint32_t partition_id) {
    StateLock state_lock(*this);
    if (unavailable_partitions.insert(partition_id).second) {
      unavailable_partition_count_.fetch_add(1, std::memory_order_relaxed);
    }
  }

  void ClearPartitionUnavailable(const uint32_t partition_id) {
    StateLock state_lock(*this);
    if (unavailable_partitions.erase(partition_id) > 0) {
      unavailable_partition_count_.fetch_sub(1, std::memory_order_relaxed);
    }
  }

  void MarkPartitionInexactMiss(const uint32_t partition_id) {
    StateLock state_lock(*this);
    if (inexact_miss_partitions.insert(partition_id).second) {
      inexact_miss_partition_count_.fetch_add(1, std::memory_order_relaxed);
    }
  }

  void ClearPartitionInexactMiss(const uint32_t partition_id) {
    StateLock state_lock(*this);
    if (inexact_miss_partitions.erase(partition_id) > 0) {
      inexact_miss_partition_count_.fetch_sub(1, std::memory_order_relaxed);
    }
  }

  void CopyPartitionMissStateFrom(const HashFilterVersionState& other) {
    if (this == &other) {
      return;
    }
    std::scoped_lock state_lock(state_mutex_, other.state_mutex_);
    unavailable_partitions = other.unavailable_partitions;
    inexact_miss_partitions = other.inexact_miss_partitions;
    unavailable_partition_count_.store(
        other.unavailable_partition_count_.load(std::memory_order_relaxed),
        std::memory_order_relaxed);
    inexact_miss_partition_count_.store(
        other.inexact_miss_partition_count_.load(std::memory_order_relaxed),
        std::memory_order_relaxed);
  }

  bool RecordBucketMissInexact(const uint32_t partition_id,
                               const uint64_t filter_key) const {
    return RecordBucketMissInexactBucketIndex(
        partition_id, BucketMissKeyBucketIndex(partition_id, filter_key));
  }

  bool RecordHashCollision(const uint32_t partition_id,
                           const uint64_t filter_key) const {
    return RecordBucketMissBitIndex(partition_id,
                                    BucketMissCollisionBitIndex(partition_id,
                                                                filter_key));
  }

  // Record a miss directly by its overflow-bitset position. This is used
  // when the filter has retained only a victim fingerprint and the original
  // filter key is not available after snapshot/eviction restore.
  bool RecordBucketMissInexactBucketIndex(
      const uint32_t partition_id, const size_t bucket_index) const {
    return RecordBucketMissBitIndex(
        partition_id, BucketMissOverflowBitIndexFromBucket(
            partition_id,
            bucket_index % BucketMissKeyBucketCount(partition_id)));
  }

  bool RecordBucketMissBitIndex(const uint32_t partition_id,
                                const size_t bit_index) const {
    StateLock state_lock(*this);
    const size_t bucket_miss_bucket_count =
        BucketMissBucketCount(partition_id);
    assert(bit_index < bucket_miss_bucket_count);
    std::lock_guard<std::mutex> lock(bucket_miss_mutex_);
    auto [it, inserted] = bucket_miss_buckets_.try_emplace(
        partition_id, bucket_miss_bucket_count);
    if (inserted) {
      bucket_miss_partition_count_.fetch_add(1, std::memory_order_relaxed);
    }
    const bool already_set =
        it->second.set(bit_index, true,
                       std::memory_order_relaxed);
    if (!already_set) {
      ++bucket_miss_counts_[partition_id];
    }
    return !already_set;
  }

  void ClearBucketMissBits(const uint32_t partition_id) {
    StateLock state_lock(*this);
    std::lock_guard<std::mutex> lock(bucket_miss_mutex_);
    if (bucket_miss_buckets_.erase(partition_id) > 0) {
      bucket_miss_partition_count_.fetch_sub(1, std::memory_order_relaxed);
    }
    bucket_miss_counts_.erase(partition_id);
  }

  void CopyBucketMissBitsFrom(const HashFilterVersionState& other) {
    if (this == &other) {
      return;
    }
    std::scoped_lock state_lock(state_mutex_, other.state_mutex_,
                                bucket_miss_mutex_, other.bucket_miss_mutex_);
    assert(bucket_miss_bucket_counts_ == other.bucket_miss_bucket_counts_);
    bucket_miss_buckets_ = other.bucket_miss_buckets_;
    bucket_miss_counts_ = other.bucket_miss_counts_;
    bucket_miss_partition_count_.store(
        other.bucket_miss_partition_count_.load(std::memory_order_relaxed),
        std::memory_order_relaxed);
  }

  size_t BucketMissBucketCount(const uint32_t partition_id) const {
    const size_t level = HashTreeRouting::PartitionLevel(partition_id);
    assert(level < bucket_miss_bucket_counts_.size());
    return bucket_miss_bucket_counts_[level];
  }

  const std::vector<size_t>& BucketMissBucketCounts() const {
    return bucket_miss_bucket_counts_;
  }

  uint32_t BucketMissSetCount(const uint32_t partition_id) const {
    StateLock state_lock(*this);
    if (!HasBucketMissEntries()) {
      return 0;
    }
    std::lock_guard<std::mutex> lock(bucket_miss_mutex_);
    const auto it = bucket_miss_counts_.find(partition_id);
    return it == bucket_miss_counts_.end() ? 0U : it->second;
  }

  bool HasInactivePartitionState(
      const std::unordered_set<uint32_t>& active_partitions) const {
    StateLock state_lock(*this);
    const auto inactive = [&](const uint32_t partition_id) {
      return active_partitions.find(partition_id) == active_partitions.end();
    };

    for (const auto& [partition_id, _] : partitions) {
      if (inactive(partition_id)) {
        return true;
      }
    }
    for (const auto& [partition_id, _] : last_authoritative_rebuild_generations) {
      if (inactive(partition_id)) {
        return true;
      }
    }
    for (const uint32_t partition_id : inexact_miss_partitions) {
      if (inactive(partition_id)) {
        return true;
      }
    }
    for (const uint32_t partition_id : unavailable_partitions) {
      if (inactive(partition_id)) {
        return true;
      }
    }

    {
      std::lock_guard<std::mutex> bucket_lock(bucket_miss_mutex_);
      for (const auto& [partition_id, _] : bucket_miss_buckets_) {
        if (inactive(partition_id)) {
          return true;
        }
      }
      for (const auto& [partition_id, _] : bucket_miss_counts_) {
        if (inactive(partition_id)) {
          return true;
        }
      }
    }

    return false;
  }

  void PruneToActivePartitions(
      const std::unordered_set<uint32_t>& active_partitions) {
    StateLock state_lock(*this);
    for (auto it = partitions.begin(); it != partitions.end();) {
      if (active_partitions.find(it->first) == active_partitions.end()) {
        it = partitions.erase(it);
      } else {
        ++it;
      }
    }

    for (auto it = last_authoritative_rebuild_generations.begin();
         it != last_authoritative_rebuild_generations.end();) {
      if (active_partitions.find(it->first) == active_partitions.end()) {
        it = last_authoritative_rebuild_generations.erase(it);
      } else {
        ++it;
      }
    }

    PruneSetToActivePartitions(&inexact_miss_partitions,
                               &inexact_miss_partition_count_,
                               active_partitions);
    PruneSetToActivePartitions(&unavailable_partitions,
                               &unavailable_partition_count_,
                               active_partitions);

    std::unordered_map<uint32_t, uint32_t> bucket_miss_counts;
    {
      std::lock_guard<std::mutex> bucket_lock(bucket_miss_mutex_);
      for (auto it = bucket_miss_buckets_.begin();
           it != bucket_miss_buckets_.end();) {
        if (active_partitions.find(it->first) == active_partitions.end()) {
          it = bucket_miss_buckets_.erase(it);
        } else {
          ++it;
        }
      }
      for (auto it = bucket_miss_counts_.begin();
           it != bucket_miss_counts_.end();) {
        if (active_partitions.find(it->first) == active_partitions.end()) {
          it = bucket_miss_counts_.erase(it);
        } else {
          ++it;
        }
      }
      bucket_miss_partition_count_.store(
          static_cast<uint32_t>(bucket_miss_buckets_.size()),
          std::memory_order_relaxed);
      bucket_miss_counts = bucket_miss_counts_;
    }
  }

  size_t BucketMissCacheBytes() const {
    StateLock state_lock(*this);
    if (!HasBucketMissEntries()) {
      return 0;
    }
    size_t bytes = 0;
    for (const auto& [_, bucket_miss_buckets] : bucket_miss_buckets_) {
      bytes += bucket_miss_buckets.memory_bytes();
    }
    return bytes;
  }

  std::vector<uint32_t> BucketMissPartitionIds() const {
    StateLock state_lock(*this);
    std::lock_guard<std::mutex> lock(bucket_miss_mutex_);
    std::vector<uint32_t> partition_ids;
    partition_ids.reserve(bucket_miss_buckets_.size());
    for (const auto& [partition_id, _] : bucket_miss_buckets_) {
      partition_ids.push_back(partition_id);
    }
    return partition_ids;
  }

  uint64_t generation = 0;
  // Immutable base filter snapshot per partition. This is the original
  // partition map and remains as the stable read-only layer.
  std::unordered_map<uint32_t, std::shared_ptr<const CuckooFilter>> partitions;
  // Per-partition generation at which the authoritative rebuild last ran.
  // Used to gate how frequently a polluted partition may be rebuilt.
  std::unordered_map<uint32_t, uint64_t> last_authoritative_rebuild_generations;
  // Partitions whose filter misses are not authoritative. This is used to keep
  // read routing conservative when a partition's filter may be incomplete,
  // e.g. due to route-shard rebuild failures or table-cache read failures.
  std::unordered_set<uint32_t> inexact_miss_partitions;
  // Partitions unavailable for fast path due to load, validation, or mapping
  // failures. These partitions must immediately route to fallback lookup.
  std::unordered_set<uint32_t> unavailable_partitions;

  uint64_t LastAuthoritativeRebuildGeneration(
      const uint32_t partition_id) const {
    StateLock state_lock(*this);
    const auto it = last_authoritative_rebuild_generations.find(partition_id);
    return it == last_authoritative_rebuild_generations.end() ? 0 : it->second;
  }

  void SetLastAuthoritativeRebuildGeneration(const uint32_t partition_id,
                                             const uint64_t generation_in) {
    StateLock state_lock(*this);
    last_authoritative_rebuild_generations[partition_id] = generation_in;
  }

  mutable std::recursive_mutex state_mutex_;

 private:
  size_t BucketMissKeyBucketCount(const uint32_t partition_id) const {
    // One allocation is shared by two logical namespaces: even bits are
    // overflow-miss hints and odd bits are raw-hash collision markers.
    return std::max<size_t>(1, BucketMissBucketCount(partition_id) / 2);
  }

  size_t BucketMissKeyBucketIndex(const uint32_t partition_id,
                                  const uint64_t filter_key) const {
    return static_cast<size_t>(filter_key %
                               BucketMissKeyBucketCount(partition_id));
  }

  size_t BucketMissOverflowBitIndexFromBucket(const uint32_t partition_id,
                                              const size_t bucket_index) const {
    if (BucketMissBucketCount(partition_id) == 1) {
      return 0;
    }
    return 2 * bucket_index;
  }

  size_t BucketMissOverflowBitIndex(const uint32_t partition_id,
                                    const uint64_t filter_key) const {
    return BucketMissOverflowBitIndexFromBucket(
        partition_id, BucketMissKeyBucketIndex(partition_id, filter_key));
  }

  size_t BucketMissCollisionBitIndex(const uint32_t partition_id,
                                     const uint64_t filter_key) const {
    if (BucketMissBucketCount(partition_id) == 1) {
      return 0;
    }
    return 2 * BucketMissKeyBucketIndex(partition_id, filter_key) + 1;
  }

  // One physical bitset per partition, split into overflow-miss and
  // collision-marker namespaces. Width is selected by partition level.
  std::vector<size_t> bucket_miss_bucket_counts_;
  std::atomic<uint32_t> unavailable_partition_count_{0};
  std::atomic<uint32_t> inexact_miss_partition_count_{0};
  mutable std::atomic<uint32_t> bucket_miss_partition_count_{0};
  mutable std::mutex bucket_miss_mutex_;
  mutable std::unordered_map<uint32_t, BucketMissBitSet> bucket_miss_buckets_;
  mutable std::unordered_map<uint32_t, uint32_t> bucket_miss_counts_;

  static void PruneSetToActivePartitions(
      std::unordered_set<uint32_t>* partitions,
      std::atomic<uint32_t>* partition_count,
      const std::unordered_set<uint32_t>& active_partitions) {
    PruneSetToActivePartitionsLocked(partitions, partition_count,
                                     active_partitions);
  }

  static void PruneSetToActivePartitionsLocked(
      std::unordered_set<uint32_t>* partitions,
      std::atomic<uint32_t>* partition_count,
      const std::unordered_set<uint32_t>& active_partitions) {
    for (auto it = partitions->begin(); it != partitions->end();) {
      if (active_partitions.find(*it) == active_partitions.end()) {
        it = partitions->erase(it);
      } else {
        ++it;
      }
    }
    partition_count->store(static_cast<uint32_t>(partitions->size()),
                           std::memory_order_relaxed);
  }
};

}  // namespace ROCKSDB_NAMESPACE

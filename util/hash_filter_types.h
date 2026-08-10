#pragma once

#include <algorithm>
#include <atomic>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <iterator>
#include <memory>
#include <mutex>
#include <optional>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "folly/ConcurrentBitSet.h"
#include "cuckoofilter/cuckoofilter.h"
#include "rocksdb/slice.h"
#include "rocksdb/status.h"
#include "kse_helper.h"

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

enum class HashFilterPartitionResidencyState : uint8_t {
  kHot,
  kWarm,
  kLoading,
  kEvicting,
  kCold,
  kUnavailable,
};

struct HashFilterPartitionRuntimeState {
  HashFilterPartitionResidencyState residency_state =
      HashFilterPartitionResidencyState::kHot;
  double residency_score = 0.0;
  uint32_t sst_count = 0;
  uint64_t sst_bytes = 0;
  uint32_t bucket_miss_count = 0;
  size_t bucket_miss_bucket_count = 0;
  uint64_t last_authoritative_rebuild_generation = 0;
  std::atomic<uint64_t> last_access_micros{0};
  std::atomic<uint64_t> last_promote_micros{0};
  bool base_loaded = false;

  HashFilterPartitionRuntimeState() = default;

  HashFilterPartitionRuntimeState(
      const HashFilterPartitionRuntimeState& other)
      : residency_state(other.residency_state),
        residency_score(other.residency_score),
        sst_count(other.sst_count),
        sst_bytes(other.sst_bytes),
        bucket_miss_count(other.bucket_miss_count),
        bucket_miss_bucket_count(other.bucket_miss_bucket_count),
        last_authoritative_rebuild_generation(
          other.last_authoritative_rebuild_generation),
        last_access_micros(
            other.last_access_micros.load(std::memory_order_relaxed)),
        last_promote_micros(
            other.last_promote_micros.load(std::memory_order_relaxed)),
        base_loaded(other.base_loaded) {}

  HashFilterPartitionRuntimeState& operator=(
      const HashFilterPartitionRuntimeState& other) {
    if (this == &other) {
      return *this;
    }
    residency_state = other.residency_state;
    residency_score = other.residency_score;
    sst_count = other.sst_count;
    sst_bytes = other.sst_bytes;
    bucket_miss_count = other.bucket_miss_count;
    bucket_miss_bucket_count = other.bucket_miss_bucket_count;
    last_authoritative_rebuild_generation =
      other.last_authoritative_rebuild_generation;
    last_access_micros.store(
        other.last_access_micros.load(std::memory_order_relaxed),
        std::memory_order_relaxed);
    last_promote_micros.store(
        other.last_promote_micros.load(std::memory_order_relaxed),
        std::memory_order_relaxed);
    base_loaded = other.base_loaded;
    return *this;
  }

  HashFilterPartitionRuntimeState(HashFilterPartitionRuntimeState&& other) noexcept
      : HashFilterPartitionRuntimeState(other) {}

  HashFilterPartitionRuntimeState& operator=(
      HashFilterPartitionRuntimeState&& other) noexcept {
    return *this = other;
  }

  uint64_t LastAccessMicros() const {
    return last_access_micros.load(std::memory_order_relaxed);
  }

  uint64_t LastPromoteMicros() const {
    return last_promote_micros.load(std::memory_order_relaxed);
  }

  uint64_t LastTouchMicros() const {
    return std::max(LastAccessMicros(), LastPromoteMicros());
  }

  void SetLastAccessMicros(const uint64_t now_micros) {
    last_access_micros.store(now_micros, std::memory_order_relaxed);
  }

  void SetLastPromoteMicros(const uint64_t now_micros) {
    last_promote_micros.store(now_micros, std::memory_order_relaxed);
  }

  static double ComputeBenefitScore(const uint32_t sst_count,
                                    const uint64_t sst_bytes,
                                    const uint32_t polluted_bucket_count,
                                    const size_t bucket_count) {
    constexpr double kSstCountWeight = 1e12;
    constexpr double kSstBytesWeight = 1.0 / 1024.0;
    constexpr double kPollutionWeight = 1e6;

    const double pollution_rate =
        bucket_count == 0
            ? 0.0
            : static_cast<double>(polluted_bucket_count) /
                  static_cast<double>(bucket_count);

    // SST count dominates, file size is the secondary signal, and polluted
    // bucket coverage lowers the value of keeping the partition resident.
    return static_cast<double>(sst_count) * kSstCountWeight +
           static_cast<double>(sst_bytes) * kSstBytesWeight -
           pollution_rate * kPollutionWeight;
  }

  void SetBenefitProfile(const uint32_t count, const uint64_t bytes) {
    sst_count = count;
    sst_bytes = bytes;
    RefreshBenefitScore();
  }

  void SetBucketMissProfile(const uint32_t count, const size_t bucket_count) {
    bucket_miss_count = count;
    bucket_miss_bucket_count = bucket_count;
    RefreshBenefitScore();
  }

  void RefreshBenefitScore() {
    if (residency_state == HashFilterPartitionResidencyState::kUnavailable) {
      residency_score = -std::numeric_limits<double>::infinity();
      return;
    }
    residency_score = ComputeBenefitScore(sst_count, sst_bytes,
                                          bucket_miss_count,
                                          bucket_miss_bucket_count);
  }

  double BaseBenefitScore() const {
    return residency_score;
  }
};

struct HashFilterMemoryStats {
  size_t filter_partitions = 0;
  uint64_t filter_entries = 0;
  uint64_t filter_bytes = 0;
};

struct HashFilterPartitionSnapshot {
  uint32_t partition_id = 0;
  bool unavailable = false;
  Slice snapshot;
  bool bucket_miss_bits = false;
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
    auto& deletes = partitions_[partition_id].deletes;
    DeleteOp op;
    op.hash_key = hash_key;
    op.require_existing_entry = true;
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

struct HashFilterPartitionState {
  uint32_t partition_id = 0;
  std::shared_ptr<const CuckooFilter> base_view;
  HashFilterPartitionRuntimeState runtime;
  bool unavailable = false;

  void AttachBaseView(std::shared_ptr<const CuckooFilter> filter) {
    base_view = std::move(filter);
    runtime.base_loaded = base_view != nullptr;
    if (base_view == nullptr) {
      runtime.residency_state = HashFilterPartitionResidencyState::kCold;
    }
  }

  void DetachBaseView() {
    base_view.reset();
    runtime.base_loaded = false;
    if (runtime.residency_state != HashFilterPartitionResidencyState::kEvicting) {
      runtime.residency_state = HashFilterPartitionResidencyState::kCold;
    }
  }

  void BeginEviction() {
    runtime.residency_state = HashFilterPartitionResidencyState::kEvicting;
  }

  void MarkUnavailable() {
    unavailable = true;
    runtime.residency_state = HashFilterPartitionResidencyState::kUnavailable;
  }

  bool HasReadableView() const {
    return base_view != nullptr;
  }

  size_t ResidentBytes() const {
    return base_view == nullptr
               ? 0
               : static_cast<size_t>(
                     ApproximateCuckooFilterMemoryUsage(*base_view));
  }
};

struct HashFilterResidencyManagerOptions {
  uint64_t max_resident_bytes = 0;
  uint64_t min_residency_time_micros = 30ULL * 1000ULL * 1000ULL;
};

class HashFilterResidencyManager {
 public:
  using PartitionStateMap = std::unordered_map<uint32_t, HashFilterPartitionState>;

  explicit HashFilterResidencyManager(
      HashFilterResidencyManagerOptions options = HashFilterResidencyManagerOptions())
      : options_(options) {}

  bool DemotePartition(HashFilterPartitionState* partition_state,
                       uint64_t now_micros,
                       bool force_evict = false) const {
    if (partition_state == nullptr) {
      return false;
    }
    const bool must_evict =
        force_evict ||
        partition_state->unavailable ||
        partition_state->runtime.residency_state ==
            HashFilterPartitionResidencyState::kUnavailable;
    const uint64_t last_touch = partition_state->runtime.LastTouchMicros();
    if (!must_evict && last_touch != 0 &&
        now_micros < last_touch + options_.min_residency_time_micros) {
      return false;
    }

    partition_state->BeginEviction();
    partition_state->DetachBaseView();
    partition_state->runtime.residency_state =
        partition_state->unavailable
            ? HashFilterPartitionResidencyState::kUnavailable
            : HashFilterPartitionResidencyState::kCold;
    partition_state->runtime.RefreshBenefitScore();
    return true;
  }

  void ApplyBudget(PartitionStateMap* partition_states,
                   uint64_t now_micros) const {
    if (partition_states == nullptr || options_.max_resident_bytes == 0) {
      return;
    }
    EvictToBudgetBytes(partition_states, now_micros,
                       options_.max_resident_bytes);
  }

  void EvictToBudgetBytes(PartitionStateMap* partition_states,
                          uint64_t now_micros,
                          uint64_t target_resident_bytes) const {
    if (partition_states == nullptr) {
      return;
    }

    size_t resident_bytes = ComputeResidentBytes(*partition_states);
    if (resident_bytes <= target_resident_bytes) {
      return;
    }

    resident_bytes =
        ApplyBudgetPass(partition_states, now_micros, target_resident_bytes,
                        /*force_evict=*/false);
    if (resident_bytes <= target_resident_bytes) {
      return;
    }

    (void)ApplyBudgetPass(partition_states, now_micros, target_resident_bytes,
                          /*force_evict=*/true);
  }

 private:
  size_t ComputeResidentBytes(const PartitionStateMap& partition_states) const {
    size_t resident_bytes = 0;
    for (const auto& [partition_id, partition_state] : partition_states) {
      (void)partition_id;
      resident_bytes += partition_state.ResidentBytes();
    }
    return resident_bytes;
  }

  size_t ApplyBudgetPass(PartitionStateMap* partition_states,
                         uint64_t now_micros,
                         uint64_t target_resident_bytes,
                         bool force_evict) const {
    size_t resident_bytes = ComputeResidentBytes(*partition_states);
    if (resident_bytes <= target_resident_bytes) {
      return resident_bytes;
    }

    const std::vector<uint32_t> victims =
        SelectVictims(*partition_states, partition_states->size(), now_micros);
    for (const uint32_t partition_id : victims) {
      if (resident_bytes <= target_resident_bytes) {
        break;
      }
      const auto it = partition_states->find(partition_id);
      if (it == partition_states->end()) {
        continue;
      }
      const size_t bytes = it->second.ResidentBytes();
      if (bytes == 0) {
        continue;
      }
      const uint64_t demote_time =
          std::max(it->second.runtime.LastAccessMicros(),
                   it->second.runtime.LastPromoteMicros()) +
          options_.min_residency_time_micros + 1;
      if (!DemotePartition(&it->second, demote_time, force_evict)) {
        continue;
      }
      resident_bytes = resident_bytes > bytes ? resident_bytes - bytes : 0;
    }
    return resident_bytes;
  }

  std::vector<uint32_t> SelectVictims(const PartitionStateMap& partition_states,
                                      size_t max_victims,
                                      uint64_t now_micros) const {
    if (max_victims == 0) {
      return {};
    }

    struct Candidate {
      uint32_t partition_id;
      double score;
    };

    std::vector<Candidate> candidates;
    candidates.reserve(partition_states.size());
    for (const auto& [partition_id, partition_state] : partition_states) {
      const size_t resident_bytes = partition_state.ResidentBytes();
      if (resident_bytes == 0) {
        continue;
      }

      double score = partition_state.runtime.residency_score;
      if (partition_state.unavailable ||
          partition_state.runtime.residency_state ==
              HashFilterPartitionResidencyState::kUnavailable) {
        score = -std::numeric_limits<double>::infinity();
      } else {
        const uint64_t touch_micros = partition_state.runtime.LastTouchMicros();
        if (touch_micros != 0 && now_micros > touch_micros) {
          constexpr double kRecencyPenaltyDivisor = 1000.0;
          score -= static_cast<double>(now_micros - touch_micros) /
                   kRecencyPenaltyDivisor;
        }
      }
      candidates.push_back(Candidate{partition_id, score});
    }

    // Evict the partitions that are expected to save the least IO.
    std::sort(candidates.begin(), candidates.end(), [](const Candidate& lhs,
                                                       const Candidate& rhs) {
      if (lhs.score != rhs.score) {
        return lhs.score < rhs.score;
      }
      return lhs.partition_id < rhs.partition_id;
    });

    std::vector<uint32_t> victims;
    victims.reserve(std::min(max_victims, candidates.size()));
    for (size_t index = 0; index < candidates.size() && index < max_victims;
         ++index) {
      victims.push_back(candidates[index].partition_id);
    }
    return victims;
  }

  HashFilterResidencyManagerOptions options_;
};

struct HashFilterVersionState {
  using BucketMissBitSet = folly::ConcurrentBitSet;

  // A version state is shared by readers, lazy generation-store loads, and
  // asynchronous authoritative rebuilds. Most of the state is copy-on-write,
  // but residency materialization and miss metadata still update the current
  // object. Keep those updates from racing with readers or snapshot writers.
  class StateLock {
   public:
    explicit StateLock(const HashFilterVersionState& state)
        : lock_(state.state_mutex_) {}

   private:
    std::lock_guard<std::recursive_mutex> lock_;
  };

  explicit HashFilterVersionState(const uint64_t generation_in,
                                  const size_t bucket_miss_bucket_count)
      : generation(generation_in),
        bucket_miss_bucket_count_(bucket_miss_bucket_count) {
    assert(bucket_miss_bucket_count_ > 0);
  }

  std::string SerializeBucketMissBits(const uint32_t partition_id) const {
    StateLock state_lock(*this);
    constexpr char kSnapshotLayoutVersion = static_cast<char>(0xa1);
    std::string encoded(1 + (bucket_miss_bucket_count_ + 7) / 8, '\0');
    encoded[0] = kSnapshotLayoutVersion;
    if (!HasBucketMissEntries()) {
      return encoded;
    }
    const auto it = bucket_miss_buckets_.find(partition_id);
    if (it == bucket_miss_buckets_.end()) {
      return encoded;
    }

    const auto& bucket_miss_buckets = it->second;
    for (size_t bit_index = 0; bit_index < bucket_miss_bucket_count_;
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
    const size_t expected_bytes = (bucket_miss_bucket_count_ + 7) / 8;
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

    BucketMissBitSet bucket_miss_buckets(bucket_miss_bucket_count_);
    bool any_bit_set = false;
    uint32_t set_count = 0;
    for (size_t bit_index = 0; bit_index < bucket_miss_bucket_count_;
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
      UpdatePartitionRuntimeState(partition_id, [&](auto& runtime_state) {
        runtime_state.bucket_miss_count = 0;
        runtime_state.bucket_miss_bucket_count = bucket_miss_bucket_count_;
        runtime_state.RefreshBenefitScore();
      });
      return Status::OK();
    }

    std::lock_guard<std::mutex> lock(bucket_miss_mutex_);
    const auto result = bucket_miss_buckets_.insert_or_assign(
        partition_id, std::move(bucket_miss_buckets));
    if (result.second) {
      bucket_miss_partition_count_.fetch_add(1, std::memory_order_relaxed);
    }
    bucket_miss_counts_.insert_or_assign(partition_id, set_count);
    UpdatePartitionRuntimeState(partition_id, [&](auto& runtime_state) {
      runtime_state.bucket_miss_count = set_count;
      runtime_state.bucket_miss_bucket_count = bucket_miss_bucket_count_;
      runtime_state.RefreshBenefitScore();
    });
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
    return !it->second.test(BucketMissOverflowBitIndex(filter_key),
                            std::memory_order_relaxed) &&
           !it->second.test(BucketMissCollisionBitIndex(filter_key),
                            std::memory_order_relaxed);
  }

  bool HasHashCollision(const uint32_t partition_id,
                        const uint64_t filter_key) const {
    if (!HasBucketMissEntries()) {
      return false;
    }
    const auto it = bucket_miss_buckets_.find(partition_id);
    return it != bucket_miss_buckets_.end() &&
           it->second.test(BucketMissCollisionBitIndex(filter_key),
                           std::memory_order_relaxed);
  }

  bool IsBucketMissAuthoritative(const uint64_t filter_key) const {
    return IsBucketMissAuthoritative(/*partition_id=*/0, filter_key);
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
    view.bucket_miss_bucket_count = bucket_miss_bucket_count_;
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

  // No-generation-store states are published by copy-on-write. Keep this
  // read-only path lock-free; the owning shared_ptr held by the caller keeps
  // the state and its filters alive for the duration of the lookup.
  ImmutableLookupView GetImmutableLookupView(
      const uint32_t partition_id, const uint64_t filter_key) const {
    ImmutableLookupView view;
    if (HasBucketMissEntries()) {
      const auto miss_it = bucket_miss_buckets_.find(partition_id);
      if (miss_it != bucket_miss_buckets_.end()) {
        view.hash_collision = miss_it->second.test(
            BucketMissCollisionBitIndex(filter_key),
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
  // concurrent load, eviction, or prune changes that map.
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
      partition_runtime_states[partition_id].base_loaded = true;
    }
  }

  bool IsPartitionUnavailable(const uint32_t partition_id) const {
    StateLock state_lock(*this);
    return unavailable_partitions.find(partition_id) !=
           unavailable_partitions.end();
  }

  void MarkPartitionUnavailable(const uint32_t partition_id) {
    StateLock state_lock(*this);
    {
      std::lock_guard<std::mutex> lock(partition_loading_mutex_);
      if (partition_loading_.erase(partition_id) > 0) {
        partition_loading_count_.fetch_sub(1, std::memory_order_relaxed);
      }
    }
    if (unavailable_partitions.insert(partition_id).second) {
      unavailable_partition_count_.fetch_add(1, std::memory_order_relaxed);
    }
    auto& runtime_state = partition_runtime_states[partition_id];
    runtime_state.residency_state = HashFilterPartitionResidencyState::kUnavailable;
    runtime_state.RefreshBenefitScore();
  }

  void ClearPartitionUnavailable(const uint32_t partition_id) {
    StateLock state_lock(*this);
    if (unavailable_partitions.erase(partition_id) > 0) {
      unavailable_partition_count_.fetch_sub(1, std::memory_order_relaxed);
    }
    auto& runtime_state = partition_runtime_states[partition_id];
    if (runtime_state.residency_state ==
        HashFilterPartitionResidencyState::kUnavailable) {
      runtime_state.residency_state = HashFilterPartitionResidencyState::kHot;
      runtime_state.RefreshBenefitScore();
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

  bool TryBeginPartitionLoad(const uint32_t partition_id) {
    StateLock state_lock(*this);
    std::lock_guard<std::mutex> lock(partition_loading_mutex_);
    if (partition_loading_.find(partition_id) != partition_loading_.end()) {
      return false;
    }

    partition_loading_.insert(partition_id);
    partition_loading_count_.fetch_add(1, std::memory_order_relaxed);
    auto& runtime_state = partition_runtime_states[partition_id];
    runtime_state.residency_state = HashFilterPartitionResidencyState::kLoading;
    runtime_state.base_loaded = false;
    return true;
  }

  void FinishPartitionLoad(const uint32_t partition_id,
                           const bool load_succeeded) {
    StateLock state_lock(*this);
    {
      std::lock_guard<std::mutex> lock(partition_loading_mutex_);
      if (partition_loading_.erase(partition_id) > 0) {
        partition_loading_count_.fetch_sub(1, std::memory_order_relaxed);
      }
    }

    auto& runtime_state = partition_runtime_states[partition_id];
    if (IsPartitionUnavailable(partition_id)) {
      runtime_state.residency_state =
          HashFilterPartitionResidencyState::kUnavailable;
      runtime_state.base_loaded = false;
      return;
    }

    const auto base_filter = partitions.find(partition_id);
    if (load_succeeded && base_filter != partitions.end() &&
        base_filter->second != nullptr) {
      runtime_state.residency_state = HashFilterPartitionResidencyState::kHot;
      runtime_state.base_loaded = true;
      runtime_state.RefreshBenefitScore();
      return;
    }

    runtime_state.residency_state = HashFilterPartitionResidencyState::kCold;
    runtime_state.base_loaded = false;
  }

  bool IsPartitionLoading(const uint32_t partition_id) const {
    if (partition_loading_count_.load(std::memory_order_relaxed) == 0) {
      return false;
    }
    std::lock_guard<std::mutex> lock(partition_loading_mutex_);
    return partition_loading_.find(partition_id) != partition_loading_.end();
  }

  std::optional<HashFilterPartitionRuntimeState> FindPartitionRuntimeState(
      const uint32_t partition_id) const {
    StateLock state_lock(*this);
    const auto it = partition_runtime_states.find(partition_id);
    if (it == partition_runtime_states.end()) {
      return std::nullopt;
    }
    return it->second;
  }

  void TouchPartitionLastAccess(const uint32_t partition_id,
                                const uint64_t now_micros) {
    StateLock state_lock(*this);
    const auto it = partition_runtime_states.find(partition_id);
    if (it != partition_runtime_states.end()) {
      it->second.SetLastAccessMicros(now_micros);
    }
  }

  template <typename Function>
  void UpdatePartitionRuntimeState(const uint32_t partition_id,
                                   Function&& function) {
    StateLock state_lock(*this);
    function(partition_runtime_states[partition_id]);
  }

  HashFilterPartitionState GetPartitionState(
      const uint32_t partition_id) const {
    StateLock state_lock(*this);
    HashFilterPartitionState partition_state;
    partition_state.partition_id = partition_id;

    const auto runtime_state = partition_runtime_states.find(partition_id);
    if (runtime_state != partition_runtime_states.end()) {
      partition_state.runtime = runtime_state->second;
    }

    const auto base_filter = partitions.find(partition_id);
    if (base_filter != partitions.end() && base_filter->second != nullptr) {
      partition_state.AttachBaseView(base_filter->second);
    }

    partition_state.unavailable =
        unavailable_partitions.find(partition_id) != unavailable_partitions.end();
    if (partition_state.unavailable) {
      partition_state.runtime.residency_state =
          HashFilterPartitionResidencyState::kUnavailable;
      partition_state.runtime.RefreshBenefitScore();
    }

    return partition_state;
  }

  void ApplyPartitionState(const HashFilterPartitionState& partition_state) {
    StateLock state_lock(*this);
    const uint32_t partition_id = partition_state.partition_id;

    if (partition_state.base_view == nullptr) {
      partitions.erase(partition_id);
    } else {
      partitions[partition_id] = partition_state.base_view;
    }

    partition_runtime_states[partition_id] = partition_state.runtime;
    auto& runtime_state = partition_runtime_states[partition_id];
    runtime_state.base_loaded = partition_state.base_view != nullptr;
    runtime_state.bucket_miss_bucket_count = bucket_miss_bucket_count_;

    if (partition_state.unavailable) {
      if (unavailable_partitions.insert(partition_id).second) {
        unavailable_partition_count_.fetch_add(1, std::memory_order_relaxed);
      }
      runtime_state.residency_state =
          HashFilterPartitionResidencyState::kUnavailable;
      runtime_state.RefreshBenefitScore();
      return;
    }

    if (unavailable_partitions.erase(partition_id) > 0) {
      unavailable_partition_count_.fetch_sub(1, std::memory_order_relaxed);
    }
    runtime_state.RefreshBenefitScore();
  }

  bool RecordBucketMissInexact(const uint32_t partition_id,
                               const uint64_t filter_key) const {
    return RecordBucketMissInexactBucketIndex(
        partition_id, BucketMissKeyBucketIndex(filter_key));
  }

  bool RecordHashCollision(const uint32_t partition_id,
                           const uint64_t filter_key) const {
    return RecordBucketMissBitIndex(partition_id,
                                    BucketMissCollisionBitIndex(filter_key));
  }

  // Record a miss directly by its overflow-bitset position. This is used
  // when the filter has retained only a victim fingerprint and the original
  // filter key is not available after snapshot/eviction restore.
  bool RecordBucketMissInexactBucketIndex(
      const uint32_t partition_id, const size_t bucket_index) const {
    return RecordBucketMissBitIndex(
        partition_id, BucketMissOverflowBitIndexFromBucket(
                          bucket_index % BucketMissKeyBucketCount()));
  }

  bool RecordBucketMissBitIndex(const uint32_t partition_id,
                                const size_t bit_index) const {
    StateLock state_lock(*this);
    assert(bit_index < bucket_miss_bucket_count_);
    std::lock_guard<std::mutex> lock(bucket_miss_mutex_);
    auto [it, inserted] = bucket_miss_buckets_.try_emplace(
        partition_id, bucket_miss_bucket_count_);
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

  bool RecordBucketMissInexact(const uint64_t filter_key) const {
    return RecordBucketMissInexact(/*partition_id=*/0, filter_key);
  }

  void ClearBucketMissBits(const uint32_t partition_id) {
    StateLock state_lock(*this);
    std::lock_guard<std::mutex> lock(bucket_miss_mutex_);
    if (bucket_miss_buckets_.erase(partition_id) > 0) {
      bucket_miss_partition_count_.fetch_sub(1, std::memory_order_relaxed);
    }
    bucket_miss_counts_.erase(partition_id);
    UpdatePartitionRuntimeState(partition_id, [&](auto& runtime_state) {
      runtime_state.bucket_miss_count = 0;
      runtime_state.bucket_miss_bucket_count = bucket_miss_bucket_count_;
      runtime_state.RefreshBenefitScore();
    });
  }

  void CopyBucketMissBitsFrom(const HashFilterVersionState& other) {
    if (this == &other) {
      return;
    }
    std::scoped_lock state_lock(state_mutex_, other.state_mutex_,
                                bucket_miss_mutex_, other.bucket_miss_mutex_);
    assert(bucket_miss_bucket_count_ == other.bucket_miss_bucket_count_);
    bucket_miss_buckets_ = other.bucket_miss_buckets_;
    bucket_miss_counts_ = other.bucket_miss_counts_;
    bucket_miss_partition_count_.store(
        other.bucket_miss_partition_count_.load(std::memory_order_relaxed),
        std::memory_order_relaxed);
  }

  size_t BucketMissBucketCount() const { return bucket_miss_bucket_count_; }

  uint32_t BucketMissSetCount(const uint32_t partition_id) const {
    StateLock state_lock(*this);
    if (!HasBucketMissEntries()) {
      return 0;
    }
    std::lock_guard<std::mutex> lock(bucket_miss_mutex_);
    const auto it = bucket_miss_counts_.find(partition_id);
    return it == bucket_miss_counts_.end() ? 0U : it->second;
  }

  void SyncPartitionResidencyProfile(const uint32_t partition_id) {
    StateLock state_lock(*this);
    auto& runtime_state = partition_runtime_states[partition_id];
    if (!HasBucketMissEntries()) {
      runtime_state.bucket_miss_count = 0;
      runtime_state.bucket_miss_bucket_count = bucket_miss_bucket_count_;
      runtime_state.RefreshBenefitScore();
      return;
    }
    runtime_state.bucket_miss_count = BucketMissSetCount(partition_id);
    runtime_state.bucket_miss_bucket_count = bucket_miss_bucket_count_;
    runtime_state.RefreshBenefitScore();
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
    for (const auto& [partition_id, _] : partition_runtime_states) {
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
      std::lock_guard<std::mutex> loading_lock(partition_loading_mutex_);
      for (const uint32_t partition_id : partition_loading_) {
        if (inactive(partition_id)) {
          return true;
        }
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

    for (auto it = partition_runtime_states.begin();
         it != partition_runtime_states.end();) {
      if (active_partitions.find(it->first) == active_partitions.end()) {
        it = partition_runtime_states.erase(it);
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

    {
      std::lock_guard<std::mutex> loading_lock(partition_loading_mutex_);
      PruneSetToActivePartitionsLocked(&partition_loading_,
                                       &partition_loading_count_,
                                       active_partitions);
    }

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

    for (auto& [partition_id, runtime_state] : partition_runtime_states) {
      const auto bucket_it = bucket_miss_counts.find(partition_id);
      runtime_state.bucket_miss_count =
          bucket_it == bucket_miss_counts.end() ? 0U : bucket_it->second;
      runtime_state.bucket_miss_bucket_count = bucket_miss_bucket_count_;
      runtime_state.RefreshBenefitScore();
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
  uint64_t generation_store_key = 0;
  // Immutable base filter snapshot per partition. This is the original
  // partition map and remains as the stable read-only layer.
  std::unordered_map<uint32_t, std::shared_ptr<const CuckooFilter>> partitions;
  // Runtime metadata used by residency and recovery decisions.
  std::unordered_map<uint32_t, HashFilterPartitionRuntimeState>
      partition_runtime_states;
  // Partitions whose filter misses are not authoritative. This is used to keep
  // read routing conservative when a partition's filter may be incomplete,
  // e.g. due to route-shard rebuild failures or table-cache read failures.
  std::unordered_set<uint32_t> inexact_miss_partitions;
  // Partitions unavailable for fast path due to load, validation, or mapping
  // failures. These partitions must immediately route to fallback lookup.
  std::unordered_set<uint32_t> unavailable_partitions;

  mutable std::recursive_mutex state_mutex_;

  // Per-partition single-flight load gate. At most one in-flight loader is
  // allowed for each partition.
  mutable std::mutex partition_loading_mutex_;
  std::unordered_set<uint32_t> partition_loading_;
  std::atomic<uint32_t> partition_loading_count_{0};

 private:
  size_t BucketMissKeyBucketCount() const {
    // One allocation is shared by two logical namespaces: even bits are
    // overflow-miss hints and odd bits are raw-hash collision markers.
    return std::max<size_t>(1, bucket_miss_bucket_count_ / 2);
  }

  size_t BucketMissKeyBucketIndex(const uint64_t filter_key) const {
    return static_cast<size_t>(filter_key % BucketMissKeyBucketCount());
  }

  size_t BucketMissOverflowBitIndexFromBucket(const size_t bucket_index) const {
    if (bucket_miss_bucket_count_ == 1) {
      return 0;
    }
    return 2 * bucket_index;
  }

  size_t BucketMissOverflowBitIndex(const uint64_t filter_key) const {
    return BucketMissOverflowBitIndexFromBucket(
        BucketMissKeyBucketIndex(filter_key));
  }

  size_t BucketMissCollisionBitIndex(const uint64_t filter_key) const {
    if (bucket_miss_bucket_count_ == 1) {
      return 0;
    }
    return 2 * BucketMissKeyBucketIndex(filter_key) + 1;
  }

  // One physical bitset per partition, split into overflow-miss and
  // collision-marker namespaces. Its size remains unchanged.
  size_t bucket_miss_bucket_count_ = 0;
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

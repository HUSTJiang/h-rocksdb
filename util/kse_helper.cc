#include "util/kse_helper.h"

#include <cassert>
#include <limits>

#include "db/version_set.h"
#include "util/hash_tree_routing.h"

namespace ROCKSDB_NAMESPACE {
namespace {

void AssertKSELayoutConfig(const uint32_t fanout, const int num_hash_levels) {
  assert(HashTreeRouting::IsValidFanout(fanout));
  assert(num_hash_levels > 0);
}

uint32_t BitsPerLevel(const uint32_t fanout) {
  assert(HashTreeRouting::IsValidFanout(fanout));
  uint32_t bits = 0;
  uint32_t value = fanout;
  while (value > 1) {
    value >>= 1;
    ++bits;
  }
  return bits;
}

uint32_t MultiplyByFanoutChecked(const uint32_t value, const uint32_t fanout) {
  const uint64_t next = static_cast<uint64_t>(value) * fanout;
  assert(next <= std::numeric_limits<uint32_t>::max());
  return static_cast<uint32_t>(next);
}

uint64_t ComputePathCount(const uint32_t fanout, const int num_hash_levels) {
  uint64_t path_count = 1;
  for (int i = 0; i < num_hash_levels; ++i) {
    path_count *= static_cast<uint64_t>(fanout);
  }
  return path_count;
}

constexpr uint64_t kMaxEagerRoutePathCount = 1ULL << 16;

std::vector<std::vector<uint32_t>> BuildCountsByLevel(
    const uint32_t fanout, const int num_hash_levels,
    const VersionStorageInfo& vstorage) {
  std::vector<std::vector<uint32_t>> counts_by_level;
  counts_by_level.reserve(static_cast<size_t>(num_hash_levels));

  uint32_t partition_count = 1;
  for (int level = 0; level < num_hash_levels; ++level) {
    partition_count = MultiplyByFanoutChecked(partition_count, fanout);
    counts_by_level.emplace_back(partition_count, 0);
  }

  for (const auto& [partition_id, files] : vstorage.FilesByPartition()) {
    const uint32_t logical_level =
        HashTreeRouting::PartitionLevel(partition_id);
    if (logical_level >= static_cast<uint32_t>(num_hash_levels)) {
      continue;
    }
    const uint32_t bucket_index =
        HashTreeRouting::PartitionBucketIndex(partition_id);
    auto& level_counts = counts_by_level[logical_level];
    if (bucket_index < level_counts.size()) {
      level_counts[bucket_index] = static_cast<uint32_t>(files.size());
    }
  }

  return counts_by_level;
}

std::vector<uint32_t> LoadSSTCountsFromTable(
    const uint32_t fanout, const int num_hash_levels,
    const std::vector<std::vector<uint32_t>>& counts_by_level,
    const uint32_t hash_value) {
  assert(static_cast<int>(counts_by_level.size()) == num_hash_levels);

  std::vector<uint32_t> sst_counts(static_cast<size_t>(num_hash_levels), 0);
  for (int level = 0; level < num_hash_levels; ++level) {
    const uint32_t partition_id = HashTreeRouting::GlobalPartitionIndex(
        fanout, static_cast<uint32_t>(level), hash_value);
    const uint32_t bucket_index =
        HashTreeRouting::PartitionBucketIndex(partition_id);
    const auto& level_counts = counts_by_level[static_cast<size_t>(level)];
    assert(bucket_index < level_counts.size());
    sst_counts[static_cast<size_t>(level)] = level_counts[bucket_index];
  }
  return sst_counts;
}

void FillRoutePathMetadata(const uint32_t fanout, const int num_hash_levels,
                           const uint32_t hash_value,
                           KSEHelper::RoutePathLocationContext* context) {
  assert(context != nullptr);
  assert(num_hash_levels > 0);
  assert(static_cast<size_t>(num_hash_levels + 1) <=
         KSEHelper::RoutePathLocationContext::kMaxRouteLevels);

  context->partition_id_count = static_cast<uint8_t>(num_hash_levels + 1);
  context->total_sst_count = 0;
  for (uint32_t level = 0; level <= static_cast<uint32_t>(num_hash_levels);
       ++level) {
    context->partition_ids[level] =
        HashTreeRouting::GlobalPartitionIndex(fanout, level, hash_value);
  }
}

}  // namespace

KSEHelper::RoutePathLocationCache::RoutePathLocationCache(
    const VersionStorageInfo& vstorage)
    : vstorage_(vstorage),
      fanout_(vstorage.hash_fanout()),
      num_hash_levels_(vstorage.num_levels() > 0 ? vstorage.num_levels() - 1 : 0),
      deepest_hash_level_(num_hash_levels_ > 0 ? num_hash_levels_ - 1 : 0),
      bits_per_level_(BitsPerLevel(fanout_)),
      path_bits_(bits_per_level_ * static_cast<uint32_t>(num_hash_levels_)),
      path_count_(ComputePathCount(fanout_, num_hash_levels_)),
      eager_enabled_(path_count_ <= kMaxEagerRoutePathCount) {
  assert(HashTreeRouting::IsValidFanout(fanout_));
  assert(num_hash_levels_ > 0);
  assert(path_bits_ > 0);
  assert(path_bits_ <= HashTreeRouting::kPartitionBucketBits);

  if (eager_enabled_) {
    counts_by_level_ =
        BuildCountsByLevel(fanout_, num_hash_levels_, vstorage_);
    eager_contexts_.resize(static_cast<size_t>(path_count_));
    const uint32_t hash_shift = 32 - path_bits_;
    for (uint64_t bucket_index = 0; bucket_index < path_count_; ++bucket_index) {
      const uint32_t hash_value =
          static_cast<uint32_t>(bucket_index << hash_shift);
      auto& context = eager_contexts_[static_cast<size_t>(bucket_index)];
      context.sst_counts = LoadSSTCountsFromTable(
          fanout_, num_hash_levels_, counts_by_level_, hash_value);
      FillRoutePathMetadata(fanout_, num_hash_levels_, hash_value, &context);
      for (const uint32_t count : context.sst_counts) {
        context.total_sst_count += count;
      }
      context.current_epoch = KSEHelper::ComputeEpoch(
          fanout_, num_hash_levels_, context.sst_counts);
    }
  }
}

const KSEHelper::RoutePathLocationContext&
KSEHelper::RoutePathLocationCache::Get(const uint32_t hash_value) const {
  if (!eager_enabled_) {
    return ComputeOnTheFly(hash_value);
  }
  const uint32_t path_key = HashTreeRouting::GlobalPartitionIndex(
      fanout_, static_cast<uint32_t>(deepest_hash_level_), hash_value);
  const uint32_t bucket_index = HashTreeRouting::PartitionBucketIndex(path_key);
  return eager_contexts_[bucket_index];
}

const KSEHelper::RoutePathLocationContext&
KSEHelper::RoutePathLocationCache::ComputeOnTheFly(
    const uint32_t hash_value) const {
  thread_local RoutePathLocationContext scratch;
  scratch.sst_counts = KSEHelper::ComputeSSTCountsFromVersionStorage(
      fanout_, num_hash_levels_, vstorage_, hash_value);
  FillRoutePathMetadata(fanout_, num_hash_levels_, hash_value, &scratch);
  scratch.total_sst_count = 0;
  for (const uint32_t count : scratch.sst_counts) {
    scratch.total_sst_count += count;
  }
  scratch.current_epoch =
      KSEHelper::ComputeEpoch(fanout_, num_hash_levels_, scratch.sst_counts);
  return scratch;
}

uint32_t KSEHelper::OneRound(const uint32_t fanout,
                             const int num_hash_levels) {
  AssertKSELayoutConfig(fanout, num_hash_levels);

  uint32_t one_round = 1;
  for (int i = 0; i < num_hash_levels; ++i) {
    one_round = MultiplyByFanoutChecked(one_round, fanout);
  }
  return one_round;
}

uint16_t KSEHelper::ComputeEpoch(
    const uint32_t fanout, const int num_hash_levels,
    const std::vector<uint32_t>& sst_counts_per_level) {
  AssertKSELayoutConfig(fanout, num_hash_levels);
  assert(static_cast<int>(sst_counts_per_level.size()) == num_hash_levels);

  uint32_t epoch = 0;
  uint32_t power = 1;
  for (int i = 0; i < num_hash_levels; ++i) {
    epoch += sst_counts_per_level[static_cast<size_t>(i)] * power;
    power = MultiplyByFanoutChecked(power, fanout);
  }
  return static_cast<uint16_t>(epoch & 0xFFFF);
}

std::vector<uint32_t> KSEHelper::ComputeSSTCountsFromVersionStorage(
    const uint32_t fanout, const int num_hash_levels,
    const VersionStorageInfo& vstorage,
    const uint32_t hash_value) {
  AssertKSELayoutConfig(fanout, num_hash_levels);

  // Count SSTs along the unique partition path for this key.
  std::vector<uint32_t> sst_counts(num_hash_levels, 0);
  const auto& files_by_partition = vstorage.FilesByPartition();

  for (int level = 0; level < num_hash_levels; ++level) {
    const uint32_t partition_id = HashTreeRouting::GlobalPartitionIndex(
        fanout, static_cast<uint32_t>(level), hash_value);
    if (const auto it = files_by_partition.find(partition_id);
        it != files_by_partition.end()) {
      sst_counts[level] = static_cast<uint32_t>(it->second.size());
    }
  }

  return sst_counts;
}

uint16_t KSEHelper::ComputeEpochFromVersionStorage(
    const uint32_t fanout, const int num_hash_levels,
    const VersionStorageInfo& vstorage,
    const uint32_t hash_value) {
  return ComputeEpoch(
      fanout, num_hash_levels,
      ComputeSSTCountsFromVersionStorage(fanout, num_hash_levels, vstorage,
                                         hash_value));
}

KSE KSEHelper::Encode(const uint16_t current_epoch) { return KSE{current_epoch}; }

std::vector<uint32_t> KSEHelper::ComputeBoundaries(
    const uint32_t fanout, const int num_hash_levels,
    const std::vector<uint32_t>& sst_counts_per_level) {
  AssertKSELayoutConfig(fanout, num_hash_levels);
  assert(static_cast<int>(sst_counts_per_level.size()) == num_hash_levels);

  std::vector<uint32_t> boundaries(static_cast<size_t>(num_hash_levels));
  uint32_t cumulative = 0;
  uint32_t power = 1;
  for (int i = 0; i < num_hash_levels; ++i) {
    cumulative += sst_counts_per_level[static_cast<size_t>(i)] * power;
    boundaries[static_cast<size_t>(i)] = cumulative;
    power = MultiplyByFanoutChecked(power, fanout);
  }
  return boundaries;
}

KSEHelper::KeyLocation KSEHelper::Locate(
    const uint32_t fanout, const int num_hash_levels, const KSE kse,
    const uint16_t current_epoch,
    const std::vector<uint32_t>& sst_counts_per_level) {
  AssertKSELayoutConfig(fanout, num_hash_levels);
  assert(static_cast<int>(sst_counts_per_level.size()) == num_hash_levels);

  const uint32_t one_round = OneRound(fanout, num_hash_levels);
  const uint32_t delta =
      static_cast<uint32_t>(current_epoch - kse.value) & (one_round - 1);

  if (delta == 0) {
    if (sst_counts_per_level[0] > 0) {
      return {0, sst_counts_per_level[0] - 1, false};
    }
    return {0, 0, false};
  }

  uint32_t cumulative = 0;
  uint32_t power = 1;
  for (int i = 0; i < num_hash_levels; ++i) {
    cumulative += sst_counts_per_level[static_cast<size_t>(i)] * power;
    if (delta <= cumulative) {
      const uint32_t offset_in_level = cumulative - delta;
      return {i, offset_in_level / power, false};
    }
    power = MultiplyByFanoutChecked(power, fanout);
  }

  return {num_hash_levels, 0, true};
}

}  // namespace ROCKSDB_NAMESPACE

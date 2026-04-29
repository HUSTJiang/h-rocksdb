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

uint32_t MultiplyByFanoutChecked(const uint32_t value, const uint32_t fanout) {
  const uint64_t next = static_cast<uint64_t>(value) * fanout;
  assert(next <= std::numeric_limits<uint32_t>::max());
  return static_cast<uint32_t>(next);
}

}  // namespace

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

#pragma once

#include <array>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <vector>

#include "rocksdb/rocksdb_namespace.h"

namespace ROCKSDB_NAMESPACE {

class VersionStorageInfo;

inline constexpr uint16_t kHashInvalidBlockOrdinal =
    std::numeric_limits<uint16_t>::max();

// KSE (Key Sequence Encoding): encodes the flush epoch of a key.
// In the hash LSM tree with FIFO scatter compaction, a key's future SST
// location is fully determined by (flush_epoch, hash(key)). The KSE stores
// the flush epoch as an uint16_t.
//
// Given the current system epoch E_current and a key's KSE value:
//   delta = (E_current - kse) & (one_round - 1)
// tells how far back the key was flushed within the current round, which
// determines its level and SST position in the hash tree.
//
// Modular arithmetic with one_round (= f^L, a power of 2) instead of 2^16
// is essential: level-style compaction drops the epoch by one_round, and
// the low-bit masking makes Locate() immune to this discontinuity.
struct KSE {
  uint16_t value = 0;

  KSE() = default;
  explicit KSE(const uint16_t v) : value(v) {}

  bool operator==(const KSE& other) const { return value == other.value; }
  bool operator!=(const KSE& other) const { return value != other.value; }
};

// KSEHelper provides encoding, decoding, and location logic for KSE.
//
// In the hash LSM tree with fanout f and num_hash_levels L
// (L = num_levels - 1, since the last level uses level-style compaction),
// the key-specific epoch is:
//   E = n_0*f^0 + n_1*f^1 + ... + n_{L-1}*f^{L-1}
// where n_i is the SST count of the unique partition containing the key at
// hash level i.
//
// Key property: scatter compaction preserves E. Removing f SSTs at level i
// and adding 1 SST at level i+1 doesn't change the sum, because
// f * f^i = f^{i+1}.
class KSEHelper {
 public:
  struct RoutePathLocationContext {
    static constexpr size_t kMaxRouteLevels = 16;

    std::vector<uint32_t> sst_counts;
    std::array<uint32_t, kMaxRouteLevels> partition_ids{};
    uint8_t partition_id_count = 0;
    uint32_t total_sst_count = 0;
    uint16_t current_epoch = 0;

    bool HasPartitionLevel(const uint32_t level) const {
      return level < partition_id_count;
    }

    uint32_t PartitionId(const uint32_t level) const {
      assert(HasPartitionLevel(level));
      return partition_ids[level];
    }

    uint32_t BottomPartitionId() const {
      assert(partition_id_count > 0);
      return partition_ids[partition_id_count - 1];
    }
  };

  class RoutePathLocationCache {
   public:
    explicit RoutePathLocationCache(const VersionStorageInfo& vstorage);

    const RoutePathLocationContext& Get(uint32_t hash_value) const;

   private:
    const RoutePathLocationContext& ComputeOnTheFly(uint32_t hash_value) const;

    const VersionStorageInfo& vstorage_;
    const uint32_t fanout_;
    const int num_hash_levels_;
    const int deepest_hash_level_;
    const uint32_t bits_per_level_;
    const uint32_t path_bits_;
    const uint64_t path_count_;
    const bool eager_enabled_;
    std::vector<std::vector<uint32_t>> counts_by_level_;
    std::vector<RoutePathLocationContext> eager_contexts_;
  };

  // --- Configuration helpers ---

  // One round = f^num_hash_levels. It must fit in the 16-bit KSE modulus.
  static uint32_t OneRound(uint32_t fanout, int num_hash_levels);

  // --- Epoch computation ---

  // Compute epoch from per-level SST counts (one count per partition).
  // sst_counts[i] = number of SSTs per partition at hash level i.
  // Length must equal num_hash_levels.
  static uint16_t ComputeEpoch(
      uint32_t fanout, int num_hash_levels,
      const std::vector<uint32_t>& sst_counts_per_level);

  // Returns per-level SST counts [n_0, n_1, ..., n_{L-1}] for the key path
  // identified by `hash_value`.
  // For level i, the count is taken from the unique partition that would own
  // this hash at that logical level.
  static std::vector<uint32_t> ComputeSSTCountsFromVersionStorage(
      uint32_t fanout, int num_hash_levels, const VersionStorageInfo& vstorage,
      uint32_t hash_value);

  // Compute epoch from VersionStorageInfo by examining FilesByPartition().
  // Equivalent to
  // ComputeEpoch(fanout, num_hash_levels,
  //              ComputeSSTCountsFromVersionStorage(...)).
  static uint16_t ComputeEpochFromVersionStorage(
      uint32_t fanout, int num_hash_levels, const VersionStorageInfo& vstorage,
      uint32_t hash_value);

  // --- Encoding ---

  // Create a KSE for a key being flushed at the given epoch.
  static KSE Encode(uint16_t current_epoch);

  // --- Decoding / Location ---

  struct KeyLocation {
    int level;           // hash level (0..num_hash_levels-1),
                         // or num_hash_levels for bottom level
    uint32_t sst_index;  // index within partition's FIFO queue (0 = oldest)
    bool is_bottom;      // true if key is at the bottom (level-style) level
  };

  // Locate which level and SST index a key resides in.
  //
  // Algorithm:
  //   delta = (current_epoch - kse) mod one_round
  //   If delta == 0: newest key at L0 tail
  //   If 1 <= delta <= D_0: level=0
  //   If D_{i-1} < delta <= D_i: level=i
  //   If delta > D_{L-1}: bottom level
  static KeyLocation Locate(uint32_t fanout, int num_hash_levels, KSE kse,
                            uint16_t current_epoch,
                            const std::vector<uint32_t>& sst_counts_per_level);

 private:
  // Compute level boundaries D_i = Σ(n_j * f^j, j=0..i).
  static std::vector<uint32_t> ComputeBoundaries(
      uint32_t fanout, int num_hash_levels,
      const std::vector<uint32_t>& sst_counts_per_level);
};

}  // namespace ROCKSDB_NAMESPACE

// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//
// PreStage latest-value index (docs/prestage_buffer_design.md sections
// 4.2 and 4.4). Entry layout: bits [31:4] fingerprint28, bits [3:0] PreStage
// SST slot. Built on the shared Cuckoo32Core; adds the fingerprint side
// collision directory (fingerprint -> {full key -> latest slot}).
//
// The main table holds the latest point-record slot per complete key. Keys
// whose 28-bit fingerprint collides inside the PreStage live exclusively in
// the side directory (their physical entries migrate out on first collision),
// so a fingerprint match in the table is a full candidate and the directory
// is the sole authority for collided fingerprints.

#pragma once

#include <cstdint>
#include <memory>
#include <string>
#include <unordered_map>
#include <vector>

#include "rocksdb/slice.h"
#include "rocksdb/status.h"
#include "table/epoch_slab/cuckoo32_core.h"
#include "table/epoch_slab/slab_types.h"

namespace ROCKSDB_NAMESPACE {
namespace epoch {

// PreStage entry traits: fingerprint28 sits in bits [31:4]; its low 16 bits
// (recoverable from the entry alone) drive the alternate-bucket reflection.
struct PrestageCuckooTraits {
  static uint16_t HintOf(uint32_t entry) {
    return static_cast<uint16_t>(entry >> 4);
  }
};

class PrestageLatestIndex {
 public:
  struct Change {
    std::string key;  // MakeSlabLookupKey(cfid, user_key)
    uint32_t slot = 0;
  };

  struct InsertFailure {
    SlabKeyHash hash;
    uint64_t first_bucket = 0;
    uint64_t second_bucket = 0;
  };

  struct LookupResult {
    bool found = false;
    uint32_t slot = 0;
  };

  PrestageLatestIndex(uint64_t hash_seed, uint64_t reserve_entries);
  PrestageLatestIndex() = default;
  PrestageLatestIndex(const PrestageLatestIndex&) = delete;
  PrestageLatestIndex& operator=(const PrestageLatestIndex&) = delete;

  // Writer-owned snapshot sharing all immutable chunks; Apply() detaches only
  // the chunks it changes.
  std::shared_ptr<PrestageLatestIndex> Clone() const;

  // Point lookup. `full_key` is the same slab key used at Apply time; it is
  // required because a collided fingerprint is resolved through the exact
  // side directory. A directory miss for a collided fingerprint is
  // authoritative (the key is absent from the whole PreStage).
  LookupResult Lookup(const Slice& full_key, const SlabKeyHash& hash) const;
  bool HasCollisionFingerprint(uint32_t fingerprint) const;
  // Candidate buckets of the key (for dirty-bitset fast-path decisions).
  void CandidateBuckets(const SlabKeyHash& hash, uint64_t* b1,
                        uint64_t* b2) const;
  // The 28-bit fingerprint of the key (zero folded to one: zero marks an
  // empty slot).
  static uint32_t Fingerprint(const SlabKeyHash& hash);

  // Applies point-record slot updates. Attributable insertion failures are
  // collected (both candidate buckets reported); remaining changes still
  // apply.
  Status Apply(const std::vector<Change>& changes,
               std::vector<InsertFailure>* failures);
  Status Apply(const std::vector<Change>& changes);

  uint64_t NumEntries() const { return core_.NumEntries(); }
  uint64_t Capacity() const { return capacity_; }
  uint64_t bucket_count() const { return core_.bucket_count(); }
  uint64_t CollisionGroupCount() const;
  uint64_t CollisionKeyCount() const;
  uint64_t EstimatedBytes() const;
  uint64_t SlotBytes() const { return core_.slot_count() * sizeof(uint32_t); }

  static uint32_t Pack(uint32_t fingerprint, uint32_t slot) {
    return (fingerprint << 4) | (slot & 0xfu);
  }

 private:
  using Core = Cuckoo32Core<PrestageCuckooTraits>;

  static uint32_t Signature(const SlabKeyHash& hash);
  bool FindPayload(const SlabKeyHash& hash, uint32_t fingerprint,
                   uint64_t* slot_index, bool* in_stash) const;

  uint64_t hash_seed_ = 0;
  uint64_t capacity_ = 0;
  Core core_;

  // Side collision directory for 28-bit fingerprint collisions. Immutable
  // after publication (shared_ptr swap), like the route CollisionData.
  struct CollisionData {
    // fingerprint -> {full key -> latest slot}; only collided fingerprints.
    std::unordered_map<uint32_t, std::unordered_map<std::string, uint32_t>>
        groups;
    // One representative full key per non-collided fingerprint, used to
    // detect a collision with a key published by an earlier batch.
    std::unordered_map<uint32_t, std::string> representatives;
  };
  std::shared_ptr<const CollisionData> collision_ =
      std::make_shared<const CollisionData>();
};

}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE

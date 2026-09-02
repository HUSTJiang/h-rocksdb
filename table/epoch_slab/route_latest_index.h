// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.

#pragma once

#include <cstdint>
#include <memory>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "rocksdb/slice.h"
#include "rocksdb/status.h"
#include "table/epoch_slab/cuckoo32_core.h"
#include "table/epoch_slab/slab_types.h"

namespace ROCKSDB_NAMESPACE {
namespace epoch {

// Route entry traits: the stored uint32_t is fingerprint16 (high) + KSE16
// (low). The fingerprint doubles as the alternate-bucket hint, so it must be
// recoverable from the entry alone (relocation during insertion).
struct RouteCuckooTraits {
  static uint16_t HintOf(uint32_t entry) {
    return static_cast<uint16_t>(entry >> 16);
  }
};

// Mutable route-local latest-value dictionary. A normal slot is exactly one
// uint32_t: fingerprint16 + KSE16. Bucket position supplies additional hash
// identity without storing a full key/hash/file number per entry.
//
// Readers perform a fixed probe (two four-slot candidate buckets plus a
// bounded open-addressed overflow). Writers are serialized by the route
// publication gate and only detach the chunks they actually change; the
// published index is never mutated in place.
//
// Storage, probing, relocation, stash and COW chunk publication are provided
// by the shared Cuckoo32Core; this wrapper adds the route KSE semantics and
// the exact tag-collision side directory.
class RouteLatestIndex {
 public:
  struct Change {
    std::string key;
    KSE kse = 0;
    bool remove = false;
    bool require_matching_kse = false;
    // Set by the route manager when the key was already present in an older
    // journal. This disambiguates an update from a new key sharing a tag
    // without storing a full-key directory in the Cuckoo read plane.
    bool key_exists = false;
  };

  // One attributable insertion failure (docs/
  // epoch_get_and_cuckoo_capacity_design.md section 6.2): the candidate
  // bucket pair b1/b2 of the key that could not be inserted. Both buckets
  // must be marked dirty, because the failure proves that the whole
  // candidate group cannot safely represent the key.
  struct InsertFailure {
    SlabKeyHash hash;
    uint64_t first_bucket = 0;
    uint64_t second_bucket = 0;
  };

  RouteLatestIndex(uint64_t hash_seed, uint64_t reserve_entries = 0);
  RouteLatestIndex() = default;
  RouteLatestIndex(const RouteLatestIndex&) = delete;
  RouteLatestIndex& operator=(const RouteLatestIndex&) = delete;

  // Create a writer-owned snapshot sharing all immutable table chunks with
  // this index.  Apply() on the returned object detaches only chunks that it
  // actually changes; the published index is never mutated in place.
  std::shared_ptr<RouteLatestIndex> Clone() const;

  SlabLookupResult Lookup(const Slice& key, const SlabKeyHash& hash) const;
  Status Apply(const std::vector<Change>& changes);
  // Same as above, but collects every attributable insertion failure instead
  // of stopping at the first one. Remaining changes are still applied after
  // a failure so the dirty marking covers exactly the keys that are missing.
  Status Apply(const std::vector<Change>& changes,
               std::vector<InsertFailure>* failures);
  uint64_t NumEntries() const { return core_.NumEntries(); }
  // Declared logical entry capacity of this table generation (the
  // reserve_entries value it was constructed with).
  uint64_t Capacity() const { return capacity_; }
  uint64_t bucket_count() const { return core_.bucket_count(); }
  // Candidate buckets b1 = FirstBucket(hash.low64),
  // b2 = AlternateBucket(b1, tag) (docs section 6.2).
  void CandidateBuckets(const SlabKeyHash& hash, uint64_t* b1,
                        uint64_t* b2) const;
  uint64_t EstimatedBytes() const;
  uint64_t SlotBytes() const { return core_.slot_count() * sizeof(uint32_t); }
  uint64_t SlotCount() const { return core_.slot_count(); }
  uint64_t StashEntries() const { return core_.StashEntries(); }
  bool HasCollisionTag(uint16_t tag) const;
  // True only for a key that is not the first representative of a collided
  // tag. The representative may retain the direct fast path; every later
  // colliding key must use the ordered fallback.
  bool IsNonRepresentativeCollision(const Slice& key,
                                    const SlabKeyHash& hash) const;

 private:
  using Core = Cuckoo32Core<RouteCuckooTraits>;

  uint16_t Tag(uint64_t high64) const;
  static uint32_t Pack(uint16_t tag, KSE kse) {
    return (static_cast<uint32_t>(tag) << 16) | static_cast<uint32_t>(kse);
  }
  static uint32_t Signature(const SlabKeyHash& hash);
  bool FindPayload(const SlabKeyHash& hash, uint16_t tag,
                   uint64_t* slot_index, bool* in_stash) const;

  uint64_t hash_seed_ = 0;
  uint64_t capacity_ = 0;
  Core core_;
  // Only tags that collide within this route use the exact side directory.
  // The directory is immutable after publication, so readers never race a
  // writer's unordered_map rehash. Normal entries remain exactly one uint32_t
  // payload (tag16 + KSE16).
  struct CollisionData {
    std::unordered_set<uint16_t> tags;
    std::unordered_map<std::string, KSE> entries;
    // One exact hash representative per non-colliding tag. This is tag-level
    // metadata, not per-key payload. It lets an incremental insert detect a
    // collision with a key published by an earlier flush.
    std::unordered_map<uint16_t, std::string> representatives;
  };
  std::shared_ptr<const CollisionData> collision_data_ =
      std::make_shared<const CollisionData>();
};

}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE

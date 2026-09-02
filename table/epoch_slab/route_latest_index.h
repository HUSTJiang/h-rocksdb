// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.

#pragma once

#include <atomic>
#include <array>
#include <cstdint>
#include <memory>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "rocksdb/slice.h"
#include "rocksdb/status.h"
#include "table/epoch_slab/slab_types.h"

namespace ROCKSDB_NAMESPACE {
namespace epoch {

// Mutable route-local latest-value dictionary. A normal slot is exactly one
// uint32_t: fingerprint16 + KSE16. Bucket position supplies additional hash
// identity without storing a full key/hash/file number per entry.
//
// Readers perform a fixed probe (two four-slot candidate buckets plus a
// bounded open-addressed overflow). Writers are serialized by the route
// publication gate and only detach the chunks they actually change; the
// published index is never mutated in place.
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
  uint64_t NumEntries() const { return entry_count_; }
  // Declared logical entry capacity of this table generation (the
  // reserve_entries value it was constructed with).
  uint64_t Capacity() const { return capacity_; }
  uint64_t bucket_count() const { return bucket_count_; }
  // Candidate buckets b1 = FirstBucket(hash.low64),
  // b2 = AlternateBucket(b1, tag) (docs section 6.2).
  void CandidateBuckets(const SlabKeyHash& hash, uint64_t* b1,
                        uint64_t* b2) const;
  uint64_t EstimatedBytes() const;
  uint64_t SlotBytes() const { return slot_count_ * sizeof(uint32_t); }
  uint64_t SlotCount() const { return slot_count_; }
  uint64_t StashEntries() const { return stash_entries_; }
  bool HasCollisionTag(uint16_t tag) const;
  // True only for a key that is not the first representative of a collided
  // tag. The representative may retain the direct fast path; every later
  // colliding key must use the ordered fallback.
  bool IsNonRepresentativeCollision(const Slice& key,
                                    const SlabKeyHash& hash) const;

 private:
  static constexpr uint32_t kSlotsPerBucket = 4;
  // Overflow is an open-addressed set, not a direct-mapped cell. A direct
  // mapped stash silently overwrites colliding signatures and creates false
  // negatives once a route grows beyond its initial bucket reservation.
  static constexpr uint32_t kStashSlots = 1024;
  static constexpr uint32_t kMaxRelocationBuckets = 512;
  static constexpr uint32_t kChunkSlots = 64;

  struct SlotChunk {
    std::array<uint32_t, kChunkSlots> values{};
  };
  struct StashChunk {
    std::array<uint64_t, kChunkSlots> values{};
  };

  // Three fixed radix levels address a chunk without copying a table-sized
  // pointer vector on every mutation.  A writer clones only the root, the
  // touched middle/leaf nodes, and the touched chunk; readers perform the
  // same bounded three-pointer walk for every slot load.
  template <class Chunk>
  struct DirectoryLeaf {
    std::array<std::shared_ptr<const Chunk>, 256> chunks{};
  };
  template <class Chunk>
  struct DirectoryMid {
    std::array<std::shared_ptr<const DirectoryLeaf<Chunk>>, 256> leaves{};
  };
  template <class Chunk>
  struct DirectoryRoot {
    std::array<std::shared_ptr<const DirectoryMid<Chunk>>, 256> mids{};
  };
  using SlotLeaf = DirectoryLeaf<SlotChunk>;
  using SlotMid = DirectoryMid<SlotChunk>;
  using SlotRoot = DirectoryRoot<SlotChunk>;
  using StashLeaf = DirectoryLeaf<StashChunk>;
  using StashMid = DirectoryMid<StashChunk>;
  using StashRoot = DirectoryRoot<StashChunk>;

  static KSE PayloadKse(uint32_t payload) {
    return static_cast<KSE>(payload & 0xffffu);
  }
  static uint16_t PayloadTag(uint32_t payload) {
    return static_cast<uint16_t>(payload >> 16);
  }
  static uint32_t Pack(uint16_t tag, KSE kse) {
    return (static_cast<uint32_t>(tag) << 16) | static_cast<uint32_t>(kse);
  }
  uint16_t Tag(uint64_t high64) const;
  uint64_t FirstBucket(uint64_t low64) const;
  uint64_t AlternateBucket(uint64_t bucket, uint16_t tag) const;
  uint64_t SlotIndex(uint64_t bucket, uint32_t offset) const {
    return bucket * kSlotsPerBucket + offset;
  }
  static uint32_t Signature(const SlabKeyHash& hash);
  static uint32_t StashIndex(uint32_t signature);

  uint32_t LoadSlot(uint64_t index) const;
  uint64_t LoadStash(uint32_t index) const;
  void StoreSlot(uint64_t index, uint32_t value);
  void StoreStash(uint32_t index, uint64_t value);
  void BeginMutation();
  void EndMutation();

  bool FindPayload(const SlabKeyHash& hash, uint16_t tag,
                   uint64_t* slot_index, bool* in_stash) const;
  bool InsertIntoBuckets(uint64_t first, uint64_t second, uint32_t payload);
  bool InsertPayload(const SlabKeyHash& hash, uint32_t payload,
                     uint64_t* out_first, uint64_t* out_second);
  static std::string HashKey(const SlabKeyHash& hash);
  static SlabKeyHash HashFromKey(const std::string& key);

  uint64_t hash_seed_ = 0;
  uint64_t capacity_ = 0;
  uint64_t bucket_count_ = 0;
  uint64_t slot_count_ = 0;
  // Immutable persistent chunk directories. Missing chunks represent zeroed
  // slots, so construction and mutation do not allocate/copy untouched table
  // capacity. The payload stored in each materialized slot remains uint32_t.
  std::shared_ptr<const SlotRoot> slot_root_;
  // Bounded open-addressed overflow. It stores only signature32+payload32;
  // no key or pointer is retained in the per-entry representation.
  std::shared_ptr<const StashRoot> stash_root_;
  uint64_t entry_count_ = 0;
  uint64_t stash_entries_ = 0;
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

  // Writer-only COW state. It contains only nodes/chunks touched by the
  // current delta; readers never inspect this state.
  std::shared_ptr<SlotRoot> mutable_slot_root_;
  std::unordered_map<uint32_t, std::shared_ptr<SlotMid>> mutable_slot_mids_;
  std::unordered_map<uint32_t, std::shared_ptr<SlotLeaf>> mutable_slot_leaves_;
  std::unordered_map<uint32_t, std::shared_ptr<SlotChunk>>
      mutable_slot_copies_;
  std::shared_ptr<StashRoot> mutable_stash_root_;
  std::unordered_map<uint32_t, std::shared_ptr<StashMid>> mutable_stash_mids_;
  std::unordered_map<uint32_t, std::shared_ptr<StashLeaf>>
      mutable_stash_leaves_;
  std::unordered_map<uint32_t, std::shared_ptr<StashChunk>>
      mutable_stash_copies_;
};

}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE

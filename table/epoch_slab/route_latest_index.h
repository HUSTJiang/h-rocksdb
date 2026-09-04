// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.

#pragma once

#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <set>
#include <string>
#include <unordered_map>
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

// The true collision identity of the route Cuckoo
// (docs/route_cuckoo_collision_and_shrink_design.md section 2). A reader
// probes exactly the two candidate buckets b1 = FirstBucket(hash.low64) and
// b2 = AlternateBucket(b1, tag), matching stored entries by the 16-bit tag
// alone. Two keys are therefore indistinguishable by the main table iff they
// share the tag AND the same *unordered* candidate bucket pair; a key whose
// first bucket is the other key's alternate bucket lands on the same pair
// (the alternate reflection is an involution). Same tag with a different
// normalized pair is not a collision: the two keys never share a probed
// bucket (an entry with tag t only ever lives inside its own pair).
struct CollisionGroupId {
  uint16_t tag = 0;
  uint64_t low_bucket = 0;   // min(b1, b2)
  uint64_t high_bucket = 0;  // max(b1, b2)

  bool operator==(const CollisionGroupId& other) const {
    return tag == other.tag && low_bucket == other.low_bucket &&
           high_bucket == other.high_bucket;
  }
  bool operator!=(const CollisionGroupId& other) const {
    return !(*this == other);
  }
  bool operator<(const CollisionGroupId& other) const {
    if (tag != other.tag) return tag < other.tag;
    if (low_bucket != other.low_bucket) return low_bucket < other.low_bucket;
    return high_bucket < other.high_bucket;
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
// the exact collision-group side directory.
//
// Collision handling (docs/route_cuckoo_collision_and_shrink_design.md
// sections 2-4): keys sharing a CollisionGroupId are moved out of the main
// table into the exact side directory keyed by (group, 128-bit key identity)
// -> KSE, so every member keeps a direct lookup. A group discovered
// incrementally whose pre-existing member's identity cannot be recovered
// from the 32-bit slot enters `pending_groups` instead: both of its buckets
// are published dirty, queries touching the pair fall back, and the next
// full build (grow / trust rebuild / sink shrink / recovery) recomputes all
// group ids from the canonical live-key image and resolves the group.
class RouteLatestIndex {
 public:
  struct Change {
    std::string key;
    KSE kse = 0;
    bool remove = false;
    bool require_matching_kse = false;
    // Unused since the collision-group rework: update-vs-new-key is decided
    // by the caller-supplied canonical-log liveness callback below.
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

  // Result of one group-aware probe. `kind` classifies the authority:
  //   kPhysical     - no side-directory group for this (tag, pair); the main
  //                   table is authoritative (hit or miss).
  //   kExactGroup   - the group is fully resolved; the side directory is
  //                   authoritative (hit or miss).
  //   kPendingGroup - the group was discovered incrementally and is not yet
  //                   built; `found` is always false and the caller must
  //                   take the route-local fallback.
  struct GroupProbe {
    enum class Kind : uint8_t { kPhysical = 0, kExactGroup = 1, kPendingGroup = 2 };
    Kind kind = Kind::kPhysical;
    bool found = false;
    KSE kse = 0;
  };

  // Optional context of one Apply batch.
  struct ApplyContext {
    // Collects every attributable insertion failure instead of stopping at
    // the first one. Remaining changes are still applied after a failure so
    // the dirty marking covers exactly the keys that are missing.
    std::vector<InsertFailure>* failures = nullptr;
    // Collects the CollisionGroupId of every collision group discovered
    // incrementally whose pre-existing member's identity is unknown. The
    // caller must publish the group's two buckets dirty
    // (PartiallyUntrusted) until a full build resolves the group.
    std::vector<CollisionGroupId>* pending_discovered = nullptr;
    // Canonical-key-log liveness: returns true and the key's latest live
    // KSE when the key is currently live in the route's canonical state.
    // Consulted only when a change is ambiguous (a physical tag-matching
    // entry sits in the key's candidate pair and no group exists), which is
    // a ~1/10^4 event; the implementation is expected to scan the canonical
    // image at most once per batch and memoize.
    const std::function<bool(const std::string& key, KSE* kse)>* is_live =
        nullptr;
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
  // Full-featured batch application; see ApplyContext. (The old
  // Apply(changes, failures*) overload was folded into ApplyContext.)
  Status Apply(const std::vector<Change>& changes, ApplyContext* ctx);
  uint64_t NumEntries() const { return core_.NumEntries(); }
  // Declared logical entry capacity of this table generation (the
  // reserve_entries value it was constructed with).
  uint64_t Capacity() const { return capacity_; }
  uint64_t bucket_count() const { return core_.bucket_count(); }
  // Candidate buckets b1 = FirstBucket(hash.low64),
  // b2 = AlternateBucket(b1, tag) (docs section 6.2).
  void CandidateBuckets(const SlabKeyHash& hash, uint64_t* b1,
                        uint64_t* b2) const;
  // CollisionGroupId of a key under this table generation.
  CollisionGroupId CollisionGroup(const SlabKeyHash& hash) const;
  uint64_t EstimatedBytes() const;
  uint64_t SlotBytes() const { return core_.slot_count() * sizeof(uint32_t); }
  uint64_t SlotCount() const { return core_.slot_count(); }
  uint64_t StashEntries() const { return core_.StashEntries(); }
  // Number of fully-resolved collision groups (exact side directory).
  uint64_t ExactGroupCount() const {
    return collision_data_->exact_groups.size();
  }
  // Number of collision groups discovered but not yet resolved.
  uint64_t PendingGroupCount() const {
    return collision_data_->pending_groups.size();
  }
  // Total live keys held in the exact side directory.
  uint64_t ExactGroupKeyCount() const {
    uint64_t count = 0;
    for (const auto& group : collision_data_->exact_groups) {
      count += group.second.size();
    }
    return count;
  }
  // Group-aware probe used by the read plane: one lookup that also
  // classifies which structure is authoritative (see GroupProbe).
  GroupProbe Probe(const SlabKeyHash& hash) const;
  // Probe() with the two candidate buckets precomputed by the caller (they
  // were already needed for the dirty-bitset check); avoids recomputing
  // the bucket addresses on the read hot path.
  GroupProbe Probe(const SlabKeyHash& hash, uint64_t b1, uint64_t b2) const;

 private:
  using Core = Cuckoo32Core<RouteCuckooTraits>;

  uint16_t Tag(uint64_t high64) const;
  static uint32_t Pack(uint16_t tag, KSE kse) {
    return (static_cast<uint32_t>(tag) << 16) | static_cast<uint32_t>(kse);
  }
  static uint32_t Signature(const SlabKeyHash& hash);
  bool FindPayload(const SlabKeyHash& hash, uint16_t tag,
                   uint64_t* slot_index, bool* in_stash) const;
  bool FindPayloadBuckets(const SlabKeyHash& hash, uint16_t tag, uint64_t b1,
                          uint64_t b2, uint64_t* slot_index,
                          bool* in_stash) const;
  // Scans the two candidate buckets for a physically stored entry with the
  // given tag. Stash entries are signature-addressed and therefore never
  // ambiguous; they are deliberately excluded.
  bool FindBucketTagEntry(const CollisionGroupId& group,
                          uint64_t* slot_index) const;
  // Scans the overflow stash for tag-matching entries. Returns the index of
  // the first one whose stored KSE is not in `owned_kses`, or -1 when every
  // tag-matching stash entry belongs to a known member (or there is none).
  int FindUnownedStashTagEntry(const CollisionGroupId& group,
                               const std::set<KSE>& owned_kses) const;

  // The side directory is immutable after publication (shared_ptr swap), so
  // readers never race a writer's map mutations. Normal entries remain
  // exactly one uint32_t payload (tag16 + KSE16).
  struct CollisionData {
    // Fully-resolved groups: every live member of the group is held here
    // with its latest KSE; no physical slot carries a group member.
    std::map<CollisionGroupId, std::map<std::string, KSE>> exact_groups;
    // Groups discovered incrementally whose pre-existing member's identity
    // is not recoverable. The physical member stays resident; the
    // discovering keys are not placed; both buckets are published dirty.
    std::set<CollisionGroupId> pending_groups;
  };
  std::shared_ptr<const CollisionData> collision_data_ =
      std::make_shared<const CollisionData>();

  uint64_t hash_seed_ = 0;
  uint64_t capacity_ = 0;
  Core core_;
};

}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE

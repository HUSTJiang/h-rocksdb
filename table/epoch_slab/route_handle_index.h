// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
// This source code is licensed under both the GPLv2 (found in the
// COPYING file in the root directory) and Apache 2.0 License
// (found in the LICENSE.Apache file in the root directory).
//
// Route-local key -> handle Cuckoo index (docs/handle_locator_design.md
// sections 4.4, 5.1 and 13.1).
//
// One slot is exactly one 24-bit entry: fingerprint16 + handle_code8, stored
// packed (3 bytes) by Cuckoo32Core<HandleCuckooTraits, 3>. A 4-slot bucket is
// 12 bytes, 4-byte aligned, zero padding. Bucket position supplies additional
// hash identity without storing a full key/hash/file number per entry.
//
// Readers perform a fixed probe (two four-slot candidate buckets plus a
// bounded open-addressed overflow). Writers are serialized by the route
// publication gate and only detach the chunks they actually change; the
// published index is never mutated in place.
//
// Storage, probing, relocation, stash and COW chunk publication are provided
// by the shared Cuckoo32Core; this wrapper adds the handle payload semantics
// and the exact collision-group side directory.
//
// Collision handling (design section 5.1): keys sharing a CollisionGroupId
// are moved out of the main table into the exact side directory keyed by
// (group, 128-bit key identity) -> handle, so every member keeps a direct
// lookup. A group discovered incrementally whose pre-existing member's
// identity cannot be recovered from the 24-bit slot enters `pending_groups`
// instead: both of its buckets are published dirty, queries touching the pair
// fall back, and the next full build (rebase / trust rebuild / recovery)
// recomputes all group ids from the canonical live-key image and resolves
// the group.

#pragma once

#include <cassert>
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
#include "table/epoch_slab/handle_types.h"
#include "table/epoch_slab/slab_types.h"

namespace ROCKSDB_NAMESPACE {
namespace epoch {

// Mutable route-local key -> handle dictionary. Normal entries remain
// exactly one 24-bit payload (fingerprint16 + handle_code8).
class RouteHandleIndex {
 public:
  struct Change {
    std::string key;
    Handle handle = kHandleNull;
    bool remove = false;
  };

  // One attributable insertion failure (design section 5.2, same contract as
  // the KSE route table): the candidate bucket pair b1/b2 of the key that
  // could not be inserted. Both buckets must be marked dirty, because the
  // failure proves that the whole candidate group cannot safely represent
  // the key.
  struct InsertFailure {
    SlabKeyHash hash;
    uint64_t first_bucket = 0;
    uint64_t second_bucket = 0;
  };

  // Result of one group-aware probe. `kind` classifies the authority:
  //   kPhysical     - no side-directory group for this (fingerprint, pair);
  //                   the main table is authoritative (hit or miss).
  //   kExactGroup   - the group is fully resolved; the side directory is
  //                   authoritative (hit or miss).
  //   kPendingGroup - the group was discovered incrementally and is not yet
  //                   built; `found` is always false and the caller must
  //                   take the route-local fallback.
  struct GroupProbe {
    enum class Kind : uint8_t { kPhysical = 0, kExactGroup = 1, kPendingGroup = 2 };
    Kind kind = Kind::kPhysical;
    bool found = false;
    Handle handle = kHandleNull;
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
    // handle when the key is currently live in the route's canonical state.
    // Consulted only when a change is ambiguous (a physical
    // fingerprint-matching entry sits in the key's candidate pair and no
    // group exists), which is a rare event; the implementation is expected
    // to scan the canonical image at most once per batch and memoize.
    const std::function<bool(const std::string& key, Handle* handle)>* is_live =
        nullptr;
  };

  RouteHandleIndex(uint64_t hash_seed, uint64_t reserve_entries = 0);
  RouteHandleIndex() = default;
  RouteHandleIndex(const RouteHandleIndex&) = delete;
  RouteHandleIndex& operator=(const RouteHandleIndex&) = delete;

  // Create a writer-owned snapshot sharing all immutable table chunks with
  // this index. Apply() on the returned object detaches only chunks that it
  // actually changes; the published index is never mutated in place.
  std::shared_ptr<RouteHandleIndex> Clone() const;

  // Group-aware lookup (alias of Probe; kept for call-site symmetry with
  // the KSE route table).
  GroupProbe Lookup(const Slice& key, const SlabKeyHash& hash) const;
  // Spec probe API (design section 13.1): classifies exact/candidate/miss
  // authority for the handle read path.
  HandleProbe ProbeHandle(const SlabKeyHash& hash) const;
  HandleProbe ProbeHandle(const SlabKeyHash& hash, uint64_t b1,
                          uint64_t b2) const;
  Status Apply(const std::vector<Change>& changes);
  // Full-featured batch application; see ApplyContext. Upserts and removes
  // may share one batch: an upsert-then-remove of the same key deletes
  // exactly the entry the batch placed (the implementation tracks in-batch
  // placements alongside the canonical log for ownership).
  Status Apply(const std::vector<Change>& changes, ApplyContext* ctx);
  uint64_t NumEntries() const { return core_.NumEntries(); }
  // Declared logical entry capacity of this table generation (the
  // reserve_entries value it was constructed with).
  uint64_t Capacity() const { return capacity_; }
  uint64_t bucket_count() const { return core_.bucket_count(); }
  // Candidate buckets b1 = FirstBucket(hash.low64),
  // b2 = AlternateBucket(b1, fingerprint).
  void CandidateBuckets(const SlabKeyHash& hash, uint64_t* b1,
                        uint64_t* b2) const;
  // CollisionGroupId of a key under this table generation.
  CollisionGroupId CollisionGroup(const SlabKeyHash& hash) const;
  uint64_t EstimatedBytes() const;
  // Main-table slot bytes: 3 bytes per slot (24-bit packed entries).
  uint64_t SlotBytes() const { return core_.slot_count() * kHandleEntryBytes; }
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

  static constexpr uint32_t kHandleEntryBytes = 3;

 private:
  using Core = Cuckoo32Core<HandleCuckooTraits, kHandleEntryBytes>;

  uint16_t Fingerprint(uint64_t high64) const;
  static uint32_t Pack(uint16_t fingerprint, Handle handle) {
    // Handle 0 is never stored (null); the wire code is handle + 1 so the
    // all-zero slot keeps meaning "empty".
    assert(handle != kHandleNull && handle <= kHandleMax);
    return HandleCuckooTraits::Pack(fingerprint, EncodeHandleCode(handle));
  }
  static Handle UnpackHandle(uint32_t entry) {
    return DecodeHandleCode(HandleCuckooTraits::CodeOf(entry));
  }
  static uint32_t Signature(const SlabKeyHash& hash);
  bool FindPayload(const SlabKeyHash& hash, uint16_t fingerprint,
                   uint64_t* slot_index, bool* in_stash) const;
  bool FindPayloadBuckets(const SlabKeyHash& hash, uint16_t fingerprint,
                          uint64_t b1, uint64_t b2, uint64_t* slot_index,
                          bool* in_stash) const;
  // Scans the two candidate buckets for a physically stored entry with the
  // given fingerprint. Stash entries are signature-addressed and therefore
  // never ambiguous; they are deliberately excluded.
  bool FindBucketFingerprintEntry(const CollisionGroupId& group,
                                  uint64_t* slot_index) const;
  // Scans the overflow stash for fingerprint-matching entries. Returns the
  // index of the first one whose stored handle is not in `owned_handles`, or
  // -1 when every matching stash entry belongs to a known member (or there
  // is none).
  int FindUnownedStashFingerprintEntry(
      const CollisionGroupId& group,
      const std::set<Handle>& owned_handles) const;

  // The side directory is immutable after publication (shared_ptr swap), so
  // readers never race a writer's map mutations. Normal entries remain
  // exactly one 24-bit payload (fingerprint16 + handle_code8).
  struct CollisionData {
    // Fully-resolved groups: every live member of the group is held here
    // with its latest handle; no physical slot carries a group member.
    std::map<CollisionGroupId, std::map<std::string, Handle>> exact_groups;
    // Groups discovered incrementally whose pre-existing member's identity
    // is not recoverable. The physical member stays resident; the
    // discovering keys are not placed; both buckets are published dirty.
    std::set<CollisionGroupId> pending_groups;
  };
  std::shared_ptr<const CollisionData> collision_data_ =
      std::make_shared<const CollisionData>();
  // Inline cache of !pending_groups.empty() || !exact_groups.empty(),
  // maintained at every publication point. The read hot path tests this
  // single byte instead of chasing the side-directory heap object.
  bool has_collision_groups_ = false;

  uint64_t hash_seed_ = 0;
  uint64_t capacity_ = 0;
  Core core_;
};

}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE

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
// by the shared Cuckoo32Core; this wrapper adds the handle payload semantics.
//
// Write semantics (D-004 simple model):
//   upsert - blind newest-wins replace: a fingerprint-matching entry in the
//            candidate pair is overwritten unconditionally (a true 2^-30
//            collision resolves to the newest writer; the SST-level full-key
//            check keeps reads correct via fallback). Otherwise the key is
//            inserted; a physically full pair reports an InsertFailure whose
//            two buckets the caller must publish dirty.
//   remove - tombstone seal (D-003): a fingerprint-matching entry is
//            overwritten with the marker payload (fp, code 1); keys with no
//            entry are skipped (no marker is inserted for an absent key).
//            A remove naming a non-null handle seals only the entry carrying
//            that handle (precise (fp, h) delete, sink merge pass).
//            Markers are never deleted by sink/shift paths; a later upsert
//            overwrites them and merge reseal drops them with the tombstone.
// There is no exact/pending side directory, no per-key liveness callback,
// and no per-pair dirt beyond insertion failures: every probe is answered
// from the physical table alone.

#pragma once

#include <cassert>
#include <cstdint>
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

  // A compact Cuckoo evidence entry.  Placement and stash identity are
  // derived only from the 5B side-block identity; full user keys are not
  // required for resident re-layout or a unique fresh-build candidate.
  struct CompactChange {
    uint16_t fingerprint = 0;
    uint16_t aux = 0;
    Handle handle = kHandleNull;
  };

  // One attributable insertion failure (design section 5.2, same contract as
  // the route Cuckoo table): the candidate bucket pair b1/b2 of the key that
  // could not be inserted. Both buckets must be marked dirty, because the
  // failure proves that the whole candidate group cannot safely represent
  // the key.
  struct InsertFailure {
    uint64_t first_bucket = 0;
    uint64_t second_bucket = 0;
  };

  // Result of one physical probe. The main table is always authoritative:
  // a fingerprint hit is a candidate (the SST-level full-key check decides,
  // markers included) and a miss is a clean miss.
  struct GroupProbe {
    bool found = false;
    // Stored handle; kHandleNull when the hit entry is a tombstone marker.
    Handle handle = kHandleNull;
  };

  // Optional context of one Apply batch.
  struct ApplyContext {
    // The caller already collapsed repeated compact identities (the projection
    // builders do this while walking side sections). Skipping the internal
    // identity map removes one hash container per key from the flush/rebuild
    // commit path.
    bool identities_unique = false;
    // Collects every attributable insertion failure instead of stopping at
    // the first one. Remaining changes are still applied after a failure so
    // the dirty marking covers exactly the keys that are missing.
    std::vector<InsertFailure>* failures = nullptr;
  };

  RouteHandleIndex(uint64_t hash_seed, uint64_t reserve_entries = 0);
  RouteHandleIndex() = default;
  RouteHandleIndex(const RouteHandleIndex&) = delete;
  RouteHandleIndex& operator=(const RouteHandleIndex&) = delete;

  // Create a writer-owned snapshot sharing all immutable table chunks with
  // this index. Apply() on the returned object detaches only chunks that it
  // actually changes; the published index is never mutated in place.
  std::shared_ptr<RouteHandleIndex> Clone() const;

  // Spec probe API (design section 13.1): classifies candidate/miss
  // authority for the handle read path. A tombstone-marker hit reports
  // kUntrusted so the caller falls back to the SST-level arbitration.
  HandleProbe ProbeHandle(const SlabKeyHash& hash) const;
  HandleProbe ProbeHandle(const SlabKeyHash& hash, uint64_t b1,
                          uint64_t b2) const;
  Status Apply(const std::vector<Change>& changes);
  // Applies the first `limit` changes only (the builder admits what the free
  // tier can hold and marks the remainder dirty itself), so callers never
  // copy a prefix into a scratch vector.
  Status ApplyCompact(const std::vector<CompactChange>& changes,
                      ApplyContext* ctx = nullptr,
                      size_t limit = static_cast<size_t>(-1));
  // Full-featured batch application; see ApplyContext. Upserts and removes
  // may share one batch: upserts of the same key collapse to the last
  // version, removes are applied in order, and an upsert-then-remove of the
  // same key seals exactly the entry the batch placed (the replace lands
  // first, the marker second). A remove with a null handle seals blindly;
  // a remove naming a handle seals only the entry carrying that handle.
  Status Apply(const std::vector<Change>& changes, ApplyContext* ctx);
  // Live (non-marker) entries: NumEntries() - MarkerSlots() == O(live
  // non-bottom keys). Markers are cuckoo-level tombstones (D-003): they
  // occupy slots until a rebuild drops them, exactly like LSM tombstones
  // occupy SST space until compaction. This counter keeps the logical size
  // honest without scanning.
  uint64_t MarkerSlots() const { return marker_slots_; }
  // Incremental sink retire: for every compact identity (fingerprint, aux)
  // sealed by a consumed bottom-entering input file, probe only that
  // identity's candidate bucket pair (and stash cell) and retire the resident
  // entry when its locator handle is one of `retired`. The handle recorded in
  // the side block is a per-file witness, not necessarily the handle the
  // resident entry carries (a scatter output may collapse several consumed
  // handles onto one file), so the caller-supplied retired set is the
  // authority. There is no bucket/slot sweep, no per-key reverse lookup and
  // no SST rescan. Returns the number of retired slots. Never fails; an empty
  // set (or a zero-capacity table) retires nothing.
  //
  // A retired bucket slot is sealed with a D-003 marker rather than zeroed.
  // A bucket slot matches on the 16-bit fingerprint only, so one slot can
  // serve several distinct identities; the handle proves that the slot's
  // newest writer was re-homed to bottom, not that the identity whose record
  // arrived later is that writer. Zeroing would authorize a clean miss for an
  // aliased identity whose newest record still lives in a non-bottom file
  // (observed false negative). The marker forces the route-local fallback for
  // the whole fingerprint class, which is correct for the re-homed identity
  // and for every alias. Stash cells carry the exact 32-bit signature, so
  // there the entry is removed outright.
  uint64_t RemoveCompactHandles(const std::vector<CompactChange>& handles,
                                const std::set<Handle>& retired);
  // Handle-retire remap (docs/epoch_simple_unified_design.md section 9):
  // for every record identity, if its resident entry carries a handle in
  // `consumed`, overwrite the entry's handle with the record's handle in
  // place (fingerprint preserved). Never inserts, relocates, marks dirty or
  // sweeps buckets: an identity with no resident entry, or whose resident
  // entry was already re-homed by a concurrent flush (handle not consumed),
  // is skipped. Returns the number of rewritten slots.
  uint64_t RemapCompactHandles(const std::vector<CompactChange>& records,
                               const std::set<Handle>& consumed);
  uint64_t NumEntries() const { return core_.NumEntries(); }
  // Declared logical entry capacity of this table generation (the
  // reserve_entries value it was constructed with).
  uint64_t Capacity() const { return capacity_; }
  uint64_t bucket_count() const { return core_.bucket_count(); }
  // Candidate buckets b1 = FirstBucket(MixHint(aux + salt')) (D-001: aux-derived
  // so the bucket position carries identity and a 5B side block (fp + aux)
  // rebuilds placement under any bucket count), b2 = AlternateBucket(b1,
  // fingerprint).
  void CandidateBuckets(const SlabKeyHash& hash, uint64_t* b1,
                        uint64_t* b2) const;
  // Candidate buckets for a (fingerprint, aux) pair under an explicit bucket
  // count, without a resident index (side-block sealing / recovery when the
  // route table is not funded). Bit-identical to CandidateBuckets on a table
  // of this size (same FastRange64/MixHint formulas as Cuckoo32Core); a zero
  // bucket count yields (0, 0).
  static void CandidateBucketsFor(uint64_t bucket_count, uint16_t fingerprint,
                                   uint16_t aux, uint64_t* b1, uint64_t* b2);
  // Main-table slot bytes: 3 bytes per slot (24-bit packed entries).
  uint64_t SlotBytes() const { return core_.slot_count() * kHandleEntryBytes; }
  uint64_t SlotCount() const { return core_.slot_count(); }
  // Physical probe used by the read plane: one lookup against the main
  // table, which is always authoritative (see GroupProbe).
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
    assert(handle != kHandleNull && handle <= kHandleMax);
    return HandleCuckooTraits::Pack(fingerprint, EncodeHandleCode(handle));
  }
  // Tombstone-seal payload (D-003): fingerprint + marker code 1. Unpacks to
  // kHandleNull via DecodeHandleCode, so readers see a null handle.
  static uint32_t MarkerPayload(uint16_t fingerprint) {
    return HandleCuckooTraits::Pack(
        fingerprint, static_cast<uint8_t>(kHandleCodeMarker));
  }
  static bool IsMarkerPayload(uint32_t entry) {
    return entry != 0 &&
           HandleCuckooTraits::CodeOf(entry) ==
               static_cast<uint8_t>(kHandleCodeMarker);
  }
  static Handle UnpackHandle(uint32_t entry) {
    return DecodeHandleCode(HandleCuckooTraits::CodeOf(entry));
  }
  static uint32_t Signature(const SlabKeyHash& hash);
  static uint32_t CompactSignature(uint16_t fingerprint, uint16_t aux);
  bool FindPayload(const SlabKeyHash& hash, uint16_t fingerprint,
                   uint64_t* slot_index, bool* in_stash) const;
  bool FindPayloadBuckets(const SlabKeyHash& hash, uint16_t fingerprint,
                          uint64_t b1, uint64_t b2, uint64_t* slot_index,
                          bool* in_stash) const;

  uint64_t hash_seed_ = 0;
  uint64_t capacity_ = 0;
  uint64_t marker_slots_ = 0;
  Core core_;
};

}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE

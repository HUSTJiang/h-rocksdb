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
//            candidate pair is overwritten unconditionally. Under D-001'
//            placement that entry is this identity's own representative (or a
//            benign same-class duplicate), so the replace is an upsert.
//            Otherwise the key is inserted; a physically full pair reports an
//            InsertFailure whose two buckets the caller must publish dirty.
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

// Fingerprint match of a 24-bit entry: bits [23:8]. These helpers live in
// the header so the read hot path (Get -> ProbeHandle) compiles into a
// single inlined probe.
inline uint32_t FingerprintMatchBits(uint16_t fingerprint) {
  return static_cast<uint32_t>(fingerprint) << 8;
}
inline constexpr uint32_t kFingerprintMatchMask = 0xffff00u;

// D-001': the pair is a reflection orbit of an identity-derived canonical
// bucket about an even fingerprint-derived pivot (Cuckoo32Core). The orbit
// ordinal is the aux value itself (reduced modulo half the bucket count), so
// when the table has more than 65536 pairs distinct aux values under one
// fingerprint always select disjoint orbits and can never share a bucket
// pair. The pivot consumes the fingerprint; one fingerprint fixes it, so two
// identities sharing the 16-bit tag still get disjoint orbits whenever their
// ordinals differ. Smaller tables may collide ordinals; that collision is a
// benign full-key collision class only because the builders materialize the
// newest record per placement class (first-wins on the same orbit).
inline uint64_t BucketInputFromAux(uint16_t aux) {
  return static_cast<uint64_t>(aux);
}

// Placement class of one compact identity under a table with `bucket_count`
// buckets: the 16-bit tag plus the reflection-orbit ordinal. Two identities
// with the same class share the candidate pair and are indistinguishable to
// the 24-bit slot, so builders keep only the newest record per class and a
// probe of either identity resolves through the class's newest file (the
// SST-level full-key check separates the keys). When the table has more than
// 65536 pairs the ordinal is the full aux, so distinct aux values under one
// fingerprint always land in distinct classes.
inline uint32_t CompactClassKey(uint64_t bucket_count, uint16_t fingerprint,
                                uint16_t aux) {
  const uint64_t half = bucket_count / 2;
  const uint64_t ordinal =
      half == 0 ? 0 : static_cast<uint64_t>(aux) % half;
  return (static_cast<uint32_t>(fingerprint) << 16) |
         static_cast<uint32_t>(ordinal & 0xffffu);
}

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
    // The two candidate buckets carry more than one entry of this 16-bit tag
    // group. Under D-001' placement, distinct aux values within one
    // fingerprint select disjoint reflection orbits, so this can only be a
    // duplicate of the same compact identity (a benign full-key collision
    // class). The slot payload still has no aux bits, so no single handle can
    // be attributed: callers must treat the answer as untrusted and fall back
    // (see FindUniqueInBuckets).
    bool ambiguous = false;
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
  RouteHandleIndex();
  ~RouteHandleIndex();
  RouteHandleIndex(const RouteHandleIndex&) = delete;
  RouteHandleIndex& operator=(const RouteHandleIndex&) = delete;

  // Debug-only live-object counter (env-gated memory attribution).
  static uint64_t DebugLiveInstances();

  // Create a writer-owned snapshot sharing all immutable table chunks with
  // this index. Apply() on the returned object detaches only chunks that it
  // actually changes; the published index is never mutated in place.
  std::shared_ptr<RouteHandleIndex> Clone() const;

  // Spec probe API (design section 13.1): classifies candidate/miss
  // authority for the handle read path. A tombstone-marker hit reports
  // kUntrusted so the caller falls back to the SST-level arbitration.
  HandleProbe ProbeHandle(const SlabKeyHash& hash) const;
  HandleProbe ProbeHandle(const SlabKeyHash& hash, uint64_t b1,
                          uint64_t b2) const {
    const GroupProbe probe = Probe(hash, b1, b2);
    HandleProbe out;
    if (probe.ambiguous) {
      // Duplicate entries of one compact identity class (the only same-tag
      // pair sharing left under D-001' placement). The stored payload has no
      // aux bits, so the returned handle cannot be attributed to the probed
      // key: the caller must fall back to the route-local walk.
      out.kind = HandleProbe::Kind::kUntrusted;
      return out;
    }
    if (!probe.found) {
      out.kind = HandleProbe::Kind::kCleanMiss;
      return out;
    }
    if (probe.handle == kHandleNull) {
      // Tombstone marker (D-003): the slot is sealed deleted. The SST-level
      // full-key check arbitrates the delete, so the caller must fall back.
      out.kind = HandleProbe::Kind::kUntrusted;
      return out;
    }
    // A bare fingerprint hit without group authority: the SST-level
    // full-key check decides (design section 13.1).
    out.kind = HandleProbe::Kind::kCandidate;
    out.handle = probe.handle;
    return out;
  }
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
  // Under D-001' placement the slot can only be probed by its own compact
  // identity class (distinct aux values under one fingerprint sit in disjoint
  // reflection orbits); the handle proves that the class's newest writer was
  // re-homed to bottom, but a later record of the same class may still live in
  // a non-bottom file. Zeroing would authorize a clean miss for that class.
  // The marker forces the route-local fallback for the class. Stash cells
  // carry the exact 32-bit signature, so there the entry is removed outright.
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
  // Candidate buckets (D-001'): b1 = the canonical bucket of the identity's
  // reflection orbit, b2 = AlternateBucket(b1, fingerprint). The aux stream
  // carries the orbit ordinal, the fingerprint fixes the even pivot, so a 5B
  // side block (fp + aux) rebuilds placement under any bucket count.
  void CandidateBuckets(const SlabKeyHash& hash, uint64_t* b1,
                        uint64_t* b2) const {
    const uint16_t fp = Fingerprint(hash.high64);
    const uint16_t aux = HandleAuxBits(hash.high64);
    core_.CandidateBuckets(BucketInputFromAux(aux), fp, b1, b2);
  }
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
  GroupProbe Probe(const SlabKeyHash& hash, uint64_t b1, uint64_t b2) const {
    const uint16_t fingerprint = Fingerprint(hash.high64);
    GroupProbe probe;
    uint64_t index = 0;
    uint32_t payload = 0;
    bool in_stash = false;
    bool ambiguous = false;
    // The bucket probe already holds the matched 24-bit entry in registers;
    // do not walk the chunk directory a second time (LoadSlot) just to
    // re-read it. The probe only answers when the tag group is unambiguous:
    // two identities can share the 16-bit fingerprint, and the stored slot
    // cannot tell them apart, so resolving one arbitrary handle would point
    // the read at the wrong file.
    if (!FindPayloadBucketsUnique(hash, fingerprint, b1, b2, &index, &in_stash,
                                  &payload, &ambiguous)) {
      probe.ambiguous = ambiguous;
      return probe;
    }
    if (in_stash) {
      payload = static_cast<uint32_t>(
          core_.LoadStash(static_cast<uint32_t>(index)));
    }
    probe.found = true;
    probe.handle = UnpackHandle(payload);
    return probe;
  }

  static constexpr uint32_t kHandleEntryBytes = 3;

 private:
  using Core = Cuckoo32Core<HandleCuckooTraits, kHandleEntryBytes>;

  uint16_t Fingerprint(uint64_t high64) const {
    // Zero represents an empty slot. Folding it to one retains a full aligned
    // 16-bit field while avoiding a separate occupancy bitmap.
    return HandleFingerprint(high64);
  }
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
  static uint32_t Signature(const SlabKeyHash& hash) {
    return CompactSignature(HandleFingerprint(hash.high64),
                            HandleAuxBits(hash.high64));
  }
  static uint32_t CompactSignature(uint16_t fingerprint, uint16_t aux) {
    // The stash is part of the persisted Cuckoo evidence and therefore may
    // not depend on hash bits absent from Point5B. Mix the complete compact
    // identity into a non-zero signature used consistently by online probes,
    // fresh builds, and resident re-layout.
    uint32_t x = (static_cast<uint32_t>(fingerprint) << 16) | aux;
    x ^= x >> 16;
    x *= 0x7feb352du;
    x ^= x >> 15;
    x *= 0x846ca68bu;
    x ^= x >> 16;
    return x == 0 ? 1 : x;
  }
  bool FindPayload(const SlabKeyHash& hash, uint16_t fingerprint,
                   uint64_t* slot_index, bool* in_stash) const;
  bool FindPayloadBuckets(const SlabKeyHash& hash, uint16_t fingerprint,
                          uint64_t b1, uint64_t b2, uint64_t* slot_index,
                          bool* in_stash,
                          uint32_t* matched_entry = nullptr) const {
    const uint32_t signature =
        core_.StashEntries() != 0 ? Signature(hash) : 0;
    return core_.FindBuckets(FingerprintMatchBits(fingerprint),
                             kFingerprintMatchMask, signature, b1, b2,
                             slot_index, in_stash, matched_entry);
  }
  bool FindPayloadBucketsUnique(const SlabKeyHash& hash, uint16_t fingerprint,
                                uint64_t b1, uint64_t b2, uint64_t* slot_index,
                                bool* in_stash, uint32_t* matched_entry,
                                bool* ambiguous) const {
    const uint32_t signature =
        core_.StashEntries() != 0 ? Signature(hash) : 0;
    return core_.FindUniqueInBuckets(FingerprintMatchBits(fingerprint),
                                     kFingerprintMatchMask, signature, b1, b2,
                                     slot_index, in_stash, matched_entry,
                                     ambiguous);
  }

  uint64_t hash_seed_ = 0;
  uint64_t capacity_ = 0;
  uint64_t marker_slots_ = 0;
  Core core_;
};

}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE

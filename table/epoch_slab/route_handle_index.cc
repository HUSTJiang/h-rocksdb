// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.

#include "table/epoch_slab/route_handle_index.h"

#include <algorithm>
#include <array>
#include <cassert>
#include <cstring>
#include <unordered_set>

namespace ROCKSDB_NAMESPACE {
namespace epoch {

namespace {
std::string HashKeyOf(const SlabKeyHash& hash) {
  std::string key(sizeof(hash.low64) + sizeof(hash.high64), '\0');
  std::memcpy(key.data(), &hash.low64, sizeof(hash.low64));
  std::memcpy(key.data() + sizeof(hash.low64), &hash.high64,
              sizeof(hash.high64));
  return key;
}

// Fingerprint match of a 24-bit entry: bits [23:8].
uint32_t FingerprintMatchBits(uint16_t fingerprint) {
  return static_cast<uint32_t>(fingerprint) << 8;
}
constexpr uint32_t kFingerprintMatchMask = 0xffff00u;

// D-001: the first-bucket input derives from the aux bits alone, never from
// the fingerprint or hash.low64. The bucket position therefore carries
// identity (index-beta structure): identity is 32 bits (fp16 + aux16) while
// the slot keeps only the 16-bit tag, and a 5B side block (fp + aux + code)
// rebuilds placement under any bucket count. b2 keeps the
// fingerprint-driven alternate reflection. The salt keeps the b1 stream
// independent of the alternate-bucket pivot stream (which mixes the bare
// fingerprint); without it pivot == b1 and every pair would degenerate to
// (b1, 0). It must differ from any salt mixed with the bare fingerprint so
// the two streams stay decorrelated.
constexpr uint64_t kRouteBucketAuxSalt = 0x9E3779B97F4A7C15ULL;
inline uint64_t BucketInputFromAux(uint16_t aux) {
  return CuckooMixHint(static_cast<uint64_t>(aux) + kRouteBucketAuxSalt);
}
// Minimum bucket count (D-001 identity floor): identity strength is
// 16 + log2(B) bits, so B >= 8192 locks a 29-bit floor that no later change
// may silently lower (buckets only grow with load from here).
constexpr uint64_t kRouteBucketCountFloor = 8192;
constexpr uint64_t kRouteReserveForBucketFloor =
    (kRouteBucketCountFloor * 36) / 10;
}  // namespace

RouteHandleIndex::RouteHandleIndex(uint64_t hash_seed,
                                   uint64_t reserve_entries)
    : hash_seed_(hash_seed),
      capacity_(std::max<uint64_t>(reserve_entries,
                                   kRouteReserveForBucketFloor)),
      core_(capacity_) {}

std::shared_ptr<RouteHandleIndex> RouteHandleIndex::Clone() const {
  auto result = std::make_shared<RouteHandleIndex>();
  result->hash_seed_ = hash_seed_;
  result->capacity_ = capacity_;
  result->marker_slots_ = marker_slots_;
  result->core_.CopyStateFrom(core_);
  return result;
}

void RouteHandleIndex::CandidateBuckets(const SlabKeyHash& hash, uint64_t* b1,
                                         uint64_t* b2) const {
  const uint16_t fp = Fingerprint(hash.high64);
  const uint16_t aux = HandleAuxBits(hash.high64);
  core_.CandidateBuckets(BucketInputFromAux(aux), fp, b1, b2);
}

// Static twin of CandidateBuckets for seal/recovery paths without a resident
// table: the formulas mirror Cuckoo32Core::FirstBucket/AlternateBucket
// exactly (route_handle_index_test locks the equivalence).
void RouteHandleIndex::CandidateBucketsFor(uint64_t bucket_count,
                                           uint16_t fingerprint, uint16_t aux,
                                           uint64_t* b1, uint64_t* b2) {
  if (bucket_count == 0) {
    *b1 = 0;
    *b2 = 0;
    return;
  }
  const uint64_t first =
      CuckooFastRange64(BucketInputFromAux(aux), bucket_count);
  const uint64_t pivot =
      CuckooFastRange64(CuckooMixHint(fingerprint), bucket_count);
  *b1 = first;
  *b2 = pivot >= first ? pivot - first : pivot + bucket_count - first;
}

uint16_t RouteHandleIndex::Fingerprint(uint64_t high64) const {
  // Zero represents an empty slot. Folding it to one retains a full aligned
  // 16-bit field while avoiding a separate occupancy bitmap.
  return HandleFingerprint(high64);
}

uint32_t RouteHandleIndex::Signature(const SlabKeyHash& hash) {
  return CompactSignature(HandleFingerprint(hash.high64),
                          HandleAuxBits(hash.high64));
}

uint32_t RouteHandleIndex::CompactSignature(uint16_t fingerprint,
                                            uint16_t aux) {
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

bool RouteHandleIndex::FindPayload(const SlabKeyHash& hash,
                                   uint16_t fingerprint, uint64_t* slot_index,
                                   bool* in_stash) const {
  // The stash signature is only consumed by the (bounded) overflow probe;
  // skipping the mix on the common empty-stash table is semantics-free.
  const uint32_t signature =
      core_.StashEntries() != 0 ? Signature(hash) : 0;
  return core_.Find(BucketInputFromAux(HandleAuxBits(hash.high64)),
                    fingerprint, FingerprintMatchBits(fingerprint),
                    kFingerprintMatchMask, signature, slot_index,
                    in_stash);
}

bool RouteHandleIndex::FindPayloadBuckets(const SlabKeyHash& hash,
                                          uint16_t fingerprint, uint64_t b1,
                                          uint64_t b2, uint64_t* slot_index,
                                          bool* in_stash) const {
  const uint32_t signature =
      core_.StashEntries() != 0 ? Signature(hash) : 0;
  return core_.FindBuckets(FingerprintMatchBits(fingerprint),
                           kFingerprintMatchMask, signature, b1, b2,
                           slot_index, in_stash);
}

HandleProbe RouteHandleIndex::ProbeHandle(const SlabKeyHash& hash) const {
  uint64_t b1 = 0;
  uint64_t b2 = 0;
  CandidateBuckets(hash, &b1, &b2);
  return ProbeHandle(hash, b1, b2);
}

HandleProbe RouteHandleIndex::ProbeHandle(const SlabKeyHash& hash, uint64_t b1,
                                          uint64_t b2) const {
  const GroupProbe probe = Probe(hash, b1, b2);
  HandleProbe out;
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

RouteHandleIndex::GroupProbe RouteHandleIndex::Probe(
    const SlabKeyHash& hash) const {
  uint64_t b1 = 0;
  uint64_t b2 = 0;
  CandidateBuckets(hash, &b1, &b2);
  return Probe(hash, b1, b2);
}

RouteHandleIndex::GroupProbe RouteHandleIndex::Probe(
    const SlabKeyHash& hash, uint64_t b1, uint64_t b2) const {
  const uint16_t fingerprint = Fingerprint(hash.high64);
  GroupProbe probe;
  uint64_t index = 0;
  bool in_stash = false;
  if (!FindPayloadBuckets(hash, fingerprint, b1, b2, &index, &in_stash)) {
    return probe;
  }
  const uint32_t payload =
      in_stash
          ? static_cast<uint32_t>(core_.LoadStash(static_cast<uint32_t>(index)))
          : core_.LoadSlot(index);
  probe.found = true;
  probe.handle = UnpackHandle(payload);
  return probe;
}

Status RouteHandleIndex::Apply(const std::vector<Change>& changes) {
  ApplyContext ctx;
  return Apply(changes, &ctx);
}

Status RouteHandleIndex::ApplyCompact(
    const std::vector<CompactChange>& changes, ApplyContext* ctx,
    size_t limit) {
  ApplyContext local_ctx;
  if (ctx == nullptr) ctx = &local_ctx;
  if (changes.empty() || limit == 0) return Status::OK();
  if (core_.bucket_count() == 0) {
    return Status::InvalidArgument(
        "route handle index: zero-capacity compact update");
  }
  const size_t count = std::min(limit, changes.size());
  for (size_t i = 0; i < count; ++i) {
    const auto& change = changes[i];
    if (change.fingerprint == 0 || change.handle == kHandleNull ||
        change.handle > kHandleMax) {
      return Status::InvalidArgument(
          "route handle index: invalid compact change");
    }
  }

  core_.BeginMutation();
  struct MutationGuard {
    Core* core;
    ~MutationGuard() { core->EndMutation(); }
  } mutation_guard{&core_};

  // The input is Version ordered. Repeated compact identities denote the
  // same physical Cuckoo evidence class, so the first (newest) record wins.
  // Full-key collisions are intentionally handled by candidate validation and
  // route-local fallback; no resident collision table is maintained. Callers
  // that already collapsed identities (the projection builders) skip this map
  // entirely (docs 7.5.2 F1).
  const bool dedup_identities = ctx == nullptr || !ctx->identities_unique;
  std::unordered_map<uint32_t, bool> seen;
  if (dedup_identities) {
    seen.reserve(count * 2 + 1);
  }
  for (size_t change_index = 0; change_index < count; ++change_index) {
    const auto& change = changes[change_index];
    if (dedup_identities) {
      const uint32_t identity =
          (static_cast<uint32_t>(change.fingerprint) << 16) | change.aux;
      if (!seen.emplace(identity, true).second) continue;
    }

    const uint32_t signature =
        CompactSignature(change.fingerprint, change.aux);
    uint64_t b1 = 0;
    uint64_t b2 = 0;
    CandidateBucketsFor(core_.bucket_count(), change.fingerprint, change.aux,
                        &b1, &b2);
    uint64_t slot = 0;
    bool in_stash = false;
    const bool found = core_.FindBuckets(
        FingerprintMatchBits(change.fingerprint), kFingerprintMatchMask,
        signature, b1, b2, &slot, &in_stash);
    const uint32_t payload = Pack(change.fingerprint, change.handle);
    if (found) {
      if (in_stash) {
        const uint32_t old =
            static_cast<uint32_t>(core_.LoadStash(static_cast<uint32_t>(slot)));
        if (IsMarkerPayload(old)) --marker_slots_;
        core_.StoreStash(static_cast<uint32_t>(slot),
                         (static_cast<uint64_t>(signature) << 32) | payload);
      } else {
        if (IsMarkerPayload(core_.LoadSlot(slot))) --marker_slots_;
        core_.StoreSlot(slot, payload);
      }
      continue;
    }

    uint64_t fail_first = 0;
    uint64_t fail_second = 0;
    if (core_.InsertPayload(BucketInputFromAux(change.aux),
                            change.fingerprint, payload, signature,
                            &fail_first, &fail_second)) {
      core_.AddEntry();
      continue;
    }
    if (ctx->failures == nullptr) {
      return Status::Incomplete(
          "route handle cuckoo: compact insert capacity exhausted");
    }
    ctx->failures->push_back(InsertFailure{fail_first, fail_second});
  }
  return Status::OK();
}

uint64_t RouteHandleIndex::RemapCompactHandles(
    const std::vector<CompactChange>& records,
    const std::set<Handle>& consumed) {
  if (records.empty() || consumed.empty() || core_.bucket_count() == 0) {
    return 0;
  }
  core_.BeginMutation();
  struct MutationGuard {
    Core* core;
    ~MutationGuard() { core->EndMutation(); }
  } mutation_guard{&core_};
  // The retired set is an 8-bit handle namespace; a 256-bit membership map
  // answers the per-record test with one shift instead of a tree lookup on
  // the install hot path.
  std::array<uint64_t, 4> consumed_bits{};
  for (Handle h : consumed) {
    if (h <= kHandleMax) {
      consumed_bits[h >> 6] |= (1ull << (h & 63));
    }
  }
  std::unordered_set<uint32_t> seen;
  seen.reserve(records.size() * 2 + 1);
  uint64_t rewritten = 0;
  for (const auto& record : records) {
    if (record.fingerprint == 0 || record.handle == kHandleNull ||
        record.handle > kHandleMax) {
      continue;
    }
    const uint32_t identity =
        (static_cast<uint32_t>(record.fingerprint) << 16) | record.aux;
    if (!seen.insert(identity).second) continue;
    const uint32_t signature =
        CompactSignature(record.fingerprint, record.aux);
    uint64_t b1 = 0;
    uint64_t b2 = 0;
    CandidateBucketsFor(core_.bucket_count(), record.fingerprint, record.aux,
                        &b1, &b2);
    uint64_t slot = 0;
    bool in_stash = false;
    if (!core_.FindBuckets(FingerprintMatchBits(record.fingerprint),
                           kFingerprintMatchMask, signature, b1, b2, &slot,
                           &in_stash)) {
      continue;
    }
    const uint32_t payload =
        in_stash
            ? static_cast<uint32_t>(core_.LoadStash(static_cast<uint32_t>(slot)))
            : core_.LoadSlot(slot);
    const Handle resident = UnpackHandle(payload);
    if (resident == kHandleNull ||
        (consumed_bits[resident >> 6] & (1ull << (resident & 63))) == 0) {
      continue;
    }
    const uint32_t replacement = Pack(record.fingerprint, record.handle);
    if (in_stash) {
      core_.StoreStash(static_cast<uint32_t>(slot),
                       (static_cast<uint64_t>(signature) << 32) | replacement);
    } else {
      core_.StoreSlot(slot, replacement);
    }
    ++rewritten;
  }
  return rewritten;
}

Status RouteHandleIndex::Apply(const std::vector<Change>& changes,
                               ApplyContext* ctx) {
  ApplyContext local_ctx;
  if (ctx == nullptr) ctx = &local_ctx;
  if (changes.empty()) return Status::OK();
  if (core_.bucket_count() == 0) {
    return Status::InvalidArgument("route handle index: zero-capacity update");
  }
  for (const auto& change : changes) {
    if (!change.remove &&
        (change.handle == kHandleNull || change.handle > kHandleMax)) {
      return Status::InvalidArgument(
          "route handle index: handle out of 8-bit namespace");
    }
  }
  core_.BeginMutation();
  struct MutationGuard {
    Core* core;
    ~MutationGuard() { core->EndMutation(); }
  } mutation_guard{&core_};

  std::vector<SlabKeyHash> hashes;
  hashes.reserve(changes.size());
  std::vector<uint16_t> auxes;
  auxes.reserve(changes.size());
  for (const auto& change : changes) {
    hashes.push_back(SlabHash(change.key, hash_seed_));
    auxes.push_back(HandleAuxBits(hashes.back().high64));
  }

  // Identity of one change (128-bit full-key hash). Upserts of the same key
  // inside one batch collapse to the last version; removes are kept in order
  // and applied individually, so an upsert-then-remove of the same key first
  // replaces the entry and then seals it with the tombstone marker.
  std::unordered_map<std::string, size_t> last_upsert;
  last_upsert.reserve(changes.size() * 2 + 1);
  for (size_t i = 0; i < changes.size(); ++i) {
    if (changes[i].remove) continue;
    last_upsert[HashKeyOf(hashes[i])] = i;
  }

  for (size_t change_index = 0; change_index < changes.size();
       ++change_index) {
    const auto& change = changes[change_index];
    const SlabKeyHash hash = hashes[change_index];
    const std::string identity = HashKeyOf(hash);
    if (!change.remove && last_upsert[identity] != change_index) {
      continue;  // superseded by a later version in this batch
    }
    const uint16_t fingerprint = Fingerprint(hash.high64);

    uint64_t index = 0;
    bool in_stash = false;
    const bool found = FindPayload(hash, fingerprint, &index, &in_stash);

    if (change.remove) {
      // Tombstone seal (D-003, index-beta DeleteWithData shape): overwrite
      // the entry with the marker payload so later probes of this class fall
      // back to the SST-level delete arbitration. Absent keys are skipped:
      // no marker is inserted for a key the table never placed. A remove
      // carrying a non-null handle seals only the entry naming that handle
      // (precise (fp, h) delete, sink merge pass) and leaves a re-homed or
      // collided entry untouched.
      if (!found) continue;
      uint32_t stored =
          in_stash ? static_cast<uint32_t>(
                         core_.LoadStash(static_cast<uint32_t>(index)))
                   : core_.LoadSlot(index);
      if (change.handle != kHandleNull &&
          UnpackHandle(stored) != change.handle) {
        continue;
      }
      const bool was_marker = IsMarkerPayload(stored);
      const uint32_t marker = MarkerPayload(fingerprint);
      if (in_stash) {
        const uint32_t signature = Signature(hash);
        core_.StoreStash(static_cast<uint32_t>(index),
                         (static_cast<uint64_t>(signature) << 32) | marker);
      } else {
        core_.StoreSlot(index, marker);
      }
      if (!was_marker) ++marker_slots_;
      continue;
    }

    if (change.handle == kHandleNull || change.handle > kHandleMax) {
      // Unreachable: validated up front; kept as a defensive invariant.
      return Status::Corruption("route handle index: bad handle in batch");
    }
    const uint32_t payload = Pack(fingerprint, change.handle);
    if (found) {
      // Blind newest-wins replace (D-004, index-beta UpsertUniqueExact
      // shape): the fingerprint-matching entry belongs to this key in the
      // common case; on a true 2^-30 (fp, pair) collision it belongs to
      // another key and is still overwritten - the SST-level full-key check
      // keeps the loser correct via fallback. Overwriting a marker
      // resurrects the slot (marker lifecycle is automatic).
      if (in_stash) {
        const uint32_t signature = Signature(hash);
        const uint32_t old = static_cast<uint32_t>(
            core_.LoadStash(static_cast<uint32_t>(index)));
        if (IsMarkerPayload(old)) --marker_slots_;
        core_.StoreStash(static_cast<uint32_t>(index),
                         (static_cast<uint64_t>(signature) << 32) | payload);
      } else {
        if (IsMarkerPayload(core_.LoadSlot(index))) --marker_slots_;
        core_.StoreSlot(index, payload);
      }
      continue;
    }
    uint64_t fail_first = 0;
    uint64_t fail_second = 0;
    if (core_.InsertPayload(BucketInputFromAux(auxes[change_index]),
                            fingerprint, payload, Signature(hash), &fail_first,
                            &fail_second)) {
      core_.AddEntry();
    } else if (ctx->failures != nullptr) {
      // Attributable failure: the whole candidate bucket pair of this key
      // cannot represent it, so both buckets are reported for dirty marking.
      // Later changes of the batch still apply, so the missing-key set is
      // exactly the failure set.
      ctx->failures->push_back(InsertFailure{fail_first, fail_second});
    } else {
      return Status::Incomplete(
          "route handle cuckoo: insert failed, capacity exhausted");
    }
  }
  return Status::OK();
}

uint64_t RouteHandleIndex::RemoveCompactHandles(
    const std::vector<CompactChange>& handles,
    const std::set<Handle>& retired) {
  if (handles.empty() || retired.empty() || core_.bucket_count() == 0) return 0;
  // 256-bit membership map for the 8-bit handle namespace (see
  // RemapCompactHandles); the per-record tree lookup dominated the sink
  // retire loop.
  std::array<uint64_t, 4> retired_bits{};
  for (Handle h : retired) {
    if (h <= kHandleMax) {
      retired_bits[h >> 6] |= (1ull << (h & 63));
    }
  }
  core_.BeginMutation();
  struct MutationGuard {
    Core* core;
    ~MutationGuard() { core->EndMutation(); }
  } mutation_guard{&core_};
  std::unordered_set<uint32_t> seen;
  seen.reserve(handles.size() * 2 + 1);
  uint64_t removed = 0;
  for (const auto& change : handles) {
    if (change.fingerprint == 0 || change.handle == kHandleNull ||
        change.handle > kHandleMax) {
      continue;
    }
    const uint32_t identity =
        (static_cast<uint32_t>(change.fingerprint) << 16) | change.aux;
    if (!seen.insert(identity).second) continue;
    uint64_t b1 = 0;
    uint64_t b2 = 0;
    CandidateBucketsFor(core_.bucket_count(), change.fingerprint, change.aux,
                        &b1, &b2);
    uint64_t slot = 0;
    bool in_stash = false;
    if (!core_.FindBuckets(FingerprintMatchBits(change.fingerprint),
                           kFingerprintMatchMask,
                           CompactSignature(change.fingerprint, change.aux),
                           b1, b2, &slot, &in_stash)) {
      continue;
    }
    if (in_stash) {
      const uint64_t value = core_.LoadStash(static_cast<uint32_t>(slot));
      const uint32_t entry = static_cast<uint32_t>(value);
      const Handle resident = UnpackHandle(entry);
      if (entry == 0 || IsMarkerPayload(entry) ||
          (retired_bits[resident >> 6] & (1ull << (resident & 63))) == 0) {
        continue;
      }
      // Keep a non-zero tombstone in the open-addressed stash chain; the
      // core treats a zero signature as reusable and continues probing.
      core_.StoreStash(static_cast<uint32_t>(slot), 1);
      core_.RemoveEntry();
      core_.RemoveStashEntry();
      ++removed;
    } else {
      const uint32_t entry = core_.LoadSlot(slot);
      const Handle resident = UnpackHandle(entry);
      if (entry == 0 || IsMarkerPayload(entry) ||
          (retired_bits[resident >> 6] & (1ull << (resident & 63))) == 0) {
        continue;
      }
      // Seal the class slot with a D-003 tombstone instead of zeroing it.
      // Bucket slots match on the 16-bit fingerprint only, so one slot can
      // serve several distinct identity classes; a probe of an aliased
      // identity lands on this same slot. The stored handle proves that the
      // slot's newest writer was re-homed to bottom, but it does not prove
      // that the identity being sealed was that writer. Zeroing would turn
      // an aliased identity's probe into an authoritative clean miss while its
      // newest record still lives in a non-bottom file. The marker makes every
      // probe of the class fall back to the route walk: correct for the
      // re-homed identity (bottom serves it) and for every alias.
      core_.StoreSlot(slot, MarkerPayload(change.fingerprint));
      ++marker_slots_;
      ++removed;
    }
  }
  return removed;
}

}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE

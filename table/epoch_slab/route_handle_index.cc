// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.

#include "table/epoch_slab/route_handle_index.h"

#include <algorithm>
#include <array>
#include <cassert>
#include <cstring>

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

SlabKeyHash HashFromKey(const std::string& key) {
  SlabKeyHash hash{0, 0};
  if (key.size() != sizeof(hash.low64) + sizeof(hash.high64)) return hash;
  std::memcpy(&hash.low64, key.data(), sizeof(hash.low64));
  std::memcpy(&hash.high64, key.data() + sizeof(hash.low64),
              sizeof(hash.high64));
  return hash;
}

// Fingerprint match of a 24-bit entry: bits [23:8].
uint32_t FingerprintMatchBits(uint16_t fingerprint) {
  return static_cast<uint32_t>(fingerprint) << 8;
}
constexpr uint32_t kFingerprintMatchMask = 0xffff00u;
}  // namespace

RouteHandleIndex::RouteHandleIndex(uint64_t hash_seed,
                                   uint64_t reserve_entries)
    : hash_seed_(hash_seed), capacity_(reserve_entries), core_(reserve_entries) {}

std::shared_ptr<RouteHandleIndex> RouteHandleIndex::Clone() const {
  auto result = std::make_shared<RouteHandleIndex>();
  result->hash_seed_ = hash_seed_;
  result->capacity_ = capacity_;
  result->core_.CopyStateFrom(core_);
  result->collision_data_ = collision_data_;
  result->has_collision_groups_ = has_collision_groups_;
  return result;
}

void RouteHandleIndex::CandidateBuckets(const SlabKeyHash& hash, uint64_t* b1,
                                        uint64_t* b2) const {
  core_.CandidateBuckets(hash.low64, Fingerprint(hash.high64), b1, b2);
}

CollisionGroupId RouteHandleIndex::CollisionGroup(
    const SlabKeyHash& hash) const {
  uint64_t b1 = 0;
  uint64_t b2 = 0;
  CandidateBuckets(hash, &b1, &b2);
  if (b2 < b1) std::swap(b1, b2);
  return CollisionGroupId{Fingerprint(hash.high64), b1, b2};
}

uint16_t RouteHandleIndex::Fingerprint(uint64_t high64) const {
  uint16_t fp = TagFromHigh64(high64, SlabTagMode::kAligned16);
  // Zero represents an empty slot. Folding it to one retains a full aligned
  // 16-bit field while avoiding a separate occupancy bitmap.
  return fp == 0 ? 1 : fp;
}

uint32_t RouteHandleIndex::Signature(const SlabKeyHash& hash) {
  uint32_t signature = static_cast<uint32_t>(hash.low64) ^
                       static_cast<uint32_t>(hash.low64 >> 32) ^
                       static_cast<uint32_t>(hash.high64) ^
                       static_cast<uint32_t>(hash.high64 >> 32);
  return signature == 0 ? 1 : signature;
}

bool RouteHandleIndex::FindPayload(const SlabKeyHash& hash,
                                   uint16_t fingerprint, uint64_t* slot_index,
                                   bool* in_stash) const {
  return core_.Find(hash.low64, fingerprint,
                    FingerprintMatchBits(fingerprint), kFingerprintMatchMask,
                    Signature(hash), slot_index, in_stash);
}

bool RouteHandleIndex::FindPayloadBuckets(const SlabKeyHash& hash,
                                          uint16_t fingerprint, uint64_t b1,
                                          uint64_t b2, uint64_t* slot_index,
                                          bool* in_stash) const {
  return core_.FindBuckets(FingerprintMatchBits(fingerprint),
                           kFingerprintMatchMask, Signature(hash), b1, b2,
                           slot_index, in_stash);
}

bool RouteHandleIndex::FindBucketFingerprintEntry(
    const CollisionGroupId& group, uint64_t* slot_index) const {
  for (uint32_t i = 0; i < Core::kSlotsPerBucket; ++i) {
    const uint64_t idx = core_.SlotIndex(group.low_bucket, i);
    const uint32_t entry = core_.LoadSlot(idx);
    if (entry != 0 && HandleCuckooTraits::FingerprintOf(entry) == group.tag) {
      *slot_index = idx;
      return true;
    }
  }
  for (uint32_t i = 0; i < Core::kSlotsPerBucket; ++i) {
    const uint64_t idx = core_.SlotIndex(group.high_bucket, i);
    const uint32_t entry = core_.LoadSlot(idx);
    if (entry != 0 && HandleCuckooTraits::FingerprintOf(entry) == group.tag) {
      *slot_index = idx;
      return true;
    }
  }
  return false;
}

int RouteHandleIndex::FindUnownedStashFingerprintEntry(
    const CollisionGroupId& group, const std::set<Handle>& owned_handles) const {
  if (core_.StashEntries() == 0) return -1;
  for (uint32_t i = 0; i < Core::kStashSlots; ++i) {
    const uint64_t value = core_.LoadStash(i);
    if (value == 0) continue;
    const uint32_t payload = static_cast<uint32_t>(value);
    if (HandleCuckooTraits::FingerprintOf(payload) != group.tag) continue;
    const Handle handle = UnpackHandle(payload);
    if (owned_handles.count(handle) == 0) return static_cast<int>(i);
  }
  return -1;
}

RouteHandleIndex::GroupProbe RouteHandleIndex::Lookup(
    const Slice& /*key*/, const SlabKeyHash& hash) const {
  return Probe(hash);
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
  switch (probe.kind) {
    case GroupProbe::Kind::kPendingGroup:
      out.kind = HandleProbe::Kind::kUntrusted;
      return out;
    case GroupProbe::Kind::kExactGroup:
      if (probe.found) {
        out.kind = HandleProbe::Kind::kExactHit;
        out.handle = probe.handle;
        return out;
      }
      out.kind = HandleProbe::Kind::kCleanMiss;
      return out;
    case GroupProbe::Kind::kPhysical:
      if (probe.found) {
        // A bare fingerprint hit without group authority: the SST-level
        // full-key check decides (design section 13.1).
        out.kind = HandleProbe::Kind::kCandidate;
        out.handle = probe.handle;
        return out;
      }
      out.kind = HandleProbe::Kind::kCleanMiss;
      return out;
  }
  out.kind = HandleProbe::Kind::kUntrusted;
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
  const auto& collision = collision_data_;
  GroupProbe probe;
  // No collision group was ever discovered for this table: the side
  // directory is empty, so the answer comes straight from the physical
  // probe with the caller's precomputed buckets. This is the steady-state
  // path for every route without a pending/exact collision group.
  if (!has_collision_groups_) {
    probe.kind = GroupProbe::Kind::kPhysical;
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
  if (b2 < b1) std::swap(b1, b2);
  const CollisionGroupId group{fingerprint, b1, b2};
  if (collision->pending_groups.count(group) != 0) {
    // The group's pre-existing member keeps its physical entry and the
    // discovering keys are unplaced; both buckets are published dirty and
    // every query on the pair takes the route-local fallback. Never answer
    // from the main table here.
    probe.kind = GroupProbe::Kind::kPendingGroup;
    return probe;
  }
  const auto git = collision->exact_groups.find(group);
  if (git != collision->exact_groups.end()) {
    probe.kind = GroupProbe::Kind::kExactGroup;
    const auto it = git->second.find(HashKeyOf(hash));
    if (it == git->second.end()) return probe;
    probe.found = true;
    probe.handle = it->second;
    return probe;
  }
  probe.kind = GroupProbe::Kind::kPhysical;
  uint64_t index = 0;
  bool in_stash = false;
  if (!FindPayload(hash, fingerprint, &index, &in_stash)) return probe;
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
  for (const auto& change : changes) {
    hashes.push_back(SlabHash(change.key, hash_seed_));
  }

  // Identity of one change (128-bit full-key hash). Upserts of the same key
  // inside one batch collapse to the last version; removes never share a
  // batch with upserts (flush batches are upsert-only, sink batches are
  // remove-only), but are kept in order and applied individually.
  std::unordered_map<std::string, size_t> last_upsert;
  last_upsert.reserve(changes.size() * 2 + 1);
  for (size_t i = 0; i < changes.size(); ++i) {
    if (changes[i].remove) continue;
    last_upsert[HashKeyOf(hashes[i])] = i;
  }

  const auto old_collision = collision_data_;
  std::shared_ptr<CollisionData> collision;
  auto ensure_collision = [&]() -> CollisionData* {
    if (!collision) {
      collision = std::make_shared<CollisionData>(*old_collision);
    }
    return collision.get();
  };
  auto is_pending = [&](const CollisionGroupId& group) {
    return (collision ? collision->pending_groups
                      : old_collision->pending_groups)
               .count(group) != 0;
  };
  auto is_exact = [&](const CollisionGroupId& group) {
    return (collision ? collision->exact_groups
                      : old_collision->exact_groups)
               .count(group) != 0;
  };

  // In-batch placement image: identity -> handle for every upsert this
  // batch actually placed (inserted or updated). Removes consult it together
  // with the canonical log, so an upsert-then-remove of the same key inside
  // one batch deletes exactly the entry the batch placed instead of leaking
  // it (the canonical image alone predates the batch). Entries are erased
  // when their key is removed, so a later remove can never match a stale
  // placement against an unrelated key's entry that happens to carry the
  // same handle value.
  std::unordered_map<std::string, Handle> batch_placed;

  // Canonical-log liveness (the writer classifies an ambiguous change as
  // update vs new key from the canonical key log). Only consulted for the
  // rare ambiguous changes; the implementation is expected to memoize one
  // canonical-image scan per batch.
  auto live_of = [&](const std::string& identity, Handle* handle) -> bool {
    if (ctx->is_live == nullptr) return false;
    return (*ctx->is_live)(identity, handle);
  };
  auto batch_own_entry = [&](const std::string& identity,
                             uint32_t stored) -> bool {
    const auto it = batch_placed.find(identity);
    return it != batch_placed.end() && it->second == UnpackHandle(stored);
  };

  // ---- pass 1: form exact groups for (fingerprint, pair) classes that
  // carry two or more distinct upsert identities (both identities are known
  // from the batch, so the group is built directly and no key of the class
  // needs the pending path). ----
  {
    std::map<CollisionGroupId, std::vector<size_t>> by_group;
    for (const auto& item : last_upsert) {
      const size_t i = item.second;
      by_group[CollisionGroup(hashes[i])].push_back(i);
    }
    for (const auto& entry : by_group) {
      const CollisionGroupId& group = entry.first;
      if (entry.second.size() < 2) continue;
      if (is_exact(group) || is_pending(group)) continue;

      // Members with their latest in-batch handle (entries in `entry.second`
      // are already the last upsert per identity).
      std::vector<std::pair<std::string, Handle>> members;
      members.reserve(entry.second.size());
      for (const size_t i : entry.second) {
        members.emplace_back(HashKeyOf(hashes[i]), changes[i].handle);
      }
      // Canonical handles of the members that are already live: at most one
      // live member can exist without a group (a second live key with the
      // same pair would have formed one when it was inserted).
      std::set<Handle> owned_handles;
      for (const auto& member : members) {
        Handle live_handle = kHandleNull;
        if (live_of(member.first, &live_handle)) {
          owned_handles.insert(live_handle);
        }
      }

      // A physically stored fingerprint-matching entry in the pair belongs
      // to a key whose own pair equals this group's pair. If that key is not
      // one of the members its identity is unrecoverable: the whole class
      // goes pending instead of being guessed.
      uint64_t bucket_slot = 0;
      const bool has_bucket_entry =
          FindBucketFingerprintEntry(group, &bucket_slot);
      if (has_bucket_entry) {
        const uint32_t stored = core_.LoadSlot(bucket_slot);
        if (owned_handles.count(UnpackHandle(stored)) == 0) {
          auto* data = ensure_collision();
          data->pending_groups.insert(group);
          if (ctx->pending_discovered != nullptr) {
            ctx->pending_discovered->push_back(group);
          }
          continue;
        }
      }
      // Stash entries are signature-addressed, so a fingerprint-matching
      // stash entry is unambiguous only when its handle belongs to a member.
      // Any other matching stash entry may be a live member hiding in the
      // overflow: stay conservative and go pending.
      if (FindUnownedStashFingerprintEntry(group, owned_handles) >= 0) {
        auto* data = ensure_collision();
        data->pending_groups.insert(group);
        if (ctx->pending_discovered != nullptr) {
          ctx->pending_discovered->push_back(group);
        }
        continue;
      }

      // Entry-count bookkeeping: residents stay counted when they move from
      // a physical slot into the directory; every other member becomes one
      // new logical entry. Residents are: the owned bucket entry (one) plus
      // each member's own signature-addressed stash entry.
      size_t previously_counted = has_bucket_entry ? 1u : 0u;
      for (const auto& member : members) {
        const SlabKeyHash hash = HashFromKey(member.first);
        uint64_t index = 0;
        bool in_stash = false;
        if (FindPayload(hash, group.tag, &index, &in_stash) && in_stash) {
          ++previously_counted;
        }
      }

      // Form the exact group: every member's directory entry carries its
      // in-batch (freshest) handle; previously resident entries are vacated.
      auto* data = ensure_collision();
      auto& directory = data->exact_groups[group];
      for (const auto& member : members) {
        directory.emplace(member.first, member.second);
      }
      for (const auto& member : members) {
        const SlabKeyHash hash = HashFromKey(member.first);
        uint64_t index = 0;
        bool in_stash = false;
        if (!FindPayload(hash, group.tag, &index, &in_stash)) continue;
        if (in_stash) {
          core_.StoreStash(static_cast<uint32_t>(index), 1);
          core_.RemoveStashEntry();
        } else {
          core_.StoreSlot(index, 0);
        }
      }
      for (size_t m = previously_counted; m < members.size(); ++m) {
        core_.AddEntry();
      }
    }
  }

  // ---- pass 2: apply the changes group-aware ----
  for (size_t change_index = 0; change_index < changes.size();
       ++change_index) {
    const auto& change = changes[change_index];
    const SlabKeyHash hash = hashes[change_index];
    const std::string identity = HashKeyOf(hash);
    if (!change.remove && last_upsert[identity] != change_index) {
      continue;  // superseded by a later version in this batch
    }
    const CollisionGroupId group = CollisionGroup(hash);
    if (is_pending(group)) {
      // The class is not resolvable incrementally: every change stays in the
      // canonical log only; the pair's dirty buckets keep reads correct via
      // the route-local fallback until the next full build.
      continue;
    }
    auto* data = is_exact(group) ? ensure_collision() : nullptr;
    if (data != nullptr) {
      auto& directory = data->exact_groups[group];
      auto it = directory.find(identity);
      if (change.remove) {
        if (it == directory.end()) continue;
        directory.erase(it);
        batch_placed.erase(identity);
        core_.RemoveEntry();
        if (directory.empty()) data->exact_groups.erase(group);
        continue;
      }
      if (it != directory.end()) {
        it->second = change.handle;
        batch_placed[identity] = change.handle;
        continue;
      }
      directory.emplace(identity, change.handle);
      batch_placed[identity] = change.handle;
      core_.AddEntry();
      continue;
    }

    uint64_t index = 0;
    bool in_stash = false;
    const bool found = FindPayload(hash, group.tag, &index, &in_stash);
    const uint32_t stored =
        found ? (in_stash ? static_cast<uint32_t>(
                                core_.LoadStash(static_cast<uint32_t>(index)))
                          : core_.LoadSlot(index))
              : 0;
    // Ownership test for a fingerprint-matching entry found in the candidate
    // pair: with no group, at most one live key exists per (fingerprint,
    // pair) class, so the entry is this key's own iff the key is live and
    // the canonical log's handle equals the stored payload - or the batch
    // itself placed this key with the stored handle (see batch_placed).
    const auto own_entry = [&]() {
      if (in_stash) return true;  // stash entries match by full signature
      if (batch_own_entry(identity, stored)) return true;
      Handle live_handle = kHandleNull;
      return live_of(identity, &live_handle) &&
             live_handle == UnpackHandle(stored);
    };

    if (change.remove) {
      if (!found) continue;
      if (!own_entry()) continue;
      batch_placed.erase(identity);
      if (in_stash) {
        // Preserve the open-addressing probe chain. A zero-signature
        // tombstone is skipped by lookup and reused by insertion.
        core_.StoreStash(static_cast<uint32_t>(index), 1);
        core_.RemoveStashEntry();
      } else {
        core_.StoreSlot(index, 0);
      }
      core_.RemoveEntry();
      continue;
    }

    if (change.handle == kHandleNull || change.handle > kHandleMax) {
      // Unreachable: validated up front; kept as a defensive invariant.
      return Status::Corruption("route handle index: bad handle in batch");
    }
    const uint32_t payload = Pack(group.tag, change.handle);
    if (found) {
      if (!own_entry()) {
        // A live key already occupies this (fingerprint, pair) class and
        // its identity is not recoverable from the 24-bit slot: discovery
        // of a real collision group. The new key is not placed; both buckets
        // are reported for dirty marking and the class enters
        // collision_pending until the next full build resolves it.
        auto* pending_data = ensure_collision();
        pending_data->pending_groups.insert(group);
        if (ctx->pending_discovered != nullptr) {
          ctx->pending_discovered->push_back(group);
        }
        continue;
      }
      batch_placed[identity] = change.handle;
      if (in_stash) {
        const uint32_t signature = Signature(hash);
        core_.StoreStash(static_cast<uint32_t>(index),
                         (static_cast<uint64_t>(signature) << 32) | payload);
      } else {
        core_.StoreSlot(index, payload);
      }
      continue;
    }
    uint64_t fail_first = 0;
    uint64_t fail_second = 0;
    if (core_.InsertPayload(hash.low64, group.tag, payload, Signature(hash),
                            &fail_first, &fail_second)) {
      batch_placed[identity] = change.handle;
      core_.AddEntry();
    } else if (ctx->failures != nullptr) {
      // Attributable failure: the whole candidate bucket pair of this key
      // cannot represent it, so both buckets are reported for dirty marking.
      // Later changes of the batch still apply, so the missing-key set is
      // exactly the failure set.
      ctx->failures->push_back(InsertFailure{hash, fail_first, fail_second});
    } else {
      if (collision) {
        collision_data_ = std::shared_ptr<const CollisionData>(collision);
        has_collision_groups_ = !collision->pending_groups.empty() ||
                                !collision->exact_groups.empty();
      }
      return Status::Incomplete(
          "route handle cuckoo: insert failed, capacity exhausted");
    }
  }
  if (collision) {
    collision_data_ = std::shared_ptr<const CollisionData>(collision);
    has_collision_groups_ = !collision->pending_groups.empty() ||
                            !collision->exact_groups.empty();
  }
  return Status::OK();
}

uint64_t RouteHandleIndex::EstimatedBytes() const {
  if (core_.bucket_count() == 0) return sizeof(*this);
  const auto& collision = collision_data_;
  uint64_t bytes = sizeof(*this) + core_.EstimatedBytes();
  bytes += collision->exact_groups.size() * (sizeof(CollisionGroupId) + 48);
  bytes += collision->pending_groups.size() * sizeof(CollisionGroupId);
  for (const auto& group : collision->exact_groups) {
    bytes += group.second.size() * (sizeof(std::string) + sizeof(Handle)) * 2;
    for (const auto& entry : group.second) bytes += entry.first.capacity();
  }
  return bytes;
}

}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE

// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.

#include "table/epoch_slab/route_latest_index.h"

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
}  // namespace

RouteLatestIndex::RouteLatestIndex(uint64_t hash_seed,
                                   uint64_t reserve_entries)
    : hash_seed_(hash_seed), capacity_(reserve_entries), core_(reserve_entries) {}

std::shared_ptr<RouteLatestIndex> RouteLatestIndex::Clone() const {
  auto result = std::make_shared<RouteLatestIndex>();
  result->hash_seed_ = hash_seed_;
  result->capacity_ = capacity_;
  result->core_.CopyStateFrom(core_);
  result->collision_data_ = collision_data_;
  return result;
}

void RouteLatestIndex::CandidateBuckets(const SlabKeyHash& hash, uint64_t* b1,
                                        uint64_t* b2) const {
  core_.CandidateBuckets(hash.low64, Tag(hash.high64), b1, b2);
}

CollisionGroupId RouteLatestIndex::CollisionGroup(
    const SlabKeyHash& hash) const {
  uint64_t b1 = 0;
  uint64_t b2 = 0;
  CandidateBuckets(hash, &b1, &b2);
  if (b2 < b1) std::swap(b1, b2);
  return CollisionGroupId{Tag(hash.high64), b1, b2};
}

uint16_t RouteLatestIndex::Tag(uint64_t high64) const {
  uint16_t tag = TagFromHigh64(high64, SlabTagMode::kAligned16);
  // Zero represents an empty slot. Folding it to one retains a full aligned
  // 16-bit field while avoiding a separate occupancy bitmap.
  return tag == 0 ? 1 : tag;
}

uint32_t RouteLatestIndex::Signature(const SlabKeyHash& hash) {
  uint32_t signature = static_cast<uint32_t>(hash.low64) ^
                       static_cast<uint32_t>(hash.low64 >> 32) ^
                       static_cast<uint32_t>(hash.high64) ^
                       static_cast<uint32_t>(hash.high64 >> 32);
  return signature == 0 ? 1 : signature;
}

bool RouteLatestIndex::FindPayload(const SlabKeyHash& hash, uint16_t tag,
                                   uint64_t* slot_index,
                                   bool* in_stash) const {
  return core_.Find(hash.low64, tag, static_cast<uint32_t>(tag) << 16,
                    0xffff0000u, Signature(hash), slot_index, in_stash);
}

bool RouteLatestIndex::FindPayloadBuckets(const SlabKeyHash& hash, uint16_t tag,
                                          uint64_t b1, uint64_t b2,
                                          uint64_t* slot_index,
                                          bool* in_stash) const {
  return core_.FindBuckets(static_cast<uint32_t>(tag) << 16, 0xffff0000u,
                           Signature(hash), b1, b2, slot_index, in_stash);
}

bool RouteLatestIndex::FindBucketTagEntry(const CollisionGroupId& group,
                                          uint64_t* slot_index) const {
  for (uint32_t i = 0; i < Core::kSlotsPerBucket; ++i) {
    const uint64_t idx = core_.SlotIndex(group.low_bucket, i);
    const uint32_t entry = core_.LoadSlot(idx);
    if (entry != 0 && static_cast<uint16_t>(entry >> 16) == group.tag) {
      *slot_index = idx;
      return true;
    }
  }
  for (uint32_t i = 0; i < Core::kSlotsPerBucket; ++i) {
    const uint64_t idx = core_.SlotIndex(group.high_bucket, i);
    const uint32_t entry = core_.LoadSlot(idx);
    if (entry != 0 && static_cast<uint16_t>(entry >> 16) == group.tag) {
      *slot_index = idx;
      return true;
    }
  }
  return false;
}

int RouteLatestIndex::FindUnownedStashTagEntry(
    const CollisionGroupId& group, const std::set<KSE>& owned_kses) const {
  if (core_.StashEntries() == 0) return -1;
  for (uint32_t i = 0; i < Core::kStashSlots; ++i) {
    const uint64_t value = core_.LoadStash(i);
    if (value == 0) continue;
    const uint32_t payload = static_cast<uint32_t>(value);
    if (static_cast<uint16_t>(payload >> 16) != group.tag) continue;
    const KSE kse = static_cast<KSE>(payload & 0xffffu);
    if (owned_kses.count(kse) == 0) return static_cast<int>(i);
  }
  return -1;
}

SlabLookupResult RouteLatestIndex::Lookup(const Slice& /*key*/,
                                          const SlabKeyHash& hash) const {
  const GroupProbe probe = Probe(hash);
  return SlabLookupResult{probe.found, probe.kse};
}

RouteLatestIndex::GroupProbe RouteLatestIndex::Probe(
    const SlabKeyHash& hash) const {
  uint64_t b1 = 0;
  uint64_t b2 = 0;
  CandidateBuckets(hash, &b1, &b2);
  return Probe(hash, b1, b2);
}

RouteLatestIndex::GroupProbe RouteLatestIndex::Probe(
    const SlabKeyHash& hash, uint64_t b1, uint64_t b2) const {
  const uint16_t tag = Tag(hash.high64);
  const auto& collision = collision_data_;
  GroupProbe probe;
  // No collision group was ever discovered for this table: the side
  // directory is empty, so the answer comes straight from the physical
  // probe with the caller's precomputed buckets. This is the steady-state
  // path for every route without a pending/exact collision group.
  if (collision->pending_groups.empty() && collision->exact_groups.empty()) {
    probe.kind = GroupProbe::Kind::kPhysical;
    uint64_t index = 0;
    bool in_stash = false;
    if (!FindPayloadBuckets(hash, tag, b1, b2, &index, &in_stash)) {
      return probe;
    }
    const uint32_t payload =
        in_stash
            ? static_cast<uint32_t>(core_.LoadStash(static_cast<uint32_t>(index)))
            : core_.LoadSlot(index);
    probe.found = true;
    probe.kse = static_cast<KSE>(payload & 0xffffu);
    return probe;
  }
  if (b2 < b1) std::swap(b1, b2);
  const CollisionGroupId group{tag, b1, b2};
  if (collision->pending_groups.count(group) != 0) {
    // The group's pre-existing member keeps its physical entry and the
    // discovering keys are unplaced; both buckets are published dirty and
    // every query on the pair takes the route-local fallback
    // (docs section 4). Never answer from the main table here.
    probe.kind = GroupProbe::Kind::kPendingGroup;
    return probe;
  }
  const auto git = collision->exact_groups.find(group);
  if (git != collision->exact_groups.end()) {
    probe.kind = GroupProbe::Kind::kExactGroup;
    const auto it = git->second.find(HashKeyOf(hash));
    if (it == git->second.end()) return probe;
    probe.found = true;
    probe.kse = it->second;
    return probe;
  }
  probe.kind = GroupProbe::Kind::kPhysical;
  uint64_t index = 0;
  bool in_stash = false;
  if (!FindPayload(hash, tag, &index, &in_stash)) return probe;
  const uint32_t payload =
      in_stash
          ? static_cast<uint32_t>(core_.LoadStash(static_cast<uint32_t>(index)))
          : core_.LoadSlot(index);
  probe.found = true;
  probe.kse = static_cast<KSE>(payload & 0xffffu);
  return probe;
}

Status RouteLatestIndex::Apply(const std::vector<Change>& changes) {
  ApplyContext ctx;
  return Apply(changes, &ctx);
}

Status RouteLatestIndex::Apply(const std::vector<Change>& changes,
                               ApplyContext* ctx) {
  ApplyContext local_ctx;
  if (ctx == nullptr) ctx = &local_ctx;
  if (changes.empty()) return Status::OK();
  if (core_.bucket_count() == 0) {
    return Status::InvalidArgument("route latest index: zero-capacity update");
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

  // Canonical-log liveness (docs section 4: the writer can classify an
  // ambiguous change as update vs new key from the canonical key log). Only
  // consulted for the rare ambiguous changes; the implementation is expected
  // to memoize one canonical-image scan per batch.
  auto live_of = [&](const std::string& identity, KSE* kse) -> bool {
    if (ctx->is_live == nullptr) return false;
    return (*ctx->is_live)(identity, kse);
  };

  // ---- pass 1: form exact groups for (tag, pair) classes that carry two or
  // more distinct upsert identities (docs section 4: both identities are
  // known from the batch, so the group is built directly and no key of the
  // class needs the pending path). ----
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

      // Members with their latest in-batch KSE (entries in `entry.second`
      // are already the last upsert per identity).
      std::vector<std::pair<std::string, KSE>> members;
      members.reserve(entry.second.size());
      for (const size_t i : entry.second) {
        members.emplace_back(HashKeyOf(hashes[i]), changes[i].kse);
      }
      // Canonical KSEs of the members that are already live: at most one
      // live member can exist without a group (a second live key with the
      // same pair would have formed one when it was inserted).
      std::set<KSE> owned_kses;
      for (const auto& member : members) {
        KSE live_kse = 0;
        if (live_of(member.first, &live_kse)) owned_kses.insert(live_kse);
      }

      // A physically stored tag-matching entry in the pair belongs to a key
      // whose own pair equals this group's pair. If that key is not one of
      // the members its identity is unrecoverable: the whole class goes
      // pending instead of being guessed (docs section 4).
      uint64_t bucket_slot = 0;
      const bool has_bucket_entry = FindBucketTagEntry(group, &bucket_slot);
      if (has_bucket_entry) {
        const uint32_t stored = core_.LoadSlot(bucket_slot);
        if (owned_kses.count(static_cast<KSE>(stored & 0xffffu)) == 0) {
          auto* data = ensure_collision();
          data->pending_groups.insert(group);
          if (ctx->pending_discovered != nullptr) {
            ctx->pending_discovered->push_back(group);
          }
          continue;
        }
      }
      // Stash entries are signature-addressed, so a tag-matching stash entry
      // is unambiguous only when its KSE belongs to a member. Any other
      // tag-matching stash entry may be a live member hiding in the
      // overflow: stay conservative and go pending.
      if (FindUnownedStashTagEntry(group, owned_kses) >= 0) {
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
      // in-batch (freshest) KSE; previously resident entries are vacated.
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
        if (change.require_matching_kse && it->second != change.kse) continue;
        directory.erase(it);
        core_.RemoveEntry();
        if (directory.empty()) data->exact_groups.erase(group);
        continue;
      }
      if (it != directory.end()) {
        it->second = change.kse;
        continue;
      }
      directory.emplace(identity, change.kse);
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
    // Ownership test for a tag-matching entry found in the candidate pair
    // (docs section 4): with no group, at most one live key exists per
    // (tag, pair) class, so the entry is this key's own iff the key is live
    // and the canonical log's KSE equals the stored payload.
    const auto own_entry = [&]() {
      if (in_stash) return true;  // stash entries match by full signature
      KSE live_kse = 0;
      return live_of(identity, &live_kse) &&
             live_kse == static_cast<KSE>(stored & 0xffffu);
    };

    if (change.remove) {
      if (!found) continue;
      if (change.require_matching_kse &&
          static_cast<KSE>(stored & 0xffffu) != change.kse) {
        continue;
      }
      if (!own_entry()) continue;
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

    const uint32_t payload = Pack(group.tag, change.kse);
    if (found) {
      if (!own_entry()) {
        // A live key already occupies this (tag, pair) class and its
        // identity is not recoverable from the 32-bit slot: discovery of a
        // real collision group (docs section 4). The new key is not placed;
        // both buckets are reported for dirty marking and the class enters
        // collision_pending until the next full build resolves it.
        auto* pending_data = ensure_collision();
        pending_data->pending_groups.insert(group);
        if (ctx->pending_discovered != nullptr) {
          ctx->pending_discovered->push_back(group);
        }
        continue;
      }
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
      core_.AddEntry();
    } else if (ctx->failures != nullptr) {
      // Attributable failure (docs/
      // epoch_get_and_cuckoo_capacity_design.md section 6.2): the whole
      // candidate bucket pair of this key cannot represent it, so both
      // buckets are reported for dirty marking. Later changes of the
      // batch still apply, so the missing-key set is exactly the failure
      // set.
      ctx->failures->push_back(InsertFailure{hash, fail_first, fail_second});
    } else {
      if (collision) {
        collision_data_ = std::shared_ptr<const CollisionData>(collision);
      }
      return Status::Incomplete(
          "route cuckoo: insert failed, capacity exhausted");
    }
  }
  if (collision) {
    collision_data_ = std::shared_ptr<const CollisionData>(collision);
  }
  return Status::OK();
}

uint64_t RouteLatestIndex::EstimatedBytes() const {
  if (core_.bucket_count() == 0) return sizeof(*this);
  const auto& collision = collision_data_;
  uint64_t bytes = sizeof(*this) + core_.EstimatedBytes();
  bytes += collision->exact_groups.size() * (sizeof(CollisionGroupId) + 48);
  bytes += collision->pending_groups.size() * sizeof(CollisionGroupId);
  for (const auto& group : collision->exact_groups) {
    bytes += group.second.size() * (sizeof(std::string) + sizeof(KSE)) * 2;
    for (const auto& entry : group.second) bytes += entry.first.capacity();
  }
  return bytes;
}

}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE

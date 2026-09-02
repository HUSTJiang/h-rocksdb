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

SlabLookupResult RouteLatestIndex::Lookup(const Slice& /*key*/,
                                          const SlabKeyHash& hash) const {
  const uint16_t tag = Tag(hash.high64);
  const auto& collision = collision_data_;
  if (collision->tags.count(tag) != 0) {
    auto it = collision->entries.find(HashKeyOf(hash));
    if (it == collision->entries.end()) return {};
    return SlabLookupResult{true, it->second};
  }
  uint64_t index = 0;
  bool in_stash = false;
  if (!FindPayload(hash, tag, &index, &in_stash)) return {};
  const uint32_t payload =
      in_stash
          ? static_cast<uint32_t>(core_.LoadStash(static_cast<uint32_t>(index)))
          : core_.LoadSlot(index);
  return SlabLookupResult{true, static_cast<KSE>(payload & 0xffffu)};
}

bool RouteLatestIndex::HasCollisionTag(uint16_t tag) const {
  const auto& collision = collision_data_;
  return collision->tags.count(tag) != 0;
}

bool RouteLatestIndex::IsNonRepresentativeCollision(
    const Slice& /*key*/, const SlabKeyHash& hash) const {
  const uint16_t tag = Tag(hash.high64);
  const auto& collision = collision_data_;
  if (collision->tags.count(tag) == 0) return false;
  const auto it = collision->representatives.find(tag);
  if (it == collision->representatives.end()) return true;
  return it->second != HashKeyOf(hash);
}

Status RouteLatestIndex::Apply(const std::vector<Change>& changes) {
  return Apply(changes, nullptr);
}

Status RouteLatestIndex::Apply(const std::vector<Change>& changes,
                               std::vector<InsertFailure>* failures) {
  if (changes.empty()) return Status::OK();
  if (core_.bucket_count() == 0) {
    return Status::InvalidArgument("route latest index: zero-capacity update");
  }
  core_.BeginMutation();
  struct MutationGuard {
    Core* core;
    ~MutationGuard() { core->EndMutation(); }
  } mutation_guard{&core_};
  // Build the exact exception directory for tags that collide in this full
  // route rebuild. The normal Cuckoo payload remains four bytes.
  std::vector<SlabKeyHash> hashes;
  hashes.reserve(changes.size());
  for (const auto& change : changes) {
    hashes.push_back(SlabHash(change.key, hash_seed_));
  }
  std::unordered_map<uint16_t,
                     std::unordered_map<std::string, const Change*>> by_tag;
  std::unordered_map<std::string, const Change*> last_change;
  by_tag.reserve(std::min<size_t>(changes.size(), 1024));
  last_change.reserve(changes.size() * 2 + 1);
  for (size_t i = 0; i < changes.size(); ++i) {
    const auto& change = changes[i];
    if (change.remove) continue;
    const SlabKeyHash hash = hashes[i];
    const std::string hash_key = HashKeyOf(hash);
    by_tag[Tag(hash.high64)][hash_key] = &change;
    last_change[hash_key] = &change;
  }
  const auto old_collision = collision_data_;
  std::shared_ptr<CollisionData> collision;
  auto ensure_collision = [&]() -> CollisionData* {
    if (!collision) {
      collision = std::make_shared<CollisionData>(*old_collision);
    }
    return collision.get();
  };
  // Detect collisions against both this batch and keys published by earlier
  // batches.  The latter is essential for incremental flushes: a tag-only
  // lookup cannot distinguish a new hash from the old occupant.
  for (const auto& group : by_tag) {
    const uint16_t tag = group.first;
    const auto rep_it = old_collision->representatives.find(tag);
    const std::string* representative =
        rep_it == old_collision->representatives.end() ? nullptr
                                                        : &rep_it->second;
    bool has_collision =
        group.second.size() > 1 || old_collision->tags.count(tag);
    if (!has_collision && representative != nullptr) {
      for (const auto& item : group.second) {
        if (item.first != *representative) {
          has_collision = true;
          break;
        }
      }
    }
    if (!has_collision) continue;
    auto* data = ensure_collision();
    data->tags.insert(tag);
    // Migrate the old non-colliding physical payload into the exact directory
    // before processing this batch. The physical slot is then cleared so it
    // cannot consume capacity or be mistaken for a different colliding key.
    if (representative != nullptr && data->entries.count(*representative) == 0) {
      const SlabKeyHash old_hash = HashFromKey(*representative);
      uint64_t old_slot = 0;
      bool old_stash = false;
      if (FindPayload(old_hash, tag, &old_slot, &old_stash)) {
        const uint32_t payload =
            old_stash ? static_cast<uint32_t>(
                            core_.LoadStash(static_cast<uint32_t>(old_slot)))
                      : core_.LoadSlot(old_slot);
        data->entries.emplace(*representative,
                              static_cast<KSE>(payload & 0xffffu));
        if (old_stash) {
          core_.StoreStash(static_cast<uint32_t>(old_slot), 1);
          core_.RemoveStashEntry();
        } else {
          core_.StoreSlot(old_slot, 0);
        }
      }
    }
    // Keep one exact representative so the first key for a collided tag can
    // still use the direct path.  Later keys sharing the tag are deliberately
    // classified as non-representatives by IsNonRepresentativeCollision().
    if (data->representatives.count(tag) == 0) {
      if (representative != nullptr) {
        data->representatives.emplace(tag, *representative);
      } else if (!group.second.empty()) {
        data->representatives.emplace(tag, group.second.begin()->first);
      }
    }
  }

  for (size_t change_index = 0; change_index < changes.size();
       ++change_index) {
    const auto& change = changes[change_index];
    const SlabKeyHash hash = hashes[change_index];
    const uint16_t tag = Tag(hash.high64);
    const bool colliding =
        (collision ? collision->tags : old_collision->tags).count(tag) != 0;
    if (colliding && !change.remove) {
      const std::string hash_key = HashKeyOf(hash);
      // Preserve only the last version of a colliding key in this update
      // batch; repeated versions must remain one dictionary entry.
      if (last_change[hash_key] != &change) continue;
    }

    // Once a tag is known to collide, its exact-hash directory is the sole
    // authority.  Do not try to insert another physical Cuckoo payload for a
    // later version: that would consume a second slot for the same key and
    // make repeated updates look like new entries.  Removals likewise must
    // erase the directory entry directly because FindPayload intentionally
    // does not search physical slots for a colliding tag.
    if (colliding) {
      const std::string hash_key = HashKeyOf(hash);
      auto* data = ensure_collision();
      auto it = data->entries.find(hash_key);
      if (it != data->entries.end()) {
        if (change.remove) {
          if (change.require_matching_kse && it->second != change.kse) continue;
          data->entries.erase(it);
          core_.RemoveEntry();
          auto rep_it = data->representatives.find(tag);
          if (rep_it != data->representatives.end() &&
              rep_it->second == hash_key) {
            data->representatives.erase(rep_it);
            // Promote a surviving exact entry so one key can retain the
            // direct path after the former representative is deleted.
            for (const auto& candidate : data->entries) {
              const SlabKeyHash candidate_hash =
                  HashFromKey(candidate.first);
              if (Tag(candidate_hash.high64) == tag) {
                data->representatives.emplace(tag, candidate.first);
                break;
              }
            }
          }
        } else {
          it->second = change.kse;
        }
        continue;
      }
      // An older key with this tag may still occupy a normal Cuckoo slot.
      // The caller marks such updates explicitly; probe and update that slot
      // instead of creating a second logical entry in the exception map.
      if (change.key_exists) {
        uint64_t existing_index = 0;
        bool existing_stash = false;
        const bool existing = FindPayload(hash, tag, &existing_index,
                                           &existing_stash);
        if (existing) {
          const uint32_t payload = Pack(tag, change.kse);
          if (existing_stash) {
            const uint32_t signature = Signature(hash);
            core_.StoreStash(static_cast<uint32_t>(existing_index),
                             (static_cast<uint64_t>(signature) << 32) | payload);
          } else {
            core_.StoreSlot(existing_index, payload);
          }
          continue;
        }
      }
      if (change.remove) {
        continue;
      }
      // New keys sharing a tag use the exact side directory. Normal Cuckoo
      // slots remain the fixed 16-bit-tag + 16-bit-KSE payload.
      data->entries.emplace(hash_key, change.kse);
      core_.AddEntry();
      continue;
    }

    uint64_t index = 0;
    bool in_stash = false;
    const bool found = !colliding && FindPayload(hash, tag, &index, &in_stash);
    if (change.remove) {
      if (!found) continue;
      const uint32_t existing =
          in_stash ? static_cast<uint32_t>(
                         core_.LoadStash(static_cast<uint32_t>(index)))
                   : core_.LoadSlot(index);
      if (change.require_matching_kse &&
          static_cast<KSE>(existing & 0xffffu) != change.kse) {
        continue;
      }
      if (in_stash) {
        // Preserve the open-addressing probe chain. A zero-signature
        // tombstone is skipped by lookup and reused by insertion.
        core_.StoreStash(static_cast<uint32_t>(index), 1);
        core_.RemoveStashEntry();
      } else {
        core_.StoreSlot(index, 0);
      }
      core_.RemoveEntry();
      const auto rep_it = old_collision->representatives.find(tag);
      if (rep_it != old_collision->representatives.end() &&
          rep_it->second == HashKeyOf(hash)) {
        auto* data = ensure_collision();
        data->representatives.erase(tag);
      }
      continue;
    }

    const uint32_t payload = Pack(tag, change.kse);
    if (found) {
      if (in_stash) {
        const uint32_t signature = Signature(hash);
        core_.StoreStash(static_cast<uint32_t>(index),
                         (static_cast<uint64_t>(signature) << 32) | payload);
      } else {
        core_.StoreSlot(index, payload);
      }
    } else {
      uint64_t fail_first = 0;
      uint64_t fail_second = 0;
      if (core_.InsertPayload(hash.low64, tag, payload, Signature(hash),
                              &fail_first, &fail_second)) {
        core_.AddEntry();
        auto* data = ensure_collision();
        if (data->tags.count(tag) == 0 &&
            data->representatives.count(tag) == 0) {
          data->representatives.emplace(tag, HashKeyOf(hash));
        }
      } else if (failures != nullptr) {
        // Attributable failure (docs/
        // epoch_get_and_cuckoo_capacity_design.md section 6.2): the whole
        // candidate bucket pair of this key cannot represent it, so both
        // buckets are reported for dirty marking. Later changes of the
        // batch still apply, so the missing-key set is exactly the failure
        // set.
        failures->push_back(InsertFailure{hash, fail_first, fail_second});
      } else {
        if (collision) {
          collision_data_ = std::shared_ptr<const CollisionData>(collision);
        }
        return Status::Incomplete(
            "route cuckoo: insert failed, capacity exhausted");
      }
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
  bytes += collision->tags.size() * sizeof(uint16_t);
  bytes += collision->entries.size() * (sizeof(std::string) + sizeof(KSE));
  bytes += collision->representatives.size() *
           (sizeof(uint16_t) + sizeof(std::string));
  for (const auto& entry : collision->entries) bytes += entry.first.capacity();
  for (const auto& entry : collision->representatives) {
    bytes += entry.second.capacity();
  }
  return bytes;
}

}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE

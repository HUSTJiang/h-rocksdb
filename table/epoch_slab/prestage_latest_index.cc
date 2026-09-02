// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.

#include "table/epoch_slab/prestage_latest_index.h"

#include <algorithm>
#include <cstring>

namespace ROCKSDB_NAMESPACE {
namespace epoch {

PrestageLatestIndex::PrestageLatestIndex(uint64_t hash_seed,
                                         uint64_t reserve_entries)
    : hash_seed_(hash_seed),
      capacity_(reserve_entries),
      core_(reserve_entries) {}

std::shared_ptr<PrestageLatestIndex> PrestageLatestIndex::Clone() const {
  auto result = std::make_shared<PrestageLatestIndex>();
  result->hash_seed_ = hash_seed_;
  result->capacity_ = capacity_;
  result->core_.CopyStateFrom(core_);
  result->collision_ = collision_;
  return result;
}

uint32_t PrestageLatestIndex::Fingerprint(const SlabKeyHash& hash) {
  // Top 28 bits of the XXH3-128 hash. Zero marks an empty slot; fold it to
  // one so every real key owns a nonzero fingerprint field.
  uint32_t fp = static_cast<uint32_t>(hash.high64 >> 36) & 0x0fffffffu;
  return fp == 0 ? 1u : fp;
}

uint32_t PrestageLatestIndex::Signature(const SlabKeyHash& hash) {
  uint32_t signature = static_cast<uint32_t>(hash.low64) ^
                       static_cast<uint32_t>(hash.low64 >> 32) ^
                       static_cast<uint32_t>(hash.high64) ^
                       static_cast<uint32_t>(hash.high64 >> 32);
  return signature == 0 ? 1 : signature;
}

bool PrestageLatestIndex::FindPayload(const SlabKeyHash& hash,
                                      uint32_t fingerprint,
                                      uint64_t* slot_index,
                                      bool* in_stash) const {
  const uint32_t match_bits = fingerprint << 4;
  const uint32_t match_mask = 0xfffffff0u;
  return core_.Find(hash.low64, static_cast<uint16_t>(fingerprint), match_bits,
                    match_mask, Signature(hash), slot_index, in_stash);
}

void PrestageLatestIndex::CandidateBuckets(const SlabKeyHash& hash, uint64_t* b1,
                                           uint64_t* b2) const {
  const uint32_t fp = Fingerprint(hash);
  core_.CandidateBuckets(hash.low64, static_cast<uint16_t>(fp), b1, b2);
}

PrestageLatestIndex::LookupResult PrestageLatestIndex::Lookup(
    const Slice& full_key, const SlabKeyHash& hash) const {
  const uint32_t fp = Fingerprint(hash);
  const auto git = collision_->groups.find(fp);
  if (git != collision_->groups.end()) {
    // The directory is the sole authority for a collided fingerprint. A
    // group miss proves the key is absent from the whole PreStage: any key
    // sharing this fingerprint would have been routed into the group at
    // insert time.
    auto it = git->second.find(full_key.ToString());
    if (it == git->second.end()) return LookupResult{};
    return LookupResult{true, it->second};
  }
  uint64_t index = 0;
  bool in_stash = false;
  if (!FindPayload(hash, fp, &index, &in_stash)) return LookupResult{};
  const uint32_t payload =
      in_stash
          ? static_cast<uint32_t>(core_.LoadStash(static_cast<uint32_t>(index)))
          : core_.LoadSlot(index);
  return LookupResult{true, payload & 0xfu};
}

bool PrestageLatestIndex::HasCollisionFingerprint(uint32_t fingerprint) const {
  return collision_->groups.count(fingerprint) != 0;
}

uint64_t PrestageLatestIndex::CollisionGroupCount() const {
  return collision_->groups.size();
}

uint64_t PrestageLatestIndex::CollisionKeyCount() const {
  uint64_t count = 0;
  for (const auto& group : collision_->groups) {
    count += group.second.size();
  }
  return count;
}

Status PrestageLatestIndex::Apply(const std::vector<Change>& changes) {
  return Apply(changes, nullptr);
}

Status PrestageLatestIndex::Apply(const std::vector<Change>& changes,
                                  std::vector<InsertFailure>* failures) {
  if (changes.empty()) return Status::OK();
  if (core_.bucket_count() == 0) {
    return Status::InvalidArgument("prestage index: zero-capacity update");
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

  // Detect fingerprint collisions against both this batch and keys published
  // by earlier batches, and migrate the old non-colliding physical payload of
  // a newly collided fingerprint into the exact directory before the batch
  // applies.
  const auto old_collision = collision_;
  std::shared_ptr<CollisionData> collision;
  auto ensure_collision = [&]() -> CollisionData* {
    if (!collision) {
      collision = std::make_shared<CollisionData>(*old_collision);
    }
    return collision.get();
  };
  {
    std::unordered_map<uint32_t,
                       std::unordered_map<std::string, const Change*>>
        by_fp;
    for (size_t i = 0; i < changes.size(); ++i) {
      by_fp[Fingerprint(hashes[i])][changes[i].key] = &changes[i];
    }
    for (const auto& group : by_fp) {
      const uint32_t fp = group.first;
      const auto rep_it = old_collision->representatives.find(fp);
      const std::string* representative =
          rep_it == old_collision->representatives.end() ? nullptr
                                                         : &rep_it->second;
      bool has_collision = group.second.size() > 1 ||
                           old_collision->groups.count(fp) != 0;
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
      if (representative != nullptr &&
          data->groups[fp].count(*representative) == 0) {
        // Recompute the representative's hash from its full key and the
        // index seed: it is the only physical entry with this fingerprint.
        const SlabKeyHash rep_hash = SlabHash(*representative, hash_seed_);
        uint64_t index = 0;
        bool in_stash = false;
        if (FindPayload(rep_hash, fp, &index, &in_stash)) {
          const uint32_t payload =
              in_stash ? static_cast<uint32_t>(
                             core_.LoadStash(static_cast<uint32_t>(index)))
                       : core_.LoadSlot(index);
          data->groups[fp].emplace(*representative, payload & 0xfu);
          if (in_stash) {
            core_.StoreStash(static_cast<uint32_t>(index), 1);
            core_.RemoveStashEntry();
          } else {
            core_.StoreSlot(index, 0);
          }
        }
      }
      // Create the group even when the representative carried no physical
      // entry: every later key with this fingerprint must go to the
      // directory.
      data->groups[fp];
    }
  }

  for (size_t change_index = 0; change_index < changes.size(); ++change_index) {
    const auto& change = changes[change_index];
    const SlabKeyHash hash = hashes[change_index];
    const uint32_t fp = Fingerprint(hash);
    const bool colliding =
        (collision ? collision->groups : old_collision->groups).count(fp) != 0;
    if (colliding) {
      auto* data = ensure_collision();
      auto& group = data->groups[fp];
      auto it = group.find(change.key);
      if (it != group.end()) {
        it->second = change.slot;
      } else {
        group.emplace(change.key, change.slot);
        core_.AddEntry();
      }
      continue;
    }

    uint64_t index = 0;
    bool in_stash = false;
    const bool found = FindPayload(hash, fp, &index, &in_stash);
    const uint32_t payload = Pack(fp, change.slot);
    if (found) {
      if (in_stash) {
        core_.StoreStash(static_cast<uint32_t>(index),
                         (static_cast<uint64_t>(Signature(hash)) << 32) |
                             payload);
      } else {
        core_.StoreSlot(index, payload);
      }
    } else {
      uint64_t fail_first = 0;
      uint64_t fail_second = 0;
      if (core_.InsertPayload(hash.low64, static_cast<uint16_t>(fp), payload,
                              Signature(hash), &fail_first, &fail_second)) {
        core_.AddEntry();
        auto* data = ensure_collision();
        if (data->groups.count(fp) == 0 &&
            data->representatives.count(fp) == 0) {
          data->representatives.emplace(fp, change.key);
        }
      } else if (failures != nullptr) {
        failures->push_back(InsertFailure{hash, fail_first, fail_second});
      } else {
        if (collision) {
          collision_ = std::shared_ptr<const CollisionData>(collision);
        }
        return Status::Incomplete(
            "prestage cuckoo: insert failed, capacity exhausted");
      }
    }
  }
  if (collision) {
    collision_ = std::shared_ptr<const CollisionData>(collision);
  }
  return Status::OK();
}

uint64_t PrestageLatestIndex::EstimatedBytes() const {
  if (core_.bucket_count() == 0) return sizeof(*this);
  uint64_t bytes = sizeof(*this) + core_.EstimatedBytes();
  for (const auto& group : collision_->groups) {
    bytes +=
        sizeof(uint32_t) +
        group.second.size() * (sizeof(std::string) + sizeof(uint32_t));
    for (const auto& item : group.second) bytes += item.first.capacity();
  }
  bytes += collision_->representatives.size() *
           (sizeof(uint32_t) + sizeof(std::string));
  for (const auto& item : collision_->representatives) {
    bytes += item.second.capacity();
  }
  return bytes;
}

}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE

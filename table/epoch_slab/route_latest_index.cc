// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.

#include "table/epoch_slab/route_latest_index.h"

#include <algorithm>
#include <array>
#include <cassert>
#include <cstring>

namespace ROCKSDB_NAMESPACE {
namespace epoch {

namespace {
uint64_t FastRange64(uint64_t value, uint64_t range) {
  return static_cast<uint64_t>((static_cast<unsigned __int128>(value) * range) >>
                               64);
}

uint64_t MixTag(uint16_t tag) {
  uint64_t x = static_cast<uint64_t>(tag) + 0x9e3779b97f4a7c15ull;
  x ^= x >> 30;
  x *= 0xbf58476d1ce4e5b9ull;
  x ^= x >> 27;
  x *= 0x94d049bb133111ebull;
  return x ^ (x >> 31);
}
}  // namespace

std::string RouteLatestIndex::HashKey(const SlabKeyHash& hash) {
  std::string key(sizeof(hash.low64) + sizeof(hash.high64), '\0');
  std::memcpy(key.data(), &hash.low64, sizeof(hash.low64));
  std::memcpy(key.data() + sizeof(hash.low64), &hash.high64,
              sizeof(hash.high64));
  return key;
}

SlabKeyHash RouteLatestIndex::HashFromKey(const std::string& key) {
  SlabKeyHash hash{0, 0};
  if (key.size() != sizeof(hash.low64) + sizeof(hash.high64)) return hash;
  std::memcpy(&hash.low64, key.data(), sizeof(hash.low64));
  std::memcpy(&hash.high64, key.data() + sizeof(hash.low64),
              sizeof(hash.high64));
  return hash;
}

RouteLatestIndex::RouteLatestIndex(uint64_t hash_seed,
                                   uint64_t reserve_entries)
    : hash_seed_(hash_seed), capacity_(reserve_entries) {
  if (reserve_entries == 0) return;
  // Target load factor 0.90 (docs/epoch_get_and_cuckoo_capacity_design.md
  // section 7.1): 4 slots per bucket, so buckets = C / (4 * 0.90). Relocation
  // failures at this fill are attributable and handled by the trust machine;
  // the payload stays exactly 4 B/key.
  bucket_count_ =
      std::max<uint64_t>(2, (reserve_entries * 10 + 35) / 36);
  slot_count_ = bucket_count_ * kSlotsPerBucket;
}

std::shared_ptr<RouteLatestIndex> RouteLatestIndex::Clone() const {
  auto result = std::make_shared<RouteLatestIndex>();
  result->hash_seed_ = hash_seed_;
  result->capacity_ = capacity_;
  result->bucket_count_ = bucket_count_;
  result->slot_count_ = slot_count_;
  result->slot_root_ = slot_root_;
  result->stash_root_ = stash_root_;
  result->entry_count_ = entry_count_;
  result->stash_entries_ = stash_entries_;
  result->collision_data_ = collision_data_;
  return result;
}

void RouteLatestIndex::CandidateBuckets(const SlabKeyHash& hash, uint64_t* b1,
                                        uint64_t* b2) const {
  const uint64_t first = FirstBucket(hash.low64);
  *b1 = first;
  *b2 = AlternateBucket(first, Tag(hash.high64));
}

uint32_t RouteLatestIndex::LoadSlot(uint64_t index) const {
  if (index >= slot_count_) return 0;
  const uint32_t chunk = static_cast<uint32_t>(index / kChunkSlots);
  const uint32_t leaf_index = (chunk >> 8) & 0xffu;
  const uint32_t mid_index = (chunk >> 16) & 0xffu;
  const uint32_t chunk_index = chunk & 0xffu;
  const SlotRoot* root = mutable_slot_root_ != nullptr
                             ? mutable_slot_root_.get()
                             : slot_root_.get();
  if (root == nullptr) return 0;
  const auto& mid = root->mids[mid_index];
  if (!mid) return 0;
  const auto& leaf = mid->leaves[leaf_index];
  if (!leaf) return 0;
  const auto& value = leaf->chunks[chunk_index];
  return value ? (*value).values[index % kChunkSlots] : 0;
}

uint64_t RouteLatestIndex::LoadStash(uint32_t index) const {
  if (index >= kStashSlots) return 0;
  const uint32_t chunk = index / kChunkSlots;
  const uint32_t leaf_index = (chunk >> 8) & 0xffu;
  const uint32_t mid_index = (chunk >> 16) & 0xffu;
  const uint32_t chunk_index = chunk & 0xffu;
  const StashRoot* root = mutable_stash_root_ != nullptr
                              ? mutable_stash_root_.get()
                              : stash_root_.get();
  if (root == nullptr) return 0;
  const auto& mid = root->mids[mid_index];
  if (!mid) return 0;
  const auto& leaf = mid->leaves[leaf_index];
  if (!leaf) return 0;
  const auto& value = leaf->chunks[chunk_index];
  return value ? (*value).values[index % kChunkSlots] : 0;
}

void RouteLatestIndex::StoreSlot(uint64_t index, uint32_t value) {
  if (mutable_slot_root_ == nullptr) {
    mutable_slot_root_ = slot_root_ ? std::make_shared<SlotRoot>(*slot_root_)
                                    : std::make_shared<SlotRoot>();
  }
  const uint32_t chunk = static_cast<uint32_t>(index / kChunkSlots);
  const uint32_t leaf_index = (chunk >> 8) & 0xffu;
  const uint32_t mid_index = (chunk >> 16) & 0xffu;
  const uint32_t chunk_index = chunk & 0xffu;
  auto& mid = mutable_slot_mids_[mid_index];
  if (!mid) {
    const auto old = slot_root_ ? slot_root_->mids[mid_index] : nullptr;
    mid = old ? std::make_shared<SlotMid>(*old) : std::make_shared<SlotMid>();
    mutable_slot_root_->mids[mid_index] = mid;
  }
  const uint32_t leaf_key = (mid_index << 8) | leaf_index;
  auto& leaf = mutable_slot_leaves_[leaf_key];
  if (!leaf) {
    const auto old = mid->leaves[leaf_index];
    leaf = old ? std::make_shared<SlotLeaf>(*old)
               : std::make_shared<SlotLeaf>();
    mid->leaves[leaf_index] = leaf;
  }
  auto& copy = mutable_slot_copies_[chunk];
  if (!copy) {
    const auto old = leaf->chunks[chunk_index];
    copy = old ? std::make_shared<SlotChunk>(*old)
               : std::make_shared<SlotChunk>();
    leaf->chunks[chunk_index] = copy;
  }
  copy->values[index % kChunkSlots] = value;
}

void RouteLatestIndex::StoreStash(uint32_t index, uint64_t value) {
  if (mutable_stash_root_ == nullptr) {
    mutable_stash_root_ = stash_root_ ? std::make_shared<StashRoot>(*stash_root_)
                                      : std::make_shared<StashRoot>();
  }
  const uint32_t chunk = index / kChunkSlots;
  const uint32_t leaf_index = (chunk >> 8) & 0xffu;
  const uint32_t mid_index = (chunk >> 16) & 0xffu;
  const uint32_t chunk_index = chunk & 0xffu;
  auto& mid = mutable_stash_mids_[mid_index];
  if (!mid) {
    const auto old = stash_root_ ? stash_root_->mids[mid_index] : nullptr;
    mid = old ? std::make_shared<StashMid>(*old)
              : std::make_shared<StashMid>();
    mutable_stash_root_->mids[mid_index] = mid;
  }
  const uint32_t leaf_key = (mid_index << 8) | leaf_index;
  auto& leaf = mutable_stash_leaves_[leaf_key];
  if (!leaf) {
    const auto old = mid->leaves[leaf_index];
    leaf = old ? std::make_shared<StashLeaf>(*old)
               : std::make_shared<StashLeaf>();
    mid->leaves[leaf_index] = leaf;
  }
  auto& copy = mutable_stash_copies_[chunk];
  if (!copy) {
    const auto old = leaf->chunks[chunk_index];
    copy = old ? std::make_shared<StashChunk>(*old)
               : std::make_shared<StashChunk>();
    leaf->chunks[chunk_index] = copy;
  }
  copy->values[index % kChunkSlots] = value;
}

void RouteLatestIndex::BeginMutation() {
  mutable_slot_root_.reset();
  mutable_slot_mids_.clear();
  mutable_slot_leaves_.clear();
  mutable_slot_copies_.clear();
  mutable_stash_root_.reset();
  mutable_stash_mids_.clear();
  mutable_stash_leaves_.clear();
  mutable_stash_copies_.clear();
}

void RouteLatestIndex::EndMutation() {
  if (mutable_slot_root_) slot_root_ = std::move(mutable_slot_root_);
  if (mutable_stash_root_) stash_root_ = std::move(mutable_stash_root_);
  mutable_slot_mids_.clear();
  mutable_slot_leaves_.clear();
  mutable_slot_copies_.clear();
  mutable_stash_mids_.clear();
  mutable_stash_leaves_.clear();
  mutable_stash_copies_.clear();
}

uint16_t RouteLatestIndex::Tag(uint64_t high64) const {
  uint16_t tag = TagFromHigh64(high64, SlabTagMode::kAligned16);
  // Zero represents an empty slot. Folding it to one retains a full aligned
  // 16-bit field while avoiding a separate occupancy bitmap.
  return tag == 0 ? 1 : tag;
}

uint64_t RouteLatestIndex::FirstBucket(uint64_t low64) const {
  return FastRange64(low64, bucket_count_);
}

uint64_t RouteLatestIndex::AlternateBucket(uint64_t bucket,
                                            uint16_t tag) const {
  const uint64_t pivot = FastRange64(MixTag(tag), bucket_count_);
  // This modular reflection is an involution for arbitrary bucket_count_:
  // AlternateBucket(AlternateBucket(b, tag), tag) == b.
  return pivot >= bucket ? pivot - bucket : pivot + bucket_count_ - bucket;
}

uint32_t RouteLatestIndex::Signature(const SlabKeyHash& hash) {
  uint32_t signature = static_cast<uint32_t>(hash.low64) ^
                       static_cast<uint32_t>(hash.low64 >> 32) ^
                       static_cast<uint32_t>(hash.high64) ^
                       static_cast<uint32_t>(hash.high64 >> 32);
  return signature == 0 ? 1 : signature;
}

uint32_t RouteLatestIndex::StashIndex(uint32_t signature) {
  return static_cast<uint32_t>((signature * 0x9e3779b1u) >> 24);
}

bool RouteLatestIndex::FindPayload(const SlabKeyHash& hash, uint16_t tag,
                                   uint64_t* slot_index,
                                   bool* in_stash) const {
  if (bucket_count_ == 0) return false;
  const uint32_t signature = Signature(hash);
  if (stash_entries_ != 0) {
    const uint32_t start = StashIndex(signature);
    for (uint32_t probe = 0; probe < kStashSlots; ++probe) {
      const uint32_t index = (start + probe) % kStashSlots;
      const uint64_t stash_value = LoadStash(index);
      if (stash_value == 0) break;
      if (static_cast<uint32_t>(stash_value >> 32) == signature) {
        *slot_index = index;
        *in_stash = true;
        return true;
      }
    }
  }

  const uint64_t first = FirstBucket(hash.low64);
  const uint64_t second = AlternateBucket(first, tag);
  for (uint32_t i = 0; i < kSlotsPerBucket; ++i) {
    const uint64_t index = SlotIndex(first, i);
    if (PayloadTag(LoadSlot(index)) == tag) {
      *slot_index = index;
      *in_stash = false;
      return true;
    }
  }
  if (second != first) {
    for (uint32_t i = 0; i < kSlotsPerBucket; ++i) {
      const uint64_t index = SlotIndex(second, i);
      if (PayloadTag(LoadSlot(index)) == tag) {
        *slot_index = index;
        *in_stash = false;
        return true;
      }
    }
  }
  return false;
}

SlabLookupResult RouteLatestIndex::Lookup(const Slice& /*key*/,
                                          const SlabKeyHash& hash) const {
  const uint16_t tag = Tag(hash.high64);
  const auto& collision = collision_data_;
  if (collision->tags.count(tag) != 0) {
    auto it = collision->entries.find(HashKey(hash));
    if (it == collision->entries.end()) return {};
    return SlabLookupResult{true, it->second};
  }
  uint64_t index = 0;
  bool in_stash = false;
  if (!FindPayload(hash, tag, &index, &in_stash)) return {};
  const uint32_t payload =
      in_stash
          ? static_cast<uint32_t>(LoadStash(static_cast<uint32_t>(index)))
          : LoadSlot(index);
  return SlabLookupResult{true, PayloadKse(payload)};
}

bool RouteLatestIndex::HasCollisionTag(uint16_t tag) const {
  const auto& collision = collision_data_;
  return collision->tags.count(tag) != 0;
}

bool RouteLatestIndex::IsNonRepresentativeCollision(
    const Slice& key, const SlabKeyHash& hash) const {
  (void)key;
  const uint16_t tag = Tag(hash.high64);
  const auto& collision = collision_data_;
  if (collision->tags.count(tag) == 0) return false;
  const auto it = collision->representatives.find(tag);
  if (it == collision->representatives.end()) return true;
  return it->second != HashKey(hash);
}

bool RouteLatestIndex::InsertIntoBuckets(uint64_t first, uint64_t second,
                                         uint32_t payload) {
  for (uint32_t i = 0; i < kSlotsPerBucket; ++i) {
    const uint64_t index = SlotIndex(first, i);
    if (LoadSlot(index) == 0) {
      StoreSlot(index, payload);
      return true;
    }
  }
  if (second != first) {
    for (uint32_t i = 0; i < kSlotsPerBucket; ++i) {
      const uint64_t index = SlotIndex(second, i);
      if (LoadSlot(index) == 0) {
        StoreSlot(index, payload);
        return true;
      }
    }
  }

  struct SearchNode {
    uint64_t bucket;
    int32_t parent;
    uint64_t parent_slot;
  };
  std::array<SearchNode, kMaxRelocationBuckets> queue{};
  uint32_t head = 0;
  uint32_t tail = 0;
  queue[tail++] = SearchNode{first, -1, 0};
  if (second != first) queue[tail++] = SearchNode{second, -1, 0};

  while (head < tail) {
    const uint32_t node_index = head++;
    const uint64_t bucket = queue[node_index].bucket;
    for (uint32_t i = 0; i < kSlotsPerBucket; ++i) {
      const uint64_t source = SlotIndex(bucket, i);
      const uint32_t occupied = LoadSlot(source);
      const uint64_t alternate =
          AlternateBucket(bucket, PayloadTag(occupied));
      bool visited = false;
      for (uint32_t n = 0; n < tail; ++n) {
        if (queue[n].bucket == alternate) {
          visited = true;
          break;
        }
      }
      if (visited || tail == queue.size()) continue;
      const uint32_t child = tail;
      queue[tail++] = SearchNode{alternate, static_cast<int32_t>(node_index),
                                 source};
      for (uint32_t j = 0; j < kSlotsPerBucket; ++j) {
        uint64_t empty = SlotIndex(alternate, j);
        if (LoadSlot(empty) != 0) continue;
        int32_t current = static_cast<int32_t>(child);
        while (queue[current].parent >= 0) {
          const uint64_t from = queue[current].parent_slot;
          StoreSlot(empty, LoadSlot(from));
          empty = from;
          current = queue[current].parent;
        }
        StoreSlot(empty, payload);
        return true;
      }
    }
  }
  return false;
}

bool RouteLatestIndex::InsertPayload(const SlabKeyHash& hash, uint32_t payload,
                                     uint64_t* out_first,
                                     uint64_t* out_second) {
  const uint64_t first = FirstBucket(hash.low64);
  const uint64_t second = AlternateBucket(first, PayloadTag(payload));
  *out_first = first;
  *out_second = second;
  if (InsertIntoBuckets(first, second, payload)) return true;

  const uint32_t signature = Signature(hash);
  const uint32_t start = StashIndex(signature);
  const uint64_t packed = (static_cast<uint64_t>(signature) << 32) | payload;
  for (uint32_t probe = 0; probe < kStashSlots; ++probe) {
    const uint32_t index = (start + probe) % kStashSlots;
    uint64_t previous = LoadStash(index);
    // A value with a zero signature is a reusable tombstone left by delete;
    // unlike an empty cell it must not terminate a probe sequence.
    if (previous == 0 || static_cast<uint32_t>(previous >> 32) == 0) {
      StoreStash(index, packed);
      ++stash_entries_;
      return true;
    }
    if (static_cast<uint32_t>(previous >> 32) == signature) {
      StoreStash(index, packed);
      return true;
    }
  }
  // A route that exhausts both buckets and the bounded overflow is beyond the
  // configured capacity. Keep the previous entry rather than overwriting it.
  return false;
}

Status RouteLatestIndex::Apply(const std::vector<Change>& changes) {
  return Apply(changes, nullptr);
}

Status RouteLatestIndex::Apply(const std::vector<Change>& changes,
                               std::vector<InsertFailure>* failures) {
  if (changes.empty()) return Status::OK();
  if (bucket_count_ == 0) {
    return Status::InvalidArgument("route latest index: zero-capacity update");
  }
  BeginMutation();
  struct MutationGuard {
    RouteLatestIndex* index;
    ~MutationGuard() { index->EndMutation(); }
  } mutation_guard{this};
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
    const std::string hash_key = HashKey(hash);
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
                            LoadStash(static_cast<uint32_t>(old_slot)))
                      : LoadSlot(old_slot);
        data->entries.emplace(*representative, PayloadKse(payload));
        if (old_stash) {
          StoreStash(static_cast<uint32_t>(old_slot), 1);
          --stash_entries_;
        } else {
          StoreSlot(old_slot, 0);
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
      const std::string hash_key = HashKey(hash);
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
      const std::string hash_key = HashKey(hash);
      auto* data = ensure_collision();
      auto it = data->entries.find(hash_key);
      if (it != data->entries.end()) {
        if (change.remove) {
          if (change.require_matching_kse && it->second != change.kse) continue;
          data->entries.erase(it);
          --entry_count_;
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
            StoreStash(static_cast<uint32_t>(existing_index),
                       (static_cast<uint64_t>(signature) << 32) | payload);
          } else {
            StoreSlot(existing_index, payload);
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
      ++entry_count_;
      continue;
    }

    uint64_t index = 0;
    bool in_stash = false;
    const bool found = !colliding && FindPayload(hash, tag, &index, &in_stash);
    if (change.remove) {
      if (!found) continue;
      const uint32_t existing =
          in_stash ? static_cast<uint32_t>(LoadStash(static_cast<uint32_t>(index)))
                   : LoadSlot(index);
      if (change.require_matching_kse &&
          PayloadKse(existing) != change.kse) {
        continue;
      }
      if (in_stash) {
        // Preserve the open-addressing probe chain. A zero-signature
        // tombstone is skipped by lookup and reused by insertion.
        StoreStash(static_cast<uint32_t>(index), 1);
        --stash_entries_;
      } else {
        StoreSlot(index, 0);
      }
      --entry_count_;
      const auto rep_it = old_collision->representatives.find(tag);
      if (rep_it != old_collision->representatives.end() &&
          rep_it->second == HashKey(hash)) {
        auto* data = ensure_collision();
        data->representatives.erase(tag);
      }
      continue;
    }

    const uint32_t payload = Pack(tag, change.kse);
    if (found) {
      if (in_stash) {
        const uint32_t signature = Signature(hash);
        StoreStash(static_cast<uint32_t>(index),
                   (static_cast<uint64_t>(signature) << 32) | payload);
      } else {
        StoreSlot(index, payload);
      }
    } else {
      uint64_t fail_first = 0;
      uint64_t fail_second = 0;
      if (InsertPayload(hash, payload, &fail_first, &fail_second)) {
        ++entry_count_;
        auto* data = ensure_collision();
        if (data->tags.count(tag) == 0 &&
            data->representatives.count(tag) == 0) {
          data->representatives.emplace(tag, HashKey(hash));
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
  if (bucket_count_ == 0) return sizeof(*this);
  const auto& collision = collision_data_;
  uint64_t bytes = sizeof(*this) + slot_count_ * sizeof(uint32_t) +
                   kStashSlots * sizeof(uint64_t);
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

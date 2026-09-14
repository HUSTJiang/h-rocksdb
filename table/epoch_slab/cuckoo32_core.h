// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//
// Generic route-local Cuckoo core with opaque slot storage.
// storage of kEntryBytes per entry (4 for legacy generic tables, 3 for the
// 24-bit handle-locator entries: 16-bit fingerprint + 8-bit handle code),
// 4-slot buckets with two-bucket probing, involutive alternate-bucket
// reflection, bounded relocation search, bounded open-addressed stash,
// chunk-level copy-on-write publication, and attributable insertion-failure
// bucket reporting.
//
// Slots are stored packed (memcpy-based, never an unaligned uint32_t*): a
// 4-slot handle bucket is 12 bytes, 4-byte aligned, zero padding. The all-zero
// entry keeps meaning "empty" for every width (no valid pack produces zero:
// the fingerprint/tag is folded away from zero and the handle code is
// handle + 1).
//
// The core never interprets the payload. A wrapper supplies, per key:
//   * the first bucket input (hash.low64),
//   * a 16-bit hint that must be recoverable from the stored entry
//     (Traits::HintOf) and drives the alternate-bucket reflection during
//     relocation,
//   * a match (bits, mask) pair that identifies the key's own entry,
//   * a 32-bit stash signature.
// Wrapper-specific semantics (fingerprint/handle encodings, trust machines)
// live entirely in the wrappers.

#pragma once

#include <algorithm>
#include <array>
#include <cstdint>
#include <cstring>
#include <memory>
#include <unordered_map>

#include "rocksdb/rocksdb_namespace.h"

namespace ROCKSDB_NAMESPACE {
namespace epoch {

inline uint64_t CuckooFastRange64(uint64_t value, uint64_t range) {
  return static_cast<uint64_t>((static_cast<unsigned __int128>(value) * range) >>
                               64);
}

inline uint64_t CuckooMixHint(uint16_t hint) {
  uint64_t x = static_cast<uint64_t>(hint) + 0x9e3779b97f4a7c15ull;
  x ^= x >> 30;
  x *= 0xbf58476d1ce4e5b9ull;
  x ^= x >> 27;
  x *= 0x94d049bb133111ebull;
  return x ^ (x >> 31);
}

template <class Traits, uint32_t kEntryBytes = 4>
class Cuckoo32Core {
  static_assert(kEntryBytes >= 1 && kEntryBytes <= 4,
                "cuckoo slot width must be 1..4 bytes");
 public:
  static constexpr uint32_t kSlotsPerBucket = 4;
  // Overflow is an open-addressed set, not a direct-mapped cell (a
  // direct-mapped stash silently overwrites colliding signatures).
  static constexpr uint32_t kStashSlots = 1024;
  static constexpr uint32_t kMaxRelocationBuckets = 512;
  static constexpr uint32_t kChunkSlots = 64;

  struct InsertFailure {
    uint64_t first_bucket = 0;
    uint64_t second_bucket = 0;
  };

  explicit Cuckoo32Core(uint64_t reserve_entries) {
    if (reserve_entries == 0) return;
    // Target load factor 0.90: buckets = C / (4 * 0.90).
    bucket_count_ = std::max<uint64_t>(2, (reserve_entries * 10 + 35) / 36);
    slot_count_ = bucket_count_ * kSlotsPerBucket;
  }

  Cuckoo32Core() = default;

  void CopyStateFrom(const Cuckoo32Core& other) {
    bucket_count_ = other.bucket_count_;
    slot_count_ = other.slot_count_;
    slot_root_ = other.slot_root_;
    stash_root_ = other.stash_root_;
    entry_count_ = other.entry_count_;
    stash_entries_ = other.stash_entries_;
  }

  uint64_t NumEntries() const { return entry_count_; }
  uint64_t StashEntries() const { return stash_entries_; }
  uint64_t bucket_count() const { return bucket_count_; }
  uint64_t slot_count() const { return slot_count_; }

  // Entry bookkeeping driven by the wrappers: a logical entry may live in a
  // physical slot or in the wrapper's side directory; migrating between them
  // keeps the count unchanged, while inserts/removes adjust it. Stash entries
  // are tracked separately (the wrapper leaves zero-signature tombstones).
  void AddEntry() { ++entry_count_; }
  void RemoveEntry() { --entry_count_; }
  void RemoveStashEntry() { --stash_entries_; }

  uint64_t FirstBucket(uint64_t hash_low64) const {
    return CuckooFastRange64(hash_low64, bucket_count_);
  }
  // Involution for arbitrary bucket_count_: reflecting twice returns the
  // original bucket.
  uint64_t AlternateBucket(uint64_t bucket, uint16_t hint) const {
    const uint64_t pivot =
        CuckooFastRange64(CuckooMixHint(hint), bucket_count_);
    return pivot >= bucket ? pivot - bucket : pivot + bucket_count_ - bucket;
  }
  void CandidateBuckets(uint64_t hash_low64, uint16_t hint, uint64_t* b1,
                        uint64_t* b2) const {
    const uint64_t first = FirstBucket(hash_low64);
    *b1 = first;
    *b2 = AlternateBucket(first, hint);
  }

  // Probes the stash by 32-bit signature first, then both candidate buckets
  // for an entry matching (entry & match_mask) == match_bits.
  bool Find(uint64_t hash_low64, uint16_t hint, uint32_t match_bits,
            uint32_t match_mask, uint32_t signature, uint64_t* index,
            bool* in_stash) const {
    if (bucket_count_ == 0) return false;
    if (stash_entries_ != 0 && StashFind(signature, index, in_stash)) {
      return true;
    }
    const uint64_t first = FirstBucket(hash_low64);
    const uint64_t second = AlternateBucket(first, hint);
    return FindInBuckets(match_bits, match_mask, first, second, index,
                         in_stash);
  }

  // Find() with the two candidate buckets precomputed by the caller. The
  // read hot path needs them for the dirty-bitset check anyway, so the
  // FastRange64/MixHint recomputation here would be pure overhead.
  bool FindBuckets(uint32_t match_bits, uint32_t match_mask,
                   uint32_t signature, uint64_t first, uint64_t second,
                   uint64_t* index, bool* in_stash) const {
    if (bucket_count_ == 0) return false;
    if (stash_entries_ != 0 && StashFind(signature, index, in_stash)) {
      return true;
    }
    return FindInBuckets(match_bits, match_mask, first, second, index,
                         in_stash);
  }

  // Inserts with bounded relocation. Returns false when both buckets and the
  // stash are exhausted; the candidate bucket pair is reported for dirty
  // marking (attributable failure).
  bool InsertPayload(uint64_t hash_low64, uint16_t hint, uint32_t payload,
                     uint32_t signature, uint64_t* out_first,
                     uint64_t* out_second) {
    const uint64_t first = FirstBucket(hash_low64);
    const uint64_t second = AlternateBucket(first, hint);
    *out_first = first;
    *out_second = second;
    if (InsertIntoBuckets(first, second, payload)) return true;

    const uint32_t start = StashIndex(signature);
    const uint64_t packed = (static_cast<uint64_t>(signature) << 32) | payload;
    for (uint32_t probe = 0; probe < kStashSlots; ++probe) {
      const uint32_t index = (start + probe) % kStashSlots;
      uint64_t previous = LoadStash(index);
      // A value with a zero signature is a reusable tombstone left by an
      // erase; unlike an empty cell it must not terminate the probe chain.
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
    return false;
  }

  static uint32_t StashIndex(uint32_t signature) {
    return static_cast<uint32_t>((signature * 0x9e3779b1u) >> 24);
  }

  uint64_t SlotIndex(uint64_t bucket, uint32_t offset) const {
    return bucket * kSlotsPerBucket + offset;
  }

  // ---- raw slot/stash primitives (used by wrappers for migration, in-place
  // updates and stash tombstones) ----

  uint32_t LoadSlot(uint64_t index) const {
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
    if (!value) return 0;
    const uint8_t* p = (*value).bytes.data() + (index % kChunkSlots) * kEntryBytes;
    uint32_t entry = 0;
    for (uint32_t i = 0; i < kEntryBytes; ++i) {
      entry |= static_cast<uint32_t>(p[i]) << (8 * i);
    }
    return entry;
  }

  uint64_t LoadStash(uint32_t index) const {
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

  void StoreSlot(uint64_t index, uint32_t value) {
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
      leaf = old ? std::make_shared<SlotLeaf>(*old) : std::make_shared<SlotLeaf>();
      mid->leaves[leaf_index] = leaf;
    }
    auto& copy = mutable_slot_copies_[chunk];
    if (!copy) {
      const auto old = leaf->chunks[chunk_index];
      copy = old ? std::make_shared<SlotChunk>(*old) : std::make_shared<SlotChunk>();
      leaf->chunks[chunk_index] = copy;
    }
    uint8_t* p = copy->bytes.data() + (index % kChunkSlots) * kEntryBytes;
    for (uint32_t i = 0; i < kEntryBytes; ++i) {
      p[i] = static_cast<uint8_t>(value >> (8 * i));
    }
  }

  void StoreStash(uint32_t index, uint64_t value) {
    if (mutable_stash_root_ == nullptr) {
      mutable_stash_root_ =
          stash_root_ ? std::make_shared<StashRoot>(*stash_root_)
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

  void BeginMutation() {
    mutable_slot_root_.reset();
    mutable_slot_mids_.clear();
    mutable_slot_leaves_.clear();
    mutable_slot_copies_.clear();
    mutable_stash_root_.reset();
    mutable_stash_mids_.clear();
    mutable_stash_leaves_.clear();
    mutable_stash_copies_.clear();
  }

  void EndMutation() {
    if (mutable_slot_root_) slot_root_ = std::move(mutable_slot_root_);
    if (mutable_stash_root_) stash_root_ = std::move(mutable_stash_root_);
    mutable_slot_mids_.clear();
    mutable_slot_leaves_.clear();
    mutable_slot_copies_.clear();
    mutable_stash_mids_.clear();
    mutable_stash_leaves_.clear();
    mutable_stash_copies_.clear();
  }

  uint64_t EstimatedBytes() const {
    if (bucket_count_ == 0) return sizeof(*this);
    return sizeof(*this) + slot_count_ * kEntryBytes +
           kStashSlots * sizeof(uint64_t);
  }

 private:
  struct SlotChunk {
    std::array<uint8_t, kChunkSlots * kEntryBytes> bytes{};
  };
  struct StashChunk {
    std::array<uint64_t, kChunkSlots> values{};
  };

  template <class Chunk>
  struct DirectoryLeaf {
    std::array<std::shared_ptr<const Chunk>, 256> chunks{};
  };
  template <class Chunk>
  struct DirectoryMid {
    std::array<std::shared_ptr<const DirectoryLeaf<Chunk>>, 256> leaves{};
  };
  template <class Chunk>
  struct DirectoryRoot {
    std::array<std::shared_ptr<const DirectoryMid<Chunk>>, 256> mids{};
  };
  using SlotLeaf = DirectoryLeaf<SlotChunk>;
  using SlotMid = DirectoryMid<SlotChunk>;
  using SlotRoot = DirectoryRoot<SlotChunk>;
  using StashLeaf = DirectoryLeaf<StashChunk>;
  using StashMid = DirectoryMid<StashChunk>;
  using StashRoot = DirectoryRoot<StashChunk>;

  bool InsertIntoBuckets(uint64_t first, uint64_t second, uint32_t payload) {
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
            AlternateBucket(bucket, Traits::HintOf(occupied));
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

  bool StashFind(uint32_t signature, uint64_t* index, bool* in_stash) const {
    const uint32_t start = StashIndex(signature);
    for (uint32_t probe = 0; probe < kStashSlots; ++probe) {
      const uint32_t idx = (start + probe) % kStashSlots;
      const uint64_t stash_value = LoadStash(idx);
      if (stash_value == 0) break;
      if (static_cast<uint32_t>(stash_value >> 32) == signature) {
        *index = idx;
        *in_stash = true;
        return true;
      }
    }
    return false;
  }

  bool FindInBuckets(uint32_t match_bits, uint32_t match_mask, uint64_t first,
                     uint64_t second, uint64_t* index, bool* in_stash) const {
    const uint8_t* first_bytes = LoadBucketBytes(first);
    if (MatchBucketBytes(first_bytes, first, match_bits, match_mask, index,
                         in_stash)) {
      return true;
    }
    if (second != first) {
      const uint8_t* second_bytes = LoadBucketBytes(second);
      if (MatchBucketBytes(second_bytes, second, match_bits, match_mask, index,
                           in_stash)) {
        return true;
      }
    }
    return false;
  }

  bool MatchBucketBytes(const uint8_t* p, uint64_t bucket,
                        uint32_t match_bits, uint32_t match_mask,
                        uint64_t* index, bool* in_stash) const {
    if (p == nullptr) return false;
    if (kEntryBytes == 3) {
      // A 12-byte bucket is two in-bounds unaligned loads (offset <= 180,
      // 180 + 12 == 192). Peel the four 24-bit entries in registers.
      uint64_t lo = 0;
      uint32_t hi = 0;
      std::memcpy(&lo, p, sizeof(lo));
      std::memcpy(&hi, p + sizeof(lo), sizeof(hi));
      const uint32_t e0 = static_cast<uint32_t>(lo & 0xffffffu);
      const uint32_t e1 = static_cast<uint32_t>((lo >> 24) & 0xffffffu);
      const uint32_t e2 = static_cast<uint32_t>(
          ((lo >> 48) | (static_cast<uint64_t>(hi) << 16)) & 0xffffffu);
      const uint32_t e3 = static_cast<uint32_t>(hi >> 8);
      const uint32_t entries[kSlotsPerBucket] = {e0, e1, e2, e3};
      for (uint32_t i = 0; i < kSlotsPerBucket; ++i) {
        const uint32_t entry = entries[i];
        if (entry != 0 && (entry & match_mask) == match_bits) {
          *index = SlotIndex(bucket, i);
          *in_stash = false;
          return true;
        }
      }
      return false;
    }
    for (uint32_t i = 0; i < kSlotsPerBucket; ++i) {
      const uint8_t* q = p + i * kEntryBytes;
      uint32_t entry = 0;
      for (uint32_t b = 0; b < kEntryBytes; ++b) {
        entry |= static_cast<uint32_t>(q[b]) << (8 * b);
      }
      if (entry != 0 && (entry & match_mask) == match_bits) {
        *index = SlotIndex(bucket, i);
        *in_stash = false;
        return true;
      }
    }
    return false;
  }

  // Resolves one bucket's packed slot bytes with a single directory walk
  // (the shared_ptr chase is the read path's dominant cost; four per-bucket
  // slot probes must not pay it four times). A bucket never straddles a
  // chunk because kChunkSlots is a multiple of kSlotsPerBucket, so the
  // returned span is exactly kSlotsPerBucket * kEntryBytes bytes inside one
  // chunk. Returns nullptr when the bucket is out of range or its directory
  // path is missing (same empty-table semantics as LoadSlot).
  const uint8_t* LoadBucketBytes(uint64_t bucket) const {
    const uint64_t index = bucket * kSlotsPerBucket;
    if (index >= slot_count_) return nullptr;
    const uint32_t chunk = static_cast<uint32_t>(index / kChunkSlots);
    const uint32_t leaf_index = (chunk >> 8) & 0xffu;
    const uint32_t mid_index = (chunk >> 16) & 0xffu;
    const uint32_t chunk_index = chunk & 0xffu;
    const SlotRoot* root = mutable_slot_root_ != nullptr
                               ? mutable_slot_root_.get()
                               : slot_root_.get();
    if (root == nullptr) return nullptr;
    const auto& mid = root->mids[mid_index];
    if (!mid) return nullptr;
    const auto& leaf = mid->leaves[leaf_index];
    if (!leaf) return nullptr;
    const auto& value = leaf->chunks[chunk_index];
    if (!value) return nullptr;
    return (*value).bytes.data() + (index % kChunkSlots) * kEntryBytes;
  }

  uint64_t bucket_count_ = 0;
  uint64_t slot_count_ = 0;
  std::shared_ptr<const SlotRoot> slot_root_;
  std::shared_ptr<const StashRoot> stash_root_;
  uint64_t entry_count_ = 0;
  uint64_t stash_entries_ = 0;

  // Writer-only COW state; contains only the nodes/chunks touched by the
  // current delta. Readers never inspect it.
  std::shared_ptr<SlotRoot> mutable_slot_root_;
  std::unordered_map<uint32_t, std::shared_ptr<SlotMid>> mutable_slot_mids_;
  std::unordered_map<uint32_t, std::shared_ptr<SlotLeaf>> mutable_slot_leaves_;
  std::unordered_map<uint32_t, std::shared_ptr<SlotChunk>>
      mutable_slot_copies_;
  std::shared_ptr<StashRoot> mutable_stash_root_;
  std::unordered_map<uint32_t, std::shared_ptr<StashMid>> mutable_stash_mids_;
  std::unordered_map<uint32_t, std::shared_ptr<StashLeaf>>
      mutable_stash_leaves_;
  std::unordered_map<uint32_t, std::shared_ptr<StashChunk>>
      mutable_stash_copies_;
};

}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE

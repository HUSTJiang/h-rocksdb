// Copyright (c) 2026. Licensed under Apache 2.0 / GPLv2.
#pragma once

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#include "rocksdb/slice.h"
#include "util/hash.h"

namespace ROCKSDB_NAMESPACE {

// Bounded, sharded latest-value cache for the index and cudesc CFs.
//
// It is only consulted for latest-version point Gets on a stable Version:
//   * read_options.snapshot == nullptr
//   * callback == nullptr (transaction visibility always uses the native path)
//   * read_tier == kReadAllTier, range deletions honored, no timestamp
//   * no merge operand, no wide columns, no sequence/KeyMayExist outputs
//
// Entries are tagged with `Version::GetVersionNumber()`. A new Version (flush,
// compaction, ingest, reopen) gets a new monotonic number, so an entry from
// another Version is never returned. Stale entries are evicted lazily on
// lookup or by the sharded CLOCK. The cache owns copies of keys and values, so
// it never keeps table/block-cache memory alive.
//
// Admission policy: a key must be observed several times before its value is
// copied into the cache. A miss samples a small hash tag into a lock-free,
// bounded tag table (one in two misses); a later observation upgrades it to a
// warm tag, and one more observation consumes the tag and admits the native
// result. This keeps one-shot keys and sparse duplicate pairs (the common case
// for large index scans and unique random reads) from paying allocation, copy
// and eviction costs, and sampling reduces cache-line ping-pong between
// readers. The tag table also marks resident hashes, so a concrete miss can
// reject without taking the shard mutex or walking the exact-key hash map.
//
// The resident-tag entry carries the value-slot index. A hit therefore locks
// only that one entry (a few bytes to copy), instead of the shard mutex, an
// exact-key hash map and an LRU list. Insert/eviction is the cold path and is
// still serialized per shard. Eviction uses CLOCK rather than a linked-list
// LRU: a hit only sets a reference bit, so concurrent readers never move list
// nodes. The tag table is deliberately small relative to the value budget
// (8 MiB at the default 256 MiB cache) so it stays cache-resident. The number
// of active shards adapts to the budget (up to 2048, rounded down to a power
// of two with at least 4 KiB per shard) so small caches still hold entries
// while large caches avoid insert/eviction contention.
class IndexCfLatestValueCache {
 public:
  static constexpr size_t kNumShards = 2048;

  static constexpr size_t kMinShardBytes = 4U << 10;

  // An 8 MiB tag table covers 1,048,576 resident hashes: enough for the
  // 64K-256K hot sets this cache targets with 4-way probing headroom, and up
  // to ~1M keys before the table saturates. Each slot is only 8 bytes and the
  // table is separate from the value budget, so a larger tag budget does not
  // take memory away from cached values.
  static constexpr size_t kMaxTagBytes = 8U << 20;
  static constexpr size_t kMaxTagSlotsTotal = kMaxTagBytes / sizeof(uint64_t);

  explicit IndexCfLatestValueCache(size_t capacity_bytes,
                                   size_t max_tag_bytes = kMaxTagBytes)
      : capacity_bytes_(capacity_bytes),
        max_tag_slots_total_(max_tag_bytes / sizeof(uint64_t)) {
    if (capacity_bytes == 0) {
      return;
    }
    // Small budgets (tests, memory-constrained CFs) get fewer shards so every
    // shard can still hold entries. Round down to a power of two so the hot
    // path uses a mask instead of integer division.
    size_t wanted = capacity_bytes / kMinShardBytes;
    size_t active = 1;
    while (active * 2 <= wanted && active * 2 <= kNumShards) {
      active *= 2;
    }
    active_shards_ = active;
    shard_mask_ = active - 1;
    const size_t per_shard = capacity_bytes / active_shards_;
    for (size_t i = 0; i < active_shards_; ++i) {
      Shard& shard = shards_[i];
      shard.capacity_bytes = per_shard;
      // Value slots are published through an atomic pointer array. Readers
      // only dereference a slot after loading a resident tag, so the slot
      // count is immutable and the array never reallocates. 256 bytes per
      // slot is a conservative charge for index keys/values; byte accounting
      // still enforces the real budget.
      shard.slot_count =
          std::max<size_t>(4, std::min<size_t>(per_shard / 256, 4096));
      shard.slots.reset(new std::atomic<Entry*>[shard.slot_count]);
      for (size_t j = 0; j < shard.slot_count; ++j) {
        shard.slots[j].store(nullptr, std::memory_order_relaxed);
      }
      // Keep the whole tag table at or below 8 MiB regardless of shard
      // count; small budgets still shrink it via per_shard / 128. Keep the
      // slot count a power of two so the hot path never divides.
      size_t slots = std::max<size_t>(
          16, std::min<size_t>(max_tag_slots_total_ / active_shards_,
                               per_shard / 128));
      while ((slots & (slots - 1)) != 0) {
        slots &= slots - 1;
      }
      shard.tag_slots = std::max<size_t>(16, slots);
      shard.tags.reset(new std::atomic<uint64_t>[shard.tag_slots]);
      for (size_t j = 0; j < shard.tag_slots; ++j) {
        shard.tags[j].store(kTagEmpty, std::memory_order_relaxed);
      }
    }
  }

  IndexCfLatestValueCache(const IndexCfLatestValueCache&) = delete;
  IndexCfLatestValueCache& operator=(const IndexCfLatestValueCache&) = delete;

  size_t capacity_bytes() const { return capacity_bytes_; }

  // Approximate number of resident entries. Used by batched callers only as a
  // cheap gate before trying a fully-cached fast path.
  size_t resident_entries() const {
    return resident_entries_.load(std::memory_order_relaxed);
  }

  // Returns true when the cache could answer this lookup. `found` reports
  // whether the key exists in the cached Version. For a value hit, `save` is
  // invoked with the cached bytes while the entry is locked; the callee must
  // copy the value rather than retaining the Slice. If `save` returns false
  // (for example, the value exceeds a per-read size limit), the lookup reports
  // a miss so the caller falls back to the native path.
  //
  // On a miss, `admit_on_miss` (when non-null) reports whether the native
  // result should be inserted. It becomes true after two previous observations
  // left a warm tag, or when a resident tag outlived its entry. Callers must
  // not insert when it is false: a cold miss records only a sampled tag and
  // does not touch the shard mutex or the exact-key map.
  template <typename SaveFn>
  bool Lookup(uint64_t version, const Slice& key, bool* found, SaveFn&& save,
              bool* admit_on_miss = nullptr, bool consume_misses = true) {
    if (capacity_bytes_ == 0) {
      if (admit_on_miss != nullptr) {
        *admit_on_miss = false;
      }
      return false;
    }
    const uint64_t hash = GetSliceHash64(key);
    Shard& shard = shards_[hash & shard_mask_];

    const TagLookup fast = FastTagLookup(shard, hash, consume_misses);
    if (fast.kind == TagLookupKind::kMissCold) {
      if (admit_on_miss != nullptr) {
        *admit_on_miss = false;
      }
      return false;
    }
    if (fast.kind == TagLookupKind::kMissAdmit) {
      if (admit_on_miss != nullptr) {
        *admit_on_miss = true;
      }
      return false;
    }
    // kPossibleResident: the tag names a value slot. Confirm the slot under
    // its own lock; the tag may have been recycled before we got here.
    if (fast.entry_index >= shard.slot_count) {
      if (admit_on_miss != nullptr) {
        *admit_on_miss = consume_misses;
      }
      return false;
    }
    Entry* entry =
        shard.slots[fast.entry_index].load(std::memory_order_acquire);
    if (entry == nullptr) {
      if (admit_on_miss != nullptr) {
        *admit_on_miss = consume_misses;
      }
      return false;
    }
    LockEntry(*entry);
    const bool matches =
        entry->version == version && entry->hash == hash &&
        entry->key.size() == key.size() &&
        (key.size() == 0 ||
         std::memcmp(entry->key.data(), key.data(), key.size()) == 0);
    if (!matches) {
      UnlockEntry(*entry);
      // The tag outlived the value slot. Retire it so the next observation
      // starts a fresh admission; a racing Insert may already have replaced
      // it, in which case the compare-exchange simply fails.
      ClearTagAt(shard, fast.tag_pos, fast.tag, fast.entry_index);
      if (admit_on_miss != nullptr) {
        *admit_on_miss = consume_misses;
      }
      return false;
    }
    entry->referenced = true;
    if (found != nullptr) {
      *found = entry->found;
    }
    if (entry->found && !save(Slice(entry->value))) {
      UnlockEntry(*entry);
      if (admit_on_miss != nullptr) {
        *admit_on_miss = false;
      }
      return false;
    }
    UnlockEntry(*entry);
    return true;
  }

  void Insert(uint64_t version, const Slice& key, bool found,
              const Slice& value) {
    if (capacity_bytes_ == 0) {
      return;
    }
    const size_t charge = key.size() + value.size() + kEntryOverhead;
    const uint64_t hash = GetSliceHash64(key);
    Shard& shard = shards_[hash & shard_mask_];
    if (charge > shard.capacity_bytes) {
      return;
    }
    std::lock_guard<std::mutex> lock(shard.mu);

    // An update of an existing key keeps its value slot and republishes its
    // tag under the current Version.
    auto range = shard.index.equal_range(hash);
    for (auto it = range.first; it != range.second; ++it) {
      Entry& entry = *shard.owned[it->second];
      LockEntry(entry);
      if (entry.key.size() == key.size() &&
          (key.size() == 0 ||
           std::memcmp(entry.key.data(), key.data(), key.size()) == 0)) {
        const size_t tag_pos = ChooseTag(shard, hash);
        shard.usage_bytes -= Charge(entry);
        if (key.size() != 0) {
          entry.key.assign(key.data(), key.size());
        } else {
          entry.key.clear();
        }
        if (value.size() != 0) {
          entry.value.assign(value.data(), value.size());
        } else {
          entry.value.clear();
        }
        entry.version = version;
        entry.hash = hash;
        entry.charge = charge;
        entry.found = found;
        entry.referenced = true;
        UnlockEntry(entry);
        shard.usage_bytes += charge;
        // The lookup that triggered this insert may have retired a tag whose
        // value slot predated the current Version. Re-publish the slot under
        // the current Version so the next read is a direct hit.
        PublishTag(shard, tag_pos, hash, it->second);
        EvictUntilWithinBudget(shard);
        return;
      }
      UnlockEntry(entry);
    }

    Entry* entry = nullptr;
    uint32_t entry_index = 0;
    for (;;) {
      if (!shard.free_entries.empty()) {
        entry_index = shard.free_entries.back();
        shard.free_entries.pop_back();
        entry = shard.owned[entry_index].get();
        break;
      }
      if (shard.owned.size() < shard.slot_count) {
        entry_index = static_cast<uint32_t>(shard.owned.size());
        shard.owned.emplace_back(new Entry());
        entry = shard.owned.back().get();
        shard.slots[entry_index].store(entry, std::memory_order_release);
        break;
      }
      // The byte budget may still have room, but every value slot is in
      // use. Recycle the CLOCK hand to produce a free slot.
      if (shard.clock.empty()) {
        return;
      }
      EvictAt(shard, shard.clock_hand % shard.clock.size());
    }

    const size_t tag_pos = ChooseTag(shard, hash);
    LockEntry(*entry);
    if (key.size() != 0) {
      entry->key.assign(key.data(), key.size());
    } else {
      entry->key.clear();
    }
    if (value.size() != 0) {
      entry->value.assign(value.data(), value.size());
    } else {
      entry->value.clear();
    }
    entry->version = version;
    entry->hash = hash;
    entry->charge = charge;
    entry->found = found;
    entry->referenced = true;
    UnlockEntry(*entry);
    shard.slots[entry_index].store(entry, std::memory_order_release);

    shard.index.emplace(hash, entry_index);
    shard.clock.push_back(entry_index);
    shard.usage_bytes += charge;
    resident_entries_.fetch_add(1, std::memory_order_relaxed);

    // Publish the resident tag only after the value slot is fully written.
    PublishTag(shard, tag_pos, hash, entry_index);
    EvictUntilWithinBudget(shard);
  }

 private:
  static constexpr uint64_t kTagEmpty = 0;
  static constexpr uint64_t kTagGhost = 1;      // first observation
  static constexpr uint64_t kTagResident = 2;   // value slot holds the key
  static constexpr uint64_t kTagGhostWarm = 3;  // second observation
  static constexpr uint64_t kTagStateMask = 3;
  static constexpr unsigned kTagIndexBits = 30;
  static constexpr uint64_t kTagIndexMask = (uint64_t{1} << kTagIndexBits) - 1;
  static constexpr unsigned kTagFingerprintShift = 2 + kTagIndexBits;

  // Tag layout: [63:32] 32-bit hash fingerprint, [31:2] value-slot index,
  // [1:0] state. Ghost tags leave the index bits zero.
  static uint64_t Fingerprint(uint64_t hash) { return hash >> 32; }

  static uint64_t GhostTag(uint64_t hash, uint64_t state) {
    return (Fingerprint(hash) << kTagFingerprintShift) | state;
  }

  static uint64_t ResidentTag(uint64_t hash, uint32_t entry_index) {
    return (Fingerprint(hash) << kTagFingerprintShift) |
           ((static_cast<uint64_t>(entry_index) & kTagIndexMask) << 2) |
           kTagResident;
  }

  static bool TagFingerprintMatches(uint64_t tag, uint64_t hash) {
    return (tag >> kTagFingerprintShift) == Fingerprint(hash);
  }

  static uint32_t TagEntryIndex(uint64_t tag) {
    return static_cast<uint32_t>((tag >> 2) & kTagIndexMask);
  }

  enum class TagLookupKind { kMissCold, kMissAdmit, kPossibleResident };

  struct TagLookup {
    TagLookupKind kind;
    uint32_t entry_index = 0;
    uint32_t tag_pos = 0;
    uint64_t tag = 0;
  };

  struct Entry {
    std::string key;
    std::string value;
    uint64_t version = 0;
    uint64_t hash = 0;
    size_t charge = 0;
    bool found = false;
    bool referenced = false;
    std::atomic<uint32_t> lock{0};
  };

  static constexpr size_t kEntryOverhead = sizeof(Entry) + 64;

  static size_t Charge(const Entry& entry) {
    return entry.charge != 0
               ? entry.charge
               : entry.key.size() + entry.value.size() + kEntryOverhead;
  }

  static void LockEntry(Entry& entry) {
    uint32_t expected = 0;
    while (!entry.lock.compare_exchange_weak(
        expected, 1, std::memory_order_acquire, std::memory_order_relaxed)) {
      expected = 0;
      std::this_thread::yield();
    }
  }

  static void UnlockEntry(Entry& entry) {
    entry.lock.store(0, std::memory_order_release);
  }

  struct Shard {
    std::mutex mu;
    // Immutable pointer array published to readers. `owned` keeps every
    // allocated Entry alive for the cache lifetime, so a reader that loaded a
    // stale slot pointer can always lock it and discover the version/key
    // mismatch instead of touching freed memory.
    std::unique_ptr<std::atomic<Entry*>[]> slots;
    size_t slot_count = 0;
    std::vector<std::unique_ptr<Entry>> owned;
    std::vector<uint32_t> free_entries;
    std::unordered_multimap<uint64_t, uint32_t> index;
    std::vector<uint32_t> clock;
    size_t clock_hand = 0;
    std::unique_ptr<std::atomic<uint64_t>[]> tags;
    size_t tag_slots = 0;
    size_t usage_bytes = 0;
    size_t capacity_bytes = 0;
  };

  static size_t TagBase(uint64_t hash, size_t slots) {
    return (hash >> 8) & (slots - 1);
  }

  // Lock-free first-level filter. Returns kPossibleResident when the key may
  // be in the value cache; otherwise records/consumes one ghost tag. All
  // probes are bounded and a lost tag only delays an insert.
  static TagLookup FastTagLookup(Shard& shard, uint64_t hash,
                                 bool consume_misses) {
    TagLookup result;
    result.kind = TagLookupKind::kMissCold;
    if (shard.tag_slots == 0) {
      return result;
    }
    const uint64_t fingerprint = Fingerprint(hash);
    const size_t slots = shard.tag_slots;
    const size_t base = TagBase(hash, slots);
    size_t ghost_replacement = slots;
    size_t warm_ghost_replacement = slots;
    for (size_t probe = 0; probe < 4; ++probe) {
      const size_t pos = (base + probe) & (slots - 1);
      const uint64_t current = shard.tags[pos].load(std::memory_order_acquire);
      const uint64_t state = current & kTagStateMask;
      if (TagFingerprintMatches(current, hash)) {
        if (state == kTagResident) {
          result.kind = TagLookupKind::kPossibleResident;
          result.entry_index = TagEntryIndex(current);
          result.tag_pos = static_cast<uint32_t>(pos);
          result.tag = current;
          return result;
        }
        if (state == kTagGhost) {
          if (!consume_misses) {
            // A read-only probe must not consume an admission tag.
            return result;
          }
          // Second observation: upgrade to a warm tag but still do not copy
          // the value. Sparse duplicate pairs therefore never insert.
          shard.tags[pos].store(GhostTag(hash, kTagGhostWarm),
                                std::memory_order_relaxed);
          return result;
        }
        if (state == kTagGhostWarm) {
          if (!consume_misses) {
            return result;
          }
          // Third observation: consume the tag and admit the native result.
          // Consumption is a plain store: a racing lookup may also admit the
          // key, which only causes a duplicate native read that Insert
          // collapses. Avoiding a locked RMW keeps unique-key streams cheap.
          shard.tags[pos].store(kTagEmpty, std::memory_order_relaxed);
          result.kind = TagLookupKind::kMissAdmit;
          return result;
        }
      }
      if (current == kTagEmpty) {
        if (consume_misses) {
          // Sampling ghost inserts cuts cache-line ping-pong between readers
          // on one-shot streams. A hot key is still sampled repeatedly, so
          // its admission is only delayed by a few observations.
          static thread_local uint32_t sample = 0;
          if ((sample++ & 1) == 0) {
            shard.tags[pos].store(GhostTag(hash, kTagGhost),
                                  std::memory_order_relaxed);
          }
        }
        return result;
      }
      if (state == kTagGhost && ghost_replacement == slots) {
        ghost_replacement = pos;
      } else if (state == kTagGhostWarm && warm_ghost_replacement == slots) {
        warm_ghost_replacement = pos;
      }
    }
    // Avoid evicting a resident tag. Recycling an existing ghost keeps the
    // resident set intact and still bounds the table.
    const size_t replacement =
        ghost_replacement != slots ? ghost_replacement : warm_ghost_replacement;
    if (consume_misses && replacement != slots) {
      static thread_local uint32_t sample = 0;
      if ((sample++ & 1) == 0) {
        shard.tags[replacement].store(GhostTag(hash, kTagGhost),
                                      std::memory_order_relaxed);
      }
    }
    return result;
  }

  // Chooses a tag slot for a new resident entry. Prefer a matching
  // fingerprint, then an empty slot, then a ghost, and only recycle a
  // resident slot as the last resort. Called while holding shard.mu.
  static size_t ChooseTag(Shard& shard, uint64_t hash) {
    const size_t slots = shard.tag_slots;
    const size_t base = TagBase(hash, slots);
    size_t resident_replacement = slots;
    size_t ghost_replacement = slots;
    size_t warm_ghost_replacement = slots;
    for (size_t probe = 0; probe < 4; ++probe) {
      const size_t pos = (base + probe) & (slots - 1);
      const uint64_t current = shard.tags[pos].load(std::memory_order_relaxed);
      if (current == kTagEmpty || TagFingerprintMatches(current, hash)) {
        return pos;
      }
      const uint64_t state = current & kTagStateMask;
      if (state == kTagGhost && ghost_replacement == slots) {
        ghost_replacement = pos;
      } else if (state == kTagGhostWarm && warm_ghost_replacement == slots) {
        warm_ghost_replacement = pos;
      } else if (state == kTagResident && resident_replacement == slots) {
        resident_replacement = pos;
      }
    }
    if (ghost_replacement != slots) {
      return ghost_replacement;
    }
    if (warm_ghost_replacement != slots) {
      return warm_ghost_replacement;
    }
    return resident_replacement != slots ? resident_replacement : base;
  }

  static void PublishTag(Shard& shard, size_t pos, uint64_t hash,
                         uint32_t entry_index) {
    shard.tags[pos].store(ResidentTag(hash, entry_index),
                          std::memory_order_release);
  }

  // Drops a resident tag when its value slot is evicted. A colliding
  // fingerprint can only cause an unnecessary native lookup, never a wrong
  // result.
  static void ClearTagAt(Shard& shard, size_t pos, uint64_t expected,
                         uint32_t entry_index) {
    if (shard.tag_slots == 0 || pos >= shard.tag_slots) {
      return;
    }
    if ((expected & kTagStateMask) != kTagResident ||
        TagEntryIndex(expected) != entry_index) {
      return;
    }
    uint64_t current = expected;
    shard.tags[pos].compare_exchange_strong(current, kTagEmpty,
                                            std::memory_order_release,
                                            std::memory_order_relaxed);
  }

  static void RemoveClockAt(Shard& shard, size_t pos) {
    if (pos + 1 != shard.clock.size()) {
      shard.clock[pos] = shard.clock.back();
    }
    shard.clock.pop_back();
  }

  // CLOCK eviction. Called while holding shard.mu. A hit only sets the
  // reference bit, so this is the only place that moves the clock hand.
  void EvictUntilWithinBudget(Shard& shard) {
    size_t scanned = 0;
    while (shard.usage_bytes > shard.capacity_bytes && !shard.clock.empty()) {
      if (shard.clock_hand >= shard.clock.size()) {
        shard.clock_hand = 0;
      }
      const uint32_t victim_index = shard.clock[shard.clock_hand];
      Entry& victim = *shard.owned[victim_index];
      LockEntry(victim);
      const bool referenced = victim.referenced;
      victim.referenced = false;
      UnlockEntry(victim);
      if (referenced && shard.clock.size() > 1 &&
          scanned < shard.clock.size()) {
        ++scanned;
        shard.clock_hand = (shard.clock_hand + 1) % shard.clock.size();
        continue;
      }
      EvictAt(shard, shard.clock_hand);
      scanned = 0;
      if (shard.clock_hand >= shard.clock.size()) {
        shard.clock_hand = 0;
      }
    }
  }

  // Evicts the value slot at `clock_pos`. Called while holding shard.mu.
  void EvictAt(Shard& shard, size_t clock_pos) {
    const uint32_t entry_index = shard.clock[clock_pos];
    Entry& entry = *shard.owned[entry_index];
    uint64_t hash = 0;
    size_t charge = 0;
    LockEntry(entry);
    hash = entry.hash;
    charge = Charge(entry);
    // The tag may already have been recycled for a newer entry; clearing is
    // valid only when it still names this slot.
    if (shard.tag_slots != 0) {
      const size_t slots = shard.tag_slots;
      const size_t base = TagBase(hash, slots);
      for (size_t probe = 0; probe < 4; ++probe) {
        const size_t pos = (base + probe) & (slots - 1);
        const uint64_t current =
            shard.tags[pos].load(std::memory_order_relaxed);
        if (TagFingerprintMatches(current, hash) &&
            (current & kTagStateMask) == kTagResident &&
            TagEntryIndex(current) == entry_index) {
          ClearTagAt(shard, pos, current, entry_index);
          break;
        }
        if (current == kTagEmpty) {
          break;
        }
      }
    }
    entry.key.clear();
    entry.value.clear();
    entry.version = 0;
    entry.hash = 0;
    entry.charge = 0;
    entry.found = false;
    entry.referenced = false;
    UnlockEntry(entry);
    // Unpublish after the slot contents are no longer matchable. A reader
    // that already loaded the pointer will lock it and see the cleared
    // version; a later reader sees nullptr and falls back to the native path.
    shard.slots[entry_index].store(nullptr, std::memory_order_release);

    auto range = shard.index.equal_range(hash);
    for (auto it = range.first; it != range.second; ++it) {
      if (it->second == entry_index) {
        shard.index.erase(it);
        break;
      }
    }
    if (charge <= shard.usage_bytes) {
      shard.usage_bytes -= charge;
    } else {
      shard.usage_bytes = 0;
    }
    shard.free_entries.push_back(entry_index);
    resident_entries_.fetch_sub(1, std::memory_order_relaxed);
    RemoveClockAt(shard, clock_pos);
  }

  const size_t capacity_bytes_;
  const size_t max_tag_slots_total_;
  size_t active_shards_ = 1;
  size_t shard_mask_ = 0;
  std::atomic<size_t> resident_entries_{0};
  Shard shards_[kNumShards];
};

}  // namespace ROCKSDB_NAMESPACE

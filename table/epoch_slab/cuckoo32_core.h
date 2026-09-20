// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//
// Generic route-local Cuckoo core with opaque slot storage.
// storage of kEntryBytes per entry (4 for legacy generic tables, 3 for the
// 24-bit handle-locator entries: 16-bit fingerprint + 8-bit handle code),
// 4-slot buckets with two-bucket probing, identity-derived reflection orbits
// (D-001': one fingerprint fixes the pivot, distinct aux select disjoint
// orbits), bounded relocation search, bounded open-addressed stash,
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
#include <atomic>
#include <cstdint>
#include <cstring>
#include <memory>
#include <mutex>
#include <new>
#include <unordered_map>
#include <vector>

#if !defined(_WIN32)
#include <sys/mman.h>
#include <unistd.h>
#endif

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

// D-001': separates the fingerprint-derived reflection-pivot stream from the
// aux-derived canonical-bucket stream. Both feed the same pair, so the two
// mixes must not be correlated.
inline constexpr uint16_t kCuckooPairHintSalt = 0x5bd1u;

// Recycles the fixed-size block that holds one SlotChunk together with its
// shared_ptr control block. Chunk COW detach is the dominant allocator churn
// on the write path, and the freeing thread is routinely not the allocating
// one (build/compaction workers detach, install/snapshot-retirement releases),
// so glibc arenas both retain the freed blocks and never hand them to the
// next worker. Blocks are recycled through a process-wide free list.
//
// The list is split by warmness so idle capacity is actually returned to the
// OS instead of being pinned by the pool until process exit:
//   * `hot` keeps the most recently freed blocks for fault-free immediate
//     reuse (the per-install COW spike reuses its own predecessors).
//   * blocks beyond the hot set are MADV_DONTNEED'ed and parked in `cold`.
//     They stay in the pool (no glibc arena round-trip, no cross-thread
//     handoff) but hold no resident pages; a later allocation faults them
//     back in as zero pages, which a fresh chunk needs anyway.
// The retained pointer set is still bounded by kMaxCached; beyond it blocks
// are released with ::operator delete. State is intentionally leaked so late
// frees during static destruction stay valid.
class ChunkBlockPool {
 public:
  static void* Allocate(size_t bytes) {
    std::lock_guard<std::mutex> g(Mutex());
    State& st = StateRef();
    if (bytes == st.block_bytes) {
      if (!st.hot.empty()) {
        void* p = st.hot.back();
        st.hot.pop_back();
        ++st.live;
        st.peak_live = std::max(st.peak_live, st.live);
        return p;
      }
      if (!st.cold.empty()) {
        void* p = st.cold.back();
        st.cold.pop_back();
        ++st.live;
        st.peak_live = std::max(st.peak_live, st.live);
        return p;
      }
    }
    if (st.block_bytes == 0) st.block_bytes = bytes;
    ++st.misses;
    ++st.live;
    st.peak_live = std::max(st.peak_live, st.live);
    return ::operator new(bytes);
  }
  static void Deallocate(void* p, size_t bytes) {
    std::lock_guard<std::mutex> g(Mutex());
    State& st = StateRef();
    if (bytes == st.block_bytes && st.hot.size() < kHotCached) {
      st.hot.push_back(p);
      --st.live;
      return;
    }
    if (bytes == st.block_bytes && st.cold.size() + st.hot.size() <
                                       kMaxCached) {
      MadviseAway(p, bytes);
      ++st.madvised;
      st.cold.push_back(p);
      --st.live;
      return;
    }
    ++st.released;
    --st.live;
    ::operator delete(p);
  }
  static void Stats(size_t* free_blocks, size_t* block_bytes, size_t* misses,
                    size_t* released) {
    std::lock_guard<std::mutex> g(Mutex());
    State& st = StateRef();
    *free_blocks = st.hot.size() + st.cold.size();
    *block_bytes = st.block_bytes;
    *misses = st.misses;
    *released = st.released;
  }
  // Split of the retained set: `hot` still owns resident pages, `cold` has
  // been madvised away and is only a pointer cache.
  static void RetainedStats(size_t* hot, size_t* cold, size_t* madvised) {
    std::lock_guard<std::mutex> g(Mutex());
    State& st = StateRef();
    *hot = st.hot.size();
    *cold = st.cold.size();
    *madvised = st.madvised;
  }
  static void LiveStats(size_t* live, size_t* peak_live) {
    std::lock_guard<std::mutex> g(Mutex());
    State& st = StateRef();
    *live = st.live;
    *peak_live = st.peak_live;
  }

 private:
  // Returns a block to the OS while keeping it in the pool's cold list. Only
  // whole pages are dropped; the block's head/tail partial pages stay mapped.
  static void MadviseAway(void* p, size_t bytes) {
#if defined(MADV_DONTNEED)
    static const size_t page = static_cast<size_t>(::sysconf(_SC_PAGESIZE));
    if (page == 0) return;
    const uintptr_t begin =
        (reinterpret_cast<uintptr_t>(p) + page - 1) & ~(page - 1);
    const uintptr_t end = (reinterpret_cast<uintptr_t>(p) + bytes) & ~(page - 1);
    if (end > begin) {
      ::madvise(reinterpret_cast<void*>(begin), end - begin, MADV_DONTNEED);
    }
#else
    (void)p;
    (void)bytes;
#endif
  }
  // Blocks kept fault-hot. The COW reuse distance of an install burst is
  // several route-table generations (workers detach a copy before the
  // replaced chunks are released), so the hot set must cover the run's
  // concurrently referenced high-water, not just one table. Blocks beyond it
  // are madvised away but stay in the pool for pointer reuse.
  static constexpr size_t kHotCached = 8192;
  static constexpr size_t kMaxCached = 65536;
  struct State {
    size_t block_bytes = 0;
    size_t misses = 0;
    size_t released = 0;
    size_t madvised = 0;
    size_t live = 0;
    size_t peak_live = 0;
    std::vector<void*> hot;
    std::vector<void*> cold;
  };
  static State& StateRef() {
    static State* state = new State();
    return *state;
  }
  static std::mutex& Mutex() {
    static std::mutex* mutex = new std::mutex();
    return *mutex;
  }
};

template <class T>
class ChunkPoolAllocator {
 public:
  using value_type = T;
  ChunkPoolAllocator() = default;
  template <class U>
  ChunkPoolAllocator(const ChunkPoolAllocator<U>&) {}  // NOLINT
  T* allocate(size_t n) {
    return static_cast<T*>(ChunkBlockPool::Allocate(n * sizeof(T)));
  }
  void deallocate(T* p, size_t n) {
    ChunkBlockPool::Deallocate(p, n * sizeof(T));
  }
  template <class U>
  struct rebind {
    using other = ChunkPoolAllocator<U>;
  };
};

template <class T, class U>
bool operator==(const ChunkPoolAllocator<T>&, const ChunkPoolAllocator<U>&) {
  return true;
}
template <class T, class U>
bool operator!=(const ChunkPoolAllocator<T>&, const ChunkPoolAllocator<U>&) {
  return false;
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

  // ---- chunked copy-on-write storage ----
  // A chunk is the unit of structural sharing. The previous flat design
  // copied slot_count_ * kEntryBytes on the first write of every touched
  // route: at C0 = 1M that is ~3.5 MiB per route, so a single flush
  // duplicated ~900 MiB across the route set and install time starved flush
  // publication. Chunk-level detach prices a publication by what it writes.
  // 1024 slots (3 KiB at 3-byte entries): the directory-copy cost is
  // proportional to the chunk count (one shared_ptr refcount operation per
  // chunk) while the detach cost is proportional to chunk bytes. At ~150
  // touched chunks per route this size sits near the optimum; smaller chunks
  // pay more directory refcount churn than they save in memcpy.
  static constexpr uint64_t kChunkSlots = 16384;  // multiple of kSlotsPerBucket
  static constexpr uint64_t kChunkBytes = kChunkSlots * kEntryBytes;
  static_assert(kChunkSlots % kSlotsPerBucket == 0,
                "a bucket must not straddle a chunk boundary");
  struct SlotChunk {
    // Writer that most recently copied this chunk. A chunk may be written in
    // place only by its owner; any other writer (a clone of the owning core)
    // detaches a private copy first. Slot bytes are zero-initialized so a
    // freshly allocated chunk reads as empty slots; the copy constructor
    // copies them without a redundant memset.
    uint64_t owner = 0;
    std::array<uint8_t, kChunkBytes> bytes{};
  };
  using SlotChunkPtr = std::shared_ptr<const SlotChunk>;

  static uint64_t NextCoreId() {
    static std::atomic<uint64_t> next{1};
    return next.fetch_add(1, std::memory_order_relaxed);
  }

  explicit Cuckoo32Core(uint64_t reserve_entries) {
    if (reserve_entries == 0) return;
    // Target load factor 0.90: buckets = C / (4 * 0.90). The pair geometry
    // requires an even count (each candidate pair is a reflection orbit).
    const uint64_t buckets =
        std::max<uint64_t>(2, (reserve_entries * 10 + 35) / 36);
    bucket_count_ = buckets + (buckets & 1);
    slot_count_ = bucket_count_ * kSlotsPerBucket;
  }

  Cuckoo32Core() = default;

  void CopyStateFrom(const Cuckoo32Core& other) {
    bucket_count_ = other.bucket_count_;
    slot_count_ = other.slot_count_;
    pages_ = other.pages_;
    stash_ = other.stash_;
    entry_count_ = other.entry_count_;
    stash_entries_ = other.stash_entries_;
    core_id_ = NextCoreId();
    mutable_stash_.clear();
    mutating_ = false;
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

  // D-001': identity is (fingerprint, aux) while the slot keeps only the
  // 16-bit fingerprint. The candidate pair is the reflection orbit of an
  // identity-derived canonical bucket about an even fingerprint-derived
  // pivot:
  //   h = FastRange(MixHint(fp ^ salt), B/2)
  //   e = hash_low64 mod (B/2)        (hash_low64 is the raw aux)
  //   b1 = h + e + 1, b2 = (2h - b1) mod B
  // One fingerprint fixes h, so distinct e (distinct aux whenever B/2 exceeds
  // 65535) select disjoint reflection orbits: two identities sharing a tag
  // can never share a bucket pair (the cross-identity alias that stale reads
  // came from). Distinct fingerprints get distinct pivots, so the union of
  // per-tag matchings stays dense for the relocation BFS.
  uint64_t PairPivotHalf(uint16_t hint) const {
    return CuckooFastRange64(
        CuckooMixHint(static_cast<uint16_t>(hint ^ kCuckooPairHintSalt)),
        bucket_count_ / 2);
  }
  uint64_t CandidateFirst(uint64_t hash_low64, uint16_t hint) const {
    const uint64_t half = bucket_count_ / 2;
    if (half == 0) return 0;
    return PairPivotHalf(hint) + (hash_low64 % half) + 1;
  }
  // Involution for arbitrary bucket_count_: reflecting twice returns the
  // original bucket. The pivot is even by construction so that the canonical
  // bucket formula above and this reflection describe the same orbit.
  uint64_t AlternateBucket(uint64_t bucket, uint16_t hint) const {
    const uint64_t half = bucket_count_ / 2;
    if (half == 0) return 0;
    const uint64_t pivot = 2 * PairPivotHalf(hint);
    return pivot >= bucket ? pivot - bucket : pivot + bucket_count_ - bucket;
  }
  void CandidateBuckets(uint64_t hash_low64, uint16_t hint, uint64_t* b1,
                        uint64_t* b2) const {
    *b1 = CandidateFirst(hash_low64, hint);
    *b2 = AlternateBucket(*b1, hint);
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
    const uint64_t first = CandidateFirst(hash_low64, hint);
    const uint64_t second = AlternateBucket(first, hint);
    return FindInBuckets(match_bits, match_mask, first, second, index,
                         in_stash);
  }

  // Find() with the two candidate buckets precomputed by the caller. The
  // read hot path needs them for the dirty-bitset check anyway, so the
  // FastRange64/MixHint recomputation here would be pure overhead.
  bool FindBuckets(uint32_t match_bits, uint32_t match_mask,
                   uint32_t signature, uint64_t first, uint64_t second,
                   uint64_t* index, bool* in_stash,
                   uint32_t* matched_entry = nullptr) const {
    if (bucket_count_ == 0) return false;
    if (stash_entries_ != 0 && StashFind(signature, index, in_stash)) {
      return true;
    }
    return FindInBuckets(match_bits, match_mask, first, second, index,
                         in_stash, matched_entry);
  }

  // FindBuckets() restricted to unambiguous answers: the stash is probed by
  // its full 32-bit signature first, and the two candidate buckets are
  // accepted only when exactly one slot carries the masked tag. Two slots of
  // one tag group (two records of one placement class, or a duplicate of one
  // identity) cannot be told apart from the 24-bit payload, so a single
  // answer would be an arbitrary owner: the caller must treat it as untrusted
  // and fall back instead of resolving the read through the wrong file. A
  // stash hit is never ambiguous (its signature is the full compact
  // identity).
  bool FindUniqueInBuckets(uint32_t match_bits, uint32_t match_mask,
                           uint32_t signature, uint64_t first, uint64_t second,
                           uint64_t* index, bool* in_stash,
                           uint32_t* matched_entry, bool* ambiguous) const {
    *ambiguous = false;
    if (bucket_count_ == 0) return false;
    if (stash_entries_ != 0 && StashFind(signature, index, in_stash)) {
      return true;
    }
    const uint8_t* first_bytes = LoadBucketBytes(first);
    const uint8_t* second_bytes =
        second != first ? LoadBucketBytes(second) : nullptr;
    uint64_t found_index = 0;
    uint32_t found_entry = 0;
    bool have_found = false;
    uint32_t matches = CountBucketMatches(first_bytes, first, match_bits,
                                          match_mask, &found_index,
                                          &found_entry, &have_found);
    if (second_bytes != nullptr) {
      matches += CountBucketMatches(second_bytes, second, match_bits,
                                    match_mask, &found_index, &found_entry,
                                    &have_found);
    }
    if (matches == 0) return false;
    if (matches > 1) {
      *ambiguous = true;
      return false;
    }
    *index = found_index;
    *in_stash = false;
    if (matched_entry != nullptr) *matched_entry = found_entry;
    return true;
  }

  // Inserts with bounded relocation. Returns false when both buckets and the
  // stash are exhausted; the candidate bucket pair is reported for dirty
  // marking (attributable failure).
  bool InsertPayload(uint64_t hash_low64, uint16_t hint, uint32_t payload,
                     uint32_t signature, uint64_t* out_first,
                     uint64_t* out_second) {
    const uint64_t first = CandidateFirst(hash_low64, hint);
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
    const uint8_t* p = SlotBytesAt(index);
    if (p == nullptr) return 0;
    uint32_t entry = 0;
    for (uint32_t i = 0; i < kEntryBytes; ++i) {
      entry |= static_cast<uint32_t>(p[i]) << (8 * i);
    }
    return entry;
  }

  uint64_t LoadStash(uint32_t index) const {
    if (index >= kStashSlots) return 0;
    if (mutating_ && !mutable_stash_.empty()) {
      return index < mutable_stash_.size() ? mutable_stash_[index] : 0;
    }
    return stash_ != nullptr && index < stash_->size() ? (*stash_)[index] : 0;
  }

  void StoreSlot(uint64_t index, uint32_t value) {
    if (index >= slot_count_) return;
    uint8_t* p = DetachChunkForWrite(index / kChunkSlots) +
                 (index % kChunkSlots) * kEntryBytes;
    for (uint32_t i = 0; i < kEntryBytes; ++i) {
      p[i] = static_cast<uint8_t>(value >> (8 * i));
    }
  }

  void StoreStash(uint32_t index, uint64_t value) {
    if (index >= kStashSlots) return;
    if (!mutating_) BeginMutation();
    if (mutable_stash_.empty()) {
      // First stash write of this mutation: detach the published stash.
      mutable_stash_.assign(kStashSlots, 0);
      if (stash_ != nullptr && !stash_->empty()) {
        std::memcpy(mutable_stash_.data(), stash_->data(),
                    std::min(static_cast<size_t>(kStashSlots), stash_->size()) *
                        sizeof(uint64_t));
      }
    }
    mutable_stash_[index] = value;
  }

  // Starts a mutation of this core. The chunk directory is not copied: a
  // chunk is detached lazily by DetachChunkForWrite on first write, keyed by
  // the owning core id, so a small delta (flush: ~160 new handles per route;
  // scatter/sink: a few hundred) pays only for the chunks it actually
  // touches and never pays a second full-directory copy. Only the writer's
  // own private copy of the directory is touched, so readers of previously
  // published generations are unaffected. A core is writer-private until it
  // is published; it must not be mutated afterwards.
  void BeginMutation() {
    if (mutating_) return;
    // The stash is detached lazily by StoreStash; most mutations never touch
    // it and must not pay an 8KB copy plus allocation per build.
    mutable_stash_.clear();
    mutating_ = true;
  }

  void EndMutation() {
    if (!mutating_) return;
    if (!mutable_stash_.empty()) {
      stash_ = std::make_shared<const std::vector<uint64_t>>(
          std::move(mutable_stash_));
    }
    mutating_ = false;
  }

  // Detaches `chunk` for writing and returns its writable base pointer.
  // A chunk is copied only when it is still owned by another core (i.e.
  // shared with a base generation or a sibling clone); chunks this core
  // already owns are written in place.
  uint8_t* DetachChunkForWrite(uint64_t chunk) {
    if (!mutating_) BeginMutation();
    if (chunk >= pages_.size()) pages_.resize(chunk + 1);
    SlotChunkPtr& slot = pages_[chunk];
    if (slot == nullptr) {
      auto fresh = std::allocate_shared<SlotChunk>(
          ChunkPoolAllocator<SlotChunk>());
      fresh->owner = core_id_;
      slot = std::move(fresh);
    } else if (slot->owner != core_id_) {
      auto copy = std::allocate_shared<SlotChunk>(
          ChunkPoolAllocator<SlotChunk>(), *slot);
      copy->owner = core_id_;
      slot = std::move(copy);
    }
    return const_cast<uint8_t*>(slot->bytes.data());
  }

  // Resolves the chunk containing `index`. The directory is shared between
  // readers and the (single) writer until EndMutation publishes.
  const SlotChunk* ResolveChunk(uint64_t chunk) const {
    return chunk < pages_.size() ? pages_[chunk].get() : nullptr;
  }

  const uint8_t* SlotBytesAt(uint64_t index) const {
    if (index >= slot_count_) return nullptr;
    const SlotChunk* chunk = ResolveChunk(index / kChunkSlots);
    if (chunk == nullptr) return nullptr;
    return chunk->bytes.data() + (index % kChunkSlots) * kEntryBytes;
  }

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
    // Every entry is written before it is read (tail guards the prefix), so
    // the 12KB zero-initialization of a value-initialized array is pure
    // overhead on the relocation path.
    std::array<SearchNode, kMaxRelocationBuckets> queue;
    uint32_t head = 0;
    uint32_t tail = 0;
    // Bucket-membership filter for the relocation BFS. The previous version
    // linear-scanned the queue for every slot of every node (up to
    // 4 * 512 * 512 comparisons for one failed insertion), which turned a
    // high-load rebuild into an O(n * K^2) walk and dominated the
    // single-route GaussDB fill (P0). An open-addressed table keeps the test
    // O(1) with a bounded stack footprint.
    constexpr uint32_t kVisitedSlots = 2 * kMaxRelocationBuckets;
    static_assert((kVisitedSlots & (kVisitedSlots - 1)) == 0,
                  "visited table must be a power of two");
    std::array<uint64_t, kVisitedSlots> visited_keys;  // bucket + 1; 0 empty
    visited_keys.fill(0);
    auto mark_visited = [&visited_keys](uint64_t bucket) {
      uint32_t pos =
          static_cast<uint32_t>(bucket) & (kVisitedSlots - 1);
      while (visited_keys[pos] != 0 && visited_keys[pos] != bucket + 1) {
        pos = (pos + 1) & (kVisitedSlots - 1);
      }
      visited_keys[pos] = bucket + 1;
    };
    auto is_visited = [&visited_keys](uint64_t bucket) {
      uint32_t pos =
          static_cast<uint32_t>(bucket) & (kVisitedSlots - 1);
      while (visited_keys[pos] != 0) {
        if (visited_keys[pos] == bucket + 1) return true;
        pos = (pos + 1) & (kVisitedSlots - 1);
      }
      return false;
    };
    queue[tail++] = SearchNode{first, -1, 0};
    mark_visited(first);
    if (second != first) {
      queue[tail++] = SearchNode{second, -1, 0};
      mark_visited(second);
    }

    while (head < tail) {
      const uint32_t node_index = head++;
      const uint64_t bucket = queue[node_index].bucket;
      for (uint32_t i = 0; i < kSlotsPerBucket; ++i) {
        const uint64_t source = SlotIndex(bucket, i);
        const uint32_t occupied = LoadSlot(source);
        const uint64_t alternate =
            AlternateBucket(bucket, Traits::HintOf(occupied));
        if (is_visited(alternate) || tail == queue.size()) continue;
        mark_visited(alternate);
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
                     uint64_t second, uint64_t* index, bool* in_stash,
                     uint32_t* matched_entry = nullptr) const {
    const uint8_t* first_bytes = LoadBucketBytes(first);
    const uint8_t* second_bytes =
        second != first ? LoadBucketBytes(second) : nullptr;
    if (second_bytes != nullptr) {
      __builtin_prefetch(second_bytes, 0, 1);
    }
    if (MatchBucketBytes(first_bytes, first, match_bits, match_mask, index,
                         in_stash, matched_entry)) {
      return true;
    }
    if (second_bytes != nullptr &&
        MatchBucketBytes(second_bytes, second, match_bits, match_mask, index,
                         in_stash, matched_entry)) {
      return true;
    }
    return false;
  }

  // Counts the masked-tag matches in one bucket and records the first one.
  // Mirrors MatchBucketBytes' peeled 24-bit decode so a unique hit costs no
  // extra memory reads; the count is what the unique probe needs.
  uint32_t CountBucketMatches(const uint8_t* p, uint64_t bucket,
                              uint32_t match_bits, uint32_t match_mask,
                              uint64_t* first_index, uint32_t* first_entry,
                              bool* have_first) const {
    if (p == nullptr) return 0;
    uint32_t count = 0;
    if (kEntryBytes == 3) {
      uint64_t lo = 0;
      uint32_t hi = 0;
      std::memcpy(&lo, p, sizeof(lo));
      std::memcpy(&hi, p + sizeof(lo), sizeof(hi));
      const uint32_t entries[kSlotsPerBucket] = {
          static_cast<uint32_t>(lo & 0xffffffu),
          static_cast<uint32_t>((lo >> 24) & 0xffffffu),
          static_cast<uint32_t>(((lo >> 48) |
                                 (static_cast<uint64_t>(hi) << 16)) &
                                0xffffffu),
          static_cast<uint32_t>(hi >> 8)};
      for (uint32_t i = 0; i < kSlotsPerBucket; ++i) {
        const uint32_t entry = entries[i];
        if (entry != 0 && (entry & match_mask) == match_bits) {
          if (count == 0) {
            *first_index = SlotIndex(bucket, i);
            *first_entry = entry;
            *have_first = true;
          }
          ++count;
        }
      }
      return count;
    }
    for (uint32_t i = 0; i < kSlotsPerBucket; ++i) {
      const uint8_t* q = p + i * kEntryBytes;
      uint32_t entry = 0;
      for (uint32_t b = 0; b < kEntryBytes; ++b) {
        entry |= static_cast<uint32_t>(q[b]) << (8 * b);
      }
      if (entry != 0 && (entry & match_mask) == match_bits) {
        if (count == 0) {
          *first_index = SlotIndex(bucket, i);
          *first_entry = entry;
          *have_first = true;
        }
        ++count;
      }
    }
    return count;
  }

  bool MatchBucketBytes(const uint8_t* p, uint64_t bucket,
                        uint32_t match_bits, uint32_t match_mask,
                        uint64_t* index, bool* in_stash,
                        uint32_t* matched_entry) const {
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
          if (matched_entry != nullptr) *matched_entry = entry;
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
        if (matched_entry != nullptr) *matched_entry = entry;
        return true;
      }
    }
    return false;
  }

  // Resolves one bucket's packed slot bytes with a single directory walk
  // (the shared_ptr chase is the read path's dominant cost; four per-bucket
  // slot probes must not pay it four times). A bucket's four slots are
  // contiguous (kChunkSlots is a multiple of kSlotsPerBucket), so the
  // returned span is exactly kSlotsPerBucket * kEntryBytes bytes. Returns
  // nullptr when the bucket is out of range or its chunk is missing (same
  // empty-table semantics as LoadSlot).
  const uint8_t* LoadBucketBytes(uint64_t bucket) const {
    return SlotBytesAt(bucket * kSlotsPerBucket);
  }

  uint64_t bucket_count_ = 0;
  uint64_t slot_count_ = 0;
  // Chunk directory: immutable once published, writer-private while this
  // core is being built; each chunk is detached by its writer on first
  // write via the owner tag, so clones share chunks without copying them.
  std::vector<SlotChunkPtr> pages_;
  std::shared_ptr<const std::vector<uint64_t>> stash_;
  uint64_t entry_count_ = 0;
  uint64_t stash_entries_ = 0;
  uint64_t core_id_ = NextCoreId();

  // Writer-only stash replica; non-empty only while mutating_.
  std::vector<uint64_t> mutable_stash_;
  bool mutating_ = false;
};

}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE

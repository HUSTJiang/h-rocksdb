// Copyright (c) 2026. Licensed under Apache 2.0 / GPLv2.
#include <algorithm>
#include <array>
#include <atomic>
#include <cstring>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <vector>

#include "db/memtable.h"
#include "db/memtable_entry.h"
#include "db/delta_read_lease.h"
#include "memory/arena.h"
#include "memory/concurrent_arena.h"
#include "memtable/delta_cu_consume_index.h"
#include "memtable/inlineskiplist.h"
#include "rocksdb/options.h"
#include "rocksdb/utilities/delta_cu_memtable.h"
#include "test_util/sync_point.h"
#include "util/hash.h"
#include "util/mutexlock.h"

namespace ROCKSDB_NAMESPACE {
namespace {
constexpr unsigned kSlots = 256, kSlabs = 17, kSlabBytes = 4096;
constexpr unsigned kInitialSlabBytes = 1024;
constexpr uint8_t kNoInlineEntry = UINT8_MAX;
constexpr unsigned kInlineCuEntries = 4;
constexpr size_t kCuCacheSlots = 16;
constexpr uint32_t kInvalidBatchWindow = (1U << 25) - 1;

size_t CuCacheIndex(uint64_t id, const char* prefix) {
  uint64_t cu;
  memcpy(&cu, prefix + 8, sizeof(cu));
  id ^= cu;
  id ^= id >> 4;
  id ^= id >> 8;
  return static_cast<size_t>(id) & (kCuCacheSlots - 1);
}
constexpr uint8_t kPresenceHasData = 1;
constexpr uint8_t kPresenceHasConsume = 2;

uint32_t Offset(const char* p) {
  return (uint32_t(uint8_t(p[0])) << 24) | (uint32_t(uint8_t(p[1])) << 16) |
         (uint32_t(uint8_t(p[2])) << 8) | uint8_t(p[3]);
}
struct CuCompare {
  using DecodedType = Slice;
  Slice decode_key(const char* p) const { return Slice(p, 16); }
  int operator()(const char* a, const char* b) const {
    return memcmp(a, b, 16);
  }
  int operator()(const char* a, const Slice& b) const {
    return memcmp(a, b.data(), 16);
  }
};
// Complex pages index only overflow versions/events. The original direct
// positions stay authoritative for their entries: no full-page reindexing.
const char* Deref(const char* p) {
  const char* entry;
  memcpy(&entry, p, sizeof(entry));
  return entry;
}
struct RefCompare {
  using DecodedType = Slice;
  const MemTableRep::KeyComparator* compare;
  Slice decode_key(const char* p) const {
    return GetLengthPrefixedSlice(Deref(p));
  }
  int operator()(const char* a, const char* b) const {
    return (*compare)(Deref(a), Deref(b));
  }
  int operator()(const char* a, const Slice& b) const {
    return (*compare)(Deref(a), b);
  }
};
using RefList = InlineSkipList<RefCompare>;

// Consume entries commonly arrive in key order. Keep those writes in dense
// fixed-size leaves and index one pointer per leaf, instead of
// allocating a skip-list node for every entry. Out-of-order inserts retain a
// skip-list fallback, so arbitrary transaction order has the same semantics.
constexpr uint16_t kReadBlockEntries = 64;
constexpr size_t kReadIndexCompactMin = 4096;
struct ReadBlock {
  std::array<const char*, kReadBlockEntries> entries{};
  std::atomic<uint16_t> count{0};
};
// Leaves start in strictly increasing key order. An append-only pointer array
// provides a binary-search directory without per-leaf skiplist nodes. Array
// growth copies only leaf pointers; old roots remain in the generation arena
// protected by the same ReadState hazard as their leaves.
class ReadBlockDirectory {
  struct Root {
    explicit Root(size_t cap) : capacity(cap) {}
    std::atomic<size_t> count{0};
    const size_t capacity;
    ReadBlock** leaves() { return reinterpret_cast<ReadBlock**>(this + 1); }
  };

 public:
  ReadBlockDirectory(const MemTableRep::KeyComparator* compare, Arena* arena)
      : compare_(compare), arena_(arena) {}

  // Exclusively called by the owning CU writer, after the first key in the
  // leaf is initialized. Readers acquire count or root before using it.
  void Append(ReadBlock* block) {
    Root* root = root_.load(std::memory_order_relaxed);
    const size_t count = root ? root->count.load(std::memory_order_relaxed) : 0;
    assert(count == 0 ||
           (*compare_)(root->leaves()[count - 1]->entries[0],
                       block->entries[0]) < 0);
    if (!root || count == root->capacity) {
      const size_t capacity = root ? root->capacity * 2 : 8;
      auto* next = new (arena_->AllocateAligned(
          sizeof(Root) + capacity * sizeof(ReadBlock*))) Root(capacity);
      if (count) memcpy(next->leaves(), root->leaves(),
                        count * sizeof(ReadBlock*));
      next->leaves()[count] = block;
      next->count.store(count + 1, std::memory_order_relaxed);
      root_.store(next, std::memory_order_release);
    } else {
      root->leaves()[count] = block;
      root->count.store(count + 1, std::memory_order_release);
    }
  }

  class Iterator {
   public:
    explicit Iterator(const ReadBlockDirectory* directory)
        : directory_(directory) {}
    bool Valid() const { return current_ != nullptr; }
    ReadBlock* block() const { return current_; }
    void Next() {
      assert(Valid());
      Position(LoadRoot(), index_ + 1);
    }
    void Prev() {
      assert(Valid());
      Position(LoadRoot(), index_ == 0 ? SIZE_MAX : index_ - 1);
    }
    void SeekToFirst() { Position(LoadRoot(), 0); }
    void SeekToLast() {
      Root* root = LoadRoot();
      const size_t count = Count(root);
      Position(root, count ? count - 1 : 0);
    }
    void RandomSeek() {
      Root* root = LoadRoot();
      const size_t count = Count(root);
      Position(root, count ? Random::GetTLSInstance()->Next64() % count : 0);
    }
    void SeekForPrev(const char* entry) {
      Root* root = LoadRoot();
      size_t left = 0, right = Count(root);
      while (left < right) {
        const size_t middle = left + (right - left) / 2;
        if ((*directory_->compare_)(root->leaves()[middle]->entries[0],
                                   entry) <= 0)
          left = middle + 1;
        else
          right = middle;
      }
      Position(root, left ? left - 1 : SIZE_MAX);
    }

   private:
    Root* LoadRoot() const {
      return directory_->root_.load(std::memory_order_acquire);
    }
    static size_t Count(Root* root) {
      return root ? root->count.load(std::memory_order_acquire) : 0;
    }
    void Position(Root* root, size_t index) {
      index_ = index;
      current_ = index < Count(root) ? root->leaves()[index] : nullptr;
    }
    const ReadBlockDirectory* directory_;
    size_t index_ = 0;
    ReadBlock* current_ = nullptr;
  };

 private:
  const MemTableRep::KeyComparator* compare_;
  Arena* arena_;
  std::atomic<Root*> root_{nullptr};
};

// One aggregate external-metadata reservation. The closed bit atomically
// orders allocation/release against memtable sealing, so retiring generations
// can return WBM capacity without a shared accounting mutex or a full CU scan.
class DeltaMetadataBudget {
 public:
  ~DeltaMetadataBudget() {
    Seal();
    if (manager_) manager_->FreeMem(state_.load(std::memory_order_relaxed) & ~kSealed);
  }
  void Attach(WriteBufferManager* manager) {
    if (manager && (manager->enabled() || manager->cost_to_cache())) {
      manager_ = manager;
      manager_->ReserveMem(state_.load(std::memory_order_relaxed));
    }
  }
  void Reserve(size_t bytes) {
    if (!bytes) return;
    if (manager_) manager_->ReserveMem(bytes);
    const auto before = state_.fetch_add(bytes, std::memory_order_acq_rel);
    assert((before & ~kSealed) <= ~kSealed - bytes);
    if (manager_ && (before & kSealed)) manager_->ScheduleFreeMem(bytes);
  }
  void Release(size_t bytes) {
    if (!bytes) return;
    const auto before = state_.fetch_sub(bytes, std::memory_order_acq_rel);
    assert((before & ~kSealed) >= bytes);
    if (manager_) {
      if (!(before & kSealed)) manager_->ScheduleFreeMem(bytes);
      manager_->FreeMem(bytes);
    }
  }
  void Seal() {
    const auto before = state_.fetch_or(kSealed, std::memory_order_acq_rel);
    if (manager_ && !(before & kSealed)) manager_->ScheduleFreeMem(before);
  }
 private:
  static constexpr size_t kSealed = size_t{1} << (sizeof(size_t) * 8 - 1);
  std::atomic<size_t> state_{0};
  WriteBufferManager* manager_ = nullptr;
};

// Read nodes are disposable; native entry bytes are not. In particular a
// pinned memtable key must survive both iterator movement and index compaction.
// Each CU writer owns its mutable tail and insertion hint. Readers pin a
// generation: a packed base, ordered leaves and an unordered skiplist.
struct ReadState {
  ReadState(const MemTableRep::KeyComparator* cmp, std::atomic<size_t>* accounting,
            DeltaMetadataBudget* budget, std::shared_ptr<const std::vector<const char*>> packed = nullptr)
      : base(std::move(packed)),
        nodes(4096),
        tail(RefCompare{cmp}, &nodes),
        blocks(cmp, &nodes), accounting_(accounting), budget_(budget) { AccountMemory(); }
  void AccountMemory() {
    const size_t bytes = sizeof(ReadState) + nodes.MemoryAllocatedBytes() - Arena::kInlineSize +
        (base ? sizeof(*base) + base->capacity() * sizeof(const char*) : 0);
    if (bytes != accounted_) {
      accounting_->fetch_add(bytes - accounted_, std::memory_order_relaxed);
      budget_->Reserve(bytes - accounted_);
      accounted_ = bytes;
    }
  }
  ~ReadState() {
    accounting_->fetch_sub(accounted_, std::memory_order_relaxed);
    budget_->Release(accounted_);
    size_t bytes = nodes.MemoryAllocatedBytes();
    TEST_SYNC_POINT_CALLBACK("DeltaCuRep::ReadIndex:ReclaimedNodes", &bytes);
  }
  std::atomic<bool> tail_nonempty{false};
  std::atomic<bool> unordered_nonempty{false};
  std::shared_ptr<const std::vector<const char*>> base;
  Arena nodes;
  // Rarely unordered entries use tail; the ordered majority lives in blocks.
  RefList tail;
  ReadBlockDirectory blocks;
  ReadBlock* append_block = nullptr;  // CU-writer owned.
  uint32_t append_offset = 0;         // Offset of the ordered leaf tail.
  void* hint = nullptr;               // Arena-owned; CU-writer owned.
  size_t count = 0;
  size_t unordered_count = 0;  // CU-writer owned; pays for consolidation.
  std::atomic<size_t>* accounting_;
  DeltaMetadataBudget* budget_;
  size_t accounted_ = 0;
};
struct ReadCu {
  char prefix[16];
  std::atomic<ReadState*> current{nullptr};
  ReadState* writing = nullptr;    // Protected by the corresponding CU writer.
  ~ReadCu() { delete current.load(std::memory_order_relaxed); }
};
using ReadCuList = InlineSkipList<CuCompare>;
// Hazard records are independent of a rep's lifetime. A thread keeps its free
// records private, so constructing a fresh SQL cursor does not compete for a
// shared free list. Thread exit returns its cache to the global pool; records
// never retain an entry/generation after a cursor releases its protection.
struct alignas(64) ReadHazard {
  std::atomic<ReadState*> state{nullptr};
  ReadHazard* next = nullptr;
  ReadHazard* free_next =
      nullptr;  // Only the owning thread's cache touches it.
};
struct ReadHazards {
  std::atomic<ReadHazard*> head{nullptr};
  std::mutex registration;
  ReadHazard* spare = nullptr;
};
ReadHazards& Hazards() {
  // A small process-lifetime pool: late Env/TLS teardown must not access
  // freed hazard records. Only empty records survive cursor destruction.
  static ReadHazards* domain = new ReadHazards;
  return *domain;
}
struct ReadHazardCache {
  ReadHazard* free = nullptr;
  size_t size = 0;
  ~ReadHazardCache() {
    if (!free) return;
    auto& domain = Hazards();
    std::lock_guard<std::mutex> lock(domain.registration);
    while (free) {
      auto* slot = free;
      free = slot->free_next;
      slot->free_next = domain.spare;
      domain.spare = slot;
    }
  }
};
ReadHazardCache& HazardCache() {
  thread_local ReadHazardCache cache;
  return cache;
}
ReadHazard* AcquireReadHazard() {
  auto& cache = HazardCache();
  if (cache.free) {
    auto* slot = cache.free;
    cache.free = slot->free_next;
    --cache.size;
    return slot;
  }
  auto& domain = Hazards();
  // Only a thread's first/nested cursor takes this short registration lock.
  // Normal construction/destruction uses its private cache in O(1) work.
  std::lock_guard<std::mutex> lock(domain.registration);
  if (domain.spare) {
    auto* slot = domain.spare;
    domain.spare = slot->free_next;
    return slot;
  }
  auto* slot = new ReadHazard;
  TEST_SYNC_POINT("DeltaCuRep::ReadIndex:NewHazard");
  slot->next = domain.head.load(std::memory_order_relaxed);
  domain.head.store(slot, std::memory_order_seq_cst);
  return slot;
}
std::atomic<uint64_t> next_read_id{1};
const std::atomic<bool> sealed_tail_changed{false};

struct Page {
  explicit Page(uint32_t w) : window(w) {
    for (auto& p : positions) p.store(0, std::memory_order_relaxed);
    for (auto& p : occupied) p.store(0, std::memory_order_relaxed);
    overflow.store(nullptr, std::memory_order_relaxed);
    for (auto& p : slabs) p.store(nullptr, std::memory_order_relaxed);
  }
  const uint32_t window;
  uint16_t slab_count = 0, used = 0;
  uint16_t slab_capacity = 0, active_slab = 0;
  std::array<uint16_t, kSlabs> slab_capacities{};
  std::atomic<RefList*> complex{nullptr};
  std::array<std::atomic<char*>, kSlabs> slabs{};
  std::array<std::atomic<uint64_t>, 4> occupied{};
  // A page-wide overflow list is shared by every slot, but most slots still
  // have only one value. This bitmap lets the direct slot stay the primary
  // representation after another slot promotes the page. Allocate the bitmap
  // only for pages that actually become complex.
  using OverflowBitmap = std::array<std::atomic<uint64_t>, 4>;
  std::atomic<OverflowBitmap*> overflow{nullptr};
  std::array<std::atomic<uint16_t>, kSlots> positions{};

  const char* Entry(unsigned slot) const {
    const uint16_t ref = positions[slot].load(std::memory_order_acquire);
    return ref ? slabs[ref >> 12].load(std::memory_order_relaxed) + (ref & 4095)
               : nullptr;
  }
  int Position(int from, bool reverse) const {
    if (from < 0 || from >= int(kSlots)) return -1;
    int word = from / 64;
    uint64_t bits = occupied[word].load(std::memory_order_acquire);
    bits &= reverse ? (~uint64_t{0} >> (63 - (from & 63)))
                    : (~uint64_t{0} << (from & 63));
    for (;;) {
      if (bits) {
        return word * 64 +
               (reverse ? 63 - __builtin_clzll(bits) : __builtin_ctzll(bits));
      }
      word += reverse ? -1 : 1;
      if (word < 0 || word == 4) return -1;
      bits = occupied[word].load(std::memory_order_acquire);
    }
  }
  // All slot publishers hold the owning CU writer lock.
  void MarkOccupied(unsigned slot) {
    auto& word = occupied[slot / 64];
    word.store(word.load(std::memory_order_relaxed) |
                   (uint64_t{1} << (slot & 63)),
               std::memory_order_release);
  }
  bool HasOverflow(unsigned slot) const {
    auto* bits = overflow.load(std::memory_order_acquire);
    return bits && ((*bits)[slot / 64].load(std::memory_order_acquire) &
                    (uint64_t{1} << (slot & 63))) != 0;
  }
  void MarkOverflow(unsigned slot) {
    auto* bits = overflow.load(std::memory_order_relaxed);
    assert(bits != nullptr);
    auto& word = (*bits)[slot / 64];
    const uint64_t mask = uint64_t{1} << (slot & 63);
    const uint64_t current = word.load(std::memory_order_relaxed);
    if ((current & mask) == 0)
      word.store(current | mask, std::memory_order_release);
  }
};

// Patricia directory: one leaf/page, one branch/actual fork. No empty radix
// arrays or scans through the 24-bit window address space.
struct Radix {
  Radix(uint32_t p, uint32_t b, Radix* a, Radix* c, Page* v)
      : prefix(p), bit(b), child{a, c}, page(v) {}
  const uint32_t prefix, bit;
  std::atomic<Radix*> child[2];
  Page* const page;
};
Page* Extreme(Radix* r, bool reverse) {
  if (!r) return nullptr;
  while (r->bit) r = r->child[reverse].load(std::memory_order_acquire);
  return r->page;
}
Page* Bound(Radix* r, uint32_t w, bool reverse) {
  if (!r) return nullptr;
  if (!r->bit)
    return (reverse ? r->prefix <= w : r->prefix >= w) ? r->page : nullptr;
  const uint32_t end = r->prefix | (r->bit * 2 - 1);
  if (reverse) {
    if (w < r->prefix) return nullptr;
    if (w >= end) return Extreme(r, true);
  } else {
    if (w > end) return nullptr;
    if (w <= r->prefix) return Extreme(r, false);
  }
  const unsigned side = (w & r->bit) != 0;
  Page* p = Bound(r->child[side].load(std::memory_order_acquire), w, reverse);
  if (p || side != unsigned(reverse)) return p;
  return Extreme(r->child[!side].load(std::memory_order_acquire), reverse);
}

struct InlineCuEntry {
  std::atomic<char*> entry{nullptr};
  std::atomic<uint8_t> next{kNoInlineEntry};
};

// A segment describes 4096 offsets; it owns no payload and proves no coverage.
// Nodes are stable until rep destruction. CU writers serialize insertion and
// counter updates; maintenance reads only release-published atomics.
struct LifecycleSegment {
  explicit LifecycleSegment(uint32_t index) : id(index) {}
  const uint32_t id;
  std::atomic<uint32_t> consume_observations{0};
  std::atomic<uint64_t> allocated_data_bytes{0};
  std::atomic<LifecycleSegment*> next{nullptr};
};
static_assert(sizeof(LifecycleSegment) <= 64);
struct LifecycleCu {
  std::atomic<LifecycleSegment*> head{nullptr};
  LifecycleSegment* recent = nullptr;  // CU writer only
  ~LifecycleCu() {
    auto* node = head.load(std::memory_order_relaxed);
    while (node) {
      auto* next = node->next.load(std::memory_order_relaxed);
      delete node;
      node = next;
    }
  }
};

struct Cu {
  char prefix[16];  // InlineSkipList key must start here.
  // Tracks publication of DATA and consume entries for merged cursors. The
  // writer already serializes updates per CU; readers use this epoch to
  // refresh the other stream only when a concurrent write could have landed
  // behind its cached cursor.
  std::atomic<uint64_t> mutation_generation{0};
  std::atomic<uint8_t> inline_head{kNoInlineEntry};
  std::atomic<uint8_t> inline_count{0};
  std::array<InlineCuEntry, kInlineCuEntries> inline_entries{};
  std::atomic<Radix*> root{nullptr};
  std::atomic<Page*> last_page{nullptr};
  std::atomic<DeltaCuConsumeIndex*> consume{nullptr};
  // Reverse link to the separately allocated ordered-read state. Writers use
  // it under writer; point Gets load it directly to avoid a second CU seek.
  std::atomic<ReadCu*> read{nullptr};
  std::atomic<LifecycleCu*> lifecycle{nullptr};
  SpinMutex writer;
  // Writer-owned sequence high-water mark, including failed encodes. A
  // strictly newer identity cannot duplicate an entry already installed.
  SequenceNumber installed_upper_bound = 0;
  std::atomic<bool> payload_queued{false};
  std::atomic<Cu*> payload_next{nullptr};
  uint32_t payload_resume_window = 0;  // Maintenance owns this cursor.
};
using CuList = InlineSkipList<CuCompare>;

// D-CFI mem: a bounded, sharded forward index from the full 16-byte CU prefix
// to the canonical Cu owned by cus_. This is deliberately not a second source
// of truth: entries never grant absence, CUs are never removed before rep
// destruction, and every miss or rejection falls back to the ordered list.
// Shards are lock-protected open-addressing tables. Growth happens under the
// shard lock and stops at a hard slot budget, leaving partial coverage rather
// than unbounded metadata. Readers copy the stable Cu* out and release the
// lock before entering CU/ReadState/consume paths.
class MemCuFastIndex {
 public:
  static constexpr size_t kShards = 64;
  static constexpr size_t kInitialSlotsPerShard = 8;
  static constexpr size_t kMinSlotsPerShard = 4;
  static constexpr size_t kMaxLoadPercent = 75;

  MemCuFastIndex(bool enabled, size_t max_slots, DeltaMetadataBudget* budget)
      : enabled_(enabled),
        max_slots_(std::max(max_slots, kShards * kMinSlotsPerShard)), budget_(budget) {}

  bool enabled() const { return enabled_; }

  const Cu* Find(const char* prefix) const {
    if (!enabled_ || prefix == nullptr) return nullptr;
    const uint64_t hash = Hash64(prefix, sizeof(Cu::prefix));
    const Shard& shard = shards_[ShardOf(hash)];
    std::lock_guard<SpinMutex> lock(shard.mutex);
    ++shard.lookups;
    const Cu* found = FindLocked(shard, prefix, hash);
    if (found) {
      ++shard.hits;
    } else {
      ++shard.misses;
    }
    return found;
  }

  // Publish only the winner of cus_.InsertConcurrently. A duplicate/no-op or a
  // full shard returns false; the caller keeps using the canonical Cu.
  bool Insert(Cu* cu) {
    if (!enabled_ || cu == nullptr) return false;
    const uint64_t hash = Hash64(cu->prefix, sizeof(Cu::prefix));
    Shard& shard = shards_[ShardOf(hash)];
    std::lock_guard<SpinMutex> lock(shard.mutex);
    if (FindLocked(shard, cu->prefix, hash) != nullptr) return false;
    if (shard.slots == nullptr) {
      const size_t initial = std::min(
          kInitialSlotsPerShard,
          std::max(kMinSlotsPerShard, max_slots_ / kShards));
      if (!Allocate(shard, initial)) {
        ++shard.rejected;
        return false;
      }
    }
    if ((shard.count + 1) * 100 >= shard.capacity * kMaxLoadPercent) {
      const size_t per_shard_limit =
          std::max(kMinSlotsPerShard, max_slots_ / kShards);
      const size_t next = std::min(shard.capacity * 2, per_shard_limit);
      if (next > shard.capacity && Grow(shard, next)) {
        // The table now has room for this insert.
      } else {
        ++shard.rejected;
        return false;
      }
    }
    InsertLocked(shard, cu, hash);
    ++shard.inserts;
    return true;
  }

  // TLS hits never reach the shard tables, so keep their counters in a small
  // per-cache-slot array. This avoids a single contended counter on the hot
  // per-caller cache path while still allowing exact aggregate reporting.
  void CountTlsHit(size_t slot) const {
    if (!enabled_) return;
    tls_hits_[slot].value.fetch_add(1, std::memory_order_relaxed);
  }

  void FillStats(MemTableRep::DeltaCuIndexStats* stats) const {
    uint64_t lookups = 0, hits = 0, misses = 0, inserts = 0, rejected = 0;
    uint64_t grows = 0, tls_hits = 0;
    for (const auto& shard : shards_) {
      std::lock_guard<SpinMutex> lock(shard.mutex);
      lookups += shard.lookups;
      hits += shard.hits;
      misses += shard.misses;
      inserts += shard.inserts;
      rejected += shard.rejected;
      grows += shard.grows;
    }
    for (const auto& counter : tls_hits_) {
      tls_hits += counter.value.load(std::memory_order_relaxed);
    }
    stats->tls_hits = tls_hits;
    stats->hash_lookups = lookups;
    stats->hash_hits = hits;
    stats->hash_misses = misses;
    stats->hash_inserts = inserts;
    stats->hash_insert_rejected = rejected;
    stats->hash_grows = grows;
    stats->hash_slots = allocated_slots_.load(std::memory_order_relaxed);
    stats->hash_bytes = stats->hash_slots * sizeof(Cu*);
  }

  size_t AllocatedBytes() const {
    return allocated_slots_.load(std::memory_order_relaxed) * sizeof(Cu*);
  }

 private:
  struct alignas(64) TlsHitCounter {
    std::atomic<uint64_t> value{0};
  };
  struct alignas(64) Shard {
    mutable SpinMutex mutex;
    std::unique_ptr<Cu*[]> slots;
    size_t capacity = 0;
    size_t count = 0;
    mutable uint64_t lookups = 0;
    mutable uint64_t hits = 0;
    mutable uint64_t misses = 0;
    mutable uint64_t inserts = 0;
    mutable uint64_t rejected = 0;
    mutable uint64_t grows = 0;
  };

  static size_t ShardOf(uint64_t hash) {
    return static_cast<size_t>(hash >> 32) & (kShards - 1);
  }

  static const Cu* FindLocked(const Shard& shard, const char* prefix,
                              uint64_t hash) {
    if (shard.slots == nullptr) return nullptr;
    const size_t mask = shard.capacity - 1;
    for (size_t probe = 0; probe < shard.capacity; ++probe) {
      const Cu* candidate = shard.slots[(hash + probe) & mask];
      if (candidate == nullptr) return nullptr;
      if (memcmp(candidate->prefix, prefix, sizeof(Cu::prefix)) == 0) {
        return candidate;
      }
    }
    return nullptr;
  }

  static void InsertLocked(Shard& shard, Cu* cu, uint64_t hash) {
    const size_t mask = shard.capacity - 1;
    size_t index = hash & mask;
    while (shard.slots[index] != nullptr) index = (index + 1) & mask;
    shard.slots[index] = cu;
    ++shard.count;
  }

  bool Allocate(Shard& shard, size_t capacity) {
    auto slots = std::make_unique<Cu*[]>(capacity);
    if (!ReserveSlots(capacity)) return false;
    shard.slots = std::move(slots);
    shard.capacity = capacity;
    return true;
  }

  bool Grow(Shard& shard, size_t capacity) {
    auto next = std::make_unique<Cu*[]>(capacity);
    if (!ReserveSlots(capacity - shard.capacity)) return false;
    const size_t mask = capacity - 1;
    for (size_t slot = 0; slot < shard.capacity; ++slot) {
      Cu* cu = shard.slots[slot];
      if (cu == nullptr) continue;
      size_t index = Hash64(cu->prefix, sizeof(Cu::prefix)) & mask;
      while (next[index] != nullptr) index = (index + 1) & mask;
      next[index] = cu;
    }
    shard.slots = std::move(next);
    shard.capacity = capacity;
    ++shard.grows;
    return true;
  }

  // Reserve a global slot delta atomically so concurrent shard growth cannot
  // overshoot the per-rep budget.
  bool ReserveSlots(size_t delta) {
    size_t current = allocated_slots_.load(std::memory_order_relaxed);
    for (;;) {
      if (current > max_slots_ || delta > max_slots_ - current) return false;
      if (allocated_slots_.compare_exchange_weak(
              current, current + delta, std::memory_order_relaxed,
              std::memory_order_relaxed)) {
        budget_->Reserve(delta * sizeof(Cu*));
        return true;
      }
    }
  }

  const bool enabled_;
  const size_t max_slots_;
  DeltaMetadataBudget* budget_;
  std::array<Shard, kShards> shards_{};
  std::atomic<size_t> allocated_slots_{0};
  mutable std::array<TlsHitCounter, kCuCacheSlots> tls_hits_{};
};

constexpr uint16_t kConsumeInstall = 0x8000;
constexpr uint16_t kBatchInstall = 0x4000;
constexpr uint16_t kInlineInstall = 0x2000;
// EncodeEntry holds the CU writer through InsertKey. This records that the
// slot was empty and had no overflow chain at allocation time, so the insert
// path can publish it directly without reloading the slot/bitmap.
constexpr uint16_t kDirectInstall = 0x0800;
// The batch sequence starts after every sequence already installed in this
// CU, and no DATA has appeared earlier in the batch. Such a consume cannot
// duplicate a DATA internal key, so InsertKey may skip both DATA probes.
constexpr uint16_t kFreshConsumeInstall = 0x1000;
// The sequence exceeds every sequence already seen in this CU, so an exact
// duplicate cannot exist in either the DATA or consume index.
constexpr uint16_t kFreshDataInstall = 0x0400;
struct CuBatchContext {
  CuBatchContext()
      : window(kInvalidBatchWindow), inline_count(0), locked(false),
        pending(false), saw_data(false), affine_monotone(true) {}
  Cu* cu = nullptr;
  Page* page = nullptr;
  // Cached under cu->writer; read generations change only at batch end.
  ReadState* write_state = nullptr;
  // Snapshotted under cu->writer and maintained by this batch while it holds
  // that lock, avoiding per-entry atomic reads on the common Put path.
  DeltaCuConsumeIndex* consume_root = nullptr;
  // If pending is false, span.sequence also holds the batch-local maximum
  // sequence observed so far; a new consume overwrites the full Span.
  DeltaCuConsumeIndex::Span span;
  const uint64_t* original_sequence = nullptr;
  uint32_t limit = 0;  // Zero denotes the exclusive 2^32 endpoint.
  // Keep the original 96-byte WriteBatch scratch contract. Window is 24 bits
  // plus an out-of-domain sentinel; remaining bits are writer-owned flags.
  uint32_t window : 25;
  uint32_t inline_count : 3;
  uint32_t locked : 1;
  uint32_t pending : 1;
  uint32_t saw_data : 1;
  uint32_t affine_monotone : 1;
};
static_assert(sizeof(CuBatchContext) <= sizeof(MemTableRep::BatchContext));
struct Install {
  Page* page;
  char* entry;
  uint16_t reference;
  uint16_t slot;
  // Original-batch and standalone state share the same stack word.
  void* owner;
  Cu* cu() const {
    return slot & kBatchInstall ? static_cast<CuBatchContext*>(owner)->cu
                               : static_cast<Cu*>(owner);
  }
};
static_assert(sizeof(Install) <=
              sizeof(MemTableRep::AllocationContext::opaque));

class DeltaCuRep final : public MemTableRep {
 public:
  DeltaCuRep(const KeyComparator& cmp, Allocator* allocator,
             bool mem_cu_fast_index = false,
             size_t max_fast_index_slots = size_t{1} << 18)
      : MemTableRep(allocator),
        cmp_(cmp),
        cu_fast_index_(mem_cu_fast_index, max_fast_index_slots, &metadata_budget_),
        cus_(CuCompare(), allocator),
        read_arena_(4096, nullptr),
        read_cus_(CuCompare(), &read_arena_) {
    read_arena_charged_.store(read_arena_.MemoryAllocatedBytes(), std::memory_order_relaxed);
    metadata_budget_.Reserve(sizeof(DeltaCuRep) - Arena::kInlineSize +
                             read_arena_.MemoryAllocatedBytes());
  }
  ~DeltaCuRep() override {
    CuList::Iterator data(&cus_);
    for (data.SeekToFirst(); data.Valid(); data.Next()) {
      const auto* cu = reinterpret_cast<const Cu*>(data.key());
      delete cu->lifecycle.load(std::memory_order_relaxed);
    }
    ReadCuList::Iterator cu(&read_cus_);
    for (cu.SeekToFirst(); cu.Valid(); cu.Next())
      const_cast<ReadCu*>(reinterpret_cast<const ReadCu*>(cu.key()))->~ReadCu();
  }

  void* BeginBatchContext(BatchContext* storage,
                          const uint64_t* original_sequence) override {
    auto* batch = new (storage) CuBatchContext;
    batch->original_sequence = original_sequence;
    return batch;
  }
  void AppendDeltaLifecycleSegments(
      std::vector<DeltaLifecycleSegment>* output) const override {
    CuList::Iterator iterator(&cus_);
    for (iterator.SeekToFirst(); iterator.Valid(); iterator.Next()) {
      const auto* cu = reinterpret_cast<const Cu*>(iterator.key());
      auto* life = cu->lifecycle.load(std::memory_order_acquire);
      if (!life) continue;
      for (auto* node = life->head.load(std::memory_order_acquire); node;
           node = node->next.load(std::memory_order_acquire)) {
        DeltaLifecycleSegment hint{};
        memcpy(hint.cu.data(), cu->prefix, 16);
        hint.segment = node->id;
        hint.consume_observations =
            node->consume_observations.load(std::memory_order_acquire);
        hint.allocated_data_bytes =
            node->allocated_data_bytes.load(std::memory_order_acquire);
        output->push_back(hint);
      }
    }
  }

  LifecycleSegment* Lifecycle(Cu* cu, uint32_t offset) {
    auto* life = cu->lifecycle.load(std::memory_order_relaxed);
    if (!life) {
      life = new LifecycleCu;
      lifecycle_bytes_.fetch_add(sizeof(LifecycleCu), std::memory_order_relaxed);
      metadata_budget_.Reserve(sizeof(LifecycleCu));
      cu->lifecycle.store(life, std::memory_order_release);
    }
    const uint32_t id = offset >> 12;
    if (life->recent && life->recent->id == id) return life->recent;
    auto* link = life->recent && life->recent->id < id
                     ? &life->recent->next : &life->head;
    auto* node = link->load(std::memory_order_relaxed);
    while (node && node->id < id) {
      link = &node->next;
      node = link->load(std::memory_order_relaxed);
    }
    if (!node || node->id != id) {
      auto* inserted = new LifecycleSegment(id);
      lifecycle_bytes_.fetch_add(sizeof(LifecycleSegment), std::memory_order_relaxed);
      metadata_budget_.Reserve(sizeof(LifecycleSegment));
      inserted->next.store(node, std::memory_order_relaxed);
      link->store(inserted, std::memory_order_release);
      node = inserted;
    }
    life->recent = node;
    return node;
  }
  void RecordDataAllocation(Cu* cu, uint32_t offset, size_t bytes) {
    if (cu->consume.load(std::memory_order_relaxed)) QueuePayloadCandidate(cu);
    auto& total = Lifecycle(cu, offset)->allocated_data_bytes;
    total.store(total.load(std::memory_order_relaxed) + bytes,
                std::memory_order_release);
  }
  void RecordConsumeCandidate(Cu* cu, uint32_t first, uint32_t last) {
    QueuePayloadCandidate(cu);
    for (uint64_t offset = first; offset <= last;) {
      const uint64_t end = std::min(uint64_t(last) + 1,
                                   ((offset >> 12) + 1) << 12);
      auto& count = Lifecycle(cu, static_cast<uint32_t>(offset))
                        ->consume_observations;
      count.store(static_cast<uint32_t>(std::min(uint64_t{4096},
                      count.load(std::memory_order_relaxed) + end - offset)),
                  std::memory_order_release);
      offset = end;
    }
  }

  void FlushConsume(CuBatchContext* batch) {
    if (!batch->pending) return;
    auto* root = batch->consume_root;
    assert(root != nullptr);
    const bool inserted = root->AddSpanLocked(batch->span);
    assert(inserted);
    (void)inserted;
    RecordConsumeCandidate(batch->cu, batch->span.first, batch->span.last);
    batch->pending = false;
  }
  void EndBatchContext(void* context) override {
    auto* batch = static_cast<CuBatchContext*>(context);
    if (batch->locked) {
      FlushConsume(batch);
      batch->cu->installed_upper_bound = std::max(
          batch->cu->installed_upper_bound,
          batch->original_sequence ? *batch->original_sequence : UINT64_MAX);
      // A WriteBatch publishes its key sequence after EndBatchContext, so one
      // per-CU generation store here is sufficient for every installed key.
      PublishMutation(batch->cu);
      CompactReadIndex(batch->cu);
      if (read_retirement_pending_.load(std::memory_order_acquire))
        TryReclaimReadStates();
      batch->cu->writer.unlock();
      batch->locked = false;
    }
  }

  KeyHandle EncodeEntry(size_t len, const Slice& key, const Slice& value,
                        uint64_t packed, char** buf, AllocationContext* context,
                        void* batch_context) override {
    // Codec is an explicit factory contract, not a heuristic per-key format.
    assert(key.size() == 28);
    auto* batch = static_cast<CuBatchContext*>(batch_context);
    Cu* cu;
    if (batch) {
      cu = batch->cu;
      if (!cu || memcmp(cu->prefix, key.data(), 16)) {
        EndBatchContext(batch);
        cu = batch->cu = FindCu(key.data());
        batch->page = nullptr;
        batch->window = kInvalidBatchWindow;
      }
      if (!batch->locked) {
        cu->writer.lock();
        batch->locked = true;
        batch->write_state = nullptr;
        // When no consume span is pending, span.sequence doubles as this
        // batch's local DATA sequence high-water mark. The CU's persistent
        // bound is written once at EndBatchContext instead of once per key.
        batch->span.sequence = cu->installed_upper_bound;
        batch->saw_data = false;
        batch->affine_monotone = true;
        batch->consume_root =
            cu->consume.load(std::memory_order_acquire);
        batch->inline_count =
            cu->inline_count.load(std::memory_order_relaxed);
        TEST_SYNC_POINT("DeltaCuRep::Batch:Lock");
      }
    } else {
      cu = FindCu(key.data());
      cu->writer.lock();
    }
    const SequenceNumber sequence = packed >> 8;
    bool fresh_data = false;
    if (batch && batch->original_sequence) {
      fresh_data = sequence > batch->span.sequence;
    } else if (!batch) {
      if (sequence > cu->installed_upper_bound) {
        fresh_data = true;
        cu->installed_upper_bound = sequence;
      }
    }
    const uint32_t offset = Offset(key.data() + 16);
    const uint32_t window = offset >> 8;
    const uint16_t batch_flag = batch ? kBatchInstall : 0;
    if ((packed & 255) == kTypeDeletion) {
      assert(value.empty() && len >= 38 && len <= 46);
      const bool fresh = batch && batch->original_sequence &&
                         !batch->saw_data &&
                         (packed >> 8) > cu->installed_upper_bound;
      Page* page = nullptr;
      if (!fresh) {
        page = batch && batch->window == window ? batch->page
                                               : PeekPage(cu, window);
        if (batch) {
          batch->page = page;
          batch->window = window;
        }
      }
      *buf = context->scratch;
      EncodeNativeMemTableEntry(*buf, key, value, packed);
      const uint16_t fresh_flag = fresh ? kFreshConsumeInstall : 0;
      return new (context) Install{page, *buf, uint16_t(len - 38),
                                   uint16_t(kConsumeInstall | batch_flag |
                                            fresh_flag),
                                   batch ? static_cast<void*>(batch) : cu};
    }
    if (batch) {
      FlushConsume(batch);
      if (batch->original_sequence && sequence > batch->span.sequence)
        batch->span.sequence = sequence;
      batch->saw_data = true;
    }
    const bool inline_available =
        batch ? batch->consume_root == nullptr &&
                    batch->inline_count < kInlineCuEntries
              : cu->consume.load(std::memory_order_acquire) == nullptr &&
                    cu->inline_count.load(std::memory_order_relaxed) <
                        kInlineCuEntries;
    if (inline_available) {
      if (batch) {
        batch->page = nullptr;
        batch->window = kInvalidBatchWindow;
      }
      auto* install = new (context)
          Install{nullptr, allocator_->Allocate(len),
                  uint16_t(batch ? batch->inline_count
                        : cu->inline_count.load(std::memory_order_relaxed)),
                  uint16_t(kInlineInstall | batch_flag),
                  batch ? static_cast<void*>(batch) : cu};
      RecordDataAllocation(cu, offset, len);
      *buf = install->entry;
      EncodeNativeMemTableEntry(*buf, key, value, packed);
      return install;
    }
    Page* page = batch && batch->window == window && batch->page
                     ? batch->page
                     : FindPage(cu, window);
    if (batch) {
      batch->page = page;
      batch->window = window;
    }
    auto* install =
        new (context) Install{page, nullptr, 0, uint16_t(offset & 255), cu};
    RefList* page_overflow = page->complex.load(std::memory_order_relaxed);
    const char* base = page->Entry(install->slot);
    if (!page_overflow && (base || len >= kSlabBytes)) {
      MakeComplex(page);
      page_overflow = page->complex.load(std::memory_order_relaxed);
    }
    // Keep one short direct value for every unused slot even after another
    // slot requires the page overflow skiplist. Slots with another version,
    // an existing overflow run, or a value larger than one slab use overflow.
    bool use_slab = len < kSlabBytes && base == nullptr &&
                    (!page_overflow || !page->HasOverflow(install->slot));
    if (use_slab &&
        (page->slab_count == 0 || page->used + len > page->slab_capacity)) {
      // Reuse holes left by retired slabs before extending the page. Stable
      // slot references keep their original slab index; no live row is moved.
      unsigned slab_index = 0;
      while (slab_index < page->slab_count &&
             page->slabs[slab_index].load(std::memory_order_relaxed)) ++slab_index;
      // The 16-bit reference reserves four bits for the slab index.
      if (slab_index >= kSlabs - 1) {
        if (!page_overflow) {
          MakeComplex(page);
          page_overflow = page->complex.load(std::memory_order_relaxed);
        }
        use_slab = false;
      } else {
        unsigned capacity = kSlabBytes;
        if (page->slab_count == 0) {
          capacity = kInitialSlabBytes;
          while (capacity < len + 1) capacity *= 2;
        }
        char* slab = AllocatePayloadSlab(cu, capacity);
        RecordDataAllocation(cu, offset, capacity);
        page->slab_capacities[slab_index] = static_cast<uint16_t>(capacity);
        page->slabs[slab_index].store(slab, std::memory_order_relaxed);
        page->slab_count = std::max(page->slab_count, uint16_t(slab_index + 1));
        page->active_slab = uint16_t(slab_index);
        page->slab_capacity = static_cast<uint16_t>(capacity);
        // Zero is the empty reference. Reserve it in slab zero only.
        page->used = slab_index == 0 ? 1 : 0;
      }
    }
    if (!use_slab) {
      *buf = allocator_->Allocate(len);
      RecordDataAllocation(cu, offset, len);
    } else {
      install->reference =
          uint16_t(page->active_slab * kSlabBytes + page->used);
      *buf = page->slabs[page->active_slab].load(std::memory_order_relaxed) +
             page->used;
      page->used = uint16_t(page->used + len);
    }
    install->entry = *buf;
    EncodeNativeMemTableEntry(*buf, key, value, packed);
    if (fresh_data) install->slot |= kFreshDataInstall;
    if (use_slab) install->slot |= kDirectInstall;
    install->slot |= batch_flag;
    if (batch) install->owner = batch;
    return install;
  }

  // Key-unaware allocations remain valid for direct MemTableRep callers.
  // Only this legacy API needs a temporary header; MemTable uses stack state.
  KeyHandle Allocate(size_t len, char** buf) override {
    char* storage = allocator_->AllocateAligned(sizeof(Install) + len);
    auto* i = new (storage)
        Install{nullptr, storage + sizeof(Install), 0, 0, nullptr};
    *buf = i->entry;
    return i;
  }
  void AbortAllocation(KeyHandle handle) override {
    auto* i = static_cast<Install*>(handle);
    if (!(i->slot & kBatchInstall) && i->cu()) i->cu()->writer.unlock();
  }
  bool InsertKey(KeyHandle handle) override {
    auto* i = static_cast<Install*>(handle);
    auto* batch = i->slot & kBatchInstall
                      ? static_cast<CuBatchContext*>(i->owner)
                      : nullptr;
    if (i->slot & kInlineInstall) {
      Cu* cu = i->cu();
      const bool inserted = InsertInline(cu, i->entry);
      if (inserted && batch) {
        assert(batch->inline_count < kInlineCuEntries);
        ++batch->inline_count;
      }
      if (inserted) {
        MarkHasData();
        RecordMutation(cu, batch);
      }
      AbortAllocation(handle);
      return inserted;
    }
    if (i->slot & kConsumeInstall) {
      Slice internal = GetLengthPrefixedSlice(i->entry);
      Slice user = ExtractUserKey(internal);
      const auto sequence = GetInternalKeySeqno(internal);
      const uint32_t offset = Offset(user.data() + 16);
      bool duplicate = false;
      if (!(i->slot & kFreshConsumeInstall)) {
        TEST_SYNC_POINT_CALLBACK("DeltaCuRep::Consume:DuplicateProbe", nullptr);
        duplicate = DataContainsInline(i->cu(), i->entry) ||
                    (i->page && DataContains(i->page, offset & 255, i->entry));
      }
      bool inserted = false;
      if (!duplicate) {
        auto* root = batch
                         ? batch->consume_root
                         : i->cu()->consume.load(std::memory_order_acquire);
        if (!root) {
          root = new (allocator_->AllocateAligned(sizeof(DeltaCuConsumeIndex)))
              DeltaCuConsumeIndex(allocator_, i->cu()->prefix, i->reference,
                                  &i->cu()->writer);
          i->cu()->consume.store(root, std::memory_order_release);
        }
        if (batch) batch->consume_root = root;
        assert(root->protection_bytes() == i->reference);
        TEST_SYNC_POINT_CALLBACK("DeltaCuRep::Consume:Checksum", i->entry + 38);
        if (batch) {
          if (batch->pending && batch->span.affine &&
              batch->span.sequence == sequence &&
              offset >= batch->span.first && offset <= batch->span.last) {
            char event[8];
            batch->span.EncodeEventAt(event, offset);
            if (!memcmp(event, user.data() + 20, 8)) {
              AbortAllocation(handle);
              return false;
            }
          }
          if (batch->pending && offset <= batch->span.last)
            batch->affine_monotone = false;
          const bool fresh_monotone = batch->affine_monotone &&
              batch->original_sequence && !batch->saw_data &&
              sequence > batch->cu->installed_upper_bound;
          if (batch->pending && fresh_monotone &&
              batch->span.sequence == sequence &&
              uint64_t(batch->span.last) + 1 == offset &&
              (batch->span.affine || batch->span.first == batch->span.last)) {
            const uint64_t previous_event =
                batch->span.EventAt(batch->span.last);
            DeltaCuConsumeIndex::Span point{};
            memcpy(point.event.data(), user.data() + 20, 8);
            if (previous_event != UINT64_MAX &&
                previous_event + 1 == point.EventAt(0)) {
              if (!batch->span.affine) {
                const uint64_t intercept = previous_event - batch->span.first;
                for (unsigned n = 0; n < 8; ++n)
                  batch->span.event[n] = char(intercept >> (56 - 8 * n));
                batch->span.affine = true;
              }
              root->ExtendSpan(&batch->span, offset, i->entry + 38);
              IndexEntry(*i, offset);
              RecordMutation(i->cu(), batch);
              return true;
            }
          }
          if (batch->pending && batch->span.sequence == sequence &&
              !batch->span.affine &&
              !memcmp(batch->span.event.data(), user.data() + 20, 8)) {
            if (offset >= batch->span.first && offset <= batch->span.last) {
              AbortAllocation(handle);
              return false;
            }
            if (uint64_t(batch->span.last) + 1 == offset &&
                (batch->limit == 0 || offset < batch->limit)) {
              root->ExtendSpan(&batch->span, offset, i->entry + 38);
              IndexEntry(*i, offset);
              RecordMutation(i->cu(), batch);
              return true;
            }
          }
          FlushConsume(batch);
          inserted = root->BeginSpanLocked(user, sequence, i->entry + 38,
                                           &batch->span, &batch->limit);
          batch->pending = inserted;
        } else {
          inserted = root->AddLocked(user, sequence, i->entry + 38);
          if (inserted) RecordConsumeCandidate(i->cu(), offset, offset);
        }
      }
      if (inserted) {
        IndexEntry(*i, offset);
        MarkHasConsume();
        RecordMutation(i->cu(), batch);
      }
      AbortAllocation(handle);
      return inserted;
    }
    if (!i->page) {
      Slice key = UserKey(i->entry);
      assert(key.size() == 28);
      i->owner = FindCu(key.data());
      i->cu()->writer.lock();
      const SequenceNumber sequence =
          GetInternalKeySeqno(GetLengthPrefixedSlice(i->entry));
      const bool fresh_data = sequence > i->cu()->installed_upper_bound;
      if (fresh_data) i->cu()->installed_upper_bound = sequence;
      i->page = FindPage(i->cu(), Offset(key.data() + 16) >> 8);
      i->slot = uint16_t(Offset(key.data() + 16) & 255);
      if (fresh_data) i->slot |= kFreshDataInstall;
      MakeComplex(i->page);
    }
    auto* consume_root = batch
                             ? batch->consume_root
                             : i->cu()->consume.load(std::memory_order_acquire);
    const bool fresh_data = (i->slot & kFreshDataInstall) != 0;
    if (consume_root && !fresh_data) {
      Slice internal = GetLengthPrefixedSlice(i->entry);
      const SequenceNumber sequence = GetInternalKeySeqno(internal);
      if (consume_root->MayContainSequence(sequence) &&
          consume_root->ContainsLocked(ExtractUserKey(internal), sequence)) {
        AbortAllocation(handle);
        return false;
      }
    }
    if (!fresh_data) {
      TEST_SYNC_POINT("DeltaCuRep::Data:DuplicateProbe");
      if (DataContainsInline(i->cu(), i->entry)) {
        AbortAllocation(handle);
        return false;
      }
    }
    Page* p = i->page;
    bool inserted = true;
    const unsigned slot = i->slot & 255;
    if (i->slot & kDirectInstall) {
      // The CU writer stayed locked from EncodeEntry, so the slot and its
      // overflow state cannot have changed since the direct-route decision.
      // This common path needs no page-complexity or slot-state reload.
      // The following occupancy release publishes this relaxed slot value.
      p->positions[slot].store(i->reference, std::memory_order_relaxed);
      p->MarkOccupied(slot);
    } else {
      RefList* complex = p->complex.load(std::memory_order_relaxed);
      if (complex) {
        const char* base = p->Entry(slot);
        if (base && !fresh_data && cmp_(base, i->entry) == 0) {
          inserted = false;
        } else if (!base && i->reference != 0 && !p->HasOverflow(slot)) {
          p->positions[slot].store(i->reference,
                                   std::memory_order_relaxed);
          p->MarkOccupied(slot);
        } else {
          TEST_SYNC_POINT_CALLBACK("DeltaCuRep::PageOverflow:Insert", nullptr);
          char* ref = complex->AllocateKey(sizeof(i->entry));
          memcpy(ref, &i->entry, sizeof(i->entry));
          inserted = complex->Insert(ref);
          if (inserted) p->MarkOverflow(slot);
        }
      } else {
        p->positions[slot].store(i->reference, std::memory_order_relaxed);
        p->MarkOccupied(slot);
      }
    }
    if (inserted) {
      MarkHasData();
      RecordMutation(i->cu(), batch);
    }
    AbortAllocation(handle);
    return inserted;
  }
  void Insert(KeyHandle h) override { InsertKey(h); }
  bool InsertKeyConcurrently(KeyHandle h) override { return InsertKey(h); }
  void InsertConcurrently(KeyHandle h) override { InsertKey(h); }
  // Arena-owned payload, including pool blocks, is already charged by the
  // MemTable allocator. Count external metadata exactly once and retain charges
  // for retired index generations until readers actually release them.
  size_t ApproximateMemoryUsage() override { return MetadataBytes(); }
  size_t MetadataBytes() const {
    return sizeof(DeltaCuRep) - Arena::kInlineSize + read_arena_.MemoryAllocatedBytes() +
        read_state_bytes_.load(std::memory_order_relaxed) +
        lifecycle_bytes_.load(std::memory_order_relaxed) + cu_fast_index_.AllocatedBytes();
  }
  void SetWriteBufferManager(WriteBufferManager* manager) override {
    metadata_budget_.Attach(manager);
  }
  bool HasTransientKeys() const override { return false; }
  DeltaPayloadReclaimResult ReclaimDeltaPayload(
      void* context, DeltaPayloadSafe safe, DeltaPayloadPublish publish,
      DeltaPayloadPublished published) override {
    DeltaPayloadReclaimResult result;
    if (payload_scan_.test_and_set(std::memory_order_acquire)) return result;
    struct ScanGuard {
      std::atomic_flag* flag;
      ~ScanGuard() { flag->clear(std::memory_order_release); }
    } scan_guard{&payload_scan_};
    if (read_only_.load(std::memory_order_acquire)) return result;
    // Stage at most one slab of survivors outside the writer/gates. Reuse an
    // existing destination slab after readers leave instead of allocating a
    // second payload generation. Temporary bytes participate in the original
    // memtable/WBM budget and are released even if publication loses a race.
    struct PackedPage {
      PackedPage(std::atomic<size_t>* accounting_arg,
                 DeltaMetadataBudget* budget_arg)
          : accounting(accounting_arg), budget(budget_arg) {
        accounting->fetch_add(sizeof(PackedPage), std::memory_order_relaxed);
        budget->Reserve(sizeof(PackedPage));
      }
      ~PackedPage() {
        accounting->fetch_sub(sizeof(PackedPage), std::memory_order_relaxed);
        budget->Release(sizeof(PackedPage));
      }
      std::array<char, kSlabBytes> bytes;
      std::array<uint16_t, kSlots> positions{};
      size_t size = 0;
      unsigned destination = 0;
      std::atomic<size_t>* accounting;
      DeltaMetadataBudget* budget;
    };
    struct Plan {
      Cu* cu;
      Page* page;
      uint64_t generation;
      uint64_t entries = 0, bytes = 0;
      uint32_t slabs = 0;
      std::array<uint64_t, 4> slots{};
      std::unique_ptr<PackedPage> packed;
    };
    std::vector<Plan> plans;
    std::vector<DeltaCuConsumeIndex::Span> coverage;
    {
      DeltaReadLease lease(&payload_publish_);
      // Consume publication coalesces each CU once into its existing pool
      // shard. Snapshot the queues once: retries/new writes wait for the next
      // sweep, so this job cannot visit a CU twice or construct duplicate
      // plans.
      for (unsigned shard = 0; shard < payload_pools_.size(); ++shard) {
        if (!payload_pending_[shard])
          payload_pending_[shard] = payload_pools_[shard].candidates.exchange(
              nullptr, std::memory_order_acquire);
      }
      size_t pages = 0, cus = 0, packed_pages = 0;
      unsigned empty = 0;
      while (pages < 1024 && cus < 2048 && empty < payload_pools_.size()) {
        const unsigned shard = payload_next_shard_++ & 63;
        auto* cu = payload_pending_[shard];
        if (!cu) {
          ++empty;
          continue;
        }
        empty = 0;
        ++cus;
        payload_pending_[shard] =
            cu->payload_next.load(std::memory_order_relaxed);
        cu->payload_queued.store(false, std::memory_order_release);
        auto* consume = cu->consume.load(std::memory_order_acquire);
        if (!consume) continue;
        const uint64_t generation =
            cu->mutation_generation.load(std::memory_order_acquire);
        bool retry = false;
        Page* page = Bound(cu->root.load(std::memory_order_acquire),
                           cu->payload_resume_window, false);
        for (; page && pages < 1024;
             page = Bound(cu->root.load(std::memory_order_acquire),
                          page->window + 1, false)) {
          ++pages;
          if (page->complex.load(std::memory_order_acquire)) continue;
          Plan plan{cu, page, generation};
          bool captured = false;
          auto status = consume->TrySnapshotWindow(page->window << 8,
                                                   (page->window << 8) | 255,
                                                   &coverage, &captured);
          if (!status.ok() || !captured) {
            status.PermitUncheckedError();
            retry = true;
            continue;
          }
          std::array<uint64_t, kSlabs> slab_entries{}, slab_bytes{};
          uint32_t retained_slabs = 0, seen_slabs = 0;
          std::array<uint64_t, 4> dead_slots{};
          std::array<const char*, kSlots> live_payload{};
          size_t live_bytes = 0, live_entries = 0;
          uint64_t dead_entries = 0, dead_bytes = 0;
          auto retain = [&](unsigned slot, unsigned slab, const char* entry) {
            retained_slabs |= uint32_t{1} << slab;
            ++live_entries;
            live_payload[slot] = entry;
          };
          auto entry_size = [&](const Slice& internal) {
            const Slice value =
                GetLengthPrefixedSlice(internal.data() + internal.size());
            return VarintLength(internal.size()) + internal.size() +
                   VarintLength(value.size()) + value.size() +
                   consume->protection_bytes();
          };
          auto identity = [](const auto& a, const auto& b) {
            if (a.affine != b.affine) return a.affine ? 1 : -1;
            return memcmp(a.event.data(), b.event.data(), a.event.size());
          };
          for (int slot = page->Position(0, false); slot >= 0;
               slot = page->Position(slot + 1, false)) {
            retry = true;
            const auto reference =
                page->positions[slot].load(std::memory_order_acquire);
            if (!reference) {
              retained_slabs = UINT32_MAX;
              break;
            }
            const unsigned slab = reference >> 12;
            seen_slabs |= uint32_t{1} << slab;
            const char* entry =
                page->slabs[slab].load(std::memory_order_relaxed) +
                (reference & 4095);
            const Slice internal = GetLengthPrefixedSlice(entry);
            if (ExtractValueType(internal) != kTypeValue) {
              retain(slot, slab, entry);
              continue;
            }
            const auto sequence = GetInternalKeySeqno(internal);
            const Slice user = ExtractUserKey(internal);
            SequenceNumber deletion = 0;
            const uint32_t offset = Offset(user.data() + 16);
            DeltaCuConsumeIndex::Span lookup{};
            memcpy(lookup.event.data(), user.data() + 20, 8);
            for (unsigned kind = 0; kind < 2; ++kind) {
              lookup.affine = kind != 0;
              if (lookup.affine) {
                const auto intercept = lookup.EventAt(0) - offset;
                for (unsigned n = 0; n < 8; ++n)
                  lookup.event[n] = char(intercept >> (56 - 8 * n));
              }
              auto span =
                  std::lower_bound(coverage.begin(), coverage.end(), lookup,
                                   [&](const auto& a, const auto& b) {
                                     return identity(a, b) < 0;
                                   });
              for (; span != coverage.end() && identity(*span, lookup) == 0;
                   ++span) {
                if (span->sequence <= sequence) break;
                if (span->first <= offset && offset <= span->last)
                  deletion = std::max(deletion, span->sequence);
              }
            }
            if (!deletion || !safe(context, deletion, sequence)) {
              retain(slot, slab, entry);
              continue;
            }
            const size_t entry_bytes = entry_size(internal);
            ++slab_entries[slab];
            slab_bytes[slab] += entry_bytes;
            ++dead_entries;
            dead_bytes += entry_bytes;
            dead_slots[slot / 64] |= uint64_t{1} << (slot & 63);
          }
          for (unsigned slab = 0; slab < kSlabs - 1; ++slab) {
            if (!slab_entries[slab] || (retained_slabs & (uint32_t{1} << slab)))
              continue;
            plan.slabs |= uint32_t{1} << slab;
            plan.entries += slab_entries[slab];
            plan.bytes += slab_bytes[slab];
          }
          // Whole dead slabs stay the cheapest path. Only compact a sparse
          // page when survivors span multiple slabs, fit one existing 4 KiB
          // slab, and at least three quarters of its rows can be retired.
          // Nonzero slab indices always have full capacity; index zero may
          // be the smaller initial slab and reserves reference zero.
          if (packed_pages < 16 && retained_slabs != UINT32_MAX &&
              __builtin_popcount(retained_slabs) > 1 &&
              dead_entries >= 3 * live_entries) {
            std::array<uint16_t, kSlots> live_sizes{};
            for (unsigned slot = 0; slot < kSlots && live_bytes <= kSlabBytes;
                 ++slot) {
              if (!live_payload[slot]) continue;
              const size_t bytes =
                  entry_size(GetLengthPrefixedSlice(live_payload[slot]));
              live_sizes[slot] = static_cast<uint16_t>(bytes);
              live_bytes += bytes;
            }
            if (live_bytes <= kSlabBytes) {
              plan.packed = std::make_unique<PackedPage>(&lifecycle_bytes_,
                                                         &metadata_budget_);
              auto& packed = *plan.packed;
              packed.destination = __builtin_ctz(retained_slabs & ~uint32_t{1});
              for (unsigned slot = 0; slot < kSlots; ++slot) {
                if (!live_payload[slot]) continue;
                packed.positions[slot] = static_cast<uint16_t>(
                    packed.destination * kSlabBytes + packed.size);
                memcpy(packed.bytes.data() + packed.size, live_payload[slot],
                       live_sizes[slot]);
                packed.size += live_sizes[slot];
              }
              plan.slabs = seen_slabs & ~(uint32_t{1} << packed.destination);
              plan.entries = dead_entries;
              plan.bytes = dead_bytes;
              plan.slots = dead_slots;
              ++packed_pages;
            }
          }
          if (plan.slabs) {
            if (!plan.packed) {
              for (int slot = page->Position(0, false); slot >= 0;
                   slot = page->Position(slot + 1, false)) {
                const auto reference =
                    page->positions[slot].load(std::memory_order_acquire);
                if (reference &&
                    (plan.slabs & (uint32_t{1} << (reference >> 12))))
                  plan.slots[slot / 64] |= uint64_t{1} << (slot & 63);
              }
            }
            plans.push_back(std::move(plan));
          }
        }
        // Unsupported complex/inline payload keeps its native lifetime. A
        // later write queues the CU again; simple retained pages retry when
        // retention or readers advance, with bounded work in each sweep.
        cu->payload_resume_window = page ? page->window : 0;
        if (retry || page) QueuePayloadCandidate(cu);
      }
    }
    TEST_SYNC_POINT("DeltaCuRep::Payload:PlanReady");
    // Plans use stable Page/CU anchors. No reader/sequence capture can cross
    // this short publication; writers are never stopped while coverage scans.
    for (size_t first = 0; first < plans.size();) {
      auto* cu = plans[first].cu;
      size_t last = first + 1;
      while (last < plans.size() && plans[last].cu == cu && last - first < 16)
        ++last;
      const uint64_t generation = plans[first].generation;
      size_t next_cu = last;
      while (next_cu < plans.size() && plans[next_cu].cu == cu) ++next_cu;
      if (!cu->writer.try_lock()) {
        first = next_cu;
        continue;
      }
      // Sealing and the pool synchronize only with bounded publication. Try
      // every lock before closing reader entry; maintenance never waits.
      std::unique_lock<std::mutex> publication(payload_maintenance_,
                                               std::try_to_lock);
      auto& pool = PayloadPoolFor(cu);
      const bool pool_locked = publication.owns_lock() && pool.mutex.try_lock();
      if (!pool_locked || read_only_.load(std::memory_order_acquire) ||
          std::any_of(plans.begin() + first, plans.begin() + last,
                      [](const Plan& plan) {
                        return plan.page->complex.load(
                                   std::memory_order_acquire) != nullptr;
                      }) ||
          cu->mutation_generation.load(std::memory_order_acquire) !=
              generation ||
          !publish(context)) {
        if (pool_locked) pool.mutex.unlock();
        cu->writer.unlock();
        first = next_cu;
        continue;
      }
      if (!DeltaReadLease::TryClose(&payload_publish_)) {
        published(context);
        pool.mutex.unlock();
        cu->writer.unlock();
        first = next_cu;
        continue;
      }
      uint64_t entries = 0, bytes = 0, capacity = 0;
      for (size_t n = first; n < last; ++n) {
        const auto& plan = plans[n];
        auto* page = plan.page;
        uint64_t reclaimed_capacity = 0;
        if (plan.packed) {
          const auto& packed = *plan.packed;
          memcpy(
              page->slabs[packed.destination].load(std::memory_order_relaxed),
              packed.bytes.data(), packed.size);
          for (unsigned slot = 0; slot < kSlots; ++slot)
            if (packed.positions[slot])
              page->positions[slot].store(packed.positions[slot],
                                          std::memory_order_relaxed);
          page->active_slab = static_cast<uint16_t>(packed.destination);
          page->used = static_cast<uint16_t>(packed.size);
          page->slab_capacity = kSlabBytes;
        }
        for (unsigned word = 0; word < plan.slots.size(); ++word) {
          uint64_t slots = plan.slots[word];
          while (slots) {
            const unsigned bit = __builtin_ctzll(slots);
            page->positions[word * 64 + bit].store(0,
                                                   std::memory_order_relaxed);
            slots &= slots - 1;
          }
          page->occupied[word].store(
              page->occupied[word].load(std::memory_order_relaxed) &
                  ~plan.slots[word],
              std::memory_order_relaxed);
        }
        for (unsigned slab_index = 0; slab_index < page->slab_count;
             ++slab_index) {
          if (!(plan.slabs & (uint32_t{1} << slab_index))) continue;
          char* slab = page->slabs[slab_index].exchange(
              nullptr, std::memory_order_relaxed);
          const auto slab_capacity = page->slab_capacities[slab_index];
          auto& head = pool.heads[SlabClass(slab_capacity)];
          char* next = head.load(std::memory_order_relaxed);
          memcpy(slab, &next, sizeof(next));
          head.store(slab, std::memory_order_release);
          reclaimed_capacity += slab_capacity;
          page->slab_capacities[slab_index] = 0;
        }
        if (plan.slabs & (uint32_t{1} << page->active_slab)) {
          page->used = page->slab_capacity = 0;
        }
        while (page->slab_count && !page->slabs[page->slab_count - 1].load(
                                       std::memory_order_relaxed))
          --page->slab_count;
        auto& allocated =
            Lifecycle(cu, page->window << 8)->allocated_data_bytes;
        const auto allocated_bytes = allocated.load(std::memory_order_relaxed);
        allocated.store(
            allocated_bytes - std::min(allocated_bytes, reclaimed_capacity),
            std::memory_order_release);
        entries += plan.entries;
        bytes += plan.bytes;
        capacity += reclaimed_capacity;
      }
      // One generation/counter publication per bounded CU batch.
      PublishMutation(cu);
      for (size_t n = last; n < next_cu; ++n)
        plans[n].generation = generation + 1;
      result.entries += entries;
      result.bytes += bytes;
      result.reusable_bytes += capacity;
      reclaimed_entries_.fetch_add(entries, std::memory_order_relaxed);
      reclaimed_bytes_.fetch_add(bytes, std::memory_order_relaxed);
      reusable_payload_bytes_.fetch_add(capacity, std::memory_order_relaxed);
      pool.mutex.unlock();
      payload_publish_.store(false, std::memory_order_seq_cst);
      published(context);
      cu->writer.unlock();
      first = last;
    }
    return result;
  }
  uint64_t ReclaimedDeltaEntries() const override {
    return reclaimed_entries_.load(std::memory_order_relaxed);
  }
  uint64_t ReclaimedDeltaBytes() const override {
    return reclaimed_bytes_.load(std::memory_order_relaxed);
  }
  uint64_t ReusableDeltaPayloadBytes() const override {
    return reusable_payload_bytes_.load(std::memory_order_relaxed);
  }
  void MarkReadOnly() override {
    std::lock_guard<std::mutex> lock(payload_maintenance_);
    read_only_.store(true, std::memory_order_release);
    metadata_budget_.Seal();
  }

  class DataIter : public MemTableRep::Iterator {
   public:
    explicit DataIter(const DeltaCuRep* rep)
        : rep_(rep), cu_(&rep->cus_), payload_lease_(
              rep->read_only_.load(std::memory_order_acquire) ? nullptr
                                                             : &rep->payload_publish_) {}
    bool Valid() const override { return current_ != nullptr; }
    const char* key() const override {
      assert(Valid());
      return current_;
    }
    void Next() override { Advance(false); }
    void Prev() override { Advance(true); }
    void SeekToFirst() override {
      single_cu_ = false;
      cu_.SeekToFirst();
      StartCu(false);
    }
    void SeekToLast() override {
      single_cu_ = false;
      cu_.SeekToLast();
      StartCu(true);
    }
    void Seek(const Slice& key, const char* encoded) override {
      // Without an encoded memtable key, key is still an internal key.
      // In particular 16 bytes can mean an 8-byte metadata bound plus the
      // sequence/type trailer, rather than a raw 16-byte CU prefix.
      SeekImpl(encoded ? GetLengthPrefixedSlice(encoded) : key, false);
    }
    void SeekForPrev(const Slice& key, const char* encoded) override {
      SeekImpl(encoded ? GetLengthPrefixedSlice(encoded) : key, true);
    }
    void SeekSingleCu(const Cu* cu, const Slice& internal,
                      const char* encoded) {
      single_cu_ = true;
      current_ = nullptr;
      if (!cu) return;
      const Slice target =
          encoded ? GetLengthPrefixedSlice(encoded) : internal;
      const Slice user = ExtractUserKey(target);
      const uint32_t offset = user.size() >= 20 ? Offset(user.data() + 16) : 0;
      current_cu_ = cu;
      SetInlineCandidate(cu, false, user.size() >= 20 ? &target : nullptr);
      page_ = nullptr;
      page_current_ = nullptr;
      slot_ = -1;
      generic_.reset();
      Page* page = Bound(cu->root.load(std::memory_order_acquire), offset >> 8,
                         false);
      if (page) {
        const int from =
            page->window == (offset >> 8) ? int(offset & 255) : -1;
        if (Select(page, false, from, user.size() >= 20 ? &target : nullptr))
          ChooseCu(false);
        else
          FinishPage(false);
      } else {
        ChooseCu(false);
      }
      while (Valid() && rep_->cmp_(current_, target) < 0) Advance(false);
    }
    void RandomSeek() override {
      single_cu_ = false;
      cu_.RandomSeek();
      if (!cu_.Valid()) {
        current_ = nullptr;
        return;
      }
      StartCu(false);
    }

   private:
    bool Select(Page* p, bool reverse, int from = -1,
                const Slice* target = nullptr) {
      page_ = p;
      generic_.reset();
      page_current_ = nullptr;
      auto* complex = p->complex.load(std::memory_order_acquire);
      reverse_ = reverse;
      slot_ = p->Position(from < 0 ? (reverse ? 255 : 0) : from, reverse);
      if (target && slot_ >= 0 &&
          (reverse ? rep_->cmp_(p->Entry(slot_), *target) > 0
                   : rep_->cmp_(p->Entry(slot_), *target) < 0)) {
        slot_ = p->Position(slot_ + (reverse ? -1 : 1), reverse);
      }
      if (complex) {
        generic_.emplace(complex);
        if (target) {
          const char* encoded = EncodeKey(&scratch_, *target);
          const char* ref = reinterpret_cast<const char*>(&encoded);
          if (reverse)
            generic_->SeekForPrev(ref);
          else
            generic_->Seek(ref);
        } else if (reverse)
          generic_->SeekToLast();
        else
          generic_->SeekToFirst();
        ChoosePage(reverse);
      } else {
        page_current_ = slot_ >= 0 ? p->Entry(slot_) : nullptr;
      }
      return page_current_ != nullptr;
    }
    void StartCu(bool reverse) {
      current_ = nullptr;
      while (cu_.Valid()) {
        current_cu_ = reinterpret_cast<const Cu*>(cu_.key());
        SetInlineCandidate(current_cu_, reverse);
        Page* p = Extreme(current_cu_->root.load(std::memory_order_acquire),
                          reverse);
        page_ = nullptr;
        page_current_ = nullptr;
        slot_ = -1;
        generic_.reset();
        while (p) {
          if (Select(p, reverse)) break;
          p = Following(p, reverse);
        }
        ChooseCu(reverse);
        if (Valid()) return;
        if (reverse)
          cu_.Prev();
        else
          cu_.Next();
      }
    }
    Page* Following(Page* p, bool reverse) const {
      if ((!reverse && p->window == 0xffffff) || (reverse && p->window == 0))
        return nullptr;
      const auto* cu = current_cu_;
      return Bound(cu->root.load(std::memory_order_acquire),
                   reverse ? p->window - 1 : p->window + 1, reverse);
    }
    void FinishPage(bool reverse) {
      for (Page* p = page_ ? Following(page_, reverse) : nullptr; p;
           p = Following(p, reverse)) {
        if (Select(p, reverse)) {
          ChooseCu(reverse);
          if (page_current_ != nullptr) return;
        }
      }
      page_ = nullptr;
      page_current_ = nullptr;
      slot_ = -1;
      generic_.reset();
      ChooseCu(reverse);
      if (!Valid()) {
        if (single_cu_) {
          current_ = nullptr;
          return;
        }
        if (reverse)
          cu_.Prev();
        else
          cu_.Next();
        StartCu(reverse);
      }
    }
    void ChoosePage(bool reverse) {
      const char* base = slot_ >= 0 ? page_->Entry(slot_) : nullptr;
      const char* extra = generic_->Valid() ? Deref(generic_->key()) : nullptr;
      if (!base)
        page_current_ = extra;
      else if (!extra)
        page_current_ = base;
      else {
        int order = rep_->cmp_(base, extra);
        page_current_ = (reverse ? order > 0 : order < 0) ? base : extra;
      }
    }
    void ChooseCu(bool reverse) {
      if (!page_current_) {
        current_ = inline_current_;
        current_from_inline_ = current_ != nullptr;
      } else if (!inline_current_) {
        current_ = page_current_;
        current_from_inline_ = false;
      } else {
        const int order = rep_->cmp_(page_current_, inline_current_);
        current_from_inline_ = reverse ? order < 0 : order > 0;
        current_ = current_from_inline_ ? inline_current_ : page_current_;
      }
    }
    void Advance(bool reverse) {
      assert(Valid());
      if (reverse != reverse_) {
        Slice target = GetLengthPrefixedSlice(current_);
        SeekImpl(target, reverse);
        if (Valid() && rep_->cmp_(current_, target) == 0)
          AdvanceSelected(reverse);
        return;
      }
      AdvanceSelected(reverse);
    }
    void AdvanceSelected(bool reverse) {
      reverse_ = reverse;
      if (current_from_inline_) {
        MoveInline(reverse);
        ChooseCu(reverse);
        if (!Valid()) FinishPage(reverse);
        return;
      }
      auto* complex = page_->complex.load(std::memory_order_acquire);
      if (complex) {
        const char* previous = page_current_;
        if (!generic_) {
          generic_.emplace(complex);
          const char* ref = reinterpret_cast<const char*>(&previous);
          if (reverse)
            generic_->SeekForPrev(ref);
          else
            generic_->Seek(ref);
          // The old direct stream and overflow stream are disjoint.
          // Newly published overflow may contain records before our position.
          if (slot_ >= 0 && page_->Entry(slot_) == previous)
            slot_ = page_->Position(slot_ + (reverse ? -1 : 1), reverse);
        } else if (slot_ >= 0 && page_->Entry(slot_) == previous) {
          slot_ = page_->Position(slot_ + (reverse ? -1 : 1), reverse);
        } else if (reverse) {
          generic_->Prev();
        } else {
          generic_->Next();
        }
        ChoosePage(reverse);
      } else {
        slot_ = page_->Position(slot_ + (reverse ? -1 : 1), reverse);
        page_current_ = slot_ >= 0 ? page_->Entry(slot_) : nullptr;
      }
      if (!page_current_) {
        FinishPage(reverse);
      } else {
        ChooseCu(reverse);
      }
    }
    void SetInlineCandidate(const Cu* cu, bool reverse,
                            const Slice* target = nullptr) {
      inline_index_ = kNoInlineEntry;
      inline_current_ = nullptr;
      uint8_t index = cu->inline_head.load(std::memory_order_acquire);
      uint8_t previous = kNoInlineEntry;
      while (index != kNoInlineEntry) {
        const auto& node = cu->inline_entries[index];
        const char* entry = node.entry.load(std::memory_order_relaxed);
        if (target) {
          const int order = rep_->cmp_(entry, *target);
          if (!reverse && order >= 0) {
            inline_index_ = index;
            inline_current_ = entry;
            return;
          }
          if (reverse && order <= 0) {
            inline_index_ = index;
            inline_current_ = entry;
          }
        } else if (reverse) {
          previous = index;
        } else {
          inline_index_ = index;
          inline_current_ = entry;
          return;
        }
        previous = index;
        index = node.next.load(std::memory_order_acquire);
      }
      if (reverse && !target && previous != kNoInlineEntry) {
        inline_index_ = previous;
        inline_current_ =
            cu->inline_entries[previous].entry.load(std::memory_order_relaxed);
      }
    }
    void SetRandomInline(const Cu* cu, uint32_t random) {
      const uint8_t count = cu->inline_count.load(std::memory_order_acquire);
      if (count == 0) {
        inline_index_ = kNoInlineEntry;
        inline_current_ = nullptr;
        return;
      }
      uint8_t index = cu->inline_head.load(std::memory_order_acquire);
      for (uint32_t n = random % count; n != 0; --n) {
        index = cu->inline_entries[index].next.load(std::memory_order_acquire);
      }
      inline_index_ = index;
      inline_current_ =
          cu->inline_entries[index].entry.load(std::memory_order_relaxed);
    }
    void MoveInline(bool reverse) {
      if (inline_index_ == kNoInlineEntry || current_cu_ == nullptr) return;
      if (!reverse) {
        inline_index_ = current_cu_->inline_entries[inline_index_].next.load(
            std::memory_order_acquire);
      } else {
        uint8_t index = current_cu_->inline_head.load(std::memory_order_acquire);
        uint8_t previous = kNoInlineEntry;
        while (index != kNoInlineEntry && index != inline_index_) {
          previous = index;
          index = current_cu_->inline_entries[index].next.load(
              std::memory_order_acquire);
        }
        inline_index_ = previous;
      }
      inline_current_ =
          inline_index_ == kNoInlineEntry
              ? nullptr
              : current_cu_->inline_entries[inline_index_].entry.load(
                    std::memory_order_relaxed);
    }
    void AdvanceCu(bool reverse) {
      if (single_cu_) {
        current_ = nullptr;
        return;
      }
      if (reverse)
        cu_.Prev();
      else
        cu_.Next();
      StartCu(reverse);
    }
    void SeekImpl(const Slice& internal, bool reverse) {
      single_cu_ = false;
      assert(internal.size() >= 8);
      Slice user(internal.data(), internal.size() - 8);
      char prefix[16] = {};
      memcpy(prefix, user.data(), std::min(size_t{16}, user.size()));
      if (reverse && user.size() < 16) {
        cu_.SeekForPrev(prefix);
        if (cu_.Valid() && memcmp(cu_.key(), prefix, 16) == 0) cu_.Prev();
      } else if (reverse)
        cu_.SeekForPrev(prefix);
      else
        cu_.Seek(prefix);
      current_ = nullptr;
      if (!cu_.Valid()) return;
      if (user.size() < 16 || memcmp(cu_.key(), prefix, 16) != 0) {
        StartCu(reverse);
        return;
      }
      uint32_t offset = user.size() >= 20 ? Offset(user.data() + 16) : 0;
      auto* cu = reinterpret_cast<const Cu*>(cu_.key());
      current_cu_ = cu;
      if (user.size() >= 20)
        SetInlineCandidate(cu, reverse, &internal);
      else
        SetInlineCandidate(cu, reverse);
      page_ = nullptr;
      page_current_ = nullptr;
      slot_ = -1;
      generic_.reset();
      Page* p =
          Bound(cu->root.load(std::memory_order_acquire), offset >> 8, reverse);
      if (p) {
        const int from = p->window == offset >> 8 ? int(offset & 255) : -1;
        if (Select(p, reverse, from, user.size() >= 20 ? &internal : nullptr)) {
          ChooseCu(reverse);
        } else {
          FinishPage(reverse);
        }
      } else if (inline_current_) {
        reverse_ = reverse;
        ChooseCu(reverse);
      } else {
        if (reverse)
          cu_.Prev();
        else
          cu_.Next();
        StartCu(reverse);
        return;
      }
      while (Valid() && (reverse ? rep_->cmp_(current_, internal) > 0
                                 : rep_->cmp_(current_, internal) < 0))
        Advance(reverse);
    }
    const DeltaCuRep* rep_;
    CuList::Iterator cu_;
    const Cu* current_cu_ = nullptr;
    Page* page_ = nullptr;
    int slot_ = -1;
    bool reverse_ = false;
    uint8_t inline_index_ = kNoInlineEntry;
    const char* inline_current_ = nullptr;
    const char* page_current_ = nullptr;
    bool current_from_inline_ = false;
    bool single_cu_ = false;
    const char* current_ = nullptr;
    std::optional<RefList::Iterator> generic_;
    std::string scratch_;
    DeltaReadLease payload_lease_;
  };
  // Seek is a CU directory lookup plus two ordered bounds, independent of the
  // number of Delete histories. Reads never lock a CU or build a CU snapshot.
  class Iter final : public MemTableRep::Iterator {
   public:
    explicit Iter(const DeltaCuRep* rep)
        : rep_(rep), cu_(&rep->read_cus_), hazard_(AcquireReadHazard()) {}
    ~Iter() override {
      Clear();
      auto& cache = HazardCache();
      // Bound private retention when one persistent thread constructs cursors
      // and another destroys them. Excess slots become reusable by any thread.
      if (cache.size < 64) {
        hazard_->free_next = cache.free;
        cache.free = hazard_;
        ++cache.size;
      } else {
        auto& domain = Hazards();
        std::lock_guard<std::mutex> lock(domain.registration);
        hazard_->free_next = domain.spare;
        domain.spare = hazard_;
      }
    }
    bool Valid() const override { return current_ != nullptr; }
    const char* key() const override {
      assert(Valid());
      return current_;
    }
    Slice GetInternalKey() const override {
      assert(Valid());
      // The explicit CU codec always has a 28-byte user key and 8-byte tag.
      assert(static_cast<unsigned char>(current_[0]) == 36);
      return Slice(current_ + 1, 36);
    }
    Slice GetValue() const override {
      assert(Valid());
      return GetLengthPrefixedSlice(current_ + 37);
    }
    void Next() override {
      assert(Valid());
      if (mode_ == 0 && !source_changed_->load(std::memory_order_acquire)) {
        const int64_t next = position_ + 1;
        if (next < base_size_) {
          position_ = next;
          current_ = base_data_[next];
          return;
        }
      }
      if (mode_ == 4 && !source_changed_->load(std::memory_order_acquire)) {
        const uint16_t next = block_position_ + 1;
        if (next < block_->count.load(std::memory_order_acquire)) {
          block_position_ = next;
          current_ = block_current_ = block_->entries[next];
          return;
        }
      }
      AdvanceSlow(false);
    }
    void Prev() override {
      assert(Valid());
      if (mode_ == 1 && !source_changed_->load(std::memory_order_acquire)) {
        const int64_t next = position_ - 1;
        if (next >= 0) {
          position_ = next;
          current_ = base_data_[next];
          return;
        }
      }
      if (mode_ == 5 && !source_changed_->load(std::memory_order_acquire) &&
          block_position_ != 0) {
        --block_position_;
        current_ = block_current_ = block_->entries[block_position_];
        return;
      }
      AdvanceSlow(true);
    }
    void SeekToFirst() override {
      single_cu_ = false;
      cu_.SeekToFirst();
      LoadExtreme(false);
    }
    void SeekToLast() override {
      single_cu_ = false;
      cu_.SeekToLast();
      LoadExtreme(true);
    }
    void RandomSeek() override {
      single_cu_ = false;
      cu_.RandomSeek();
      if (!cu_.Valid()) {
        Clear();
        return;
      }
      Load();
      // Random sampling need not be uniform, but must not always return the
      // same packed entry after a CU has been compacted.
      if (state_->base && !state_->base->empty() &&
          Random::GetTLSInstance()->OneIn(2)) {
        position_ = Random::GetTLSInstance()->Next64() % state_->base->size();
        tail_->SeekToLast();
        if (tail_->Valid()) tail_->Next();
        blocks_->SeekToLast();
        if (blocks_->Valid()) blocks_->Next();
        ClearBlockPosition();
      } else {
        position_ = BaseSize();
        if (Random::GetTLSInstance()->OneIn(2)) {
          blocks_->RandomSeek();
          if (blocks_->Valid()) {
            ReadBlock* block = CurrentBlock();
            const uint16_t count =
                block->count.load(std::memory_order_acquire);
            PositionAtBlock(Random::GetTLSInstance()->Next() % count);
          }
          if (block_current_) {
            tail_->SeekToLast();
            if (tail_->Valid()) tail_->Next();
          } else {
            tail_->RandomSeek();
          }
        } else {
          blocks_->SeekToLast();
          if (blocks_->Valid()) blocks_->Next();
          ClearBlockPosition();
          tail_->RandomSeek();
        }
      }
      Select(false);
      if (!Valid()) SeekToFirst();
    }
    void Seek(const Slice& internal, const char* encoded) override {
      SeekImpl(internal, encoded, false);
    }
    void SeekForPrev(const Slice& internal, const char* encoded) override {
      SeekImpl(internal, encoded, true);
    }
    // Point Get already knows the CU prefix. Seek within that ReadCu and stop
    // at its end instead of seeking the separate read_cus_ directory.
    void SeekSingleCu(const ReadCu* cu, const Slice& internal,
                      const char* encoded) {
      single_cu_ = true;
      Clear();
      Load(cu);
      const char* entry = encoded ? encoded : EncodeKey(&scratch_, internal);
      Bound(entry, false);
    }
    bool GetCurrentConsumeSpan(ConsumeSpan* out) const override {
      if (!Valid() || !out) return false;
      const Slice internal = GetInternalKey();
      if (ExtractValueType(internal) != kTypeDeletion) return false;
      *out = ConsumeSpan{};
      memcpy(out->cu.data(), internal.data(), out->cu.size());
      memcpy(out->event.data(), internal.data() + 20, out->event.size());
      out->sequence = GetInternalKeySeqno(internal);
      out->first = out->last = Offset(internal.data() + 16);
      return true;
    }

   private:
    // Keep direction changes / two-way merge out of the packed scan's tiny
    // leaf function, including its register spills and call-frame prologue.
#if defined(__GNUC__) || defined(__clang__)
    __attribute__((noinline))
#elif defined(_MSC_VER)
    __declspec(noinline)
#endif
    void
    AdvanceSlow(bool reverse) {
      if (bool(mode_ & 1) != reverse) {
        Reposition(reverse);
        return;
      }
      if (mode_ < 2 || mode_ >= 4) {
        if (source_changed_->load(std::memory_order_acquire)) {
          Reposition(reverse);
          return;
        }
        if (mode_ >= 4) {
          AdvanceBlock(reverse);
          Select(reverse);
          if (!Valid()) AdvanceCu(reverse);
          return;
        }
        position_ += reverse ? -1 : 1;
        if (position_ >= 0 && position_ < base_size_)
          current_ = base_data_[position_];
        else
          AdvanceCu(reverse);
        return;
      }
      if (from_tail_ == 1) {
        if (reverse)
          tail_->Prev();
        else
          tail_->Next();
      } else if (from_tail_ == 2) {
        AdvanceBlock(reverse);
      } else {
        position_ += reverse ? -1 : 1;
      }
      Select(reverse);
      if (!Valid()) AdvanceCu(reverse);
    }
    int64_t BaseSize() const { return base_size_; }
    void Clear() {
      current_ = nullptr;
      tail_.reset();
      blocks_.reset();
      ClearBlockPosition();
      state_ = nullptr;
      hazard_->state.store(nullptr, std::memory_order_seq_cst);
    }
    void Load() {
      const auto* cu = reinterpret_cast<const ReadCu*>(cu_.key());
      Load(cu);
    }
    void Load(const ReadCu* cu) {
      tail_.reset();
      // The old generation remains pinned until the new pointer is announced.
      // The seq_cst publish/recheck pairs with writer exchange and hazard scan:
      // either the reader protects the old state, or it observes the new one
      // before dereferencing it. A discarded candidate is never dereferenced.
      ReadState* next = cu->current.load(std::memory_order_seq_cst);
      if (state_ != next) {
        do {
          next = cu->current.load(std::memory_order_seq_cst);
          TEST_SYNC_POINT("DeltaCuRep::ReadIndex:BeforeProtect");
          hazard_->state.store(next, std::memory_order_seq_cst);
        } while (next != cu->current.load(std::memory_order_seq_cst));
        state_ = next;
      }
      base_data_ = state_->base ? state_->base->data() : nullptr;
      base_size_ =
          state_->base ? static_cast<int64_t>(state_->base->size()) : 0;
      tail_.emplace(&state_->tail);
      blocks_.emplace(&state_->blocks);
    }
    ReadBlock* CurrentBlock() const {
      return blocks_ ? blocks_->block() : nullptr;
    }
    void ClearBlockPosition() {
      block_ = nullptr;
      block_position_ = 0;
      block_current_ = nullptr;
    }
    void PositionAtBlock(uint16_t position) {
      block_ = CurrentBlock();
      if (!block_) {
        ClearBlockPosition();
        return;
      }
      const uint16_t count = block_->count.load(std::memory_order_acquire);
      if (position >= count) {
        ClearBlockPosition();
        return;
      }
      block_position_ = position;
      block_current_ = block_->entries[position];
    }
    void PositionAtBlockFirst() { PositionAtBlock(0); }
    void PositionAtBlockLast() {
      ReadBlock* block = CurrentBlock();
      if (!block) {
        ClearBlockPosition();
        return;
      }
      const uint16_t count = block->count.load(std::memory_order_acquire);
      PositionAtBlock(count == 0 ? 0 : count - 1);
    }
    void AdvanceBlock(bool reverse) {
      if (!block_) return;
      if (reverse) {
        if (block_position_ != 0) {
          PositionAtBlock(block_position_ - 1);
          return;
        }
        blocks_->Prev();
        PositionAtBlockLast();
      } else {
        const uint16_t count = block_->count.load(std::memory_order_acquire);
        if (uint16_t(block_position_ + 1) < count) {
          PositionAtBlock(block_position_ + 1);
          return;
        }
        blocks_->Next();
        PositionAtBlockFirst();
      }
    }
    void SeekBlock(const char* entry, bool reverse) {
      if (reverse) {
        blocks_->SeekForPrev(entry);
        ReadBlock* block = CurrentBlock();
        if (!block) {
          ClearBlockPosition();
          return;
        }
        const uint16_t count = block->count.load(std::memory_order_acquire);
        uint16_t left = 0;
        uint16_t right = count;
        while (left < right) {
          const uint16_t middle = left + (right - left) / 2;
          if (rep_->cmp_(block->entries[middle], entry) <= 0)
            left = middle + 1;
          else
            right = middle;
        }
        if (left == 0) {
          ClearBlockPosition();
          return;
        }
        PositionAtBlock(left - 1);
        return;
      }

      blocks_->SeekForPrev(entry);
      if (!blocks_->Valid()) {
        blocks_->SeekToFirst();
        PositionAtBlockFirst();
        return;
      }
      ReadBlock* block = CurrentBlock();
      const uint16_t count = block->count.load(std::memory_order_acquire);
      uint16_t left = 0;
      uint16_t right = count;
      while (left < right) {
        const uint16_t middle = left + (right - left) / 2;
        if (rep_->cmp_(block->entries[middle], entry) < 0)
          left = middle + 1;
        else
          right = middle;
      }
      if (left < count) {
        PositionAtBlock(left);
      } else {
        blocks_->Next();
        PositionAtBlockFirst();
      }
    }
    void Select(bool reverse) {
      const char* packed = position_ >= 0 && position_ < BaseSize()
                               ? base_data_[position_]
                               : nullptr;
      const char* fallback = tail_->Valid() ? Deref(tail_->key()) : nullptr;
      const char* added = fallback;
      uint8_t source = fallback ? 1 : 0;
      if (block_current_ &&
          (!added || (reverse ? rep_->cmp_(block_current_, added) > 0
                              : rep_->cmp_(block_current_, added) < 0))) {
        added = block_current_;
        source = 2;
      }
      const bool sealed = rep_->read_only_.load(std::memory_order_acquire);
      source_changed_ = sealed ? &sealed_tail_changed : &state_->tail_nonempty;
      const bool packed_only =
          sealed ? !added
                 : !state_->tail_nonempty.load(std::memory_order_acquire);
      mode_ = uint8_t((packed_only ? 0 : 2) | unsigned(reverse));
      const bool use_tail =
          added && (!packed || (reverse ? rep_->cmp_(added, packed) > 0
                                        : rep_->cmp_(added, packed) < 0));
      from_tail_ = use_tail ? source : 0;
      current_ = use_tail ? added : packed;
      // An ordered-only generation needs no per-key three-way merge. The
      // first unordered insertion invalidates this mode; rebind around the
      // current key before advancing so a newly published middle key is seen.
      if (base_size_ == 0 && block_current_ && !fallback &&
          (sealed ||
           !state_->unordered_nonempty.load(std::memory_order_acquire))) {
        mode_ = uint8_t(4 | unsigned(reverse));
        source_changed_ = sealed ? &sealed_tail_changed
                                 : &state_->unordered_nonempty;
      }
    }
    void LoadExtreme(bool reverse) {
      if (!cu_.Valid()) {
        Clear();
        return;
      }
      Load();
      position_ = reverse ? BaseSize() - 1 : 0;
      if (reverse)
        tail_->SeekToLast();
      else
        tail_->SeekToFirst();
      if (reverse) {
        blocks_->SeekToLast();
        PositionAtBlockLast();
      } else {
        blocks_->SeekToFirst();
        PositionAtBlockFirst();
      }
      Select(reverse);
      if (!Valid())
        AdvanceCu(reverse);  // A concurrent first insert may be pending.
    }
    void AdvanceCu(bool reverse) {
      if (single_cu_) {
        Clear();
        return;
      }
      do {
        if (reverse)
          cu_.Prev();
        else
          cu_.Next();
        if (!cu_.Valid()) {
          Clear();
          return;
        }
        Load();
        position_ = reverse ? BaseSize() - 1 : 0;
        if (reverse)
          tail_->SeekToLast();
        else
          tail_->SeekToFirst();
        if (reverse) {
          blocks_->SeekToLast();
          PositionAtBlockLast();
        } else {
          blocks_->SeekToFirst();
          PositionAtBlockFirst();
        }
        Select(reverse);
      } while (!Valid());
    }
    void Bound(const char* entry, bool reverse) {
      const char* ref = reinterpret_cast<const char*>(&entry);
      const Slice target = GetLengthPrefixedSlice(entry);
      if (reverse)
        tail_->SeekForPrev(ref);
      else
        tail_->Seek(ref);
      SeekBlock(entry, reverse);
      if (state_->base) {
        const auto& base = *state_->base;
        if (reverse) {
          position_ =
              std::upper_bound(base.begin(), base.end(), entry,
                               [this, &target](const char*, const char* b) {
                                 return rep_->cmp_(b, target) > 0;
                               }) -
              base.begin() - 1;
        } else {
          position_ =
              std::lower_bound(base.begin(), base.end(), entry,
                               [this, &target](const char* a, const char*) {
                                 return rep_->cmp_(a, target) < 0;
                               }) -
              base.begin();
        }
      } else {
        position_ = reverse ? -1 : 0;
      }
      Select(reverse);
    }
    void Reposition(bool reverse) {
      // On direction changes both sources must be restored around the current
      // identity; Next/Prev on a single source alone would skip the other one.
      const char* previous = current_;
      Bound(previous, reverse);
      if (current_ && rep_->cmp_(current_, previous) == 0) {
        if (from_tail_ == 1) {
          if (reverse)
            tail_->Prev();
          else
            tail_->Next();
        } else if (from_tail_ == 2) {
          AdvanceBlock(reverse);
        } else {
          position_ += reverse ? -1 : 1;
        }
        Select(reverse);
      }
      if (!Valid()) AdvanceCu(reverse);
    }
    void SeekImpl(const Slice& internal, const char* encoded, bool reverse) {
      single_cu_ = false;
      const Slice user =
          ExtractUserKey(encoded ? GetLengthPrefixedSlice(encoded) : internal);
      char prefix[16] = {};
      memcpy(prefix, user.data(), std::min(user.size(), sizeof(prefix)));
      if (!cu_.Valid() || memcmp(cu_.key(), prefix, sizeof(prefix)) != 0) {
        if (reverse)
          cu_.SeekForPrev(prefix);
        else
          cu_.Seek(prefix);
      }
      if (!cu_.Valid()) {
        Clear();
        return;
      }
      Load();
      const char* entry = encoded ? encoded : EncodeKey(&scratch_, internal);
      Bound(entry, reverse);
      if (!Valid()) AdvanceCu(reverse);
    }
    const DeltaCuRep* rep_;
    ReadCuList::Iterator cu_;
    ReadHazard* hazard_;
    ReadState* state_ = nullptr;
    std::optional<RefList::Iterator> tail_;
    std::optional<ReadBlockDirectory::Iterator> blocks_;
    ReadBlock* block_ = nullptr;
    uint16_t block_position_ = 0;
    const char* block_current_ = nullptr;
    const char* const* base_data_ = nullptr;
    int64_t base_size_ = 0, position_ = 0;
    const char* current_ = nullptr;
    uint8_t from_tail_ = 0;  // 0 packed, 1 fallback skiplist, 2 ordered block.
    bool single_cu_ = false;
    // Packed forward/reverse = 0/1, merged = 2/3, ordered leaves = 4/5.
    uint8_t mode_ = 0;
    const std::atomic<bool>* source_changed_ = &sealed_tail_changed;
    std::string scratch_;
  };

  // DATA already has an ordered CU/Page index. The per-CU read skiplist only
  // needs consume entries; merge the two ordered streams at read time instead
  // of allocating one duplicate skiplist node for every DATA write.
  class MergedIter final : public MemTableRep::Iterator {
   public:
    explicit MergedIter(const DeltaCuRep* rep, bool sealed = false)
        : rep_(rep), data_(rep), consumes_(rep), sealed_(sealed) {}
    bool Valid() const override { return current_ != nullptr; }
    const char* key() const override {
      assert(Valid());
      return current_;
    }
    void Next() override { Advance(false); }
    void Prev() override { Advance(true); }
    void SeekToFirst() override {
      direction_set_ = true;
      reverse_ = false;
      track_mutations_ = !sealed_;
      data_.SeekToFirst();
      consumes_.SeekToFirst();
      Select(false);
      ResetObservedGeneration();
    }
    void SeekToLast() override {
      direction_set_ = true;
      reverse_ = true;
      track_mutations_ = !sealed_;
      data_.SeekToLast();
      consumes_.SeekToLast();
      Select(true);
      ResetObservedGeneration();
    }
    void RandomSeek() override {
      direction_set_ = true;
      reverse_ = false;
      track_mutations_ = !sealed_;
      data_.RandomSeek();
      const char* target = nullptr;
      if (data_.Valid()) {
        target = data_.key();
      } else {
        consumes_.RandomSeek();
        if (consumes_.Valid()) target = consumes_.key();
      }
      if (target) {
        // Continue from an exact union key: each source must be repositioned
        // at or after the same target, or a random child position could hide
        // part of the suffix in the other source.
        data_.Seek(Slice(), target);
        consumes_.Seek(Slice(), target);
      }
      Select(false);
      ResetObservedGeneration();
    }
    void Seek(const Slice& internal, const char* encoded) override {
      SeekImpl(internal, encoded, false);
    }
    void SeekForPrev(const Slice& internal, const char* encoded) override {
      SeekImpl(internal, encoded, true);
    }
    bool GetCurrentConsumeSpan(ConsumeSpan* span) const override {
      return Valid() && !from_data_ && consumes_.GetCurrentConsumeSpan(span);
    }
    void SeekSingleCu(const Cu* cu, const ReadCu* read,
                      const Slice& internal, const char* encoded) {
      direction_set_ = true;
      reverse_ = false;
      track_mutations_ = false;
      data_.SeekSingleCu(cu, internal, encoded);
      if (read) consumes_.SeekSingleCu(read, internal, encoded);
      Select(false);
      ResetObservedGeneration();
    }

   private:
    void SeekImpl(const Slice& internal, const char* encoded, bool reverse) {
      direction_set_ = true;
      reverse_ = reverse;
      track_mutations_ = !sealed_;
      if (!track_mutations_) {
        // MarkReadOnly publishes the completed table. No CU can change, so
        // immutable cursors need neither generation lookups nor seek retries.
        if (reverse) {
          data_.SeekForPrev(internal, encoded);
          consumes_.SeekForPrev(internal, encoded);
        } else {
          data_.Seek(internal, encoded);
          consumes_.Seek(internal, encoded);
        }
        Select(reverse);
        return;
      }
      uint64_t before;
      uint64_t after;
      auto mutation_generation = [&] {
        return encoded ? rep_->MutationGenerationForEntry(encoded)
                       : rep_->MutationGenerationForInternal(internal);
      };
      do {
        before = mutation_generation();
        if (reverse) {
          data_.SeekForPrev(internal, encoded);
          consumes_.SeekForPrev(internal, encoded);
        } else {
          data_.Seek(internal, encoded);
          consumes_.Seek(internal, encoded);
        }
        Select(reverse);
        after = mutation_generation();
      } while (before != after);
      observed_generation_ = after;
    }
    void Select(bool reverse) {
      const bool data_valid = data_.Valid();
      const bool consume_valid = consumes_.Valid();
      equal_ = false;
      if (!data_valid) {
        from_data_ = false;
        current_ = consume_valid ? consumes_.key() : nullptr;
      } else if (!consume_valid) {
        from_data_ = true;
        current_ = data_.key();
      } else {
        const int order = rep_->cmp_(data_.key(), consumes_.key());
        equal_ = order == 0;
        from_data_ = reverse ? order >= 0 : order <= 0;
        current_ = from_data_ ? data_.key() : consumes_.key();
      }
    }
    void Advance(bool reverse) {
      assert(Valid());
      if (!track_mutations_) {
        // The other stream can lag the union key even in a sealed table.
        if (direction_set_ && reverse_ != reverse) {
          RepositionAfter(current_, reverse);
        } else {
          AdvanceSources(reverse);
        }
        return;
      }
      const char* previous = current_;
      const uint64_t before = CurrentGeneration(previous);
      if ((direction_set_ && reverse_ != reverse) ||
          before != observed_generation_) {
        RepositionAfter(previous, reverse);
        return;
      }
      // One acquire per steady-state step is enough: a mutation published
      // before this step triggers a refresh. Writes racing the step remain
      // visible on the next step, as for other mutable memtable cursors.
      AdvanceSources(reverse);
      observed_generation_ = CurrentGeneration(current_);
    }
    void AdvanceSources(bool reverse) {
      if (equal_) {
        if (reverse) {
          data_.Prev();
          consumes_.Prev();
        } else {
          data_.Next();
          consumes_.Next();
        }
      } else if (from_data_) {
        if (reverse)
          data_.Prev();
        else
          data_.Next();
      } else if (reverse) {
        consumes_.Prev();
      } else {
        consumes_.Next();
      }
      direction_set_ = true;
      reverse_ = reverse;
      Select(reverse);
    }
    void RepositionAfter(const char* previous, bool reverse) {
      // Re-seek both streams only when this CU changed or the caller reversed
      // direction. The generation check catches writes that land behind a
      // cached DataIter position, while the stable loop retries a publication
      // racing the refresh itself.
      for (;;) {
        const uint64_t before = CurrentGeneration(previous);
        if (reverse) {
          data_.SeekForPrev(Slice(), previous);
          if (data_.Valid() && rep_->cmp_(data_.key(), previous) == 0)
            data_.Prev();
          consumes_.SeekForPrev(Slice(), previous);
          if (consumes_.Valid() &&
              rep_->cmp_(consumes_.key(), previous) == 0)
            consumes_.Prev();
        } else {
          data_.Seek(Slice(), previous);
          if (data_.Valid() && rep_->cmp_(data_.key(), previous) == 0)
            data_.Next();
          consumes_.Seek(Slice(), previous);
          if (consumes_.Valid() &&
              rep_->cmp_(consumes_.key(), previous) == 0)
            consumes_.Next();
        }
        direction_set_ = true;
        reverse_ = reverse;
        Select(reverse);
        const uint64_t after = CurrentGeneration(previous);
        if (before == after) {
          observed_generation_ = after;
          return;
        }
      }
    }
    uint64_t CurrentGeneration(const char* entry) {
      if (!entry) {
        generation_cu_ = nullptr;
        return 0;
      }
      const Slice user = rep_->UserKey(entry);
      if (!generation_cu_ ||
          memcmp(generation_cu_->prefix, user.data(), 16) != 0) {
        generation_cu_ = rep_->LookupConsumeCu(user);
      }
      return generation_cu_
                 ? generation_cu_->mutation_generation.load(
                       std::memory_order_acquire)
                 : 0;
    }
    void ResetObservedGeneration() {
      if (track_mutations_)
        observed_generation_ = CurrentGeneration(current_);
    }

    const DeltaCuRep* rep_;
    DataIter data_;
    Iter consumes_;
    const char* current_ = nullptr;
    bool from_data_ = false;
    bool equal_ = false;
    bool direction_set_ = false;
    bool reverse_ = false;
    bool track_mutations_ = true;
    // Factory-only immutable proof. Stack Get/Contains cursors keep the
    // original mutable path without an extra rep-wide atomic load per seek.
    const bool sealed_;
    uint64_t observed_generation_ = 0;
    const Cu* generation_cu_ = nullptr;
  };

  Iterator* GetDataIterator(Arena* arena = nullptr) override {
    void* memory = arena ? arena->AllocateAligned(sizeof(DataIter))
                         : operator new(sizeof(DataIter));
    return new (memory) DataIter(this);
  }
  Iterator* GetConsumeIterator(Arena* arena) override {
    void* memory = arena ? arena->AllocateAligned(sizeof(Iter))
                         : operator new(sizeof(Iter));
    return new (memory) Iter(this);
  }
  bool GetConsumeRuns(std::vector<ConsumeRun>* runs) const override {
    runs->clear();
    // The direct flush DATA channel keeps empty Puts as ordinary Values,
    // so logical events do not disable exact consume export for the rep.
    CuList::Iterator cu(&cus_);
    for (cu.SeekToFirst(); cu.Valid(); cu.Next()) {
      const auto* state = reinterpret_cast<const Cu*>(cu.key());
      auto* root = state->consume.load(std::memory_order_acquire);
      if (!root) continue;
      std::vector<DeltaCuConsumeIndex::Span> local;
      if (!root->Snapshot(&local).ok()) return false;
      for (const auto& span : local) {
        ConsumeRun out;
        memcpy(out.cu.data(), state->prefix, out.cu.size());
        out.event = span.event;
        out.sequence = span.sequence;
        out.first = span.first;
        out.last = span.last;
        out.affine = span.affine;
        runs->push_back(out);
      }
    }
    return true;
  }
  bool GetConsumeSpans(std::vector<ConsumeSpan>* spans) const override {
    spans->clear();
    CuList::Iterator cu(&cus_);
    for (cu.SeekToFirst(); cu.Valid(); cu.Next()) {
      const auto* state = reinterpret_cast<const Cu*>(cu.key());
      auto* root = state->consume.load(std::memory_order_acquire);
      if (!root) continue;
      std::vector<DeltaCuConsumeIndex::Span> local;
      Status status = root->Snapshot(&local);
      if (!status.ok()) return false;
      for (const auto& span : local) {
        ConsumeSpan out;
        memcpy(out.cu.data(), state->prefix, out.cu.size());
        out.event = span.event;
        out.sequence = span.sequence;
        out.first = span.first;
        out.last = span.last;
        if (!span.affine) {
          spans->push_back(out);
        } else {
          // The public interface represents constant events only. Expand
          // exact points here; neither the envelope nor its intercept grants
          // constant-event coverage to flush/reclaim callers.
          for (uint64_t offset = span.first; offset <= span.last; ++offset) {
            span.EncodeEventAt(out.event.data(), uint32_t(offset));
            out.first = out.last = uint32_t(offset);
            spans->push_back(out);
          }
        }
      }
    }
    return true;
  }
  Status GetConsumeHistory(const Slice& key, SequenceNumber sequence,
                           std::vector<ConsumeSpan>* spans,
                           bool* found) const override {
    spans->clear();
    *found = false;
    if (key.size() != 28 ||
        !has_consume_.load(std::memory_order_acquire))
      return Status::OK();
    const auto* state = LookupConsumeCu(key);
    if (!state) return Status::OK();
    auto* root = state->consume.load(std::memory_order_acquire);
    if (!root) return Status::OK();
    std::vector<DeltaCuConsumeIndex::Span> history;
    Status status = root->SnapshotHistory(key, sequence, &history);
    if (!status.ok()) return status;
    if (history.empty()) return Status::OK();
    spans->reserve(history.size());
    for (const auto& span : history) {
      ConsumeSpan out;
      memcpy(out.cu.data(), state->prefix, out.cu.size());
      out.event = span.event;
      out.sequence = span.sequence;
      out.first = span.first;
      out.last = span.last;
      if (span.affine) {
        out.first = out.last = Offset(key.data() + 16);
        span.EncodeEventAt(out.event.data(), out.first);
      }
      spans->push_back(out);
    }
    *found = true;
    return Status::OK();
  }
  Status GetLatestConsumeSequence(const Slice& key, SequenceNumber after,
                                  SequenceNumber through,
                                  SequenceNumber* sequence,
                                  bool* found) const override {
    *found = false;
    if (key.size() != 28 || after >= through ||
        !has_consume_.load(std::memory_order_acquire))
      return Status::OK();
    const auto* state = LookupConsumeCu(key);
    const DeltaCuConsumeIndex* root =
        state ? state->consume.load(std::memory_order_acquire) : nullptr;
    return root ? root->LatestHistory(key, after, through, sequence, found)
                : Status::OK();
  }
  bool SupportsDirectConsume() const override { return true; }
  bool IsConsumeOnly() const override {
    return has_consume_.load(std::memory_order_acquire) &&
           !has_data_.load(std::memory_order_acquire);
  }

  MemTableRep::DeltaCuIndexStats GetDeltaCuIndexStats() const override {
    MemTableRep::DeltaCuIndexStats stats;
    stats.metadata_bytes = MetadataBytes();
    stats.read_index_bytes = read_arena_.MemoryAllocatedBytes() +
                             read_state_bytes_.load(std::memory_order_relaxed);
    stats.reclaimed_payload_entries = ReclaimedDeltaEntries();
    stats.reclaimed_payload_bytes = ReclaimedDeltaBytes();
    stats.reusable_payload_bytes = ReusableDeltaPayloadBytes();
    stats.skiplist_lookups =
        skiplist_lookups_.load(std::memory_order_relaxed);
    stats.skiplist_hits = skiplist_hits_.load(std::memory_order_relaxed);
    stats.cu_creates = cu_creates_.load(std::memory_order_relaxed);
    cu_fast_index_.FillStats(&stats);
    CuList::Iterator cu(&cus_);
    for (cu.SeekToFirst(); cu.Valid(); cu.Next()) {
      const auto* state = reinterpret_cast<const Cu*>(cu.key());
      auto* root = state->consume.load(std::memory_order_acquire);
      if (root == nullptr) continue;
      const auto consume = root->GetStats();
      stats.consume_groups += consume.groups;
      stats.consume_stored_entries += consume.entries;
      stats.consume_runs += consume.runs;
      stats.consume_bitmap_groups += consume.bitmap_groups;
    }
    return stats;
  }

  bool Contains(const char* key) const override {
    MergedIter i(this);
    i.Seek(Slice(), key);
    return i.Valid() && cmp_(i.key(), key) == 0;
  }
  void Get(const LookupKey& key, void* arg,
           bool (*callback)(void*, const char*), Status*) override {
    const Slice user = key.user_key();
    assert(user.size() == 28);
    const Cu* cu = LookupConsumeCu(user);
    if (!cu) return;
    const ReadCu* read =
        cu->read.load(std::memory_order_acquire);
    if (!read) {
      // A CU gets a ReadCu only when its first consume is published, and
      // ReadCu objects never disappear. Data-only point Gets therefore need
      // just the native DATA index; constructing a consume iterator here would
      // also acquire a read-state hazard slot for work that cannot match.
      DataIter data(this);
      data.SeekSingleCu(cu, key.internal_key(), key.memtable_key().data());
      for (; data.Valid() && UserKey(data.key()) == user &&
             callback(arg, data.key());
           data.Next()) {
      }
      return;
    }
    MergedIter iter(this);
    for (iter.SeekSingleCu(cu, read, key.internal_key(),
                           key.memtable_key().data());
         iter.Valid() && UserKey(iter.key()) == user &&
         callback(arg, iter.key()); iter.Next()) {
    }
  }
  Iterator* GetIterator(Arena* arena) override {
    // Presence is final after the release/acquire sealing boundary. A
    // single-source immutable table needs no union cursor, empty child, or
    // hazard record for the absent source. Mutable cursors must retain both
    // sources so later inserts remain observable.
    const bool sealed = read_only_.load(std::memory_order_acquire);
    if (sealed) {
      if (!has_consume_.load(std::memory_order_relaxed)) {
        TEST_SYNC_POINT("DeltaCuRep::SealedDataIterator");
        return GetDataIterator(arena);
      }
      if (!has_data_.load(std::memory_order_relaxed)) {
        TEST_SYNC_POINT("DeltaCuRep::SealedConsumeIterator");
        return GetConsumeIterator(arena);
      }
    }
    void* memory = arena ? arena->AllocateAligned(sizeof(MergedIter))
                         : operator new(sizeof(MergedIter));
    return new (memory) MergedIter(this, sealed);
  }
  void UniqueRandomSample(uint64_t, uint64_t target,
                          std::unordered_set<const char*>* entries) override {
    entries->clear();
    MergedIter i(this);
    for (uint64_t n = 0; n < target * 5 && entries->size() < target; ++n) {
      i.RandomSeek();
      if (i.Valid()) entries->insert(i.key());
    }
  }

 private:
  // Called under the CU writer. ReadCu is immutable as an object after its
  // first installation, and remains alive for the entire rep lifetime.
  ReadCu* LookupReadCu(Cu* cu, ReadCu* installed = nullptr) const {
    if (installed) {
      cu->read.store(installed, std::memory_order_release);
      return installed;
    }
    return cu->read.load(std::memory_order_relaxed);
  }
  void MarkHasData() {
    MarkPresence(&has_data_, kPresenceHasData);
  }
  void MarkHasConsume() {
    MarkPresence(&has_consume_, kPresenceHasConsume);
  }
  void PublishMutation(Cu* cu) {
    // EncodeEntry/InsertKey hold this CU's writer for every published record,
    // so a relaxed load plus release store avoids an RMW on the hot path.
    const uint64_t generation =
        cu->mutation_generation.load(std::memory_order_relaxed);
    cu->mutation_generation.store(generation + 1, std::memory_order_release);
  }
  void RecordMutation(Cu* cu, CuBatchContext* batch) {
    if (!batch) PublishMutation(cu);
  }
  void MarkPresence(std::atomic<bool>* presence, uint8_t bit) {
    struct Cache {
      uint64_t id = 0;
      uint8_t flags = 0;
    };
    thread_local Cache cache;
    if (cache.id != read_id_) cache = {read_id_, 0};
    if (cache.flags & bit) return;
    if (!presence->load(std::memory_order_relaxed))
      presence->store(true, std::memory_order_release);
    cache.flags |= bit;
  }
  // Called with the retirement mutex held. A generation can be deleted only
  // after publication of its replacement and a scan of all hazard records.
  void ReclaimReadStates() const {
    std::vector<ReadState*> pinned;
    for (auto* slot = Hazards().head.load(std::memory_order_seq_cst); slot;
         slot = slot->next) {
      auto* state = slot->state.load(std::memory_order_seq_cst);
      if (state) pinned.push_back(state);
    }
    const bool sort_pins = pinned.size() > 8 && retired_reads_.size() > 8;
    const std::less<ReadState*> less;
    if (sort_pins) {
      std::sort(pinned.begin(), pinned.end(), less);
      pinned.erase(std::unique(pinned.begin(), pinned.end()), pinned.end());
    }
    auto end = std::remove_if(retired_reads_.begin(), retired_reads_.end(),
                              [&](const std::unique_ptr<ReadState>& state) {
                                if (sort_pins) {
                                  return !std::binary_search(
                                      pinned.begin(), pinned.end(),
                                      state.get(), less);
                                }
                                return std::find(pinned.begin(), pinned.end(),
                                                 state.get()) == pinned.end();
                              });
    retired_reads_.erase(end, retired_reads_.end());
    read_retirement_pending_.store(!retired_reads_.empty(),
                                   std::memory_order_release);
  }
  void TryReclaimReadStates() const {
    std::unique_lock<std::mutex> lock(read_retirement_mutex_, std::try_to_lock);
    if (lock.owns_lock()) ReclaimReadStates();
  }
  // Ordered leaves are already a compact searchable index. Consolidate only
  // when unordered nodes pay for copying both the base and ordered leaves.
  // Entries remain stable for the memtable's entire lifetime.
  void CompactReadIndex(Cu* cu) {
    ReadCu* read = LookupReadCu(cu);
    if (!read) return;
    ReadState* old = read->writing;
    const size_t base_size = old->base ? old->base->size() : 0;
    const size_t ordered_count = old->count - old->unordered_count;
    if (old->unordered_count <
        std::max(kReadIndexCompactMin, base_size + ordered_count))
      return;
    auto packed = std::make_shared<std::vector<const char*>>();
    packed->reserve(base_size + old->count);
    RefList::Iterator tail(&old->tail);
    tail.SeekToFirst();
    ReadBlockDirectory::Iterator blocks(&old->blocks);
    blocks.SeekToFirst();
    ReadBlock* block = blocks.block();
    uint16_t block_position = 0;
    auto block_entry = [&]() -> const char* {
      if (!block) return nullptr;
      const uint16_t count = block->count.load(std::memory_order_acquire);
      return block_position < count ? block->entries[block_position] : nullptr;
    };
    auto advance_block = [&] {
      if (!block) return;
      const uint16_t count = block->count.load(std::memory_order_acquire);
      if (++block_position < count) return;
      blocks.Next();
      block = blocks.block();
      block_position = 0;
    };
    size_t pos = 0;
    while (pos < base_size || tail.Valid() || block) {
      const char* fallback_entry = tail.Valid() ? Deref(tail.key()) : nullptr;
      const char* ordered_entry = block_entry();
      const bool take_block =
          ordered_entry &&
          (!fallback_entry || cmp_(ordered_entry, fallback_entry) < 0);
      const char* added = take_block ? ordered_entry : fallback_entry;
      if (added && (pos == base_size ||
                    cmp_(added, (*old->base)[pos]) < 0)) {
        packed->push_back(added);
        if (take_block)
          advance_block();
        else
          tail.Next();
      } else {
        packed->push_back((*old->base)[pos++]);
      }
    }
    auto next = std::make_unique<ReadState>(&cmp_, &read_state_bytes_, &metadata_budget_, std::move(packed));
    read->writing = next.get();
    std::lock_guard<std::mutex> lock(read_retirement_mutex_);
    auto* replaced =
        read->current.exchange(next.release(), std::memory_order_seq_cst);
    assert(replaced == old);
    (void)replaced;
    const auto previous_capacity = retired_reads_.capacity();
    retired_reads_.emplace_back(old);
    const size_t extra_slots = (retired_reads_.capacity() - previous_capacity) *
                              sizeof(std::unique_ptr<ReadState>);
    read_state_bytes_.fetch_add(extra_slots, std::memory_order_relaxed);
    metadata_budget_.Reserve(extra_slots);
    ReclaimReadStates();
    TEST_SYNC_POINT("DeltaCuRep::ReadIndex:Compacted");
  }
  void ChargeReadArena() {
    const size_t bytes = read_arena_.MemoryAllocatedBytes();
    size_t before = read_arena_charged_.load(std::memory_order_relaxed);
    while (bytes > before) {
      if (read_arena_charged_.compare_exchange_weak(before, bytes, std::memory_order_relaxed)) {
        metadata_budget_.Reserve(bytes - before);
        break;
      }
    }
  }
  char* AllocateReadKeyCopy(size_t bytes) {
    struct Cache {
      uint64_t id = 0;
      char* next = nullptr;
      size_t remaining = 0;
    };
    constexpr size_t kCacheSlots = 64;
    // Small allocations take ConcurrentArena's shared path at this size.
    // Amortize that lock across more pinned consume keys. The bounded tail is
    // included in read_arena_'s capacity accounting.
    constexpr size_t kBlockBytes = 2048;
    static_assert((kCacheSlots & (kCacheSlots - 1)) == 0);
    assert(bytes <= kBlockBytes);
    thread_local std::array<Cache, kCacheSlots> caches{};
    auto& cache = caches[read_id_ & (kCacheSlots - 1)];
    if (cache.id != read_id_) cache = {read_id_, nullptr, 0};
    if (cache.remaining < bytes) {
      cache.next = read_arena_.Allocate(kBlockBytes);
      ChargeReadArena();
      cache.remaining = kBlockBytes;
    }
    char* result = cache.next;
    cache.next += bytes;
    cache.remaining -= bytes;
    return result;
  }
  void IndexEntry(const Install& install, uint32_t offset) {
    Cu* cu = install.cu();
    auto* batch = install.slot & kBatchInstall
                      ? static_cast<CuBatchContext*>(install.owner)
                      : nullptr;
    ReadCu* read = nullptr;
    ReadState* state = batch ? batch->write_state : nullptr;
    bool first = false;
    if (!state) {
      read = LookupReadCu(cu);
      first = read == nullptr;
      if (!read) {
        // The directory allocator is concurrent, while entry/node allocators
        // are owned by one CU writer. No second read index is charged to
        // allocator_.
        read = new (read_cus_.AllocateKey(sizeof(ReadCu))) ReadCu;
        ChargeReadArena();
        memcpy(read->prefix, cu->prefix, sizeof(read->prefix));
        read->writing = new ReadState(&cmp_, &read_state_bytes_, &metadata_budget_);
        read->current.store(read->writing, std::memory_order_relaxed);
      }
      state = read->writing;
      if (batch) batch->write_state = state;
    }
    const bool consume = (install.slot & kConsumeInstall) != 0;
    size_t bytes = consume ? 38 + install.reference : 0;
    const char* entry = install.entry;
    if (consume) {
      // Consume entries originate in the short-lived batch scratch area.
      // Copy them into the rep-wide arena, whose lifetime matches every
      // ReadCu, instead of giving each consuming CU its own Arena (including
      // Arena's 2 KiB inline block). ConcurrentArena also allows different CU
      // writers to install consume entries in parallel.
      char* owned = AllocateReadKeyCopy(bytes);
      memcpy(owned, entry, bytes);
      entry = owned;
    }
    AppendReadEntry(state, entry, offset);
    if (first) {
      const bool added =
          read_cus_.InsertConcurrently(reinterpret_cast<const char*>(read));
      assert(added);
      (void)added;
      LookupReadCu(cu, read);
    }
    TEST_SYNC_POINT_CALLBACK("DeltaCuRep::ReadIndex:Inserted", &bytes);
    if (!(install.slot & kBatchInstall)) CompactReadIndex(cu);
  }

  void AppendReadEntry(ReadState* state, const char* entry, uint32_t offset) {
    // The CU writer serializes this state. A strictly increasing key extends
    // the current leaf; when full, one new directory node starts the next
    // leaf. No per-entry skip-list allocation is made on this common path.
    ReadBlock* block = state->append_block;
    bool start_block = block == nullptr;
    if (block) {
      const uint16_t count = block->count.load(std::memory_order_relaxed);
      const int order = offset > state->append_offset ? -1
                        : offset < state->append_offset
                            ? 1
                            : cmp_(block->entries[count - 1], entry);
      if (order < 0 && count < kReadBlockEntries) {
        block->entries[count] = entry;
        block->count.store(count + 1, std::memory_order_release);
        state->append_offset = offset;
        if (state->count++ == 0)
          state->tail_nonempty.store(true, std::memory_order_release);
        return;
      }
      start_block = order < 0;
    }
    if (start_block) {
      auto* next =
          new (state->nodes.AllocateAligned(sizeof(ReadBlock))) ReadBlock;
      next->entries[0] = entry;
      next->count.store(1, std::memory_order_release);
      state->blocks.Append(next);
      state->AccountMemory();
      state->append_block = next;
      state->append_offset = offset;
      if (state->count++ == 0)
        state->tail_nonempty.store(true, std::memory_order_release);
      return;
    }
    char* ref = state->tail.AllocateKey(sizeof(entry));
    memcpy(ref, &entry, sizeof(entry));
    const bool inserted = state->tail.InsertWithHintIfLast(ref, &state->hint);
    state->AccountMemory();
    assert(inserted);
    (void)inserted;
    if (state->unordered_count++ == 0)
      state->unordered_nonempty.store(true, std::memory_order_release);
    if (state->count++ == 0)
      state->tail_nonempty.store(true, std::memory_order_release);
  }

  // AllVersions scans a CU in key order, so consecutive consume lookups on a
  // memtable almost always address the same CU. A small per-caller cache also
  // reduces eviction when requests alternate between bucket reps.
  uint64_t MutationGenerationForEntry(const char* entry) const {
    if (!entry) return 0;
    const Slice user = UserKey(entry);
    const Cu* cu = LookupConsumeCu(user);
    return cu ? cu->mutation_generation.load(std::memory_order_acquire) : 0;
  }
  uint64_t MutationGenerationForInternal(const Slice& internal) const {
    const Cu* cu = LookupConsumeCu(ExtractUserKey(internal));
    return cu ? cu->mutation_generation.load(std::memory_order_acquire) : 0;
  }
  const Cu* LookupConsumeCu(const Slice& key) const {
    struct Cache {
      uint64_t id = 0;
      const Cu* cu = nullptr;
    };
    thread_local std::array<Cache, kCuCacheSlots> caches{};
    const size_t cache_slot = CuCacheIndex(read_id_, key.data());
    auto& cache = caches[cache_slot];
    if (cache.id == read_id_ && cache.cu != nullptr &&
        memcmp(cache.cu->prefix, key.data(), 16) == 0) {
      cu_fast_index_.CountTlsHit(cache_slot);
      return cache.cu;
    }
    const bool fast_index = cu_fast_index_.enabled();
    if (fast_index) {
      if (const Cu* indexed = cu_fast_index_.Find(key.data())) {
        cache.id = read_id_;
        cache.cu = indexed;
        return indexed;
      }
    }
    if (fast_index) {
      skiplist_lookups_.fetch_add(1, std::memory_order_relaxed);
    }
    CuList::Iterator iter(&cus_);
    iter.Seek(key.data());
    const Cu* result = nullptr;
    if (iter.Valid() && memcmp(iter.key(), key.data(), 16) == 0) {
      result = reinterpret_cast<const Cu*>(iter.key());
      if (fast_index) {
        skiplist_hits_.fetch_add(1, std::memory_order_relaxed);
      }
    }
    cache.id = read_id_;
    cache.cu = result;
    return result;
  }

  Cu* FindCu(const char* key) {
    // The old process-wide last-CU pointer bounced between writer cores as
    // they interleaved batches. Keep a small direct-mapped cache per caller to
    // reduce bucket-rep evictions. read_id_ prevents stale pointers from being
    // dereferenced after rep destruction.
    struct Cache {
      uint64_t id = 0;
      Cu* cu = nullptr;
    };
    thread_local std::array<Cache, kCuCacheSlots> caches{};
    const size_t cache_slot = CuCacheIndex(read_id_, key);
    auto& cache = caches[cache_slot];
    if (cache.id == read_id_ && cache.cu &&
        memcmp(cache.cu->prefix, key, 16) == 0) {
      cu_fast_index_.CountTlsHit(cache_slot);
      return cache.cu;
    }
    const bool fast_index = cu_fast_index_.enabled();
    if (fast_index) {
      if (const Cu* indexed = cu_fast_index_.Find(key)) {
        cache = {read_id_, const_cast<Cu*>(indexed)};
        return const_cast<Cu*>(indexed);
      }
    }
    if (fast_index) {
      skiplist_lookups_.fetch_add(1, std::memory_order_relaxed);
    }
    CuList::Iterator i(&cus_);
    i.Seek(key);
    Cu* cu;
    if (i.Valid() && memcmp(i.key(), key, 16) == 0) {
      cu = const_cast<Cu*>(reinterpret_cast<const Cu*>(i.key()));
      if (fast_index) {
        skiplist_hits_.fetch_add(1, std::memory_order_relaxed);
      }
    } else {
      // Allocate and publish independently: first writes to different CUs
      // must not serialize on one creation lock. Concurrent insertion
      // arbitrates the rare same-prefix race; the loser uses the winner's
      // fully published CU after a fresh seek.
      Cu* candidate = new (cus_.AllocateKey(sizeof(Cu))) Cu;
      memcpy(candidate->prefix, key, 16);
      if (cus_.InsertConcurrently(reinterpret_cast<char*>(candidate))) {
        cu = candidate;
        if (fast_index) {
          cu_creates_.fetch_add(1, std::memory_order_relaxed);
        }
      } else {
        i.Seek(key);
        assert(i.Valid() && memcmp(i.key(), key, 16) == 0);
        cu = const_cast<Cu*>(reinterpret_cast<const Cu*>(i.key()));
        if (fast_index) {
          skiplist_hits_.fetch_add(1, std::memory_order_relaxed);
        }
      }
    }
    // Publish only after the ordered list has made this Cu canonical. A
    // rejected/saturated shard is a partial index, never a correctness issue.
    if (fast_index) {
      const bool inserted = cu_fast_index_.Insert(cu);
      (void)inserted;
    }
    cache = {read_id_, cu};
    return cu;
  }
  bool DataContainsInline(const Cu* cu, const char* entry) const {
    // Most inserts are ordered after the CU's first four inline entries. One
    // comparison against their maximum proves absence without walking the
    // inline chain; out-of-order keys and duplicates still use the full scan.
    struct Cache {
      uint64_t id = 0;
      const Cu* cu = nullptr;
      uint8_t count = 0;
      const char* tail = nullptr;
    };
    thread_local Cache cache;
    const uint8_t count = cu->inline_count.load(std::memory_order_relaxed);
    if (cache.id == read_id_ && cache.cu == cu && cache.count == count &&
        cache.tail && cmp_(cache.tail, entry) < 0) {
      return false;
    }
    uint8_t index = cu->inline_head.load(std::memory_order_acquire);
    const char* tail = nullptr;
    while (index != kNoInlineEntry) {
      const auto& node = cu->inline_entries[index];
      const char* current = node.entry.load(std::memory_order_relaxed);
      const int order = cmp_(current, entry);
      if (order == 0) return true;
      if (order > 0) return false;
      tail = current;
      index = node.next.load(std::memory_order_acquire);
    }
    cache = {read_id_, cu, count, tail};
    return false;
  }
  bool InsertInline(Cu* cu, char* entry) {
    uint8_t previous = kNoInlineEntry;
    uint8_t current = cu->inline_head.load(std::memory_order_relaxed);
    while (current != kNoInlineEntry) {
      const auto& node = cu->inline_entries[current];
      const int order = cmp_(node.entry.load(std::memory_order_relaxed), entry);
      if (order == 0) return false;
      if (order > 0) break;
      previous = current;
      current = node.next.load(std::memory_order_relaxed);
    }
    const uint8_t index = cu->inline_count.load(std::memory_order_relaxed);
    assert(index < kInlineCuEntries);
    auto& node = cu->inline_entries[index];
    node.entry.store(entry, std::memory_order_relaxed);
    node.next.store(current, std::memory_order_relaxed);
    if (previous == kNoInlineEntry) {
      cu->inline_head.store(index, std::memory_order_release);
    } else {
      cu->inline_entries[previous].next.store(index, std::memory_order_release);
    }
    cu->inline_count.store(index + 1, std::memory_order_release);
    return true;
  }
  Page* PeekPage(Cu* cu, uint32_t window) {
    TEST_SYNC_POINT("DeltaCuRep::Data:WindowLookup");
    Page* p = cu->last_page.load(std::memory_order_acquire);
    if (p && p->window == window) return p;
    p = Bound(cu->root.load(std::memory_order_acquire), window, false);
    if (!p || p->window != window) return nullptr;
    cu->last_page.store(p, std::memory_order_release);
    return p;
  }
  bool DataContains(Page* page, unsigned slot, const char* entry) const {
    TEST_SYNC_POINT("DeltaCuRep::Data:DuplicateProbe");
    const char* base = page->Entry(slot);
    if (base && cmp_(base, entry) == 0) return true;
    auto* overflow = page->complex.load(std::memory_order_acquire);
    if (!overflow || !page->HasOverflow(slot)) return false;
    RefList::Iterator iter(overflow);
    const char* ref = reinterpret_cast<const char*>(&entry);
    iter.Seek(ref);
    return iter.Valid() && cmp_(Deref(iter.key()), entry) == 0;
  }
  Page* FindPage(Cu* cu, uint32_t w) {
    Page* p = cu->last_page.load(std::memory_order_acquire);
    if (p && p->window == w) return p;
    auto* parent = &cu->root;
    Radix* r = parent->load(std::memory_order_relaxed);
    Radix* leaf = r;
    while (leaf && leaf->bit)
      leaf = leaf->child[(w & leaf->bit) != 0].load(std::memory_order_relaxed);
    if (leaf && leaf->prefix == w) {
      p = leaf->page;
    } else {
      p = new (allocator_->AllocateAligned(sizeof(Page))) Page(w);
      auto* added = new (allocator_->AllocateAligned(sizeof(Radix)))
          Radix(w, 0, nullptr, nullptr, p);
      if (!leaf) {
        parent->store(added, std::memory_order_release);
      } else {
        uint32_t bit = uint32_t{1} << (31 - __builtin_clz(w ^ leaf->prefix));
        while (r->bit > bit) {
          parent = &r->child[(w & r->bit) != 0];
          r = parent->load(std::memory_order_relaxed);
        }
        const bool right = (w & bit) != 0;
        auto* branch = new (allocator_->AllocateAligned(sizeof(Radix)))
            Radix(w & ~(bit * 2 - 1), bit, right ? r : added, right ? added : r,
                  nullptr);
        parent->store(branch, std::memory_order_release);
      }
    }
    cu->last_page.store(p, std::memory_order_release);
    return p;
  }
  void MakeComplex(Page* p) {
    if (p->complex.load(std::memory_order_relaxed)) return;
    auto* list = new (allocator_->AllocateAligned(sizeof(RefList)))
        RefList(RefCompare{&cmp_}, allocator_);
    auto* overflow = new (allocator_->AllocateAligned(
        sizeof(Page::OverflowBitmap))) Page::OverflowBitmap;
    for (auto& word : *overflow) word.store(0, std::memory_order_relaxed);
    p->overflow.store(overflow, std::memory_order_relaxed);
    p->complex.store(list, std::memory_order_release);
  }
  struct PayloadPool {
    SpinMutex mutex;
    std::array<std::atomic<char*>, 3> heads{};
    std::atomic<Cu*> candidates{nullptr};
  };
  static unsigned SlabClass(unsigned capacity) {
    return capacity == 1024 ? 0 : (capacity == 2048 ? 1 : 2);
  }
  PayloadPool& PayloadPoolFor(const Cu* cu) {
    return payload_pools_[Hash(cu->prefix, 16, 0) & 63];
  }
  void QueuePayloadCandidate(Cu* cu) {
    if (cu->payload_queued.load(std::memory_order_relaxed)) return;
    bool idle = false;
    if (!cu->payload_queued.compare_exchange_strong(idle, true,
            std::memory_order_acq_rel, std::memory_order_relaxed)) return;
    auto& queue = PayloadPoolFor(cu).candidates;
    Cu* head = queue.load(std::memory_order_relaxed);
    do { cu->payload_next.store(head, std::memory_order_relaxed); }
    while (!queue.compare_exchange_weak(head, cu, std::memory_order_release,
                                        std::memory_order_relaxed));
  }
  char* AllocatePayloadSlab(const Cu* cu, unsigned capacity) {
    auto& pool = PayloadPoolFor(cu);
    auto& head = pool.heads[SlabClass(capacity)];
    if (head.load(std::memory_order_acquire)) {
      std::lock_guard<SpinMutex> lock(pool.mutex);
      if (char* slab = head.load(std::memory_order_relaxed)) {
        char* next;
        memcpy(&next, slab, sizeof(next));
        head.store(next, std::memory_order_release);
        reusable_payload_bytes_.fetch_sub(capacity, std::memory_order_relaxed);
        return slab;
      }
    }
    return allocator_->Allocate(capacity);
  }
  std::array<PayloadPool, 64> payload_pools_;
  mutable std::atomic<bool> payload_publish_{false};
  std::mutex payload_maintenance_;
  std::atomic_flag payload_scan_ = ATOMIC_FLAG_INIT;
  std::array<Cu*, 64> payload_pending_{};
  unsigned payload_next_shard_ = 0;
  std::atomic<uint64_t> reclaimed_entries_{0}, reclaimed_bytes_{0};
  std::atomic<uint64_t> reusable_payload_bytes_{0};
  DeltaMetadataBudget metadata_budget_;
  std::atomic<size_t> read_state_bytes_{0}, lifecycle_bytes_{0}, read_arena_charged_{0};
  const KeyComparator& cmp_;
  // Heap slots are counted by ApproximateMemoryUsage; canonical CUs still
  // belong to the original memtable allocator.
  MemCuFastIndex cu_fast_index_;
  CuList cus_;
  // Stable consume encodings and their directory are counted in the same
  // write-buffer capacity as payload. Generation nodes are charged until their
  // last reader leaves; disposal remains on writer/background maintenance.
  // Declare the allocator first so it outlives the index during destruction.
  ConcurrentArena read_arena_;
  ReadCuList read_cus_;
  const uint64_t read_id_ =
      next_read_id.fetch_add(1, std::memory_order_relaxed);
  mutable std::mutex read_retirement_mutex_;
  mutable std::vector<std::unique_ptr<ReadState>> retired_reads_;
  mutable std::atomic<bool> read_retirement_pending_{false};
  std::atomic<bool> read_only_{false};
  // Sticky fast-path guards. Writers only publish the transition to true;
  // normal insertions pay a shared read rather than a contended atomic RMW.
  std::atomic<bool> has_data_{false};
  std::atomic<bool> has_consume_{false};
  mutable std::atomic<uint64_t> skiplist_lookups_{0};
  mutable std::atomic<uint64_t> skiplist_hits_{0};
  mutable std::atomic<uint64_t> cu_creates_{0};
};
}  // namespace

MemTableRep* DeltaCuMemTableFactory::CreateMemTableRep(
    const MemTableRep::KeyComparator& cmp, Allocator* allocator,
    const SliceTransform*, Logger*) {
  return new DeltaCuRep(cmp, allocator, mem_cu_fast_index_,
                        max_fast_index_slots_);
}
Status DeltaCuMemTableFactory::ValidateOptions(
    const DBOptions&, const ColumnFamilyOptions& cf) const {
  if (cf.comparator != BytewiseComparator() || cf.inplace_update_support)
    return Status::InvalidArgument(
        "Delta CU requires bytewise keys and immutable entries");
  return Status::OK();
}
}  // namespace ROCKSDB_NAMESPACE

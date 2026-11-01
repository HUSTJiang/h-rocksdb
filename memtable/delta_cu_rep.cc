// Copyright (c) 2026. Licensed under Apache 2.0 / GPLv2.
#include <array>
#include <atomic>
#include <cstring>
#include <mutex>
#include <optional>

#include "db/kv_checksum.h"
#include "db/memtable.h"
#include "db/memtable_entry.h"
#include "memory/arena.h"
#include "memtable/delta_cu_consume_index.h"
#include "memtable/inlineskiplist.h"
#include "rocksdb/options.h"
#include "rocksdb/utilities/delta_cu_memtable.h"
#include "test_util/sync_point.h"
#include "util/mutexlock.h"
#include "util/random.h"

namespace ROCKSDB_NAMESPACE {
namespace {
constexpr unsigned kSlots = 256, kSlabs = 17, kSlabBytes = 4096;
constexpr unsigned kInitialSlabBytes = 1024;
constexpr uint8_t kNoInlineEntry = UINT8_MAX;
constexpr unsigned kInlineCuEntries = 4;
constexpr uint32_t kInvalidBatchWindow = (1U << 25) - 1;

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

struct Page {
  explicit Page(uint32_t w) : window(w) {
    for (auto& p : positions) p.store(0, std::memory_order_relaxed);
    for (auto& p : occupied) p.store(0, std::memory_order_relaxed);
    for (auto& p : slabs) p.store(nullptr, std::memory_order_relaxed);
  }
  const uint32_t window;
  uint16_t slab_count = 0, used = 0;
  uint16_t slab_capacity = 0;
  std::atomic<RefList*> complex{nullptr};
  std::array<std::atomic<char*>, kSlabs> slabs{};
  std::array<std::atomic<uint64_t>, 4> occupied{};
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

struct Cu {
  char prefix[16];  // InlineSkipList key must start here.
  std::atomic<uint8_t> inline_head{kNoInlineEntry};
  std::atomic<uint8_t> inline_count{0};
  std::array<InlineCuEntry, kInlineCuEntries> inline_entries{};
  std::atomic<Radix*> root{nullptr};
  std::atomic<Page*> last_page{nullptr};
  std::atomic<DeltaCuConsumeIndex*> consume{nullptr};
  SpinMutex writer;
  // Writer-owned upper bound, including failed encodes. It proves only that
  // strictly later identities cannot duplicate data from a previous scope.
  SequenceNumber installed_upper_bound = 0;
};
using CuList = InlineSkipList<CuCompare>;

constexpr uint16_t kConsumeInstall = 0x8000;
constexpr uint16_t kBatchInstall = 0x4000;
constexpr uint16_t kInlineInstall = 0x2000;
struct CuBatchContext {
  CuBatchContext()
      : window(kInvalidBatchWindow), inline_count(0), locked(false),
        pending(false), saw_data(false), affine_monotone(true) {}
  Cu* cu = nullptr;
  Page* page = nullptr;
  // Snapshotted under cu->writer and maintained by this batch while it holds
  // that lock, avoiding per-entry atomic reads on the common Put path.
  DeltaCuConsumeIndex* consume_root = nullptr;
  DeltaCuConsumeIndex::Span span;
  const uint64_t* original_sequence = nullptr;
  SequenceNumber previous_upper_bound = 0;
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
  DeltaCuRep(const KeyComparator& cmp, Allocator* allocator)
      : MemTableRep(allocator), cmp_(cmp), cus_(CuCompare(), allocator) {}

  void* BeginBatchContext(BatchContext* storage,
                          const uint64_t* original_sequence) override {
    auto* batch = new (storage) CuBatchContext;
    batch->original_sequence = original_sequence;
    return batch;
  }
  void FlushConsume(CuBatchContext* batch) {
    if (!batch->pending) return;
    auto* root = batch->consume_root;
    assert(root != nullptr);
    const bool inserted = root->AddSpanLocked(batch->span);
    assert(inserted);
    (void)inserted;
    batch->pending = false;
  }
  void EndBatchContext(void* context) override {
    auto* batch = static_cast<CuBatchContext*>(context);
    if (batch->locked) {
      FlushConsume(batch);
      batch->cu->installed_upper_bound = std::max(
          batch->cu->installed_upper_bound,
          batch->original_sequence ? *batch->original_sequence : UINT64_MAX);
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
        batch->previous_upper_bound = cu->installed_upper_bound;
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
      cu->installed_upper_bound =
          std::max(cu->installed_upper_bound, packed >> 8);
    }
    const uint32_t offset = Offset(key.data() + 16);
    const uint32_t window = offset >> 8;
    const uint16_t batch_flag = batch ? kBatchInstall : 0;
    if ((packed & 255) == kTypeDeletion) {
      assert(value.empty() && len >= 38 && len <= 46);
      const bool fresh = batch && batch->original_sequence &&
                         !batch->saw_data &&
                         (packed >> 8) > batch->previous_upper_bound;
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
      return new (context) Install{page, *buf, uint16_t(len - 38),
                                   uint16_t(kConsumeInstall | batch_flag),
                                   batch ? static_cast<void*>(batch) : cu};
    }
    if (batch) {
      FlushConsume(batch);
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
    if (!page->complex.load(std::memory_order_relaxed)) {
      if (page->Entry(install->slot) || len >= kSlabBytes) {
        MakeComplex(page);
      } else if (page->slab_count == 0 ||
                 page->used + len > page->slab_capacity) {
        // The 16-bit reference reserves the upper four bits for the slab
        // index; slab 16 would wrap to slab 0. Convert before publishing it.
        if (page->slab_count >= kSlabs - 1) {
          MakeComplex(page);
        } else {
          unsigned capacity = kSlabBytes;
          if (page->slab_count == 0) {
            capacity = kInitialSlabBytes;
            while (capacity < len + 1) capacity *= 2;
          }
          char* slab = allocator_->Allocate(capacity);
          page->slabs[page->slab_count++].store(slab,
                                                std::memory_order_relaxed);
          page->slab_capacity = static_cast<uint16_t>(capacity);
          // Zero is the empty reference. Reserve it in the first slab only.
          page->used = page->slab_count == 1 ? 1 : 0;
        }
      }
    }
    if (page->complex.load(std::memory_order_relaxed)) {
      *buf = allocator_->Allocate(len);
    } else {
      install->reference =
          uint16_t((page->slab_count - 1) * kSlabBytes + page->used);
      *buf = page->slabs[page->slab_count - 1].load(std::memory_order_relaxed) +
             page->used;
      page->used = uint16_t(page->used + len);
    }
    install->entry = *buf;
    EncodeNativeMemTableEntry(*buf, key, value, packed);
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
      AbortAllocation(handle);
      if (inserted) data_count_.fetch_add(1, std::memory_order_relaxed);
      return inserted;
    }
    if (i->slot & kConsumeInstall) {
      Slice internal = GetLengthPrefixedSlice(i->entry);
      Slice user = ExtractUserKey(internal);
      const auto sequence = GetInternalKeySeqno(internal);
      const uint32_t offset = Offset(user.data() + 16);
      bool duplicate = DataContainsInline(i->cu(), i->entry) ||
                       (i->page && DataContains(
                                       i->page, offset & 255, i->entry));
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
              sequence > batch->previous_upper_bound;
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
              return true;
            }
          }
          FlushConsume(batch);
          inserted = root->BeginSpanLocked(user, sequence, i->entry + 38,
                                           &batch->span, &batch->limit);
          batch->pending = inserted;
        } else {
          inserted = root->AddLocked(user, sequence, i->entry + 38);
        }
      }
      AbortAllocation(handle);
      if (inserted) {
        consume_count_.fetch_add(1, std::memory_order_relaxed);
      }
      return inserted;
    }
    if (!i->page) {
      Slice key = UserKey(i->entry);
      assert(key.size() == 28);
      i->owner = FindCu(key.data());
      i->cu()->writer.lock();
      i->cu()->installed_upper_bound = std::max(
          i->cu()->installed_upper_bound,
          GetInternalKeySeqno(GetLengthPrefixedSlice(i->entry)));
      i->page = FindPage(i->cu(), Offset(key.data() + 16) >> 8);
      i->slot = uint16_t(Offset(key.data() + 16) & 255);
      MakeComplex(i->page);
    }
    auto* consume_root = batch
                             ? batch->consume_root
                             : i->cu()->consume.load(std::memory_order_acquire);
    if (consume_root) {
      Slice internal = GetLengthPrefixedSlice(i->entry);
      if (consume_root->ContainsLocked(ExtractUserKey(internal),
                                       GetInternalKeySeqno(internal))) {
        AbortAllocation(handle);
        return false;
      }
    }
    if (DataContainsInline(i->cu(), i->entry)) {
      AbortAllocation(handle);
      return false;
    }
    Page* p = i->page;
    bool inserted = true;
    const unsigned slot = i->slot & 255;
    RefList* complex = p->complex.load(std::memory_order_relaxed);
    if (complex) {
      const char* base = p->Entry(slot);
      if (base && cmp_(base, i->entry) == 0) {
        inserted = false;
      } else {
        char* ref = complex->AllocateKey(sizeof(i->entry));
        memcpy(ref, &i->entry, sizeof(i->entry));
        inserted = complex->Insert(ref);
      }
    } else {
      p->positions[slot].store(i->reference, std::memory_order_release);
      auto& word = p->occupied[slot / 64];
      word.store(
          word.load(std::memory_order_relaxed) | (uint64_t{1} << (slot & 63)),
          std::memory_order_release);
    }
    AbortAllocation(handle);
    if (inserted) data_count_.fetch_add(1, std::memory_order_relaxed);
    return inserted;
  }
  void Insert(KeyHandle h) override { InsertKey(h); }
  bool InsertKeyConcurrently(KeyHandle h) override { return InsertKey(h); }
  void InsertConcurrently(KeyHandle h) override { InsertKey(h); }
  size_t ApproximateMemoryUsage() override { return 0; }
  bool HasTransientKeys() const override { return true; }

  class DataIter : public MemTableRep::Iterator {
   public:
    explicit DataIter(const DeltaCuRep* rep) : rep_(rep), cu_(&rep->cus_) {}
    bool Valid() const override { return current_ != nullptr; }
    const char* key() const override {
      assert(Valid());
      return current_;
    }
    void Next() override { Advance(false); }
    void Prev() override { Advance(true); }
    void SeekToFirst() override {
      cu_.SeekToFirst();
      StartCu(false);
    }
    void SeekToLast() override {
      cu_.SeekToLast();
      StartCu(true);
    }
    void Seek(const Slice& key, const char* encoded) override {
      if (!encoded && key.size() == 16) {
        SeekToFirst();
        while (Valid() && memcmp(current_, key.data(), 16) < 0) Next();
        return;
      }
      SeekImpl(encoded ? GetLengthPrefixedSlice(encoded) : key, false);
    }
    void SeekForPrev(const Slice& key, const char* encoded) override {
      if (!encoded && key.size() == 16) {
        SeekToLast();
        while (Valid() && memcmp(current_, key.data(), 16) > 0) Prev();
        return;
      }
      SeekImpl(encoded ? GetLengthPrefixedSlice(encoded) : key, true);
    }
    void RandomSeek() override {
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
      auto* cu = reinterpret_cast<const Cu*>(cu_.key());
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
      if (reverse)
        cu_.Prev();
      else
        cu_.Next();
      StartCu(reverse);
    }
    void SeekImpl(const Slice& internal, bool reverse) {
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
    const char* current_ = nullptr;
    std::optional<RefList::Iterator> generic_;
    std::string scratch_;
  };
  // A CU snapshot contains actual runs only. The logical Delete cursor owns
  // one position per original event/sequence group, never one key per row.
  class DeleteCursor {
   public:
    explicit DeleteCursor(const DeltaCuRep* rep) : rep_(rep), cu_(&rep->cus_) {
      entry_[0] = 36;
      entry_[37] = 0;
    }
    bool Valid() const { return !heap_.empty(); }
    Status status() const { return status_; }
    Slice internal_key() const { return Slice(entry_.data() + 1, 36); }
    const Cu* cu() const { return reinterpret_cast<const Cu*>(cu_.key()); }
    const char* key() const {
      if (protection_ && !checksum_ready_) {
        const uint64_t checksum =
            ProtectionInfo64()
                .ProtectKVO(Slice(entry_.data() + 1, 28), Slice(),
                            kTypeDeletion)
                .ProtectS(GetInternalKeySeqno(internal_key()))
                .GetVal();
        for (size_t n = 0; n < protection_; ++n)
          entry_[38 + n] = char(checksum >> (n * 8));
        checksum_ready_ = true;
      }
      return entry_.data();
    }
    bool GetCurrentConsumeSpan(MemTableRep::ConsumeSpan* out) const {
      if (!Valid() || out == nullptr) return false;
      const auto& span = spans_[heap_[0].run];
      memcpy(out->cu.data(), cu()->prefix, out->cu.size());
      out->event = span.event;
      if (span.affine) span.EncodeEventAt(out->event.data(), heap_[0].offset);
      out->sequence = span.sequence;
      out->first = span.affine ? heap_[0].offset : span.first;
      out->last = span.affine ? heap_[0].offset : span.last;
      out->exact_coverage = false;
      return true;
    }
    size_t protection() const { return protection_; }
    void SeekToFirst() {
      Reset(false);
      cu_.SeekToFirst();
      StartCu(false);
    }
    void SeekToLast() {
      Reset(true);
      cu_.SeekToLast();
      StartCu(true);
    }
    void Seek(const Slice& target) { SeekImpl(target, false); }
    void SeekForPrev(const Slice& target) { SeekImpl(target, true); }
    void RandomSeek() {
      Reset(false);
      cu_.RandomSeek();
      StartCu(false);
      if (Valid()) {
        auto* random = Random::GetTLSInstance();
        const auto& span = spans_[random->Next() % spans_.size()];
        uint32_t offset =
            uint32_t(span.first + uint64_t(random->Next()) %
                                      (uint64_t(span.last) - span.first + 1));
        char encoded[38];
        Encode(encoded, span, offset);
        Slice target = GetLengthPrefixedSlice(encoded);
        Select(&target);
      }
    }
    void Next() { Advance(false); }
    void Prev() { Advance(true); }

   private:
    using Span = DeltaCuConsumeIndex::Span;
    struct Cursor {
      size_t begin, run, end;
      uint32_t offset;
    };
    void Reset(bool reverse) {
      status_ = Status::OK();
      reverse_ = reverse;
      heap_.clear();
    }
    bool Before(const Cursor& a, const Cursor& b) const {
      if (a.offset != b.offset)
        return reverse_ ? a.offset > b.offset : a.offset < b.offset;
      const auto& left = spans_[a.run];
      const auto& right = spans_[b.run];
      int order;
      if (left.affine || right.affine) {
        const uint64_t a_event = left.EventAt(a.offset);
        const uint64_t b_event = right.EventAt(b.offset);
        order = a_event < b_event ? -1 : a_event > b_event ? 1 : 0;
      } else {
        order = memcmp(left.event.data(), right.event.data(), 8);
      }
      if (order) return reverse_ ? order > 0 : order < 0;
      return reverse_ ? left.sequence < right.sequence
                      : left.sequence > right.sequence;
    }
    void SiftDown(size_t root) {
      for (size_t child = root * 2 + 1; child < heap_.size();
           child = root * 2 + 1) {
        if (child + 1 < heap_.size() && Before(heap_[child + 1], heap_[child]))
          ++child;
        if (!Before(heap_[child], heap_[root])) break;
        std::swap(heap_[child], heap_[root]);
        root = child;
      }
    }
    void Encode(char* entry, const Span& span, uint32_t offset) const {
      entry[0] = 36;
      entry[37] = 0;
      memcpy(entry + 1, cu()->prefix, 16);
      for (unsigned n = 0; n < 4; ++n)
        entry[17 + n] = char(offset >> (24 - n * 8));
      memcpy(entry + 21, span.event.data(), 8);
      if (span.affine) span.EncodeEventAt(entry + 21, offset);
      EncodeFixed64(entry + 29,
                    PackSequenceAndType(span.sequence, kTypeDeletion));
    }
    int CompareEndpoint(const Span& span, uint32_t offset,
                        const Slice& target) const {
      char entry[38];
      Encode(entry, span, offset);
      return rep_->cmp_(entry, target);
    }
    bool Step(Cursor* cursor) const {
      const auto& span = spans_[cursor->run];
      if (reverse_) {
        if (cursor->offset > span.first) {
          --cursor->offset;
          return true;
        }
        if (cursor->run == cursor->begin) return false;
        cursor->offset = spans_[--cursor->run].last;
      } else {
        if (cursor->offset < span.last) {
          ++cursor->offset;
          return true;
        }
        if (++cursor->run == cursor->end) return false;
        cursor->offset = spans_[cursor->run].first;
      }
      return true;
    }
    void Render() {
      if (!Valid()) return;
      const auto& top = heap_[0];
      if (rendered_cu_ != cu() || rendered_run_ != top.run) {
        Encode(entry_.data(), spans_[top.run], top.offset);
        rendered_cu_ = cu();
        rendered_run_ = top.run;
      } else {
        for (unsigned n = 0; n < 4; ++n)
          entry_[17 + n] = char(top.offset >> (24 - n * 8));
        if (spans_[top.run].affine)
          spans_[top.run].EncodeEventAt(entry_.data() + 21, top.offset);
      }
      checksum_ready_ = false;
    }
    void Select(const Slice* target) {
      heap_.clear();
      uint32_t offset = reverse_ ? UINT32_MAX : 0;
      if (target) {
        Slice user = ExtractUserKey(*target);
        char bytes[4] = {};
        if (user.size() > 16)
          memcpy(bytes, user.data() + 16,
                 std::min(size_t{4}, user.size() - 16));
        offset = Offset(bytes);
      }
      for (size_t begin = 0; begin < spans_.size();) {
        size_t end = begin + 1;
        while (end < spans_.size() &&
               spans_[end].affine == spans_[begin].affine &&
               spans_[end].event == spans_[begin].event &&
               spans_[end].sequence == spans_[begin].sequence)
          ++end;
        size_t run = reverse_ ? end - 1 : begin;
        if (target) {
          if (reverse_) {
            auto bound = std::upper_bound(
                spans_.begin() + begin, spans_.begin() + end, *target,
                [&](const Slice& key, const Span& span) {
                  return CompareEndpoint(span, span.first, key) > 0;
                });
            if (bound == spans_.begin() + begin) {
              begin = end;
              continue;
            }
            run = size_t(bound - spans_.begin() - 1);
          } else {
            auto bound = std::lower_bound(
                spans_.begin() + begin, spans_.begin() + end, *target,
                [&](const Span& span, const Slice& key) {
                  return CompareEndpoint(span, span.last, key) < 0;
                });
            if (bound == spans_.begin() + end) {
              begin = end;
              continue;
            }
            run = size_t(bound - spans_.begin());
          }
        }
        Cursor cursor{begin, run, end,
                      reverse_ ? std::min(offset, spans_[run].last)
                               : std::max(offset, spans_[run].first)};
        if (target) {
          int compare = CompareEndpoint(spans_[run], cursor.offset, *target);
          if ((reverse_ ? compare > 0 : compare < 0) && !Step(&cursor)) {
            begin = end;
            continue;
          }
        }
        heap_.push_back(cursor);
        begin = end;
      }
      for (size_t n = heap_.size() / 2; n; --n) SiftDown(n - 1);
      rendered_cu_ = nullptr;
      Render();
    }
    void StartCu(bool reverse, const Slice* target = nullptr) {
      heap_.clear();
      while (cu_.Valid()) {
        auto* root = cu()->consume.load(std::memory_order_acquire);
        if (root) {
          protection_ = root->protection_bytes();
          status_ = root->Snapshot(&spans_);
          if (!status_.ok()) return;
          Select(target);
          if (Valid()) return;
        }
        if (reverse)
          cu_.Prev();
        else
          cu_.Next();
        target = nullptr;
      }
    }
    void SeekImpl(const Slice& target, bool reverse) {
      Reset(reverse);
      Slice user = ExtractUserKey(target);
      char prefix[16] = {};
      memcpy(prefix, user.data(), std::min(size_t{16}, user.size()));
      if (reverse)
        cu_.SeekForPrev(prefix);
      else
        cu_.Seek(prefix);
      if (reverse && user.size() < 16 && cu_.Valid() &&
          memcmp(cu_.key(), prefix, 16) == 0)
        cu_.Prev();
      StartCu(reverse, cu_.Valid() && user.size() >= 16 &&
                               memcmp(cu_.key(), prefix, 16) == 0
                           ? &target
                           : nullptr);
    }
    void Advance(bool reverse) {
      assert(Valid());
      if (reverse != reverse_) {
        std::string target = internal_key().ToString();
        SeekImpl(target, reverse);
      }
      if (!Step(&heap_[0])) {
        heap_[0] = heap_.back();
        heap_.pop_back();
      }
      if (heap_.empty()) {
        if (reverse)
          cu_.Prev();
        else
          cu_.Next();
        StartCu(reverse);
      } else {
        SiftDown(0);
        Render();
      }
    }
    const DeltaCuRep* rep_;
    CuList::Iterator cu_;
    std::vector<Span> spans_;
    std::vector<Cursor> heap_;
    // Native key bytes occupy 37 bytes including the length prefix. Keep
    // room for the maximum supported protection payload without relying on
    // the compiler to infer the runtime protection bound.
    mutable std::array<char, 54> entry_{};
    mutable bool checksum_ready_ = false;
    const Cu* rendered_cu_ = nullptr;
    size_t rendered_run_ = 0, protection_ = 0;
    bool reverse_ = false;
    Status status_;
  };

  class Iter : public MemTableRep::Iterator {
   public:
    explicit Iter(const DeltaCuRep* rep)
        : rep_(rep), data_(rep), deletes_(rep) {}
    bool Valid() const override { return current_ >= 0; }
    const char* key() const override {
      return current_ == 0 ? data_.key() : deletes_.key();
    }
    bool GetCurrentConsumeSpan(MemTableRep::ConsumeSpan* span) const override {
      return current_ == 1 && deletes_.GetCurrentConsumeSpan(span);
    }
    Slice GetInternalKey() const override {
      return current_ == 0 ? GetLengthPrefixedSlice(data_.key())
                           : deletes_.internal_key();
    }
    Slice GetValue() const override {
      if (current_ == 1) return Slice();
      Slice key = GetLengthPrefixedSlice(data_.key());
      return GetLengthPrefixedSlice(key.data() + key.size());
    }
    bool IsKeyPinned() const override { return current_ == 0; }
    Status VerifyCurrentEntry(size_t protection) const override {
      if (!deletes_.status().ok()) return deletes_.status();
      return current_ == 0
                 ? MemTable::VerifyEntryChecksum(data_.key(), protection)
                 : Status::OK();
    }
    Status status() const { return deletes_.status(); }
    bool synthetic() const { return current_ == 1; }
    size_t protection() const { return deletes_.protection(); }
    void SeekToFirst() override {
      reverse_ = false;
      data_.SeekToFirst();
      deletes_.SeekToFirst();
      Choose();
    }
    void SeekToLast() override {
      reverse_ = true;
      data_.SeekToLast();
      deletes_.SeekToLast();
      Choose();
    }
    void Seek(const Slice& key, const char* encoded) override {
      reverse_ = false;
      data_.Seek(key, encoded);
      deletes_.Seek(encoded ? GetLengthPrefixedSlice(encoded) : key);
      Choose();
    }
    void SeekForPrev(const Slice& key, const char* encoded) override {
      reverse_ = true;
      data_.SeekForPrev(key, encoded);
      deletes_.SeekForPrev(encoded ? GetLengthPrefixedSlice(encoded) : key);
      Choose();
    }
    void RandomSeek() override {
      reverse_ = false;
      data_.RandomSeek();
      if (data_.Valid())
        deletes_.Seek(GetLengthPrefixedSlice(data_.key()));
      else {
        deletes_.RandomSeek();
        if (deletes_.Valid()) data_.Seek(deletes_.internal_key(), nullptr);
      }
      Choose();
    }
    void Next() override { Advance(false); }
    void Prev() override { Advance(true); }

   private:
    void Choose() {
      if (!deletes_.status().ok())
        current_ = -1;
      else if (!data_.Valid())
        current_ = deletes_.Valid() ? 1 : -1;
      else if (!deletes_.Valid())
        current_ = 0;
      else {
        const int compare = rep_->cmp_(data_.key(), deletes_.internal_key());
        current_ = (reverse_ ? compare > 0 : compare < 0) ? 0 : 1;
      }
    }
    void Advance(bool reverse) {
      assert(Valid());
      if (reverse != reverse_) {
        std::string target = GetInternalKey().ToString();
        if (reverse)
          SeekForPrev(target, nullptr);
        else
          Seek(target, nullptr);
      }
      if (current_ == 0) {
        if (reverse)
          data_.Prev();
        else
          data_.Next();
      } else {
        if (reverse)
          deletes_.Prev();
        else
          deletes_.Next();
      }
      Choose();
    }
    const DeltaCuRep* rep_;
    DataIter data_;
    DeleteCursor deletes_;
    int current_ = -1;
    bool reverse_ = false;
  };

  Iterator* GetDataIterator(Arena* arena = nullptr) override {
    void* memory = arena ? arena->AllocateAligned(sizeof(DataIter))
                         : operator new(sizeof(DataIter));
    return new (memory) DataIter(this);
  }
  bool GetConsumeRuns(std::vector<ConsumeRun>* runs) const override {
    runs->clear();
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
        consume_count_.load(std::memory_order_relaxed) == 0)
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
        consume_count_.load(std::memory_order_relaxed) == 0)
      return Status::OK();
    const auto* state = LookupConsumeCu(key);
    const DeltaCuConsumeIndex* root =
        state ? state->consume.load(std::memory_order_acquire) : nullptr;
    return root ? root->LatestHistory(key, after, through, sequence, found)
                : Status::OK();
  }
  bool SupportsDirectConsume() const override { return true; }
  bool IsConsumeOnly() const override {
    return consume_count_.load(std::memory_order_relaxed) != 0 &&
           data_count_.load(std::memory_order_relaxed) == 0;
  }

  bool Contains(const char* key) const override {
    Iter i(this);
    i.Seek(Slice(), key);
    return i.Valid() && cmp_(i.key(), key) == 0;
  }
  void Get(const LookupKey& key, void* arg,
           bool (*callback)(void*, const char*), Status* error) override {
    const Slice user = key.user_key();
    assert(user.size() == 28);
    std::vector<DeltaCuConsumeIndex::Span> history;
    size_t protection = 0;
    CuList::Iterator cu(&cus_);
    cu.Seek(user.data());
    if (cu.Valid() && !memcmp(cu.key(), user.data(), 16)) {
      auto* root = reinterpret_cast<const Cu*>(cu.key())
                       ->consume.load(std::memory_order_acquire);
      if (root) {
        auto status = root->SnapshotHistory(
            user, GetInternalKeySeqno(key.internal_key()), &history);
        if (!status.ok()) {
          *error = status;
          return;
        }
        protection = root->protection_bytes();
      }
    }
    DataIter data(this);
    data.Seek(key.internal_key(), key.memtable_key().data());
    char deletion[46];
    deletion[0] = 36;
    deletion[37] = 0;
    memcpy(deletion + 1, user.data(), 28);
    size_t next = 0;
    bool rendered = false;
    for (;;) {
      const bool have_data =
          data.Valid() && !memcmp(UserKey(data.key()).data(), user.data(), 28);
      if (next < history.size() && !rendered) {
        EncodeFixed64(deletion + 29,
                      PackSequenceAndType(history[next].sequence, kTypeDeletion));
        rendered = true;
      }
      if (!have_data && next == history.size()) return;
      if (next < history.size() &&
          (!have_data || cmp_(deletion, data.key()) < 0)) {
        if (protection) {
          const uint64_t checksum = ProtectionInfo64()
              .ProtectKVO(user, Slice(), kTypeDeletion)
              .ProtectS(history[next].sequence).GetVal();
          for (size_t n = 0; n < protection; ++n)
            deletion[38 + n] = char(checksum >> (8 * n));
        }
        if (!callback(arg, deletion)) return;
        ++next;
        rendered = false;
      } else {
        if (!callback(arg, data.key())) return;
        data.Next();
      }
    }
  }
  Iterator* GetIterator(Arena* arena) override {
    void* memory = arena ? arena->AllocateAligned(sizeof(Iter))
                         : operator new(sizeof(Iter));
    return new (memory) Iter(this);
  }
  void UniqueRandomSample(uint64_t, uint64_t target,
                          std::unordered_set<const char*>* entries) override {
    entries->clear();
    std::unordered_set<std::string> synthetic_keys;
    Iter i(this);
    for (uint64_t n = 0; n < target * 5 && entries->size() < target; ++n) {
      i.RandomSeek();
      if (i.Valid()) {
        const char* entry = i.key();
        if (i.synthetic()) {
          if (!synthetic_keys.insert(GetLengthPrefixedSlice(entry).ToString())
                   .second)
            continue;
          const size_t bytes = 38 + i.protection();
          char* copy = allocator_->Allocate(bytes);
          memcpy(copy, entry, bytes);
          entry = copy;
        }
        entries->insert(entry);
      }
    }
  }

 private:
  // AllVersions scans a CU in key order, so consecutive consume lookups on a
  // memtable almost always address the same CU. Keep this cache per caller
  // thread: readers may scan different CUs concurrently and the cached object
  // remains valid for the lifetime of its source memtable.
  const Cu* LookupConsumeCu(const Slice& key) const {
    struct Cache {
      const DeltaCuRep* rep = nullptr;
      const Cu* cu = nullptr;
    };
    thread_local Cache cache;
    if (cache.rep == this && cache.cu != nullptr &&
        memcmp(cache.cu->prefix, key.data(), 16) == 0) {
      return cache.cu;
    }
    CuList::Iterator iter(&cus_);
    iter.Seek(key.data());
    const Cu* result = nullptr;
    if (iter.Valid() && memcmp(iter.key(), key.data(), 16) == 0) {
      result = reinterpret_cast<const Cu*>(iter.key());
    }
    cache.rep = this;
    cache.cu = result;
    return result;
  }

  Cu* FindCu(const char* key) {
    Cu* cu = last_cu_.load(std::memory_order_acquire);
    if (cu && memcmp(cu->prefix, key, 16) == 0) return cu;
    CuList::Iterator i(&cus_);
    i.Seek(key);
    if (i.Valid() && memcmp(i.key(), key, 16) == 0) {
      cu = const_cast<Cu*>(reinterpret_cast<const Cu*>(i.key()));
    } else {
      std::lock_guard<SpinMutex> lock(cu_creation_);
      i.Seek(key);
      if (i.Valid() && memcmp(i.key(), key, 16) == 0) {
        cu = const_cast<Cu*>(reinterpret_cast<const Cu*>(i.key()));
      } else {
        cu = new (cus_.AllocateKey(sizeof(Cu))) Cu;
        memcpy(cu->prefix, key, 16);
        bool inserted = cus_.InsertConcurrently(reinterpret_cast<char*>(cu));
        assert(inserted);
        (void)inserted;
      }
    }
    last_cu_.store(cu, std::memory_order_release);
    return cu;
  }
  bool DataContainsInline(const Cu* cu, const char* entry) const {
    uint8_t index = cu->inline_head.load(std::memory_order_acquire);
    while (index != kNoInlineEntry) {
      const auto& node = cu->inline_entries[index];
      const char* current = node.entry.load(std::memory_order_relaxed);
      const int order = cmp_(current, entry);
      if (order == 0) return true;
      if (order > 0) return false;
      index = node.next.load(std::memory_order_acquire);
    }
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
    if (!overflow) return false;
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
    p->complex.store(list, std::memory_order_release);
  }
  const KeyComparator& cmp_;
  CuList cus_;
  SpinMutex cu_creation_;
  std::atomic<Cu*> last_cu_{nullptr};
  std::atomic<uint64_t> data_count_{0};
  std::atomic<uint64_t> consume_count_{0};
};
}  // namespace

MemTableRep* DeltaCuMemTableFactory::CreateMemTableRep(
    const MemTableRep::KeyComparator& cmp, Allocator* allocator,
    const SliceTransform*, Logger*) {
  return new DeltaCuRep(cmp, allocator);
}
Status DeltaCuMemTableFactory::ValidateOptions(
    const DBOptions&, const ColumnFamilyOptions& cf) const {
  if (cf.comparator != BytewiseComparator() || cf.inplace_update_support)
    return Status::InvalidArgument(
        "Delta CU requires bytewise keys and immutable entries");
  return Status::OK();
}
}  // namespace ROCKSDB_NAMESPACE

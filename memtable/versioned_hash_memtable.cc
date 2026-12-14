// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
// This source code is licensed under both the GPLv2 (found in the
// COPYING file in the root directory) and Apache 2.0 License
// (found in the LICENSE.Apache file in the root directory).

#include "rocksdb/versioned_hash_memtable.h"

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <cstring>
#include <new>
#include <vector>

#include "db/dbformat.h"
#include "db/memtable.h"
#include "memory/arena.h"
#include "port/port.h"
#include "rocksdb/options.h"
#include "util/hash.h"

namespace ROCKSDB_NAMESPACE {
namespace versioned_hash {

// A single most-significant-digit partition followed by a comparison
// sort within each bin. Only the ordered iterator pays for this index.
inline uint64_t SecondWord(const Slice& s) {
  uint64_t word = 0;
  if (s.size() > 8) {
    std::memcpy(&word, s.data() + 8, std::min<size_t>(8, s.size() - 8));
  }
  if (port::kLittleEndian) word = __builtin_bswap64(word);
  return word;
}

// A common first word can include zero padding for short keys. A shorter
// key's next word is then zero, which cannot put it after a matching longer
// prefix. Resolve every tie with the original internal key comparator.
template <class Head, class User, class Less>
void Sort(std::vector<Head>& v, User user, Less less) {
  if (v.size() < 2048) {
    std::sort(v.begin(), v.end(), less);
    return;
  }
  uint64_t diff = 0;
  for (const auto& h : v) diff |= h.prefix ^ v[0].prefix;
  if (!diff) {
    for (auto& h : v) h.prefix = SecondWord(user(h));
    for (const auto& h : v) diff |= h.prefix ^ v[0].prefix;
  }
  if (!diff) {
    std::sort(v.begin(), v.end(), less);
    return;
  }
  unsigned bits = 7;
  while (bits < 12 && (v.size() >> bits) > 24) ++bits;
  // All words agree above the most significant differing bit. Only
  // contiguous bits below that boundary are used for partitioning.
  unsigned shift = 0;
  while ((diff >> bits) != 0) {
    ++shift;
    diff >>= 1;
  }
  const size_t bins = size_t{1} << bits;
  const auto bin = [&](const Head& h) {
    return static_cast<size_t>((h.prefix >> shift) & (bins - 1));
  };
  struct Region {
    size_t next = 0, end = 0;
  };
  std::vector<Region> ranges(bins);
  for (const auto& h : v) ++ranges[bin(h)].end;
  size_t offset = 0;
  for (auto& r : ranges) {
    r.next = offset;
    offset += r.end;
    r.end = offset;
  }
  // Within each bin, [begin, next) has already been placed. A swap
  // fills one unplaced slot in the destination even across a cycle.
  size_t begin = 0;
  for (size_t i = 0; i < bins; ++i) {
    auto& r = ranges[i];
    while (r.next != r.end) {
      const size_t j = bin(v[r.next]);
      if (j == i) {
        ++r.next;
      } else {
        std::swap(v[r.next], v[ranges[j].next++]);
      }
    }
    std::sort(v.begin() + begin, v.begin() + r.end, less);
    begin = r.end;
  }
}

class Rep final : public MemTableRep {
  struct Revision {
    std::atomic<Revision*> older{nullptr};
    // Only heads participate in the bucket's collision chain. Keep old
    // links valid for readers that acquired a head before replacement.
    std::atomic<Revision*> next_key{nullptr};
    const char* data() const { return reinterpret_cast<const char*>(this + 1); }
  };

  using Bucket = std::atomic<Revision*>;
  const KeyComparator& cmp_;
  const size_t buckets_;
  Bucket* const heads_;
  std::atomic<bool> read_only_{false};
  std::atomic<size_t> distinct_{0}, count_{0};

  // Valid memtable keys carry a varint length and an eight-byte tag.
  static Slice User(const char* p) {
    const auto n = static_cast<unsigned char>(*p);
    return n < 128 ? Slice(p + 1, n - 8)
                   : ExtractUserKey(GetLengthPrefixedSlice(p));
  }
  // CompareKeySeq, used by MemTable::KeyComparator, ignores the type
  // byte. The full user keys have already compared equal.
  static uint64_t Sequence(const Revision* p) {
    const Slice internal = GetLengthPrefixedSlice(p->data());
    return GetInternalKeySeqno(internal);
  }
  Bucket& Index(const Slice& key) const {
    return heads_[GetSliceHash64(key) & (buckets_ - 1)];
  }
  Revision* SeekVersion(const Slice& internal) const {
    const Slice user = ExtractUserKey(internal);
    for (auto* p = Index(user).load(std::memory_order_acquire); p;
         p = p->next_key.load(std::memory_order_acquire)) {
      if (User(p->data()) != user) continue;
      const uint64_t seq = GetInternalKeySeqno(internal);
      while (p && Sequence(p) > seq) {
        p = p->older.load(std::memory_order_acquire);
      }
      return p;
    }
    return nullptr;
  }

  // A sort key may have ties for a short key, embedded zeroes or a shared
  // prefix. Resolve every tie with the internal comparator. No fingerprint
  // comparison establishes equality.
  struct Head {
    uint64_t prefix;
    Revision* row;
    explicit Head(Revision* p) : prefix(0), row(p) {
      const auto key = User(p->data());
      std::memcpy(&prefix, key.data(), std::min(sizeof(prefix), key.size()));
      if (port::kLittleEndian) prefix = __builtin_bswap64(prefix);
    }
  };

  // The ordinary ordered iterator retains a point-in-time array of
  // revision pointers. Once MarkReadOnly has excluded all later inserts,
  // a forward walk can emit the stable chains as it visits each head.
  class Cursor final : public MemTableRep::Iterator {
    const KeyComparator& cmp_;
    std::vector<Head> heads_;
    std::vector<const char*> rows_;
    Revision* current_ = nullptr;
    size_t pos_ = 0;
    size_t count_ = 0;

    // A reverse step needs a predecessor. Preserve the exact current
    // revision (even a sequence-number tie) during this one-way switch.
    void Materialize() {
      if (heads_.empty()) return;
      rows_.reserve(count_);
      size_t saved = 0;
      for (const auto& h : heads_) {
        for (auto* p = h.row; p; p = p->older.load(std::memory_order_acquire)) {
          if (p == current_) saved = rows_.size();
          rows_.push_back(p->data());
        }
      }
      pos_ = current_ ? saved : rows_.size();
      current_ = nullptr;
      std::vector<Head>().swap(heads_);
    }

   public:
    explicit Cursor(const Rep& rep) : cmp_(rep.cmp_) {
      const bool frozen = rep.read_only_.load(std::memory_order_acquire);
      heads_.reserve(rep.distinct_.load(std::memory_order_relaxed));
      for (size_t i = 0; i < rep.buckets_; ++i) {
        auto* g = rep.heads_[i].load(std::memory_order_acquire);
        for (; g; g = g->next_key.load(std::memory_order_acquire)) {
          heads_.emplace_back(g);
        }
      }
      Sort(
          heads_, [](const Head& h) { return User(h.row->data()); },
          [this](Head a, Head b) {
            if (a.prefix != b.prefix) return a.prefix < b.prefix;
            return cmp_(a.row->data(), b.row->data()) < 0;
          });
      count_ = rep.count_.load(std::memory_order_relaxed);
      // A writer may publish new revisions during a mutable traversal.
      // Capture the row pointers now, as in the general iterator.
      if (!frozen) Materialize();
    }
    bool Valid() const override {
      return current_ != nullptr || pos_ < rows_.size();
    }
    const char* key() const override {
      return current_ ? current_->data() : rows_[pos_];
    }
    void Next() override {
      if (!current_) {
        ++pos_;
        return;
      }
      current_ = current_->older.load(std::memory_order_relaxed);
      if (!current_ && ++pos_ < heads_.size()) {
        current_ = heads_[pos_].row;
        // Sorted heads refer to unrelated arena addresses. Only request
        // the next cache line when advancing to a distinct key.
        constexpr size_t kLookahead = 8;
        if (pos_ + kLookahead < heads_.size()) {
          PREFETCH(heads_[pos_ + kLookahead].row, 0, 1);
        }
      }
    }
    void Prev() override {
      Materialize();
      pos_ = pos_ ? pos_ - 1 : rows_.size();
    }
    void SeekToFirst() override {
      pos_ = 0;
      if (!heads_.empty()) current_ = heads_.front().row;
    }
    void SeekToLast() override {
      Materialize();
      pos_ = rows_.empty() ? 0 : rows_.size() - 1;
    }
    void Seek(const Slice& internal, const char*) override {
      Materialize();
      auto it = std::lower_bound(
          rows_.begin(), rows_.end(), internal,
          [this](const char* a, const Slice& b) { return cmp_(a, b) < 0; });
      pos_ = static_cast<size_t>(it - rows_.begin());
    }
    void SeekForPrev(const Slice& internal, const char* encoded) override {
      Seek(internal, encoded);
      if (!Valid() || cmp_(key(), internal) > 0) Prev();
    }
  };

 public:
  Rep(const KeyComparator& cmp, Allocator* arena, size_t buckets)
      : MemTableRep(arena),
        cmp_(cmp),
        buckets_(buckets),
        heads_(reinterpret_cast<Bucket*>(
            arena->AllocateAligned(buckets * sizeof(Bucket)))) {
    for (size_t i = 0; i < buckets_; ++i) new (heads_ + i) Bucket(nullptr);
  }
  void MarkReadOnly() override {
    read_only_.store(true, std::memory_order_release);
  }
  KeyHandle Allocate(size_t len, char** data) override {
    auto* p =
        new (allocator_->AllocateAligned(sizeof(Revision) + len)) Revision();
    *data = reinterpret_cast<char*>(p + 1);
    return p;
  }
  void Insert(KeyHandle h) override {
    // Publish exactly one initially unreachable row. The bucket links
    // enumerate distinct keys. The older links enumerate a single key.
    auto* row = static_cast<Revision*>(h);
    const auto user = User(row->data());
    auto& bucket = Index(user);
    auto* first = bucket.load(std::memory_order_relaxed);
    count_.store(count_.load(std::memory_order_relaxed) + 1,
                 std::memory_order_relaxed);
    auto* link = &bucket;
    for (auto* head = first; head;
         head = link->load(std::memory_order_relaxed)) {
      if (User(head->data()) != user) {
        link = &head->next_key;
        continue;
      }
      // The latest version inherits the old head's successor. Older
      // revisions inserted during replay never enter the bucket chain.
      auto* cur = head;
      const auto seq = Sequence(row);
      while (cur && Sequence(cur) > seq) {
        link = &cur->older;
        cur = link->load(std::memory_order_relaxed);
      }
      if (cur == head) {
        row->next_key.store(head->next_key.load(std::memory_order_relaxed),
                            std::memory_order_relaxed);
      }
      row->older.store(cur, std::memory_order_relaxed);
      link->store(row, std::memory_order_release);
      return;
    }
    distinct_.store(distinct_.load(std::memory_order_relaxed) + 1,
                    std::memory_order_relaxed);
    row->next_key.store(first, std::memory_order_relaxed);
    bucket.store(row, std::memory_order_release);
  }
  bool Contains(const char* key) const override {
    auto* p = SeekVersion(GetLengthPrefixedSlice(key));
    return p && cmp_(p->data(), key) == 0;
  }
  void Get(const LookupKey& key, void* args,
           bool (*callback)(void*, const char*)) override {
    auto* p = SeekVersion(key.internal_key());
    while (p && callback(args, p->data())) {
      p = p->older.load(std::memory_order_acquire);
    }
  }
  size_t ApproximateMemoryUsage() override { return 0; }  // Charged to arena.
  Iterator* GetIterator(Arena* arena = nullptr) override {
    if (!arena) return new Cursor(*this);
    return new (arena->AllocateAligned(sizeof(Cursor))) Cursor(*this);
  }
};

class Factory final : public MemTableRepFactory {
  const size_t buckets_;

 public:
  using MemTableRepFactory::CreateMemTableRep;
  explicit Factory(size_t n) : buckets_(n) {}
  const char* Name() const override { return "VersionedHashMemTable"; }
  Status ValidateOptions(const DBOptions& db,
                         const ColumnFamilyOptions& cf) const override {
    if (cf.comparator != BytewiseComparator()) {
      return Status::InvalidArgument(
          "VersionedHashMemTable requires BytewiseComparator");
    }
    if (db.allow_concurrent_memtable_write || db.unordered_write ||
        cf.inplace_update_support) {
      return Status::InvalidArgument(
          "VersionedHashMemTable requires ordered serial insertion without "
          "in-place updates");
    }
    if (!buckets_ || (buckets_ & (buckets_ - 1)) ||
        buckets_ > (size_t{1} << 26)) {
      return Status::InvalidArgument(
          "VersionedHashMemTable bucket count must be a power of two from 1 to "
          "2^26");
    }
    if (buckets_ * sizeof(std::atomic<void*>) >= cf.write_buffer_size) {
      return Status::InvalidArgument(
          "VersionedHashMemTable bucket array exhausts write buffer");
    }
    return Status::OK();
  }
  MemTableRep* CreateMemTableRep(const MemTableRep::KeyComparator& cmp,
                                 Allocator* a, const SliceTransform*,
                                 Logger*) override {
    return new Rep(cmp, a, buckets_);
  }
};

}  // namespace versioned_hash

std::shared_ptr<MemTableRepFactory> NewVersionedHashMemTableFactory(
    size_t buckets) {
  return std::make_shared<versioned_hash::Factory>(buckets);
}

}  // namespace ROCKSDB_NAMESPACE

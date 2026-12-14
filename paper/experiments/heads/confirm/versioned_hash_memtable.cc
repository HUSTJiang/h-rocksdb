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
    const char* data() const { return reinterpret_cast<const char*>(this + 1); }
  };

  struct Group {
    Group(Revision* r, Group* n) : first(r), next(n) {}
    std::atomic<Revision*> first;
    Group* const next;
  };

  using Bucket = std::atomic<Group*>;
  const KeyComparator& cmp_;
  const size_t buckets_;
  Bucket* const heads_;
  std::atomic<size_t> distinct_{0}, count_{0};

  // Valid memtable keys carry a varint length and an eight-byte tag.
  static Slice User(const char* p) {
    const auto n = static_cast<unsigned char>(*p);
    return n < 128 ? Slice(p + 1, n - 8)
                   : ExtractUserKey(GetLengthPrefixedSlice(p));
  }
  Bucket& Index(const Slice& key) const {
    return heads_[GetSliceHash64(key) & (buckets_ - 1)];
  }
  Revision* SeekVersion(const Slice& internal) const {
    const Slice user = ExtractUserKey(internal);
    for (auto* g = Index(user).load(std::memory_order_acquire); g;
         g = g->next) {
      auto* p = g->first.load(std::memory_order_acquire);
      if (User(p->data()) != user) continue;
      while (p && cmp_(p->data(), internal) < 0) {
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

  class Cursor final : public MemTableRep::Iterator {
    const KeyComparator& cmp_;
    std::vector<const char*> rows_;
    size_t pos_ = 0;

   public:
    explicit Cursor(const Rep& rep) : cmp_(rep.cmp_) {
      // A flush sees a frozen table. A reader can also construct a cursor
      // while new writes arrive. The counters are reserve hints only.
      std::vector<Head> heads;
      heads.reserve(rep.distinct_.load(std::memory_order_relaxed));
      for (size_t i = 0; i < rep.buckets_; ++i) {
        auto* g = rep.heads_[i].load(std::memory_order_acquire);
        for (; g; g = g->next) {
          heads.emplace_back(g->first.load(std::memory_order_acquire));
        }
      }
      Sort(
          heads, [](const Head& h) { return User(h.row->data()); },
          [this](Head a, Head b) {
            if (a.prefix != b.prefix) return a.prefix < b.prefix;
            return cmp_(a.row->data(), b.row->data()) < 0;
          });
      rows_.reserve(rep.count_.load(std::memory_order_relaxed));
      for (auto h : heads) {
        for (auto* p = h.row; p; p = p->older.load(std::memory_order_acquire)) {
          rows_.push_back(p->data());
        }
      }
      pos_ = rows_.size();
    }
    bool Valid() const override { return pos_ < rows_.size(); }
    const char* key() const override { return rows_[pos_]; }
    void Next() override { ++pos_; }
    void Prev() override { pos_ = pos_ ? pos_ - 1 : rows_.size(); }
    void SeekToFirst() override { pos_ = 0; }
    void SeekToLast() override { pos_ = rows_.empty() ? 0 : rows_.size() - 1; }
    void Seek(const Slice& internal, const char*) override {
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
  KeyHandle Allocate(size_t len, char** data) override {
    auto* p =
        new (allocator_->AllocateAligned(sizeof(Revision) + len)) Revision();
    *data = reinterpret_cast<char*>(p + 1);
    return p;
  }
  void Insert(KeyHandle h) override {
    // One writer owns the bucket chains. Publish a fully initialized
    // revision or group once. Readers hold the arena alive and acquire
    // each mutable link before they inspect the record it names.
    auto* row = static_cast<Revision*>(h);
    const auto user = User(row->data());
    auto& bucket = Index(user);
    auto* first = bucket.load(std::memory_order_relaxed);
    count_.store(count_.load(std::memory_order_relaxed) + 1,
                 std::memory_order_relaxed);
    for (auto* g = first; g; g = g->next) {
      auto* link = &g->first;
      auto* cur = link->load(std::memory_order_relaxed);
      if (User(cur->data()) != user) continue;
      // Normal serial writes prepend. Replay can supply an older version.
      while (cur && cmp_(cur->data(), row->data()) < 0) {
        link = &cur->older;
        cur = link->load(std::memory_order_relaxed);
      }
      row->older.store(cur, std::memory_order_relaxed);
      link->store(row, std::memory_order_release);
      return;
    }
    auto* g =
        new (allocator_->AllocateAligned(sizeof(Group))) Group(row, first);
    distinct_.store(distinct_.load(std::memory_order_relaxed) + 1,
                    std::memory_order_relaxed);
    bucket.store(g, std::memory_order_release);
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

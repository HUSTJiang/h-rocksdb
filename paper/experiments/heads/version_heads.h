#pragma once
// Experimental MemTableRep for byte-exact keys, one inserter and many readers.
// A bucket links distinct keys. Each key links its own revisions, in internal
// order. The arena owns both lists until the last memtable reference expires.
#include <algorithm>
#include <atomic>
#include <cstdint>
#include <cstring>
#include <new>
#include <vector>
#include "db/dbformat.h"
#include "db/memtable.h"
#include "memory/arena.h"
#include "rocksdb/memtablerep.h"
#include "rocksdb/options.h"
#include "util/hash.h"

namespace ROCKSDB_NAMESPACE {
namespace version_heads {

class Rep final : public MemTableRep {
  struct Revision {
    std::atomic<Revision*> older{nullptr};
    const char* data() const {
      return reinterpret_cast<const char*>(this + 1);
    }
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
    for (auto* g = Index(user).load(std::memory_order_acquire); g; g = g->next) {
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
      std::vector<Head> heads;
      heads.reserve(rep.distinct_.load(std::memory_order_relaxed));
      for (size_t i = 0; i < rep.buckets_; ++i) {
        auto* g = rep.heads_[i].load(std::memory_order_acquire);
        for (; g; g = g->next) {
          heads.emplace_back(g->first.load(std::memory_order_acquire));
        }
      }
      std::sort(heads.begin(), heads.end(), [this](Head a, Head b) {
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
      auto it = std::lower_bound(rows_.begin(), rows_.end(), internal,
        [this](const char* a, const Slice& b) { return cmp_(a,b) < 0; });
      pos_ = static_cast<size_t>(it - rows_.begin());
    }
    void SeekForPrev(const Slice& internal, const char* encoded) override {
      Seek(internal, encoded);
      if (!Valid() || cmp_(key(), internal) > 0) Prev();
    }
  };

 public:
  Rep(const KeyComparator& cmp, Allocator* arena, size_t buckets)
      : MemTableRep(arena), cmp_(cmp), buckets_(buckets),
        heads_(reinterpret_cast<Bucket*>(
            arena->AllocateAligned(buckets * sizeof(Bucket)))) {
    for (size_t i = 0; i < buckets_; ++i) new (heads_ + i) Bucket(nullptr);
  }
  KeyHandle Allocate(size_t len, char** data) override {
    auto* p = new (allocator_->AllocateAligned(sizeof(Revision) + len)) Revision();
    *data = reinterpret_cast<char*>(p + 1);
    return p;
  }
  void Insert(KeyHandle h) override {
    auto* row = static_cast<Revision*>(h);
    const auto user = User(row->data());
    auto& bucket = Index(user);
    auto* first = bucket.load(std::memory_order_relaxed);
    count_.store(count_.load(std::memory_order_relaxed) + 1, std::memory_order_relaxed);
    for (auto* g = first; g; g = g->next) {
      auto* link = &g->first;
      auto* cur = link->load(std::memory_order_relaxed);
      if (User(cur->data()) != user) continue;
      // Normal serial writes prepend. Replay can supply an older version.
      while (cur && cmp_(cur->data(), row->data()) < 0) {
        link = &cur->older;
        cur = link->load(std::memory_order_relaxed);
      }
      row->older.store(cur,std::memory_order_relaxed);
      link->store(row,std::memory_order_release);
      return;
    }
    auto* g = new (allocator_->AllocateAligned(sizeof(Group))) Group(row, first);
    distinct_.store(distinct_.load(std::memory_order_relaxed) + 1, std::memory_order_relaxed);
    bucket.store(g,std::memory_order_release);
  }
  bool Contains(const char* key) const override {
    auto* p = SeekVersion(GetLengthPrefixedSlice(key));
    return p && cmp_(p->data(), key) == 0;
  }
  void Get(const LookupKey& key, void* args, bool (*callback)(void*,const char*)) override {
    auto* p = SeekVersion(key.internal_key());
    while (p && callback(args,p->data())) {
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
  const char* Name() const override { return "VersionHeadsFactory"; }
  Status ValidateOptions(const DBOptions& db, const ColumnFamilyOptions& cf) const override {
    if (cf.comparator != BytewiseComparator() || db.allow_concurrent_memtable_write ||
        db.unordered_write || !buckets_ || (buckets_ & (buckets_ - 1)) ||
        buckets_ > (size_t{1} << 26)) {
      return Status::InvalidArgument("Version heads require bytewise keys, ordered serial "
                                     "insertion and a power-of-two bucket count");
    }
    return Status::OK();
  }
  MemTableRep* CreateMemTableRep(const MemTableRep::KeyComparator& cmp,
                                Allocator* a, const SliceTransform*, Logger*) override {
    return new Rep(cmp, a, buckets_);
  }
};

}  // namespace version_heads
}  // namespace ROCKSDB_NAMESPACE

// Copyright (c) 2026. Licensed under Apache 2.0 / GPLv2.
#pragma once

#include <array>
#include <limits>
#include <vector>

#include "memtable/inlineskiplist.h"
#include "rocksdb/status.h"
#include "rocksdb/types.h"
#include "util/mutexlock.h"

namespace ROCKSDB_NAMESPACE {
// One exact consumption index per CU. Each (event, sequence) owns one ordered
// unit. Sparse units keep spans; dense holey units can promote to a bitmap.
// Native Delete entries are temporary encoding/protection input, never a
// second stored tree.
class DeltaCuConsumeIndex {
 public:
  struct Span {
    std::array<char, 8> event;
    SequenceNumber sequence;
    uint32_t first, last;
    uint64_t first_checksum, last_checksum;
    // Affine spans store event-offset modulo 2^64 in event. Actual events
    // never wrap inside a span. This is private rep storage, not ConsumeSpan.
    bool affine = false;
    uint64_t EventAt(uint32_t offset) const;
    void EncodeEventAt(char* output, uint32_t offset) const;
  };
  DeltaCuConsumeIndex(Allocator* allocator, const char* cu, size_t protection,
                      SpinMutex* writer = nullptr);
  bool Add(const Slice& key, SequenceNumber sequence, const char* checksum);
  bool Contains(const Slice& key, SequenceNumber sequence) const;
  // Caller holds the CU writer. This cheap sequence envelope avoids a
  // skip-list lookup when no consume with this sequence can exist.
  bool MayContainSequence(SequenceNumber sequence) const {
    return sequence >= min_sequence_ &&
           (sequence <= max_constant_sequence_ ||
            sequence <= max_affine_sequence_);
  }
  // The CU installer already holds the supplied writer across encoding and
  // verification. These forms reuse it rather than nesting a second lock.
  bool AddLocked(const Slice& key, SequenceNumber sequence,
                 const char* checksum);
  bool ContainsLocked(const Slice& key, SequenceNumber sequence) const;
  // Caller owns the CU writer until the private span is installed. The next
  // existing run limits O(1) appends without per-row index lookups.
  bool BeginSpanLocked(const Slice& key, SequenceNumber sequence,
                       const char* checksum, Span* span, uint32_t* limit) const;
  bool AddSpanLocked(const Span& span);
  void ExtendSpan(Span* span, uint32_t last, const char* checksum) const {
    span->last = last;
    span->last_checksum = Checksum(checksum);
  }
  // Observational size split for P0/S1 attribution. Entries count covered
  // offsets; runs count stored RunSpan units; bitmap groups store no runs.
  struct Stats {
    uint64_t groups = 0;
    uint64_t entries = 0;
    uint64_t runs = 0;
    uint64_t bitmap_groups = 0;
  };
  Stats GetStats() const;
  Status Snapshot(std::vector<Span>* spans) const;
  // Background payload planning: one bounded page window, with no waiting
  // for a writer. Copy compact facts once; verify/scan payload after unlock.
  // A busy or unusually complex CU simply leaves captured=false for retry.
  Status TrySnapshotWindow(uint32_t first, uint32_t last,
                           std::vector<Span>* spans, bool* captured) const;
  // Copy only runs covering one exact event/offset, in original descending
  // sequence order. Unrelated events and runs within each sequence are skipped.
  Status SnapshotHistory(const Slice& key, SequenceNumber sequence,
                         std::vector<Span>* spans) const;
  Status LatestHistory(const Slice& key, SequenceNumber after,
                       SequenceNumber through, SequenceNumber* sequence,
                       bool* found) const;
  size_t protection_bytes() const { return protection_; }
  uint64_t NumEntries() const;

  // A proof is a bounded, rebuildable description of one exact consumption
  // unit. It is intentionally independent from the index lifetime: callers
  // may retain it only while the source generation and publish boundary stay
  // valid. The proof does not authorize physical reclamation by itself.
  struct CoverageProof {
    uint64_t entries() const { return entries_; }
    bool Matches(const Slice& cu_key, const Slice& event_key,
                 SequenceNumber seq) const;
    bool Covers(const Slice& cu_key, const Slice& event_key,
                SequenceNumber seq, uint32_t offset) const;
    bool CanApply(const Slice& cu_key, const Slice& event_key,
                  SequenceNumber seq, uint32_t offset,
                  uint64_t current_source_generation,
                  SequenceNumber reader_publish_sequence) const;

   private:
    friend class DeltaCuConsumeIndex;
    std::array<char, 16> cu_{};
    std::array<char, 8> event_{};
    SequenceNumber sequence_ = 0;
    uint32_t first_ = 0;
    uint32_t last_ = 0;
    uint64_t entries_ = 0;
    uint64_t source_generation_ = 0;
    SequenceNumber publish_sequence_ = 0;
    bool valid_ = false;
  };

  // Build only from a snapshot of exact runs. Every offset in [first,last]
  // must be covered exactly once by this event/sequence. The caller supplies
  // the immutable source generation and original publish boundary; zero is
  // rejected so an unbound proof cannot be mistaken for a barrier.
  bool BuildCoverageProof(const Slice& event, SequenceNumber sequence,
                          uint32_t first, uint32_t last,
                          uint64_t source_generation,
                          SequenceNumber publish_sequence,
                          CoverageProof* proof) const;

 private:
  struct Key {
    std::array<char, 8> event;
    SequenceNumber sequence;
    bool affine = false;
  };
  // Group identity is stored once in Key, so an internal run only needs its
  // offset bounds and endpoint checksums. Public snapshots expand it to Span.
  struct RunSpan {
    uint32_t first, last;
    uint64_t first_checksum, last_checksum;
  };
  struct Group {
    Key key;  // InlineSkipList key starts here and never changes.
    enum class Mode : uint8_t { kSpans, kBitmap };
    Mode mode = Mode::kSpans;
    uint32_t first = 0;
    uint32_t last = 0;
    uint32_t span_count = 0;
    uint32_t span_capacity = 0;
    uint32_t bitmap_base = 0;
    uint32_t bitmap_words = 0;
    uint64_t entries = 0;
    union {
      RunSpan* spans = nullptr;
      uint64_t* bitmap;
    };
  };
  struct Compare {
    using DecodedType = Slice;
    Slice decode_key(const char* p) const { return Slice(p, sizeof(Key)); }
    int operator()(const char* a, const char* b) const;
    int operator()(const char* a, const Slice& b) const {
      return (*this)(a, b.data());
    }
  };
  using Runs = InlineSkipList<Compare>;
  static uint32_t Offset(const Slice& key);
  static bool Same(const Key& a, const Key& b);
  uint64_t Checksum(const char* bytes) const;
  Status Verify(const Span& span) const;
  Group* FindGroup(const Key& key) const;
  Group* FindOrCreateGroup(const Key& key);
  bool AddToGroup(Group* group, const Span& span);
  bool AddToSpanGroup(Group* group, const Span& span);
  bool AddToBitmapGroup(Group* group, const Span& span);
  void PromoteToBitmap(Group* group);
  void DemoteBitmap(Group* group);
  bool GroupContains(const Group* group, uint32_t offset) const;
  bool CrossKindDuplicate(const Span& span) const;
  bool GroupSpanAt(const Group* group, uint32_t offset, Span* span) const;
  void AppendGroupSpans(const Group* group, std::vector<Span>* spans) const;
  Span MakeSpan(const Group* group, const RunSpan& span) const;
  void SetBitmapBit(Group* group, uint32_t offset);
  bool GetBitmapBit(const Group* group, uint32_t offset) const;
  bool BitmapRangeIntersects(const Group* group, uint32_t first,
                             uint32_t last) const;
  void SetBitmapRange(Group* group, uint32_t first, uint32_t last);
  uint64_t BitmapWidth(const Group* group) const {
    return uint64_t(group->last) - group->first + 1;
  }
  uint64_t BitmapWords(const Group* group) const {
    return (BitmapWidth(group) + 63) / 64;
  }
  const char* const cu_;
  const size_t protection_;
  Allocator* const allocator_;
  Runs runs_;
  void* insert_hint_ = nullptr;
  mutable SpinMutex own_writer_;
  SpinMutex* const writer_;
  size_t group_count_ = 0;
  uint64_t count_ = 0;
  SequenceNumber min_sequence_ = std::numeric_limits<SequenceNumber>::max();
  SequenceNumber max_constant_sequence_ = 0;
  SequenceNumber max_affine_sequence_ = 0;
  bool has_affine_ = false;
};
}  // namespace ROCKSDB_NAMESPACE

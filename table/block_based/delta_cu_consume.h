// Copyright (c) 2026. Licensed under Apache 2.0 / GPLv2.
#pragma once

#include <array>
#include <algorithm>
#include <cstddef>
#include <map>
#include <memory>
#include <string>
#include <vector>

#include "db/dbformat.h"
#include "table/block_based/cachable_entry.h"
#include "table/format.h"
#include "table/internal_iterator.h"

namespace ROCKSDB_NAMESPACE {
class Arena;
struct ReadOptions;

// Authoritative exact point deletions in one SST. One ordered stream per
// CU/event; a run shares offsets and the
// original sequence, with no fixed offset bucket boundaries. No data is deleted
// by CU membership alone. Builders are private; readers are immutable.
class DeltaCuConsume {
 public:
  DeltaCuConsume() = default;
  DeltaCuConsume(const DeltaCuConsume&) = delete;
  DeltaCuConsume& operator=(const DeltaCuConsume&) = delete;
  static constexpr const char* kProperty = "rocksdb.delta.cu.consume.v2";
  bool Add(const Slice& internal_key);
  bool AddSpan(const Slice& cu, const Slice& event, SequenceNumber sequence,
               uint32_t first, uint32_t last);
  // Private affine pages never mix constant-event groups. Offsets within
  // each intercept must be disjoint, including different sequences.
  bool AddAffineSpan(const Slice& cu, const Slice& intercept,
                     SequenceNumber sequence, uint32_t first, uint32_t last);
  void EncodeTo(std::string* output, uint64_t* affine_entries = nullptr,
                uint64_t* affine_runs = nullptr) const;
  Status DecodeFrom(const Slice& encoded);
  InternalIterator* NewIterator(const InternalKeyComparator& comparator,
                                const ReadOptions& options, Arena* arena,
                                SequenceNumber global_seqno) const;
  // Only this exact user key's history, already positioned at lookup_key.
  // No CU-wide event heap or allocation if consumption cannot match.
  InternalIterator* NewPointIterator(const Slice& lookup_key,
                                     SequenceNumber global_seqno) const;
  bool GetConsumeHistory(
      const Slice& user_key, SequenceNumber sequence,
      SequenceNumber global_seqno,
      std::vector<MemTableRep::ConsumeSpan>* spans) const;
  bool GetLatestConsumeSequence(const Slice& user_key, SequenceNumber after,
                                SequenceNumber through,
                                SequenceNumber global_seqno,
                                SequenceNumber* sequence) const;
  void LastInternalKey(char* output) const;
  void FirstInternalKey(char* output) const;
  uint64_t NumEntries() const { return count_; }
  // True only when the page contains one exact event/sequence range with no
  // holes. The page root stores this as a conservative CoverageHint bit.
  bool HasExactCoverage() const;
  // Upper bound from actual groups/runs, O(1). Logical deletion count does
  // not predict encoded size: a whole CU may be only a few runs.
  uint64_t EstimatedEncodedSize() const { return encoded_bound_; }
  size_t ApproximateMemoryUsage() const;

 private:
  friend class DeltaCuConsumeIterator;
  friend class DeltaCuConsumePointIterator;
  struct Key {
    std::array<char, 16> cu;
    std::array<char, 8> event;
    // In immutable affine groups event is the modulo-2^64 intercept.
    // Actual events are intercept + offset; encoded runs may never wrap.
    bool affine = false;
    bool operator<(const Key& other) const;
  };
  struct Range {
    uint32_t first, last;
    SequenceNumber sequence;
  };
  struct RangeSet {
    std::vector<Range> ranges;
    // Prefix envelope over range ends. It is a query accelerator, not a
    // second source of truth; ranges remains the authoritative ordered list.
    std::vector<uint32_t> prefix_max_last;
    void RebuildPrefix() {
      prefix_max_last.resize(ranges.size());
      uint32_t maximum = 0;
      for (size_t n = 0; n < ranges.size(); ++n) {
        maximum = n == 0 ? ranges[n].last : std::max(maximum, ranges[n].last);
        prefix_max_last[n] = maximum;
      }
    }
  };
  static bool DenseBitmap(const std::vector<Range>& ranges, uint32_t* first,
                          uint32_t* last, SequenceNumber* sequence);
  using Groups = std::map<Key, RangeSet>;
  Groups groups_;
  Groups::iterator last_ = groups_.end();
  uint64_t count_ = 0;
  uint64_t encoded_bound_ = 16;
  bool immutable_ = false;
  bool has_affine_ = false;
};

// Only page fences/handles remain resident in a table reader. Encoded facts
// are normal checksummed/cacheable SST blocks, loaded one page at a time.
class DeltaCuConsumePages {
 public:
  static constexpr const char* kProperty = "rocksdb.delta.cu.consume.pages.v3";
  static constexpr size_t kPageBytes = 16 * 1024;
  struct Page {
    std::array<char, 36> first, last;
    BlockHandle handle;
    uint64_t entries = 0;
    bool coverage_hint = false;
  };
  class Reader {
   public:
    virtual ~Reader() = default;
    virtual Status ReadConsumePage(
        const ReadOptions& options, const Page& page,
        CachableEntry<DeltaCuConsume>* output) const = 0;
  };
  void EncodeTo(std::string* output) const;
  Status DecodeFrom(const Slice& encoded, uint64_t file_size);
  uint64_t NumEntries() const { return count_; }
  size_t ApproximateMemoryUsage() const {
    return sizeof(*this) + pages_.capacity() * sizeof(Page) +
           partitions_.capacity() * sizeof(size_t);
  }
  const std::vector<Page>& pages() const { return pages_; }
  void AddPage(const Page& page) {
    pages_.push_back(page);
    partitions_.clear();
    count_ += page.entries;
  }
  InternalIterator* NewIterator(const Reader* reader,
                                const InternalKeyComparator& comparator,
                                const ReadOptions& options, Arena* arena,
                                SequenceNumber global_seqno,
                                const Slice* point_key = nullptr,
                                size_t page_begin = 0,
                                size_t page_end = SIZE_MAX) const;
  Status GetConsumeHistory(
      const Reader* reader, const ReadOptions& options, const Slice& user_key,
      SequenceNumber sequence, SequenceNumber global_seqno,
      std::vector<MemTableRep::ConsumeSpan>* spans, bool* found) const;
  Status GetLatestConsumeSequence(
      const Reader* reader, const ReadOptions& options, const Slice& user_key,
      SequenceNumber after, SequenceNumber through, SequenceNumber global_seqno,
      SequenceNumber* sequence, bool* found, size_t page_begin = 0,
      size_t page_end = SIZE_MAX) const;
  bool LocateCU(const Slice& cu, size_t* page_begin, size_t* page_end) const;

 private:
  std::vector<Page> pages_;
  // Rebuilt from the immutable page root; each entry starts a fixed-size
  // page group and is used only to narrow large-file CU lookups.
  std::vector<size_t> partitions_;
  uint64_t count_ = 0;
};

// Bounded, conservative ranges for groups of adjacent native data blocks.
// The anchor is the first real data-block handle in the group; a miss or an
// unsupported index layout leaves the native index iterator authoritative.
class DeltaCuDataBlockGroups {
 public:
  static constexpr const char* kProperty =
      "rocksdb.delta.cu.data.block.groups.v1";
  struct Group {
    std::array<char, 16> first_cu{};
    std::array<char, 16> last_cu{};
    BlockHandle anchor;
  };
  Status DecodeFrom(const Slice& encoded, uint64_t file_size);
  bool Locate(const Slice& cu, const Group** group) const;
  size_t ApproximateMemoryUsage() const {
    return sizeof(*this) + groups_.capacity() * sizeof(Group);
  }

 private:
  std::vector<Group> groups_;
};

// Pages are encoded at their unit budget while receiving the original sorted
// stream. Flush them through the file writer after its native compression
// workers stop; do not race a separate writer against that pipeline.
class DeltaCuConsumePagesBuilder {
 public:
  struct Buffer {
    DeltaCuConsumePages::Page page;
    std::string encoded;
  };
  bool Add(const Slice& key);
  bool AddSpan(const Slice& cu, const Slice& event, SequenceNumber sequence,
               uint32_t first, uint32_t last);
  bool AddAffineSpan(const Slice& cu, const Slice& intercept,
                     SequenceNumber sequence, uint32_t first, uint32_t last);
  // Observe native data keys while the matching Delta table is built. An
  // exact consume page remains eligible only when no unconsumed event falls
  // inside its CU/offset envelope.
  void ObserveDataKey(const Slice& user_key);
  void DisableCoverageHints() { coverage_allowed_ = false; }
  uint64_t NumEntries() const { return count_; }
  uint64_t AffineEntries() const { return affine_entries_; }
  uint64_t AffineRuns() const { return affine_runs_; }
  uint64_t EstimatedEncodedSize() const;
  void FinishPage();
  std::vector<Buffer>& buffers() { return buffers_; }
  const DeltaCuConsumePages& root() const { return root_; }
  void Installed(const DeltaCuConsumePages::Page& page) { root_.AddPage(page); }

 private:
  DeltaCuConsumePages root_;
  std::unique_ptr<DeltaCuConsume> current_;
  std::array<char, 36> first_;
  std::vector<Buffer> buffers_;
  bool current_coverage_valid_ = true;
  bool current_affine_ = false;
  bool coverage_allowed_ = true;
  uint64_t count_ = 0, buffered_bytes_ = 0;
  uint64_t affine_entries_ = 0, affine_runs_ = 0;
};

// Distinct magic makes unaware readers reject rather than ignore deletions.
constexpr uint64_t kDeltaCuConsumeTableMagicNumber = 0x4355436f6e737533ull;
}  // namespace ROCKSDB_NAMESPACE

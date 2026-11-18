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
  template <bool Immutable>
  friend class DeltaCuConsumeIterator;
  friend class DeltaCuConsumePointIterator;
  struct Key {
    std::array<char, 16> cu;
    std::array<char, 8> event;
    // In immutable affine groups event is the modulo-2^64 intercept.
    // Actual events are intercept + offset; encoded runs may never wrap.
    bool affine = false;
    // Empty Put events retain their key/sequence and never grant consumption.
    bool empty_value = false;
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
  using ReadGroups = std::vector<std::pair<Key, RangeSet>>;
  const RangeSet* FindRanges(const Key& key) const;
  Groups groups_;
  // Builders need insertion; immutable cached pages need only binary search
  // and ordered traversal. No tree nodes survive decoding into this array.
  ReadGroups read_groups_;
  Groups::iterator last_ = groups_.end();
  uint64_t count_ = 0;
  uint64_t encoded_bound_ = 16;
  bool immutable_ = false;
  bool has_affine_ = false;
  bool has_empty_values_ = false;
};

struct DeltaCuPage {
  std::array<char, 36> first, last;
  BlockHandle handle;
  uint64_t entries = 0;
  bool coverage_hint = false;
};

// Both DATA block metadata and consume-page metadata use the same bounded
// directory nodes. Branch ranges count physical pages, not logical deletes.
// The two channels keep their natural boundaries; no span alignment/expansion.
class DeltaCuDirectoryNode {
 public:
  static constexpr size_t kFanout = 128;
  struct Child {
    std::array<char, 36> first, last;
    BlockHandle handle;
    uint64_t begin = 0, count = 0, entries = 0;
  };
  bool consumption = true;
  uint32_t height = 0;
  uint64_t entries = 0;
  std::vector<DeltaCuPage> pages;
  std::vector<Child> children;
  uint64_t NumPages() const;
  const std::array<char, 36>& First() const;
  const std::array<char, 36>& Last() const;
  void EncodeTo(std::string* output) const;
  Status DecodeFrom(const Slice& encoded, uint64_t file_size);
  size_t ApproximateMemoryUsage() const;
};

// Only a bounded root remains resident in new table readers. Directory nodes
// and encoded facts are checksummed/cacheable blocks. Legacy flat roots still
// read directly without rebuilding another directory.
class DeltaCuConsumePages {
 public:
  static constexpr const char* kProperty = "rocksdb.delta.cu.consume.pages.v3";
  static constexpr size_t kPageBytes = 16 * 1024;
  using Page = DeltaCuPage;
  struct Lookup {
    CachableEntry<DeltaCuDirectoryNode> leaf;
    uint64_t begin = 0;
  };
  class Reader {
   public:
    virtual ~Reader() = default;
    virtual Status ReadConsumePage(
        const ReadOptions& options, const Page& page,
        CachableEntry<DeltaCuConsume>* output) const = 0;
    virtual Status ReadDirectoryNode(
        const ReadOptions&, const BlockHandle&,
        CachableEntry<DeltaCuDirectoryNode>*) const {
      return Status::NotSupported("Delta CU directory reader");
    }
  };
  void EncodeTo(std::string* output) const;
  Status DecodeFrom(const Slice& encoded, uint64_t file_size);
  uint64_t NumEntries() const { return count_; }
  size_t NumPages() const { return static_cast<size_t>(root_.NumPages()); }
  void SetRoot(DeltaCuDirectoryNode&& root) {
    count_ = root.entries;
    root_ = std::move(root);
  }
  size_t ApproximateMemoryUsage() const {
    return sizeof(*this) + root_.ApproximateMemoryUsage() - sizeof(root_);
  }
  const std::vector<Page>& pages() const { return root_.pages; }
  void AddPage(const Page& page) {
    root_.pages.push_back(page);
    root_.entries += page.entries;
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
  Status GetPage(const Reader* reader, const ReadOptions& options, size_t index,
                 Lookup* lookup, const Page** page) const;
  // upper=false searches last fences >= key; upper=true searches first
  // fences > key. Each level visits one node, independently of history size.
  Status FindBound(const Reader* reader, const ReadOptions& options,
                   const Slice& key, bool upper, bool user_key_only,
                   SequenceNumber global, size_t begin, size_t end,
                   Lookup* lookup, size_t* index) const;
  bool GetSeekBound(const Slice& target, bool reverse, SequenceNumber global,
                    std::string* bound) const;
  const DeltaCuDirectoryNode& root() const { return root_; }

 private:
  DeltaCuDirectoryNode root_;
  uint64_t count_ = 0;
};

class DeltaCuJointDirectory {
 public:
  static constexpr const char* kProperty = "rocksdb.delta.cu.directory.v1";
  static void EncodeTo(const DeltaCuDirectoryNode& data,
                       const DeltaCuDirectoryNode& consumption,
                       std::string* output);
  Status DecodeFrom(const Slice& encoded, uint64_t file_size);
  DeltaCuConsumePages data, consumption;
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
  // Observe the sorted data stream and invalidate only overlapping exact
  // coverage pages. The cursor keeps the common monotonic path linear.
  void ObserveDataKey(const Slice& user_key);
  // A mixed DATA/consume file cannot use exact coverage hints. Invalidate
  // already buffered pages and keep later pages hint-free as well.
  void DisableCoverageHints() {
    if (!coverage_allowed_) return;
    coverage_allowed_ = false;
    current_coverage_valid_ = false;
    for (auto& buffer : buffers_) buffer.page.coverage_hint = false;
  }
  uint64_t NumEntries() const { return count_; }
  uint64_t AffineEntries() const { return affine_entries_; }
  uint64_t EmptyValueEntries() const { return empty_value_entries_; }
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
  std::array<char, 28> last_observed_data_key_{};
  size_t coverage_cursor_ = 0;
  bool has_last_observed_data_key_ = false;
  bool current_coverage_valid_ = true;
  bool current_affine_ = false;
  bool coverage_allowed_ = true;
  uint64_t count_ = 0, buffered_bytes_ = 0;
  uint64_t affine_entries_ = 0, affine_runs_ = 0;
  uint64_t empty_value_entries_ = 0;
};

// Distinct magic makes unaware readers reject rather than ignore deletions.
constexpr uint64_t kDeltaCuFactTableMagicNumber = 0x4355436f6e737534ull;
constexpr uint64_t kDeltaCuConsumeTableMagicNumber = 0x4355436f6e737533ull;
}  // namespace ROCKSDB_NAMESPACE

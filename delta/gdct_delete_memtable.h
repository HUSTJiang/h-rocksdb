#pragma once

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <list>
#include <map>
#include <memory>
#include <shared_mutex>
#include <string>
#include <vector>

#include "db/dbformat.h"
#include "delta/delta_key.h"
#include "rocksdb/slice.h"
#include "rocksdb/status.h"
#include "table/internal_iterator.h"
#include "util/autovector.h"

namespace ROCKSDB_NAMESPACE {

class Arena;
class GDCTDeleteMemTableIterator;
class GDCTDeleteSequenceCursor;
struct ReadOptions;

// A lossless GDCT representation of delta point deletions. The same compressed
// representation backs active generations and the persistent, append-only
// column-family index. Entries retain their original transaction sequence.
// Only fixed-width delta keys with the bytewise comparator are supported.
class GDCTDeleteMemTable {
 public:
  explicit GDCTDeleteMemTable(const InternalKeyComparator& comparator);

  // False means this exact user key and sequence already exist.
  bool Add(const Slice& user_key, SequenceNumber seq);
  bool Contains(const Slice& user_key, SequenceNumber seq) const;
  using Sequences = autovector<SequenceNumber, 1>;
  Sequences GetSequences(const Slice& user_key, SequenceNumber max_seq) const;
  std::unique_ptr<GDCTDeleteSequenceCursor> NewSequenceCursor() const;

  // The caller owns the arena-allocated iterator and must run its destructor.
  // Each Seek pins a fresh view; compressed buckets are loaded on demand.
  // Next/Prev retain that view, including across concurrent writes and GC.
  // The memtable must outlive the iterator. Returned keys are not pinned.
  InternalIterator* NewIterator(Arena* arena) const;
  // Explicit user bounds prune unrelated complete 16-byte namespaces before
  // taking the snapshot. Boundary namespaces remain conservative supersets;
  // the outer read iterator still enforces exact offset/eventseq bounds.
  // As with ReadOptions, bound Slice objects must outlive the iterator.
  InternalIterator* NewIterator(const ReadOptions& read_options,
                                Arena* arena) const;

  size_t ApproximateMemoryUsage() const;
  uint64_t NumEntries() const;
  uint64_t Generation() const {
    return generation_.load(std::memory_order_acquire);
  }
  // Logical groups retain distinct deletion sequence numbers within each
  // 256-offset bucket, even though their prefixes share one allocation.
  uint64_t NumGroups() const;
  uint64_t NumRuns() const;

  // Persist compressed runs directly, without expanding into SST tombstones.
  // ApplyEncoded validates the entire payload before changing this index and
  // is idempotent when WAL/MANIFEST recovery repeats an already applied entry.
  void EncodeTo(std::string* dst) const;
  // Transaction-local construction needs neither a live index nor its locks,
  // reader history, mutation journal and memory accounting. False indicates
  // duplicate keys, in which case the caller retains native sub-batches.
  static bool EncodeBatch(const std::vector<Slice>& keys, std::string* dst);
  Status ApplyEncoded(const Slice& encoded);
  // WAL batches use zero as a sequence placeholder. Validate the exact count
  // and replace it with the enclosing transaction sub-batch's sequence.
  static Status ValidateBatchEncoded(const Slice& encoded,
                                      uint32_t logical_count);
  Status ApplyEncodedAtSequence(const Slice& encoded, SequenceNumber sequence,
                                uint32_t logical_count);
  static Status ValidateEncoded(const Slice& encoded,
                                SequenceNumber* min_sequence = nullptr);
  SequenceNumber MinSequenceNumber() const;

  // The caller proves that no live data/read view needs the selected records.
  // EncodeSelected preserves exact keys and sequences; ApplyErased subtracts
  // only those records after the corresponding MANIFEST edit is durable.
  uint64_t EncodeSelected(
      const std::function<bool(const Slice&, SequenceNumber)>& select,
      std::string* dst) const;
  Status ApplyErased(const Slice& encoded);

  // A bounded change journal lets live cursors ignore multiple insertions
  // behind their position or wholly outside their explicit user-key bounds.
  // Falling behind the journal conservatively requires a new Seek.
  bool CanSkipRefresh(uint64_t generation, const Slice& current, bool reverse,
                      uint64_t* refreshed_generation,
                      const Slice* lower_bound = nullptr,
                      const Slice* upper_bound = nullptr) const;

  // Exact entry count in [start_ikey, end_ikey), without expanding offset
  // runs. The name follows the MemTableRep range-statistics interface.
  uint64_t ApproximateNumEntries(const Slice& start_ikey,
                                 const Slice& end_ikey) const;

 private:
  friend class GDCTDeleteMemTableIterator;
  friend class GDCTDeleteBuilder;

  struct GroupKey {
    std::array<unsigned char, 16> prefix;
    uint64_t eventseq;
    uint32_t offset_bucket;

    bool operator<(const GroupKey& other) const;
  };

  struct Run {
    SequenceNumber seq;
    uint32_t first;
    uint32_t last;
  };

  // Share the prefix across flushes too: a singleton at a new sequence costs
  // one 16-byte run, not another tree node and full prefix. Offset buckets
  // bound point-lookup scans to one 256-offset neighborhood and its retained
  // versions. Runs use absolute offsets, ordered by sequence then offset,
  // and join only within one sequence and bucket.
  struct Group {
    std::vector<Run> runs;
    // Avoid a history-index lookup for every row in a batch after this group's
    // old contents have already been retained for all active readers.
    uint64_t preserved_epoch = 0;
  };
  using Groups = std::map<GroupKey, Group>;

  // A writer preserves only the groups changed while a reader needs their
  // old contents. The epoch is the last snapshot that can use this version.
  // Empty versions distinguish newly inserted groups from preexisting ones.
  using HistoryOrder = std::list<std::pair<uint64_t, GroupKey>>;
  struct HistoricalGroup {
    uint64_t epoch;
    std::vector<Run> runs;
    HistoryOrder::iterator order;
  };
  using GroupHistory = std::map<GroupKey, std::list<HistoricalGroup>>;

  // All callers hold mutex_ exclusively. Trimming follows the obsolete prefix
  // in creation order instead of scanning unrelated live groups.
  void PreserveGroup(const GroupKey& key, Group* group);
  void EraseHistoryVersion(std::list<HistoricalGroup>* versions,
                           std::list<HistoricalGroup>::iterator version) const;
  // Retired containers are destroyed by the caller after releasing mutex_.
  void TrimHistory(GroupHistory* retired, HistoryOrder* retired_order) const;

  static GroupKey MakeGroupKey(const Slice& user_key);
  static bool HasOffset(const std::vector<Run>& runs, SequenceNumber seq,
                        uint32_t offset);
  static Status Decode(const Slice& encoded, Groups* groups,
                       SequenceNumber* min_sequence,
                       uint64_t* batch_count = nullptr);
  static void EncodeGroups(const Groups& groups, std::string* dst);
  Status ApplyDecoded(Groups&& decoded, SequenceNumber minimum,
                       bool reject_overlaps = false);

  const InternalKeyComparator comparator_;
  mutable std::shared_mutex mutex_;
  Groups groups_;
  // One reference per bucket/event group, not per deletion or version.
  // This keeps GC's minimum-LSN maintenance proportional to changed groups.
  std::map<SequenceNumber, uint64_t> group_minima_;
  void UpdateGroupMinimum(SequenceNumber before, SequenceNumber after);
  size_t memory_usage_;
  std::atomic<uint64_t> num_entries_{0};
  // A conservative upper bound, allowed to remain high after GC. New Put
  // sequences beyond it cannot collide with any compressed deletion.
  std::atomic<SequenceNumber> max_sequence_{0};
  std::atomic<uint64_t> generation_{0};
  // Snapshot epochs also pin the original delete LSNs after index GC, keeping
  // transaction-state pages alive until the next Seek or destruction.
  mutable std::map<uint64_t, SequenceNumber> iterator_snapshots_;
  mutable uint64_t snapshot_epoch_ = 0;
  mutable GroupHistory history_;
  mutable HistoryOrder history_order_;
  mutable size_t history_memory_usage_ = 0;
  using ChangeKey = std::array<char, kDeltaBinaryKeySize + sizeof(uint64_t)>;
  struct Change {
    ChangeKey first;
    ChangeKey last;
    bool insertion_only = false;
  };
  static constexpr size_t kChangeHistorySize = 64;
  std::array<Change, kChangeHistorySize> changes_;
  // Requires mutex_. A null range denotes erasure or another change that
  // cannot safely be ignored by a live iterator.
  void RecordChange(const Change* change);
  static Change GroupBounds(const Groups& groups);
  uint64_t num_groups_ = 0;
  uint64_t num_runs_ = 0;
  SequenceNumber min_sequence_ = kMaxSequenceNumber;
};

// A transaction or flush job owns this builder exclusively. It only merges
// exact offset runs; live-index locks, epochs, counters and history are absent.
class GDCTDeleteBuilder {
 public:
  bool Add(const Slice& key, SequenceNumber sequence);
  uint64_t NumEntries() const { return count_; }
  void EncodeTo(std::string* dst) const {
    GDCTDeleteMemTable::EncodeGroups(groups_, dst);
  }

 private:
  GDCTDeleteMemTable::Groups groups_;
  uint64_t count_ = 0;
};

// Forward, ordered compaction lookups reuse the existing bucket reader and
// its epoch/CSNLOG pins. No global lock or map lookup per matching data key.
class GDCTDeleteSequenceCursor {
 public:
  explicit GDCTDeleteSequenceCursor(const GDCTDeleteMemTable* table);
  ~GDCTDeleteSequenceCursor();
  const GDCTDeleteMemTable::Sequences& GetSequences(const Slice& user_key,
                                                    SequenceNumber max_seq);

 private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
};

}  // namespace ROCKSDB_NAMESPACE

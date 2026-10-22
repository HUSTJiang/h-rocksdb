#pragma once

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <map>
#include <shared_mutex>
#include <string>
#include <vector>

#include "db/dbformat.h"
#include "delta/delta_key.h"
#include "rocksdb/slice.h"
#include "rocksdb/status.h"
#include "table/internal_iterator.h"

namespace ROCKSDB_NAMESPACE {

class Arena;
class GDCTDeleteMemTableIterator;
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
  std::vector<SequenceNumber> GetSequences(const Slice& user_key,
                                           SequenceNumber max_seq) const;

  // The caller owns the arena-allocated iterator and must run its destructor.
  // Each Seek takes a fresh compressed snapshot; Next/Prev retain that view.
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

  // A live iterator can retain its snapshot if the sole newly inserted key
  // is strictly behind its current position in the traversal direction.
  bool CanSkipRefresh(uint64_t generation, const Slice& current, bool reverse,
                      uint64_t* refreshed_generation) const;

  // Exact entry count in [start_ikey, end_ikey), without expanding offset
  // runs. The name follows the MemTableRep range-statistics interface.
  uint64_t ApproximateNumEntries(const Slice& start_ikey,
                                 const Slice& end_ikey) const;

 private:
  friend class GDCTDeleteMemTableIterator;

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
  using Groups = std::map<GroupKey, std::vector<Run>>;

  static GroupKey MakeGroupKey(const Slice& user_key);
  static bool HasOffset(const std::vector<Run>& runs, SequenceNumber seq,
                        uint32_t offset);
  static Status Decode(const Slice& encoded, Groups* groups,
                       SequenceNumber* min_sequence);
  static void EncodeGroups(const Groups& groups, std::string* dst);
  Status ApplyDecoded(Groups&& decoded, SequenceNumber minimum,
                       bool reject_overlaps = false);

  const InternalKeyComparator comparator_;
  mutable std::shared_mutex mutex_;
  Groups groups_;
  size_t memory_usage_;
  std::atomic<uint64_t> num_entries_{0};
  std::atomic<uint64_t> generation_{0};
  // Iterators own compressed snapshots. Even after index GC, their original
  // delete LSNs must keep transaction-state pages alive until the next Seek or
  // destruction. Access is protected by mutex_.
  mutable std::map<const GDCTDeleteMemTableIterator*, SequenceNumber>
      iterator_min_sequences_;
  std::array<char, kDeltaBinaryKeySize + sizeof(uint64_t)> last_inserted_key_;
  uint64_t num_groups_ = 0;
  uint64_t num_runs_ = 0;
  SequenceNumber min_sequence_ = kMaxSequenceNumber;
  bool last_change_single_insert_ = false;
};

}  // namespace ROCKSDB_NAMESPACE

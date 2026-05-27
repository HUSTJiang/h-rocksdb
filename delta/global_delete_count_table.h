#pragma once

#include <cstddef>
#include <cstdint>
#include <shared_mutex>
#include <unordered_map>
#include <vector>

#include "rocksdb/rocksdb_namespace.h"
#include "rocksdb/types.h"

namespace ROCKSDB_NAMESPACE {

struct GDCTKey {
  uint64_t cuid = 0;

  bool operator==(const GDCTKey& other) const {
    return cuid == other.cuid;
  }

  bool operator<(const GDCTKey& other) const {
    return cuid < other.cuid;
  }
};

struct GDCTKeyHash {
  size_t operator()(const GDCTKey& key) const {
    return std::hash<uint64_t>{}(key.cuid);
  }
};

// A single committed barrier produced by one delta merge operation.
struct GDCTBarrier {
  uint64_t scan_min_csn = 0;        // latest committed CSN before merge scan starts
  uint64_t publish_csn = 0;         // commit CSN of the merge txn
  SequenceNumber publish_lsn = 0;   // max LSN among intercepted deletes
};

// Read-path summary for all committed barriers that are visible to one reader
// snapshot.  It deliberately contains no publish_lsn: read visibility is
// decided only by reader_snap_csn > publish_csn and row_csn < scan_min_csn.
struct GDCTReadBarrierSummary {
  uint64_t hide_before_csn = 0;

  bool MayHide() const { return hide_before_csn > 0; }
  bool ShouldHide(uint64_t row_csn) const {
    return MayHide() && row_csn < hide_before_csn;
  }
};

struct GDCTFileRef {
  uint64_t file_id = 0;
  SequenceNumber min_seq = 0;
};

struct GDCTEntry {
  // All committed barriers for this CUID, ordered by publish_csn ascending.
  std::vector<GDCTBarrier> committed_barriers;

  // SST files that contain data for this CUID.
  std::vector<GDCTFileRef> file_refs;
  int32_t ref_count = 0;

  int GetRefCount() const { return ref_count; }
  bool HasBarriers() const { return !committed_barriers.empty(); }
  bool Empty() const { return !HasBarriers() && file_refs.empty(); }
};

// for GDCT recover
struct GDCTSnapshotEntry {
  GDCTKey key;
  std::vector<GDCTBarrier> committed_barriers;
};

// Journal record types for GDCT persistence.
enum class GDCTRecordType : uint8_t {
  kMergeCommit = 1,
  kBarrierErase = 2,
  kFileRefAdd = 3,
  kFileRefDel = 4,
  kStateSnapshotMarker = 5,
};

// Serialization record for GDCT journal/state persistence.
struct GDCTJournalRecord {
  GDCTRecordType record_type = GDCTRecordType::kMergeCommit;
  GDCTKey key;
  uint64_t scan_min_csn = 0;
  uint64_t publish_csn = 0;
  SequenceNumber publish_lsn = 0;
  uint64_t file_id = 0;
  std::vector<GDCTKey> file_ref_keys;
  uint32_t checksum = 0;
};

class GlobalDeleteCountTable {
 public:
  explicit GlobalDeleteCountTable(size_t num_shards = 128);

  // --- File tracking ---
  bool TrackPhysicalUnit(const GDCTKey& key, uint64_t phys_id);
  bool TrackPhysicalUnit(const GDCTKey& key, const GDCTFileRef& file_ref);
  void UntrackFiles(const GDCTKey& key, const std::vector<uint64_t>& file_ids);
  void ResetTracking(const GDCTKey& key);
  bool IsTracked(const GDCTKey& key) const;

  // --- Barrier lifecycle ---

  // Publish a committed barrier. Called from OnCUCommit after persistence.
  bool PublishCommittedRecord(const GDCTKey& key,
                              uint64_t scan_min_csn,
                              uint64_t publish_csn,
                              SequenceNumber publish_lsn);

  // Prune barriers only after all file_refs have been consumed and the
  // barrier's publish_lsn is older than any sequence that may still exist in
  // mutable/immutable memtables for the delta CF.
  std::vector<GDCTJournalRecord> PruneObsoleteRecords(
      SequenceNumber min_unflushed_seq);
  std::vector<GDCTJournalRecord> GetObsoleteBarrierRecords(
      SequenceNumber min_unflushed_seq) const;

  // --- Visibility checks ---

  // Fast pre-check: can this key possibly be hidden? Only checks conditions
  // 1,2 (no row_csn needed). Returns false if definitely not hidden.
  bool MayHideForReader(const GDCTKey& key,
                        uint64_t reader_snap_csn) const;
  GDCTReadBarrierSummary GetReadBarrierSummary(
      const GDCTKey& key, uint64_t reader_snap_csn) const;

  // Read-path: should this Put be hidden from a reader with reader_snap_csn?
  // row_csn = commit CSN of the row.
  bool ShouldHideForRead(const GDCTKey& key, uint64_t row_csn,
                         uint64_t reader_snap_csn) const;

  // Compaction-path: can this Put be physically dropped?
  bool MayDropForCompaction(const GDCTKey& key,
                            SequenceNumber oldest_sequence_number) const;
  bool ShouldDropDuringCompaction(const GDCTKey& key, uint64_t row_csn,
                                  SequenceNumber oldest_sequence_number) const;

  // --- Snapshot / persistence helpers ---
  std::vector<GDCTJournalRecord> GetAllCommittedBarriers() const;
  std::vector<GDCTSnapshotEntry> GetAllEntries() const;
  uint64_t ApproximateMemoryUsage() const;
  int GetRefCount(const GDCTKey& key) const;
  void Clear();
  void ApplyRecoveredRecord(const GDCTJournalRecord& record);

  // --- Compaction/Flush file ref management ---
  void ApplyCompactionChange(const GDCTKey& key,
                             const std::vector<uint64_t>& input_files,
                             const std::vector<GDCTFileRef>& output_files);
  void ApplyFlushChange(const GDCTKey& key, const GDCTFileRef& output_file);
  bool EraseCommittedBarrier(const GDCTKey& key,
                             uint64_t scan_min_csn,
                             uint64_t publish_csn,
                             SequenceNumber publish_lsn);

  size_t GetShardCount() const { return shards_.size(); }

 private:
  struct Shard {
    mutable std::shared_mutex mutex;
    std::unordered_map<GDCTKey, GDCTEntry, GDCTKeyHash> table;
  };

  size_t HashKey(const GDCTKey& key) const {
    return GDCTKeyHash{}(key) % shards_.size();
  }
  Shard& GetShard(const GDCTKey& key) { return shards_[HashKey(key)]; }
  const Shard& GetShard(const GDCTKey& key) const {
    return shards_[HashKey(key)];
  }

  std::vector<Shard> shards_;
};

}  // namespace ROCKSDB_NAMESPACE

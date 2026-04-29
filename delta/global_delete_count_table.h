#pragma once

#include <cstddef>
#include <cstdint>
#include <shared_mutex>
#include <unordered_map>
#include <vector>

#include "rocksdb/types.h"
#include "rocksdb/rocksdb_namespace.h"

namespace ROCKSDB_NAMESPACE {

struct GDCTKey {
  uint64_t dbid = 0;
  uint64_t tableid = 0;
  uint64_t cuid = 0;

  bool operator==(const GDCTKey& other) const {
    return dbid == other.dbid && tableid == other.tableid &&
           cuid == other.cuid;
  }

  bool operator<(const GDCTKey& other) const {
    if (dbid != other.dbid) {
      return dbid < other.dbid;
    }
    if (tableid != other.tableid) {
      return tableid < other.tableid;
    }
    return cuid < other.cuid;
  }
};

struct GDCTKeyHash {
  size_t operator()(const GDCTKey& key) const {
    size_t hash = std::hash<uint64_t>{}(key.dbid);
    hash ^= std::hash<uint64_t>{}(key.tableid) + 0x9e3779b97f4a7c15ULL +
            (hash << 6) + (hash >> 2);
    hash ^= std::hash<uint64_t>{}(key.cuid) + 0x9e3779b97f4a7c15ULL +
            (hash << 6) + (hash >> 2);
    return hash;
  }
};

enum class GDCTRecordType : uint8_t {
  kMergeCommit = 1,
  kPrunedCutoff = 2,
};

// One committed GDCT record (CSN-driven design).
// A Put with put_csn <= merge_snap_csn OR put_seq <= own_write_barrier_seq
// is invisible to readers whose reader_snap_csn >= delete_csn.
struct GDCTRecord {
  uint64_t merge_snap_csn = 0;           // delta merge scan 时的读快照 CSN
  uint64_t delete_csn = 0;               // delta merge 提交时分配的 CSN
  SequenceNumber own_write_barrier_seq = 0; // merge scan 前 txn 最高已 flush LSN
};

// WAL serialisation helper (used by HotspotManager).
struct GDCTDeleteRecord {
  GDCTRecordType record_type = GDCTRecordType::kMergeCommit;
  GDCTKey key;
  uint64_t merge_snap_csn = 0;
  uint64_t delete_csn = 0;
  SequenceNumber own_write_barrier_seq = 0;
};

struct GDCTFileRef {
  uint64_t file_id = 0;
};

struct GDCTEntry {
  // After pruning we keep the watermarks of removed records so that the
  // fast-path can skip the active_records loop entirely.
  uint64_t max_pruned_merge_snap_csn = 0;
  SequenceNumber max_pruned_own_write_barrier_seq = 0;

  // Sorted ascending by delete_csn.
  std::vector<GDCTRecord> active_records;

  std::vector<GDCTFileRef> file_refs;
  int32_t ref_count = 0;

  int GetRefCount() const { return ref_count; }
  bool Empty() const { return active_records.empty() && file_refs.empty(); }
};

class GlobalDeleteCountTable {
 public:
  explicit GlobalDeleteCountTable(size_t num_shards = 128);

  bool TrackPhysicalUnit(const GDCTKey& key, uint64_t phys_id);
  bool TrackPhysicalUnit(const GDCTKey& key, const GDCTFileRef& file_ref);

  void UntrackFiles(const GDCTKey& key, const std::vector<uint64_t>& file_ids);
  void ResetTracking(const GDCTKey& key);
  bool IsTracked(const GDCTKey& key) const;

  // Publish a committed GDCT record.
  bool PublishCommittedRecord(const GDCTKey& key, uint64_t merge_snap_csn,
                              uint64_t delete_csn,
                              SequenceNumber own_write_barrier_seq);

  // Prune records whose delete_csn <= oldest_active_reader_snap_csn.
  void PruneObsoleteRecords(uint64_t oldest_active_reader_snap_csn);

  // Read-path: should this Put be hidden from a reader with reader_snap_csn?
  bool ShouldHideForRead(const GDCTKey& key, uint64_t put_csn,
                         SequenceNumber put_seq,
                         uint64_t reader_snap_csn) const;

  // Compaction-path: can this Put be dropped entirely?
  bool ShouldDropDuringCompaction(const GDCTKey& key, uint64_t put_csn,
                                  SequenceNumber put_seq,
                                  uint64_t oldest_active_reader_snap_csn) const;

  // Snapshot of all live records (used by WAL compaction).
  std::vector<GDCTDeleteRecord> GetAllDeleteRecords() const;

  int GetRefCount(const GDCTKey& key) const;

  void ApplyCompactionChange(const GDCTKey& key, int32_t input_count,
                             int32_t output_count,
                             const std::vector<uint64_t>& input_files,
                             uint64_t output_file);
  void ApplyCompactionChange(const GDCTKey& key,
                             const std::vector<uint64_t>& input_files,
                             const std::vector<GDCTFileRef>& output_files);

  void ApplyFlushChange(const GDCTKey& key, uint64_t output_file);
  void ApplyFlushChange(const GDCTKey& key, const GDCTFileRef& output_file);

  size_t GetShardCount() const { return shards_.size(); }

 private:
  struct Shard {
    mutable std::shared_mutex mutex;
    std::unordered_map<GDCTKey, GDCTEntry, GDCTKeyHash> table;
  };

  size_t HashKey(const GDCTKey& key) const {
    return GDCTKeyHash{}(key) % shards_.size();
  }

  Shard& GetShard(const GDCTKey& key) {
    return shards_[HashKey(key)];
  }

  const Shard& GetShard(const GDCTKey& key) const {
    return shards_[HashKey(key)];
  }

  std::vector<Shard> shards_;
};

}  // namespace ROCKSDB_NAMESPACE

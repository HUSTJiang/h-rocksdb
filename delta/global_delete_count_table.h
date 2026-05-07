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

// WAL serialisation helper (used by HotspotManager).
struct GDCTDeleteRecord {
  GDCTRecordType record_type = GDCTRecordType::kMergeCommit;
  GDCTKey key;
  SequenceNumber scan_seq_barrier = 0;
  uint64_t commit_csn = 0;
};

struct GDCTFileRef {
  uint64_t file_id = 0;
};

struct GDCTEntry {
  SequenceNumber scan_seq_barrier = 0; // 最近一次 delta merge scan 的 barrier seq
  uint64_t commit_csn = 0; // 该事务的 commit csn

  std::vector<GDCTFileRef> file_refs;  // fileids
  int32_t ref_count = 0; // optional cache of file_refs.size() for quick access
  
  int GetRefCount() const { return ref_count; }
  bool HasDeleteRecord() const { return scan_seq_barrier != 0; }
  bool Empty() const { return !HasDeleteRecord() && file_refs.empty(); }
};

class GlobalDeleteCountTable {
 public:
  explicit GlobalDeleteCountTable(size_t num_shards = 128);

  bool TrackPhysicalUnit(const GDCTKey& key, uint64_t phys_id);
  bool TrackPhysicalUnit(const GDCTKey& key, const GDCTFileRef& file_ref);

  void UntrackFiles(const GDCTKey& key, const std::vector<uint64_t>& file_ids);
  void ResetTracking(const GDCTKey& key);
  bool IsTracked(const GDCTKey& key) const;

  // Record the latest merge barrier before commit. This is visible to the
  // owner transaction's self-read path, but compaction must still ignore it.
  void SetPendingRecord(const GDCTKey& key, SequenceNumber scan_seq_barrier);

  // Clear an uncommitted barrier on rollback.
  void ClearPendingRecord(const GDCTKey& key);

  // Publish a committed GDCT record.
  bool PublishCommittedRecord(const GDCTKey& key,
                              SequenceNumber scan_seq_barrier,
                              uint64_t commit_csn);

  // Prune records whose delete_csn <= oldest_active_reader_snap_csn.
  void PruneObsoleteRecords(uint64_t oldest_active_reader_snap_csn);

  // Read-path: should this Put be hidden from a reader with reader_snap_csn?
  bool ShouldHideForRead(const GDCTKey& key, SequenceNumber put_seq,
                         uint64_t reader_snap_csn) const;

  // Compaction-path: can this Put be dropped entirely?
  bool ShouldDropDuringCompaction(const GDCTKey& key, SequenceNumber put_seq,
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

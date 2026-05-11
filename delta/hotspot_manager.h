#pragma once

#include <atomic>
#include <cstdint>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "delta/global_delete_count_table.h"
#include "options/cf_options.h"
#include "rocksdb/rocksdb_namespace.h"
#include "rocksdb/slice.h"
#include "rocksdb/status.h"
#include "rocksdb/types.h"
#include "table/internal_iterator.h"

namespace ROCKSDB_NAMESPACE {

class WritableFile;
class GaussdbTxnDB;  

// TLS context set by GaussdbTxn before WriteImpl so that InterceptDelete can
// capture merge metadata without any extra function parameter threading.
struct GDCTInterceptContext {
  Xid xid = kInvalidXid;
  SequenceNumber scan_seq_barrier = 0;
  bool valid = false;
};

// Per-xid record kept between InterceptDelete and commit/rollback.
struct PendingMergeRecord {
  GDCTKey gdct_key;
  SequenceNumber scan_seq_barrier = 0;
};

// Accessor for the thread-local GDCT intercept context.
// GaussdbTxn calls this to set/clear the context around WriteImpl.
GDCTInterceptContext& GetGDCTInterceptContext();

class HotspotManager {
 public:
  HotspotManager(const ImmutableOptions& options, const std::string& data_dir,
                 const std::string& delta_cf_name,
                 const InternalKeyComparator* internal_comparator);

  ~HotspotManager() = default;

  bool IsDeltaColumnFamily(const std::string& cf_name) const {
    return cf_name == delta_cf_name_;
  }

  const std::string& GetDeltaColumnFamilyName() const {
    return delta_cf_name_;
  }

  // ---------- read / compaction paths ----------

  // Pass the GaussdbTxnDB so that ShouldHideForRead can look up put_csn from
  // the CSN log.  Must be called once after the GaussdbTxnDB is created.
  void SetGaussdbTxnDB(GaussdbTxnDB* db) { gaussdb_txn_db_ = db; }

  // Returns true if the delta-CF key should be hidden from a reader whose
  // snapshot CSN is reader_snap_csn.  put_seq is the RocksDB LSN of the Put;
  // put_csn is looked up internally from the CSN log.
  bool ShouldHideForRead(const Slice& key, SequenceNumber put_seq,
                         uint64_t reader_snap_csn) const;

  // Returns true if the delta-CF key can be dropped during compaction.
  bool ShouldDropDuringCompaction(const Slice& key, SequenceNumber put_seq,
                                  uint64_t oldest_active_reader_snap_csn) const;

  // ---------- file-tracking (unchanged API) ----------

  bool TrackPhysicalUnit(const Slice& key, uint64_t phys_id);
  bool TrackPhysicalUnit(const GDCTKey& key, uint64_t phys_id) {
    return delete_table_.TrackPhysicalUnit(key, phys_id);
  }

  void UntrackFiles(const GDCTKey& key, const std::vector<uint64_t>& file_ids) {
    delete_table_.UntrackFiles(key, file_ids);
  }

  // ---------- two-phase GDCT intercept ----------

  // Called from MemTable insertion path during WriteImpl when the TLS context
  // is valid. Returns OK if the delete was intercepted (tombstone suppressed).
  // Returns NotSupported if the key is not a GDCT key (caller writes tombstone
  // normally).
  Status InterceptDelete(const Slice& key);

  // Called from GaussdbTxn::CommitInternal after WriteImpl succeeds.
  // Publishes the pending record to GlobalDeleteCountTable and writes the WAL.
  void OnCUCommit(Xid xid, uint64_t commit_csn);

  // Called from GaussdbTxn::RollbackInternal to discard pending state.
  void OnCURollback(Xid xid);

  // ---------- WAL / recovery ----------

  Status PersistDelete(const GDCTDeleteRecord& record, bool sync);
  void RecoverGDCT();
  void CompactAndFlushGDCTLogIfNeeded();

  // ---------- helpers ----------

  bool ExtractGDCTKey(const Slice& key, GDCTKey* gdct_key) const;
  uint64_t ExtractCUID(const Slice& key) const;

  void UpdateCompactionRefCount(
      const GDCTKey& key, int32_t input_count, int32_t output_count,
      const std::vector<uint64_t>& input_files_verified,
      uint64_t output_file_verified) {
    delete_table_.ApplyCompactionChange(key, input_count, output_count,
                                        input_files_verified,
                                        output_file_verified);
  }

  void UpdateCompactionRefCount(
      const GDCTKey& key, const std::vector<uint64_t>& input_files,
      const std::vector<GDCTFileRef>& output_files) {
    delete_table_.ApplyCompactionChange(key, input_files, output_files);
  }

  void UpdateFlushRefCount(const GDCTKey& key, uint64_t output_file) {
    GDCTFileRef file_ref;
    file_ref.file_id = output_file;
    delete_table_.ApplyFlushChange(key, file_ref);
  }

  void UpdateFlushRefCount(const GDCTKey& key, const GDCTFileRef& output_file) {
    delete_table_.ApplyFlushChange(key, output_file);
  }

  // ---------- SST-level GDCT reference tracking (GC support) ----------

  // Called immediately after a new SST is successfully written (flush output
  // or compaction output).  Deserializes the gdct_cuids blob from the SST's
  // user_collected_properties and calls ApplyFlushChange for every GDCTKey,
  // creating new entries where necessary.
  void ApplyNewSSTToGDCT(uint64_t file_id, const std::string& cuid_blob);

  // Called during CompactionJob::Install for each input SST that was consumed
  // by the compaction.  Deserializes the gdct_cuids blob and removes file_id
  // from every GDCTKey's file_refs.  Entries whose file_refs and delete record
  // are both empty are GC'd automatically by ApplyCompactionChange.
  void RemoveSSTFromGDCT(uint64_t file_id, const std::string& cuid_blob);

  GlobalDeleteCountTable& GetDeleteTable() { return delete_table_; }
  const GlobalDeleteCountTable& GetDeleteTable() const { return delete_table_; }

  bool HasPendingGDCTFlush() const {
    return pending_gdct_records_.load(std::memory_order_relaxed) > 0;
  }

  // Called by the background thread to advance pruning.
  void UpdateOldestActiveReaderSnapCsn(uint64_t oldest_snap_csn) {
    oldest_active_reader_snap_csn_.store(oldest_snap_csn,
                                         std::memory_order_release);
  }

  uint64_t GetOldestActiveReaderSnapCsn() const {
    return oldest_active_reader_snap_csn_.load(std::memory_order_acquire);
  }

 private:
  Status InitGDCTLog();
  Status InitGDCTLogLocked();
  Status FlushGDCTLogBuffer();
  Status AppendWalRecordLocked(const GDCTDeleteRecord& record);

  const ImmutableOptions* options_;
  std::string data_dir_;
  std::string delta_cf_name_;
  const InternalKeyComparator* internal_comparator_;
  DeltaOptions delta_options_;
  GlobalDeleteCountTable delete_table_;
  // currently not used
  GaussdbTxnDB* gaussdb_txn_db_ = nullptr;

  // Two-phase state: xid -> pending merge record.
  std::unordered_map<Xid, PendingMergeRecord> pending_merges_;
  mutable std::mutex pending_merges_mutex_;

  std::unique_ptr<WritableFile> gdct_log_writer_;
  mutable std::mutex gdct_log_mutex_;

  std::vector<GDCTDeleteRecord> gdct_append_buffer_;
  std::mutex gdct_append_mutex_;
  std::atomic<uint64_t> pending_gdct_records_{0};
  std::atomic<uint64_t> last_gdct_flush_time_us_{0};
  std::atomic<uint64_t> last_gdct_compact_time_us_{0};
  // TODO: 如何设计这个值？目前使用 INT_MAX
  mutable std::atomic<uint64_t> oldest_active_reader_snap_csn_{UINT64_MAX};
};

}  // namespace ROCKSDB_NAMESPACE

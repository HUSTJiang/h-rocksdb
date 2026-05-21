#pragma once

#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <unordered_map>
#include <string>
#include <thread>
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
class Env;
class Logger;

// TLS context set by GaussdbTxn before WriteImpl so that InterceptDelete can
// capture merge metadata without extra function parameter threading.
struct GDCTInterceptContext {
  Xid xid = kInvalidXid;
  uint64_t scan_min_csn = 0;
  bool intercepted_delete = false;
  bool valid = false;
};

// Per-xid per-cuid record kept between InterceptDelete and commit/rollback.
struct PendingMergeRecord {
  GDCTKey gdct_key;
  uint64_t scan_min_csn = 0;
  SequenceNumber publish_lsn = 0;
};

struct GDCTRuntimeStats {
  uint64_t read_visibility_checks = 0;
  uint64_t read_slow_path_checks = 0;
  uint64_t compaction_visibility_checks = 0;
  uint64_t compaction_slow_path_checks = 0;
  uint64_t lookup_row_csn_calls = 0;
  uint64_t lookup_row_csn_failures = 0;
  uint64_t journal_append_batches = 0;
  uint64_t journal_appended_records = 0;
  uint64_t journal_sync_calls = 0;
  uint64_t snapshot_schedule_calls = 0;
  uint64_t snapshot_rotate_calls = 0;
};

// Accessor for the thread-local GDCT intercept context.
GDCTInterceptContext& GetGDCTInterceptContext();

class HotspotManager {
 public:
  HotspotManager(const ImmutableOptions& options, const std::string& data_dir,
                 const std::string& delta_cf_name,
                 const InternalKeyComparator* internal_comparator);

  ~HotspotManager();

  bool IsDeltaColumnFamily(const std::string& cf_name) const {
    return cf_name == delta_cf_name_;
  }

  const std::string& GetDeltaColumnFamilyName() const {
    return delta_cf_name_;
  }

  // Pass the GaussdbTxnDB so we can look up row_csn from CSNLog.
  void SetGaussdbTxnDB(GaussdbTxnDB* db);

  // --- Read / compaction paths ---

  // Returns true if the delta-CF key should be hidden from a reader.
  // put_seq is the RocksDB LSN; row_csn is looked up internally via CSNLog.
  bool ShouldHideForRead(const Slice& key, SequenceNumber put_seq,
                         uint64_t reader_snap_csn) const;

  // Returns true if the delta-CF key can be dropped during compaction.
  bool ShouldDropDuringCompaction(const Slice& key, SequenceNumber put_seq,
                                  uint64_t oldest_active_reader_snap_csn) const;

  // --- File-tracking ---

  bool TrackPhysicalUnit(const Slice& key, uint64_t phys_id);
  bool TrackPhysicalUnit(const GDCTKey& key, uint64_t phys_id) {
    return delete_table_.TrackPhysicalUnit(key, phys_id);
  }

  void UntrackFiles(const GDCTKey& key,
                    const std::vector<uint64_t>& file_ids) {
    delete_table_.UntrackFiles(key, file_ids);
  }

  // --- Two-phase GDCT intercept ---

  // Called from MemTable insertion path during WriteImpl when TLS context
  // is valid. Returns OK if the delete was intercepted (tombstone suppressed).
  Status InterceptDelete(const Slice& key);
  void UpdatePendingMergePublishLSN(Xid xid, SequenceNumber publish_lsn);

  // Called from GaussdbTxn::CommitInternal after WriteImpl succeeds.
  void OnCUCommit(Xid xid, uint64_t publish_csn);

  // Called from GaussdbTxn::RollbackInternal to discard pending state.
  void OnCURollback(Xid xid);

  // --- SST-level GDCT reference tracking ---

  void ApplyNewSSTToGDCT(uint64_t file_id, const std::string& cuid_blob);
  void RemoveSSTFromGDCT(uint64_t file_id, const std::string& cuid_blob);

  // --- Persistence ---

  Status PersistBarrier(const GDCTJournalRecord& record);
  void RecoverGDCT();

  // --- Helpers ---

  bool ExtractGDCTKey(const Slice& key, GDCTKey* gdct_key) const;
  uint64_t ExtractCUID(const Slice& key) const;

  GlobalDeleteCountTable& GetDeleteTable() { return delete_table_; }
  const GlobalDeleteCountTable& GetDeleteTable() const {
    return delete_table_;
  }

  void UpdateOldestActiveReaderSnapCsn(uint64_t oldest_snap_csn);

  uint64_t GetOldestActiveReaderSnapCsn() const {
    return oldest_active_reader_snap_csn_.load(std::memory_order_acquire);
  }

  GDCTRuntimeStats GetRuntimeStats() const;
  uint64_t ApproximateMemoryUsage() const;

  void SetScheduleDeltaWorkCallback(std::function<void()> callback);

  bool HasPendingGDCTFlush() const;
  void PruneObsoleteBarriersIfNeeded();

  void UpdateCompactionRefCount(
      const GDCTKey& key, const std::vector<uint64_t>& input_files,
      const std::vector<GDCTFileRef>& output_files) {
    delete_table_.ApplyCompactionChange(key, input_files, output_files);
  }

  void UpdateFlushRefCount(const GDCTKey& key, const GDCTFileRef& output_file) {
    delete_table_.ApplyFlushChange(key, output_file);
  }

 private:
  // Resolve LSN -> CSN via CSNLog. Returns 0 if lookup fails.
  uint64_t LookupRowCsn(SequenceNumber put_seq) const;

  Status InitPersistence();
  void StartSnapshotWorker();
  void StopSnapshotWorker();
  void SnapshotWorkerMain();
  void ScheduleStateSnapshot();
  void MaybeScheduleStateSnapshot();
  Status RotateStateSnapshot();
  Status AppendJournalRecord(const GDCTJournalRecord& record);
  Status AppendJournalRecords(const std::vector<GDCTJournalRecord>& records);
  Status SyncJournal();
  void RecoverFromCurrentStateAndJournal(uint64_t sequence);
  void RecoverJournalFile(const std::string& journal_path, size_t* recovered);
  void RecoverLiveFileRefs();
  Status WriteStateSnapshot(uint64_t sequence);
  Status WriteCurrentSequence(uint64_t sequence);
  Status ReopenJournalWriter(uint64_t sequence, bool write_magic);
  bool ShouldRotateStateSnapshot() const;
  std::string SharedDataDir() const;
  void MarkPruneDirty();

  Env* env_ = nullptr;
  std::shared_ptr<Logger> info_log_;
  std::string data_dir_;
  std::string delta_cf_name_;
  const InternalKeyComparator* internal_comparator_;
  DeltaOptions delta_options_;
  GlobalDeleteCountTable delete_table_;
  GaussdbTxnDB* gaussdb_txn_db_ = nullptr;

  // Multi-cuid pending merges: xid -> vector of pending records.
  std::unordered_map<Xid, std::vector<PendingMergeRecord>> pending_merges_;
  mutable std::mutex pending_merges_mutex_;

  // Persistence: state + journal
  std::unique_ptr<WritableFile> journal_writer_;
  mutable std::mutex journal_mutex_;
  uint64_t journal_sequence_ = 0;
  uint64_t journal_record_count_ = 0;
  uint64_t journal_bytes_ = 0;

  std::thread snapshot_worker_;
  mutable std::mutex snapshot_mutex_;
  std::condition_variable snapshot_cv_;
  bool snapshot_requested_ = false;
  bool snapshot_worker_shutdown_ = false;
  std::atomic<uint64_t> last_snapshot_micros_{0};
  std::atomic<bool> live_file_refs_ready_{false};

  mutable std::atomic<uint64_t> read_visibility_checks_{0};
  mutable std::atomic<uint64_t> read_slow_path_checks_{0};
  mutable std::atomic<uint64_t> compaction_visibility_checks_{0};
  mutable std::atomic<uint64_t> compaction_slow_path_checks_{0};
  mutable std::atomic<uint64_t> lookup_row_csn_calls_{0};
  mutable std::atomic<uint64_t> lookup_row_csn_failures_{0};
  mutable std::atomic<uint64_t> journal_append_batches_{0};
  mutable std::atomic<uint64_t> journal_appended_records_{0};
  mutable std::atomic<uint64_t> journal_sync_calls_{0};
  mutable std::atomic<uint64_t> snapshot_schedule_calls_{0};
  mutable std::atomic<uint64_t> snapshot_rotate_calls_{0};

  mutable std::atomic<uint64_t> oldest_active_reader_snap_csn_{UINT64_MAX};
  std::function<void()> schedule_delta_work_callback_;
  std::atomic<uint64_t> prune_requested_epoch_{0};
  std::atomic<uint64_t> prune_completed_epoch_{0};
};

}  // namespace ROCKSDB_NAMESPACE

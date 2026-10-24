#pragma once

#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <functional>
#include <memory>
#include <mutex>
#include <unordered_map>
#include <string>
#include <utility>
#include <vector>

#include "delta/global_delete_count_table.h"
#include "db/version_edit.h"
#include "options/cf_options.h"
#include "options/db_options.h"
#include "rocksdb/rocksdb_namespace.h"
#include "rocksdb/slice.h"
#include "rocksdb/status.h"
#include "rocksdb/types.h"
#include "table/internal_iterator.h"

namespace ROCKSDB_NAMESPACE {

class GaussdbTxnDB;
class Env;
class Logger;
class DBImpl;
class ColumnFamilyData;
class WriteBatch;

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
  uint64_t gdct_delete_fast_path_rows = 0;
  uint64_t gdct_delete_fast_path_markers = 0;
  uint64_t gdct_delete_fast_path_cuids = 0;
  uint64_t gdct_delete_fast_path_skipped_locks = 0;
  uint64_t gdct_intercepted_delete_records = 0;
  uint64_t gdct_committed_barriers = 0;
  uint64_t gdct_manifest_barrier_add_batches = 0;
  uint64_t gdct_manifest_barrier_add_records = 0;
  uint64_t gdct_manifest_barrier_add_waiters = 0;
};

// Accessor for the thread-local GDCT intercept context.
GDCTInterceptContext& GetGDCTInterceptContext();

class HotspotManager {
 public:
  HotspotManager(const ImmutableDBOptions& db_options,
                 const DeltaOptions& delta_options,
                 const std::string& data_dir, const std::string& delta_cf_name,
                 const InternalKeyComparator* internal_comparator);

  ~HotspotManager();

  bool IsDeltaColumnFamily(const std::string& cf_name) const {
    return cf_name == delta_cf_name_;
  }

  const std::string& GetDeltaColumnFamilyName() const {
    return delta_cf_name_;
  }

  bool IsGDCTDeleteFastPathEnabled() const {
    return delta_options_.enable_gdct_delete_fast_path;
  }

  bool ShouldBuildGDCTBatchMarkers() const {
    return delta_options_.enable_gdct &&
           delta_options_.enable_gdct_delete_fast_path &&
           delta_options_.enable_gdct_batch_markers &&
           !delta_options_.enable_gdct_flush_interception;
  }

  bool ShouldSkipDuplicateGDCTDeleteFastPathLocks() const {
    return delta_options_.enable_gdct_delete_fast_path_skip_duplicate_locks;
  }

  bool IsGDCTBarrierWALPersistEnabled() const {
    return delta_options_.enable_gdct_barrier_wal_persist;
  }

  // Pass the GaussdbTxnDB so we can look up row_csn from CSNLog.
  void SetGaussdbTxnDB(GaussdbTxnDB* db);

  // --- Read / compaction paths ---

  // Returns true if the delta-CF key should be hidden from a reader.
  // put_seq is the RocksDB LSN; row_csn is looked up internally via CSNLog.
  bool ShouldHideForRead(const Slice& key, SequenceNumber put_seq,
                         uint64_t reader_snap_csn) const;
  GDCTReadBarrierSummary GetReadBarrierSummary(
      const GDCTKey& key, uint64_t reader_snap_csn) const;
  bool ShouldHideForRead(const GDCTReadBarrierSummary& summary,
                         SequenceNumber put_seq) const;

  // Returns true if the delta-CF key can be dropped during compaction.
  bool ShouldDropDuringCompaction(const Slice& key,
                                  SequenceNumber put_seq) const;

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
  void RecordGDCTDeleteFastPath(bool new_marker, bool skipped_lock);
  Status AppendBarrierRecoveryBeginLogData(
      WriteBatch* batch, Xid xid, uint64_t scan_min_csn,
      const std::vector<GDCTKey>& keys);
  Status AppendBarrierRecoveryEndLogData(WriteBatch* batch);
  Status AppendBarrierCommitLogData(
      WriteBatch* batch, Xid xid, uint64_t publish_csn,
      const std::vector<PendingMergeRecord>& pending);
  Status ApplyBarrierLogData(DBImpl* db_impl, const Slice& blob,
                             SequenceNumber fallback_publish_lsn);

  // Called from GaussdbTxn::CommitInternal after WriteImpl succeeds.
  Status OnCUCommit(Xid xid, uint64_t publish_csn,
                    bool barrier_durable_in_wal = false);

  // Called from GaussdbTxn::RollbackInternal to discard pending state.
  void OnCURollback(Xid xid);

  // --- SST-level GDCT reference tracking ---

  void ApplyNewSSTToGDCT(uint64_t file_id, const std::string& cuid_blob);
  void RemoveSSTFromGDCT(uint64_t file_id, const std::string& cuid_blob);

  // Applies an already-persisted file-reference deletion to the runtime
  // table. Compaction uses this after its VersionEdit is installed.
  void ApplySSTRemovalToGDCT(uint64_t file_id, const std::string& cuid_blob);

  // --- Helpers ---

  bool ExtractGDCTKey(const Slice& key, GDCTKey* gdct_key) const;
  uint64_t ExtractCUID(const Slice& key) const;

  GlobalDeleteCountTable& GetDeleteTable() { return delete_table_; }
  const GlobalDeleteCountTable& GetDeleteTable() const {
    return delete_table_;
  }

  GDCTRuntimeStats GetRuntimeStats() const;
  uint64_t ApproximateMemoryUsage() const;

  void SetScheduleDeltaWorkCallback(std::function<void()> callback);

  bool HasPendingGDCTFlush() const;
  void PruneObsoleteBarriersIfNeeded();
  void RequestExactDeleteGC() { MarkPruneDirty(); }
  Status CheckpointBarrierStateToManifest(DBImpl* db_impl);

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

  Status PersistFileRefDelta(uint64_t file_id, const std::vector<GDCTKey>& keys,
                             GDCTFileRefDeltaOp op);
  Status PersistBarrierAddsGroupCommit(
      DBImpl* db_impl, ColumnFamilyData* delta_cfd, Xid xid,
      uint64_t publish_csn, const std::vector<PendingMergeRecord>& pending);
  Status RunBarrierAddManifestGroupCommit(DBImpl* db_impl,
                                          ColumnFamilyData* delta_cfd);
  Status ApplyBarrierAddsToManifestTable(
      ColumnFamilyData* delta_cfd, uint64_t publish_csn,
      const std::vector<PendingMergeRecord>& pending,
      bool track_manifest_checkpoint);
  Status PersistBarrierErases(const std::vector<GDCTJournalRecord>& erased);
  void LoadManifestStateFromColumnFamily(ColumnFamilyData* cfd);
  ColumnFamilyData* GetDeltaColumnFamilyData(DBImpl* db_impl) const;
  void RecoverLiveFileRefs();
  void MarkPruneDirty();
  void AddManifestCheckpointPending(
      const std::vector<GDCTJournalRecord>& records);
  void RemoveManifestCheckpointPending(
      const std::vector<GDCTJournalRecord>& records);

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

  struct GDCTManifestCommitRequest {
    Xid xid = kInvalidXid;
    uint64_t publish_csn = 0;
    std::vector<PendingMergeRecord> pending;
    Status status;
    bool done = false;
  };

  mutable std::mutex gdct_manifest_commit_mutex_;
  std::condition_variable gdct_manifest_commit_cv_;
  std::deque<std::shared_ptr<GDCTManifestCommitRequest>>
      gdct_manifest_commit_queue_;
  bool gdct_manifest_commit_in_progress_ = false;

  mutable std::mutex gdct_manifest_checkpoint_mutex_;
  std::vector<GDCTJournalRecord> gdct_manifest_checkpoint_pending_;

  // Exact-delete GC proves safety from live Versions/SuperVersions and SST
  // namespace summaries (with a conservative fallback for older SSTs). Its
  // scheduling only needs the transaction context to have been published.
  std::atomic<bool> exact_gc_ready_{false};
  // Legacy CU barriers additionally require complete legacy file references.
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
  mutable std::atomic<uint64_t> gdct_delete_fast_path_rows_{0};
  mutable std::atomic<uint64_t> gdct_delete_fast_path_markers_{0};
  mutable std::atomic<uint64_t> gdct_delete_fast_path_cuids_{0};
  mutable std::atomic<uint64_t> gdct_delete_fast_path_skipped_locks_{0};
  mutable std::atomic<uint64_t> gdct_intercepted_delete_records_{0};
  mutable std::atomic<uint64_t> gdct_committed_barriers_{0};
  mutable std::atomic<uint64_t> gdct_manifest_barrier_add_batches_{0};
  mutable std::atomic<uint64_t> gdct_manifest_barrier_add_records_{0};
  mutable std::atomic<uint64_t> gdct_manifest_barrier_add_waiters_{0};

  std::function<void()> schedule_delta_work_callback_;
  std::atomic<uint64_t> prune_requested_epoch_{0};
  std::atomic<uint64_t> prune_completed_epoch_{0};
};

}  // namespace ROCKSDB_NAMESPACE

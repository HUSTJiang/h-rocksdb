#pragma once

#include <set>
#include <vector>

#include "delta/global_delete_count_table.h"
#include "utilities/transactions/gaussdb/gaussdb_txn_db.h"
#include "utilities/transactions/gaussdb/lsn_csn_log.h"
#include "utilities/transactions/gaussdb/two_phase/two_phase_txn_manager.h"
#include "utilities/transactions/gaussdb/utils/txn_internal_iterator.h"
#include "utilities/transactions/pessimistic_transaction_db.h"

namespace ROCKSDB_NAMESPACE {

class GaussdbTxnDB;
class GaussdbTxn;

class GaussdbTxn : public PessimisticTransaction {
 public:
  GaussdbTxn(GaussdbTxnDB* gaussdb_, const WriteOptions& write_options,
             const TransactionOptions& txn_options);

  GaussdbTxn(GaussdbTxnDB* gaussdb_, const WriteOptions& write_options,
             const TransactionOptions& txn_options, Transaction* base_txn);

  virtual ~GaussdbTxn();

  using TransactionBaseImpl::Put;
  virtual Status Put(ColumnFamilyHandle* column_family, const Slice& key,
                     const Slice& value,
                     const bool assume_tracked = false) override;
  virtual Status Put(ColumnFamilyHandle* column_family, const SliceParts& key,
                     const SliceParts& value,
                     const bool assume_tracked = false) override;
  Status PutIfUnique(const ReadOptions& read_options, ColumnFamilyHandle* column_family,
                     const Slice& key, const Slice& value, const bool assume_tracked=false) override;
  Status MultiPutIfUnique(const ReadOptions& read_options, ColumnFamilyHandle* column_family,
                          const size_t num_keys, const Slice* keys, const Slice* values,
                          const bool sorted_input=false, const bool assume_tracked=false) override;

  using TransactionBaseImpl::Merge;
  virtual Status Merge(ColumnFamilyHandle* column_family, const Slice& key,
                       const Slice& value,
                       const bool assume_tracked = false) override;

  using TransactionBaseImpl::Delete;
  virtual Status Delete(ColumnFamilyHandle* column_family, const Slice& key,
                        const bool assume_tracked = false) override;
  virtual Status Delete(ColumnFamilyHandle* column_family,
                        const SliceParts& key,
                        const bool assume_tracked = false) override;

  using TransactionBaseImpl::SingleDelete;
  virtual Status SingleDelete(ColumnFamilyHandle* column_family,
                              const Slice& key,
                              const bool assume_tracked = false) override;
  virtual Status SingleDelete(ColumnFamilyHandle* column_family,
                              const SliceParts& key,
                              const bool assume_tracked = false) override;

  // In WriteUnprepared, untracked writes will break snapshot validation logic.
  // Snapshot validation will only check the largest sequence number of a key to
  // see if it was committed or not. However, an untracked unprepared write will
  // hide smaller committed sequence numbers.
  //
  // TODO(lth): Investigate whether it is worth having snapshot validation
  // validate all values larger than snap_seq. Otherwise, we should return
  // Status::NotSupported for untracked writes.

  virtual Status RebuildFromWriteBatch(WriteBatch*) override;

  virtual uint64_t GetLastLogNumber() const override {
    return last_log_number_;
  }

  virtual uint64_t GetPrepareLogNumber() const override {
    return prepare_log_number_;
  }

  void RemoveActiveIterator(Iterator* iter) {
    active_iterators_.erase(
        std::remove(active_iterators_.begin(), active_iterators_.end(), iter),
        active_iterators_.end());
  }

  void RemoveActiveInternalIterator(BaseInternalIterator* iter) {
    active_internal_iterators_.erase(
        std::remove(active_internal_iterators_.begin(),
                    active_internal_iterators_.end(), iter),
        active_internal_iterators_.end());
  }

  virtual Status SetName(const TransactionName& name) override;

  virtual Status Commit() override;
  virtual Status CommitWithCsn(CommitSequenceNumber csn) override;

  virtual Status Rollback() override;

  virtual Status SetCsnForValidation(CommitSequenceNumber csn) override;

  virtual CommitSequenceNumber GetValidationCsn() override;

  virtual void ClearSnapshot() override;

  // for delta HUST
  // Called by upper layer before GetAllVersionsForDelta scan starts.
  // Records the latest committed CSN seen at merge-scan start.
  void SetDeltaMergeScanBarrier(uint64_t scan_min_csn) {
    merge_scan_min_csn_ = scan_min_csn;
  }

  virtual Status FlushWriteBufferToDB() override;

  // Write the batch to the underlying DB and mark it as committed. Could be
  // used by both directly from TxnDB or through a transaction.
  Status WriteInternal(const WriteOptions& write_options, WriteBatch* batch,
                       size_t batch_cnt, GaussdbTxn* txn,
                       CommitSequenceNumber csn);

  // simulate gaussdb txn's behaviour when db crash
  //    1. clear entries corresponding to unprep_seqs in csnlog to prevent
  //       closing of GaussdbTxnDB from flushing csnlog
  //    2. clear unprep_seqs to prevent the destructor from rolling back the txn
  Status TEST_Crash();

  // Get all versions of a key, one version is defined as a pair of sequence
  // number of key version and its corresponding csn
  Status GetAllVersions(
      const ReadOptions& options, const Slice& key,
      std::map<SequenceNumber, CommitSequenceNumber>* versions);

  Status GetAllVersions(
      const ReadOptions& options, ColumnFamilyHandle* column_family,
      const Slice& key,
      std::map<SequenceNumber, CommitSequenceNumber>* versions);

  size_t TEST_GetUnflushedSavePointsSize() const;
  size_t TEST_GetFlushedSavePointsSize() const;

  BaseInternalIterator* GetInternalIterator(const ReadOptions& read_options);
  BaseInternalIterator* GetInternalIterator(const ReadOptions& read_options,
                                            ColumnFamilyHandle* column_family);

  Status GetLastVisibleEntry(const ReadOptions& read_options,
                             ColumnFamilyHandle* column_family,
                             std::string* value, uint64_t* optional) override;
  Status GetLastVisibleEntry(const ReadOptions& read_options,
                             std::string* value, uint64_t* optional) override;

  Status LockForUpdate(ColumnFamilyHandle* column_family, const Slice& key,
                       int64_t lock_timeout) override;
  Status LockForUpdate(const Slice& key, int64_t lock_timeout) override;

  Status UnlockForUpdate(ColumnFamilyHandle* column_family,
                         const Slice& key) override;
  Status UnlockForUpdate(const Slice& key) override;

  Status PutUnlock(ColumnFamilyHandle* column_family, const Slice& key,
                   const Slice& value) override;
  Status PutUnlock(const Slice& key, const Slice& value) override;

  Status DeleteUnlock(ColumnFamilyHandle* column_family,
                      const Slice& key) override;
  Status DeleteUnlock(const Slice& key) override;

  const std::map<SequenceNumber, size_t>& TEST_GetUnpreparedSequenceNumbers()
      const;

  Status FetchAddSequenceNumberForBulkLoad(uint64_t &seqno) override;

 protected:
  void Initialize(const TransactionOptions& txn_options) override;

  Status PrepareInternal() override;

  Status CommitWithoutPrepareInternal(CommitSequenceNumber csn);

  Status CommitInternal(CommitSequenceNumber csn);

  Status RollbackInternal() override;

  // Returns the highest RocksDB LSN among all batches already flushed by this
  // transaction (i.e. max(unprep_seqs_[k] + count - 1)).  Used as the GDCT
  // own_write_barrier_seq so that InterceptDelete can capture the correct
  // sequence-number boundary at delete-batch flush time.
  SequenceNumber CalcMaxUnprepSeqBarrier() const;

  Status CommitWithoutPrepareInternalWithCsn(CommitSequenceNumber csn);

  Status CommitBatchInternal(WriteBatch* batch, size_t batch_cnt,
                             CommitSequenceNumber csn);

  void Clear() override;

  void SetSavePoint() override;
  Status RollbackToSavePoint() override;
  Status PopSavePoint() override;

  // Get and GetIterator needs to be overridden so that a ReadCallback to
  // handle read-your-own-write is used.
  using Transaction::Get;
  virtual Status Get(const ReadOptions& options,
                     ColumnFamilyHandle* column_family, const Slice& key,
                     PinnableSlice* value) override;

  using Transaction::MultiGet;
  virtual void MultiGet(const ReadOptions& options,
                        ColumnFamilyHandle* column_family,
                        const size_t num_keys, const Slice* keys,
                        PinnableSlice* values, Status* statuses,
                        const bool sorted_input = false) override;

  using Transaction::GetIterator;
  virtual Iterator* GetIterator(const ReadOptions& options) override;
  virtual Iterator* GetIterator(const ReadOptions& options,
                                ColumnFamilyHandle* column_family) override;

  virtual Status ValidateSnapshot(ColumnFamilyHandle* column_family,
                                  const Slice& key,
                                  SequenceNumber* tracked_at_seq) override;

 private:
  friend class GaussdbTxnTest_ReadYourOwnWrite_Test;
  friend class GaussdbTxnRecoverTest_RecoveryTest_Test;
  friend class GaussdbTxnTest_UnpreparedBatch_Test;
  friend class GaussdbTxnDB;
  friend class GaussdbTxnRecoverTest_PrepareWithoutDataAndRecover_Test;
  friend class GaussdbTxnRecoverTest_DeleteObsoleteWalfileAndRecover_Test;

  Status ValidateCSN(ColumnFamilyHandle* column_family, const Slice& key);

  const std::map<SequenceNumber, size_t>& GetUnpreparedSequenceNumbers() const;
  Status WriteRollbackKeys(const LockTracker& tracked_keys,
                           WriteBatchWithIndex* rollback_batch,
                           ReadCallback* callback, const ReadOptions& roptions);

  Status MaybeFlushWriteBatchToDB();
  Status FlushWriteBatchToDB(bool prepared);
  Status FlushWriteBatchToDBInternal(bool prepared);
  Status FlushWriteBatchWithSavePointToDB();
  Status RollbackToSavePointInternal();
  Status HandleWrite(std::function<Status()> do_write);
  bool CanAttemptGDCTDeleteFastPath(ColumnFamilyHandle* column_family) const;
  bool ShouldUseGDCTDeleteFastPath(ColumnFamilyHandle* column_family,
                                   const Slice& key, GDCTKey* gdct_key) const;
  Status ShouldSkipGDCTDeleteFastPathForInvisibleKey(
      ColumnFamilyHandle* column_family, const Slice& key, bool* skip);
  bool HasPendingGDCTDeleteFastPathMarker(const GDCTKey& gdct_key) const;
  bool ShouldSkipDuplicateGDCTDeleteFastPathLocks() const;
  Status RecordGDCTDeleteFastPathMarker(ColumnFamilyHandle* column_family,
                                        const Slice& key,
                                        const GDCTKey& gdct_key,
                                        bool marker_exists,
                                        bool skipped_lock);

  Status CommitWithoutPrepareInternal() override;
  Status CommitBatchInternal(WriteBatch* batch, size_t batch_cnt = 0) override;
  Status CommitInternal() override;

  void MarkLogAsHavingPrepSectionFlushed();

  enum class WriteDBReason : uint8_t {
    Write,
    Prepare,
    Commit,
    Rollback,
  };

  void InvariantCheckAfterDBWrite(
      WriteDBReason writeDBReason,
      CommitSequenceNumber csn = COMMITSEQNO_INVALID);
  void InvariantCheckForCsnlog(
      const std::map<SequenceNumber, size_t>& unprepare_seqs,
      CommitSequenceNumber csn);

  inline void InvariantCheckForLogNumber() {
    // when txndb_keep_min_log_policy ==
    // TxnDBKeepMinLogPolicy::kKeepEarliestPrepareLog, for recovered txn, WAL
    // log before prepare log may be truncated, in which case log_number_ is 0
    return assert(log_number_ > 0 || prepare_log_number_ > 0 ||
                  unprep_seqs_.empty());
  }

  inline void InvariantCheckForSavePoint() {
    assert((unflushed_save_points_ ? unflushed_save_points_->size() : 0) +
               (flushed_save_points_ ? flushed_save_points_->size() : 0) ==
           (save_points_ ? save_points_->size() : 0));
  }

  void DeleteTwoPhaseTxn(bool finished);

  // Number of sub-batches in prepare
  size_t prepare_batch_cnt_ = 0;

  // For write unprepared, we check on every writebatch append to see if
  // write_batch_flush_threshold_ has been exceeded, and then call
  // FlushWriteBatchToDB if so. This logic is encapsulated in
  // MaybeFlushWriteBatchToDB.
  int64_t write_batch_flush_threshold_;
  GaussdbTxnDB* gaussdb_;

  // Ordered list of unprep_seq sequence numbers that we have already written
  // to DB.
  //
  // This maps unprep_seq => prepare_batch_cnt for each unprepared batch
  // written by this transaction.
  //
  // Note that this contains both prepared and unprepared batches, since they
  // are treated similarily in prepare heap/commit map, so it simplifies the
  // commit callbacks.
  std::map<SequenceNumber, size_t> unprep_seqs_;

  uint64_t last_log_number_;

  // the log in which the prepared section for this txn resides
  // (for two phase commit)
  //
  // must define a new variable instead of using the `log_number_` derived from
  // Transaction directly, which is to track the first unprepare batch log
  // number in GaussdbTxn
  uint64_t prepare_log_number_;

  // Recovered transactions have tracked_keys_ populated, but are not actually
  // locked for efficiency reasons. For recovered transactions, skip unlocking
  // keys when transaction ends.
  bool recovered_txn_;

  struct SavePoint {
    // Record of unprep_seqs_ at this savepoint. The set of unprep_seq is
    // used to compute unprep_seqs written during this savepoint to do rollback
    // when RollbackToSavePoint
    //
    // TODO(lth): Since all unprep_seqs_ sets further down the stack must be
    // subsets, this can potentially be deduplicated by just storing set
    // difference. Investigate if this is worth it.
    std::map<SequenceNumber, size_t> unprep_seqs_;

    SavePoint(const std::map<SequenceNumber, size_t>& seqs)
        : unprep_seqs_(seqs){};
  };

  // We have 3 data structures holding savepoint information:
  // 1. TransactionBaseImpl::save_points_
  // 2. GaussdbTxn::flushed_save_points_
  // 3. GaussdbTxn::unflushed_save_points_
  //
  // TransactionBaseImpl::save_points_ holds information about all write
  // batches, including the current in-memory write_batch_, or unprepared
  // batches that have been written out. Its responsibility is just to track
  // which keys have been modified in every savepoint.
  //
  // GaussdbTxn::flushed_save_points_ holds information about savepoints
  // set on unprepared batches that have already flushed. It holds the
  // unprep_seqs at that savepoint, so that the rollback process can
  // determine which unprep_seqs to be mapped to aborted
  //
  // GaussdbTxn::unflushed_save_points_ holds information about
  // savepoints on the current in-memory write_batch_. It simply records the
  // size of the write batch at every savepoint.
  //
  // TODO(lth): Remove the redundancy between save_point_boundaries_ and
  // write_batch_.save_points_.
  //
  // Based on this information, here are some invariants:
  // size(unflushed_save_points_) = size(write_batch_.save_points_)
  // size(flushed_save_points_) + size(unflushed_save_points_)
  //   = size(save_points_)
  //
  std::unique_ptr<autovector<GaussdbTxn::SavePoint>> flushed_save_points_;
  std::unique_ptr<autovector<size_t>> unflushed_save_points_;

  // It is currently unsafe to flush a write batch if there are active iterators
  // created from this transaction. This is because we use WriteBatchWithIndex
  // to do merging reads from the DB and the write batch. If we flush the write
  // batch, it is possible that the delta iterator on the iterator will point to
  // invalid memory.
  std::vector<Iterator*> active_iterators_;

  // Like active_iterators_, it is currently unsafe to flush a write batch if
  // there are active internal iterators created from this transaction. This is
  // because we use WriteBatchWithIndex to do merging reads from the DB and the
  // write batch. If we flush the write batch, it is possible that the delta
  // internal iterator on the internal iterator will point to invalid memory.
  std::vector<BaseInternalIterator*> active_internal_iterators_;

  // Untracked keys that we have to rollback.
  //
  // TODO(lth): Currently we we do not record untracked keys per-savepoint.
  // This means that when rolling back to savepoints, we have to check all
  // keys in the current transaction for rollback. Note that this is only
  // inefficient, but still correct because we take a snapshot at every
  // savepoint, and we will use that snapshot to construct the rollback batch.
  // The rollback batch will then contain a reissue of the same marker.
  //
  // A more optimal solution would be to only check keys changed since the
  // last savepoint. Also, it may make sense to merge this into tracked_keys_
  // and differentiate between tracked but not locked keys to avoid having two
  // very similar data structures.
  using KeySet = std::unordered_map<uint32_t, std::vector<std::string>>;
  KeySet untracked_keys_;

  // Derived read only txn
  bool derived_txn_;

  GaussdbTxn* base_txn_;

  // Ordered list of unprep_seq sequence numbers that base transaction have
  // already written to DB.
  //
  // This maps unprep_seq => prepare_batch_cnt for each unprepared batch
  // written by base transaction.
  const std::map<SequenceNumber, size_t> base_txn_unprep_seqs_;

  // xid of this gaussdb txn
  Xid xid_ = kInvalidXid;

  // for delta HUST
  uint64_t merge_scan_min_csn_ = 0;

  struct PendingGDCTFastPathDelete {
    GDCTKey gdct_key;
  };
  std::vector<PendingGDCTFastPathDelete> pending_gdct_fast_path_deletes_;

  // write_options for write Prepare/Commit/Rollback/RollbackToSavePoint only batch
  WriteOptions meta_write_options;

  // If TxnDBKeepMinLogPolicy is kDoNotKeepLog, must transfer txn's state to
  // file during checkpoint which will truncate wal log
  bool need_two_phase_handle_{false};

  // handle to track two phase transaction information
  TwoPhaseTxnHandle *two_phase_handle_{nullptr};
};

}  // namespace ROCKSDB_NAMESPACE

//  Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#pragma once

#include <array>
#include <mutex>

#include "db/db_impl/db_impl.h"
#include "logging/logging.h"
#include "utilities/transactions/csnlog/csnlog.h"
#include "utilities/transactions/gaussdb/gaussdb_txn.h"
#include "utilities/transactions/gaussdb/gaussdb_txn_snapshot_checker.h"
#include "utilities/transactions/gaussdb/lsn_csn_log.h"
#include "utilities/transactions/gaussdb/two_phase/two_phase_txn_manager.h"
#include "utilities/transactions/gaussdb/xid_oldest_lsn_mapping.h"
#include "utilities/transactions/pessimistic_transaction_db.h"

namespace ROCKSDB_NAMESPACE {

class GaussdbTxn;

class GaussdbTxnDB : public PessimisticTransactionDB {
 public:
  using PessimisticTransactionDB::PessimisticTransactionDB;

  explicit GaussdbTxnDB(DB* db, const TransactionDBOptions& txn_db_options)
      : PessimisticTransactionDB(db, txn_db_options),
        get_oldest_xid_callback_(txn_db_options.get_oldest_xid_callback),
        rollback_deletion_type_callback_(
            txn_db_options.rollback_deletion_type_callback),
        xid_oldest_lsn_mapping_(txn_db_options, info_log_),
        is_secondary_(db_impl_->IsSecondary()) {}

  explicit GaussdbTxnDB(StackableDB* db,
                        const TransactionDBOptions& txn_db_options)
      : PessimisticTransactionDB(db, txn_db_options),
        get_oldest_xid_callback_(txn_db_options.get_oldest_xid_callback),
        rollback_deletion_type_callback_(
            txn_db_options.rollback_deletion_type_callback),
        xid_oldest_lsn_mapping_(txn_db_options, info_log_),
        is_secondary_(db_impl_->IsSecondary()) {}

  virtual ~GaussdbTxnDB();

  GaussdbTxnDB* GetGaussdbTxnDB() override { return this; }

  virtual Status Close() override;

  Status Initialize(const std::vector<size_t>& compaction_enabled_cf_indices,
                    const std::vector<ColumnFamilyHandle*>& handles) override;

  Transaction* BeginTransaction(const WriteOptions& write_options,
                                const TransactionOptions& txn_options,
                                Transaction* old_txn) override;

  virtual Transaction* BeginReadOnlyDerivedTransaction(
      const TransactionOptions& txn_options, Transaction* base_txn) override;

  bool DestructTransactionInvariantCheck(bool derived_txn,
                                         Transaction* base_txn);

  // Struct to hold ownership of snapshot and read callback for cleanup.
  struct IteratorState;

  virtual Iterator* NewIterator(const ReadOptions& options,
                                ColumnFamilyHandle* column_family) override;
  Iterator* NewIterator(const ReadOptions& options,
                        ColumnFamilyHandle* column_family, GaussdbTxn* txn);

  // mapping transaction's unprepare_seq to its commit csn when commit
  void AddCommitted(const std::vector<SequenceNumber>& unprepare_seqs,
                    CommitSequenceNumber csn);
  // mapping transaction's unprepare_seq to 
  // (COMMITSEQNO_COMMIT_INPROGRESS & xid) when prepared
  void AddPrepared(const std::vector<SequenceNumber>& unprepare_seqs, Xid xid);
  // mapping transaction's unprepare_seq to COMMITSEQNO_INPROGRESS when write
  // to memtable
  void AddWritten(SequenceNumber unprepare_seq_start, size_t batch_cnt, Xid xid);
  void AddWritten(const std::vector<SequenceNumber>& unprepare_seqs, Xid xid);
  // mapping transaction's unprepare_seq to COMMITSEQNO_ABORTED when rollback
  void AddAborted(const std::vector<SequenceNumber>& unprepare_seqs);

  // Preserve a contiguous transaction's representation through CSNLOG.
  // Sparse spans use the native page-grouped vector update.
  Status SetSequenceSpanStatus(const std::map<SequenceNumber, size_t>& spans,
                               CommitSequenceNumber csn,
                               SequenceNumber trailing_start = 0,
                               size_t trailing_count = 0);

  // Lookup is limited to terminal spans recorded at the original publish
  // boundary. In-progress and committing states are deliberately excluded.
  bool LookupPublishedVersionSpan(SequenceNumber sequence,
                                  CommitSequenceNumber* csn,
                                  uint64_t* publish_id,
                                  SequenceNumber* first = nullptr,
                                  SequenceNumber* last = nullptr) const;

  virtual std::vector<Transaction*> GetAllRecoveredPreparedTransactions()
      override;

  void MapXidToLsn(Xid xid, SequenceNumber lsn);

  std::shared_ptr<std::map<uint32_t, const Comparator*>> GetCFComparatorMap() {
    return cf_map_;
  }
  std::shared_ptr<std::map<uint32_t, ColumnFamilyHandle*>> GetCFHandleMap() {
    return handle_map_;
  }

  // Count actual serialized updates before sequence reservation/WAL markers.
  Status CountSubBatches(WriteBatch* batch, size_t* count,
                        bool* ordered_cf = nullptr,
                        DeltaCopyBatch* copy_records = nullptr);

  void UpdateCFComparatorMap(
      const std::vector<ColumnFamilyHandle*>& handles) override;
  void UpdateCFComparatorMap(ColumnFamilyHandle* handle) override;

  bool IsSecondary() const { return is_secondary_; }

  inline bool IsInSnapshot(SequenceNumber unprepare_seq,
                           CommitSequenceNumber snap_csn,
                           CommitSequenceNumber* terminal_outcome = nullptr) const {
    CommitSequenceNumber csn;
    if (terminal_outcome) *terminal_outcome = COMMITSEQNO_INVALID;
    Status s = const_cast<CSNLOGCtlData*>(&db_impl_->lsn_csn_log_)
                   ->CSNLogGetCommitSeqNo(unprepare_seq, csn);
    TEST_SYNC_POINT("GaussdbTxnReadCallback::CsnlogLookup");
    assert(s.ok());

    assert(CSNIsValid(csn));
    if (terminal_outcome && s.ok() && !is_secondary_ &&
        (CSNIsCommitted(csn) || CSNIsAborted(csn))) {
      *terminal_outcome = csn;
    }
    if (CSNIsAborted(csn)) {
      return false;
    } else if (CSNIsFrozen(csn)) {
      return true;
    } else if (CSNIsInprogress(csn)) {
      return false;
    }

    if (CSNIsCommitting(csn)) {
      if (is_secondary_) {
        // Secondary cannot resolve COMMIT_INPROGRESS via GTM callbacks;
        // treat as not visible.
        return false;
      }
      bool looped = false;
      TransactionID xid = UnpackXidCommitInProgress(csn);
      while (true) {
        CommitSequenceNumber dws_csn = txn_db_options_.get_dws_csn_callback(xid);
        if (CSNIsCommitted(dws_csn)) {
          csn = dws_csn;
          break;
        } else if (CSNIsCommitting(dws_csn)) {
          if (looped) {
            return false;
          } else {
            TransactionID waitXid = xid;
            if (!CSNIsSubtrans(dws_csn)) {
              if (UnpackXidCommitInProgress(dws_csn) >= snap_csn) {
                return false;
              }
            } else {
              waitXid = UnpackXidCommitInProgress(dws_csn);
            }
            if (txn_db_options_.dws_sync_xid_callback(waitXid)) {
              int trx_sync_timeout = txn_db_options_.transaction_sync_timeout;
              uint64_t db_id = db_impl_->immutable_db_options_.xlog_db_id;
              txn_db_options_.transaction_sync_timeout_callback(db_id, unprepare_seq);
              ROCKS_LOG_ERROR(info_log_, "db %lu sequence %lu sync time exceed %u s.", db_id, unprepare_seq, trx_sync_timeout);
              return true;
            }
            looped = true;
          }
        } else {
          return false;
        }
      }
    }

    // double check
    if (CSNIsAborted(csn)) {
      return false;
    } else if (CSNIsFrozen(csn)) {
      return true;
    }

    bool ret = GetCSN(csn) < snap_csn;
    if (info_log_ != nullptr &&
        info_log_->GetInfoLogLevel() <= InfoLogLevel::DEBUG_LEVEL) {
      ROCKS_LOG_DEBUG(info_log_,
                      "IsInSnapshot return %s csn %lu snap csn %lu",
                      ret ? "true" : "false", GetCSN(csn), snap_csn);
    }

    return ret;
  }

  inline Status GetCommitSeqeunceNumber(SequenceNumber unprepare_seq,
                                        CommitSequenceNumber& csn) {
    return db_impl_->lsn_csn_log_.CSNLogGetCommitSeqNo(unprepare_seq, csn);
  }

  using PessimisticTransactionDB::Put;
  virtual Status Put(const WriteOptions& options,
                     ColumnFamilyHandle* column_family, const Slice& key,
                     const Slice& val) override;

  using PessimisticTransactionDB::Delete;
  virtual Status Delete(const WriteOptions& wopts,
                        ColumnFamilyHandle* column_family,
                        const Slice& key) override;

  using PessimisticTransactionDB::SingleDelete;
  virtual Status SingleDelete(const WriteOptions& wopts,
                              ColumnFamilyHandle* column_family,
                              const Slice& key) override;

  using PessimisticTransactionDB::Merge;
  virtual Status Merge(const WriteOptions& options,
                       ColumnFamilyHandle* column_family, const Slice& key,
                       const Slice& value) override;

  // must used by set skip_concurrency_control = true &&
  // skip_duplicate_key_check = true. caller must guarantees
  //  1. the key-set in the write batch do not conflict with any concurrent
  //  transaction and hence the concurrency control mechanism could be skipped
  //  for this write.
  //  2. there is no duplicate <columnfamily, key> in the write batch and any
  //  employed mechanism to handle duplicate keys could be skipped.
  using TransactionDB::Write;
  virtual Status Write(const WriteOptions& opts,
                       const TransactionDBWriteOptimizations&,
                       WriteBatch* updates) override;

  // Write the batch to the underlying DB and mark it as committed. Could be
  // used by both directly from TxnDB or through a transaction.
  Status WriteInternal(const WriteOptions& write_options, WriteBatch* batch,
                       size_t batch_cnt, GaussdbTxn* txn,
                       CommitSequenceNumber csn);

  std::string CSNLogToString();

  void GaussdbTxnRecordTick(uint32_t ticker_type) const {
    RecordTick(db_impl_->immutable_db_options_.statistics.get(), ticker_type);
  }

  // GaussdbTxnDB checkpoint do below things in order:
  //    1. recycle csnlog space by truncating it
  //    2. flush csnlog to disk
  //    3. flush memtable to disk in which wal will be recycled if needed
  //    4. compute redo log number and return
  //
  // The entry value of *redo_log_number selects the placement contract:
  //   - a real redo LSN is an ordinary online checkpoint. It keeps SSTs in
  //     their current local/remote placement and publishes a new MANIFEST.
  //   - UINT64_MAX is the offline handoff/shutdown contract. It keeps the
  //     existing remote-only barrier and migrates live local SSTs before the
  //     new MANIFEST is published.
  // recovery_in_progress takes precedence and keeps the existing recovery
  // behavior. Classification uses the entry value before any redo rewrite.
  virtual Status Checkpoint(
      uint64_t* redo_log_number,
      std::vector<ColumnFamilyHandle*> column_families,
      bool recovery_in_progress = false) override;

  SequenceNumber ComputeGlobalNonZeroSmallestSequenceNumber();

  SequenceNumber GetTruncateSequenceNumber() const;

  Status GetSortedCsnLogFiles(std::vector<std::string>& csn_log_files);

  SequenceNumber GetOldestSequenceNumber(bool calc = false);

  void UnregisterRecoveredPreparedTxn(GaussdbTxn *txn);

  AllVersionsIterator* GetAllVersionsForDelta(
      const ReadOptions& read_options,
      ColumnFamilyHandle* column_family) override;

  using TransactionDB::GetAllVersionsForDelta;

  Status EnableAutoCompactionBatched(
      const std::vector<ColumnFamilyHandle*>& column_family_handles) override;

  XlogLsn GetLastXlogLsn() const override;

  TwoPhaseTxnHandle *CreateTwoPhaseTxnHandle(Xid xid);
  void DeleteTwoPhaseHandle(TwoPhaseTxnHandle *handle);

  static Status InitCsnlogForSecondary(DB* db);

  Status GetForSecondary(const ReadOptions& options,
                         ColumnFamilyHandle* column_family,
                         const Slice& key, PinnableSlice* value);
                         
  Status ResetCsnlogCacheForSecondary();

  // This callback is to get oldest xid from application, then query
  // xid_oldest_lsn_mapping_ to get oldset lsn for compact old data
  std::function<Xid()> get_oldest_xid_callback_;

 private:
  friend class GaussdbTxnCommitPreReleaseCallback;
  friend class GaussdbTxnWritePreReleaseCallback;
  friend class GaussdbTxnSnapshotChecker;
  friend class GaussdbTxnReadCallback;
  friend class DBBasicTest_PublishedSpanCacheBusyFallsBackToCsnlog_Test;

  Transaction* BeginTransactionImpl(const WriteOptions& write_options,
                                    const TransactionOptions& txn_options,
                                    Transaction* old_txn);

  Status RollbackRecoveredTransaction(const DBImpl::RecoveredTransaction* rtxn);

  Status RecreatePreparedTxn(const DBImpl::RecoveredTransaction* rtxn,
                             SequenceNumber& min_prepared_seq);
  Status RecoverTxnsFromWal(SequenceNumber& min_prepared_seq);

  Status RecreatePreparedTxn(const TwoPhaseTxnHandle* handle,
                             SequenceNumber& min_prepared_seq);
  Status RecoverTxnsFromTwoPhaseFiles(SequenceNumber& min_prepared_seq);

  void RememberPublishedVersionSpans(
      const std::map<SequenceNumber, size_t>& spans,
      CommitSequenceNumber csn, SequenceNumber trailing_start,
      size_t trailing_count);
  void RememberPublishedSequenceList(
      const std::vector<SequenceNumber>& sequences,
      CommitSequenceNumber csn);

  void CleanRecoveredPreparedTxns();

  // Record whether there still are some recoverd prepared txns
  // Becuase after recovery, GaussdbTxnDB do not lock keys for recovered
  // prepared txns, to make concurrency control correctly, don't allow
  // BeginTransaction etc.
  // TODO(ljj): should allow read, disallow write
  std::atomic<uint64_t> recovered_prepared_txns_cnt_{0};

  port::RWMutex recovered_prepared_txns_mutex_;
  std::unordered_map<Xid, GaussdbTxn *> recovered_prepared_txns_;

  // A cache of the cf comparators
  // Thread safety: since it is a const it is safe to read it concurrently
  std::shared_ptr<std::map<uint32_t, const Comparator*>> cf_map_;
  // A cache of the cf handles
  // Thread safety: since the handle is read-only object it is a const it is
  // safe to read it concurrently
  std::shared_ptr<std::map<uint32_t, ColumnFamilyHandle*>> handle_map_;

  std::function<bool(TransactionDB*, ColumnFamilyHandle*, const Slice&)>
      rollback_deletion_type_callback_;

  // map from base transaction' pointer to it's number of derived transaction
  std::mutex derived_txns_map_mutex_;
  std::unordered_map<Transaction*, uint32_t> derived_txns_num_;

  // map transaction xid to lsn
  XidOldestLsnMapping xid_oldest_lsn_mapping_;
  bool track_data_batch_end_ = false;

  void MapDataBatchEnd(Xid xid, SequenceNumber end);

  // mutex for GaussdbTxnDB::Checkpoint
  InstrumentedMutex checkpoint_mutex_;

  struct PublishedVersionSpan {
    SequenceNumber first = 0;
    SequenceNumber last = 0;
    CommitSequenceNumber csn = kInvalidCsn;
    uint64_t publish_id = 0;
    bool valid = false;
  };
  // The cache is a bounded description of original publish groups, not a
  // second CSNLOG. Entries are immutable after publication and can be rebuilt
  // from CSNLOG when evicted.
  mutable std::mutex published_spans_mutex_;
  std::array<PublishedVersionSpan, 64> published_spans_{};
  size_t next_published_span_ = 0;
  uint64_t next_publish_id_ = 1;

  static uint64_t NewDeltaReadCacheId();
  const uint64_t delta_read_cache_id_ = NewDeltaReadCacheId();

  // manage all two phase(2PC) transactions
  TwoPhaseTxnManager two_phase_txn_mgr_;

  bool is_secondary_ = false;
};

}  // namespace ROCKSDB_NAMESPACE

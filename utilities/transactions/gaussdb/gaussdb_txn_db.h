//  Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#pragma once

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
        rollback_deletion_type_callback_(
            txn_db_options.rollback_deletion_type_callback),
        xid_oldest_lsn_mapping_(
            txn_db_options.xid_oldest_lsn_mapping_ring_buffer_size_bits,
            txn_db_options.xid_oldest_lsn_mapping_xid_step_size_bits),
        get_oldest_xid_callback_(txn_db_options.get_oldest_xid_callback) {}

  explicit GaussdbTxnDB(StackableDB* db,
                        const TransactionDBOptions& txn_db_options)
      : PessimisticTransactionDB(db, txn_db_options),
        rollback_deletion_type_callback_(
            txn_db_options.rollback_deletion_type_callback),
        xid_oldest_lsn_mapping_(
            txn_db_options.xid_oldest_lsn_mapping_ring_buffer_size_bits,
            txn_db_options.xid_oldest_lsn_mapping_xid_step_size_bits),
        get_oldest_xid_callback_(txn_db_options.get_oldest_xid_callback) {}

  virtual ~GaussdbTxnDB();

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

  virtual Iterator* NewIterator(const ReadOptions& options) override;
  virtual Iterator* NewIterator(const ReadOptions& options,
                                ColumnFamilyHandle* column_family) override;
  Iterator* NewIterator(const ReadOptions& options,
                        ColumnFamilyHandle* column_family, GaussdbTxn* txn);

  BaseInternalIterator* NewInternalIterator(const ReadOptions& read_options);
  BaseInternalIterator* NewInternalIterator(const ReadOptions& read_options,
                                            ColumnFamilyHandle* column_family);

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

  virtual std::vector<Transaction*> GetAllRecoveredPreparedTransactions()
      override;

  virtual void SetOldestXid(Xid oldestXid) override;
  Xid GetOldestXid(const Xid xmin = kInvalidXid);

  void MapXidToLsn(Xid xid, SequenceNumber lsn);

  std::shared_ptr<std::map<uint32_t, const Comparator*>> GetCFComparatorMap() {
    return cf_map_;
  }
  std::shared_ptr<std::map<uint32_t, ColumnFamilyHandle*>> GetCFHandleMap() {
    return handle_map_;
  }

  // for delta HUST, recover 
  ColumnFamilyHandle* FindColumnFamilyHandleByName(const std::string& name) const;

  void UpdateCFComparatorMap(
      const std::vector<ColumnFamilyHandle*>& handles) override;
  void UpdateCFComparatorMap(ColumnFamilyHandle* handle) override;

  // when get some key's latest commited csn using DB::Get
  // see aborted/invalid/valid csn as invisible to stop
  // to visit eariler version of this key
  inline bool GetLatestCommittedCsn(
      SequenceNumber unprepare_seq,
      CommitSequenceNumber* max_committed_csn) const {
    assert(max_committed_csn);

    CommitSequenceNumber csn;
#ifdef MOCK_LSN_CSN_LOG
    const_cast<LsnCsnLog*>(&db_impl_->lsn_csn_log_)
        ->CSNLogGetCommitSeqNo(unprepare_seq, csn);
#else
    Status s = const_cast<CSNLOGCtlData*>(&db_impl_->lsn_csn_log_)
                   ->CSNLogGetCommitSeqNo(unprepare_seq, csn);
    assert(s.ok());
#endif
    if (!CSNIsValid(csn)) {
      assert(false);
      return false;
    } else if (CSNIsAborted(csn)) {
      return false;
    } else if (CSNIsFrozen(csn)) {
      *max_committed_csn = csn;
      return true;
    }

    while (CSNIsCommitting(csn) || CSNIsInprogress(csn)) {
#ifndef NDEBUG
      if (!txn_db_options_.wait_prepared) {
        return false;
      }
#endif
      std::this_thread::yield();
#ifdef MOCK_LSN_CSN_LOG
      const_cast<LsnCsnLog*>(&db_impl_->lsn_csn_log_)
          ->CSNLogGetCommitSeqNo(unprepare_seq, csn);
#else
      const_cast<CSNLOGCtlData*>(&db_impl_->lsn_csn_log_)
          ->CSNLogGetCommitSeqNo(unprepare_seq, csn);
#endif
    }

    // double check
    if (CSNIsAborted(csn)) {
      return false;
    }

    *max_committed_csn = csn;
    return true;
  }

  inline bool IsInSnapshot(SequenceNumber unprepare_seq,
                           CommitSequenceNumber snap_csn) const {
    CommitSequenceNumber csn;
#ifdef MOCK_LSN_CSN_LOG
    const_cast<LsnCsnLog*>(&db_impl_->lsn_csn_log_)
        ->CSNLogGetCommitSeqNo(unprepare_seq, csn);
#else
    Status s = const_cast<CSNLOGCtlData*>(&db_impl_->lsn_csn_log_)
                   ->CSNLogGetCommitSeqNo(unprepare_seq, csn);
    assert(s.ok());
#endif

    assert(CSNIsValid(csn));
    if (CSNIsAborted(csn)) {
      return false;
    } else if (CSNIsFrozen(csn)) {
      return true;
    } else if (CSNIsInprogress(csn)) {
      return false;
    }

    if (CSNIsCommitting(csn)) {
        int trx_sync_timeout = txn_db_options_.transaction_sync_timeout;    // second
        assert(trx_sync_timeout >= 0 && trx_sync_timeout < INT_MAX/1000);

        int loop = 0;
        const int interval_ms = 10;
        const int max_loop = trx_sync_timeout*1000/interval_ms;

        while (CSNIsCommitting(csn)) {
#ifndef NDEBUG
          if (!txn_db_options_.wait_prepared) {
            return false;
          }
#endif

          if (loop++ >= max_loop) {
            uint64_t db_id = db_impl_->immutable_db_options_.xlog_db_id;
            txn_db_options_.transaction_sync_timeout_callback(db_id, unprepare_seq);
            ROCKS_LOG_ERROR(info_log_,
                      "db %llu sequence %llu sync time exceed %u s.",
                      db_id, unprepare_seq, trx_sync_timeout);
            return true;
          }

          std::this_thread::sleep_for(std::chrono::milliseconds(interval_ms));

#ifdef MOCK_LSN_CSN_LOG
          const_cast<LsnCsnLog*>(&db_impl_->lsn_csn_log_)
              ->CSNLogGetCommitSeqNo(unprepare_seq, csn);
#else
          const_cast<CSNLOGCtlData*>(&db_impl_->lsn_csn_log_)
              ->CSNLogGetCommitSeqNo(unprepare_seq, csn);
#endif
        }
    }

    // double check
    if (CSNIsAborted(csn)) {
      return false;
    } else if (CSNIsFrozen(csn)) {
      return true;
    }

    bool ret = GetCSN(csn) < snap_csn;
    ROCKS_LOG_DEBUG(info_log_, "IsInSnapshot return %s csn %llu snap csn %llu",
                    ret ? "true" : "false", GetCSN(csn), snap_csn);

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

  bool ShouldRollbackWithSingleDelete(ColumnFamilyHandle* column_family,
                                      const Slice& key) {
    return rollback_deletion_type_callback_
               ? rollback_deletion_type_callback_(this, column_family, key)
               : false;
  }

  // GaussdbTxnDB checkpoint do below things in order:
  //    1. recycle csnlog space by truncating it
  //    2. flush csnlog to disk
  //    3. flush memtable to disk in which wal will be recycled if needed
  //    4. compute redo log number and return
  virtual Status Checkpoint(
      uint64_t* redo_log_number,
      std::vector<ColumnFamilyHandle*> column_families) override;
  
  std::vector<Xid> TEST_DelayCheckpointTxns(XlogLsn checkpoint_redo);

  SequenceNumber ComputeGlobalNonZeroSmallestSequenceNumber();

  SequenceNumber GetTruncateSequenceNumber() const;

  Status GetSortedCsnLogFiles(std::vector<std::string>& csn_log_files);

  void TEST_SetOldestSequenceNumber(SequenceNumber oldest_lsn);
  SequenceNumber GetOldestSequenceNumber();
  SequenceNumber GetOldestSequenceNumber(Xid xid);

  void UnregisterRecoveredPreparedTxn(GaussdbTxn *txn);

  AllVersionsIterator* GetAllVersionsForCUDesc(
      const ReadOptions& read_options,
      ColumnFamilyHandle* column_family) override;

  using TransactionDB::GetAllVersionsForCUDesc;

  AllVersionsIterator* GetAllVersionsForDelta(
      const ReadOptions& read_options,
      ColumnFamilyHandle* column_family) override;

  using TransactionDB::GetAllVersionsForDelta;

  Status EnableAutoCompactionBatched(
      const std::vector<ColumnFamilyHandle*>& column_family_handles) override;

  TwoPhaseTxnHandle *CreateTwoPhaseTxnHandle(Xid xid);
  void DeleteTwoPhaseHandle(TwoPhaseTxnHandle *handle);

  std::unordered_map<Xid, TwoPhaseTxnHandle*> Test_GetTwoPhaseTxns() const;
  Status Test_GetTwoPhaseTxnFiles(std::vector<std::string>& files);

  void TEST_Crash() override;

  uint64_t FetchAddLastAllocatedSequence(uint64_t seq_inc) override;

 private:
  friend class GaussdbTxnCommitPreReleaseCallback;
  friend class GaussdbTxnWritePreReleaseCallback;
  friend class GaussdbTxnSnapshotChecker;
  friend class GaussdbTxnTestBase;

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

  void CleanRecoveredPreparedTxns();

  void RefreshOldestXid();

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

  // This callback is to get oldest xid from application, then query
  // xid_oldest_lsn_mapping_ to get oldset lsn for compact old data
  std::function<Xid()> get_oldest_xid_callback_;

  // If can not get a valid oldest xid, use init oldset lsn to compact old data
  // After recovery, use min unprepared seqs as init oldest lsn if there are
  // prepared txns, otherwise use last sequence
  // 
  // Set default value as kMinUnCommittedSeq which is safe.
  SequenceNumber init_oldest_lsn_ = kMinUnCommittedSeq;

  // mutex for GaussdbTxnDB::Checkpoint
  InstrumentedMutex checkpoint_mutex_;

  // manage all two phase(2PC) transactions
  TwoPhaseTxnManager two_phase_txn_mgr_;
};

}  // namespace ROCKSDB_NAMESPACE

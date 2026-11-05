//  Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#include "utilities/transactions/gaussdb/gaussdb_txn_db.h"

#include <chrono>
#include <unordered_map>

#include "db/arena_wrapped_db_iter.h"
#include "db/column_family.h"
#include "db/db_impl/db_impl_secondary.h"
#include "logging/logging.h"
#include "rocksdb/utilities/transaction_db.h"
#include "util/cast_util.h"
#include "utilities/transactions/gaussdb/callback.h"
#include "utilities/transactions/gaussdb/utils/all_versions_iterator_impl.h"
#include "utilities/transactions/write_prepared_txn_db.h"

namespace ROCKSDB_NAMESPACE {

namespace {
thread_local std::unordered_map<GaussdbTxnDB*, size_t> backup_publication_depth;
}  // namespace

GaussdbTxnDB::BackupPublicationScope::BackupPublicationScope(GaussdbTxnDB* db)
    : db_(db) {
  auto& depth = backup_publication_depth[db_];
  if (depth++ != 0) return;
  std::unique_lock<std::mutex> lock(db_->backup_publication_mutex_);
  if (db_->backup_publications_paused_) {
    TEST_SYNC_POINT("GaussdbTxnDB::BackupPublication:Waiting");
  }
  db_->backup_publication_cv_.wait(
      lock, [this] { return !db_->backup_publications_paused_; });
  ++db_->backup_active_publications_;
}

GaussdbTxnDB::BackupPublicationScope::~BackupPublicationScope() {
  auto it = backup_publication_depth.find(db_);
  assert(it != backup_publication_depth.end() && it->second > 0);
  if (--it->second != 0) return;
  backup_publication_depth.erase(it);
  std::lock_guard<std::mutex> lock(db_->backup_publication_mutex_);
  assert(db_->backup_active_publications_ > 0);
  --db_->backup_active_publications_;
  db_->backup_publication_cv_.notify_all();
}

Status GaussdbTxnDB::PausePublicationsForBackup(uint64_t timeout_ms) {
  if (backup_publication_depth.count(this) != 0) {
    return Status::Busy(
        "cannot acquire backup inside a transaction publication");
  }
  std::unique_lock<std::mutex> lock(backup_publication_mutex_);
  if (backup_publications_paused_) {
    return Status::Busy("a local conservative backup is already active");
  }
  backup_publications_paused_ = true;
  if (!backup_publication_cv_.wait_for(
          lock, std::chrono::milliseconds(timeout_ms),
          [this] { return backup_active_publications_ == 0; })) {
    backup_publications_paused_ = false;
    backup_publication_cv_.notify_all();
    return Status::Busy("timed out draining local transaction publications");
  }
  if (!backup_publication_failure_.ok()) {
    backup_publications_paused_ = false;
    backup_publication_cv_.notify_all();
    return Status::Aborted(
        "incomplete transaction publication; recover DB before local backup",
        backup_publication_failure_.ToString());
  }
  return Status::OK();
}

void GaussdbTxnDB::RecordIncompleteBackupPublication(const Status& error) {
  assert(!error.ok());
  std::lock_guard<std::mutex> lock(backup_publication_mutex_);
  backup_publication_failure_ = error;
}

void GaussdbTxnDB::ResumePublicationsAfterBackup() {
  std::lock_guard<std::mutex> lock(backup_publication_mutex_);
  assert(backup_publications_paused_ && backup_active_publications_ == 0);
  backup_publications_paused_ = false;
  backup_publication_cv_.notify_all();
}

GaussdbTxnDB::~GaussdbTxnDB() {
  ROCKS_LOG_INFO(info_log_, "close gaussdb txn db");
  Close();
}

Status GaussdbTxnDB::Close() {
  // At this point there could be running compaction/flush holding a
  // SnapshotChecker, which holds a pointer back to GaussdbTxnDB.
  // Make sure those jobs finished before destructing GaussdbTxnDB.
  if (!db_impl_->shutting_down_) {
    db_impl_->CancelAllBackgroundWork(true /*wait*/);
  }

  CleanRecoveredPreparedTxns();

  return Status::OK();
}

// optimize rollback transaction by update csn log
Status GaussdbTxnDB::RollbackRecoveredTransaction(
    const DBImpl::RecoveredTransaction* rtxn) {
  assert(rtxn->unprepared_);
  // for txn which has savepoints, rollbacked savepoint's batches were deleted
  // when recover wal, cause recovered txn's batches is empty
  if (rtxn->batches_.empty()) {
    return Status::OK();
  }
  // For gaussdb txn, we can assure XIDS are unique across restarts
  // we do twos thing for to-rollback txns when recovery:
  //    1. mark lsn to COMMITSEQNO_ABORTED
  //    2. mark log number written by this txn as flushed
  // Can not write rollback marker to wal(to xlog if write_wal_to_xlog is true),
  // because currently maybe in recovery in which phrase xlog writing is not
  // allowed. And no need to write rollback marker because the rollback data
  // will be compacted because it's csn is (zero and less than oldest_lsn) or
  // (aborted)

  std::map<SequenceNumber, size_t> unprep_seqs;
  std::vector<SequenceNumber> unprepare_seqs;
  for (auto it = rtxn->batches_.begin(); it != rtxn->batches_.end(); ++it) {
    SequenceNumber unprepare_seq_start = it->first;
    size_t batch_cnt = it->second.batch_cnt_;
    unprep_seqs.emplace(unprepare_seq_start, batch_cnt);
    for (size_t i = 0; i < it->second.batch_cnt_; ++i) {
      unprepare_seqs.emplace_back(unprepare_seq_start + i);
    }
  }
  AddAborted(unprepare_seqs);

  if (db_impl_->immutable_db_options().txndb_keep_min_log_policy ==
          TxnDBKeepMinLogPolicy::kKeepEarliestWalLog &&
      !rtxn->batches_.empty()) {
    // only unmark first log
    uint64_t first_log_number = rtxn->batches_.begin()->second.log_number_;
    assert(first_log_number > 0);
    db_impl_->logs_with_prep_tracker_.MarkLogAsHavingPrepSectionFlushed(
        first_log_number);
  }

  return Status::OK();
}

Status GaussdbTxnDB::RecreatePreparedTxn(
    const DBImpl::RecoveredTransaction* recovered_trx,
    SequenceNumber& min_unprepared_seq) {
  bool log_is_partial =
      (db_impl_->immutable_db_options().txndb_keep_min_log_policy !=
       TxnDBKeepMinLogPolicy::kKeepEarliestWalLog);
  assert(!recovered_trx->unprep_seqs_.empty() &&
         ((log_is_partial && recovered_trx->unprep_seqs_.size() >=
                                 recovered_trx->batches_.size()) ||
          (!log_is_partial && recovered_trx->unprep_seqs_.size() ==
                                  recovered_trx->batches_.size())));

  WriteOptions w_options;
  w_options.sync = true;
  TransactionOptions t_options;

  [[maybe_unused]] auto last_prepare_batch_cnt =
      recovered_trx->batches_.begin()->second.batch_cnt_;

  if (GetTransactionByName(recovered_trx->name_) != nullptr) {
    ROCKS_LOG_WARN(db_impl_->immutable_db_options().info_log,
                   "Transaction name [%s] is not unique.",
                   recovered_trx->name_.c_str());
    return Status::OK();
  }

  Transaction* real_trx = BeginTransactionImpl(w_options, t_options, nullptr);
  assert(real_trx);
  auto gaussdb_txn = static_cast_with_check<GaussdbTxn>(real_trx);
  gaussdb_txn->recovered_txn_ = true;

  if (!log_is_partial) {
    auto first_log_number = recovered_trx->batches_.begin()->second.log_number_;
    gaussdb_txn->SetLogNumber(first_log_number);
  }
  auto first_seq = recovered_trx->unprep_seqs_.begin()->first;
  gaussdb_txn->SetId(first_seq);

  min_unprepared_seq = std::min(min_unprepared_seq, first_seq);

  Status s = gaussdb_txn->SetName(recovered_trx->name_);
  if (!s.ok()) {
    return s;
  }
  gaussdb_txn->prepare_batch_cnt_ = recovered_trx->prepare_batch_cnt_;
  gaussdb_txn->prepare_log_number_ = recovered_trx->prepare_log_number_;
  gaussdb_txn->unprep_seqs_ = recovered_trx->unprep_seqs_;

  if (db_impl_->immutable_db_options().txndb_keep_min_log_policy ==
      TxnDBKeepMinLogPolicy::kDoNotKeepLog) {
    assert(gaussdb_txn->need_two_phase_handle_);

    gaussdb_txn->two_phase_handle_ = CreateTwoPhaseTxnHandle(gaussdb_txn->xid_);
    gaussdb_txn->two_phase_handle_->SetPreparing();
    gaussdb_txn->two_phase_handle_->SetPrepared(
        recovered_trx->prepare_log_number_, recovered_trx->unprep_seqs_);
  }

  const bool kClear = true;
  gaussdb_txn->InitWriteBatch(kClear);

  gaussdb_txn->SetState(Transaction::PREPARED);
  if (!s.ok()) {
    return s;
  }

  auto ret = recovered_prepared_txns_.emplace(gaussdb_txn->xid_, gaussdb_txn);
  assert(ret.second);
  (void)ret;
  recovered_prepared_txns_cnt_.fetch_add(1);

  return Status::OK();
}

Status GaussdbTxnDB::RecoverTxnsFromWal(SequenceNumber& min_prepared_seq) {
  // create 'real' transactions from recovered shell transactions
  auto rtxns = db_impl_->recovered_transactions();

  Status s;
  for (auto rtxn : rtxns) {
    auto recovered_trx = rtxn.second;
    assert(recovered_trx);
    assert(recovered_trx->name_.length());

    if (recovered_trx->unprepared_) {
      continue;
    }
    s = RecreatePreparedTxn(recovered_trx, min_prepared_seq);
    if (!s.ok()) {
      ROCKS_LOG_ERROR(info_log_,
                      "Recover prepared txn[%s] failed from wal, error = %s",
                      rtxn.first.c_str(), s.ToString().c_str());
      return s;
    }
  }
  assert(recovered_prepared_txns_cnt_ == recovered_prepared_txns_.size());

  // Rollback unprepared transactions.
  for (auto rtxn : rtxns) {
    auto recovered_trx = rtxn.second;
    if (recovered_trx->unprepared_) {
      s = RollbackRecoveredTransaction(recovered_trx);
      if (!s.ok()) {
        ROCKS_LOG_ERROR(
            info_log_, "Rollback recovered txn[%s] failed from wal, error = %s",
            rtxn.first.c_str(), s.ToString().c_str());
        return s;
      }
    }
  }

  return s;
}

Status GaussdbTxnDB::RecreatePreparedTxn(const TwoPhaseTxnHandle* handle,
                                         SequenceNumber& min_prepared_seq) {
  WriteOptions w_options;
  w_options.sync = true;
  TransactionOptions t_options;

  Transaction* real_trx = BeginTransactionImpl(w_options, t_options, nullptr);
  assert(real_trx);
  auto gaussdb_txn = static_cast_with_check<GaussdbTxn>(real_trx);
  gaussdb_txn->recovered_txn_ = true;

  auto first_seq = handle->unprepare_seqs.begin()->first;
  gaussdb_txn->SetId(first_seq);

  min_prepared_seq = std::min(min_prepared_seq, first_seq);

  Status s = gaussdb_txn->SetName(std::to_string(handle->xid));
  if (!s.ok()) {
    return s;
  }
  gaussdb_txn->prepare_log_number_ = handle->prepare_log_lsn;
  gaussdb_txn->unprep_seqs_ = handle->unprepare_seqs;

  gaussdb_txn->two_phase_handle_ = const_cast<TwoPhaseTxnHandle*>(handle);

  const bool kClear = true;
  gaussdb_txn->InitWriteBatch(kClear);

  gaussdb_txn->SetState(Transaction::PREPARED);
  if (!s.ok()) {
    return s;
  }

  auto ret = recovered_prepared_txns_.emplace(gaussdb_txn->xid_, gaussdb_txn);
  assert(ret.second);
  (void)ret;
  recovered_prepared_txns_cnt_.fetch_add(1);

  return Status::OK();
}

Status GaussdbTxnDB::RecoverTxnsFromTwoPhaseFiles(
    SequenceNumber& min_prepared_seq) {
  two_phase_txn_mgr_.Init(db_impl_->dbname_, db_impl_->initial_db_options_,
                          &db_impl_->lsn_csn_log_, txn_db_options_);
  Status s = two_phase_txn_mgr_.Recover();
  if (!s.ok()) {
    ROCKS_LOG_ERROR(
        info_log_,
        "Recover prepared txn from two phase files failed, error = %s",
        s.ToString().c_str());
    return s;
  }

  for (auto iter : two_phase_txn_mgr_.GetTwoPhaseTxns()) {
    s = RecreatePreparedTxn(iter.second, min_prepared_seq);
    if (!s.ok()) {
      ROCKS_LOG_ERROR(
          info_log_,
          "Recover prepared txn[%llu] failed from two phase files, error = %s",
          iter.first, s.ToString().c_str());
      return s;
    }
  }

  return s;
}

Status GaussdbTxnDB::Initialize(
    const std::vector<size_t>& compaction_enabled_cf_indices,
    const std::vector<ColumnFamilyHandle*>& handles) {
  auto dbimpl = static_cast_with_check<DBImpl>(GetRootDB());
  assert(dbimpl != nullptr);

  db_impl_->SetSnapshotChecker(new GaussdbTxnSnapshotChecker(this));

  // Secondary DB shares manifest/csnlog via OBS with the primary
  // and must not run txn recovery, WAL replay, or auto compaction enabling logic.
  // is_secondary_ is detected through the underlying DBImpl in the constructor.
  if (is_secondary_) {
    for (auto cf_ptr : handles) {
      AddColumnFamily(cf_ptr);
    }
    return Status::OK();
  }

  // A callback to commit a single sub-batch
  class CommitSubBatchPreReleaseCallback : public PreReleaseCallback {
   public:
    explicit CommitSubBatchPreReleaseCallback(GaussdbTxnDB* db) : db_(db) {}
    Status Callback([[maybe_unused]] SequenceNumber commit_seq,
                    bool is_mem_disabled __attribute__((__unused__)), uint64_t,
                    size_t /*index*/, size_t /*total*/) override {
      assert(!is_mem_disabled);
      // db_->AdvanceOldestLsn(commit_seq);
      return Status::OK();
    }

   private:
    [[maybe_unused]] GaussdbTxnDB* db_;
  };
  db_impl_->SetRecoverableStatePreReleaseCallback(
      new CommitSubBatchPreReleaseCallback(this));

  // PessimisticTransactionDB::Initialize
  for (auto cf_ptr : handles) {
    AddColumnFamily(cf_ptr);
  }
  // Verify cf options
  for (auto handle : handles) {
    ColumnFamilyDescriptor cfd;
    Status s = handle->GetDescriptor(&cfd);
    if (!s.ok()) {
      return s;
    }
    s = VerifyCFOptions(cfd.options);
    if (!s.ok()) {
      return s;
    }
  }

  // do one TruncateCSNLOG to recover truncateLsn in csnlog
  SequenceNumber truncate_seq =
      db_impl_->ComputeGlobalNonZeroSmallestSequenceNumber();

  if (truncate_seq != kMaxSequenceNumber) {
    db_impl_->lsn_csn_log_.TruncateCSNLOG(truncate_seq);
  }

  SequenceNumber min_prepared_seq = kMaxSequenceNumber;

  Status s;
  if (db_impl_->immutable_db_options().txndb_keep_min_log_policy ==
      TxnDBKeepMinLogPolicy::kDoNotKeepLog) {
    s = RecoverTxnsFromTwoPhaseFiles(min_prepared_seq);
    if (!s.ok()) {
      return s;
    }
  }

  s = RecoverTxnsFromWal(min_prepared_seq);
  if (!s.ok()) {
    return s;
  }

  dbimpl->SetGetOldestSnapshotCallback(new GaussdbTxnDBGetOldestSnapshot(this));

  // Re-enable compaction for the column families that initially had
  // compaction enabled.
  std::vector<ColumnFamilyHandle*> compaction_enabled_cf_handles;
  compaction_enabled_cf_handles.reserve(compaction_enabled_cf_indices.size());
  for (auto index : compaction_enabled_cf_indices) {
    compaction_enabled_cf_handles.push_back(handles[index]);
  }

  if (s.ok()) {
    dbimpl->DeleteAllRecoveredTransactions();

    // Compaction should start only after max_evicted_seq_ is set AND recovered
    // transactions are either added to PrepareHeap or rolled back.
    s = EnableAutoCompaction(compaction_enabled_cf_handles);
  }

  assert(recovered_prepared_txns_cnt_ == transactions_.size());

  return s;
}

Transaction* GaussdbTxnDB::BeginTransactionImpl(
    const WriteOptions& write_options, const TransactionOptions& txn_options,
    Transaction* old_txn) {
  if (txn_options.set_snapshot && txn_options.csn == kInvalidCsn) {
    ROCKS_LOG_ERROR(info_log_,
                    "Begin gaussdb transaction with set_snapshot = true but "
                    "not set a valid csn");
    return nullptr;
  }

  if (old_txn != nullptr) {
    ReinitializeTransaction(old_txn, write_options, txn_options);
    return old_txn;
  } else {
    return new GaussdbTxn(this, write_options, txn_options);
  }
}

Transaction* GaussdbTxnDB::BeginTransaction(
    const WriteOptions& write_options, const TransactionOptions& txn_options,
    Transaction* old_txn) {
  if (recovered_prepared_txns_cnt_ > 0) {
    ROCKS_LOG_ERROR(
        info_log_,
        "Can not begin new gaussdb transaction because %llu recovered "
        "prepared txns has not been cleaned",
        recovered_prepared_txns_cnt_.load());
    return nullptr;
  }

  return BeginTransactionImpl(write_options, txn_options, old_txn);
}

Transaction* GaussdbTxnDB::BeginReadOnlyDerivedTransaction(
    const TransactionOptions& txn_options, Transaction* base_txn) {
  if (base_txn == nullptr) {
    ROCKS_LOG_ERROR(
        info_log_,
        "Begin read-only derived transaction without valid base transaction");
    return nullptr;
  }

  static const WriteOptions const_write_options;
  Transaction* txn =
      new GaussdbTxn(this, const_write_options, txn_options, base_txn);
  {
    std::lock_guard<std::mutex> lock(derived_txns_map_mutex_);
    auto res = derived_txns_num_.emplace(std::make_pair(base_txn, 1));
    if (!res.second) {
      res.first->second += 1;
    }
  }

  return txn;
}

bool GaussdbTxnDB::DestructTransactionInvariantCheck(bool derived_txn,
                                                     Transaction* base_txn) {
  if (base_txn == nullptr) {
    return !derived_txn;
  }

  std::lock_guard<std::mutex> lock(derived_txns_map_mutex_);
  auto iter = derived_txns_num_.find(base_txn);
  if (iter == derived_txns_num_.end()) {
    if (derived_txn) {
      ROCKS_LOG_ERROR(info_log_,
                      "Destruct read-only derived transaction without valid "
                      "base transaction");
      return false;
    } else {
      return true;
    }
  } else {
    if (derived_txn) {
      if (iter->second < 1) {
        ROCKS_LOG_ERROR(info_log_,
                        "Destruct read-only derived transaction which has no "
                        "valid reference");
        return false;
      } else {
        iter->second -= 1;
        return true;
      }
    } else {
      bool ret = iter->second == 0;
      if (!ret) {
        ROCKS_LOG_ERROR(info_log_,
                        "Destruct base transaction which still has derived "
                        "read-only transaction");
      } else {
        derived_txns_num_.erase(iter);
      }
      return ret;
    }
  }
}

// Struct to hold ownership of snapshot and read callback for iterator cleanup.
struct GaussdbTxnDB::IteratorState {
  IteratorState(GaussdbTxnDB* txn_db, SequenceNumber sequence, SequenceNumber command_seq,
                CommitSequenceNumber csn, SequenceNumber oldest_lsn,
                GaussdbTxn* txn)
      : callback(txn_db, sequence, command_seq, csn, oldest_lsn,
                 txn ? txn->GetUnpreparedSequenceNumbers() : kEmptyUnprepSeqs,
                 txn_db->IsSecondary()) {}
  IteratorState(GaussdbTxnDB* txn_db, SequenceNumber sequence,
                CommitSequenceNumber csn, SequenceNumber oldest_lsn,
                bool reject_unresolved = false)
      : callback(txn_db, sequence, sequence, csn, oldest_lsn, kEmptyUnprepSeqs,
                 txn_db->IsSecondary(), reject_unresolved) {}
  SequenceNumber MaxVisibleSeq() { return callback.max_visible_seq(); }

  GaussdbTxnReadCallback callback;
  static const std::map<SequenceNumber, size_t> kEmptyUnprepSeqs;
};

const std::map<SequenceNumber, size_t> GaussdbTxnDB::IteratorState::kEmptyUnprepSeqs;

namespace {
// ReadCallback visibility is boolean; surface its CSNLog/unresolved-state
// error explicitly rather than silently exporting an incomplete table.
class CheckedBackupIterator final : public Iterator {
 public:
  CheckedBackupIterator(Iterator* iter, GaussdbTxnReadCallback* callback)
      : iter_(iter), callback_(callback) {}
  bool Valid() const override {
    return callback_->backup_status().ok() && iter_->Valid();
  }
  void SeekToFirst() override {
    callback_->ResetBackupStatus();
    iter_->SeekToFirst();
  }
  void SeekToLast() override {
    callback_->ResetBackupStatus();
    iter_->SeekToLast();
  }
  void Seek(const Slice& key) override {
    callback_->ResetBackupStatus();
    iter_->Seek(key);
  }
  void SeekForPrev(const Slice& key) override {
    callback_->ResetBackupStatus();
    iter_->SeekForPrev(key);
  }
  void Next() override { iter_->Next(); }
  void Prev() override { iter_->Prev(); }
  Slice key() const override { return iter_->key(); }
  Slice value() const override { return iter_->value(); }
  const WideColumns& columns() const override { return iter_->columns(); }
  Status status() const override {
    Status s = callback_->backup_status();
    return s.ok() ? iter_->status() : s;
  }

 private:
  // iter_'s registered cleanup owns callback_.
  std::unique_ptr<Iterator> iter_;
  GaussdbTxnReadCallback* callback_;
};

static void CleanupGaussdbTxnDBIterator(void* arg1, void* /*arg2*/) {
  delete reinterpret_cast<GaussdbTxnDB::IteratorState*>(arg1);
}
}  // anonymous namespace
void GaussdbTxnDB::AddCommitted(
    const std::vector<SequenceNumber>& unprepare_seqs,
    CommitSequenceNumber csn) {
  assert(!unprepare_seqs.empty());
  db_impl_->lsn_csn_log_.ExtendCSNLOG(unprepare_seqs.back());
  db_impl_->lsn_csn_log_.CSNLogSetCommitSeqNo(unprepare_seqs.data(),
                                              unprepare_seqs.size(), csn);
}

void GaussdbTxnDB::AddPrepared(
    const std::vector<SequenceNumber>& unprepare_seqs, Xid xid) {
  assert(!unprepare_seqs.empty());
  db_impl_->lsn_csn_log_.ExtendCSNLOG(unprepare_seqs.back());
  db_impl_->lsn_csn_log_.CSNLogSetCommitSeqNo(unprepare_seqs.data(),
                                              unprepare_seqs.size(),
                                              PackXidAndCommitInProgress(xid));
}

void GaussdbTxnDB::AddWritten(SequenceNumber unprepare_seq_start,
                              size_t batch_cnt, Xid xid) {
  assert(batch_cnt > 0);
  std::vector<SequenceNumber> seqs(batch_cnt);
  std::iota(seqs.begin(), seqs.end(), unprepare_seq_start);
  db_impl_->lsn_csn_log_.ExtendCSNLOG(unprepare_seq_start + batch_cnt);
  db_impl_->lsn_csn_log_.CSNLogSetCommitSeqNo(seqs.data(), seqs.size(),
                                              PackXidInProgress(xid));
}

void GaussdbTxnDB::AddWritten(const std::vector<SequenceNumber>& unprepare_seqs,
                              Xid xid) {
  assert(!unprepare_seqs.empty());
  db_impl_->lsn_csn_log_.ExtendCSNLOG(unprepare_seqs.back());
  db_impl_->lsn_csn_log_.CSNLogSetCommitSeqNo(
      unprepare_seqs.data(), unprepare_seqs.size(), PackXidInProgress(xid));
}

void GaussdbTxnDB::AddAborted(
    const std::vector<SequenceNumber>& unprepare_seqs) {
  assert(!unprepare_seqs.empty());
  db_impl_->lsn_csn_log_.ExtendCSNLOG(unprepare_seqs.back());
  db_impl_->lsn_csn_log_.CSNLogSetCommitSeqNo(
      unprepare_seqs.data(), unprepare_seqs.size(), COMMITSEQNO_ABORTED);
}

Iterator* GaussdbTxnDB::NewIterator(const ReadOptions& options,
                                    ColumnFamilyHandle* column_family) {
  if (!is_secondary_) {
    ROCKS_LOG_ERROR(info_log_,
                    "DB::NewIterator not supported in gaussdb txn db");
    return nullptr;
  }

  if (options.snapshot_csn == kInvalidCsn) {
    ROCKS_LOG_ERROR(
        info_log_,
        "GaussdbTxn secondary iterator creation must have a valid snapshot csn");
    return nullptr;
  }

  ReadOptions options_cpy = options;
  options_cpy.iterate_prev_using_seek = true;

  SequenceNumber snapshot_seq = kMaxSequenceNumber;
  CommitSequenceNumber snapshot_csn = options.snapshot_csn;
  SequenceNumber oldest_lsn = GetTruncateSequenceNumber();

  auto* cfd =
      static_cast_with_check<ColumnFamilyHandleImpl>(column_family)->cfd();
  auto* state = new IteratorState(this, snapshot_seq, /*command_seq=*/0,
                                  snapshot_csn, oldest_lsn,
                                  nullptr /*txn*/);
  auto* db_iter = db_impl_->NewIteratorImpl(
      options_cpy, cfd, state->MaxVisibleSeq(), &state->callback,
      false /*expose_blob_index*/, false /*allow_refresh*/);
  db_iter->RegisterCleanup(CleanupGaussdbTxnDBIterator, state, nullptr);
  return db_iter;
}

Iterator* GaussdbTxnDB::NewIterator(const ReadOptions& options,
                                    ColumnFamilyHandle* column_family,
                                    GaussdbTxn* txn) {
  ReadOptions options_cpy = options;
  options_cpy.iterate_prev_using_seek = true;

  constexpr bool expose_blob_index = false;
  constexpr bool allow_refresh = false;
  SequenceNumber snapshot_seq = kMaxSequenceNumber;
  SequenceNumber oldest_lsn = GetTruncateSequenceNumber();
  CommitSequenceNumber snapshot_csn = kInvalidCsn;

  // Currently, the Prev() iterator logic does not work well without snapshot
  // validation. The logic simply iterates through values of a key in
  // ascending seqno order, stopping at the first non-visible value and
  // returning the last visible value.
  //
  // For example, if snapshot sequence is 3, and we have the following keys:
  // foo: v1 1
  // foo: v2 2
  // foo: v3 3
  // foo: v4 4
  // foo: v5 5
  //
  // Then 1, 2, 3 will be visible, but 4 will be non-visible, so we return v3,
  // which is the last visible value.
  //
  // For unprepared transactions, if we have snap_seq = 3, but the current
  // transaction has unprep_seq 5, then returning the first non-visible value
  // would be incorrect, as we should return v5, and not v3. The problem is that
  // there are committed values at snapshot_seq < commit_seq < unprep_seq.
  //
  // Snapshot validation can prevent this problem by ensuring that no committed
  // values exist at snapshot_seq < commit_seq, and thus any value with a
  // sequence number greater than snapshot_seq must be unprepared values. For
  // example, if the transaction had a snapshot at 3, then snapshot validation
  // would be performed during the Put(v5) call. It would find v4, and the Put
  // would fail with snapshot validation failure.
  //
  // TODO(lth): Improve Prev() logic to continue iterating until
  // max_visible_seq, and then return the last visible value, so that this
  // restriction can be lifted.
  if (options_cpy.snapshot_csn == kInvalidCsn) {
    ROCKS_LOG_ERROR(
        info_log_,
        "GaussdbTxn iterator creation must have a valid snapshot csn");
    return nullptr;
  }
  snapshot_csn = options_cpy.snapshot_csn;
  snapshot_seq = db_->GetLatestSequenceNumber();
  SequenceNumber command_seq = snapshot_seq;
  if (txn->GetSnapshot() != NULL && options.snapshot_csn != COMMITSEQNO_INVALID) {
    command_seq = txn->GetSnapshot()->GetSequenceNumber();
  }

  auto* cfd =
      static_cast_with_check<ColumnFamilyHandleImpl>(column_family)->cfd();
  auto* state =
      new IteratorState(this, snapshot_seq, command_seq, snapshot_csn, oldest_lsn, txn);
  auto* db_iter = db_impl_->NewIteratorImpl(
      options_cpy, cfd, state->MaxVisibleSeq(), &state->callback,
      expose_blob_index, allow_refresh);
  db_iter->RegisterCleanup(CleanupGaussdbTxnDBIterator, state, nullptr);
  return db_iter;
}

Status GaussdbTxnDB::ValidateBackupReadView(
    const ReadOptions& options, const GaussdbTxn* txn,
    SequenceNumber expected_snapshot, bool local_history_pinned) const {
  if (txn == nullptr) {
    return Status::InvalidArgument("backup transaction is null");
  }
  if (txn->gaussdb_ != this) {
    return Status::InvalidArgument(
        "backup transaction belongs to a different DB");
  }
  if (txn->GetState() != Transaction::STARTED) {
    return Status::InvalidArgument(
        "GaussDB backup transaction is not active");
  }
  if (options.snapshot_csn == kInvalidCsn || options.xmin == kInvalidXid) {
    return Status::TxnSnapshotNotSet(
        "GaussDB backup read view requires snapshot_csn and xmin");
  }
  if (txn->validation_csn_ == kInvalidCsn ||
      options.snapshot_csn != txn->validation_csn_) {
    return Status::InvalidArgument(
        "GaussDB backup snapshot_csn does not match its transaction");
  }
  const Snapshot* snapshot = txn->GetSnapshot();
  if (snapshot == nullptr) {
    return Status::TxnSnapshotNotSet(
        "GaussDB backup transaction does not own a RocksDB snapshot");
  }
  if (expected_snapshot != kMaxSequenceNumber &&
      snapshot->GetSequenceNumber() != expected_snapshot) {
    return Status::Aborted("GaussDB backup snapshot changed");
  }
  if (txn->GetNumKeys() != 0 || !txn->GetUnpreparedSequenceNumbers().empty()) {
    return Status::InvalidArgument(
        "GaussDB backup transaction must not contain pending or flushed "
        "writes");
  }
  // The local provider already checked xmin on acquisition and has stopped
  // data GC since before S was taken. A subsequently advancing upstream xmin
  // does not revoke that local retention. Ordinary/upstream views still check.
  Xid oldest_xid = !local_history_pinned && get_oldest_xid_callback_
                      ? get_oldest_xid_callback_()
                                            : kInvalidXid;
  if (oldest_xid != kInvalidXid && options.xmin < oldest_xid) {
    return Status::TxnSnapshotTooOld(
        "backup xmin[" + std::to_string(options.xmin) + "] < oldestxid[" +
        std::to_string(oldest_xid) + "]");
  }
  return Status::OK();
}

Iterator* GaussdbTxnDB::NewBackupIterator(const ReadOptions& options,
                                          ColumnFamilyHandle* column_family,
                                          GaussdbTxn* txn,
                                          SequenceNumber expected_snapshot,
                                          bool reject_unresolved) {
  Status s = ValidateBackupReadView(options, txn, expected_snapshot,
                                    /*local_history_pinned=*/reject_unresolved);
  if (!s.ok()) {
    return NewErrorIterator(s);
  }
  if (column_family == nullptr ||
      (column_family->GetName() != kDefaultColumnFamilyName &&
       column_family->GetName() != "cudesc" &&
       column_family->GetName() != "delta")) {
    return NewErrorIterator(Status::InvalidArgument(
        "table backup supports only default, cudesc, and delta column "
        "families"));
  }

  auto* cfd =
      static_cast_with_check<ColumnFamilyHandleImpl>(column_family)->cfd();
  std::unique_ptr<ColumnFamilyHandle> owned_handle =
      db_impl_->GetColumnFamilyHandleUnlocked(column_family->GetID());
  if (!owned_handle ||
      static_cast_with_check<ColumnFamilyHandleImpl>(owned_handle.get())->cfd() !=
          cfd) {
    return NewErrorIterator(
        Status::InvalidArgument("backup column family belongs to another DB"));
  }

  ReadOptions options_cpy = options;
  options_cpy.iterate_prev_using_seek = true;
  constexpr bool expose_blob_index = false;
  constexpr bool allow_refresh = false;
  const SequenceNumber snapshot_seq = txn->GetSnapshot()->GetSequenceNumber();
  const SequenceNumber oldest_lsn = GetTruncateSequenceNumber();
  auto* state = new IteratorState(this, snapshot_seq, options_cpy.snapshot_csn,
                                  oldest_lsn, reject_unresolved);
  auto* db_iter = db_impl_->NewIteratorImpl(
      options_cpy, cfd, state->MaxVisibleSeq(), &state->callback,
      expose_blob_index, allow_refresh);
  db_iter->RegisterCleanup(CleanupGaussdbTxnDBIterator, state, nullptr);
  return reject_unresolved
             ? new CheckedBackupIterator(db_iter, &state->callback)
             : static_cast<Iterator*>(db_iter);
}

Status GaussdbTxnDB::Put([[maybe_unused]] const WriteOptions& options,
                         [[maybe_unused]] ColumnFamilyHandle* column_family,
                         [[maybe_unused]] const Slice& key,
                         [[maybe_unused]] const Slice& val) {
  return Status::NotSupported("DB::Put not supported in gaussdb txn db");
}

Status GaussdbTxnDB::Delete([[maybe_unused]] const WriteOptions& wopts,
                            [[maybe_unused]] ColumnFamilyHandle* column_family,
                            [[maybe_unused]] const Slice& key) {
  return Status::NotSupported("DB::Delete not supported in gaussdb txn db");
}

Status GaussdbTxnDB::SingleDelete(
    [[maybe_unused]] const WriteOptions& wopts,
    [[maybe_unused]] ColumnFamilyHandle* column_family,
    [[maybe_unused]] const Slice& key) {
  return Status::NotSupported(
      "DB::SingleDelete not supported in gaussdb txn db");
}

Status GaussdbTxnDB::Merge([[maybe_unused]] const WriteOptions& options,
                           [[maybe_unused]] ColumnFamilyHandle* column_family,
                           [[maybe_unused]] const Slice& key,
                           [[maybe_unused]] const Slice& value) {
  return Status::NotSupported("DB::Merge not supported in gaussdb txn db");
}

Status GaussdbTxnDB::Write(const WriteOptions& opts,
                           const TransactionDBWriteOptimizations& optimizations,
                           WriteBatch* updates) {
  if (optimizations.skip_concurrency_control &&
      optimizations.skip_duplicate_key_check) {
    // Skip locking the rows
    const size_t UNKNOWN_BATCH_CNT = 0;
    const size_t ONE_BATCH_CNT = 1;
    const size_t batch_cnt = optimizations.skip_duplicate_key_check
                                 ? ONE_BATCH_CNT
                                 : UNKNOWN_BATCH_CNT;
    GaussdbTxn* NO_TXN = nullptr;
    return WriteInternal(opts, updates, batch_cnt, NO_TXN,
                         COMMITSEQNO_FIRST_NORMAL);
  }

  return Status::InvalidArgument("GaussdbTxnDB write without valid options");
}

Status GaussdbTxnDB::WriteInternal(const WriteOptions& write_options_orig,
                                   WriteBatch* batch, size_t batch_cnt,
                                   GaussdbTxn* txn, CommitSequenceNumber csn) {
  BackupPublicationScope backup_publication(this);
  ROCKS_LOG_DETAILS(db_impl_->immutable_db_options().info_log,
                    "CommitBatchInternal");
  if (batch->Count() == 0) {
    // Otherwise our 1 seq per batch logic will break since there is no seq
    // increased for this batch.
    return Status::OK();
  }

  if (write_options_orig.protection_bytes_per_key > 0) {
    auto s = WriteBatchInternal::UpdateProtectionInfo(
        batch, write_options_orig.protection_bytes_per_key);
    if (!s.ok()) {
      return s;
    }
  }

  if (batch_cnt == 0) {  // not provided, then compute it
    // TODO(myabandeh): add an option to allow user skipping this cost
    SubBatchCounter counter(*GetCFComparatorMap());
    auto s = batch->Iterate(&counter);
    if (!s.ok()) {
      return s;
    }
    batch_cnt = counter.BatchCount();
    GaussdbTxnRecordTick(TXN_DUPLICATE_KEY_OVERHEAD);
    ROCKS_LOG_DETAILS(info_log_, "Duplicate key overhead: %" PRIu64 " batches",
                      static_cast<uint64_t>(batch_cnt));
  }
  assert(batch_cnt);

  bool do_one_write = !db_impl_->immutable_db_options().two_write_queues;
  WriteOptions write_options(write_options_orig);

  std::map<SequenceNumber, size_t> unprep_seqs;
  TransactionName txn_name("dummy");
  Xid xid_ = kInvalidXid;
  if (txn != nullptr) {
    unprep_seqs = txn->unprep_seqs_;
    txn_name = txn->name_;
    xid_ = txn->xid_;
  }
  // NOTICE: because the seq of writebatch is allocated only after it's
  // written to wal, unprep_seqs does not include seq of data in commit batch
  // insert [kDisableGlobalSequenceNumber, batch_cnt] into unprep_seqs to write
  // a placeholder lsn with commit marker into wal, which will be used in
  // recover after write to batch, erase it to do not write it to csnlog
  auto ret = unprep_seqs.emplace(
      std::make_pair(kDisableGlobalSequenceNumber, batch_cnt));
  assert(ret.second);
  (void)ret;
  auto s = WriteBatchInternal::MarkCommitXIDAndCSNAndLSN(batch, txn_name, csn,
                                                         unprep_seqs);
  assert(s.ok());
  unprep_seqs.erase(kDisableGlobalSequenceNumber);

  const bool DISABLE_MEMTABLE = true;
  const uint64_t no_log_ref = 0;
  uint64_t seq_used = kMaxSequenceNumber;
  [[maybe_unused]] const size_t ZERO_PREPARES = 0;
  const bool kSeperatePrepareCommitBatches = true;
  // Since this is not 2pc, there is no need for AddPrepared but having it in
  // the PreReleaseCallback enables an optimization.
  GaussdbTxnCommitPreReleaseCallback update_lsn_log(
      this, db_impl_, unprep_seqs, batch_cnt, do_one_write, csn);
  GaussdbTxnWritePreReleaseCallback push_lsn_log(
      this, db_impl_, batch_cnt,
      db_impl_->immutable_db_options().two_write_queues,
      !kSeperatePrepareCommitBatches, false, {}, xid_, nullptr);
  PreReleaseCallback* pre_release_callback;
  if (do_one_write) {
    pre_release_callback = &update_lsn_log;
  } else {
    pre_release_callback = &push_lsn_log;
  }
  s = db_impl_->WriteImpl(write_options, batch, nullptr, nullptr, no_log_ref,
                          !DISABLE_MEMTABLE, &seq_used, batch_cnt,
                          pre_release_callback);
  assert(!s.ok() || seq_used != kMaxSequenceNumber);
  uint64_t prepare_seq = seq_used;
  if (txn != nullptr) {
    txn->SetId(prepare_seq);
  }
  if (!s.ok()) {
    return s;
  }
  if (do_one_write) {
    return s;
  }  // else do the 2nd write for commit
  TEST_SYNC_POINT("Before::GaussdbTxnDB::WriteInternal::2ndwrite1");
  TEST_SYNC_POINT("Before::GaussdbTxnDB::WriteInternal::2ndwrite2");

  ROCKS_LOG_DETAILS(db_impl_->immutable_db_options().info_log,
                    "CommitBatchInternal 2nd write prepare_seq: %" PRIu64,
                    prepare_seq);
  // Commit the batch by writing an empty batch to the 2nd queue that will
  // release the commit sequence number to readers.
  std::map<SequenceNumber, size_t> commit_batch_unprep_seq = {
      {prepare_seq, batch_cnt}};
  GaussdbTxnCommitPreReleaseCallback publish_seq(
      this, db_impl_, commit_batch_unprep_seq, 0, true, csn);
  WriteBatch empty_batch;
  write_options.disableWAL = true;
  write_options.sync = false;
  const size_t ONE_BATCH = 1;  // Just to inc the seq
  s = db_impl_->WriteImpl(write_options, &empty_batch, nullptr, nullptr,
                          no_log_ref, DISABLE_MEMTABLE, &seq_used, ONE_BATCH,
                          &publish_seq);
  assert(!s.ok() || seq_used != kMaxSequenceNumber);
  return s;
}

std::string GaussdbTxnDB::CSNLogToString() {
  return db_impl_->lsn_csn_log_.ToString();
}

std::vector<Transaction*> GaussdbTxnDB::GetAllRecoveredPreparedTransactions() {
  std::vector<Transaction*> recoverd_prepared_txns;

  {
    ReadLock lock(&recovered_prepared_txns_mutex_);
    for (auto it = recovered_prepared_txns_.begin();
         it != recovered_prepared_txns_.end(); ++it) {
      GaussdbTxn* txn = it->second;
      assert(txn->recovered_txn_ && txn->GetState() == Transaction::PREPARED);
      recoverd_prepared_txns.push_back(txn);
    }
  }

  assert(recoverd_prepared_txns.size() == recovered_prepared_txns_cnt_);
  return recoverd_prepared_txns;
}

void GaussdbTxnDB::UpdateCFComparatorMap(
    const std::vector<ColumnFamilyHandle*>& handles) {
  auto cf_map = new std::map<uint32_t, const Comparator*>();
  auto handle_map = new std::map<uint32_t, ColumnFamilyHandle*>();
  for (auto h : handles) {
    auto id = h->GetID();
    const Comparator* comparator = h->GetComparator();
    (*cf_map)[id] = comparator;
    if (id != 0) {
      (*handle_map)[id] = h;
    } else {
      // The pointer to the default cf handle in the handles will be deleted.
      // Use the pointer maintained by the db instead.
      (*handle_map)[id] = DefaultColumnFamily();
    }
  }
  cf_map_.reset(cf_map);
  handle_map_.reset(handle_map);
}

void GaussdbTxnDB::UpdateCFComparatorMap(ColumnFamilyHandle* h) {
  auto old_cf_map_ptr = cf_map_.get();
  assert(old_cf_map_ptr);
  auto cf_map = new std::map<uint32_t, const Comparator*>(*old_cf_map_ptr);
  auto old_handle_map_ptr = handle_map_.get();
  assert(old_handle_map_ptr);
  auto handle_map =
      new std::map<uint32_t, ColumnFamilyHandle*>(*old_handle_map_ptr);
  auto id = h->GetID();
  const Comparator* comparator = h->GetComparator();
  (*cf_map)[id] = comparator;
  (*handle_map)[id] = h;
  cf_map_.reset(cf_map);
  handle_map_.reset(handle_map);
}

void GaussdbTxnDB::MapXidToLsn(Xid xid, SequenceNumber lsn) {
  xid_oldest_lsn_mapping_.MapXidToLsn(xid, lsn);
}

Status GaussdbTxnDB::Checkpoint(
    uint64_t* redo_log_number, std::vector<ColumnFamilyHandle*> column_families,
    bool recovery_in_progress) {
  if (!db_impl_->opened_successfully_) {
    return Status::TryAgain("GaussdbTxnDB not open");
  }

  if (db_impl_->closed_) {
    return Status::IOError("GaussdbTxnDB already closed");
  }

  InstrumentedMutexLock checkpoint_lock_guard(&checkpoint_mutex_);

  // if do not keep log, must transfer prepared txn state to files during
  // checkpoint, otherwise will lost prepare txns after recover.
  //
  // delay checkpoint because some transactions are in critical sections:
  //  1. txn prepare: write prepare log, update csnlog
  //  2. txn commit: write commit log, update csnlog
  // don't make checkpoint hold lock as txn prepare/commit do for less lock
  // contention; so delay checkpoint explictly to make checkpoint see complete
  // 1/2, then recover starting from checkpoint redo will see recovered txn
  // states correctly
  TxnDBKeepMinLogPolicy min_log_policy =
      db_impl_->immutable_db_options().txndb_keep_min_log_policy;
  if (min_log_policy == TxnDBKeepMinLogPolicy::kDoNotKeepLog) {
    assert(*redo_log_number != kInvalidXlogLsn);

    two_phase_txn_mgr_.DelayCheckpoint(*redo_log_number);
  }

  // step1: truncate csnlog
  SequenceNumber truncate_seq =
      db_impl_->ComputeGlobalNonZeroSmallestSequenceNumber();
  if (truncate_seq != kMaxSequenceNumber) {
    db_impl_->lsn_csn_log_.TruncateCSNLOG(truncate_seq);
  }

  // step2: flush csnlog
  db_impl_->lsn_csn_log_.CheckPointCSNLOG();

  // step3: flush memtable
  FlushOptions flushOptions;
  // make checkpoint don't wait write stall
  flushOptions.allow_write_stall = true;
  Status s = db_impl_->Flush(flushOptions, column_families);
  if (!s.ok()) {
    return s;
  }

  if (min_log_policy == TxnDBKeepMinLogPolicy::kDoNotKeepLog) {
    // step4: checkpoint two phase txns
    s = two_phase_txn_mgr_.CheckpointTwoPhaseTxns(*redo_log_number);
  } else {
    // step4: compute redo log point
    *redo_log_number =
        db_impl_->logs_with_prep_tracker_.FindMinLogContainingOutstandingPrep();
  }

  if (!s.ok()) {
    return s;
  }

  if (!recovery_in_progress) {
    s = db_impl_->CheckpointNewManifest();
  }

  return s;
}

SequenceNumber GaussdbTxnDB::ComputeGlobalNonZeroSmallestSequenceNumber() {
  return db_impl_->ComputeGlobalNonZeroSmallestSequenceNumber();
}

SequenceNumber GaussdbTxnDB::GetTruncateSequenceNumber() const {
  return db_impl_->lsn_csn_log_.GetTruncateLsn();
}

Status GaussdbTxnDB::GetSortedCsnLogFiles(
    std::vector<std::string>& csn_log_files) {
  return db_impl_->lsn_csn_log_.GetSortedCsnLogFiles(csn_log_files);
}

SequenceNumber GaussdbTxnDB::GetOldestSequenceNumber(bool calc) {
  SequenceNumber lastSeq = 0;
  if (db_impl_->versions_ != NULL) {
    lastSeq = db_impl_->versions_->LastSequence();
  }
  if (lastSeq == 0) {
    return kMinUnCommittedSeq;
  } else {
    return xid_oldest_lsn_mapping_.GetOldestLsn(lastSeq, calc);
  }
}

void GaussdbTxnDB::UnregisterRecoveredPreparedTxn(GaussdbTxn* txn) {
  assert(recovered_prepared_txns_cnt_ > 0);

  {
    WriteLock lock(&recovered_prepared_txns_mutex_);
    size_t cnt = recovered_prepared_txns_.erase(txn->xid_);
    assert(cnt == 1);
    (void)cnt;
  }

  recovered_prepared_txns_cnt_.fetch_sub(1);

  ROCKS_LOG_INFO(info_log_,
                 "One of recovered prepared txns [xid=%llu] has been cleaned, "
                 "%llu left to be clean",
                 txn->xid_, recovered_prepared_txns_cnt_.load());
}

void GaussdbTxnDB::CleanRecoveredPreparedTxns() {
  assert(recovered_prepared_txns_cnt_ == recovered_prepared_txns_.size());
  if (recovered_prepared_txns_cnt_ == 0) {
    return;
  }

  {
    WriteLock lock(&recovered_prepared_txns_mutex_);
    for (auto iter : recovered_prepared_txns_) {
      GaussdbTxn* txn = iter.second;
      ROCKS_LOG_INFO(
          info_log_,
          "recovered prepared txn [xid=%llu, state=%u] has been cleaned",
          iter.first, txn->GetState());
      txn->recovered_txn_ = false;
    }
    ROCKS_LOG_INFO(info_log_, "%llu recovered prepared txn has been cleaned",
                   recovered_prepared_txns_cnt_.load());
    recovered_prepared_txns_.clear();
    recovered_prepared_txns_cnt_.store(0);
  }
}

AllVersionsIterator* GaussdbTxnDB::GetAllVersionsForDelta(
    const ReadOptions& read_options, ColumnFamilyHandle* column_family) {
  if (read_options.xmin == kInvalidXid) {
    ROCKS_LOG_ERROR(info_log_,
                    "GaussdbTxnDB GetAllVersionsForDelta must set xmin");
    return nullptr;
  }

  return new AllVersionsIteratorForDelta(this, column_family, &read_options);
}

Status GaussdbTxnDB::EnableAutoCompactionBatched(
    const std::vector<ColumnFamilyHandle*>& column_family_handles) {
  return db_impl_->EnableAutoCompactionBatched(column_family_handles);
}

XlogLsn GaussdbTxnDB::GetLastXlogLsn() const {
  auto* vset = db_impl_->GetVersionSet();
  if (!vset) {
    return kInvalidXlogLsn;
  }
  return vset->last_xlog_lsn_;
}

TwoPhaseTxnHandle* GaussdbTxnDB::CreateTwoPhaseTxnHandle(Xid xid) {
  return two_phase_txn_mgr_.CreateTwoPhaseTxnHandle(xid);
}

void GaussdbTxnDB::DeleteTwoPhaseHandle(TwoPhaseTxnHandle* handle) {
  assert(handle);

  return two_phase_txn_mgr_.DeleteTwoPhaseHandle(handle);
}

Status GaussdbTxnDB::InitCsnlogForSecondary(DB* db) {
  DBImpl* db_impl = static_cast_with_check<DBImpl>(db);
  return db_impl->InitCsnlog();
}

Status GaussdbTxnDB::ResetCsnlogCacheForSecondary() {
  return db_impl_->ResetCsnlogCache();
}

Status GaussdbTxnDB::GetForSecondary(const ReadOptions& options,
                                     ColumnFamilyHandle* column_family,
                                     const Slice& key,
                                     PinnableSlice* value) {
  if (options.snapshot_csn == kInvalidCsn) {
    return Status::TxnSnapshotNotSet(
        "GaussdbTxnDB GetForSecondary must set snapshot_csn");
  }

  SequenceNumber snapshot_seq = db_->GetLatestSequenceNumber();
  CommitSequenceNumber snapshot_csn = options.snapshot_csn;
  SequenceNumber oldest_lsn = GetTruncateSequenceNumber();

  GaussdbTxnReadCallback callback(this, snapshot_seq, /*command_seq=*/0,
                                  snapshot_csn, oldest_lsn,
                                  GaussdbTxnDB::IteratorState::kEmptyUnprepSeqs,
                                  /*is_secondary=*/true);

  DBImpl::GetImplOptions get_impl_options;
  get_impl_options.column_family = column_family;
  get_impl_options.value = value;
  get_impl_options.callback = &callback;
  // Call base DBImpl::GetImpl (db_impl_ is DBImpl*, so non-virtual resolution
  // lands on the base version that accepts GetImplOptions.callback).
  return db_impl_->GetImpl(options, key, get_impl_options);
}

Status InitCsnlogForSecondary(DB* db) {
  return GaussdbTxnDB::InitCsnlogForSecondary(db);
}

Status GetForSecondary(DB* db, const ReadOptions& options,
                       ColumnFamilyHandle* column_family, const Slice& key,
                       PinnableSlice* value) {
  GaussdbTxnDB* txn_db = db == nullptr ? nullptr : db->GetGaussdbTxnDB();
  if (txn_db == nullptr) {
    return Status::InvalidArgument("db is not GaussdbTxnDB");
  }
  return txn_db->GetForSecondary(options, column_family, key, value);
}

Status ResetCsnlogCacheForSecondary(DB* db) {
  GaussdbTxnDB* txn_db = db == nullptr ? nullptr : db->GetGaussdbTxnDB();
  if (txn_db == nullptr) {
    return Status::InvalidArgument("db is not GaussdbTxnDB");
  }
  return txn_db->ResetCsnlogCacheForSecondary();
}

}  // namespace ROCKSDB_NAMESPACE

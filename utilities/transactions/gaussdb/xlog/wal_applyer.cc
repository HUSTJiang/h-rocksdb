#include "utilities/transactions/gaussdb/xlog/wal_applyer.h"

#include "db/write_batch_internal.h"
#include "logging/logging.h"
#include "rocksdb/write_batch.h"
#include "utilities/transactions/gaussdb/gaussdb_utils.h"
#include "utilities/transactions/gaussdb/lsn_csn_log.h"

namespace ROCKSDB_NAMESPACE {

WalApplyerHandler::WalApplyerHandler(CSNLOGCtlData* lsn_csn_log)
    : Handler(), lsn_csn_log_(lsn_csn_log) {}

WalApplyerHandler::~WalApplyerHandler() {
  lsn_csn_log_ = nullptr;
}

Status WalApplyerHandler::PutCF([[maybe_unused]]uint32_t cf, [[maybe_unused]]const Slice& key,
                                [[maybe_unused]]const Slice& value) {
  return Status::OK();
}

Status WalApplyerHandler::MergeCF([[maybe_unused]]uint32_t cf, [[maybe_unused]]const Slice& key,
                                  [[maybe_unused]]const Slice& value) {
  return Status::OK();
}

Status WalApplyerHandler::MarkNoop(bool) { return Status::OK(); }

Status WalApplyerHandler::DeleteCF([[maybe_unused]]uint32_t cf, [[maybe_unused]]const Slice& key) {
  return Status::OK();
}

Status WalApplyerHandler::SingleDeleteCF([[maybe_unused]]uint32_t cf, [[maybe_unused]]const Slice& key) {
  return Status::OK();
}

Status WalApplyerHandler::DeleteRangeCF([[maybe_unused]]uint32_t cf, [[maybe_unused]]const Slice& begin_key,
                                        [[maybe_unused]]const Slice& end_key) {
  return Status::OK();
}

Status WalApplyerHandler::MarkBeginPrepare([[maybe_unused]]bool unprepare) {
  return Status::OK();
}

Status WalApplyerHandler::MarkEndPrepare([[maybe_unused]]const Slice& xid) {
  return Status::OK();
}

Status WalApplyerHandler::MarkRollback([[maybe_unused]]const Slice& xid) {
  return Status::OK();
}

Status WalApplyerHandler::MarkCommit([[maybe_unused]]const Slice& xid) { return Status::OK(); }

Status WalApplyerHandler::MarkCommitWithTimestamp([[maybe_unused]]const Slice& xid,
                                                  [[maybe_unused]]const Slice& commit_ts) {
  return Status::OK();
}

Status WalApplyerHandler::MarkEndPrepareXIDAndLSN(
    const Slice& xid, const std::map<SequenceNumber, size_t>& unprep_seqs) {
  Xid tmp_xid = kInvalidXid;
  Status s = ParseXid(xid, tmp_xid);
  if (!s.ok()) {
    return s;
  }

  return ApplyToCsnlog(unprep_seqs, PackXidAndCommitInProgress(tmp_xid));
}

Status WalApplyerHandler::MarkCommitXIDAndCSNAndLSN(
    [[maybe_unused]]const Slice& xid, CommitSequenceNumber csn,
    const std::map<SequenceNumber, size_t>& unprep_seqs) {
  return ApplyToCsnlog(unprep_seqs, csn);
}

Status WalApplyerHandler::MarkRollbackXIDAndLSN(
    [[maybe_unused]]const Slice& xid, const std::map<SequenceNumber, size_t>& unprep_seqs) {
  return ApplyToCsnlog(unprep_seqs, COMMITSEQNO_ABORTED);
}

Status WalApplyerHandler::MarkRollbackToSavePointXIDAndLSN(
    [[maybe_unused]]const Slice& xid, const std::map<SequenceNumber, size_t>& unprep_seqs) {
  return ApplyToCsnlog(unprep_seqs, COMMITSEQNO_ABORTED);
}

WriteBatch::Handler::OptionState WalApplyerHandler::WriteAfterCommit() const {
  return Handler::OptionState::kDisabled;
}

Status WalApplyerHandler::ApplyToCsnlog(
    const std::map<SequenceNumber, size_t>& unprep_seqs,
    CommitSequenceNumber csn) {
  assert(lsn_csn_log_);

  std::vector<SequenceNumber> unprepare_seqs;
  for (const auto& s : unprep_seqs) {
    for (size_t i = 0; i < s.second; i++) {
      unprepare_seqs.emplace_back(s.first + i);
    }
  }
  lsn_csn_log_->ExtendCSNLOG(unprepare_seqs.back());
  return lsn_csn_log_->CSNLogSetCommitSeqNo(unprepare_seqs.data(),
                                            unprepare_seqs.size(), csn);
}

WalApplyerHandlerWithTwoPhaseTxn::WalApplyerHandlerWithTwoPhaseTxn(
    CSNLOGCtlData* lsn_csn_log, TwoPhaseTxnManager* two_phase_txn_mgr,
    XlogLsn log_number)
    : WalApplyerHandler(lsn_csn_log),
      two_phase_txn_mgr_(two_phase_txn_mgr),
      log_number_(log_number) {}

WalApplyerHandlerWithTwoPhaseTxn::~WalApplyerHandlerWithTwoPhaseTxn() {
  two_phase_txn_mgr_ = nullptr;
}

void WalApplyerHandlerWithTwoPhaseTxn::DeleteTwoPhaseTxn(TwoPhaseTxnHandle* handle,
                                          bool finished) {
  assert(handle);

  if (finished) {
    assert(handle->IsFinished());
    // do nothing, all done during commit callback
  } else {
    assert(!handle->IsFinished());
    handle->SetRollbacked();
  }

  two_phase_txn_mgr_->DeleteTwoPhaseHandle(handle);
}

void WalApplyerHandlerWithTwoPhaseTxn::DeleteRollbackedTwoPhaseTxn(Xid xid) {
  TwoPhaseTxnHandle* handle = two_phase_txn_mgr_->GetTwoPhaseTxnHandle(xid);
  if (handle) {
    assert(handle->state == TwoPhaseTxnState::Prepared);
    handle->SetRollbacked();

    two_phase_txn_mgr_->DeleteTwoPhaseHandle(handle);
  }
}

Status WalApplyerHandlerWithTwoPhaseTxn::MarkEndPrepareXIDAndLSN(
    const Slice& xid, const std::map<SequenceNumber, size_t>& unprep_seqs) {
  Xid tmp_xid = kInvalidXid;
  Status s = ParseXid(xid, tmp_xid);
  if (!s.ok()) {
    return s;
  }

  TwoPhaseTxnHandle* handle = two_phase_txn_mgr_->GetTwoPhaseTxnHandle(tmp_xid);
  if (handle) {
    assert(TwoPhaseTxnIsFinished(handle->state) || handle->state == TwoPhaseTxnState::Prepared);
    return Status::OK();
  }

  handle = two_phase_txn_mgr_->CreateTwoPhaseTxnHandle(tmp_xid);
  assert(handle);
  handle->SetPreparing();

  s = ApplyToCsnlog(unprep_seqs, PackXidAndCommitInProgress(tmp_xid));
  if (!s.ok()) {
    DeleteTwoPhaseTxn(handle, false);
    return s;
  }

  assert(log_number_ != kInvalidXlogLsn);
  handle->SetPrepared(log_number_, unprep_seqs);

  return s;
}

Status WalApplyerHandlerWithTwoPhaseTxn::MarkCommitXIDAndCSNAndLSN(
    const Slice& xid, CommitSequenceNumber csn,
    const std::map<SequenceNumber, size_t>& unprep_seqs) {
  Xid tmp_xid = kInvalidXid;
  Status s = ParseXid(xid, tmp_xid);
  if (!s.ok()) {
    return s;
  }

  TwoPhaseTxnHandle* handle = two_phase_txn_mgr_->GetTwoPhaseTxnHandle(tmp_xid);
  if (UNLIKELY(handle == nullptr)) {
    s = ApplyToCsnlog(unprep_seqs, csn);
    two_phase_txn_mgr_->DeleteTwoPhaseXid(tmp_xid);
    return s;
  }

  assert(handle);
  assert(handle->state == TwoPhaseTxnState::Prepared);
  handle->SetCommitting();

  s = ApplyToCsnlog(unprep_seqs, csn);
  if (!s.ok()) {
    DeleteTwoPhaseTxn(handle, false);
    return s;
  }

  assert(log_number_ != kInvalidXlogLsn);
  handle->SetCommitted(log_number_);
  DeleteTwoPhaseTxn(handle, true);

  return s;
}

Status WalApplyerHandlerWithTwoPhaseTxn::MarkRollbackXIDAndLSN(
    const Slice& xid, const std::map<SequenceNumber, size_t>& unprep_seqs) {
  Xid tmp_xid = kInvalidXid;
  Status s = ParseXid(xid, tmp_xid);
  if (!s.ok()) {
    return s;
  }

  s = ApplyToCsnlog(unprep_seqs, COMMITSEQNO_ABORTED);

  DeleteRollbackedTwoPhaseTxn(tmp_xid);
  return s;
}

WalApplyer::WalApplyer() {}
WalApplyer::~WalApplyer() {}

Status WalApplyer::Open(const std::string& dbname,
                        const DBOptions& db_options,
                        const TransactionDBOptions& txn_db_options) {
  Status s = OpenCsnlog(dbname, db_options);
  if (!s.ok()) {
    return s;
  }

  need_two_phase_txn_mgr_ = db_options.txndb_keep_min_log_policy ==
                            TxnDBKeepMinLogPolicy::kDoNotKeepLog;
  if (need_two_phase_txn_mgr_) {
    two_phase_txn_mgr_.Init(dbname, db_options, &lsn_csn_log_, txn_db_options);
    return two_phase_txn_mgr_.Recover();
  }

  return s;
}

Status WalApplyer::Close() { return CloseCsnlog(); }

Status WalApplyer::ApplyWal(const Slice& record, XlogLsn log_number) {
  WriteBatch wb;
  Status s = WriteBatchInternal::SetContents(&wb, record);
  if (!s.ok()) {
    return s;
  }

  if (need_two_phase_txn_mgr_) {
    WalApplyerHandlerWithTwoPhaseTxn handler(&lsn_csn_log_, &two_phase_txn_mgr_,
                                             log_number);
    s = wb.Iterate(&handler);
  } else {
    WalApplyerHandler handler(&lsn_csn_log_);
    s = wb.Iterate(&handler);
  }

  return s;
}

Status WalApplyer::OpenCsnlog(const std::string& dbname,
                              const DBOptions& db_options) {
  std::string csn_log_dir = dbname + "/" + CSN_LOG_DIR;
  const std::shared_ptr<FileSystem>& fs = db_options.env->GetFileSystem();
  std::shared_ptr<Logger> logger = db_options.info_log;
  IOOptions io_opts;
  Status s = fs->FileExists(csn_log_dir, io_opts, nullptr);
  if (s.ok()) {
    lsn_csn_log_.Init(csn_log_dir.c_str(), &db_options);
    SequenceNumber max_written_lsn = 0;
    s = lsn_csn_log_.RecoverMaxWrittenLsn(max_written_lsn);
    if (!s.ok()) {
      ROCKS_LOG_ERROR(logger,
                      "recover max lsn from csn log [%s] failed, error=%s",
                      csn_log_dir.c_str(), s.ToString().c_str());
      return s;
    }
    lsn_csn_log_.StartupCSNLOG(max_written_lsn);
  } else if (s.IsNotFound()) {
    s = fs->CreateDir(csn_log_dir, io_opts, nullptr);
    if (!s.ok()) {
      ROCKS_LOG_ERROR(logger, "Create csn log dir [%s] failed, error=%s",
                      csn_log_dir.c_str(), s.ToString().c_str());
      return s;
    }
    ROCKS_LOG_INFO(logger, "Create csn log dir [%s] ok", csn_log_dir.c_str());
    lsn_csn_log_.Init(csn_log_dir.c_str(), &db_options);
    lsn_csn_log_.BootStrapCSNLOG();
  } else {
    return s;
  }

  return Status::OK();
}

Status WalApplyer::CloseCsnlog() {
  lsn_csn_log_.ShutdownCSNLOG();
  return Status::OK();
}

CSNLOGCtlData& WalApplyer::GetCsnlog() { return lsn_csn_log_; }

TwoPhaseTxnManager& WalApplyer::GetTwoPhaseTxnManager() {
  return two_phase_txn_mgr_;
}

}  // namespace ROCKSDB_NAMESPACE

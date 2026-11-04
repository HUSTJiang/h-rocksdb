#include "utilities/transactions/gaussdb/xlog/xlog_applyer_impl.h"

#include "db/db_impl/db_impl.h"
#include "logging/logging.h"
#include "rocksdb/gaussdb/dump_write_batch.h"

namespace ROCKSDB_NAMESPACE {

XlogApplyerImpl::XlogApplyerImpl(const DBOptions& db_options,
                                 const std::string& dbname, bool own_info_log)
    : dbname_(dbname),
      db_options_(db_options),
      txn_db_options_(),
      immutable_db_options_(db_options_),
      file_options_(db_options),
      own_info_log_(own_info_log),
      env_(db_options.env),
      fs_(env_->GetFileSystem()),
      manifest_applyer_(&immutable_db_options_, file_options_, dbname),
      closed_(false) {}

XlogApplyerImpl::XlogApplyerImpl(const DBOptions& db_options,
                                 const TransactionDBOptions& txn_db_options,
                                 const std::string& dbname, bool own_info_log)
    : dbname_(dbname),
      db_options_(db_options),
      txn_db_options_(txn_db_options),
      immutable_db_options_(db_options_),
      file_options_(db_options),
      own_info_log_(own_info_log),
      env_(db_options.env),
      fs_(env_->GetFileSystem()),
      manifest_applyer_(&immutable_db_options_, file_options_, dbname),
      closed_(false) {}

XlogApplyerImpl::~XlogApplyerImpl() {
  if (closed_) {
    return;
  }

  closed_ = true;

  Close().PermitUncheckedError();
}

std::string XlogApplyerImpl::GetDbName() const { return dbname_; }

std::shared_ptr<Logger> XlogApplyerImpl::GetLogger() {
  return db_options_.info_log;
}

Env* XlogApplyerImpl::GetEnv() { return db_options_.env; }

IOStatus XlogApplyerImpl::InitDirectory() {
  return DBImpl::CreateAndNewDirectory(fs_.get(), dbname_, &db_dir_);
}

Status XlogApplyerImpl::Open() {
  IOStatus io_s = InitDirectory();
  if (!io_s.ok()) {
    return io_s;
  }

  Status s = manifest_applyer_.Open();
  if (!s.ok()) {
    return s;
  }

  s = wal_applyer_.Open(dbname_, db_options_, txn_db_options_);
  return s;
}

Status XlogApplyer::Open(const DBOptions& db_options, const std::string& dbname,
                         XlogApplyer** ptr) {
  return Open(db_options, TransactionDBOptions(), dbname, ptr);
}

Status XlogApplyer::Open(const DBOptions& db_options,
                         const TransactionDBOptions& txn_db_options,
                         const std::string& dbname, XlogApplyer** ptr) {
  assert(ptr);
  *ptr = nullptr;

  DBOptions result(db_options);

  if (result.env == nullptr) {
    result.env = Env::Default();
  }

  bool own_info_log = false;
  if (result.info_log == nullptr) {
    Status s = CreateLoggerFromOptions(dbname, result, &result.info_log);
    if (!s.ok()) {
      // No place suitable for logging
      result.info_log = nullptr;
      return s;
    }
    own_info_log = true;
  }

  XlogApplyerImpl* impl = new XlogApplyerImpl(result, txn_db_options, dbname,
                                              own_info_log);

  Status s = impl->Open();
  if (!s.ok()) {
    delete impl;
    return s;
  }

  *ptr = impl;
  return s;
}

Status XlogApplyerImpl::Close() {
  if (closed_) {
    return Status::OK();
  }

  Status ret;

  IOStatus io_s = db_dir_->Close(IOOptions(), nullptr /* dbg */);
  if (!io_s.ok()) {
    ret = io_s;
  }

  Status s = manifest_applyer_.Close();
  if (!s.ok()) {
    ret = s;
  }

  s = wal_applyer_.Close();
  if (!s.ok()) {
    ret = s;
  }

  if (db_options_.info_log && own_info_log_) {
    Status st = db_options_.info_log->Close();
    if (!st.ok() && !s.IsNotSupported()) {
      ret = st;
    }
  }

  closed_ = true;
  return ret;
}

Status XlogApplyerImpl::ApplyXlog([[maybe_unused]]XlogDBId xlog_db_id,
                                  LogDataType log_data_type,
                                  const char* log_data, size_t log_data_len,
                                  XlogLsn log_number) {
  switch (log_data_type) {
    case LogDataType::kWal: {
      return wal_applyer_.ApplyWal(Slice(log_data, log_data_len), log_number);
      break;
    }

    case LogDataType::kNewManifest: {
      assert(log_data_len > sizeof(uint64_t));
      return manifest_applyer_.NewManifest(log_data, log_data_len,
                                           db_dir_.get());
      break;
    }

    case LogDataType::kManifest: {
      return manifest_applyer_.ApplyVersionEdit(Slice(log_data, log_data_len),
                                                log_number);
      break;
    }

    default:
      return Status::Corruption("invalid log data type");
  }
}

std::string XlogApplyer::XlogToString(XlogDBId xlog_db_id, uint16_t xlog_bucket_id,
                                      LogDataType log_data_type,
                                      const char* log_data, size_t log_data_len,
                                      XlogLsn log_number) {
  std::stringstream ss;

  ss << "xlog_db_id,xlog_bucket_id,log_data_type,log_number,log_data:";

  ss << xlog_db_id << ",";
  ss << xlog_bucket_id << ",";
  ss << LogDataTypeDebugString(log_data_type) << ",";
  ss << log_number << ",";

  switch (log_data_type) {
    case LogDataType::kWal: {
      ss << dump_write_batch(log_data, log_data_len, true, true, false, true);
      break;
    }

    case LogDataType::kNewManifest: {
      ManifestApplyer::NewManifestToString(log_data, log_data_len, ss);
      break;
    }

    case LogDataType::kManifest: {
      ManifestApplyer::VersionEditToString(log_data, log_data_len, ss);
      break;
    }

    default:
      return "invalid log data type";
  }

  return ss.str();
}

Status XlogApplyerImpl::Checkpoint(uint64_t *redo_log_number) {
  if (closed_) {
    return Status::NotSupported("XlogApplyer already closed");
  }

  InstrumentedMutexLock checkpoint_lock_guard(&checkpoint_mutex_);

  // delay checkpoint if needed
  TwoPhaseTxnManager& two_phase_txn_mgr = wal_applyer_.GetTwoPhaseTxnManager();

  TxnDBKeepMinLogPolicy min_log_policy =
      immutable_db_options_.txndb_keep_min_log_policy;
  if (min_log_policy == TxnDBKeepMinLogPolicy::kDoNotKeepLog) {
    assert(*redo_log_number != kInvalidXlogLsn);

    two_phase_txn_mgr.DelayCheckpoint(*redo_log_number);
  }

  SequenceNumber non_zero_smallest_seqno =
      manifest_applyer_.GetGlobalNonZeroSmallestSequenceNumber();

  // step1: truncate csnlog
  CSNLOGCtlData& csnlog = wal_applyer_.GetCsnlog();
  if (non_zero_smallest_seqno != kMaxSequenceNumber) {
    csnlog.TruncateCSNLOG(non_zero_smallest_seqno);
  }

  // step2: checkpoint csnlog
  csnlog.CheckPointCSNLOG();

  if (min_log_policy == TxnDBKeepMinLogPolicy::kDoNotKeepLog) {
    // step3: checkpoint two phase txns
    return two_phase_txn_mgr.CheckpointTwoPhaseTxns(*redo_log_number);
  }

  return Status::OK();
}

uint64_t XlogApplyerImpl::ManifestFileNumber() const {
  return manifest_applyer_.ManifestFileNumber();
}

Status XlogApplyerImpl::GetSortedCsnLogFiles(
    std::vector<std::string>& csn_log_files) {
  CSNLOGCtlData& csnlog = wal_applyer_.GetCsnlog();
  return csnlog.GetSortedCsnLogFiles(csn_log_files);
}

Status XlogApplyerImpl::GetCommitSeqeunceNumber(SequenceNumber unprepare_seq,
                                                CommitSequenceNumber& csn) {
  CSNLOGCtlData& csnlog = wal_applyer_.GetCsnlog();
  return csnlog.CSNLogGetCommitSeqNo(unprepare_seq, csn);
}


std::unordered_map<uint32_t, uint64_t> XlogApplyerImpl::GetColumnFamilyMaxLogNumber() const {
  return manifest_applyer_.GetColumnFamilyMaxLogNumber();
}

std::unordered_map<Xid, TwoPhaseTxnHandle*>
XlogApplyerImpl::Test_GetTwoPhaseTxns() {
  TwoPhaseTxnManager& two_phase_txn_mgr = wal_applyer_.GetTwoPhaseTxnManager();
  return two_phase_txn_mgr.GetTwoPhaseTxns();
}

Status XlogApplyerImpl::Test_GetTwoPhaseTxnFiles(
    std::vector<std::string>& files) {
  TwoPhaseTxnManager& two_phase_txn_mgr = wal_applyer_.GetTwoPhaseTxnManager();
  return two_phase_txn_mgr.GetTwoPhaseTxnFiles(files);
}

}  // namespace ROCKSDB_NAMESPACE

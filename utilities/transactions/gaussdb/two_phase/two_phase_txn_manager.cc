#include "utilities/transactions/gaussdb/two_phase/two_phase_txn_manager.h"

#include <cstdlib>
#include <sstream>

#include "db/dbformat.h"
#include "file/filename.h"
#include "logging/logging.h"
#include "test_util/sync_point.h"
#include "util/coding.h"
#include "util/crc32c.h"
#include "utilities/transactions/gaussdb/gaussdb_utils.h"
#include "utilities/transactions/gaussdb/lsn_csn_log.h"

namespace ROCKSDB_NAMESPACE {

const std::unordered_map<TwoPhaseTxnState, std::string>
    TwoPhaseTxnStateNameMap = {
        {TwoPhaseTxnState::Init, "Init"},
        {TwoPhaseTxnState::Preparing, "Preparing"},
        {TwoPhaseTxnState::Prepared, "Prepared"},
        {TwoPhaseTxnState::Committing, "Committing"},
        {TwoPhaseTxnState::Committed, "Committed"},
        {TwoPhaseTxnState::Rollbacked, "Rollbacked"},
};

std::string TwoPhaseTxnStateToString(TwoPhaseTxnState state) {
  auto iter = TwoPhaseTxnStateNameMap.find(state);
  if (iter != TwoPhaseTxnStateNameMap.end()) {
    return iter->second;
  }

  return "invalid state";
}

TwoPhaseTxnHandle::TwoPhaseTxnHandle(Xid txnid)
    : state(TwoPhaseTxnState::Init),
      on_disk(false),
      xid(txnid),
      prepare_log_lsn(kInvalidXlogLsn),
      commit_log_lsn(kInvalidXlogLsn) {}

void TwoPhaseTxnHandle::SetPreparing() {
  assert(state == TwoPhaseTxnState::Init);
  state = TwoPhaseTxnState::Preparing;

  TEST_SYNC_POINT("After::TwoPhaseTxnHandle::SetPreparing");
}

void TwoPhaseTxnHandle::SetPrepared(
    XlogLsn prepareLogLsn,
    const std::map<SequenceNumber, size_t> &unprepareSeqs) {
  assert(state == TwoPhaseTxnState::Preparing);
  this->unprepare_seqs = unprepareSeqs;
  this->prepare_log_lsn = prepareLogLsn;

  TEST_SYNC_POINT("After::TwoPhaseTxnHandle::SetPrepareLogLsn");
  TEST_SYNC_POINT("Before::TwoPhaseTxnHandle::SetPrepared");

  state = TwoPhaseTxnState::Prepared;
}

void TwoPhaseTxnHandle::SetCommitting() {
  assert(state == TwoPhaseTxnState::Prepared);
  state = TwoPhaseTxnState::Committing;

  TEST_SYNC_POINT("After::TwoPhaseTxnHandle::SetCommitting");
}

void TwoPhaseTxnHandle::SetCommitted(XlogLsn commitLogLsn) {
  assert(state == TwoPhaseTxnState::Committing);
  this->commit_log_lsn = commitLogLsn;

  TEST_SYNC_POINT("After::TwoPhaseTxnHandle::SetCommitLogLsn");
  TEST_SYNC_POINT("Before::TwoPhaseTxnHandle::SetCommitted");

  state = TwoPhaseTxnState::Committed;
}

void TwoPhaseTxnHandle::SetRollbacked() {
  assert(state != TwoPhaseTxnState::Committed &&
         state != TwoPhaseTxnState::Rollbacked);
  TEST_SYNC_POINT("Before::TwoPhaseTxnHandle::SetRollbacked");       
  state = TwoPhaseTxnState::Rollbacked;
  TEST_SYNC_POINT("After::TwoPhaseTxnHandle::SetRollbacked");
}

bool TwoPhaseTxnHandle::IsFinished() const {
  return TwoPhaseTxnIsFinished(state.load());
}

bool TwoPhaseTxnHandle::DelayCheckpoint(XlogLsn checkpoint_redo) const {
  return state == TwoPhaseTxnState::Preparing || state == TwoPhaseTxnState::Committing;
}

bool TwoPhaseTxnHandle::NeedTransferToDisk(XlogLsn checkpoint_redo) const {
  return state == TwoPhaseTxnState::Prepared &&
         prepare_log_lsn < checkpoint_redo && !on_disk;
}

std::string TwoPhaseTxnHandle::DebugString(bool print_file) const {
  std::stringstream ss;

  ss << "xid:" << xid << std::endl;
  if (!print_file) {
    ss << "state:" << TwoPhaseTxnStateToString(state) << std::endl;
    ss << "on_disk:" << (on_disk ? "true" : "false") << std::endl;
    ss << "commit_log_lsn:" << commit_log_lsn << std::endl;
  }
  ss << "prepare_log_lsn:" << prepare_log_lsn << std::endl;
  ss << "unprepared_seqs:" << UnprepareSeqsToString(unprepare_seqs)
     << std::endl;

  return ss.str();
}

const std::string TwoPhaseTxnManager::kTwoPhaseDir = "two_phase";

TwoPhaseTxnManager::TwoPhaseTxnManager() {}

TwoPhaseTxnManager::~TwoPhaseTxnManager() {
  for (auto &iter : two_phase_txns_) {
    delete iter.second;
  }
  two_phase_txns_.clear();
}

void TwoPhaseTxnManager::Init(const std::string &db_dir, const DBOptions &db_options,
                         CSNLOGCtlData *lsn_csn_log,
                         const TransactionDBOptions &txn_db_options) {
  two_phase_dir_ = TwoPhaseDir(db_dir);
  logger_ = db_options.info_log;
  fs_ = db_options.env->GetFileSystem();
  clock_ = db_options.env->GetSystemClock();
  lsn_csn_log_ = lsn_csn_log;
  get_dws_csn_callback_ = txn_db_options.get_dws_csn_callback;
}

TwoPhaseTxnHandle *TwoPhaseTxnManager::CreateTwoPhaseTxnHandle(Xid xid) {
  WriteLock lock_guard(&lock_);

  assert(two_phase_txns_.find(xid) == two_phase_txns_.end());
  TwoPhaseTxnHandle *handle = new TwoPhaseTxnHandle(xid);
  auto ret = two_phase_txns_.emplace(xid, handle);
  assert(ret.second);
  (void)ret;
  return handle;
}

TwoPhaseTxnHandle *TwoPhaseTxnManager::GetTwoPhaseTxnHandle(Xid xid) {
  ReadLock lock_guard(&lock_);

  auto iter = two_phase_txns_.find(xid);
  if (iter != two_phase_txns_.end()) {
    return iter->second;
  }
  return nullptr;
}

void TwoPhaseTxnManager::DeleteTwoPhaseHandle(TwoPhaseTxnHandle *handle) {
  assert(handle);
  assert(handle->IsFinished());

  Xid need_to_delete_file_xid = kInvalidXid;
  {
    WriteLock lock_guard(&lock_);

    assert(two_phase_txns_.find(handle->xid) != two_phase_txns_.end());

    if (handle->on_disk) {
      need_to_delete_file_xid = handle->xid;
    }
    two_phase_txns_.erase(handle->xid);
    delete handle;
  }

  // delete associated two phase txn files without holding lock
  if (need_to_delete_file_xid != kInvalidXid) {
    DeleteTwoPhaseTxnFile(need_to_delete_file_xid);
  }
}


void TwoPhaseTxnManager::DeleteTwoPhaseXid(Xid xid) {
  assert(xid != kInvalidXid);
  DeleteTwoPhaseTxnFile(xid);
}

bool TwoPhaseTxnManager::HasDelayCkptTxn(XlogLsn checkpoint_redo) {
  ReadLock lock_guard(&lock_);

  for (auto iter : two_phase_txns_) {
    TwoPhaseTxnHandle *handle = iter.second;
    if (handle->DelayCheckpoint(checkpoint_redo)) {
      return true;
    }
  }

  return false;
}

void TwoPhaseTxnManager::DelayCheckpoint(XlogLsn checkpoint_redo) {
  while (HasDelayCkptTxn(checkpoint_redo)) {
    clock_->SleepForMicroseconds(kDelayCkptSleepMicroSecond);
  }
}

std::vector<Xid> TwoPhaseTxnManager::DelayCheckpointTxns(
    XlogLsn checkpoint_redo) {
  std::vector<Xid> xids;

  ReadLock lock_guard(&lock_);

  for (auto iter : two_phase_txns_) {
    TwoPhaseTxnHandle *handle = iter.second;
    if (handle->DelayCheckpoint(checkpoint_redo)) {
      xids.push_back(handle->xid);
    }
  }

  return xids;
}

Status TwoPhaseTxnManager::CheckpointTwoPhaseTxns(
    XlogLsn checkpoint_redo, LogsWithPrepTracker* prep_tracker) {
  ReadLock lock_guard(&lock_);

  for (auto iter : two_phase_txns_) {
    TwoPhaseTxnHandle *handle = iter.second;
    if (handle->NeedTransferToDisk(checkpoint_redo)) {
      assert(handle->prepare_log_lsn != kInvalidXlogLsn);

      // TODO: optimize create two phase files without holding lock by
      // copying txn state
      Status s = CreateTwoPhaseTxnFile(handle);
      if (!s.ok()) {
        return s;
      }
      handle->on_disk = true;
      // CreateTwoPhaseTxnFile synchronously writes the file and fsyncs its
      // containing directory below. Only now can the prepare WAL be retired.
      if (prep_tracker != nullptr) {
        prep_tracker->MarkLogAsHavingPrepSectionFlushed(
            handle->prepare_log_lsn);
      }
    }
  }

  return Status::OK();
}

Status TwoPhaseTxnManager::GetTwoPhaseTxnState(TwoPhaseTxnHandle *handle,
                                               TwoPhaseTxnState &state) const {
  assert(handle);
  assert(!handle->unprepare_seqs.empty());

  auto iter = handle->unprepare_seqs.rbegin();
  SequenceNumber max_lsn_of_txn = iter->first + iter->second - 1;

  CommitSequenceNumber csn = kInvalidCsn;
  Status s = lsn_csn_log_->CSNLogGetCommitSeqNo(max_lsn_of_txn, csn);
  if (!s.ok()) {
    return s;
  }

  if (CSNIsCommitted(csn)) {
    state = TwoPhaseTxnState::Committed;
  } else if (CSNIsCommitting(csn)) {
    state = TwoPhaseTxnState::Prepared;
  } else if (CSNIsAborted(csn) || csn == kInvalidCsn) {
    state = TwoPhaseTxnState::Rollbacked;
  } else if (CSNIsInprogress(csn)) {
    state = TwoPhaseTxnState::Preparing;
  } else {
    assert(false);
    state = TwoPhaseTxnState::Init;
  }

  return Status::OK();
}

Status TwoPhaseTxnManager::RecoverOneTwoPhaseFile(const std::string &filename) {
  Xid xid = ParseTwoPhaseFileName(filename);
  assert(xid != kInvalidXid);

  std::unique_ptr<TwoPhaseTxnHandle> handle;
  std::string two_phase_file_path = TwoPhaseFilePath(filename);
  Status s = ReadTwoPhaseTxnFile(fs_, logger_, two_phase_file_path, &handle);
  if (!s.ok()) {
    return s;
  }

  TwoPhaseTxnState state = TwoPhaseTxnState::Init;
  s = GetTwoPhaseTxnState(handle.get(), state);
  if (!s.ok()) {
    return s;
  }

  // RocksDB csnlog may be inconsistent with DWS csnlog.
  // Use DWS csnlog to correct RocksDB csnlog and re-derive the state.
  if (state == TwoPhaseTxnState::Preparing && get_dws_csn_callback_) {
    CommitSequenceNumber dws_csn = get_dws_csn_callback_(xid);
    ROCKS_LOG_INFO(logger_.get(),
                   "Correcting RocksDB csnlog with DWS csnlog: xid=%lu, csn=%lu",
                   xid, dws_csn);

    // Correct RocksDB csnlog for all unprepare_seqs of this txn
    std::vector<SequenceNumber> unprepare_seqs;
    for (const auto &seq_pair : handle->unprepare_seqs) {
      for (size_t i = 0; i < seq_pair.second; i++) {
        unprepare_seqs.emplace_back(seq_pair.first + i);
      }
    }
    lsn_csn_log_->CSNLogSetCommitSeqNo(unprepare_seqs.data(),
                                       unprepare_seqs.size(), dws_csn);

    // Re-derive state from the corrected csn
    s = GetTwoPhaseTxnState(handle.get(), state);
    if (!s.ok()) {
      return s;
    }
  }

  assert(state != TwoPhaseTxnState::Init &&
         state != TwoPhaseTxnState::Preparing);

  if (TwoPhaseTxnIsFinished(state)) {
    DeleteTwoPhaseTxnFile(xid);

    ROCKS_LOG_INFO(logger_.get(),
                   "Recovered txn[%lu] is finished, delete its state file",
                   xid);
  } else if (state == TwoPhaseTxnState::Prepared) {
    auto ret = two_phase_txns_.emplace(xid, handle.release());
    assert(ret.second);
    (void)ret;
  } else {
    ROCKS_LOG_ERROR(logger_.get(), "Recovered txn[%lu] is not prepared!", xid);
    s = Status::Corruption("Recovered txn is not prepared, xid " +
                           std::to_string(xid));
  }

  return s;
}

Status TwoPhaseTxnManager::Recover() {
  Status s = fs_->FileExists(two_phase_dir_, default_io_opts_, nullptr);
  if (s.ok()) {
    ROCKS_LOG_INFO(logger_.get(), "Two phase txn dir %s exists",
                   two_phase_dir_.c_str());
    // Clean up leftover .dbtmp files from interrupted checkpoints.
    // A .tmp file means a previous CreateTwoPhaseTxnFile was interrupted.
    // Since the checkpoint did not complete, the xlog was
    // not truncated and the prepared txn can be recovered from xlog
    // replay, so the .tmp file can be safely deleted.
    Status cleanup_s = CleanupTmpFiles();
    if (!cleanup_s.ok()) {
      ROCKS_LOG_WARN(logger_.get(),
                     "Cleanup two phase tmp files failed, error = %s, "
                     "continuing recovery",
                     cleanup_s.ToString().c_str());
    }
    return ForEachTwoPhaseFile(&TwoPhaseTxnManager::RecoverOneTwoPhaseFile);
  } else if (s.IsNotFound()) {
    s = fs_->CreateDir(two_phase_dir_, default_io_opts_, nullptr);
    if (!s.ok()) {
      ROCKS_LOG_ERROR(logger_.get(),
                      "Create Two phase txn dir [%s] failed, error=%s",
                      two_phase_dir_.c_str(), s.ToString().c_str());
    }
  }

  return s;
}

std::string TwoPhaseTxnManager::TwoPhaseFileName(Xid xid) {
  return std::to_string(xid);
}

std::string TwoPhaseTxnManager::TempTwoPhaseFileName(Xid xid) {
  return TwoPhaseFileName(xid) + "." + kTempFileNameSuffix;
}

bool TwoPhaseTxnManager::IsTempTwoPhaseFileName(const std::string &filename) {
  const std::string suffix = "." + kTempFileNameSuffix;
  const size_t suffix_len = suffix.size();
  if (filename.size() <= suffix_len) {
    return false;
  }
  return filename.compare(filename.size() - suffix_len, suffix_len, suffix) == 0;
}

std::string TwoPhaseTxnManager::TwoPhaseDir(const std::string &db_dir) {
  return db_dir + "/" + kTwoPhaseDir;
}

std::string TwoPhaseTxnManager::TwoPhaseFilePath(const std::string &db_dir,
                                                 const std::string &filename) {
  return TwoPhaseDir(db_dir) + "/" + filename;
}

std::string TwoPhaseTxnManager::TwoPhaseFilePath(const std::string &filename) {
  return two_phase_dir_ + "/" + filename;
}

std::string TwoPhaseTxnManager::TwoPhaseFilePath(Xid xid) {
  return TwoPhaseFilePath(TwoPhaseFileName(xid));
}

size_t TwoPhaseTxnManager::TwoPhaseFileSize(uint32_t unprepare_seqs_cnt) {
  // magic(4B) + unprepare_seqs_cnt(4B) + prepare_xlog_lsn(8B) + crc32(4B) +
  // unprepare_seqs_cnt *
  // (unprepare_batch_seq_start(8B) + unprepare_batch_cnt(8B))
  return kTwoPhaseFileFixedSize + unprepare_seqs_cnt * (8 + 8);
}

Status TwoPhaseTxnManager::CreateTwoPhaseTxnFile(TwoPhaseTxnHandle *handle) {
  assert(handle);

  uint32_t unprepare_seqs_cnt = handle->unprepare_seqs.size();
  assert(unprepare_seqs_cnt);
  XlogLsn prepare_log_lsn = handle->prepare_log_lsn;
  assert(prepare_log_lsn != kInvalidXlogLsn);

  uint32_t size = TwoPhaseFileSize(unprepare_seqs_cnt);
  std::string buf;
  buf.reserve(size);
  PutFixed32(&buf, kTwoPhaseFileHeaderMagic);
  PutFixed32(&buf, unprepare_seqs_cnt);
  for (auto iter : handle->unprepare_seqs) {
    PutFixed64(&buf, iter.first);
    PutFixed64(&buf, iter.second);
  }
  PutFixed64(&buf, prepare_log_lsn);

  uint32_t crc = crc32c::Value(buf.data(), buf.size());
  crc = crc32c::Mask(crc);
  PutFixed32(&buf, crc);

  std::string two_phase_file_path = TwoPhaseFilePath(handle->xid);
  std::string tmp_file_path = TwoPhaseFilePath(TempTwoPhaseFileName(handle->xid));
  // A prior attempt may have completed file fsync and rename but failed the
  // directory fsync. Validate the already-published record and retry only the
  // directory durability step; never overwrite a potentially recoverable file.
  IOStatus existing_status =
      fs_->FileExists(two_phase_file_path, default_io_opts_, nullptr);
  if (existing_status.ok()) {
    std::unique_ptr<TwoPhaseTxnHandle> existing;
    Status read_status = ReadTwoPhaseTxnFile(fs_, logger_, two_phase_file_path,
                                             &existing);
    if (!read_status.ok()) return read_status;
    if (existing->xid != handle->xid ||
        existing->prepare_log_lsn != handle->prepare_log_lsn ||
        existing->unprepare_seqs != handle->unprepare_seqs) {
      return Status::Corruption(
          "Existing two phase state does not match prepared transaction " +
          std::to_string(handle->xid));
    }
  } else if (!existing_status.IsNotFound()) {
    return existing_status;
  }
#ifndef NDEBUG
  if (existing_status.IsNotFound()) {
    IOStatus debug_io_s =
        fs_->FileExists(two_phase_file_path, default_io_opts_, nullptr);
    assert(debug_io_s.IsNotFound());
  }
#endif

  IOStatus io_s;
  if (existing_status.IsNotFound()) {
    io_s = WriteStringToFile(fs_.get(), Slice(buf.data(), buf.size()),
                             tmp_file_path, true);
    if (!io_s.ok()) {
      ROCKS_LOG_ERROR(logger_.get(),
                      "Create tmp two phase file %s failed, error = %s",
                      two_phase_file_path.c_str(), io_s.ToString().c_str());
      fs_->DeleteFile(tmp_file_path, default_io_opts_, nullptr);
      return io_s;
    }

    io_s = fs_->RenameFile(tmp_file_path, two_phase_file_path,
                           default_io_opts_, nullptr);
    if (!io_s.ok()) {
      ROCKS_LOG_ERROR(logger_.get(),
                      "Create two phase file %s failed at rename, error = %s",
                      two_phase_file_path.c_str(), io_s.ToString().c_str());
      fs_->DeleteFile(tmp_file_path, default_io_opts_, nullptr);
      return io_s;
    }
  }

  // The file's contents were synced by WriteStringToFile(..., true). Sync
  // the directory after rename before allowing its source WAL to be retired;
  // otherwise a process crash can lose the directory entry while recovery is
  // already past the prepare log.
  std::unique_ptr<FSDirectory> directory;
  io_s = fs_->NewDirectory(two_phase_dir_, default_io_opts_, &directory,
                           nullptr);
  if (io_s.ok()) {
    io_s = directory->FsyncWithDirOptions(
        default_io_opts_, nullptr, DirFsyncOptions(two_phase_file_path));
  }
  if (!io_s.ok()) {
    ROCKS_LOG_ERROR(logger_.get(),
                    "Sync two phase directory %s failed, error = %s",
                    two_phase_dir_.c_str(), io_s.ToString().c_str());
    return io_s;
  }
  TEST_SYNC_POINT_CALLBACK(
      "TwoPhaseTxnManager::CheckpointTwoPhaseTxns:AfterStateFileDirectorySync",
      &io_s);
  if (!io_s.ok()) return io_s;

  ROCKS_LOG_DEBUG(logger_.get(), "Create two phase file %s success, ",
                 two_phase_file_path.c_str());

  return Status::OK();
}

Status TwoPhaseTxnManager::DeleteTwoPhaseTxnFile(Xid xid) {
  std::string two_phase_file_path = TwoPhaseFilePath(xid);

  IOStatus io_s =
      fs_->DeleteFile(two_phase_file_path, default_io_opts_, nullptr);
  if (io_s.ok()) {
    ROCKS_LOG_DEBUG(logger_.get(), "Delete two phase file %s success",
                   two_phase_file_path.c_str());
  } else {
    ROCKS_LOG_WARN(logger_.get(), "Delete two phase file %s failed, error = %s",
                   two_phase_file_path.c_str(), io_s.ToString().c_str());
  }

  return io_s;
}

Status TwoPhaseTxnManager::ReadTwoPhaseTxnFile(
    const std::shared_ptr<FileSystem> fs,
    const std::shared_ptr<Logger> info_log,
    const std::string &two_phase_file_path,
    std::unique_ptr<TwoPhaseTxnHandle> *handle) {
  if (!handle) {
    ROCKS_LOG_ERROR(info_log.get(),
                    "TwoPhaseTxnHandle is not preallocated, file=%s",
                    two_phase_file_path.c_str());
    return Status::Corruption("TwoPhaseTxnHandle is not preallocated");
  }

  std::string filename = GetFileName(two_phase_file_path);
  Xid xid = ParseTwoPhaseFileName(filename);
  if (xid == kInvalidXid) {
    ROCKS_LOG_ERROR(info_log.get(), "Two phase file name is invalid, file=%s",
                    two_phase_file_path.c_str());
    return Status::Corruption("Two phase file name is invalid, " +
                              two_phase_file_path);
  }

  std::string buf;
  IOStatus io_s = ReadFileToString(fs.get(), two_phase_file_path, &buf, false);
  if (!io_s.ok()) {
    ROCKS_LOG_ERROR(info_log.get(), "Read two phase file %s failed, error = %s",
                    two_phase_file_path.c_str(), io_s.ToString().c_str());
    return io_s;
  }

  if (buf.size() < kTwoPhaseFileFixedSize) {
    ROCKS_LOG_ERROR(info_log.get(),
                    "Two phase file %s size too small, error = %s",
                    two_phase_file_path.c_str(), io_s.ToString().c_str());
    return Status::Corruption(two_phase_file_path + " size too small");
  }

  Slice data(buf.data(), buf.size());
  uint32_t magic;
  if (!GetFixed32(&data, &magic)) {
    ROCKS_LOG_ERROR(info_log.get(), "Two phase file %s get magic failed",
                    two_phase_file_path.c_str());
    return Status::Corruption(two_phase_file_path + " get magic failed");
  }
  if (magic != kTwoPhaseFileHeaderMagic) {
    ROCKS_LOG_ERROR(info_log.get(), "Two phase file %s magic not match",
                    two_phase_file_path.c_str());
    return Status::Corruption(two_phase_file_path + " magic not match");
  }

  uint32_t unprepare_seqs_cnt;
  if (!GetFixed32(&data, &unprepare_seqs_cnt)) {
    ROCKS_LOG_ERROR(info_log.get(),
                    "Two phase file %s get unprepare_seqs_cnt failed",
                    two_phase_file_path.c_str());
    return Status::Corruption(two_phase_file_path +
                              " get unprepare_seqs_cnt failed");
  }
  if (unprepare_seqs_cnt == 0) {
    ROCKS_LOG_ERROR(info_log.get(),
                    "Two phase file %s unprepare_seqs_cnt is zero",
                    two_phase_file_path.c_str());
    return Status::Corruption(two_phase_file_path +
                              " unprepare_seqs_cnt is zero");
  }
  if (buf.size() != TwoPhaseFileSize(unprepare_seqs_cnt)) {
    ROCKS_LOG_ERROR(info_log.get(), "Two phase file %s 's size is invalid",
                    two_phase_file_path.c_str());
    return Status::Corruption(two_phase_file_path + " 's size is invalid");
  }

  SequenceNumber unprepare_batch_seq_start;
  size_t unprepare_batch_cnt;
  std::map<SequenceNumber, size_t> unprepare_seqs;
  for (uint32_t i = 0; i < unprepare_seqs_cnt; ++i) {
    if (!GetFixed64(&data, &unprepare_batch_seq_start)) {
      ROCKS_LOG_ERROR(
          info_log.get(),
          "Two phase file %s get %uth unprepare_batch_seq_start failed",
          two_phase_file_path.c_str(), i);
      return Status::Corruption(two_phase_file_path +
                                " get unprepare_batch_seq_start failed");
    }
    if (unprepare_batch_seq_start == 0 ||
        unprepare_batch_seq_start > kMaxSequenceNumber) {
      ROCKS_LOG_ERROR(
          info_log.get(),
          "Two phase file %s %uth unprepare_batch_seq_start %lu is invalid",
          two_phase_file_path.c_str(), i, unprepare_batch_seq_start);
      return Status::Corruption(two_phase_file_path +
                                " unprepare_batch_seq_start is invalid");
    }
    if (!GetFixed64(&data, &unprepare_batch_cnt)) {
      ROCKS_LOG_ERROR(info_log.get(),
                      "Two phase file %s get %uth unprepare_batch_cnt failed",
                      two_phase_file_path.c_str(), i);
      return Status::Corruption(two_phase_file_path +
                                " get unprepare_batch_cnt failed");
    }
    if (unprepare_batch_cnt == 0) {
      ROCKS_LOG_ERROR(info_log.get(),
                      "Two phase file %s get %uth unprepare_batch_cnt is zero",
                      two_phase_file_path.c_str(), i);
      return Status::Corruption(two_phase_file_path +
                                " unprepare_batch_cnt is zero");
    }
    auto ret =
        unprepare_seqs.emplace(unprepare_batch_seq_start, unprepare_batch_cnt);
    assert(ret.second);
    (void)ret;
  }

  XlogLsn prepare_log_lsn;
  if (!GetFixed64(&data, &prepare_log_lsn)) {
    ROCKS_LOG_ERROR(info_log.get(),
                    "Two phase file %s get prepare_log_lsn failed",
                    two_phase_file_path.c_str());
    return Status::Corruption(two_phase_file_path +
                              " get prepare_log_lsn failed");
  }

  uint32_t store_crc;
  if (!GetFixed32(&data, &store_crc)) {
    ROCKS_LOG_ERROR(info_log.get(), "Two phase file %s get store_crc failed",
                    two_phase_file_path.c_str());
    return Status::Corruption(two_phase_file_path + " get store_crc failed");
  }
  store_crc = crc32c::Unmask(store_crc);
  uint32_t crc = crc32c::Value(buf.data(), buf.size() - sizeof(uint32_t));
  if (store_crc != crc) {
    ROCKS_LOG_ERROR(info_log.get(), "Two phase file %s crc32 not match",
                    two_phase_file_path.c_str());
    return Status::Corruption(two_phase_file_path + " crc32 not match");
  }

  handle->reset(new TwoPhaseTxnHandle(xid));
  handle->get()->state = TwoPhaseTxnState::Prepared;
  handle->get()->on_disk = true;
  handle->get()->prepare_log_lsn = prepare_log_lsn;
  handle->get()->unprepare_seqs = std::move(unprepare_seqs);

  return Status::OK();
}

Xid TwoPhaseTxnManager::ParseTwoPhaseFileName(const std::string &filename) {
  Xid xid = kInvalidXid;
  ParseXid(Slice(filename.data(), filename.size()), xid);
  return xid;
}

bool TwoPhaseTxnManager::TwoPhaseFileIsValid(const std::string &filename) {
  return ParseTwoPhaseFileName(filename) != kInvalidXid;
}

Status TwoPhaseTxnManager::ForEachTwoPhaseFile(TwoPhaseFileHandleFunc func) {
  std::vector<std::string> two_phase_files;
  Status s = GetTwoPhaseTxnFiles(two_phase_files);
  if (!s.ok()) {
    return s;
  }

  for (const auto &two_phase_file : two_phase_files) {
    if (TwoPhaseFileIsValid(two_phase_file)) {
      ROCKS_LOG_INFO(logger_.get(),
                     "ForEachTwoPhaseFile invoking callback on %s/%s",
                     two_phase_dir_.c_str(), two_phase_file.c_str());
      s = func(this, two_phase_file);
      if (!s.ok()) {
        return s;
      }
    }
  }

  return Status::OK();
}

Status TwoPhaseTxnManager::GetTwoPhaseTxnFiles(
    std::vector<std::string> &files) {
  IOStatus io_s =
      fs_->GetChildren(two_phase_dir_, default_io_opts_, &files, nullptr);
  if (!io_s.ok()) {
    ROCKS_LOG_ERROR(logger_.get(), "Get two phase txn files failed, from %s",
                    two_phase_dir_.c_str());
    return io_s;
  }

  return Status::OK();
}

Status TwoPhaseTxnManager::CleanupTmpFiles() {
  std::vector<std::string> files;
  IOStatus io_s =
      fs_->GetChildren(two_phase_dir_, default_io_opts_, &files, nullptr);
  if (!io_s.ok()) {
    return io_s;
  }

  for (const auto &filename : files) {
    if (!IsTempTwoPhaseFileName(filename)) {
      continue;
    }
    std::string tmp_path = TwoPhaseFilePath(filename);
    IOStatus del_s = fs_->DeleteFile(tmp_path, default_io_opts_, nullptr);
    if (del_s.ok()) {
      ROCKS_LOG_INFO(logger_.get(),
                     "Cleanup leftover two phase tmp file %s",
                     tmp_path.c_str());
    } else {
      ROCKS_LOG_WARN(logger_.get(),
                     "Cleanup two phase tmp file %s failed, error = %s",
                     tmp_path.c_str(), del_s.ToString().c_str());
    }
  }

  return Status::OK();
}

const std::unordered_map<Xid, TwoPhaseTxnHandle *>
    &TwoPhaseTxnManager::GetTwoPhaseTxns() const {
  return two_phase_txns_;
}

}  // namespace ROCKSDB_NAMESPACE

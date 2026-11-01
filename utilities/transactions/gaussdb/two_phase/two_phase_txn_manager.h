#pragma once

#include "rocksdb/env.h"
#include "rocksdb/file_system.h"
#include "rocksdb/options.h"
#include "rocksdb/rocksdb_namespace.h"
#include "rocksdb/system_clock.h"
#include "rocksdb/types.h"
#include "rocksdb/utilities/transaction_db.h"
#include "util/mutexlock.h"
#include "db/logs_with_prep_tracker.h"
#include "utilities/transactions/csnlog/csnlog.h"

namespace ROCKSDB_NAMESPACE {

// two phase tranaction file format:
// filename: xid
// content: magic(uint32_t) | unprepare_seqs | preapre_log_lsn(uint64_t)
//          crc32(uint32_t)
//
// unprepare_seq
//    unprepare_batch_seq_start: fixed64
//    unprepare_batch_cnt: fixed64
// unprepare_seqs :=
//    count: fixed32
//    data: unprepare_seq[count]

enum class TwoPhaseTxnState : uint8_t {
  Init,
  Preparing,
  Prepared,
  Committing,
  Committed,
  Rollbacked,  // committed/rollbacked
};

inline bool TwoPhaseTxnIsFinished(TwoPhaseTxnState state) {
  return state == TwoPhaseTxnState::Committed ||
         state == TwoPhaseTxnState::Rollbacked;
}

std::string TwoPhaseTxnStateToString(TwoPhaseTxnState state);

struct TwoPhaseTxnHandle {
  std::atomic<TwoPhaseTxnState> state{TwoPhaseTxnState::Init};
  std::atomic<bool> on_disk{false};
  std::atomic<Xid> xid{kInvalidXid};
  std::atomic<XlogLsn> prepare_log_lsn{kInvalidXlogLsn};
  std::atomic<XlogLsn> commit_log_lsn{kInvalidXlogLsn};
  std::map<SequenceNumber, size_t> unprepare_seqs;

  TwoPhaseTxnHandle(Xid txnid);

  void SetPreparing();
  void SetPrepared(XlogLsn prepareLogLsn,
                   const std::map<SequenceNumber, size_t> &unprepareSeqs);
  void SetCommitting();
  void SetCommitted(XlogLsn commitLogLsn);
  void SetRollbacked();

  bool IsFinished() const;

  bool DelayCheckpoint(XlogLsn checkpoint_redo) const;

  bool NeedTransferToDisk(XlogLsn checkpoint_redo) const;

  std::string DebugString(bool print_file) const;
};

class TwoPhaseTxnManager {
 public:
  TwoPhaseTxnManager();

  ~TwoPhaseTxnManager();

  void Init(const std::string &db_dir, const DBOptions &db_options,
            CSNLOGCtlData *lsn_csn_log,
            const TransactionDBOptions &txn_db_options);

  // Disallow copy/move
  TwoPhaseTxnManager(const TwoPhaseTxnManager &) = delete;
  TwoPhaseTxnManager(TwoPhaseTxnManager &&) = delete;
  TwoPhaseTxnManager &operator=(const TwoPhaseTxnManager &) = delete;
  TwoPhaseTxnManager &operator=(TwoPhaseTxnManager &&) = delete;

  TwoPhaseTxnHandle *CreateTwoPhaseTxnHandle(Xid xid);

  void DeleteTwoPhaseHandle(TwoPhaseTxnHandle *handle);
  void DeleteTwoPhaseXid(Xid xid);

  void DelayCheckpoint(XlogLsn checkpoint_redo);
  std::vector<Xid> DelayCheckpointTxns(XlogLsn checkpoint_redo);

  Status CheckpointTwoPhaseTxns(
      XlogLsn checkpoint_redo,
      LogsWithPrepTracker* prep_tracker = nullptr);

  Status Recover();

  static std::string TwoPhaseFileName(Xid xid);
  static std::string TempTwoPhaseFileName(Xid xid);
  static bool IsTempTwoPhaseFileName(const std::string &filename);
  static std::string TwoPhaseDir(const std::string &db_dir);
  static std::string TwoPhaseFilePath(const std::string &db_dir,
                                      const std::string &filename);
  static bool TwoPhaseFileIsValid(const std::string &filename);

  Status GetTwoPhaseTxnFiles(std::vector<std::string> &files);

  // used for gaussdb recover
  const std::unordered_map<Xid, TwoPhaseTxnHandle *> &GetTwoPhaseTxns() const;

  static Status ReadTwoPhaseTxnFile(const std::shared_ptr<FileSystem> fs,
                                    const std::shared_ptr<Logger> info_log,
                                    const std::string &two_phase_file_path,
                                    std::unique_ptr<TwoPhaseTxnHandle> *handle);
  
  TwoPhaseTxnHandle *GetTwoPhaseTxnHandle(Xid xid);

 private:
  std::string TwoPhaseFilePath(const std::string &filename);
  std::string TwoPhaseFilePath(Xid xid);

  static size_t TwoPhaseFileSize(uint32_t unprepare_seqs_cnt);

  Status CreateTwoPhaseTxnFile(TwoPhaseTxnHandle *handle);
  Status DeleteTwoPhaseTxnFile(Xid xid);

  bool HasDelayCkptTxn(XlogLsn checkpoint_redo);

  // Delete leftover .tmp files from interrupted checkpoints.
  Status CleanupTmpFiles();

  static Xid ParseTwoPhaseFileName(const std::string &filename);

  using TwoPhaseFileHandleFunc = std::function<Status(
      TwoPhaseTxnManager *mgr, const std::string &filename)>;
  Status ForEachTwoPhaseFile(TwoPhaseFileHandleFunc func);

  Status RecoverOneTwoPhaseFile(const std::string &filename);

  Status GetTwoPhaseTxnState(TwoPhaseTxnHandle *handle,
                             TwoPhaseTxnState &state) const;

 private:
  static const std::string kTwoPhaseDir;
  // 10 mill seconds
  static constexpr uint64_t kDelayCkptSleepMicroSecond = 10000;
  static constexpr uint32_t kTwoPhaseFileHeaderMagic = 0x00727569;
  // magic(4B) + unprepare_seqs_cnt(4B) + preapre_log_lsn(8B) + crc32(4B)
  static constexpr uint32_t kTwoPhaseFileFixedSize = 20;

  std::string two_phase_dir_;

  std::shared_ptr<Logger> logger_;
  std::shared_ptr<FileSystem> fs_;
  std::shared_ptr<SystemClock> clock_;
  CSNLOGCtlData *lsn_csn_log_;

  // Callback to query DWS csnlog when RocksDB csn is incorrect
  std::function<uint64_t(uint64_t)> get_dws_csn_callback_;

  FileOptions default_file_opts_;
  IOOptions default_io_opts_;

  port::RWMutex lock_;

  std::unordered_map<Xid, TwoPhaseTxnHandle *> two_phase_txns_;
};

}  // namespace ROCKSDB_NAMESPACE

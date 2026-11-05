#pragma once

#include "rocksdb/options.h"
#include "rocksdb/utilities/transaction_db.h"
#include "rocksdb/write_batch.h"
#include "utilities/transactions/csnlog/csnlog.h"
#include "utilities/transactions/gaussdb/two_phase/two_phase_txn_manager.h"

namespace ROCKSDB_NAMESPACE {

class WalApplyerHandler : public WriteBatch::Handler {
 public:
  WalApplyerHandler(CSNLOGCtlData* lsn_csn_log);

  ~WalApplyerHandler() override;

  Status PutCF(uint32_t cf, const Slice& key, const Slice& value) override;

  Status MergeCF(uint32_t cf, const Slice& key, const Slice& value) override;

  Status MarkNoop(bool) override;

  Status DeleteCF(uint32_t cf, const Slice& key) override;

  Status SingleDeleteCF(uint32_t cf, const Slice& key) override;

  Status DeleteRangeCF(uint32_t cf, const Slice& begin_key,
                       const Slice& end_key) override;

  Status MarkBeginPrepare(bool unprepare) override;

  Status MarkEndPrepare(const Slice& xid) override;

  Status MarkRollback(const Slice& xid) override;

  Status MarkCommit(const Slice& xid) override;

  Status MarkCommitWithTimestamp(const Slice& xid,
                                 const Slice& commit_ts) override;

  Status MarkEndPrepareXIDAndLSN(
      const Slice& xid,
      const std::map<SequenceNumber, size_t>& unprep_seqs) override;

  Status MarkCommitXIDAndCSNAndLSN(
      const Slice& xid, CommitSequenceNumber csn,
      const std::map<SequenceNumber, size_t>& unprep_seqs) override;

  Status MarkRollbackXIDAndLSN(
      const Slice& xid,
      const std::map<SequenceNumber, size_t>& unprep_seqs) override;

  Status MarkRollbackToSavePointXIDAndLSN(
      const Slice& xid,
      const std::map<SequenceNumber, size_t>& unprep_seqs) override;

 protected:
  Handler::OptionState WriteAfterCommit() const override;

  Status ApplyToCsnlog(const std::map<SequenceNumber, size_t>& unprep_seqs,
                       CommitSequenceNumber csn);

 private:
  CSNLOGCtlData* lsn_csn_log_;
};

class WalApplyerHandlerWithTwoPhaseTxn : public WalApplyerHandler {
 public:
  WalApplyerHandlerWithTwoPhaseTxn(CSNLOGCtlData* lsn_csn_log,
                                   TwoPhaseTxnManager* two_phase_txn_mgr,
                                   XlogLsn log_number);

  ~WalApplyerHandlerWithTwoPhaseTxn() override;

  Status MarkEndPrepareXIDAndLSN(
      const Slice& xid,
      const std::map<SequenceNumber, size_t>& unprep_seqs) override;

  Status MarkCommitXIDAndCSNAndLSN(
      const Slice& xid, CommitSequenceNumber csn,
      const std::map<SequenceNumber, size_t>& unprep_seqs) override;

  Status MarkRollbackXIDAndLSN(
      const Slice& xid,
      const std::map<SequenceNumber, size_t>& unprep_seqs) override;

 protected:  
  void DeleteTwoPhaseTxn(TwoPhaseTxnHandle *handle, bool finished);
  void DeleteRollbackedTwoPhaseTxn(Xid xid);

 private:
  TwoPhaseTxnManager *two_phase_txn_mgr_{nullptr};
  XlogLsn log_number_{kInvalidXlogLsn};
};

class WalApplyer {
 public:
  WalApplyer();
  ~WalApplyer();

  WalApplyer(const WalApplyer&) = delete;
  void operator=(const WalApplyer&) = delete;

  Status Open(const std::string& dbname, const DBOptions& db_options,
              const TransactionDBOptions& txn_db_options);
  Status Close();

  Status ApplyWal(const Slice& record, XlogLsn log_number);

  CSNLOGCtlData& GetCsnlog();
  TwoPhaseTxnManager& GetTwoPhaseTxnManager();

 private:
  Status OpenCsnlog(const std::string& dbname, const DBOptions& db_options);
  Status CloseCsnlog();

 private:
  CSNLOGCtlData lsn_csn_log_;

  bool need_two_phase_txn_mgr_;
  TwoPhaseTxnManager two_phase_txn_mgr_;
};

}  // namespace ROCKSDB_NAMESPACE
#pragma once

#include "monitoring/instrumented_mutex.h"
#include "rocksdb/env.h"
#include "rocksdb/file_system.h"
#include "rocksdb/gaussdb/xlog.h"
#include "rocksdb/gaussdb/xlog_applyer.h"
#include "rocksdb/options.h"
#include "rocksdb/status.h"
#include "rocksdb/utilities/transaction_db.h"
#include "utilities/transactions/gaussdb/xlog/manifest_applyer.h"
#include "utilities/transactions/gaussdb/xlog/wal_applyer.h"

namespace ROCKSDB_NAMESPACE {

class XlogApplyerImpl : public XlogApplyer {
 public:
  XlogApplyerImpl(const DBOptions& db_options, const std::string& dbname,
                  bool own_info_log);

  XlogApplyerImpl(const DBOptions& db_options,
                  const TransactionDBOptions& txn_db_options,
                  const std::string& dbname, bool own_info_log);

  XlogApplyerImpl(const XlogApplyerImpl&) = delete;
  void operator=(const XlogApplyerImpl&) = delete;

  virtual ~XlogApplyerImpl();

  Status Open();

  virtual Status Close() override;

  virtual Status ApplyXlog(XlogDBId xlog_db_id, LogDataType log_data_type,
                           const char* log_data, size_t log_data_len,
                           XlogLsn log_number) override;

  virtual Status Checkpoint(uint64_t *redo_log_number) override;

  uint64_t ManifestFileNumber() const;

  std::string GetDbName() const;

  Status GetSortedCsnLogFiles(std::vector<std::string>& csn_log_files);

  Status GetCommitSeqeunceNumber(SequenceNumber unprepare_seq,
                                 CommitSequenceNumber& csn);

  std::unordered_map<Xid, TwoPhaseTxnHandle*> Test_GetTwoPhaseTxns();
  Status Test_GetTwoPhaseTxnFiles(std::vector<std::string>& files);

  std::unordered_map<uint32_t, uint64_t> GetColumnFamilyMaxLogNumber() const override;

 private:
  IOStatus InitDirectory();

  std::shared_ptr<Logger> GetLogger();

  Env* GetEnv();

 private:
  const std::string dbname_;
  const DBOptions db_options_;
  const TransactionDBOptions txn_db_options_;
  const ImmutableDBOptions immutable_db_options_;
  const FileOptions file_options_;
  // Flag to check whether we allocated and own the info log file
  bool own_info_log_;

  Env* const env_;
  std::shared_ptr<FileSystem> fs_;
  std::unique_ptr<FSDirectory> db_dir_;

  ManifestApplyer manifest_applyer_;
  WalApplyer wal_applyer_;

  bool closed_;

  InstrumentedMutex checkpoint_mutex_;
};

};  // namespace ROCKSDB_NAMESPACE
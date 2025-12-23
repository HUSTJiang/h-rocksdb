#pragma once

#include <vector>

#include "db/log_reader.h"
#include "rocksdb/env.h"
#include "rocksdb/file_system.h"
#include "rocksdb/gaussdb/lsm_backup_manifest_applyer.h"
#include "rocksdb/gaussdb/xlog.h"
#include "rocksdb/io_status.h"
#include "rocksdb/metadata.h"
#include "rocksdb/options.h"
#include "rocksdb/status.h"
#include "utilities/transactions/gaussdb/backup/backup_manifest_handler.h"
namespace ROCKSDB_NAMESPACE {

class LsmBackupManifestApplyer : public LsmBackupManifestApplyerBase {
 public:
  LsmBackupManifestApplyer(
      const DBOptions* db_options,
      const std::unordered_map<uint32_t, ColumnFamilyOptions>& cf_opts_map,
      const FileOptions& file_options, const std::string& dbname,
      const std::string& obs_path, const std::string& backup_path,
      const int dblevel);
  LsmBackupManifestApplyer(const LsmBackupManifestApplyer&) = delete;
  void operator=(const LsmBackupManifestApplyer&) = delete;
  virtual ~LsmBackupManifestApplyer() {}

  virtual Status GetFileInfos(const XlogLsn end_lsn,
                              std::vector<LSMBackupFileInfo>& sstinfos,
                              LSMBackupFileInfo& manifestinfo,
                              LSMBackupFileInfo& currentinfo);
  virtual Status GetCsnLogInfos(std::vector<LSMBackupFileInfo>& csnloginfos);
  virtual Status GetTwoPhaseTxnFileInfos(
      std::vector<LSMBackupFileInfo>& two_phase_txn_file_infos);

 private:
  Status InitHandlerAndExcuIterate(const XlogLsn end_lsn,
                                   uint64_t manifest_file_number);
  Status GetManifestFilesPathInDbDesc(std::vector<uint64_t>& filenums_desc);
  Status ExecuteReplayManifest(const XlogLsn end_lsn,
                               const std::vector<uint64_t>& filenums_desc);

 private:
  const DBOptions* db_options_;
  const FileOptions& file_options_;
  const std::unordered_map<uint32_t, ColumnFamilyOptions>& cf_opts_map_;
  const std::string dbname_;
  const std::string obs_path_;
  const std::string backup_path_;
  const int dblevel_;

  Env* const env_;
  std::shared_ptr<FileSystem> const fs_;
  std::unique_ptr<LsmBackupManifestHandler> handler_;

  struct LogReporter : public log::Reader::Reporter {
    Status* status;
    virtual void Corruption(size_t /*bytes*/, const Status& s) override {
      if (status->ok()) {
        *status = s;
      }
    }
  };
};
}  // namespace ROCKSDB_NAMESPACE

#pragma once

#include "rocksdb/file_system.h"
#include "rocksdb/metadata.h"
#include "rocksdb/options.h"
#include "rocksdb/rocksdb_namespace.h"

namespace ROCKSDB_NAMESPACE {

struct LSMBackupFileInfo : public LiveFileStorageInfo {
  // Unix time when the SST file is created.
  // 在增量备份校验时，如果没有checksum存在，就使用file_creation_time
  uint64_t file_creation_time = 0;
};

class LsmBackupManifestApplyerBase {
 public:
  // Open the applyer with the paraemters provided.
  // Stores a pointer to a heap-allocated database in *ptr
  //
  // Caller must delete *ptr when it is no longer needed.
  static void Create(
      const DBOptions* db_options,
      const std::unordered_map<uint32_t, ColumnFamilyOptions>& cf_opts_map,
      const FileOptions& file_options, const std::string& dbname,
      const std::string& obs_path, const std::string& backup_path,
      const int dblevel, LsmBackupManifestApplyerBase** ptr);

  LsmBackupManifestApplyerBase() {}

  LsmBackupManifestApplyerBase(const LsmBackupManifestApplyerBase&) = delete;
  void operator=(const LsmBackupManifestApplyerBase&) = delete;

  virtual ~LsmBackupManifestApplyerBase() {}

  virtual Status GetFileInfos(const XlogLsn end_lsn,
                              std::vector<LSMBackupFileInfo>& sstinfos,
                              LSMBackupFileInfo& manifestinfo,
                              LSMBackupFileInfo& currentinfo) = 0;
  virtual Status GetCsnLogInfos(
      std::vector<LSMBackupFileInfo>& csnloginfos) = 0;
  virtual Status GetTwoPhaseTxnFileInfos(
      std::vector<LSMBackupFileInfo>& two_phase_txn_file_infos) = 0;
};

}  // namespace ROCKSDB_NAMESPACE
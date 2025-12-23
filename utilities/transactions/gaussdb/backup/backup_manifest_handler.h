#pragma once

#include <vector>

#include "db/log_writer.h"
#include "db/version_edit_handler.h"
#include "rocksdb/gaussdb/lsm_backup_manifest_applyer.h"
#include "rocksdb/gaussdb/xlog.h"
#include "rocksdb/status.h"
namespace ROCKSDB_NAMESPACE {

namespace LSMBACKUP {
enum LsmBackupStatus : unsigned char {
  kInit = 0,
  kInRead = 1,
  kInvaildFile = 2,
  kInitManifest = 3,
  kMaxS
};
}
class LsmBackupManifestHandler : public VersionEditHandlerBase {
 public:
  LsmBackupManifestHandler(
      const DBOptions* db_options,
      const std::unordered_map<uint32_t, ColumnFamilyOptions>& cf_opts_map,
      const FileOptions& file_options, const std::string& db_name,
      const std::string& backup_path, const XlogLsn end_lsn,
      const uint64_t manifest_file_number, const std::string& sst_obs_path,
      const int dblevel)
      : db_options_(db_options),
        cf_opts_map_(cf_opts_map),
        file_options_(file_options),
        dbname_(db_name),
        backup_path_(backup_path),
        end_lsn_(end_lsn),
        manifest_file_number_(manifest_file_number),
        sst_obs_path_(sst_obs_path),
        dblevel_(dblevel),
        env_(db_options_->env),
        fs_(env_->GetFileSystem()) {}

  ~LsmBackupManifestHandler() override {}

  LSMBACKUP::LsmBackupStatus GetBackupStatus() { return backup_status_; }
  Status GetLsmBackupFilesInfo(std::vector<LSMBackupFileInfo>& sstinfos,
                               LSMBackupFileInfo& manifestinfo,
                               LSMBackupFileInfo& currentinfo);
  Status GenerateBackupCurrentFile();

 protected:
  Status ApplyVersionEdit(VersionEdit& edit,
                          ColumnFamilyData** /*unused*/) override;

 private:
  Status InitManifestWriter(const uint64_t manifest_file_number);
  Status GenerateVersionSet();
  Status GetSSTInfos(std::vector<LSMBackupFileInfo>& sstinfos,
                     VersionSet* version_set);
  Status GetManifestInfo(LSMBackupFileInfo& sstinfos, VersionSet* version_set);
  Status GetCurrentInfo(LSMBackupFileInfo& currentinfo);
  Status AppendIntoNewManifest(const VersionEdit& edit,
                               const XlogLsn xlog_lsn = 0);

  Status GenerateObsDir(const uint32_t cf_id, std::string& absolute_sstdir);

 private:
  const DBOptions* db_options_;
  const std::unordered_map<uint32_t, ColumnFamilyOptions>& cf_opts_map_;
  const FileOptions& file_options_;
  const std::string dbname_;
  const std::string backup_path_;
  const XlogLsn end_lsn_;
  const uint64_t manifest_file_number_;
  const std::string sst_obs_path_;
  const int dblevel_;
  Env* const env_;
  std::shared_ptr<FileSystem> const fs_;

  // open lazily
  std::unique_ptr<log::Writer> manifest_writer_;
  LSMBACKUP::LsmBackupStatus backup_status_ = LSMBACKUP::LsmBackupStatus::kInit;
  bool need_check_record_ = true;
  Options options_;
};
}  // namespace ROCKSDB_NAMESPACE
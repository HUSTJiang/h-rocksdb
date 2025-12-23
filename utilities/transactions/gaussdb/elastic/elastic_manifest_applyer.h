#pragma once

#include <set>
#include <unordered_map>

#include "db/log_writer.h"
#include "db/version_edit_handler.h"
#include "rocksdb/file_system.h"
#include "rocksdb/gaussdb/lsm_elastic_manifest_applyer.h"
#include "rocksdb/gaussdb/xlog.h"
#include "rocksdb/options.h"


namespace ROCKSDB_NAMESPACE {

class LSMElasticManifestApplyer;

class LSMElasticManifestHandler : public VersionEditHandlerBase {

public:
  LSMElasticManifestHandler(LSMElasticManifestApplyer *manifest_applyer):
      manifest_applyer_(manifest_applyer) {}
  ~LSMElasticManifestHandler() override {}
protected:
  Status ApplyVersionEdit(VersionEdit& edit, 
                            ColumnFamilyData** /*unused*/) override;

private:
  LSMElasticManifestApplyer* manifest_applyer_;
};

class LSMElasticManifestApplyer : public LSMElasticManifestApplyerBase{

public:
  LSMElasticManifestApplyer(const DBOptions& db_options, const std::string& dbname, 
                            const FileOptions& file_options, const std::string manifest_file_name)
                          : db_options_(db_options), 
                          env_(db_options.env),
                          file_options_(file_options),
                          dbname_(dbname),
                          manifest_file_name_(manifest_file_name),
                          fs_(env_->GetFileSystem()) {}
  virtual ~LSMElasticManifestApplyer();
  LSMElasticManifestApplyer(const LSMElasticManifestApplyer&) = delete;
  void operator=(const LSMElasticManifestApplyer&) = delete;

  virtual Status Open();
  virtual Status Close();
  Status AppendIntoNewManifest(const VersionEdit& edit, const XlogLsn xlog_lsn);

private:
  Status InitManifestWriter(const uint64_t manifest_file_number);
  Status ResetLSNFromManifest();
  IOStatus InitDirectory();
  Status RenameNewManifest();
  Status SyncNewManifest();
private:
  friend class LSMElasticManifestHandler;

  const ImmutableDBOptions db_options_;
  Env* const env_;
  const FileOptions& file_options_;
  const std::string dbname_;
  const std::string manifest_file_name_;
  std::shared_ptr<FileSystem> const fs_;
  std::unique_ptr<FSDirectory> db_dir_;
  uint64_t manifest_file_number_;
  uint64_t new_manifest_file_number_;
  // open lazily
  std::unique_ptr<log::Writer> manifest_writer_;
};

}  //namespace ROCKSDB_NAMESPACE
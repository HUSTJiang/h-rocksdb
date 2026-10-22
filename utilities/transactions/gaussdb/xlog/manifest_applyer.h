#pragma once

#include <set>
#include <unordered_map>

#include "db/log_writer.h"
#include "db/version_edit_handler.h"
#include "delta/gdct_delete_memtable.h"
#include "rocksdb/file_system.h"
#include "rocksdb/gaussdb/xlog.h"
#include "rocksdb/options.h"

namespace ROCKSDB_NAMESPACE {

class ManifestApplyer;

class ManifestRecoverHandler : public VersionEditHandlerBase {
 public:
  ManifestRecoverHandler(ManifestApplyer* manifest_applyer);

  ~ManifestRecoverHandler() override {}

  XlogLsn GetLastXlogLsn();

 protected:
  Status ApplyVersionEdit(VersionEdit& edit,
                          ColumnFamilyData** /*unused*/) override;

 private:
  ManifestApplyer* manifest_applyer_;
  XlogLsn last_xlog_lsn_;
};

class ManifestApplyer {
 public:
  ManifestApplyer(const ImmutableDBOptions* db_options,
                  const FileOptions& file_options, const std::string& dbname);
  ~ManifestApplyer();

  ManifestApplyer(const ManifestApplyer&) = delete;
  void operator=(const ManifestApplyer&) = delete;

  Status Open();
  Status Close();

  Status NewManifest(const char* log_data, size_t log_data_len,
                     FSDirectory* dir_contains_current_file);

  Status ApplyVersionEdit(const Slice& record, XlogLsn xlog_lsn);

  SequenceNumber GetGlobalNonZeroSmallestSequenceNumber() const;

  static Status VersionEditToString(const char* log_data, size_t log_data_len,
                                    std::stringstream& ss);
  static void NewManifestToString(const char* log_data, size_t log_data_len,
                                  std::stringstream& ss);

  uint64_t ManifestFileNumber() const;

  void UpdateColumnFamilyMaxLogNumber(const uint32_t column_family, const uint64_t log_number);
  std::unordered_map<uint32_t, uint64_t> GetColumnFamilyMaxLogNumber() const;

 private:
  friend class ManifestRecoverHandler;

  Status RecoverFromOneManifest(uint64_t manifest_file_number, uint64_t& read_offset);
  Status RecoverFromManifest();
  Status Recover();

  Status UpdateNonZeroSmallestSeq(const VersionEdit& edit);
  Status UpdateNonZeroSmallestSeqWhenSwitchNewManifest(
      uint64_t new_manifest_log_file_number,
      const char* new_manifest_log_file_content,
      size_t new_manifest_log_file_size);

  Status InitManifestWriter(uint64_t manifest_file_number, uint64_t file_offset);
  void CleanOldManifest();

  IOStatus UpdateCurrentFile(uint64_t new_manifest_log_file_number,
                             FSDirectory* dir_contains_current_file);

  Status SwitchNewManifest(uint64_t new_manifest_log_file_number,
                           const char* new_manifest_log_file_content,
                           size_t new_manifest_log_file_size,
                           FSDirectory* dir_contains_current_file);

  Status CheckCurrentAndManifest(uint64_t &manifest_file_number_from_current);

 private:
  const ImmutableDBOptions* const db_options_;
  const FileOptions& file_options_;
  const std::string dbname_;
  Env* const env_;
  std::shared_ptr<FileSystem> const fs_;

  uint64_t manifest_file_number_;

  uint64_t manifest_file_offset_;

  XlogLsn last_xlog_lsn_;

  // open lazily
  std::unique_ptr<log::Writer> manifest_writer_;

  // file number -> file's non zero smallest sequence number
  std::unordered_map<uint64_t, SequenceNumber> file_non_zero_smallest_seqs_;
  // Logical GDCT records are outside SSTs but still require CSNLOG state.
  std::unordered_map<uint32_t, std::unique_ptr<GDCTDeleteMemTable>>
      gdct_exact_deletes_;

  // current alive manifest files
  std::set<uint64_t> manifest_file_numbers_;

  // column family id -> max log number
  std::unordered_map<uint32_t, uint64_t> column_family_max_log_number_;

  // upon recovery starts, if CURRENT and MANIFEST file are not matched,
  // wait for a kNewManifest xlog record to recover to a consistent state
  bool wait_new_manifest_applied_ = false;
};

}  // namespace ROCKSDB_NAMESPACE

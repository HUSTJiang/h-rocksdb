#include "utilities/transactions/gaussdb/backup/backup_manifest_applyer.h"

#include "db/version_set.h"
#include "file/file_util.h"
#include "logging/logging.h"
#include "utilities/transactions/csnlog/slru.h"
#include "utilities/transactions/csnlog/csnlog.h"
#include "utilities/transactions/gaussdb/two_phase/two_phase_txn_manager.h"

namespace {
constexpr char kPathSeparator = '/';
}

namespace ROCKSDB_NAMESPACE {

void LsmBackupManifestApplyerBase::Create(
    const DBOptions* db_options,
    const std::unordered_map<uint32_t, ColumnFamilyOptions>& cf_opts_map,
    const FileOptions& file_options, const std::string& dbname,
    const std::string& obs_path, const std::string& backup_path,
    const int dblevel, LsmBackupManifestApplyerBase** ptr) {
  assert(ptr);
  *ptr = nullptr;

  LsmBackupManifestApplyer* impl =
      new LsmBackupManifestApplyer(db_options, cf_opts_map, file_options,
                                   dbname, obs_path, backup_path, dblevel);
  *ptr = impl;
}

LsmBackupManifestApplyer::LsmBackupManifestApplyer(
    const DBOptions* db_options,
    const std::unordered_map<uint32_t, ColumnFamilyOptions>& cf_opts_map,
    const FileOptions& file_options, const std::string& dbname,
    const std::string& obs_path, const std::string& backup_path,
    const int dblevel)
    : db_options_(db_options),
      file_options_(file_options),
      cf_opts_map_(cf_opts_map),
      dbname_(dbname),
      obs_path_(obs_path),
      backup_path_(backup_path),
      dblevel_(dblevel),
      env_(db_options_->env),
      fs_(env_->GetFileSystem()) {}

Status LsmBackupManifestApplyer::GetFileInfos(
    const XlogLsn end_lsn, std::vector<LSMBackupFileInfo>& sstinfos,
    LSMBackupFileInfo& manifestinfo, LSMBackupFileInfo& currentinfo) {
  std::vector<uint64_t> filenums_desc;
  Status status = GetManifestFilesPathInDbDesc(filenums_desc);
  if (!status.ok()) {
    return status;
  }
  status = ExecuteReplayManifest(end_lsn, filenums_desc);
  if (!status.ok()) {
    return status;
  }
  status = handler_->GetLsmBackupFilesInfo(sstinfos, manifestinfo, currentinfo);
  return status;
}

Status LsmBackupManifestApplyer::GetCsnLogInfos(
    std::vector<LSMBackupFileInfo>& csnlogfiles) {
  csnlogfiles.clear();
  IOOptions io_opts;
  std::vector<FileAttributes> filesincsnlogdir;
  std::string csnlog_dir = dbname_ + kPathSeparator + CSN_LOG_DIR;
  IOStatus io_s = fs_->GetChildrenFileAttributes(csnlog_dir, io_opts,
                                                 &filesincsnlogdir, nullptr);
  if (!io_s.ok()) {
    return io_s;
  }

  if (UNLIKELY(filesincsnlogdir.empty())) {  // 一般不会触发
    std::string msg("csnlog dir is empty, dir is : ");
    msg += csnlog_dir;
    return Status::NotFound(msg);
  }

  for (const auto& csnlogfile : filesincsnlogdir) {
    std::string name = csnlogfile.name;
    if (SlruCtlData::SlruFileIsValid(name.c_str())) {
      csnlogfiles.emplace_back();
      LSMBackupFileInfo& info = csnlogfiles.back();
      info.relative_filename = name;
      info.directory = csnlog_dir;
      info.file_number = 0;  // csnlog不参与rocksdb的文件number序列,设置为0
      info.size = csnlogfile.size_bytes;
      info.file_type = kCsnLogFile;
      info.file_checksum_func_name = kUnknownFileChecksumFuncName;
      info.file_checksum = kUnknownFileChecksum;
      std::string csnlog_abs_path = csnlog_dir + kPathSeparator + name;
      uint64_t file_mtime = 0;
      io_s = fs_->GetFileModificationTime(csnlog_abs_path, io_opts, &file_mtime,
                                          nullptr);
      if (!io_s.ok()) {
        return io_s;
      }
      info.file_creation_time = file_mtime;
    }
  }
  return Status::OK();
}

Status LsmBackupManifestApplyer::GetTwoPhaseTxnFileInfos(
    std::vector<LSMBackupFileInfo>& two_phase_txn_file_infos) {
  two_phase_txn_file_infos.clear();
  IOOptions io_opts;
  std::vector<FileAttributes> two_phase_txn_files;
  std::string two_phase_txn_file_dir = TwoPhaseTxnManager::TwoPhaseDir(dbname_);
  IOStatus io_s = fs_->GetChildrenFileAttributes(
      two_phase_txn_file_dir, io_opts, &two_phase_txn_files, nullptr);
  if (!io_s.ok()) {
    return io_s;
  }

  if (UNLIKELY(two_phase_txn_files.empty())) {
    std::string msg("two phase txn file dir is empty, dir is : ");
    msg += two_phase_txn_file_dir;
    return Status::NotFound(msg);
  }

  for (const auto& two_phase_txn_file : two_phase_txn_files) {
    std::string name = two_phase_txn_file.name;
    if (TwoPhaseTxnManager::TwoPhaseFileIsValid(name)) {
      two_phase_txn_file_infos.emplace_back();
      LSMBackupFileInfo& info = two_phase_txn_file_infos.back();
      info.relative_filename = name;
      info.directory = two_phase_txn_file_dir;
      info.file_number = 0;
      info.size = two_phase_txn_file.size_bytes;
      info.file_type = kTwoPhaseTxnFile;
      info.file_checksum_func_name = kUnknownFileChecksumFuncName;
      info.file_checksum = kUnknownFileChecksum;
      std::string two_phase_txn_file_abs_path =
          two_phase_txn_file_dir + kPathSeparator + name;
      uint64_t file_mtime = 0;
      io_s = fs_->GetFileModificationTime(two_phase_txn_file_abs_path, io_opts,
                                          &file_mtime, nullptr);
      if (!io_s.ok()) {
        return io_s;
      }
      info.file_creation_time = file_mtime;
    }
  }
  return Status::OK();
}

Status LsmBackupManifestApplyer::InitHandlerAndExcuIterate(
    const XlogLsn end_lsn, const uint64_t manifest_file_number) {
  std::string manifest_path = DescriptorFileName(dbname_, manifest_file_number);
  handler_ = std::make_unique<LsmBackupManifestHandler>(
      db_options_, cf_opts_map_, file_options_, dbname_, backup_path_, end_lsn,
      manifest_file_number, obs_path_, dblevel_);
  std::unique_ptr<SequentialFileReader> file_reader;
  {
    std::unique_ptr<FSSequentialFile> file;
    // these are just for performance reasons, not correctness,
    // so we're fine using the defaults
    IOStatus s =
        fs_->NewSequentialFile(manifest_path, FileOptions(), &file, nullptr);
    if (!s.ok()) {
      return s;
    }
    file_reader = std::make_unique<SequentialFileReader>(
        std::move(file), manifest_path, /*io_tracer=*/nullptr);
  }
  LogReporter reporter;
  Status log_read_status;
  reporter.status = &log_read_status;
  log::Reader reader(nullptr, std::move(file_reader), &reporter,
                     true /* checksum */, 0 /* log_number */);
  handler_->Iterate(reader, &log_read_status);
  return Status::OK();
}
Status LsmBackupManifestApplyer::GetManifestFilesPathInDbDesc(
    std::vector<uint64_t>& filenums_desc) {
  std::vector<std::string> files_in_dbname;
  IOOptions io_opts;
  io_opts.do_not_recurse = true;
  IOStatus io_s = fs_->GetChildren(dbname_, io_opts, &files_in_dbname, nullptr);
  if (!io_s.ok()) {
    return io_s;
  }
  for (const std::string& file : files_in_dbname) {
    uint64_t number = 0;
    FileType type = kWalFile;
    if (ParseFileName(file, &number, &type) && type == kDescriptorFile) {
      filenums_desc.push_back(number);
    }
  }
  if (filenums_desc.empty()) {
    return Status::NotFound();
  }
  // 倒叙生成Manifest文件列表
  std::sort(filenums_desc.begin(), filenums_desc.end(),
            std::greater<uint64_t>());
  return Status::OK();
}
Status LsmBackupManifestApplyer::ExecuteReplayManifest(
    const XlogLsn end_lsn, const std::vector<uint64_t>& filenums_desc) {
  for (auto manifest_file_number : filenums_desc) {
    Status status = InitHandlerAndExcuIterate(end_lsn, manifest_file_number);
    if (!status.ok()) {
      return status;
    }

    status = handler_->status();
    // 受限于VersionEditHandlerBase::Iterate的框架逻辑
    // 不能只依赖于handler的status判断状态，还需要辅助一个状态成员不然可能吞报错
    // 为了避免做侵入式修改，使用TxnSnapshotTooOld表示提前结束，如果需要的话，新增报错码
    if (handler_->GetBackupStatus() == LSMBACKUP::LsmBackupStatus::kInRead &&
        (status == Status::OK() || status == Status::TxnSnapshotTooOld())) {
      Status s = handler_->GenerateBackupCurrentFile();
      return s;  // 读取结束
    } else if (handler_->GetBackupStatus() ==
                   LSMBACKUP::LsmBackupStatus::kInvaildFile &&
               status == Status::NotFound()) {
      continue;  // 切换下一个文件
    } else {
      return status;  // 其他情况，直接返回状态
    }
  }
  // 如果到最后都没有读取成功，需要报错
  return Status::NotFound("Couldn't find the correct manifest file");
}
}  // namespace ROCKSDB_NAMESPACE

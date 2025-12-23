
#include "utilities/transactions/gaussdb/backup/backup_manifest_handler.h"

#include "db/log_writer.h"
#include "db/version_set.h"
#include "file/file_util.h"
#include "logging/logging.h"
#include "rocksdb/io_status.h"
#include "rocksdb/slice.h"
namespace {
// References ldbtools DumpManifestFile func conf
constexpr int LRUCACHE_PARAM = 10;
constexpr char kPathSeparator = '/';
}  // namespace

namespace ROCKSDB_NAMESPACE {

Status LsmBackupManifestHandler::GetLsmBackupFilesInfo(
    std::vector<LSMBackupFileInfo>& sstinfos, LSMBackupFileInfo& manifestinfo,
    LSMBackupFileInfo& currentinfo) {
  // References ldbtools DumpManifestFile func
  EnvOptions sopt;
  std::string dbname(sst_obs_path_);
  Options options;
  std::shared_ptr<Cache> tc(NewLRUCache(options.max_open_files - LRUCACHE_PARAM,
                                        options.table_cache_numshardbits));
  // Notice we are ufile_checksum_gen_factorysing the default options not
  // through SanitizeOptions(), if VersionSet::DumpManifest() depends on any
  // option done by SanitizeOptions(), we need to initialize it manually.
  options.db_paths.emplace_back(sst_obs_path_, 0);
  options.num_levels = dblevel_;
  WriteController wc(options.delayed_write_rate);
  WriteBufferManager wb(options.db_write_buffer_size);
  ImmutableDBOptions immutable_db_options(options);
  VersionSet vesion_set(dbname, &immutable_db_options, sopt, tc.get(), &wb, &wc,
                        /*block_cache_tracer=*/nullptr, /*io_tracer=*/nullptr,
                        /*db_id*/ "", /*db_session_id*/ "");
  std::string manifest_fname =
      DescriptorFileName(backup_path_, manifest_file_number_);
  // 关闭标准输出，只进行version_set构建
  Status s =
      vesion_set.DumpManifest(options, manifest_fname, false, false, false);
  if (!s.ok()) {
    return s;
  }
  s = this->GetManifestInfo(manifestinfo, &vesion_set);
  if (!s.ok()) {
    return s;
  }
  s = this->GetSSTInfos(sstinfos, &vesion_set);
  if (!s.ok()) {
    return s;
  }
  s = this->GetCurrentInfo(currentinfo);
  return s;
}
Status LsmBackupManifestHandler::ApplyVersionEdit(
    VersionEdit& edit, ColumnFamilyData** /*unused*/) {
  XlogLsn xlog_lsn = edit.GetXlogLsn();

  backup_status_ = LSMBACKUP::LsmBackupStatus::kInRead;
  // note : 如果之后所以的edit都有lsn，这部分处理可以简化
  // 目前只有在启动时候开始的几条edit是没有lsn信息的，一旦开始有，之后是都有的
  if (need_check_record_) {
    // 有此场景：如果在没有check record通过时
    // 没有遇到lsn，就可以认为它是最老的一个manifest，先将这些edit进行输出
    if (xlog_lsn == 0) {
      Status s = AppendIntoNewManifest(edit);  // 不带有lsn写入
      return s;
    } else if (xlog_lsn >= end_lsn_) {  // 第一条lsn大于等于end_lsn
      backup_status_ = LSMBACKUP::LsmBackupStatus::kInvaildFile;
      return Status::NotFound(
          "This manifile file does not match, look for the previous");
    } else {
      need_check_record_ = false;
    }
  }

  // 通过校验，之后的edit必须都带有lsn
  if (xlog_lsn == 0) {
    std::string msg("current edit lsn is 0 after check record! edit : ");
    msg += edit.DebugString();
    std::string manifest_path =
        DescriptorFileName(dbname_, manifest_file_number_);
    msg += "manifest file is: ";
    msg += manifest_path;
    msg += "\n end_lsn is : ";
    msg += std::to_string(end_lsn_);
    return Status::Corruption(msg);
  } else if (xlog_lsn < end_lsn_) {
    Status s = AppendIntoNewManifest(edit, xlog_lsn);
    return s;
  } else {
    // 文件没读完提前结束Iter遍历流程 正常结束
    // 为了避免做侵入式修改，使用TxnSnapshotTooOld表示提前结束，如果需要的话，新增报错码
    return Status::TxnSnapshotTooOld(
        "Ending the iterator early, but not in error");
  }
}

Status LsmBackupManifestHandler::InitManifestWriter(
    const uint64_t manifest_file_number) {
  if (UNLIKELY(manifest_writer_.get() != nullptr)) {
    return Status::OK();
  }
  backup_status_ = LSMBACKUP::LsmBackupStatus::kInitManifest;
  std::string new_manifest_path =
      DescriptorFileName(backup_path_, manifest_file_number);

  std::unique_ptr<FSWritableFile> descriptor_file;
  FileOptions opt_file_opts = fs_->OptimizeForManifestWrite(file_options_);
  opt_file_opts.io_options.type = IOType::kManifest;
  IOStatus io_s = fs_->NewWritableFile(new_manifest_path, opt_file_opts,
                                       &descriptor_file, nullptr);
  if (!io_s.ok()) {
    return io_s;
  }

  descriptor_file->SetPreallocationBlockSize(
      db_options_->manifest_preallocation_size);
  FileTypeSet tmp_set = db_options_->checksum_handoff_file_types;
  std::unique_ptr<WritableFileWriter> file_writer(new WritableFileWriter(
      std::move(descriptor_file), new_manifest_path, opt_file_opts, nullptr,
      nullptr, nullptr, db_options_->listeners, nullptr,
      tmp_set.Contains(FileType::kDescriptorFile),
      tmp_set.Contains(FileType::kDescriptorFile)));
  manifest_writer_.reset(new log::Writer(std::move(file_writer), 0, false));

  return Status::OK();
}
Status LsmBackupManifestHandler::GetSSTInfos(
    std::vector<LSMBackupFileInfo>& sstinfos, VersionSet* version_set) {
  sstinfos.clear();
  for (auto cfd : *version_set->GetColumnFamilySet()) {
    if (cfd->IsDropped()) {
      continue;
    }
    VersionStorageInfo& vsi = *cfd->current()->storage_info();
    auto& cf_paths = cfd->ioptions()->cf_paths;

    for (int level = 0; level < vsi.num_levels(); ++level) {
      const auto& level_files = vsi.LevelFiles(level);
      for (const auto& meta : level_files) {
        assert(meta);

        sstinfos.emplace_back();
        LSMBackupFileInfo& info = sstinfos.back();
        std::string obsdir;
        Status s = GenerateObsDir(cfd->GetID(), obsdir);
        if (!s.ok()) {
          return s;
        }
        info.relative_filename = MakeTableFileName(meta->fd.GetNumber());
        info.directory = obsdir;
        info.file_number = meta->fd.GetNumber();
        info.file_type = kTableFile;
        info.size = meta->fd.GetFileSize();
        info.file_checksum_func_name = meta->file_checksum_func_name;
        info.file_checksum = meta->file_checksum;
        if (info.file_checksum_func_name.empty()) {
          info.file_checksum_func_name = kUnknownFileChecksumFuncName;
          info.file_checksum = kUnknownFileChecksum;
        }
        info.temperature = meta->temperature;
        info.file_creation_time = meta->file_creation_time;
      }
    }
  }
  return Status::OK();
}

Status LsmBackupManifestHandler::GetManifestInfo(
    LSMBackupFileInfo& manifestinfo, VersionSet* version_set) {
  std::string manifest_fname = DescriptorFileName(manifest_file_number_);
  std::string manifest_abs_path =
      backup_path_ + kPathSeparator + manifest_fname;
  uint64_t file_mtime = 0;
  IOOptions io_opts;
  IOStatus io_s = fs_->GetFileModificationTime(manifest_abs_path, io_opts,
                                               &file_mtime, nullptr);
  if (!io_s.ok()) {
    return io_s;
  }

  manifestinfo.relative_filename = manifest_fname;
  manifestinfo.directory = backup_path_;
  manifestinfo.file_number = manifest_file_number_;
  manifestinfo.file_type = kDescriptorFile;
  manifestinfo.size = version_set->manifest_file_size();
  manifestinfo.file_checksum_func_name = kUnknownFileChecksumFuncName;
  manifestinfo.file_checksum = kUnknownFileChecksum;
  manifestinfo.file_creation_time = file_mtime;
  return Status::OK();
}

Status LsmBackupManifestHandler::GenerateObsDir(const uint32_t cf_id,
                                                std::string& absolute_sstdir) {
  std::string bucketpath;
  auto iter = cf_opts_map_.find(cf_id);
  if (iter != cf_opts_map_.end()) {
    std::vector<DbPath> paths = iter->second.cf_paths;
    if (paths.empty()) {
      std::string msg("empty cf path in cfoption, cf_id: ");
      msg += std::to_string(cf_id);
      return Status::Corruption(msg);
    }
    absolute_sstdir = sst_obs_path_ + kPathSeparator + paths[0].path;
    return Status::OK();
  } else {
    std::string msg("cf_id not found in cfoption map, cf_id: ");
    msg += std::to_string(cf_id);
    return Status::Corruption(msg);
  }
}

Status LsmBackupManifestHandler::AppendIntoNewManifest(const VersionEdit& edit,
                                                       const XlogLsn xlog_lsn) {
  Status s = InitManifestWriter(manifest_file_number_);
  if (!s.ok()) {
    return s;
  }
  std::string rec;
  edit.EncodeTo(&rec);
  if (xlog_lsn != 0) {
    VersionEdit::AppendXlogLsnEncodeTo(&rec, xlog_lsn);
  }
  IOStatus io_s = manifest_writer_->AddRecord(Slice(rec));
  if (!io_s.ok()) {
    return io_s;
  }
  ImmutableDBOptions im_db_options(*db_options_);
  io_s = SyncManifest(&im_db_options, manifest_writer_->file());
  if (!io_s.ok()) {
    return io_s;
  }
  return Status::OK();
}
Status LsmBackupManifestHandler::GenerateBackupCurrentFile() {
  std::string current_fname = CurrentFileName(backup_path_);
  std::string currentfile_contents =
      DescriptorFileName(manifest_file_number_) + "\n";
  Status s = WriteStringToFile(env_, currentfile_contents, current_fname);
  return s;
}

Status LsmBackupManifestHandler::GetCurrentInfo(
    LSMBackupFileInfo& currentinfo) {
  IOOptions io_opts;
  uint64_t file_size = 0;
  std::string current_fname = CurrentFileName(backup_path_);
  IOStatus io_s = fs_->GetFileSize(current_fname, io_opts, &file_size, nullptr);
  if (!io_s.ok()) {
    return io_s;
  }
  uint64_t file_mtime = 0;
  io_s = fs_->GetFileModificationTime(current_fname, io_opts, &file_mtime,
                                      nullptr);
  if (!io_s.ok()) {
    return io_s;
  }
  currentinfo.relative_filename = kCurrentFileName;
  currentinfo.directory = backup_path_;
  currentinfo.file_number = 0;  // Current不参与rocksdb的文件number序列,设置为0
  currentinfo.size = file_size;
  currentinfo.file_type = kCurrentFile;
  currentinfo.file_checksum_func_name = kUnknownFileChecksumFuncName;
  currentinfo.file_checksum = kUnknownFileChecksum;
  currentinfo.file_creation_time = file_mtime;
  return Status::OK();
}
}  // namespace ROCKSDB_NAMESPACE
#include "utilities/transactions/gaussdb/elastic/elastic_manifest_applyer.h"

#include "db/db_impl/db_impl.h"
#include "db/log_writer.h"
#include "db/version_set.h"
#include "file/file_util.h"
#include "logging/logging.h"
#include "rocksdb/io_status.h"
#include "rocksdb/slice.h"

namespace ROCKSDB_NAMESPACE {

void LSMElasticManifestApplyerBase::Create(const DBOptions &db_options, const std::string &dbname,
                                           const FileOptions &file_options, const std::string manifest_file_name,
                                           LSMElasticManifestApplyerBase **ptr) {
  assert(ptr);
  *ptr = nullptr;
  LSMElasticManifestApplyer *impl =
    new LSMElasticManifestApplyer(db_options, dbname, file_options, manifest_file_name);
  *ptr = impl;
}

Status LSMElasticManifestHandler::ApplyVersionEdit(VersionEdit &edit, ColumnFamilyData ** /*unused*/) {
  Status s = manifest_applyer_->AppendIntoNewManifest(edit, 0);
  return s;
}

LSMElasticManifestApplyer::~LSMElasticManifestApplyer() {}

IOStatus LSMElasticManifestApplyer::InitDirectory() {
  return DBImpl::CreateAndNewDirectory(fs_.get(), dbname_, &db_dir_);
}

Status LSMElasticManifestApplyer::Open() {
  IOStatus io_s = InitDirectory();
  if (!io_s.ok()) {
    return io_s;
  }

  FileType type = kWalFile;
  bool isSuccess = ParseFileName(manifest_file_name_, &manifest_file_number_, &type);
  if (!isSuccess) {
    return Status::Aborted("Manifest file name is invalid");
  }
  assert(type == kDescriptorFile);
  // increase manifest_file_number
  new_manifest_file_number_ = manifest_file_number_ + 1;

  Status s = ResetLSNFromManifest();
  if (!s.ok()) {
    return s;
  }

  return RenameNewManifest();
}

Status LSMElasticManifestApplyer::Close() {
  Status ret;

  IOStatus io_s = db_dir_->Close(IOOptions(), nullptr /* dbg */);
  if (!io_s.ok()) {
    ret = io_s;
  }

  return ret;
}

Status LSMElasticManifestApplyer::ResetLSNFromManifest() {
  std::string manifest_path = DescriptorFileName(dbname_, manifest_file_number_);
  std::unique_ptr<SequentialFileReader> file_reader;
  {
    std::unique_ptr<FSSequentialFile> file;
    // these are just for performance reasons, not correctness,
    // so we're fine using the defaults
    IOStatus s = fs_->NewSequentialFile(manifest_path, FileOptions(), &file, nullptr);
    if (!s.ok()) {
        return s;
    }
    file_reader = std::make_unique<SequentialFileReader>(std::move(file), manifest_path, /*io_tracer=*/nullptr);
  }

  VersionSet::LogReporter reporter;
  Status log_read_status;
  reporter.status = &log_read_status;
  log::Reader reader(nullptr, std::move(file_reader), &reporter, true /* checksum */, 0 /* log_number */);

  LSMElasticManifestHandler handler(this);
  handler.Iterate(reader, &log_read_status);
  Status s = handler.status();
  if (!s.ok()) {
    ROCKS_LOG_INFO(db_options_.info_log, "Reset LSN from manifest %s failed, error=%s", manifest_path.c_str(),
                    s.ToString().c_str());
    return s;
  }
  return SyncNewManifest();
}

Status LSMElasticManifestApplyer::RenameNewManifest() {
  IOOptions io_opts;
  std::string new_manifest_path = DescriptorFileName(dbname_, new_manifest_file_number_);
  std::string old_manifest_path = DescriptorFileName(dbname_, manifest_file_number_);
  IOStatus io_s = fs_->FileExists(new_manifest_path, io_opts, nullptr);
  if (io_s.ok()) {
    fs_->Truncate(new_manifest_path, 0, io_opts, nullptr);
  } else if (!io_s.IsNotFound()) {
    return io_s;
  }

  return fs_->RenameFile(new_manifest_path, old_manifest_path, io_opts, nullptr);
}

Status LSMElasticManifestApplyer::InitManifestWriter(const uint64_t manifest_file_number) {
  if (UNLIKELY(manifest_writer_.get() != nullptr)) {
    return Status::OK();
  }
  std::string manifest_path = DescriptorFileName(dbname_, manifest_file_number);
  std::unique_ptr<FSWritableFile> descriptor_file;
  FileOptions opt_file_opts = fs_->OptimizeForManifestWrite(file_options_);
  opt_file_opts.io_options.type = IOType::kManifest;
  IOStatus io_s = fs_->ReopenWritableFile(manifest_path, opt_file_opts, &descriptor_file, nullptr);
  if (!io_s.ok()) {
    return io_s;
  }
  descriptor_file->SetPreallocationBlockSize(db_options_.manifest_preallocation_size);
  FileTypeSet tmp_set = db_options_.checksum_handoff_file_types;
  std::unique_ptr<WritableFileWriter> file_writer(new WritableFileWriter(
      std::move(descriptor_file), manifest_path, opt_file_opts, nullptr, nullptr, nullptr, db_options_.listeners,
      nullptr, tmp_set.Contains(FileType::kDescriptorFile), tmp_set.Contains(FileType::kDescriptorFile)));
  manifest_writer_.reset(new log::Writer(std::move(file_writer), 0, false));

  return Status::OK();
}

Status LSMElasticManifestApplyer::AppendIntoNewManifest(const VersionEdit &edit, const XlogLsn xlog_lsn) {
  Status s = InitManifestWriter(new_manifest_file_number_);
  if (!s.ok()) {
    return s;
  }
  std::string rec;
  edit.EncodeTo(&rec);
  VersionEdit::AppendXlogLsnEncodeTo(&rec, xlog_lsn);
  IOStatus io_s = manifest_writer_->AddRecord(Slice(rec));
  if (!io_s.ok()) {
    return io_s;
  }

  return Status::OK();
}

Status LSMElasticManifestApplyer::SyncNewManifest() {
  IOStatus io_s;
  ImmutableDBOptions im_db_options(db_options_);
  io_s = SyncManifest(&im_db_options, manifest_writer_->file());
  if (!io_s.ok()) {
    return io_s;
  }

  return Status::OK();
}

}  // namespace ROCKSDB_NAMESPACE
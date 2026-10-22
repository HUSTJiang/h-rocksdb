#include "utilities/transactions/gaussdb/xlog/manifest_applyer.h"

#include "db/version_set.h"
#include "delta/gdct_delete_memtable.h"
#include "file/filename.h"
#include "file/read_write_util.h"
#include "logging/logging.h"
#include "utilities/transactions/gaussdb/utils/mem_file.h"

namespace ROCKSDB_NAMESPACE {

ManifestRecoverHandler::ManifestRecoverHandler(
    ManifestApplyer* manifest_applyer)
    : VersionEditHandlerBase(),
      manifest_applyer_(manifest_applyer),
      last_xlog_lsn_(kInvalidXlogLsn) {}

XlogLsn ManifestRecoverHandler::GetLastXlogLsn() { return last_xlog_lsn_; }

Status ManifestRecoverHandler::ApplyVersionEdit(VersionEdit& edit,
                                                ColumnFamilyData** /*unused*/) {
  // edit record written to manifest log during manifest rewrite may not have
  // xlog lsn
  XlogLsn xlog_lsn = edit.GetXlogLsn();
  assert(xlog_lsn == kInvalidXlogLsn || xlog_lsn >= last_xlog_lsn_);
  last_xlog_lsn_ = std::max(last_xlog_lsn_, xlog_lsn);

  if (edit.HasLogNumber()) {
    assert(!edit.IsColumnFamilyDrop());
    const uint32_t column_family = edit.GetColumnFamily();
    const uint64_t log_number = edit.GetLogNumber();
    manifest_applyer_->UpdateColumnFamilyMaxLogNumber(column_family, log_number);
  }

  return manifest_applyer_->UpdateNonZeroSmallestSeq(edit);
}

ManifestApplyer::ManifestApplyer(const ImmutableDBOptions* db_options,
                                 const FileOptions& file_options,
                                 const std::string& dbname)
    : db_options_(db_options),
      file_options_(file_options),
      dbname_(dbname),
      env_(db_options_->env),
      fs_(env_->GetFileSystem()),
      manifest_file_number_(0),
      manifest_file_offset_(0),
      last_xlog_lsn_(kInvalidXlogLsn) {}

ManifestApplyer::~ManifestApplyer() {}

Status ManifestApplyer::Open() { return Recover(); }
Status ManifestApplyer::Close() {
  for (auto &cf_iter : column_family_max_log_number_) {
    ROCKS_LOG_INFO(db_options_->info_log, "ManifestApplyer closed: column family id %u, max log number %lu",
                   cf_iter.first, cf_iter.second);
  }

  uint64_t manifest_file_number_from_current = 0;
  Status s = CheckCurrentAndManifest(manifest_file_number_from_current);
  assert(s.ok());

  const bool current_and_manifest_match = (manifest_file_number_from_current > 0) &&
                                          (manifest_file_number_from_current == manifest_file_number_);
  if (!current_and_manifest_match) {
    ROCKS_LOG_WARN(db_options_->info_log,
                   "CURRENT and MANIFEST files are not matched: manifest_file_number_from_current %lu manifest_file_number %lu.\n",
                   manifest_file_number_from_current, manifest_file_number_);
    return Status::Corruption("CURRENT and MANIFEST files are not matched");
  }

  return s;
}

Status ManifestApplyer::CheckCurrentAndManifest(uint64_t &manifest_file_number_from_current) {
  assert(!wait_new_manifest_applied_);

  std::string current_fname = CurrentFileName(dbname_);
  Status s = env_->FileExists(current_fname);

  if (!s.ok()) {
    ROCKS_LOG_WARN(db_options_->info_log, "Check CURRENT file failed: %s", s.ToString().c_str());
    return s;
  }

  std::string manifest_path;
  // Read "CURRENT" file, which contains a pointer to manifest file
  s = VersionSet::GetCurrentManifestPath(dbname_, fs_.get(), &manifest_path,
                                         &manifest_file_number_from_current);
  if (!s.ok()) {
    ROCKS_LOG_WARN(db_options_->info_log, "Get MANIFEST file from CURRENT failed: error = %s", s.ToString().c_str());
    return s;
  }

  return Status::OK();
}

Status ManifestApplyer::InitManifestWriter(uint64_t manifest_file_number, uint64_t file_offset) {
  std::string manifest_path = DescriptorFileName(dbname_, manifest_file_number);

  std::unique_ptr<FSWritableFile> descriptor_file;
  FileOptions opt_file_opts = fs_->OptimizeForManifestWrite(file_options_);
  opt_file_opts.io_options.type = IOType::kManifest;
  IOStatus io_s = fs_->ReopenWritableFile(manifest_path, opt_file_opts,
                                          &descriptor_file, nullptr);
  if (!io_s.ok()) {
    return io_s;
  }

  descriptor_file->SetPreallocationBlockSize(
      db_options_->manifest_preallocation_size);
  FileTypeSet tmp_set = db_options_->checksum_handoff_file_types;
  std::unique_ptr<WritableFileWriter> file_writer(new WritableFileWriter(
      std::move(descriptor_file), manifest_path, opt_file_opts, nullptr,
      nullptr, nullptr, db_options_->listeners, nullptr,
      tmp_set.Contains(FileType::kDescriptorFile),
      tmp_set.Contains(FileType::kDescriptorFile)));
  manifest_writer_.reset(new log::Writer(std::move(file_writer), 0, false, file_offset));
  ROCKS_LOG_INFO(db_options_->info_log, "ManifestApplyer set writer file_offset %lu", file_offset);

  return Status::OK();
}

Status ManifestApplyer::RecoverFromOneManifest(uint64_t manifest_file_number, uint64_t &read_offset) {
  std::string manifest_path = DescriptorFileName(dbname_, manifest_file_number);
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

  VersionSet::LogReporter reporter;
  Status log_read_status;
  reporter.status = &log_read_status;
  log::Reader reader(nullptr, std::move(file_reader), &reporter,
                     true /* checksum */, 0 /* log_number */);

  ManifestRecoverHandler handler(this);
  handler.Iterate(reader, &log_read_status);
  Status s = handler.status();
  if (!s.ok()) {
    ROCKS_LOG_INFO(db_options_->info_log, "Recover from %s failed, error=%s",
                   manifest_path.c_str(), s.ToString().c_str());
    return s;
  }

  XlogLsn xlog_lsn = handler.GetLastXlogLsn();
  if (xlog_lsn == kInvalidXlogLsn) {
    ROCKS_LOG_INFO(db_options_->info_log, "Invalid MANIFEST file %s, xlog lsn read failed",
                   manifest_path.c_str());
    return Status::Corruption("Invalid xlog lsn");
  }

  read_offset = reader.GetReadOffset();
  last_xlog_lsn_ = std::max(last_xlog_lsn_, xlog_lsn);

  ROCKS_LOG_INFO(db_options_->info_log,
                 "Recover from %s ok, xlog_lsn = %lu, last_xlog_lsn_ = %lu, offset = %lu",
                 manifest_path.c_str(), xlog_lsn, last_xlog_lsn_, read_offset);
  return s;
}

Status ManifestApplyer::RecoverFromManifest() {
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
      manifest_file_numbers_.insert(number);
    }
  }

  uint64_t manifest_file_number_from_current = 0;
  Status s = CheckCurrentAndManifest(manifest_file_number_from_current);
  if (!s.ok()) {
    wait_new_manifest_applied_ = true;
    last_xlog_lsn_ = kInvalidXlogLsn;
    return Status::NotFound();
  }

  uint64_t read_offset = 0;
  s = RecoverFromOneManifest(manifest_file_number_from_current, read_offset);
  if (!s.ok()) {
    ROCKS_LOG_WARN(db_options_->info_log, "Recover from current manifest file MANIFEST-%lu failed, error = %s",
                   manifest_file_number_from_current, s.ToString().c_str());
    wait_new_manifest_applied_ = true;
    last_xlog_lsn_ = kInvalidXlogLsn;
    return Status::NotFound();
  }

  manifest_file_number_ = manifest_file_number_from_current;
  manifest_file_offset_ = read_offset;

  ROCKS_LOG_INFO(db_options_->info_log,
                 "Manifest file number recovered from CURRENT file is %lu", manifest_file_number_);
  return Status::OK();
}

Status ManifestApplyer::Recover() {
  Status s = RecoverFromManifest();
  if (s.IsNotFound()) {
    // no "MANIFEST", this is a new dbs, or manifest and current files will be recovered by next xlog applying
    return Status::OK();
  }

  return s;
}

Status ManifestApplyer::SwitchNewManifest(
    uint64_t new_manifest_log_file_number,
    const char* new_manifest_log_file_content,
    size_t new_manifest_log_file_size, FSDirectory* dir_contains_current_file) {
  IOOptions io_opts;

  std::string new_manifest_path =
      DescriptorFileName(dbname_, new_manifest_log_file_number);
  IOStatus io_s = fs_->FileExists(new_manifest_path, io_opts, nullptr);
  if (io_s.ok()) {
    fs_->Truncate(new_manifest_path, 0, io_opts, nullptr);
  } else if (!io_s.IsNotFound()) {
    return io_s;
  }

  io_s = WriteStringToFile(
      fs_.get(),
      Slice(new_manifest_log_file_content, new_manifest_log_file_size),
      new_manifest_path, true);
  if (!io_s.ok()) {
    ROCKS_LOG_ERROR(db_options_->info_log,
                    "Rewrite new manifest %s failed, error=%s",
                    new_manifest_path.c_str(), io_s.ToString().c_str());
    return io_s;
  }

  ROCKS_LOG_INFO(db_options_->info_log, "Rewrite new manifest %s succeed", new_manifest_path.c_str());

  manifest_file_number_ = new_manifest_log_file_number;
  manifest_file_offset_ = new_manifest_log_file_size;

  io_s = UpdateCurrentFile(new_manifest_log_file_number,
                           dir_contains_current_file);
  if (!io_s.ok()) {
    return io_s;
  }

  return UpdateNonZeroSmallestSeqWhenSwitchNewManifest(
      new_manifest_log_file_number, new_manifest_log_file_content,
      new_manifest_log_file_size);
}

Status ManifestApplyer::NewManifest(const char* log_data, size_t log_data_len,
                                    FSDirectory* dir_contains_current_file) {
  uint64_t new_manifest_log_file_number = *((uint64_t*)log_data);
  // already create this new manfiest, skip it
  if (new_manifest_log_file_number <= manifest_file_number_) {
    ROCKS_LOG_INFO(db_options_->info_log, "Skip creating new manifest with file number from %lu to %lu",
                   manifest_file_number_, new_manifest_log_file_number);
    return Status::OK();
  }

  const char* new_manfiest_log_file_content = log_data + sizeof(uint64_t);
  size_t new_manifest_log_file_size = log_data_len - sizeof(uint64_t);

  ROCKS_LOG_INFO(db_options_->info_log, "Switching new manifest with file number from %lu to %lu",
                 manifest_file_number_, new_manifest_log_file_number);
  Status s = SwitchNewManifest(
      new_manifest_log_file_number, new_manfiest_log_file_content,
      new_manifest_log_file_size, dir_contains_current_file);
  if (!s.ok()) {
    return s;
  }

  s = InitManifestWriter(new_manifest_log_file_number, manifest_file_offset_);
  if (!s.ok()) {
    return s;
  }

  manifest_file_numbers_.insert(new_manifest_log_file_number);
  // manifest_file_number_ has been updated in function SwitchNewManifest
  assert(manifest_file_number_ == new_manifest_log_file_number);

  wait_new_manifest_applied_ = false;

  return s;
}

void ManifestApplyer::CleanOldManifest() {
  for (auto iter = manifest_file_numbers_.begin();
       iter != manifest_file_numbers_.end();) {
    uint64_t manifest_file_number = *iter;
    if (manifest_file_number == manifest_file_number_) {
      ++iter;
      continue;
    }

    std::string old_manifest_path =
        DescriptorFileName(dbname_, manifest_file_number);
    IOStatus s = fs_->DeleteFile(old_manifest_path, IOOptions(), nullptr);
    if (!s.ok()) {
      ROCKS_LOG_ERROR(db_options_->info_log,
                      "Delete old manifest %s failed, error=%s",
                      old_manifest_path.c_str(), s.ToString().c_str());
      ++iter;
      continue;
    }
    iter = manifest_file_numbers_.erase(iter);

    ROCKS_LOG_INFO(db_options_->info_log, "Delete old manifest %s",
                   old_manifest_path.c_str());
  }
}

IOStatus ManifestApplyer::UpdateCurrentFile(
    uint64_t new_manifest_log_file_number,
    FSDirectory* dir_contains_current_file) {
  // when rewrite manifest caused by rocksdb open or manifest checkpoint, the
  // order of log is:
  //    1. create new manifest file
  //    2. write version set to manifest
  //    3. create new tmp current file with the new manifest filename as content
  //    4. rename new tmp current file to actual current file
  // so new_manifest_log_file_number to be written to current file must equal to
  // updated manifest_file_number_
  if (new_manifest_log_file_number < manifest_file_number_) {
    return IOStatus::OK();
  }
  assert(new_manifest_log_file_number == manifest_file_number_);

  IOStatus s = SetCurrentFile(fs_.get(), dbname_, manifest_file_number_,
                              dir_contains_current_file);
  if (!s.ok()) {
    ROCKS_LOG_ERROR(db_options_->info_log, "Set CURRENT file to %lu failed, error=%s",
                    new_manifest_log_file_number, s.ToString().c_str());
    return s;
  }

  ROCKS_LOG_INFO(db_options_->info_log, "Set CURRENT file to %lu succeed", new_manifest_log_file_number);

  // after update current file, clean old manifests
  CleanOldManifest();
  return s;
}

Status ManifestApplyer::ApplyVersionEdit(const Slice& record,
                                         XlogLsn xlog_lsn) {
  if (wait_new_manifest_applied_) {
    return Status::OK();
  }

  // already apply to manifest, skip it
  if (xlog_lsn <= last_xlog_lsn_) {
    return Status::OK();
  }

  if (!manifest_writer_) {
    assert(manifest_file_number_ > 0);
    Status s = InitManifestWriter(manifest_file_number_, manifest_file_offset_);
    if (!s.ok()) {
      return s;
    }
  }

  VersionEdit edit;
  Status s = edit.DecodeFrom(record);
  if (!s.ok()) {
    return s;
  }
  // when write version edit log, the order is:
  //    1. edit is inserted to xlog firstly
  //    2. get a xlog lsn
  //    3. encode xlog lsn to edit,
  //    4. edit is written to manifest log finally
  // so edit from xlog does not include xlog lsn, edit from manifest log must
  // include xlog lsn to skip already applied edit.
  // Uglyly but for correctness, encode xlog lsn from xlog to version edit, then
  // write it to manifest log
  assert(!edit.HasXlogLsn());
  std::string rec = record.ToString();
  VersionEdit::AppendXlogLsnEncodeTo(&rec, xlog_lsn);

  if (edit.HasLogNumber()) {
    assert(!edit.IsColumnFamilyDrop());
    const uint32_t column_family = edit.GetColumnFamily();
    const uint64_t log_number = edit.GetLogNumber();
    UpdateColumnFamilyMaxLogNumber(column_family, log_number);
  }

  IOStatus io_s = manifest_writer_->AddRecord(Slice(rec));
  if (!io_s.ok()) {
    return io_s;
  }

  io_s = SyncManifest(db_options_, manifest_writer_->file());
  if (!io_s.ok()) {
    return io_s;
  }

  ROCKS_LOG_INFO(db_options_->info_log, "Sync manifest %lu and update last xlog lsn from %lu to %lu",
                 manifest_file_number_, last_xlog_lsn_, xlog_lsn);

  last_xlog_lsn_ = xlog_lsn;

  return UpdateNonZeroSmallestSeq(edit);
}

Status ManifestApplyer::VersionEditToString(const char* log_data,
                                            size_t log_data_len,
                                            std::stringstream& ss) {
  VersionEdit edit;
  Status s = edit.DecodeFrom(Slice(log_data, log_data_len));
  if (!s.ok()) {
    ss << s.ToString();
    return s;
  }
  ss << edit.DebugJSON(1, true);
  return Status::OK();
}

void ManifestApplyer::NewManifestToString(const char* log_data,
                                          size_t log_data_len,
                                          std::stringstream& ss) {
  uint64_t new_manifest_log_file_number = *((uint64_t*)log_data);
  const char* new_manfiest_log_file_content = log_data + sizeof(uint64_t);
  size_t new_manifest_log_file_size = log_data_len - sizeof(uint64_t);

  ss << "file_number-" << new_manifest_log_file_number << " ";

  // read new manifest content buf as file
  Status s;
  std::unique_ptr<SequentialFileReader> file_reader;
  {
    std::unique_ptr<FSSequentialFile> file;
    s = NewMemSequentialFile(new_manfiest_log_file_content,
                             new_manifest_log_file_size, FileOptions(), &file,
                             nullptr);
    if (!s.ok()) {
      ss << "error: NewMemSequentialFile failed!";
    }
    file_reader =
        std::make_unique<SequentialFileReader>(std::move(file), "memfile");
  }
  VersionSet::LogReporter reporter;
  reporter.status = &s;
  log::Reader reader(nullptr, std::move(file_reader), &reporter,
                     true /* checksum */, 0 /* log_number */);

  Slice record;
  std::string scratch;
  while (reader.LastRecordEnd() < new_manifest_log_file_size && s.ok() &&
         reader.ReadRecord(&record, &scratch)) {
    s = VersionEditToString(record.data(), record.size(), ss);
    if (!s.ok()) {
      return;
    }
  }
}

Status ManifestApplyer::UpdateNonZeroSmallestSeq(const VersionEdit& edit) {
  if (edit.IsColumnFamilyDrop()) {
    gdct_exact_deletes_.erase(edit.GetColumnFamily());
  }
  if (!edit.GetGDCTExactDeletes().empty() ||
      !edit.GetGDCTExactDeleteErases().empty()) {
    auto& deletes = gdct_exact_deletes_[edit.GetColumnFamily()];
    if (deletes == nullptr) {
      deletes = std::make_unique<GDCTDeleteMemTable>(
          InternalKeyComparator(BytewiseComparator()));
    }
    for (const auto& encoded : edit.GetGDCTExactDeletes()) {
      Status s = deletes->ApplyEncoded(Slice(encoded));
      if (!s.ok()) return s;
    }
    for (const auto& encoded : edit.GetGDCTExactDeleteErases()) {
      Status s = deletes->ApplyErased(Slice(encoded));
      if (!s.ok()) return s;
    }
  }
  for (const auto& deleted_file : edit.GetDeletedFiles()) {
    [[maybe_unused]]size_t erase_cnt = file_non_zero_smallest_seqs_.erase(deleted_file.second);
    assert(erase_cnt == 1);
  }
  for (const auto& new_file : edit.GetNewFiles()) {
    assert(new_file.second.fd.non_zero_smallest_seqno > 0);
    [[maybe_unused]]auto ret = file_non_zero_smallest_seqs_.emplace(
        new_file.second.fd.GetNumber(),
        new_file.second.fd.non_zero_smallest_seqno);
    // after manifest checkpoint(rewrite), file will be added twice
    assert(ret.second ||
           ret.first->second == new_file.second.fd.non_zero_smallest_seqno);
  }

  return Status::OK();
}

Status ManifestApplyer::UpdateNonZeroSmallestSeqWhenSwitchNewManifest(
    uint64_t new_manifest_log_file_number,
    const char* new_manifest_log_file_content,
    size_t new_manifest_log_file_size) {
  Status s;
  std::unique_ptr<SequentialFileReader> file_reader;
  {
    std::unique_ptr<FSSequentialFile> file;
    s = NewMemSequentialFile(new_manifest_log_file_content,
                             new_manifest_log_file_size, FileOptions(), &file,
                             nullptr);
    if (!s.ok()) {
      return s;
    }
    file_reader =
        std::make_unique<SequentialFileReader>(std::move(file), "memfile");
  }
  VersionSet::LogReporter reporter;
  reporter.status = &s;
  log::Reader reader(nullptr, std::move(file_reader), &reporter,
                     true /* checksum */, 0 /* log_number */);

  ManifestRecoverHandler handler(this);
  handler.Iterate(reader, &s);
  s = handler.status();
  if (!s.ok()) {
    ROCKS_LOG_INFO(db_options_->info_log,
                   "Parse new manifest[%lu] failed, error=%s",
                   new_manifest_log_file_number, s.ToString().c_str());
    return s;
  }

  return s;
}

SequenceNumber ManifestApplyer::GetGlobalNonZeroSmallestSequenceNumber() const {
  SequenceNumber non_zero_smallest_seqno = kMaxSequenceNumber;
  for (const auto& iter : file_non_zero_smallest_seqs_) {
    assert(iter.second > 0);
    if (iter.second != kMaxSequenceNumber) {
      non_zero_smallest_seqno = std::min(iter.second, non_zero_smallest_seqno);
    }
  }
  for (const auto& entry : gdct_exact_deletes_) {
    non_zero_smallest_seqno = std::min(non_zero_smallest_seqno,
                                     entry.second->MinSequenceNumber());
  }
  return non_zero_smallest_seqno;
}

uint64_t ManifestApplyer::ManifestFileNumber() const {
  return manifest_file_number_;
}

void ManifestApplyer::UpdateColumnFamilyMaxLogNumber(const uint32_t column_family, const uint64_t log_number) {
  column_family_max_log_number_[column_family] = std::max(column_family_max_log_number_[column_family], log_number);
}


std::unordered_map<uint32_t, uint64_t> ManifestApplyer::GetColumnFamilyMaxLogNumber() const {
  return column_family_max_log_number_;
}

}  // namespace ROCKSDB_NAMESPACE

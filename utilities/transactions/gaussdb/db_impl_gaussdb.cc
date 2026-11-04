#include "db/db_impl/db_impl.h"
#include "db/version_set.h"
#include "logging/logging.h"
#include "rocksdb/gaussdb/xlog.h"

namespace ROCKSDB_NAMESPACE {

Status DBImpl::PruneGDCTExactDeletes(ColumnFamilyData* cfd) {
  if (cfd == nullptr) return Status::InvalidArgument("missing GDCT column family");
  std::unique_lock<std::mutex> gc_lock(cfd->gdct_gc_mutex());
  InstrumentedMutexLock lock(&mutex_);
  cfd->Ref();
  const auto release_cf = [&gc_lock](ColumnFamilyData* pinned) {
    gc_lock.unlock();
    pinned->UnrefAndTryDelete();
  };
  std::unique_ptr<ColumnFamilyData, decltype(release_cf)> cf_pin(cfd,
                                                                 release_cf);
  if (cfd->IsDropped() || immutable_db_options_.allow_ingest_behind ||
      cfd->GetPersistentGDCTDeletes()->NumEntries() == 0) {
    return Status::OK();
  }
  SnapshotChecker* checker = snapshot_checker_.get();
  if (use_custom_gc_ && checker == nullptr) return Status::OK();
  SequenceNumber job_snapshot = versions_->LastSequence();
  if (checker != nullptr && checker->UseCustomJobSnapshot()) {
    job_snapshot = checker->GetCustomJobSnapshotSequenceNumber();
  }
  SequenceNumber conflict_snapshot = kMaxSequenceNumber;
  const auto snapshots = snapshots_.GetAll(&conflict_snapshot);
  const SequenceNumber earliest_snapshot =
      snapshots.empty() ? job_snapshot
                        : std::min(job_snapshot, snapshots.front());
  const SequenceNumber obsolete_before =
      std::min(earliest_snapshot, conflict_snapshot);
  VersionEdit edit;
  edit.SetColumnFamily(cfd->GetID());
  const SequenceNumber min_mem = cfd->GetGDCTMinMemSequenceNumber();
  if (min_mem <= cfd->GetPersistentGDCTDeletes()->MinSequenceNumber()) {
    return Status::OK();
  }
  Version* const current = cfd->current();
  std::vector<Version*> live_versions;
  for (Version* version = cfd->dummy_versions()->Next();
       version != cfd->dummy_versions(); version = version->Next()) {
    version->Ref();
    live_versions.push_back(version);
  }
  Status status;
  {
    InstrumentedMutexUnlock unlock(&mutex_);
    TEST_SYNC_POINT("DBImpl::PruneGDCTExactDeletes:Unlocked");
    // Version refs keep SST metadata and files alive during property reads.
    // Index traversal, property I/O and transaction lookups do not hold the
    // DB mutex. Publication below revalidates the captured proof.
    status = cfd->BuildGDCTExactDeleteGCEdit(
        &edit, live_versions, min_mem, [&](SequenceNumber sequence) {
          if (sequence >= obsolete_before) return false;
          if (checker == nullptr) return true;
          return checker->GetKeyState(sequence, job_snapshot) ==
                     KeyState::kCommittedAndInJobSnapshot &&
                 checker->CheckInSnapshot(sequence, earliest_snapshot) ==
                     SnapshotCheckerResult::kInSnapshot;
        });
  }
  const bool unchanged = !cfd->IsDropped() && cfd->current() == current &&
                         cfd->GetGDCTMinMemSequenceNumber() >= min_mem;
  for (Version* version : live_versions) version->Unref();
  if (!status.ok()) return status;
  if (!unchanged) return Status::OK();
  // A newly registered snapshot must not invalidate a planned erasure. New
  // ordinary snapshots are monotonic, but conflict snapshots also participate.
  SequenceNumber new_conflict = kMaxSequenceNumber;
  const auto new_snapshots = snapshots_.GetAll(&new_conflict);
  if (new_conflict < obsolete_before ||
      (!new_snapshots.empty() && new_snapshots.front() < obsolete_before)) {
    return Status::OK();
  }
  if (!status.ok() || edit.GetGDCTExactDeleteErases().empty()) return status;
  return versions_->LogAndApply(cfd, *cfd->GetLatestMutableCFOptions(), &edit,
                                &mutex_, directories_.GetDbDir());
}

Status DBImpl::InitCsnlog() {
  std::string csn_log_dir = GetName() + "/" + CSN_LOG_DIR;
  const std::shared_ptr<FileSystem>& fs = GetEnv()->GetFileSystem();
  IOOptions io_opts;
  Status s = fs->FileExists(csn_log_dir, io_opts, nullptr);
  if (s.ok()) {
    ROCKS_LOG_INFO(immutable_db_options_.info_log, "Csn log dir %s exists",
                   csn_log_dir.c_str());
    lsn_csn_log_.Init(csn_log_dir.c_str(), &initial_db_options_);
    SequenceNumber max_written_lsn = 0;
    s = lsn_csn_log_.RecoverMaxWrittenLsn(max_written_lsn);
    if (!s.ok()) {
      ROCKS_LOG_ERROR(immutable_db_options_.info_log,
                      "recover max lsn from csn log [%s] failed, error=%s",
                      csn_log_dir.c_str(), s.ToString().c_str());
      return s;
    }
    lsn_csn_log_.StartupCSNLOG(max_written_lsn);
  } else if (s.IsNotFound()) {
    s = fs->CreateDir(csn_log_dir, io_opts, nullptr);
    if (!s.ok()) {
      ROCKS_LOG_ERROR(immutable_db_options_.info_log,
                      "Create csn log dir [%s] failed, error=%s",
                      csn_log_dir.c_str(), s.ToString().c_str());
      return s;
    }
    ROCKS_LOG_INFO(immutable_db_options_.info_log, "Create csn log dir [%s] ok",
                   csn_log_dir.c_str());
    lsn_csn_log_.Init(csn_log_dir.c_str(), &initial_db_options_);
    lsn_csn_log_.BootStrapCSNLOG();
  } else {
    return s;
  }

  init_csn_log_ = true;
  return Status::OK();
}

Status DBImpl::ResetCsnlogCache() {
  if (!init_csn_log_) {
    return Status::OK();
  }
  lsn_csn_log_.ResetCSNLOG();
  return Status::OK();
}

// Note: because the sequence number of data is generated when writing wal,
// and the data is push down from memtable to immutable memtable then to sst,
// order of sequence number is VersionSet.last_sequence_number >=
// seqno in memtables > seqno in immtable_mematables > seqno in sst. But we can
// not get these seqnoes from different locations atomically, to get a safe
// non_zero_smallest_sequence_number, the order we get seqno should be
// consistent with the order of sequence number
//
// Return kMaxSequenceNumber if can not get a valid non zero smallest seqno
SequenceNumber DBImpl::ComputeGlobalNonZeroSmallestSequenceNumber() {
  SequenceNumber non_zero_smallest_seqno = kMaxSequenceNumber;

  SequenceNumber last_seqno = last_seq_same_as_publish_seq_
                                  ? versions_->LastSequence()
                                  : versions_->LastPublishedSequence();

  std::vector<ColumnFamilyData*> cfds;
  {
    // Needs mutex to protect the list of column families.
    InstrumentedMutexLock l(&mutex_);
    for (auto* cfd : *versions_->GetColumnFamilySet()) {
      if (cfd->IsDropped() || !cfd->initialized()) {
        continue;
      }

      cfd->Ref();
      cfds.push_back(cfd);
    }
  }

  for (auto* cfd : cfds) {
    SuperVersion* sv = cfd->GetReferencedSuperVersion(this);

    // should we consider memtable?
    SequenceNumber mem_smallest_seqno = sv->mem->GetFirstSequenceNumber();
    SequenceNumber imm_smallest_seqno = sv->imm->GetEarliestSequenceNumber();

    SequenceNumber non_zero_smallest_seqno_cfd = kMaxSequenceNumber;
    const VersionStorageInfo* vstorage = sv->current->storage_info();
    for (int level = 0; level < vstorage->num_non_empty_levels(); level++) {
      for (const FileMetaData* meta : vstorage->LevelFiles(level)) {
        assert(meta->fd.non_zero_smallest_seqno > 0);
        non_zero_smallest_seqno_cfd =
            std::min(meta->fd.non_zero_smallest_seqno, non_zero_smallest_seqno_cfd);
      }
    }

    if (non_zero_smallest_seqno_cfd == kMaxSequenceNumber) {
      if (imm_smallest_seqno != kMaxSequenceNumber) {
        non_zero_smallest_seqno_cfd = imm_smallest_seqno;
      } else if (mem_smallest_seqno != 0) {
        non_zero_smallest_seqno_cfd = mem_smallest_seqno;
      } else if (last_seqno != 0) {
        non_zero_smallest_seqno_cfd = last_seqno;
      }
    }

    // Exact logical deletes no longer occupy SST records. Their original LSN
    // remains needed by snapshots and abort/prepare visibility, so checkpoint
    // must retain the corresponding CSNLOG pages too.
    non_zero_smallest_seqno_cfd = std::min(
        non_zero_smallest_seqno_cfd,
        cfd->GetPersistentGDCTDeletes()->MinSequenceNumber());
    non_zero_smallest_seqno = std::min(non_zero_smallest_seqno, non_zero_smallest_seqno_cfd);

    CleanupSuperVersion(sv);
  }

  {
    InstrumentedMutexLock l(&mutex_);
    for (auto cfd : cfds) {
      cfd->UnrefAndTryDelete();
    }
  }

  return non_zero_smallest_seqno;
}

bool DBImpl::IsWalWriteToXlog() const {
  return immutable_db_options_.write_wal_to_xlog;
}

bool DBImpl::IsManifestWriteToXlog() const {
  return immutable_db_options_.write_manifest_to_xlog;
}

XlogDBId DBImpl::GetXlogDBId() const {
  return immutable_db_options_.xlog_db_id;
}

uint16_t DBImpl::GetXlogBucketId() const {
    return immutable_db_options_.xlog_bucket_id;
}

bool DBImpl::AvoidManifestUpdateDuringRecovery() const {
  return immutable_db_options_.avoid_manifest_update_during_recovery;
}

void DBImpl::SetGetOldestSnapshotCallback(
    GetOldestSnapshotCallback* get_oldest_snapshot_callback) {
  get_oldest_snapshot_callback_.reset(get_oldest_snapshot_callback);
}

Status DBImpl::EnableAutoCompactionBatched(
    const std::vector<ColumnFamilyHandle*>& column_family_handles) {
  static const std::unordered_map<std::string, std::string> options_map = {
      {"disable_auto_compactions", "false"}};

  auto db_options = GetDBOptions();
  Status set_status;
  for (auto cfh : column_family_handles) {
    auto* cfd = static_cast_with_check<ColumnFamilyHandleImpl>(cfh)->cfd();

    Status s = cfd->SetOptions(db_options, options_map);
    if (!s.ok()) {
      ROCKS_LOG_ERROR(immutable_db_options_.info_log,
                      "[%s] enable auto compaction failed",
                      cfd->GetName().c_str());
      set_status = s;
      continue;
    }
    ROCKS_LOG_INFO(immutable_db_options_.info_log,
                   "[%s] enable auto compaction succeeded",
                   cfd->GetName().c_str());
  }

  // write option file batched for cfs instead of write number of cfs times
  Status persist_options_status = WriteOptionsFile(
      true /*need_mutex_lock*/, true /*need_enter_write_thread*/);

  if (persist_options_status.ok()) {
    LogFlush(immutable_db_options_.info_log);
    return set_status;
  } else {
    ROCKS_LOG_INFO(immutable_db_options_.info_log,
                   "persist enable auto compaction option failed");
    LogFlush(immutable_db_options_.info_log);
    return persist_options_status;
  }
}

bool VersionSet::IsManifestWriteToXlog() const {
  return db_options_->write_manifest_to_xlog;
}

XlogDBId VersionSet::GetXlogDBId() const { return db_options_->xlog_db_id; }

uint16_t VersionSet::GetXlogBucketId() const { return db_options_->xlog_bucket_id; }

IOStatus VersionSet::WriteVersionEditToManifest(VersionEdit& edit,
                                                log::Writer* log) {
  std::string record;
  if (!edit.EncodeTo(&record)) {
    return status_to_io_status(Status::Corruption(
        "Unable to Encode VersionEdit:" + edit.DebugString(true)));
  }

  // during manifest rewrite, write old manifest's last_xlog_lsn to new version
  // edit of new manifest
  if (db_options_->write_manifest_to_xlog) {
    edit.SetXlogLsn(last_xlog_lsn_);
    edit.AppendXlogLsnEncodeTo(&record);
  }

  return log->AddRecord(record);
}

void VersionSet::UpdateTempLastXlogLsn(uint64_t log_number) {
  assert((tmp_last_xlog_lsn_ == kInvalidXlogLsn) ||
         (tmp_last_xlog_lsn_ <= log_number &&
          last_xlog_lsn_ <= tmp_last_xlog_lsn_));
  tmp_last_xlog_lsn_ = std::max(tmp_last_xlog_lsn_, log_number);
}

IOStatus VersionSet::WriteManifestLogToXlogIfNeeded(VersionEdit& edit,
                                                    std::string& log_entry) {
  if (!db_options_->write_manifest_to_xlog) {
    return IOStatus::OK();
  }

  // edit record written to xlog does not include xlog_lsn
  uint64_t log_number;
  IOStatus io_s = WriteManifestLogToXlog(log_entry, &log_number);
  if (!io_s.ok()) {
    return io_s;
  }

  // edit record written to manifest log must include xlog_lsn
  edit.SetXlogLsn(log_number);
  if (!edit.AppendXlogLsnEncodeTo(&log_entry)) {
    return status_to_io_status(Status::Corruption(
        "Unable to Encode xlog_lsn to VersionEdit:" + edit.DebugString(true)));
  }

  UpdateTempLastXlogLsn(log_number);

  return IOStatus::OK();
}

IOStatus VersionSet::AppendXlogLsnIfNeeded(VersionEdit& edit,
                                           std::string& log_entry) {
  if (!db_options_->write_manifest_to_xlog) {
    return IOStatus::OK();
  }
  
  // append last_xlog_lsn_ of versions(max_xlog_lsn) to edit when rewriting
  // manifest
  edit.SetXlogLsn(last_xlog_lsn_);
  if (!edit.AppendXlogLsnEncodeTo(&log_entry)) {
    return status_to_io_status(Status::Corruption(
        "Unable to Encode xlog_lsn to VersionEdit:" + edit.DebugString(true)));
  }

  return IOStatus::OK();
}

IOStatus VersionSet::WriteNewManifestToXlog(
    const std::string& new_manifest_log_file_name,
    uint64_t new_manifest_log_file_number, size_t new_manifest_log_file_size) {
  if (!db_options_->write_manifest_to_xlog) {
    return IOStatus::OK();
  }

  // log_data: new_manifest_log_file_name(uint64_t) +
  //           new_manifest_log_file_content(std::string)
  std::string log_data;
  size_t log_data_len =
      sizeof(new_manifest_log_file_number) + new_manifest_log_file_size;
  log_data.reserve(log_data_len);

  log_data.append((char*)(&new_manifest_log_file_number),
                  sizeof(new_manifest_log_file_number));

  IOStatus io_s =
      ReadFileToString(fs_.get(), new_manifest_log_file_name, &log_data, true);
  if (!io_s.ok()) {
    ROCKS_LOG_INFO(db_options_->info_log,
                   "Read manifest %s to buffer, failed, error msg=%s",
                   new_manifest_log_file_name.c_str(), io_s.ToString().c_str());
    return io_s;
  }
  assert(log_data.length() == log_data_len);

  uint64_t log_number;
  io_s = WriteNewManifestToXlog(log_data, &log_number);
  if (io_s.ok()) {
    UpdateTempLastXlogLsn(log_number);
  }

  return io_s;
}

void VersionSet::UpdateLastXlogLsnIfNeeded(const rocksdb::Status& s) {
  if (!db_options_->write_manifest_to_xlog) {
    assert(tmp_last_xlog_lsn_ == kInvalidXlogLsn);
    return;
  }

  if (tmp_last_xlog_lsn_ == kInvalidXlogLsn) {
    return;
  }

  if (!s.ok()) {
    tmp_last_xlog_lsn_ = kInvalidXlogLsn;
    return;
  }

  assert(tmp_last_xlog_lsn_ >= last_xlog_lsn_);
  last_xlog_lsn_ = std::max(tmp_last_xlog_lsn_, last_xlog_lsn_);
  tmp_last_xlog_lsn_ = kInvalidXlogLsn;
}

IOStatus VersionSet::WriteToXlog(LogDataType log_data_type,
                                 const char* log_data, size_t log_data_len,
                                 XlogLsn* log_number) {
  assert(db_options_->write_manifest_to_xlog &&
         db_options_->write_to_xlog_func);

  return db_options_->write_to_xlog_func(GetXlogDBId(), GetXlogBucketId(), 
                                         log_data_type, log_data, 
                                         log_data_len, log_number, true);
}

IOStatus VersionSet::WriteManifestLogToXlog(const std::string& log_entry,
                                            XlogLsn* log_number) {
  return VersionSet::WriteToXlog(LogDataType::kManifest, log_entry.data(),
                                 log_entry.length(), log_number);
}

IOStatus VersionSet::WriteNewManifestToXlog(const std::string& log_entry,
                                            XlogLsn* log_number) {
  return VersionSet::WriteToXlog(LogDataType::kNewManifest, log_entry.data(),
                                 log_entry.length(), log_number);
}

IOStatus VersionSet::SwitchNewManifest(uint64_t descriptor_number,
                                       size_t manifest_size,
                                       FSDirectory* dir_contains_current_file) {
  // Remove leading "dbname/" and add newline to manifest file name
  std::string manifest = DescriptorFileName(dbname_, descriptor_number);
  Slice contents = manifest;
  assert(contents.starts_with(dbname_ + "/"));
  contents.remove_prefix(dbname_.size() + 1);
  std::string tmp = TempFileName(dbname_, descriptor_number);
  IOStatus s =
      WriteStringToFile(fs_.get(), contents.ToString() + "\n", tmp, true);
  TEST_SYNC_POINT_CALLBACK("SetCurrentFile:BeforeRename", &s);

  bool manifest_write_to_xlog_success = false;
  if (s.ok()) {
    TEST_KILL_RANDOM_WITH_WEIGHT("SetCurrentFile:0", REDUCE_ODDS2);

    s = WriteNewManifestToXlog(manifest, descriptor_number, manifest_size);
    if (s.ok()) {
      manifest_write_to_xlog_success = true;
      ROCKS_LOG_INFO(db_options_->info_log, "New manifest %s write to xlog succeed, size = %lu", manifest.c_str(), manifest_size);

      s = fs_->RenameFile(tmp, CurrentFileName(dbname_), IOOptions(), nullptr);
      TEST_KILL_RANDOM_WITH_WEIGHT("SetCurrentFile:1", REDUCE_ODDS2);
      TEST_SYNC_POINT_CALLBACK("SetCurrentFile:AfterRename", &s);
    }
  }
  if (s.ok()) {
    ROCKS_LOG_INFO(db_options_->info_log, "Set CURRENT file to %s succeed", contents.ToString().c_str());

    if (dir_contains_current_file != nullptr) {
      s = dir_contains_current_file->FsyncWithDirOptions(
          IOOptions(), nullptr, DirFsyncOptions(CurrentFileName(dbname_)));
    }
  } else {
    fs_->DeleteFile(tmp, IOOptions(), nullptr)
        .PermitUncheckedError();  // NOTE: PermitUncheckedError is acceptable
                                  // here as we are already handling an error
                                  // case, and this is just a best-attempt
                                  // effort at some cleanup
  }

  if (manifest_write_to_xlog_success && !s.ok()) {
    ROCKS_LOG_FATAL(db_options_->info_log,
                    "New manifest %s write to xlog succeed but some following "
                    "operation failed, error=%s",
                    manifest.c_str(), s.ToString().c_str());
    LogFlush(db_options_->info_log);
    abort();
  }

  return s;
}

}  // namespace ROCKSDB_NAMESPACE

// Copyright (c) 2021-present, huawei, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#include "db/column_family.h"
#include "db/db_impl/db_impl.h"
#include "db/version_edit_handler.h"
#include "logging/logging.h"
#include "util/cast_util.h"

namespace ROCKSDB_NAMESPACE {

const Snapshot* DBImpl::GetSeqSnapshot(SequenceNumber seq) {
  return GetSnapshotImpl(seq, false);
}

SnapshotImpl* DBImpl::GetSnapshotImpl(SequenceNumber seq,
                                      bool is_write_conflict_boundary,
                                      bool lock, bool use_last_seq_as_max_seq) {
  int64_t unix_time = 0;
  immutable_db_options_.clock->GetCurrentTime(&unix_time)
      .PermitUncheckedError();  // Ignore error
  SnapshotImpl* s = new SnapshotImpl;

  if (lock) {
    mutex_.Lock();
  }
  // returns null if the underlying memtable does not support snapshot.
  if (!is_snapshot_supported_) {
    if (lock) {
      mutex_.Unlock();
    }
    delete s;
    return nullptr;
  }
  auto last_snapshot_seq =
      (last_seq_same_as_publish_seq_ || use_last_seq_as_max_seq)
          ? versions_->LastSequence()
          : versions_->LastPublishedSequence();
  // return null if seq exceeds max sequence number
  if (seq > last_snapshot_seq) {
    if (lock) {
      mutex_.Unlock();
    }
    delete s;
    return nullptr;
  }

  bool is_imported = true;
  SnapshotImpl* snapshot =
      snapshots_.New(s, seq, unix_time, is_write_conflict_boundary,
                     std::numeric_limits<uint64_t>::max(), is_imported);
#ifndef NDEBUG
  s->get_from_seq_ = true;
#endif
  if (lock) {
    mutex_.Unlock();
  }
  return snapshot;
}

std::vector<std::pair<SequenceNumber, CheckpointMetaData>>
DBImpl::GetCheckpointMetadatas(ColumnFamilyHandle* column_family) {
  assert(column_family);
  auto cfh = static_cast_with_check<ColumnFamilyHandleImpl>(column_family);
  auto cfd = cfh->cfd();
  std::vector<std::pair<SequenceNumber, CheckpointMetaData>> metadatas;
  for (Version* version = cfd->dummy_versions()->Next();
       version != cfd->dummy_versions(); version = version->Next()) {
    if (version->IsImported()) {
      metadatas.emplace_back(std::make_pair(version->GetSequenceNumber(),
                                            version->GetCheckpointMeta()));
    }
  }
  return metadatas;
}

std::unordered_map<std::string, SimpleFileMetaData>
DBImpl::GetLastImportedSstFiles(ColumnFamilyHandle* column_family,
                                uint64_t vgroup_cf_start) {
  assert(column_family);
  auto cfh = static_cast_with_check<ColumnFamilyHandleImpl>(column_family);
  auto cfd = cfh->cfd();

  std::unordered_map<std::string, SimpleFileMetaData> files;

  Version* version = cfd->GetLatestVersionByVgroup(vgroup_cf_start);
  const VersionStorageInfo* vstorage = version->storage_info();
  for (int level = 0; level < vstorage->num_levels(); level++) {
    for (const auto& file : vstorage->LevelFiles(level)) {
      // all files imported must have valid origin_name
      assert(file->origin_name.length() > 0);
      files[file->origin_name] =
          SimpleFileMetaData{file->origin_name, file->fd.GetNumber(), level};
    }
  }

  return files;
}

void DBImpl::GetLiveSstFileCountAndSize(ColumnFamilyHandle* column_family,
                                        uint64_t vgroup_cf_start,
                                        uint64_t* sst_file_count,
                                        uint64_t* sst_file_size) {
  assert(column_family);
  assert(sst_file_count);
  assert(sst_file_size);

  auto cfh = static_cast_with_check<ColumnFamilyHandleImpl>(column_family);
  auto cfd = cfh->cfd();

  *sst_file_count = 0;
  *sst_file_size = 0;

  Version* version = cfd->GetLatestVersionByVgroup(vgroup_cf_start);
  const VersionStorageInfo* vstorage = version->storage_info();
  for (int level = 0; level < vstorage->num_levels(); level++) {
    for (const auto& file : vstorage->LevelFiles(level)) {
      *sst_file_count += 1;
      *sst_file_size += file->fd.GetFileSize();
    }
  }

  return;
}

void DBImpl::GetLiveSstFileCountAndSize(ColumnFamilyHandle* column_family,
                                        uint64_t* sst_file_count,
                                        uint64_t* sst_file_size) {
  assert(column_family);
  assert(sst_file_count);
  assert(sst_file_size);

  auto cfh = static_cast_with_check<ColumnFamilyHandleImpl>(column_family);
  auto cfd = cfh->cfd();

  *sst_file_count = 0;
  *sst_file_size = 0;

  Version* version = cfd->current();
  const VersionStorageInfo* vstorage = version->storage_info();
  for (int level = 0; level < vstorage->num_levels(); level++) {
    for (const auto& file : vstorage->LevelFiles(level)) {
      *sst_file_count += 1;
      *sst_file_size += file->fd.GetFileSize();
    }
  }

  return;
}

void DBImpl::GetVgroupColumnFamilyMetaData(uint64_t vgroup_cf_start,
                                           ColumnFamilyHandle* column_family,
                                           ColumnFamilyMetaData* metadata) {
  assert(column_family);
  assert(metadata);

  auto cfh = static_cast_with_check<ColumnFamilyHandleImpl>(column_family);
  auto cfd = cfh->cfd();

  InstrumentedMutexLock l(&mutex_);
  Version* version = cfd->GetLatestVersionByVgroup(vgroup_cf_start);
  if (version) {
    version->GetColumnFamilyMetaData(metadata);
  }
}

void DBImpl::GetAllVgroupSstStats(
    ColumnFamilyHandle* column_family,
    std::map<uint64_t, SstFileStats>& all_vgroup_stats) {
  assert(column_family);
  auto cfh = static_cast_with_check<ColumnFamilyHandleImpl>(column_family);
  auto cfd = cfh->cfd();

  using FileSet = std::unordered_set<uint64_t>;        // file numbers
  std::unordered_map<uint64_t, FileSet> vgroup_files;  // key: vgroup_cf_start

  InstrumentedMutexLock l(&mutex_);

  Version* version = cfd->current();
  while (version != cfd->dummy_versions() && !version->IsBase()) {
    uint64_t vgroup_cf_start = version->GetCheckpointMeta().vgroup_cf_start;
    auto it = vgroup_files.find(vgroup_cf_start);
    SstFileStats& sst_stats = all_vgroup_stats[vgroup_cf_start];

    const VersionStorageInfo* storage_info = version->storage_info();
    for (int level = 0; level < storage_info->num_levels(); level++) {
      for (const auto& file_meta : storage_info->LevelFiles(level)) {
        uint64_t file_number = file_meta->fd.GetNumber();
        uint64_t file_size = file_meta->fd.GetFileSize();
        if (it == vgroup_files.end()) {
          // The version is the latest version of the vgroup, all its files are
          // the fresh files.
          sst_stats.live_size += file_size;
          sst_stats.total_size += file_size;
          sst_stats.live_file_count++;
          sst_stats.total_file_count++;
          // Save the file to avoid duplicate statistics
          vgroup_files[vgroup_cf_start].emplace(file_number);
        } else {
          FileSet& files = it->second;
          if (files.find(file_number) == files.end()) {
            // The file is not visiable in the later version, it should be gc.
            sst_stats.to_gc_size += file_size;
            sst_stats.total_size += file_size;
            sst_stats.to_gc_file_count++;
            sst_stats.total_file_count++;
            // Save the file to avoid duplicate statistics
            files.emplace(file_number);
          }
        }
      }
    }

    version = version->Prev();
  }
}

Status DBImpl::ImportColumnFamily(
    ColumnFamilyHandle* handle, const ImportColumnFamilyOptions& import_options,
    const DeltaImportFilesMetaData& metadata, SequenceNumber& version_seqno) {
  assert(handle != nullptr);
  std::string cf_comparator_name = handle->GetComparator()->Name();
  if (cf_comparator_name != metadata.db_comparator_name) {
    return Status::InvalidArgument("Comparator name mismatch");
  }

  // Import sst files from metadata.
  auto cfh = static_cast_with_check<ColumnFamilyHandleImpl>(handle);
  auto cfd = cfh->cfd();

  ImportColumnFamilyJob import_job(
      versions_.get(), cfd, immutable_db_options_, file_options_,
      import_options, metadata.added_files, io_tracer_, metadata.deleted_files,
      metadata.checkpoint_meta, true);

  Status status;
  SuperVersionContext dummy_sv_ctx(/* create_superversion */ true);
  VersionEdit dummy_edit;
  uint64_t next_file_number = 0;
  std::unique_ptr<std::list<uint64_t>::iterator> pending_output_elem;
  {
    // Lock db mutex
    InstrumentedMutexLock l(&mutex_);
    if (error_handler_.IsDBStopped()) {
      // Don't import files when there is a bg_error
      status = error_handler_.GetBGError();
    }

    // Make sure that bg cleanup wont delete the files that we are importing
    pending_output_elem.reset(new std::list<uint64_t>::iterator(
        CaptureCurrentFileNumberInPendingOutputs()));

    if (status.ok()) {
      // If crash happen after a hard link established, Recover function may
      // reuse the file number that has already assigned to the internal file,
      // and this will overwrite the external file. To protect the external
      // file, we have to make sure the file number will never being reused.
      next_file_number =
          versions_->FetchAddFileNumber(metadata.added_files.size());
      auto cf_options = cfd->GetLatestMutableCFOptions();
      status = versions_->LogAndApply(cfd, *cf_options, &dummy_edit, &mutex_,
                                      directories_.GetDbDir());
      if (status.ok()) {
        InstallSuperVersionAndScheduleWork(cfd, &dummy_sv_ctx, *cf_options);
      }
    }
  }
  dummy_sv_ctx.Clean();

  if (status.ok()) {
    SuperVersion* sv = cfd->GetReferencedSuperVersion(this);
    status = import_job.Prepare(next_file_number, sv);
    CleanupSuperVersion(sv);
  }

  if (status.ok()) {
    SuperVersionContext sv_context(true /*create_superversion*/);
    {
      // Lock db mutex
      InstrumentedMutexLock l(&mutex_);

      // Stop writes to the DB by entering both write threads
      WriteThread::Writer w;
      write_thread_.EnterUnbatched(&w, &mutex_);
      WriteThread::Writer nonmem_w;
      if (two_write_queues_) {
        nonmem_write_thread_.EnterUnbatched(&nonmem_w, &mutex_);
      }

      num_running_ingest_file_++;
      assert(!cfd->IsDropped());
      status = import_job.Run();

      // Install job edit [Mutex will be unlocked here]
      if (status.ok()) {
        auto cf_options = cfd->GetLatestMutableCFOptions();
        status = versions_->LogAndApply(cfd, *cf_options, import_job.edit(),
                                        &mutex_, directories_.GetDbDir());
        if (status.ok()) {
          InstallSuperVersionAndScheduleWork(cfd, &sv_context, *cf_options);
          Version* version = cfd->current();
          // Keep this version still alive when new versions added later.
          version->Ref();
          // We can get this version by sequence number when read data by
          // snapshot.
          version->SetIsImported(true);
          version->SetSequenceNumber(versions_->LastSequence());
          version->SetCheckpointMeta(metadata.checkpoint_meta);
          // Caches the mapping between seq_no and version so that the version
          // can be quickly found by seq_no when read data by snapshot.
          cfd->InsertVersionCache(version->GetSequenceNumber(), version);
          // Set the output parameter version_seqno.
          version_seqno = version->GetSequenceNumber();
        }
      }

      // Resume writes to the DB
      if (two_write_queues_) {
        nonmem_write_thread_.ExitUnbatched(&nonmem_w);
      }
      write_thread_.ExitUnbatched(&w);

      num_running_ingest_file_--;
      if (num_running_ingest_file_ == 0) {
        bg_cv_.SignalAll();
      }
    }
    // mutex_ is unlocked here

    sv_context.Clean();
  }

  {
    InstrumentedMutexLock l(&mutex_);
    ReleaseFileNumberFromPendingOutputs(pending_output_elem);
  }

  import_job.Cleanup(status);
  return status;
}

Version* DBImpl::GetVersionBySnapshot(ColumnFamilyData* cfd,
                                      SuperVersion* super_version,
                                      const Snapshot* snapshot) {
  if (snapshot == nullptr || !snapshot->IsImported()) {
    return super_version->current;
  }
  return cfd->LookupVersionCache(snapshot->GetSequenceNumber());
}

// Get the previous version of the same vgroup.
Version* ColumnFamilyData::GetVgroupPrevVersion(Version* version) {
  assert(version);
  uint64_t vgroup_cf_start = version->GetCheckpointMeta().vgroup_cf_start;
  Version* prev_version = version->Prev();
  while (prev_version != dummy_versions()) {
    if (prev_version->GetCheckpointMeta().vgroup_cf_start == vgroup_cf_start ||
        prev_version->IsBase()) {
      break;
    }
    prev_version = prev_version->Prev();
  }
  return prev_version;
}

Version* ColumnFamilyData::GetLatestVersionByVgroup(uint64_t vgroup_cf_start) {
  Version* version = current();
  while (version != dummy_versions()) {
    const CheckpointMetaData& meta = version->GetCheckpointMeta();
    if (meta.vgroup_cf_start == vgroup_cf_start || version->IsBase()) {
      break;
    }
    version = version->Prev();
  }
  assert(version != dummy_versions());
  return version;
}

void ColumnFamilyData::InsertVersionCache(SequenceNumber seq_no,
                                          Version* version) {
  WriteLock rwlock(&version_cache_lock_);
  imported_versions_cache_[seq_no] = version;
}

Version* ColumnFamilyData::LookupVersionCache(SequenceNumber seq_no) {
  ReadLock rwlock(&version_cache_lock_);
  auto it = imported_versions_cache_.find(seq_no);
  if (it != imported_versions_cache_.end()) {
    return it->second;
  }
  return nullptr;
}

void ColumnFamilyData::EraseVersionCache(SequenceNumber seq_no) {
  WriteLock rwlock(&version_cache_lock_);
  imported_versions_cache_.erase(seq_no);
}

void ColumnFamilyData::UnrefImportedVersions() {
  std::vector<Version*> to_unref_versions;
  Version* version = dummy_versions_->Next();
  while (version != dummy_versions_) {
    if (version->IsImported() || version->IsBase()) {
      to_unref_versions.push_back(version);
    }
    version = version->Next();
  }
  for (Version* v : to_unref_versions) {
    v->Unref();
  }
}

Status DBImpl::CreateColumnFamilyWithFullImport(
    const ColumnFamilyOptions& options, const std::string& column_family_name,
    const ImportColumnFamilyOptions& import_options,
    const ExportImportFilesMetaData& metadata, ColumnFamilyHandle** handle) {
  assert(handle != nullptr);
  assert(*handle == nullptr);
  std::string cf_comparator_name = options.comparator->Name();
  if (cf_comparator_name != metadata.db_comparator_name) {
    return Status::InvalidArgument("Comparator name mismatch");
  }

  // Create column family.
  auto status = CreateColumnFamily(options, column_family_name, handle);
  if (!status.ok()) {
    return status;
  }

  // Import sst files from metadata.
  auto cfh = static_cast_with_check<ColumnFamilyHandleImpl>(*handle);
  auto cfd = cfh->cfd();

  ImportColumnFamilyJob import_job(
      versions_.get(), cfd, immutable_db_options_, file_options_,
      import_options, metadata.files, io_tracer_,
      std::vector<SimpleFileMetaData>(), CheckpointMetaData(), false);

  SuperVersionContext dummy_sv_ctx(/* create_superversion */ true);
  VersionEdit dummy_edit;
  uint64_t next_file_number = 0;
  std::unique_ptr<std::list<uint64_t>::iterator> pending_output_elem;
  {
    // Lock db mutex
    InstrumentedMutexLock l(&mutex_);
    if (error_handler_.IsDBStopped()) {
      // Don't import files when there is a bg_error
      status = error_handler_.GetBGError();
    }

    // Make sure that bg cleanup wont delete the files that we are importing
    pending_output_elem.reset(new std::list<uint64_t>::iterator(
        CaptureCurrentFileNumberInPendingOutputs()));

    if (status.ok()) {
      // If crash happen after a hard link established, Recover function may
      // reuse the file number that has already assigned to the internal file,
      // and this will overwrite the external file. To protect the external
      // file, we have to make sure the file number will never being reused.

      // If internal file number overlap with importing external file number,
      // next export may generate some sst files which have same file number
      // with some external file from this import, and overwrite them. To
      // protect the external file, we use max(max importig file number,
      // next_file_number) as new next_file_number to make sure file number
      // will not overlap.
      uint64_t maxImportFileNumber = 0;
      for (const auto& file_metadata : metadata.files) {
        maxImportFileNumber =
            std::max(maxImportFileNumber, file_metadata.file_number);
      }
      next_file_number = std::max(versions_->current_next_file_number(),
                                  maxImportFileNumber + 1);

      versions_->SetFileNumber(next_file_number + metadata.files.size());
      auto cf_options = cfd->GetLatestMutableCFOptions();
      status = versions_->LogAndApply(cfd, *cf_options, &dummy_edit, &mutex_,
                                      directories_.GetDbDir());
      if (status.ok()) {
        InstallSuperVersionAndScheduleWork(cfd, &dummy_sv_ctx, *cf_options);
      }
    }
  }
  dummy_sv_ctx.Clean();

  if (status.ok()) {
    SuperVersion* sv = cfd->GetReferencedSuperVersion(this);
    status = import_job.Prepare(next_file_number, sv);
    CleanupSuperVersion(sv);
  }

  if (status.ok()) {
    SuperVersionContext sv_context(true /*create_superversion*/);
    {
      // Lock db mutex
      InstrumentedMutexLock l(&mutex_);

      // Stop writes to the DB by entering both write threads
      WriteThread::Writer w;
      write_thread_.EnterUnbatched(&w, &mutex_);
      WriteThread::Writer nonmem_w;
      if (two_write_queues_) {
        nonmem_write_thread_.EnterUnbatched(&nonmem_w, &mutex_);
      }

      num_running_ingest_file_++;
      assert(!cfd->IsDropped());
      status = import_job.Run();

      // Install job edit [Mutex will be unlocked here]
      if (status.ok()) {
        auto cf_options = cfd->GetLatestMutableCFOptions();
        status = versions_->LogAndApply(cfd, *cf_options, import_job.edit(),
                                        &mutex_, directories_.GetDbDir());
        if (status.ok()) {
          InstallSuperVersionAndScheduleWork(cfd, &sv_context, *cf_options);
        }
      }

      // Resume writes to the DB
      if (two_write_queues_) {
        nonmem_write_thread_.ExitUnbatched(&nonmem_w);
      }
      write_thread_.ExitUnbatched(&w);

      num_running_ingest_file_--;
      if (num_running_ingest_file_ == 0) {
        bg_cv_.SignalAll();
      }
    }
    // mutex_ is unlocked here

    sv_context.Clean();
  }

  {
    InstrumentedMutexLock l(&mutex_);
    ReleaseFileNumberFromPendingOutputs(pending_output_elem);
  }

  import_job.Cleanup(status);
  if (!status.ok()) {
    Status temp_s = DropColumnFamily(*handle);
    if (!temp_s.ok()) {
      ROCKS_LOG_ERROR(immutable_db_options_.info_log,
                      "DropColumnFamily failed with error %s",
                      temp_s.ToString().c_str());
    }
    // Always returns Status::OK()
    temp_s = DestroyColumnFamilyHandle(*handle);
    assert(temp_s.ok());
    *handle = nullptr;
  }
  return status;
}

bool VersionEditHandler::HasImportEdits(ColumnFamilyData* cfd) {
  auto mv_builder_iter = mv_builders_.find(cfd->GetID());
  assert(mv_builder_iter != mv_builders_.end());
  return mv_builder_iter->second->HasImportEdits();
}

Status VersionEditHandler::CreateImportedVersions(ColumnFamilyData* cfd) {
  assert(cfd->initialized());
  auto mv_builder_iter = mv_builders_.find(cfd->GetID());
  assert(mv_builder_iter != mv_builders_.end());
  auto* mv_builder = mv_builder_iter->second.get();

  mv_builder->AdjustImportEdits();
  auto& import_edits = mv_builder->GetImportEdits();
  auto& expired_delete_edits = mv_builder->GetExpiredDeleteEdits();
  Status s;

  for (auto& edit : import_edits) {
    const CheckpointMetaData& meta = edit.GetCheckpointMeta();
    VersionBuilder* vgroup_builder =
        mv_builder->GetVgroupBuilder(meta.vgroup_cf_start);
    assert(vgroup_builder != nullptr);

    s = vgroup_builder->Apply(&edit);
    if (!s.ok()) {
      return s;
    }

    // Do not create a new version when the edit is not the latest one
    // of the vgroup and edit's csn <= expired_delete_csn.
    if (!edit.IsLatest()) {
      auto it = expired_delete_edits.find(meta.vgroup_cf_start);
      if (it != expired_delete_edits.end() && meta.csn <= it->second) {
        continue;
      }
    }

    auto* version = new Version(cfd, version_set_, version_set_->file_options_,
                                *cfd->GetLatestMutableCFOptions(), io_tracer_,
                                version_set_->current_version_number_++);
    s = vgroup_builder->SaveTo(version->storage_info());
    if (!s.ok()) {
      delete version;
      return s;
    }

    // Install new version
    version->PrepareAppend(
        *cfd->GetLatestMutableCFOptions(),
        !(version_set_->db_options_->skip_stats_update_on_db_open));
    version_set_->AppendVersion(cfd, version);

    // Keep this version still alive when new versions added later.
    version->Ref();
    // We can get this version by sequence number when read data by
    // snapshot.
    version->SetIsImported(true);
    version->SetSequenceNumber(edit.GetSequenceNumber());
    version->SetCheckpointMeta(edit.GetCheckpointMeta());
    // Caches the mapping between seq_no and version so that the version
    // can be quickly found by seq_no when read data by snapshot.
    cfd->InsertVersionCache(version->GetSequenceNumber(), version);
  }

  return s;
}

}  // namespace ROCKSDB_NAMESPACE

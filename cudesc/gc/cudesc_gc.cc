// Copyright (c) 2021-present, huawei, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).
#include "db/column_family.h"
#include "db/db_impl/db_impl.h"
#include "logging/logging.h"
#include "util/cast_util.h"

namespace ROCKSDB_NAMESPACE {

Status DBImpl::DeleteExpiredVersions(ColumnFamilyHandle* handle,
                                     uint64_t vgroup_cf_start,
                                     uint64_t expired_csn) {
  assert(handle != nullptr);
  auto cfh = static_cast_with_check<ColumnFamilyHandleImpl>(handle);
  auto cfd = cfh->cfd();

  // Set a version edit to record an expired-versions-delete log in manifest.
  VersionEdit edit;
  edit.SetExpiredVersionsDelete(vgroup_cf_start, expired_csn);
  edit.SetColumnFamily(cfd->GetID());

  JobContext job_context(0);
  Status s;

  {
    InstrumentedMutexLock l(&mutex_);

    // Record an expired-versions-delete log in manifest and delete expired
    // versions from the version list.
    WriteThread::Writer w;
    write_thread_.EnterUnbatched(&w, &mutex_);
    s = versions_->LogAndApply(cfd, *cfd->GetLatestMutableCFOptions(), &edit,
                               &mutex_, directories_.GetDbDir());
    write_thread_.ExitUnbatched(&w);

    // If SST files have no ref, they will be added to obsolete files.
    FindObsoleteFiles(&job_context, true);
  }

  // Delete the obsolete files from disk.
  if (job_context.HaveSomethingToDelete()) {
    PurgeObsoleteFiles(job_context);
  }
  job_context.Clean();

  return s;
}

Status DBImpl::DeleteAllVersions(ColumnFamilyHandle* handle,
                                 uint64_t vgroup_cf_start) {
  assert(handle != nullptr);
  auto cfh = static_cast_with_check<ColumnFamilyHandleImpl>(handle);
  auto cfd = cfh->cfd();

  uint64_t latest_csn = 0;
  {
    InstrumentedMutexLock l(&mutex_);
    Version* version = cfd->GetLatestVersionByVgroup(vgroup_cf_start);
    if (version->GetCheckpointMeta().vgroup_cf_start != vgroup_cf_start) {
      return Status::OK();
    }
    latest_csn = version->GetCheckpointMeta().csn;
  }

  // Set a version edit to record an all-versions-delete log in manifest.
  VersionEdit edit;
  edit.SetAllVersionsDelete(vgroup_cf_start, latest_csn);
  edit.SetColumnFamily(cfd->GetID());

  JobContext job_context(0);
  Status s;

  SuperVersionContext sv_context(true /*create_superversion*/);
  {
    InstrumentedMutexLock l(&mutex_);

    // Record an all-versions-delete log in manifest and delete expired
    // versions from the version list.
    WriteThread::Writer w;
    write_thread_.EnterUnbatched(&w, &mutex_);
    auto cf_options = cfd->GetLatestMutableCFOptions();
    s = versions_->LogAndApply(cfd, *cf_options, &edit, &mutex_, directories_.GetDbDir());
    if (s.ok()) {
      InstallSuperVersionAndScheduleWork(cfd, &sv_context, *cf_options);
      // If SST files have no ref, they will be added to obsolete files.
      FindObsoleteFiles(&job_context, true);
    }
    write_thread_.ExitUnbatched(&w);
  }
  sv_context.Clean();

  // Delete the obsolete files from disk.
  if (job_context.HaveSomethingToDelete()) {
    PurgeObsoleteFiles(job_context);
  }
  job_context.Clean();

  return s;
}

void ColumnFamilyData::DeleteExpiredVersions(uint64_t vgroup_cf_start,
                                             uint64_t expired_csn) {
  // The latest version of this vgroup must be retained, so that we can
  // ImportColumnFamily() by delta later.
  Version* latest_version = nullptr;
  std::vector<Version*> to_delete_versions;

  for (Version* version = current(); version != dummy_versions();
       version = version->Prev()) {
    const CheckpointMetaData& meta = version->GetCheckpointMeta();
    if (meta.vgroup_cf_start == vgroup_cf_start) {
      if (latest_version == nullptr) {
        latest_version = version;
      } else if (meta.csn <= expired_csn) {
        to_delete_versions.push_back(version);
      }
    }
  }

  for (Version* v : to_delete_versions) {
    EraseVersionCache(v->GetSequenceNumber());
    [[maybe_unused]]bool delete_ok = v->Unref();
    assert(delete_ok);
  }
}

void ColumnFamilyData::DeleteAllVersions(uint64_t vgroup_cf_start,
                                         uint64_t delete_csn) {
  std::vector<Version*> to_delete_versions;
  bool current_version_delete = false;

  for (Version* version = dummy_versions()->Next(); version != dummy_versions();
       version = version->Next()) {
    const CheckpointMetaData& meta = version->GetCheckpointMeta();
    if (meta.vgroup_cf_start == vgroup_cf_start && meta.csn <= delete_csn) {
      if (version != current()) {
        to_delete_versions.push_back(version);
      } else {
        current_version_delete = true;
      }
    }
  }

  for (Version* version : to_delete_versions) {
    EraseVersionCache(version->GetSequenceNumber());
    [[maybe_unused]]bool delete_ok = version->Unref();
    assert(delete_ok);
  }

  if (current_version_delete) {
    Version* version = current();
    SetCurrent(version->Prev());
    current()->Ref();

    EraseVersionCache(version->GetSequenceNumber());

    // 1. Unref() the imported version ref.
    // 2. Unref() the current version ref.
    // 3. The rest refs will be Unref() by SuperVersions when they find the
    // current version has already changed.
    version->Unref();
    version->Unref();
  }
}

}  // namespace ROCKSDB_NAMESPACE

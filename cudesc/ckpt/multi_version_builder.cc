// Copyright (c) 2021-present, huawei, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#include "cudesc/ckpt/multi_version_builder.h"

#include "include/rocksdb/metadata.h"

namespace ROCKSDB_NAMESPACE {

void MultiVersionBuilder::AddImportEdit(VersionEdit& edit) {
  import_edits_.emplace_back(edit);
  const CheckpointMetaData& meta = edit.GetCheckpointMeta();
  AddVgroupBuilder(meta.vgroup_cf_start);
}

std::vector<VersionEdit>& MultiVersionBuilder::GetImportEdits() {
  return import_edits_;
}

bool MultiVersionBuilder::HasImportEdits() { return !import_edits_.empty(); }

void MultiVersionBuilder::AddVgroupBuilder(uint64_t vgroup_cf_start) {
  auto it = vgroup_builders_.find(vgroup_cf_start);
  if (it == vgroup_builders_.end()) {
    // Create a new version builder using the latest version of the
    // vgroup as the base version.
    Version* base_version = cfd_->GetLatestVersionByVgroup(vgroup_cf_start);
    VersionBuilderUPtr builder(
        new BaseReferencedVersionBuilder(cfd_, base_version));
    vgroup_builders_.emplace(vgroup_cf_start, std::move(builder));
  }
}

VersionBuilder* MultiVersionBuilder::GetVgroupBuilder(
    uint64_t vgroup_cf_start) {
  auto it = vgroup_builders_.find(vgroup_cf_start);
  if (it != vgroup_builders_.end()) {
    return it->second->version_builder();
  }
  return nullptr;
}

void MultiVersionBuilder::AddExpiredDeleteEdit(VersionEdit& edit) {
  // Only need to save the largest delete csn of each vgroup.
  auto it = expired_delete_edits_.find(edit.vgroup_cf_start_);
  if (it == expired_delete_edits_.end()) {
    expired_delete_edits_.emplace(edit.vgroup_cf_start_, edit.delete_csn_);
  } else if (it->second < edit.delete_csn_) {
    it->second = edit.delete_csn_;
  }
}

void MultiVersionBuilder::AddAllDeleteEdit(VersionEdit& edit) {
  // Only need to save the largest delete csn of each vgroup.
  auto it = all_delete_edits_.find(edit.vgroup_cf_start_);
  if (it == all_delete_edits_.end()) {
    all_delete_edits_.emplace(edit.vgroup_cf_start_, edit.delete_csn_);
  } else if (it->second < edit.delete_csn_) {
    it->second = edit.delete_csn_;
  }

  // Delete all existing expired delete edits
  auto expired_it = expired_delete_edits_.find(edit.vgroup_cf_start_);
  if (expired_it != expired_delete_edits_.end() &&
      expired_it->second <= edit.delete_csn_) {
    expired_delete_edits_.erase(expired_it);
  }

  // Delete all existing import edits
  for (auto import_it = import_edits_.begin();
       import_it != import_edits_.end();) {
    const CheckpointMetaData& meta = import_it->GetCheckpointMeta();
    if (meta.vgroup_cf_start == edit.vgroup_cf_start_ &&
        meta.csn <= edit.delete_csn_) {
      import_it = import_edits_.erase(import_it);
    } else {
      import_it++;
    }
  }
}

std::unordered_map<uint64_t, uint64_t>&
MultiVersionBuilder::GetExpiredDeleteEdits() {
  return expired_delete_edits_;
}

std::unordered_map<uint64_t, uint64_t>&
MultiVersionBuilder::GetAllDeleteEdits() {
  return all_delete_edits_;
}

void MultiVersionBuilder::AdjustImportEdits() {
  // Mark the latest edit for each vgroup
  std::unordered_set<uint64_t> vgroups;
  for (auto import_it = import_edits_.rbegin();
       import_it != import_edits_.rend(); import_it++) {
    const CheckpointMetaData& meta = import_it->GetCheckpointMeta();
    if (vgroups.find(meta.vgroup_cf_start) == vgroups.end()) {
      import_it->SetLatest(true);
      vgroups.emplace(meta.vgroup_cf_start);
    }
  }
}

}  // namespace ROCKSDB_NAMESPACE

// Copyright (c) 2021-present, huawei, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#pragma once

#include "db/column_family.h"
#include "db/version_builder.h"
#include "db/version_edit.h"

namespace ROCKSDB_NAMESPACE {

using VersionBuilderUPtr = std::unique_ptr<BaseReferencedVersionBuilder>;

class MultiVersionBuilder {
 public:
  MultiVersionBuilder(ColumnFamilyData* cfd) : cfd_(cfd) {}
  ~MultiVersionBuilder() = default;

  // For multi-version building
  void AddImportEdit(VersionEdit& edit);
  std::vector<VersionEdit>& GetImportEdits();
  bool HasImportEdits();
  void AddVgroupBuilder(uint64_t vgroup_cf_start);
  VersionBuilder* GetVgroupBuilder(uint64_t vgroup_cf_start);

  // For garbage collection
  void AddExpiredDeleteEdit(VersionEdit& edit);
  void AddAllDeleteEdit(VersionEdit& edit);
  std::unordered_map<uint64_t, uint64_t>& GetAllDeleteEdits();
  std::unordered_map<uint64_t, uint64_t>& GetExpiredDeleteEdits();
  void AdjustImportEdits();

 private:
  ColumnFamilyData* cfd_;

  // For multi-version building
  // Save import version edits
  std::vector<VersionEdit> import_edits_;
  // version builder for each vgroup, key: vgroup_cf_start
  std::unordered_map<uint64_t, VersionBuilderUPtr> vgroup_builders_;

  // For garbage collection
  // Save expired delete edits, key: vgroup_cf_start, value: expired_delete_csn
  std::unordered_map<uint64_t, uint64_t> expired_delete_edits_;
  // Save all delete edits, key: vgroup_cf_start, value: all_delete_csn
  std::unordered_map<uint64_t, uint64_t> all_delete_edits_;
};
}  // namespace ROCKSDB_NAMESPACE

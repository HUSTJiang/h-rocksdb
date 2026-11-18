// Copyright (c) 2026. Licensed under Apache 2.0 / GPLv2.
#pragma once

#include "db/version_edit.h"
#include "rocksdb/table_properties.h"

namespace ROCKSDB_NAMESPACE {

inline DeltaFileRole DeltaRoleFromProperties(const TableProperties& properties) {
  if (properties.num_range_deletions != 0) return DeltaFileRole::kMixed;
  if (properties.num_deletions == 0) return DeltaFileRole::kData;
  // SingleDelete, timestamps, non-Delta keys and ordinary records must not
  // masquerade as the exact consumption channel just because they are empty.
  const auto encoded = properties.user_collected_properties.find(
      "rocksdb.delta.consume.encoded.entries");
  if (properties.num_entries == properties.num_deletions &&
      encoded != properties.user_collected_properties.end() &&
      encoded->second == std::to_string(properties.num_entries))
    return DeltaFileRole::kConsume;
  return DeltaFileRole::kMixed;
}

}  // namespace ROCKSDB_NAMESPACE

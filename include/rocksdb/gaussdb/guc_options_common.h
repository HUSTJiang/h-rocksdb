#pragma once

#include "rocksdb/options.h"
#include "rocksdb/rocksdb_namespace.h"
#include "rocksdb/status.h"

namespace ROCKSDB_NAMESPACE {

Status CheckOptionsValid(
    const DBOptions& dbOptions, const ColumnFamilyOptions& cfOptions);

} // namespace ROCKSDB_NAMESPACE
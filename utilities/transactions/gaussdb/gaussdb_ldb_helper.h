#pragma once

#include "rocksdb/options.h"

namespace ROCKSDB_NAMESPACE {

// Register a dummy KVPack comparator into ObjectLibrary.  Must be called
// BEFORE LDBCommand::PrepareOptions() so that LoadLatestOptions ->
// CreateFromString can find the comparator by name.
void RegisterKVPackComparator();

// Set xlog-related options for offline MANIFEST operations.  Must be called
// AFTER LDBCommand::PrepareOptions() because LoadLatestOptions may overwrite
// options from the OPTIONS file.
void PrepareLDBOptionsForGaussdb(DBOptions& options);

}  // namespace ROCKSDB_NAMESPACE

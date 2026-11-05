//  Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#pragma once

#include "rocksdb/options.h"
#include "rocksdb/slice.h"
#include "rocksdb/status.h"

namespace ROCKSDB_NAMESPACE {

class ColumnFamilyHandle;
class DB;
class PinnableSlice;

// Initialize csnlog on an already-opened secondary DB (read VW).
// Must be called before WrapDB. Forwards to GaussdbTxnDB::InitCsnlogForSecondary.
Status InitCsnlogForSecondary(DB* db);

// Secondary point query with CSNLog visibility callback.
// snapshot_csn and xmin must be set in read_options.
// Forwards to GaussdbTxnDB::GetForSecondary.
Status GetForSecondary(DB* db, const ReadOptions& options,
                       ColumnFamilyHandle* column_family, const Slice& key,
                       PinnableSlice* value);

// Discard all cached csnlog slru pages on a secondary DB.  Call after new
// csnlog files have been downloaded over the existing ones so that subsequent
// visibility checks re-read the mappings from the updated files.
// Forwards to GaussdbTxnDB::ResetCsnlogCacheForSecondary.
Status ResetCsnlogCacheForSecondary(DB* db);

}  // namespace ROCKSDB_NAMESPACE

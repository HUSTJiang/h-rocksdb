// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
// This source code is licensed under both the GPLv2 (found in the
// COPYING file in the root directory) and Apache 2.0 License
// (found in the LICENSE.Apache file in the root directory).

#pragma once

#include <cstddef>
#include <memory>

#include "rocksdb/memtablerep.h"

namespace ROCKSDB_NAMESPACE {

// Hash full user keys and keep revisions of each key in internal order.
// An ordered iterator sorts only the distinct keys, then emits their entire
// histories. The point index is allocated from the memtable arena. On a
// frozen memtable a forward walk needs one temporary head per distinct key.
// A mutable iterator, a seek by key or a reverse scan additionally stores
// one pointer per revision. This representation targets point lookups.
//
// Requires BytewiseComparator(), allow_concurrent_memtable_write=false,
// unordered_write=false, and inplace_update_support=false. Multiple readers
// may run concurrently with the one inserter. Use a power-of-two bucket count
// in [1, 2^26] whose pointer array fits inside the write buffer. Each bucket
// consumes one pointer even if empty. DB::Open validates the configuration.
//
// This factory is selected through ColumnFamilyOptions::memtable_factory.
// It changes no persistent file format. Supply it again on subsequent opens
// to keep using the same in-memory representation.
std::shared_ptr<MemTableRepFactory> NewVersionedHashMemTableFactory(
    size_t bucket_count = 32768);

}  // namespace ROCKSDB_NAMESPACE

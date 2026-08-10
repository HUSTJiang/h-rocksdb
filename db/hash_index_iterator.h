// Copyright (c) 2026-present, Huawei Technologies Co., Ltd. All rights reserved.
// Use of this source code is governed by a Apache 2.0-style license that can
// be found in the COPYING file.

#pragma once

#include <memory>

#include "rocksdb/options.h"

namespace ROCKSDB_NAMESPACE {

class ColumnFamilyData;
class Iterator;
class SliceTransform;

// Returns read options suitable for traversing the physical hash-key order.
// For an ordinary CF this is an exact no-op. Logical bounds and prefix
// restrictions are applied by HashIndexIterator.
ReadOptions MakeHashIndexPhysicalReadOptions(
    const ReadOptions& read_options, const ColumnFamilyData* cfd);

// Takes ownership of physical_iterator and exposes logical index keys through
// the standard rocksdb::Iterator interface. For an ordinary CF it returns
// the physical iterator unchanged.
Iterator* NewHashIndexIterator(
    const ReadOptions& logical_read_options, ColumnFamilyData* cfd,
    std::shared_ptr<const SliceTransform> prefix_extractor,
    Iterator* physical_iterator);

}  // namespace ROCKSDB_NAMESPACE

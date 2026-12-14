//  Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#pragma once

#include "rocksdb/slice.h"
#include "rocksdb/slice_transform.h"

namespace ROCKSDB_NAMESPACE {

// Both inserts target the same Bloom filter. When the extracted prefix
// aliases the entire timestamp-free key, setting its bits once suffices
// for both prefix seeks and whole-key Gets. A transform returning any
// other slice retains the original insertion order.
template <typename Add>
inline void AddMemTableBloomKeys(const SliceTransform* extractor, bool whole,
                                const Slice& key, Add add) {
  if (extractor != nullptr && extractor->InDomain(key)) {
    const Slice prefix = extractor->Transform(key);
    if (!whole || prefix.size() != key.size() || prefix.data() != key.data()) {
      add(prefix);
    }
  }
  if (whole) {
    add(key);
  }
}

}  // namespace ROCKSDB_NAMESPACE

// Copyright (c) 2026-present, Huawei Technologies Co., Ltd. All rights reserved.
// Use of this source code is governed by a Apache 2.0-style license that can
// be found in the COPYING file.

#include "db/hash_compaction_comparator.h"

#include <cassert>

#include "rocksdb/slice.h"

namespace ROCKSDB_NAMESPACE {

HashPrefixComparator::HashPrefixComparator(
    const Comparator* logical_comparator)
    : Comparator(logical_comparator == nullptr
                     ? 0
                     : logical_comparator->timestamp_size()),
      logical_comparator_(logical_comparator),
      name_(std::string("rocksdb.HashPrefixComparator(") +
            (logical_comparator == nullptr ? "null"
                                           : logical_comparator->Name()) + ")") {
  assert(logical_comparator_ != nullptr);
}

int HashPrefixComparator::ComparePhysical(const Slice& a, const Slice& b,
                                           const bool include_timestamp) const {
  if (a.size() < HashKeyAdapter::kPrefixLen ||
      b.size() < HashKeyAdapter::kPrefixLen) {
    // Internal keys with malformed user-key portions are handled by the
    // normal bytewise fallback. The caller will report malformed internal
    // keys through the existing corruption paths.
    return BytewiseComparator()->Compare(a, b);
  }

  const Slice a_prefix(a.data(), HashKeyAdapter::kPrefixLen);
  const Slice b_prefix(b.data(), HashKeyAdapter::kPrefixLen);
  int result = BytewiseComparator()->Compare(a_prefix, b_prefix);
  if (result != 0) {
    return result;
  }

  const Slice a_logical = HashKeyAdapter::StripStoredUserKey(a);
  const Slice b_logical = HashKeyAdapter::StripStoredUserKey(b);
  result = include_timestamp
               ? logical_comparator_->Compare(a_logical, b_logical)
               : logical_comparator_->CompareWithoutTimestamp(a_logical,
                                                               b_logical);
  if (result != 0) {
    return result;
  }

  // The delegated comparator can intentionally treat distinct encodings as
  // equal (for example collation or padding rules). The physical hash is
  // computed from the original bytes, so those encodings must remain
  // distinct in the LSM ordering.
  return BytewiseComparator()->Compare(a_logical, b_logical);
}

int HashPrefixComparator::Compare(const Slice& a, const Slice& b) const {
  return ComparePhysical(a, b, true);
}

int HashPrefixComparator::CompareWithoutTimestamp(const Slice& a,
                                                  bool /*a_has_ts*/,
                                                  const Slice& b,
                                                  bool /*b_has_ts*/) const {
  return ComparePhysical(a, b, false);
}

std::unique_ptr<Comparator> NewHashPrefixComparator(
    const Comparator* logical_comparator) {
  if (logical_comparator == nullptr) {
    return nullptr;
  }
  return std::unique_ptr<Comparator>(
      new HashPrefixComparator(logical_comparator));
}

}  // namespace ROCKSDB_NAMESPACE

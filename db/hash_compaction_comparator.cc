// Copyright (c) 2026-present, Huawei Technologies Co., Ltd. All rights reserved.
// Use of this source code is governed by a Apache 2.0-style license that can
// be found in the COPYING file.

#include "db/hash_compaction_comparator.h"

#include <cassert>

#include "rocksdb/slice.h"

namespace ROCKSDB_NAMESPACE {

int CompareHashIndexKeyIdentity(const Comparator* logical_comparator,
                                const Slice& a, const Slice& b) {
  assert(logical_comparator != nullptr);
  const int result = logical_comparator->Compare(a, b);
  return result != 0 ? result : a.compare(b);
}

int CompareHashIndexKeyIdentityWithoutTimestamp(
    const Comparator* logical_comparator, const Slice& a, bool a_has_ts,
    const Slice& b, bool b_has_ts) {
  assert(logical_comparator != nullptr);
  const int result = logical_comparator->CompareWithoutTimestamp(
      a, a_has_ts, b, b_has_ts);
  return result != 0 ? result : a.compare(b);
}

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

int HashPrefixComparator::ComparePhysical(const Slice& a, bool a_has_ts,
                                           const Slice& b, bool b_has_ts,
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
  return include_timestamp
             ? CompareHashIndexKeyIdentity(logical_comparator_, a_logical,
                                           b_logical)
             : CompareHashIndexKeyIdentityWithoutTimestamp(
                   logical_comparator_, a_logical, a_has_ts, b_logical,
                   b_has_ts);
}

int HashPrefixComparator::Compare(const Slice& a, const Slice& b) const {
  return ComparePhysical(a, /*a_has_ts=*/false, b, /*b_has_ts=*/false,
                         /*include_timestamp=*/true);
}

int HashPrefixComparator::CompareWithoutTimestamp(const Slice& a,
                                                  bool a_has_ts,
                                                  const Slice& b,
                                                  bool b_has_ts) const {
  return ComparePhysical(a, a_has_ts, b, b_has_ts,
                         /*include_timestamp=*/false);
}

std::unique_ptr<Comparator> NewHashPrefixComparator(
    const Comparator* logical_comparator) {
  if (logical_comparator == nullptr) {
    return nullptr;
  }
  return std::unique_ptr<Comparator>(
      new HashPrefixComparator(logical_comparator));
}

HashIndexWriteBatchComparator::HashIndexWriteBatchComparator(
    const Comparator* logical_comparator)
    : Comparator(logical_comparator == nullptr
                     ? 0
                     : logical_comparator->timestamp_size()),
      logical_comparator_(logical_comparator),
      name_(std::string("rocksdb.HashIndexWriteBatchComparator(") +
            (logical_comparator == nullptr ? "null"
                                           : logical_comparator->Name()) + ")") {
  assert(logical_comparator_ != nullptr);
}

int HashIndexWriteBatchComparator::Compare(const Slice& a,
                                           const Slice& b) const {
  return CompareHashIndexKeyIdentity(logical_comparator_, a, b);
}

int HashIndexWriteBatchComparator::CompareWithoutTimestamp(
    const Slice& a, bool a_has_ts, const Slice& b, bool b_has_ts) const {
  return CompareHashIndexKeyIdentityWithoutTimestamp(
      logical_comparator_, a, a_has_ts, b, b_has_ts);
}

std::unique_ptr<Comparator> NewHashIndexWriteBatchComparator(
    const Comparator* logical_comparator) {
  if (logical_comparator == nullptr) {
    return nullptr;
  }
  return std::unique_ptr<Comparator>(
      new HashIndexWriteBatchComparator(logical_comparator));
}

}  // namespace ROCKSDB_NAMESPACE

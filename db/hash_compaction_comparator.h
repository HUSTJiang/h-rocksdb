// Copyright (c) 2026-present, Huawei Technologies Co., Ltd. All rights reserved.
// Use of this source code is governed by a Apache 2.0-style license that can
// be found in the COPYING file.

#pragma once

#include <memory>
#include <string>

#include "rocksdb/comparator.h"
#include "util/hash_key_adapter.h"

namespace ROCKSDB_NAMESPACE {

// Hash-routed index records are identified by their logical order and then by
// their exact original bytes. The secondary order is required because the
// physical hash is computed from those bytes, so logically equivalent
// encodings can occupy different physical records.
int CompareHashIndexKeyIdentity(const Comparator* logical_comparator,
                                const Slice& a, const Slice& b);

int CompareHashIndexKeyIdentityWithoutTimestamp(
    const Comparator* logical_comparator, const Slice& a, bool a_has_ts,
    const Slice& b, bool b_has_ts);

// Comparator used by the LSM internals of a hash-routed index CF.
//
// The public comparator still sees the original logical key. Internally every
// user key has the form [4-byte hash][logical key], so the hash prefix must be
// compared before the delegated logical comparator. A bytewise tie-break is
// required because a logical comparator may consider different encodings
// equal, while the raw-key hash can put those encodings in different buckets.
// The tie-break keeps the physical comparator a strict total order.
class HashPrefixComparator final : public Comparator {
 public:
  explicit HashPrefixComparator(const Comparator* logical_comparator);

  const char* Name() const override { return name_.c_str(); }

  int Compare(const Slice& a, const Slice& b) const override;

  bool Equal(const Slice& a, const Slice& b) const override {
    return Compare(a, b) == 0;
  }

  void FindShortestSeparator(std::string* /*start*/,
                             const Slice& /*limit*/) const override {}

  void FindShortSuccessor(std::string* /*key*/) const override {}

  bool IsSameLengthImmediateSuccessor(const Slice& /*s*/,
                                      const Slice& /*t*/) const override {
    return false;
  }

  // Different physical byte strings are never equal because Compare() uses
  // the raw logical key as a final tie-break.
  bool CanKeysWithDifferentByteContentsBeEqual() const override {
    return false;
  }

  const Comparator* GetRootComparator() const override {
    return logical_comparator_;
  }

  using Comparator::CompareWithoutTimestamp;

  int CompareWithoutTimestamp(const Slice& a, bool a_has_ts, const Slice& b,
                              bool b_has_ts) const override;

  bool EqualWithoutTimestamp(const Slice& a,
                             const Slice& b) const override {
    return CompareWithoutTimestamp(a, b) == 0;
  }

  int CompareTimestamp(const Slice& ts1, const Slice& ts2) const override {
    return logical_comparator_->CompareTimestamp(ts1, ts2);
  }

  const Comparator* logical_comparator() const { return logical_comparator_; }

 private:
  int ComparePhysical(const Slice& a, bool a_has_ts, const Slice& b,
                      bool b_has_ts, bool include_timestamp) const;

  const Comparator* const logical_comparator_;
  const std::string name_;
};

std::unique_ptr<Comparator> NewHashPrefixComparator(
    const Comparator* logical_comparator);

// Comparator for transaction-local hash Index CF keys. Unlike
// HashPrefixComparator, these keys have not been prefixed yet. It preserves
// the logical ordering while using the original key bytes as a tie-breaker so
// the transaction write batch cannot collapse distinct IndexTuples that the
// physical hash index keeps separate.
class HashIndexWriteBatchComparator final : public Comparator {
 public:
  explicit HashIndexWriteBatchComparator(const Comparator* logical_comparator);

  const char* Name() const override { return name_.c_str(); }

  int Compare(const Slice& a, const Slice& b) const override;

  bool Equal(const Slice& a, const Slice& b) const override {
    return Compare(a, b) == 0;
  }

  void FindShortestSeparator(std::string* /*start*/,
                             const Slice& /*limit*/) const override {}

  void FindShortSuccessor(std::string* /*key*/) const override {}

  bool IsSameLengthImmediateSuccessor(const Slice& /*s*/,
                                      const Slice& /*t*/) const override {
    return false;
  }

  bool CanKeysWithDifferentByteContentsBeEqual() const override {
    return false;
  }

  const Comparator* GetRootComparator() const override {
    return logical_comparator_;
  }

  using Comparator::CompareWithoutTimestamp;

  int CompareWithoutTimestamp(const Slice& a, bool a_has_ts, const Slice& b,
                              bool b_has_ts) const override;

  bool EqualWithoutTimestamp(const Slice& a,
                             const Slice& b) const override {
    return CompareWithoutTimestamp(a, false, b, false) == 0;
  }

  int CompareTimestamp(const Slice& ts1, const Slice& ts2) const override {
    return logical_comparator_->CompareTimestamp(ts1, ts2);
  }

 private:
  const Comparator* const logical_comparator_;
  const std::string name_;
};

std::unique_ptr<Comparator> NewHashIndexWriteBatchComparator(
    const Comparator* logical_comparator);

}  // namespace ROCKSDB_NAMESPACE

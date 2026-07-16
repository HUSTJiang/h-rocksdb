//  Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file).

#pragma once

#include <cassert>
#include <cstdint>

#include "db/dbformat.h"
#include "rocksdb/slice.h"
#include "rocksdb/status.h"
#include "table/internal_iterator.h"
#include "util/hash_key_adapter.h"
#include "util/hash_tree_routing.h"
#include "util/math.h"

namespace ROCKSDB_NAMESPACE {

class HashPartitionedFlushIterator : public InternalIterator {
 public:
  HashPartitionedFlushIterator(InternalIterator* base_iter,
                               const uint32_t fanout)
      : base_iter_(base_iter),
        fanout_(fanout),
        bucket_shift_(32 - FloorLog2(fanout)) {
    assert(base_iter_ != nullptr);
    assert(HashTreeRouting::IsValidFanout(fanout_));
  }

  bool Valid() const override { return status_.ok() && valid_; }

  void SeekToFirst() override {
    status_ = Status::OK();
    valid_ = false;
    if (!initialized_) {
      base_iter_->SeekToFirst();
      initialized_ = true;
    }
    if (!base_iter_->status().ok()) {
      status_ = base_iter_->status();
      return;
    }
    PrepareCurrentBucket();
  }

  void SeekToLast() override {
    status_ = Status::NotSupported("HashPartitionedFlushIterator::SeekToLast");
    valid_ = false;
  }

  void Seek(const Slice& /*target*/) override {
    status_ = Status::NotSupported("HashPartitionedFlushIterator::Seek");
    valid_ = false;
  }

  void SeekForPrev(const Slice& /*target*/) override {
    status_ =
        Status::NotSupported("HashPartitionedFlushIterator::SeekForPrev");
    valid_ = false;
  }

  void Next() override {
    assert(valid_);
    base_iter_->Next();
    AdvanceWithinBucket();
  }

  void Prev() override {
    status_ = Status::NotSupported("HashPartitionedFlushIterator::Prev");
    valid_ = false;
  }

  Slice key() const override {
    assert(valid_);
    return base_iter_->key();
  }

  Slice value() const override {
    assert(valid_);
    return base_iter_->value();
  }

  Status status() const override {
    if (!status_.ok()) {
      return status_;
    }
    return base_iter_->status();
  }

  bool PrepareValue() override { return base_iter_->PrepareValue(); }

  uint32_t current_bucket() const {
    assert(valid_);
    return current_bucket_;
  }

  bool HasPendingData() const {
    return status_.ok() && base_iter_->Valid();
  }

 private:
  bool BucketForCurrentKey(uint32_t* bucket) {
    assert(bucket != nullptr);
    if (!base_iter_->Valid()) {
      return false;
    }
    const Slice user_key = ExtractUserKey(base_iter_->key());
    if (user_key.size() < HashKeyAdapter::kPrefixLen) {
      status_ =
          Status::InvalidArgument("Invalid hash stored user key during flush");
      valid_ = false;
      return false;
    }
    const uint32_t hash_value = HashKeyAdapter::ExtractHashValue(user_key);
    *bucket = hash_value >> bucket_shift_;
    assert(*bucket < fanout_);
    return true;
  }

  void PrepareCurrentBucket() {
    if (!base_iter_->Valid()) {
      valid_ = false;
      return;
    }
    if (!BucketForCurrentKey(&current_bucket_)) {
      return;
    }
    valid_ = true;
  }

  void AdvanceWithinBucket() {
    if (!base_iter_->status().ok()) {
      status_ = base_iter_->status();
      valid_ = false;
      return;
    }
    if (!base_iter_->Valid()) {
      valid_ = false;
      return;
    }
    uint32_t bucket = 0;
    if (!BucketForCurrentKey(&bucket)) {
      return;
    }
    valid_ = bucket == current_bucket_;
  }

  InternalIterator* base_iter_;
  const uint32_t fanout_;
  const uint32_t bucket_shift_;
  Status status_;
  uint32_t current_bucket_ = 0;
  bool initialized_ = false;
  bool valid_ = false;
};

}  // namespace ROCKSDB_NAMESPACE

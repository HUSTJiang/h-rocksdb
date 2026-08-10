// Copyright (c) 2026-present, Huawei Technologies Co., Ltd. All rights reserved.
// Use of this source code is governed by a Apache 2.0-style license that can
// be found in the COPYING file.

#pragma once

#include <cassert>
#include <cstdint>
#include <string>
#include <utility>

#include "db/dbformat.h"
#include "rocksdb/status.h"
#include "table/internal_iterator.h"
#include "util/hash_key_adapter.h"
#include "util/hash_tree_routing.h"

namespace ROCKSDB_NAMESPACE {

// A partition bound owns its encoded internal-key bytes. Do not store Slice
// members in this object: a returned/moved object would leave those Slices
// pointing at the old string storage.
struct HashFlushPartitionBounds {
  std::string start_bound;
  std::string limit_bound;
};

inline HashFlushPartitionBounds MakeHashFlushPartitionBounds(
    const HashKeyAdapter::FlushPartitionRange& range) {
  HashFlushPartitionBounds bounds;
  if (!range.start_user_key.empty()) {
    InternalKey start_ikey(Slice(range.start_user_key), kMaxSequenceNumber,
                           kValueTypeForSeek);
    bounds.start_bound = start_ikey.Encode().ToString();
  }
  if (!range.limit_user_key.empty()) {
    InternalKey limit_ikey(Slice(range.limit_user_key), kMaxSequenceNumber,
                           kValueTypeForSeek);
    bounds.limit_bound = limit_ikey.Encode().ToString();
  }
  return bounds;
}

// BuildTable assumes that its input is already ordered and that the input
// iterator does not return keys outside the requested partition. The clipping
// iterator enforces the latter, but it cannot detect a malformed stored hash
// prefix. Validate both properties before allowing a key into an SST.
class HashFlushPartitionIterator final : public InternalIterator {
 public:
  HashFlushPartitionIterator(InternalIterator* iter, uint32_t bucket,
                             uint32_t fanout)
      : iter_(iter),
        bucket_(bucket),
        bucket_shift_(32 - FloorLog2(fanout)) {
    assert(iter_ != nullptr);
    assert(HashTreeRouting::IsValidFanout(fanout));
    ValidateCurrent();
  }

  bool Valid() const override { return status_.ok() && iter_->Valid(); }

  void SeekToFirst() override {
    if (!status_.ok()) {
      return;
    }
    iter_->SeekToFirst();
    ValidateCurrent();
  }

  void SeekToLast() override {
    if (!status_.ok()) {
      return;
    }
    iter_->SeekToLast();
    ValidateCurrent();
  }

  void Seek(const Slice& target) override {
    if (!status_.ok()) {
      return;
    }
    iter_->Seek(target);
    ValidateCurrent();
  }

  void SeekForPrev(const Slice& target) override {
    if (!status_.ok()) {
      return;
    }
    iter_->SeekForPrev(target);
    ValidateCurrent();
  }

  void Next() override {
    assert(Valid());
    iter_->Next();
    ValidateCurrent();
  }

  void Prev() override {
    assert(Valid());
    iter_->Prev();
    ValidateCurrent();
  }

  Slice key() const override {
    assert(Valid());
    return iter_->key();
  }

  Slice user_key() const override {
    assert(Valid());
    return iter_->user_key();
  }

  Slice value() const override {
    assert(Valid());
    return iter_->value();
  }

  Status status() const override {
    return status_.ok() ? iter_->status() : status_;
  }

  bool PrepareValue() override {
    assert(Valid());
    if (iter_->PrepareValue()) {
      return true;
    }
    status_ = iter_->status();
    if (status_.ok()) {
      status_ = Status::Corruption(
          "hash flush iterator failed to prepare an input value");
    }
    return false;
  }

  bool MayBeOutOfLowerBound() override {
    return iter_->MayBeOutOfLowerBound();
  }

  IterBoundCheck UpperBoundCheckResult() override {
    return iter_->UpperBoundCheckResult();
  }

  void SetPinnedItersMgr(PinnedIteratorsManager* pinned_iters_mgr) override {
    iter_->SetPinnedItersMgr(pinned_iters_mgr);
  }

  bool IsKeyPinned() const override { return iter_->IsKeyPinned(); }
  bool IsValuePinned() const override { return iter_->IsValuePinned(); }

  Status GetProperty(std::string prop_name, std::string* prop) override {
    return iter_->GetProperty(std::move(prop_name), prop);
  }

  bool IsDeleteRangeSentinelKey() const override {
    return iter_->IsDeleteRangeSentinelKey();
  }

 private:
  void ValidateCurrent() {
    if (!status_.ok() || !iter_->status().ok()) {
      if (status_.ok()) {
        status_ = iter_->status();
      }
      return;
    }
    if (!iter_->Valid()) {
      return;
    }

    ParsedInternalKey parsed;
    const Status parse_status =
        ParseInternalKey(iter_->key(), &parsed, false /* log_err_key */);
    if (!parse_status.ok()) {
      status_ = Status::Corruption(
          "hash flush iterator encountered a malformed internal key: " +
          parse_status.ToString());
      return;
    }
    if (!HashKeyAdapter::IsValidStoredUserKey(parsed.user_key)) {
      status_ = Status::Corruption(
          "hash flush iterator encountered an invalid hash prefix");
      return;
    }

    const uint32_t stored_hash =
        HashKeyAdapter::ExtractHashValue(parsed.user_key);
    if ((stored_hash >> bucket_shift_) != bucket_) {
      status_ = Status::Corruption(
          "hash flush iterator returned a key from the wrong partition");
      return;
    }
    const Slice logical_key =
        HashKeyAdapter::StripStoredUserKey(parsed.user_key);
    if (stored_hash != HashKeyAdapter::GetHashValue(logical_key)) {
      status_ = Status::Corruption(
          "hash flush iterator encountered a key with an invalid hash prefix");
    }
  }

  InternalIterator* const iter_;
  const uint32_t bucket_;
  const uint32_t bucket_shift_;
  Status status_;
};

}  // namespace ROCKSDB_NAMESPACE

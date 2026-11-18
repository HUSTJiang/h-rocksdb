// Copyright (c) 2026. Licensed under Apache 2.0 / GPLv2.
#pragma once

#include "db/delta_retired_extents.h"
#include "table/internal_iterator.h"

namespace ROCKSDB_NAMESPACE {

// Wrap the cached raw table iterator, not the TableReader: old and new
// Versions of the same pack must not share a mutable logical visibility map.
class DeltaExtentIterator final : public InternalIterator {
 public:
  DeltaExtentIterator(InternalIterator* child, bool arena_owned,
                      std::shared_ptr<const DeltaRetiredExtents> extents)
      : child_(child), arena_owned_(arena_owned), extents_(std::move(extents)) {}
  ~DeltaExtentIterator() override {
    if (arena_owned_) child_->~InternalIterator();
    else delete child_;
  }
  bool Valid() const override { return child_->Valid(); }
  Slice key() const override { return child_->key(); }
  Slice value() const override { return child_->value(); }
  Status status() const override { return child_->status(); }
  void SeekToFirst() override { child_->SeekToFirst(); Skip(true); }
  void SeekToLast() override { child_->SeekToLast(); Skip(false); }
  void Seek(const Slice& target) override { child_->Seek(target); Skip(true); }
  void SeekForPrev(const Slice& target) override {
    child_->SeekForPrev(target); Skip(false);
  }
  void Next() override { child_->Next(); Skip(true); }
  void Prev() override { child_->Prev(); Skip(false); }
  bool PrepareValue() override { return child_->PrepareValue(); }
  bool MayBeOutOfLowerBound() override { return child_->MayBeOutOfLowerBound(); }
  IterBoundCheck UpperBoundCheckResult() override {
    return child_->UpperBoundCheckResult();
  }
  void SetPinnedItersMgr(PinnedIteratorsManager* mgr) override {
    child_->SetPinnedItersMgr(mgr);
  }
  bool IsKeyPinned() const override { return child_->IsKeyPinned(); }
  bool IsValuePinned() const override { return child_->IsValuePinned(); }
  Status GetProperty(std::string name, std::string* value) override {
    return child_->GetProperty(std::move(name), value);
  }
  void GetReadaheadState(ReadaheadFileInfo* info) override {
    child_->GetReadaheadState(info);
  }
  void SetReadaheadState(ReadaheadFileInfo* info) override {
    child_->SetReadaheadState(info);
  }
  bool IsDeleteRangeSentinelKey() const override {
    return child_->IsDeleteRangeSentinelKey();
  }

 private:
  void Skip(bool forward) {
    while (child_->Valid()) {
      const char* range = extents_->Find(ExtractUserKey(child_->key()));
      if (!range) return;
      char prefix[DeltaRetiredExtents::kPrefix];
      memcpy(prefix, range + (forward ? sizeof(prefix) : 0), sizeof(prefix));
      if (forward) {
        size_t n = sizeof(prefix);
        while (n != 0 && uint8_t(prefix[n - 1]) == 255) --n;
        if (n == 0) {
          child_->SeekToLast();
          if (child_->Valid()) child_->Next();
          return;
        }
        prefix[n - 1] = char(uint8_t(prefix[n - 1]) + 1);
        memset(prefix + n, 0, sizeof(prefix) - n);
      }
      // A short user key sorts before every full key in that Page. Reverse
      // seek consequently stops before the first retired entry as well.
      InternalKey boundary(Slice(prefix, sizeof(prefix)),
                           kMaxSequenceNumber, kValueTypeForSeek);
      if (forward) child_->Seek(boundary.Encode());
      else child_->SeekForPrev(boundary.Encode());
    }
  }
  InternalIterator* child_;
  const bool arena_owned_;
  std::shared_ptr<const DeltaRetiredExtents> extents_;
};

}  // namespace ROCKSDB_NAMESPACE

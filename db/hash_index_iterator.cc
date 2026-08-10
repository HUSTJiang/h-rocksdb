// Copyright (c) 2026-present, Huawei Technologies Co., Ltd. All rights reserved.
// Use of this source code is governed by a Apache 2.0-style license that can
// be found in the COPYING file.

#include "db/hash_index_iterator.h"

#include <algorithm>
#include <cassert>
#include <cstddef>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "db/column_family.h"
#include "db/hash_compaction_util.h"
#include "db/hash_compaction_comparator.h"
#include "rocksdb/comparator.h"
#include "rocksdb/iterator.h"
#include "rocksdb/slice_transform.h"
#include "rocksdb/wide_columns.h"
#include "util/hash_key_adapter.h"

namespace ROCKSDB_NAMESPACE {

namespace {

class HashIndexIterator final : public Iterator {
 public:
  HashIndexIterator(const ReadOptions& read_options, ColumnFamilyData* cfd,
                    std::shared_ptr<const SliceTransform> prefix_extractor,
                    Iterator* physical_iterator)
      : read_options_(read_options),
        comparator_(cfd->logical_user_comparator()),
        prefix_extractor_(std::move(prefix_extractor)),
        physical_iterator_(physical_iterator) {
    assert(comparator_ != nullptr);
    assert(physical_iterator_ != nullptr);
    Materialize();
  }

  bool Valid() const override {
    return status_.ok() && position_ < entries_.size() &&
           SatisfiesBounds(entries_[position_].key) &&
           SatisfiesActivePrefix(entries_[position_].key);
  }

  void SeekToFirst() override {
    ResetPositioningStatus();
    active_prefix_.clear();
    prefix_active_ = false;
    if (!status_.ok()) {
      return;
    }
    position_ = LogicalLowerBound(
        read_options_.iterate_lower_bound == nullptr
            ? Slice()
            : *read_options_.iterate_lower_bound,
        read_options_.iterate_lower_bound == nullptr);
    InvalidateIfOutOfDomain();
    if (Valid()) {
      SetActivePrefix(entries_[position_].key);
    }
  }

  void SeekToLast() override {
    ResetPositioningStatus();
    active_prefix_.clear();
    prefix_active_ = false;
    if (!status_.ok()) {
      return;
    }
    if (entries_.empty()) {
      position_ = entries_.size();
      return;
    }
    if (read_options_.iterate_upper_bound == nullptr) {
      position_ = entries_.size() - 1;
    } else {
      position_ = LogicalLowerBound(*read_options_.iterate_upper_bound,
                                    /*first_entry=*/false);
      if (position_ == 0) {
        position_ = entries_.size();
        return;
      }
      --position_;
    }
    InvalidateIfOutOfDomain();
    if (Valid()) {
      SetActivePrefix(entries_[position_].key);
    }
  }

  void Seek(const Slice& target) override {
    ResetPositioningStatus();
    SetActivePrefix(target);
    if (!status_.ok()) {
      return;
    }
    Slice effective_target = target;
    if (read_options_.iterate_lower_bound != nullptr &&
        CompareLogical(target, *read_options_.iterate_lower_bound) < 0) {
      effective_target = *read_options_.iterate_lower_bound;
    }
    position_ = LogicalLowerBound(effective_target, /*first_entry=*/false);
    InvalidateIfOutOfDomain();
  }

  void SeekForPrev(const Slice& target) override {
    ResetPositioningStatus();
    SetActivePrefix(target);
    if (!status_.ok()) {
      return;
    }
    Slice effective_target = target;
    bool upper_bound_is_target = false;
    if (read_options_.iterate_upper_bound != nullptr &&
        CompareLogical(target, *read_options_.iterate_upper_bound) >= 0) {
      effective_target = *read_options_.iterate_upper_bound;
      upper_bound_is_target = true;
    }
    position_ = upper_bound_is_target
                    ? LogicalLowerBound(effective_target,
                                        /*first_entry=*/false)
                    : LogicalUpperBound(effective_target);
    if (position_ == 0) {
      position_ = entries_.size();
      return;
    }
    --position_;
    InvalidateIfOutOfDomain();
  }

  void Next() override {
    assert(Valid());
    ++position_;
    InvalidateIfOutOfDomain();
  }

  void Prev() override {
    assert(Valid());
    if (position_ == 0) {
      position_ = entries_.size();
      return;
    }
    --position_;
    InvalidateIfOutOfDomain();
  }

  Slice key() const override {
    assert(Valid());
    return entries_[position_].key;
  }

  Slice value() const override {
    assert(Valid());
    return entries_[position_].value;
  }

  const WideColumns& columns() const override {
    assert(Valid());
    return entries_[position_].columns;
  }

  Slice timestamp() const override {
    assert(Valid());
    return entries_[position_].timestamp;
  }

  Status status() const override { return status_; }

  Status Refresh() override {
    if (read_options_.snapshot != nullptr) {
      return Status::NotSupported(
          "Refresh() is not supported with an explicit snapshot");
    }
    Status s = physical_iterator_->Refresh();
    if (!s.ok()) {
      status_ = s;
      position_ = entries_.size();
      return s;
    }
    return Materialize();
  }

  Status GetProperty(std::string prop_name, std::string* prop) override {
    if (prop == nullptr) {
      return Status::InvalidArgument("prop is nullptr");
    }
    if (prop_name == "rocksdb.iterator.is-key-pinned") {
      // Refresh() replaces the materialized entry set, so do not promise the
      // stronger lifetime guarantee represented by "1".
      *prop = Valid() ? "0" : "Iterator is not valid.";
      return Status::OK();
    }
    if (prop_name == "rocksdb.iterator.internal-key") {
      *prop = Valid() ? entries_[position_].key : std::string();
      if (Valid() && !entries_[position_].timestamp.empty()) {
        prop->append(entries_[position_].timestamp);
      }
      return Status::OK();
    }
    return physical_iterator_->GetProperty(std::move(prop_name), prop);
  }

 private:
  struct OwnedColumn {
    std::string name;
    std::string value;
  };

  struct Entry {
    std::string key;
    std::string value;
    std::string timestamp;
    std::vector<OwnedColumn> owned_columns;
    WideColumns columns;
  };

  // Materialization needs a strict order because raw-distinct IndexTuples can
  // hash to independent physical records. User-facing range positioning must
  // retain the logical comparator's equivalence classes, however: an index
  // scan bounded by one IndexTuple must include every tuple with the same
  // indexed attributes.
  int CompareIdentity(const Slice& a, const Slice& b) const {
    return CompareHashIndexKeyIdentityWithoutTimestamp(
        comparator_, a, /*a_has_ts=*/false, b, /*b_has_ts=*/false);
  }

  int CompareLogical(const Slice& a, const Slice& b) const {
    return comparator_->CompareWithoutTimestamp(
        a, /*a_has_ts=*/false, b, /*b_has_ts=*/false);
  }

  size_t LogicalLowerBound(const Slice& target, bool first_entry) const {
    if (first_entry) {
      return 0;
    }
    return static_cast<size_t>(
        std::lower_bound(entries_.begin(), entries_.end(), target,
                         [this](const Entry& entry, const Slice& value) {
                           return CompareLogical(entry.key, value) < 0;
                         }) -
        entries_.begin());
  }

  size_t LogicalUpperBound(const Slice& target) const {
    return static_cast<size_t>(
        std::upper_bound(entries_.begin(), entries_.end(), target,
                         [this](const Slice& value, const Entry& entry) {
                           return CompareLogical(value, entry.key) < 0;
                         }) -
        entries_.begin());
  }

  bool SatisfiesBounds(const std::string& key) const {
    if (read_options_.iterate_lower_bound != nullptr &&
        CompareLogical(key, *read_options_.iterate_lower_bound) < 0) {
      return false;
    }
    return read_options_.iterate_upper_bound == nullptr ||
           CompareLogical(key, *read_options_.iterate_upper_bound) < 0;
  }

  bool SatisfiesActivePrefix(const std::string& key) const {
    return !prefix_active_ ||
           (prefix_extractor_->InDomain(key) &&
            prefix_extractor_->Transform(key).compare(active_prefix_) == 0);
  }

  void SetActivePrefix(const Slice& target) {
    prefix_active_ = read_options_.prefix_same_as_start &&
                     prefix_extractor_ != nullptr &&
                     prefix_extractor_->InDomain(target);
    active_prefix_.clear();
    if (prefix_active_) {
      active_prefix_ = prefix_extractor_->Transform(target).ToString();
    }
  }

  void InvalidateIfOutOfDomain() {
    if (position_ >= entries_.size() ||
        !SatisfiesBounds(entries_[position_].key) ||
        !SatisfiesActivePrefix(entries_[position_].key)) {
      position_ = entries_.size();
    }
  }

  void ResetPositioningStatus() {
    if (status_.ok()) {
      return;
    }
    Materialize().PermitUncheckedError();
  }

  Status Materialize() {
    entries_.clear();
    position_ = 0;
    active_prefix_.clear();
    prefix_active_ = false;
    status_ = Status::OK();

    for (physical_iterator_->SeekToFirst(); physical_iterator_->Valid();
         physical_iterator_->Next()) {
      const Slice physical_key = physical_iterator_->key();
      if (!HashKeyAdapter::IsValidStoredUserKey(physical_key)) {
        status_ = Status::Corruption(
            "hash index iterator encountered an invalid hash prefix");
        entries_.clear();
        position_ = 0;
        return status_;
      }

      Entry entry;
      entry.key = HashKeyAdapter::StripStoredUserKey(physical_key).ToString();
      entry.value = physical_iterator_->value().ToString();
      if (comparator_->timestamp_size() != 0) {
        entry.timestamp = physical_iterator_->timestamp().ToString();
      }
      const WideColumns& source_columns = physical_iterator_->columns();
      entry.owned_columns.reserve(source_columns.size());
      for (const auto& column : source_columns) {
        entry.owned_columns.push_back(
            {column.name().ToString(), column.value().ToString()});
      }
      entries_.push_back(std::move(entry));
    }

    status_ = physical_iterator_->status();
    if (!status_.ok()) {
      entries_.clear();
      position_ = 0;
      return status_;
    }

    std::sort(entries_.begin(), entries_.end(), [this](const Entry& a,
                                                       const Entry& b) {
      return CompareIdentity(a.key, b.key) < 0;
    });
    for (auto& entry : entries_) {
      entry.columns.reserve(entry.owned_columns.size());
      for (const auto& column : entry.owned_columns) {
        entry.columns.emplace_back(column.name, column.value);
      }
    }
    position_ = entries_.size();
    return Status::OK();
  }

  ReadOptions read_options_;
  const Comparator* const comparator_;
  std::shared_ptr<const SliceTransform> prefix_extractor_;
  std::unique_ptr<Iterator> physical_iterator_;
  std::vector<Entry> entries_;
  size_t position_ = 0;
  std::string active_prefix_;
  bool prefix_active_ = false;
  Status status_;
};

}  // namespace

ReadOptions MakeHashIndexPhysicalReadOptions(
    const ReadOptions& read_options, const ColumnFamilyData* cfd) {
  if (!UsesHashCompaction(cfd)) {
    return read_options;
  }
  ReadOptions result = read_options;
  result.iterate_lower_bound = nullptr;
  result.iterate_upper_bound = nullptr;
  result.tailing = false;
  result.total_order_seek = true;
  result.auto_prefix_mode = false;
  result.prefix_same_as_start = false;
  // A logical range may require traversing every physical hash bucket. Do not
  // turn that implementation detail into a false max-skipped error.
  result.max_skippable_internal_keys = 0;
  return result;
}

Iterator* NewHashIndexIterator(
    const ReadOptions& logical_read_options, ColumnFamilyData* cfd,
    std::shared_ptr<const SliceTransform> prefix_extractor,
    Iterator* physical_iterator) {
  assert(cfd != nullptr);
  assert(physical_iterator != nullptr);
  if (!UsesHashCompaction(cfd)) {
    return physical_iterator;
  }
  return new HashIndexIterator(logical_read_options, cfd,
                               std::move(prefix_extractor), physical_iterator);
}

}  // namespace ROCKSDB_NAMESPACE

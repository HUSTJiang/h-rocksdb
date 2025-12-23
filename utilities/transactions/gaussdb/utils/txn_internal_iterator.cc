#include "utilities/transactions/gaussdb/utils/txn_internal_iterator.h"

#include <cassert>
    #include <iostream>

#include "rocksdb/utilities/debug.h"

namespace ROCKSDB_NAMESPACE {

KVEntry::KVEntry() : sequence(0), type(kMaxValue) {}

void KVEntry::Reset() {
  key.clear();
  value.clear();
  sequence = 0;
  type = kMaxValue;
}

std::string KVEntry::DebugString() {
  std::stringstream ss;
  ss << "key:" << key.ToString() << " "
     << "value:" << value.ToString() << " "
     << "sequence:" << sequence << " "
     << "type:" << GetValueTypeName(type);
  return ss.str();
}

ValueType WriteTypeToValueType(WriteType type) {
  switch (type) {
    case kPutRecord:
      return kTypeValue;
      break;
    case kDeleteRecord:
      return kTypeDeletion;
      break;
    case kSingleDeleteRecord:
      return kTypeSingleDeletion;
      break;
    case kDeleteRangeRecord:
      return kTypeRangeDeletion;
      break;
    case kMergeRecord:
      return kTypeMerge;
      break;
    default:
      assert(false);
      return kMaxValue;
  }
}

WBWIInternalIterator::WBWIInternalIterator(
    uint32_t column_family_id, WriteBatchEntrySkipList* skip_list,
    const ReadableWriteBatch* write_batch,
    WriteBatchEntryComparator* comparator, const Slice* iterate_lower_bound,
    const Slice* iterate_upper_bound)
    : column_family_id_(column_family_id),
      skip_list_iter_(skip_list),
      current_key_oldest_version_skip_list_iter_{skip_list},
      current_key_latest_version_skip_list_iter_{skip_list},
      write_batch_(write_batch),
      comparator_(comparator),
      iterate_lower_bound_(iterate_lower_bound),
      iterate_upper_bound_(iterate_upper_bound) {}

WBWIInternalIterator::~WBWIInternalIterator() {}

bool WBWIInternalIterator::Valid() const {
  return !out_of_bound_ && ValidRegardlessOfBoundLimit();
}

void WBWIInternalIterator::SeekToFirst() {
  ResetEntry();

  WriteBatchIndexEntry search_entry =
      (iterate_lower_bound_ != nullptr)
          ? WriteBatchIndexEntry(
                iterate_lower_bound_ /* search_key */, column_family_id_,
                true /* is_forward_direction */, false /* is_seek_to_first */)
          : WriteBatchIndexEntry(nullptr /* search_key */, column_family_id_,
                                 true /* is_forward_direction */,
                                 true /* is_seek_to_first */);

  skip_list_iter_.Seek(&search_entry);

  if (ValidRegardlessOfBoundLimit()) {
    PrepareEntry();
    out_of_bound_ = TestOutOfBound();

    if (!out_of_bound_) {
      SeekToLatestVersionOfCurrentKey();
    }
  }
}

void WBWIInternalIterator::SeekToLast() { assert(false); }

void WBWIInternalIterator::Seek(const Slice&) { assert(false); }

void WBWIInternalIterator::SeekForPrev(const Slice&) { assert(false); }

void WBWIInternalIterator::Next() {
  ResetEntry();

  if (skip_list_iter_ == current_key_oldest_version_skip_list_iter_) {
    // all versions of this key visited, seek to next key
    skip_list_iter_ = current_key_latest_version_skip_list_iter_;
    skip_list_iter_.Next();

    if (ValidRegardlessOfBoundLimit()) {
      PrepareEntry();
      out_of_bound_ = TestOutOfBound();

      if (!out_of_bound_) {
        SeekToLatestVersionOfCurrentKey();
      }
    }
  } else {
    // to previous version of current key
    skip_list_iter_.Prev();
    PrepareEntry();
    assert(ValidRegardlessOfBoundLimit() && !TestOutOfBound());
  }
}

void WBWIInternalIterator::Prev() { assert(false); }

// the return KVEntry is only valid until the next mutation of
// WriteBatchWithIndex
KVEntry WBWIInternalIterator::Entry() const { return entry_; }

Slice WBWIInternalIterator::key() const { return entry_.key; }

Status WBWIInternalIterator::status() const {
  // this is in-memory data structure, so the only way status can be non-ok is
  // through memory corruption
  return Status::OK();
}

void WBWIInternalIterator::PrepareEntry() {
  ResetEntry();

  WriteType type;
  Slice blob, xid;
  const WriteBatchIndexEntry* iter_entry = skip_list_iter_.key();
  // this is guaranteed with Valid()
  assert(iter_entry != nullptr &&
         iter_entry->column_family == column_family_id_);

  auto s = write_batch_->GetEntryFromDataOffset(
      iter_entry->offset, &type, &entry_.key, &entry_.value, &blob, &xid);
  assert(s.ok());
  assert(type == kPutRecord || type == kDeleteRecord ||
         type == kSingleDeleteRecord || type == kDeleteRangeRecord ||
         type == kMergeRecord);
  entry_.type = WriteTypeToValueType(type);
  entry_.sequence = kMaxSequenceNumber;

  // Make sure entry.key does not include user-defined timestamp.
  const Comparator* const ucmp = comparator_->GetComparator(column_family_id_);
  size_t ts_sz = ucmp->timestamp_size();
  if (ts_sz > 0) {
    entry_.key = StripTimestampFromUserKey(entry_.key, ts_sz);
  }
}

void WBWIInternalIterator::ResetEntry() { entry_.Reset(); }

void WBWIInternalIterator::SeekToLatestVersionOfCurrentKey() {
  assert(Valid());

  Slice current_key = entry_.key;

  current_key_oldest_version_skip_list_iter_ = skip_list_iter_;
  do {
    current_key_latest_version_skip_list_iter_ = skip_list_iter_;
    skip_list_iter_.Next();
    if (!Valid()) {
      break;
    }
    PrepareEntry();
  } while (
      comparator_->CompareKey(column_family_id_, entry_.key, current_key) == 0);
  skip_list_iter_ = current_key_latest_version_skip_list_iter_;

  assert(Valid());
  PrepareEntry();
}

bool WBWIInternalIterator::TestOutOfBound() const {
  const Slice& curKey = key();
  return AtOrAfterUpperBound(&curKey) || BeforeLowerBound(&curKey);
}

bool WBWIInternalIterator::ValidRegardlessOfBoundLimit() const {
  if (!skip_list_iter_.Valid()) {
    return false;
  }
  const WriteBatchIndexEntry* iter_entry = skip_list_iter_.key();
  return iter_entry != nullptr &&
         iter_entry->column_family == column_family_id_;
}

bool WBWIInternalIterator::AtOrAfterUpperBound(const Slice* key) const {
  if (iterate_upper_bound_ == nullptr) {
    return false;
  }

  return comparator_->GetComparator(column_family_id_)
             ->CompareWithoutTimestamp(*key, /*a_has_ts=*/false,
                                       *iterate_upper_bound_,
                                       /*b_has_ts=*/false) >= 0;
}

bool WBWIInternalIterator::BeforeLowerBound(const Slice* key) const {
  if (iterate_lower_bound_ == nullptr) {
    return false;
  }

  return comparator_->GetComparator(column_family_id_)
             ->CompareWithoutTimestamp(*key, /*a_has_ts=*/false,
                                       *iterate_lower_bound_,
                                       /*b_has_ts=*/false) < 0;
}

ColumnFamilyInternalIterator::ColumnFamilyInternalIterator(
    DBImpl* db, ColumnFamilyHandle* cfh, const ReadOptions* read_options)
    : icmp_(db->GetOptions(cfh).comparator),
      iterate_lower_bound_(read_options->iterate_lower_bound),
      iterate_upper_bound_(read_options->iterate_upper_bound) {
  iter_ =
      db->NewInternalIterator(*read_options, &arena_, kMaxSequenceNumber, cfh);
}

ColumnFamilyInternalIterator::~ColumnFamilyInternalIterator() {
  if (iter_ != nullptr) {
    iter_->~InternalIterator();
    iter_ = nullptr;
  }
}

bool ColumnFamilyInternalIterator::Valid() const {
  return !out_of_bound_ && ValidRegardlessOfBoundLimit();
}

void ColumnFamilyInternalIterator::SeekToFirst() {
  ResetEntry();

  if (iterate_lower_bound_) {
    InternalKey ikey;
    ikey.SetMinPossibleForUserKey(*iterate_lower_bound_);
    iter_->Seek(ikey.Encode());
  } else {
    iter_->SeekToFirst();
  }

  if (ValidRegardlessOfBoundLimit()) {
    PrepareEntry();
    out_of_bound_ = TestOutOfBound();
  }
}

void ColumnFamilyInternalIterator::SeekToLast() { assert(false); }

void ColumnFamilyInternalIterator::Seek(const Slice&) { assert(false); }

void ColumnFamilyInternalIterator::SeekForPrev(const Slice&) {
  assert(false);
}

void ColumnFamilyInternalIterator::Next() {
  ResetEntry();

  iter_->Next();
  if (ValidRegardlessOfBoundLimit()) {
    PrepareEntry();
    out_of_bound_ = TestOutOfBound();
  }
}

void ColumnFamilyInternalIterator::Prev() { assert(false); }

// the return KVEntry is only valid until the Next()
KVEntry ColumnFamilyInternalIterator::Entry() const { return entry_; }

Slice ColumnFamilyInternalIterator::key() const { return entry_.key; }

Status ColumnFamilyInternalIterator::status() const {
  if (iter_) {
    return iter_->status();
  }

  return Status::NotSupported("iterator is null");
}

void ColumnFamilyInternalIterator::PrepareEntry() {
  ParsedInternalKey ikey;
  Status pik_status = ParseInternalKey(iter_->key(), &ikey, true);
  assert(pik_status.ok());

  entry_.key = ikey.user_key;
  entry_.value = iter_->value();
  entry_.sequence = ikey.sequence;
  entry_.type = ikey.type;

  // Make sure entry.key does not include user-defined timestamp.
  size_t ts_sz = icmp_.user_comparator()->timestamp_size();
  if (ts_sz > 0) {
    entry_.key = StripTimestampFromUserKey(entry_.key, ts_sz);
  }
}

void ColumnFamilyInternalIterator::ResetEntry() { entry_.Reset(); }

bool ColumnFamilyInternalIterator::TestOutOfBound() const {
  const Slice& curKey = key();
  return AtOrAfterUpperBound(&curKey) || BeforeLowerBound(&curKey);
}

bool ColumnFamilyInternalIterator::ValidRegardlessOfBoundLimit() const {
  return iter_ && iter_->Valid();
}

bool ColumnFamilyInternalIterator::AtOrAfterUpperBound(const Slice* key) const {
  if (iterate_upper_bound_ == nullptr) {
    return false;
  }

  return icmp_.user_comparator()->Compare(*key, *iterate_upper_bound_) >= 0;
}

bool ColumnFamilyInternalIterator::BeforeLowerBound(const Slice* key) const {
  if (iterate_lower_bound_ == nullptr) {
    return false;
  }

  return icmp_.user_comparator()->Compare(*key, *iterate_lower_bound_) < 0;
}

BaseDeltaInternalIterator::BaseDeltaInternalIterator(
    BaseInternalIterator* base_iterator, BaseInternalIterator* delta_iterator,
    const Comparator* comparator)
    : current_at_base_(true),
      status_(Status::OK()),
      base_iterator_(base_iterator),
      delta_iterator_(delta_iterator),
      comparator_(comparator) {
  assert(base_iterator_);
  assert(delta_iterator_);
  assert(comparator_);
}

BaseDeltaInternalIterator::~BaseDeltaInternalIterator() {}

bool BaseDeltaInternalIterator::Valid() const {
  return status_.ok() ? (current_at_base_ ? BaseValid() : DeltaValid()) : false;
}

void BaseDeltaInternalIterator::SeekToFirst() {
  ResetEntry();

  base_iterator_->SeekToFirst();
  delta_iterator_->SeekToFirst();
  UpdateCurrent();
}

void BaseDeltaInternalIterator::SeekToLast() { assert(false); };

void BaseDeltaInternalIterator::Seek(const Slice&) { assert(false); };

void BaseDeltaInternalIterator::SeekForPrev(const Slice&) { assert(false); }

void BaseDeltaInternalIterator::Next() {
  ResetEntry();

  if (!Valid()) {
    status_ = Status::NotSupported("Next() on invalid iterator");
    return;
  }

  Advance();
}

void BaseDeltaInternalIterator::Prev() { assert(false); }

KVEntry BaseDeltaInternalIterator::Entry() const { return entry_; }

Slice BaseDeltaInternalIterator::key() const { return entry_.key; }

Status BaseDeltaInternalIterator::status() const {
  if (!status_.ok()) {
    return status_;
  }
  if (!base_iterator_->status().ok()) {
    return base_iterator_->status();
  }
  return delta_iterator_->status();
}

void BaseDeltaInternalIterator::Invalidate(Status s) {
  status_ = s;
  ResetEntry();
}

void BaseDeltaInternalIterator::PrepareEntryFromBase() {
  assert(current_at_base_);
  assert(BaseValid());

  entry_ = base_iterator_->Entry();
}

void BaseDeltaInternalIterator::PrepareEntryFromDelta() {
  assert(!current_at_base_);
  assert(DeltaValid());

  entry_ = delta_iterator_->Entry();
}

void BaseDeltaInternalIterator::ResetEntry() { entry_.Reset(); }

void BaseDeltaInternalIterator::AssertInvariants() {
#ifndef NDEBUG
  bool not_ok = false;
  if (!base_iterator_->status().ok()) {
    assert(!base_iterator_->Valid());
    not_ok = true;
  }
  if (!delta_iterator_->status().ok()) {
    assert(!delta_iterator_->Valid());
    not_ok = true;
  }
  if (not_ok) {
    assert(!Valid());
    assert(!status().ok());
    return;
  }

  if (!Valid()) {
    return;
  }
  if (!BaseValid()) {
    assert(!current_at_base_ && delta_iterator_->Valid());
    return;
  }
  if (!DeltaValid()) {
    assert(current_at_base_ && base_iterator_->Valid());
    return;
  }
  int compare = comparator_->CompareWithoutTimestamp(
      delta_iterator_->key(), /*a_has_ts=*/false, base_iterator_->key(),
      /*b_has_ts=*/false);
  // !current_at_base -> compare <= 0
  // current_at_base -> compare > 0
  assert((!current_at_base_ && compare <= 0) ||
         ((current_at_base_ && compare > 0)));
#endif
}

void BaseDeltaInternalIterator::Advance() {
  if (current_at_base_) {
    assert(BaseValid());
    AdvanceBase();
  } else {
    assert(DeltaValid());
    AdvanceDelta();
  }
  UpdateCurrent();
}

void BaseDeltaInternalIterator::AdvanceDelta() { delta_iterator_->Next(); }

void BaseDeltaInternalIterator::AdvanceBase() { base_iterator_->Next(); }

bool BaseDeltaInternalIterator::BaseValid() const {
  return base_iterator_->Valid();
}

bool BaseDeltaInternalIterator::DeltaValid() const {
  return delta_iterator_->Valid();
}

void BaseDeltaInternalIterator::UpdateCurrent() {
// Suppress false positive clang analyzer warnings.
#ifndef __clang_analyzer__
  Slice delta_key;
  if (DeltaValid()) {
    assert(delta_iterator_->status().ok());
    delta_key = delta_iterator_->key();
  } else if (!delta_iterator_->status().ok()) {
    // Expose the error status and stop.
    current_at_base_ = false;
    return;
  }

  if (!BaseValid()) {
    if (!base_iterator_->status().ok()) {
      // Expose the error status and stop.
      current_at_base_ = true;
      return;
    }

    // Base has finished.
    if (!DeltaValid()) {
      // Finished
      return;
    }
    current_at_base_ = false;
    PrepareEntryFromDelta();
  } else if (!DeltaValid()) {
    // Delta has finished.
    current_at_base_ = true;
    PrepareEntryFromBase();
  } else {
    int compare = comparator_->CompareWithoutTimestamp(
        delta_key, /*a_has_ts=*/false, base_iterator_->key(),
        /*b_has_ts=*/false);
    if (compare <= 0) {  // delta lesser or equal
      current_at_base_ = false;
      PrepareEntryFromDelta();
    } else {
      current_at_base_ = true;
      PrepareEntryFromBase();
    }
  }

  AssertInvariants();
#endif  // __clang_analyzer__
}

}  // namespace ROCKSDB_NAMESPACE
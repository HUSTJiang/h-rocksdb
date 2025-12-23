#pragma once

#include "db/db_impl/db_impl.h"
#include "utilities/write_batch_with_index/write_batch_with_index_internal.h"

namespace ROCKSDB_NAMESPACE {

struct KVEntry {
  Slice key;
  Slice value;
  SequenceNumber sequence;
  ValueType type;

  KVEntry();
  void Reset();
  std::string DebugString();
};

class BaseInternalIterator : public Cleanable {
 public:
  BaseInternalIterator() {}
  // No copying allowed
  BaseInternalIterator(const BaseInternalIterator&) = delete;
  void operator=(const BaseInternalIterator&) = delete;

  virtual ~BaseInternalIterator() {}

  // An iterator is either positioned at a key/value pair, or
  // not valid.  This method returns true iff the iterator is valid.
  // Always returns false if !status().ok().
  virtual bool Valid() const = 0;

  // Position at the first key in the source.  The iterator is Valid()
  // after this call iff the source is not empty.
  virtual void SeekToFirst() = 0;

  // Position at the last key in the source.  The iterator is
  // Valid() after this call iff the source is not empty.
  virtual void SeekToLast() = 0;

  // Position at the first key in the source that at or past target.
  // The iterator is Valid() after this call iff the source contains
  // an entry that comes at or past target.
  // All Seek*() methods clear any error status() that the iterator had prior to
  // the call; after the seek, status() indicates only the error (if any) that
  // happened during the seek, not any past errors.
  // Target does not contain timestamp.
  virtual void Seek(const Slice& target) = 0;

  // Position at the last key in the source that at or before target.
  // The iterator is Valid() after this call iff the source contains
  // an entry that comes at or before target.
  // Target does not contain timestamp.
  virtual void SeekForPrev(const Slice& target) = 0;

  // Moves to the next entry in the source.  After this call, Valid() is
  // true iff the iterator was not positioned at the last entry in the source.
  // REQUIRES: Valid()
  virtual void Next() = 0;

  // Moves to the previous entry in the source.  After this call, Valid() is
  // true iff the iterator was not positioned at the first entry in source.
  // REQUIRES: Valid()
  virtual void Prev() = 0;

  // Return the kv entry for the current entry.  The underlying storage for
  // the returned slice is valid only until the next modification of the
  // iterator (i.e. the next SeekToFirst/SeekToLast/Seek/SeekForPrev/Next/Prev
  // operation).
  // REQUIRES: Valid()
  virtual KVEntry Entry() const = 0;

  // Return the key for the current entry.  The underlying storage for
  // the returned slice is valid only until the next modification of the
  // iterator (i.e. the next SeekToFirst/SeekToLast/Seek/SeekForPrev/Next/Prev
  // operation).
  // REQUIRES: Valid()
  virtual Slice key() const = 0;

  // If an error has occurred, return it.  Else return an ok status.
  // If non-blocking IO is requested and this operation cannot be
  // satisfied without doing some IO, then this returns Status::Incomplete().
  virtual Status status() const = 0;
};

ValueType WriteTypeToValueType(WriteType type);

// Iterate all keys in write batch with index
// Order by:
//      1. key order in ascending order
//      2. for same key, in descending order of write order
// Example:
//      in writebatch: k2-v1, k3-v1, k1-v1, k1-v2, k3-v2
//      in writebatchwithindex: k1-v1, k1-v2, k2-v1, k3-v1, k3-v2,
//      iterator output: k1-v2, k1-v1, k2-v2, k3-v2, k3-v1
class WBWIInternalIterator : public BaseInternalIterator {
 public:
  WBWIInternalIterator(uint32_t column_family_id,
                       WriteBatchEntrySkipList* skip_list,
                       const ReadableWriteBatch* write_batch,
                       WriteBatchEntryComparator* comparator,
                       const Slice* iterate_lower_bound = nullptr,
                       const Slice* iterate_upper_bound = nullptr);

  ~WBWIInternalIterator() override;

  bool Valid() const override;

  void SeekToFirst() override;

  void SeekToLast() override;

  void Seek(const Slice& key) override;

  void SeekForPrev(const Slice& key) override;

  void Next() override;

  void Prev() override;

  // the return KVEntry/key is only valid until the next mutation of
  // WriteBatchWithIndex
  KVEntry Entry() const override;
  Slice key() const override;

  Status status() const override;

 private:
  void PrepareEntry();
  void ResetEntry();

  void SeekToLatestVersionOfCurrentKey();

  bool TestOutOfBound() const;
  bool ValidRegardlessOfBoundLimit() const;
  bool AtOrAfterUpperBound(const Slice* key) const;
  bool BeforeLowerBound(const Slice* key) const;

 private:
  uint32_t column_family_id_;
  WriteBatchEntrySkipList::Iterator skip_list_iter_;
  WriteBatchEntrySkipList::Iterator current_key_oldest_version_skip_list_iter_;
  WriteBatchEntrySkipList::Iterator current_key_latest_version_skip_list_iter_;
  const ReadableWriteBatch* write_batch_{nullptr};
  WriteBatchEntryComparator* comparator_{nullptr};
  const Slice* iterate_lower_bound_{nullptr};
  const Slice* iterate_upper_bound_{nullptr};
  bool out_of_bound_{false};
  KVEntry entry_;
};

// Iterate all keys in column famnily (except keys in writebatch)
// Order by:
//      1. key order in ascending order
//      2. for same key, in descending order of sequence number
class ColumnFamilyInternalIterator : public BaseInternalIterator {
 public:
  ColumnFamilyInternalIterator(DBImpl* db, ColumnFamilyHandle* cfh,
                               const ReadOptions* read_options);

  ~ColumnFamilyInternalIterator();

  bool Valid() const override;

  void SeekToFirst() override;

  void SeekToLast() override;

  void Seek(const Slice& key) override;

  void SeekForPrev(const Slice& key) override;

  void Next() override;

  void Prev() override;

  // the return KVEntry/key is only valid until the Next()
  KVEntry Entry() const override;
  Slice key() const override;

  Status status() const override;

 private:
  void PrepareEntry();
  void ResetEntry();

  bool TestOutOfBound() const;
  bool ValidRegardlessOfBoundLimit() const;
  bool AtOrAfterUpperBound(const Slice* key) const;
  bool BeforeLowerBound(const Slice* key) const;

 private:
  InternalIterator* iter_{nullptr};
  InternalKeyComparator icmp_;
  const Slice* iterate_lower_bound_{nullptr};
  const Slice* iterate_upper_bound_{nullptr};
  Arena arena_;
  bool out_of_bound_{false};
  KVEntry entry_;
};

class BaseDeltaInternalIterator : public BaseInternalIterator {
 public:
  BaseDeltaInternalIterator(BaseInternalIterator* base_iterator,
                            BaseInternalIterator* delta_iterator,
                            const Comparator* comparator);

  ~BaseDeltaInternalIterator() override;

  bool Valid() const override;

  void SeekToFirst() override;

  void SeekToLast() override;

  void Seek(const Slice& key) override;

  void SeekForPrev(const Slice& key) override;

  void Next() override;

  void Prev() override;

  // the return KVEntry/key is only valid until the Next()
  KVEntry Entry() const override;
  Slice key() const override;

  Status status() const override;

  void Invalidate(Status s);

 private:
  void PrepareEntryFromBase();
  void PrepareEntryFromDelta();
  void ResetEntry();

  void AssertInvariants();

  void Advance();
  void AdvanceDelta();
  void AdvanceBase();
  bool BaseValid() const;
  bool DeltaValid() const;

  void UpdateCurrent();

 private:
  bool current_at_base_;
  mutable Status status_;
  std::unique_ptr<BaseInternalIterator> base_iterator_;
  std::unique_ptr<BaseInternalIterator> delta_iterator_;
  const Comparator* comparator_{nullptr};  // not owned
  KVEntry entry_;
};

}  // namespace ROCKSDB_NAMESPACE
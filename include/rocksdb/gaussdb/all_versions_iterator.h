#pragma once

#include <cstdint>

#include "rocksdb/slice.h"
#include "rocksdb/status.h"
#include "rocksdb/rocksdb_namespace.h"

namespace ROCKSDB_NAMESPACE {

enum class SequenceType : uint8_t {
    CSN,
    XID,
    UNKNOWN,
};

struct VersionEntry {
    Slice key;
    Slice value;
    uint64_t xmin;
    SequenceType xmin_type;
    uint64_t xmax;
    SequenceType xmax_type;

    std::string DebugString();
};

class AllVersionsIterator : public Cleanable {
 public:
  AllVersionsIterator() {}
  // No copying allowed
  AllVersionsIterator(const AllVersionsIterator&) = delete;
  void operator=(const AllVersionsIterator&) = delete;

  virtual ~AllVersionsIterator() {}

  // An iterator is either positioned at a key/value pair, or
  // not valid.  This method returns true iff the iterator is valid.
  // Always returns false if !status().ok().
  virtual bool Valid() const = 0;

  // Position at the first key in the source.  The iterator is Valid()
  // after this call iff the source is not empty.
  virtual void SeekToFirst() = 0;

  // Moves to the next entry in the source.  After this call, Valid() is
  // true if the iterator was not positioned at the last entry in the source.
  // REQUIRES: Valid()
  virtual void Next() = 0;

  // Return the version entry for the current entry. The underlying storage for
  // the returned slice is valid only until the next modification of the
  // iterator (i.e. the next SeekToFirst/Next operation).
  // REQUIRES: Valid()
  virtual VersionEntry Entry() const = 0;

  // If an error has occurred, return it.  Else return an ok status.
  // If non-blocking IO is requested and this operation cannot be
  // satisfied without doing some IO, then this returns Status::Incomplete().
  virtual Status status() const = 0;
};

} // ROCKSDB_NAMESPACE

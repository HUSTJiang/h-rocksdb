#pragma once

#include "rocksdb/rocksdb_namespace.h"
#include "rocksdb/types.h"

namespace ROCKSDB_NAMESPACE {

class GetOldestSnapshotCallback {
 public:
  virtual ~GetOldestSnapshotCallback() {}

  virtual SequenceNumber GetOldestSnapshotSeqno() = 0;
};

}  // namespace ROCKSDB_NAMESPACE
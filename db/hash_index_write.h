// Copyright (c) 2026-present, Huawei Technologies Co., Ltd. All rights reserved.
// Use of this source code is governed by a Apache 2.0-style license that can
// be found in the COPYING file.

#pragma once

#include <condition_variable>
#include <cstdint>
#include <memory>
#include <mutex>

#include "rocksdb/status.h"

namespace ROCKSDB_NAMESPACE {

class ColumnFamilyData;
class DBImpl;
class WriteBatch;

class HashIndexWriteGate {
 public:
  enum class Mode : uint8_t {
    kShared,
    kExclusive,
  };

  Status Lock(DBImpl* db, Mode mode);
  void Unlock(DBImpl* db, Mode mode);

 private:
  std::mutex mutex_;
  std::condition_variable cv_;
  uint64_t active_readers_ = 0;
  uint64_t waiting_writers_ = 0;
  bool writer_active_ = false;
};

// Kept alive through transaction bookkeeping and the final WriteThread call.
class HashIndexWriteContext {
 public:
  ~HashIndexWriteContext();

  HashIndexWriteContext(const HashIndexWriteContext&) = delete;
  HashIndexWriteContext& operator=(const HashIndexWriteContext&) = delete;

  WriteBatch* batch() const { return batch_; }
  bool delete_range_expanded() const { return delete_range_expanded_; }
  bool requires_isolation() const {
    return gate_mode_ == HashIndexWriteGate::Mode::kExclusive;
  }

 private:
  friend class DBImpl;

  HashIndexWriteContext(DBImpl* db, ColumnFamilyData* cfd,
                        WriteBatch* batch, HashIndexWriteGate::Mode gate_mode);

  DBImpl* db_;
  ColumnFamilyData* cfd_;
  WriteBatch* batch_;
  std::unique_ptr<WriteBatch> rewritten_batch_;
  HashIndexWriteGate::Mode gate_mode_;
  bool delete_range_expanded_ = false;
};

}  // namespace ROCKSDB_NAMESPACE

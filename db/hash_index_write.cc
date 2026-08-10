// Copyright (c) 2026-present, Huawei Technologies Co., Ltd. All rights reserved.
// Use of this source code is governed by a Apache 2.0-style license that can
// be found in the COPYING file.

#include "db/hash_index_write.h"

#include <limits>
#include <map>
#include <set>
#include <string>
#include <utility>
#include <vector>

#include "db/db_impl/db_impl.h"
#include "db/hash_compaction_comparator.h"
#include "db/dbformat.h"
#include "db/hash_compaction_util.h"
#include "db/write_batch_internal.h"
#include "memory/arena.h"
#include "rocksdb/comparator.h"
#include "rocksdb/write_batch.h"
#include "table/scoped_arena_iterator.h"
#include "test_util/sync_point.h"
#include "util/hash_key_adapter.h"

namespace ROCKSDB_NAMESPACE {

namespace {

thread_local DBImpl* hash_index_write_owner = nullptr;

bool IsPointRecord(char tag) {
  switch (tag) {
    case kTypeColumnFamilyValue:
    case kTypeValue:
    case kTypeColumnFamilyDeletion:
    case kTypeDeletion:
    case kTypeColumnFamilySingleDeletion:
    case kTypeSingleDeletion:
    case kTypeColumnFamilyMerge:
    case kTypeMerge:
    case kTypeColumnFamilyBlobIndex:
    case kTypeBlobIndex:
    case kTypeColumnFamilyWideColumnEntity:
    case kTypeWideColumnEntity:
      return true;
    default:
      return false;
  }
}

bool IsRangeRecord(char tag) {
  return tag == kTypeColumnFamilyRangeDeletion || tag == kTypeRangeDeletion;
}

bool IsSingleDeleteRecord(char tag) {
  return tag == kTypeColumnFamilySingleDeletion || tag == kTypeSingleDeletion;
}

bool IsCountedRecord(char tag) {
  return IsPointRecord(tag) || IsRangeRecord(tag);
}

bool AddsCandidate(char tag) {
  switch (tag) {
    case kTypeColumnFamilyValue:
    case kTypeValue:
    case kTypeColumnFamilyMerge:
    case kTypeMerge:
    case kTypeColumnFamilyBlobIndex:
    case kTypeBlobIndex:
    case kTypeColumnFamilyWideColumnEntity:
    case kTypeWideColumnEntity:
      return true;
    default:
      return false;
  }
}

bool RemovesCandidate(char tag) {
  switch (tag) {
    case kTypeColumnFamilyDeletion:
    case kTypeDeletion:
    case kTypeColumnFamilySingleDeletion:
    case kTypeSingleDeletion:
      return true;
    default:
      return false;
  }
}

struct BatchRecord {
  char tag;
  uint32_t column_family;
};

Status ParseBatchRecords(const WriteBatch* batch,
                         std::vector<BatchRecord>* records) {
  if (batch == nullptr || records == nullptr) {
    return Status::InvalidArgument("null hash index batch input");
  }
  const Slice contents = WriteBatchInternal::Contents(batch);
  if (contents.size() < WriteBatchInternal::kHeader) {
    return Status::Corruption("malformed WriteBatch (too small)");
  }

  Slice input(contents.data() + WriteBatchInternal::kHeader,
              contents.size() - WriteBatchInternal::kHeader);
  uint64_t counted_records = 0;
  while (!input.empty()) {
    Slice key;
    Slice value;
    Slice blob;
    Slice xid;
    CommitSequenceNumber csn = 0;
    std::map<SequenceNumber, size_t> unprepared_sequences;
    char tag = 0;
    uint32_t column_family = 0;
    Status s = ReadRecordFromWriteBatch(
        &input, &tag, &column_family, &key, &value, &blob, &xid, &csn,
        &unprepared_sequences);
    if (!s.ok()) {
      return s;
    }
    records->push_back({tag, column_family});
    if (IsCountedRecord(tag)) {
      ++counted_records;
    }
  }
  if (counted_records != WriteBatchInternal::Count(batch)) {
    return Status::Corruption("WriteBatch has wrong count");
  }
  return Status::OK();
}

Status BatchContainsColumnFamilyRecords(const WriteBatch* batch,
                                        uint32_t target_column_family,
                                        bool* contains) {
  if (batch == nullptr || contains == nullptr) {
    return Status::InvalidArgument("null hash index point batch input");
  }
  *contains = false;
  const Slice contents = WriteBatchInternal::Contents(batch);
  if (contents.size() < WriteBatchInternal::kHeader) {
    return Status::Corruption("malformed WriteBatch (too small)");
  }

  Slice input(contents.data() + WriteBatchInternal::kHeader,
              contents.size() - WriteBatchInternal::kHeader);
  uint64_t counted_records = 0;
  while (!input.empty()) {
    Slice key;
    Slice value;
    Slice blob;
    Slice xid;
    CommitSequenceNumber csn = 0;
    std::map<SequenceNumber, size_t> unprepared_sequences;
    char tag = 0;
    uint32_t column_family = 0;
    Status s = ReadRecordFromWriteBatch(
        &input, &tag, &column_family, &key, &value, &blob, &xid, &csn,
        &unprepared_sequences);
    if (!s.ok()) {
      return s;
    }
    if (IsCountedRecord(tag)) {
      ++counted_records;
      if (column_family == target_column_family) {
        *contains = true;
        // The caller only needs proof that the shared gate is required. The
        // normal WriteBatch insertion path remains responsible for validating
        // subsequent records, as it was before hash gate classification.
        return Status::OK();
      }
    }
  }
  if (counted_records != WriteBatchInternal::Count(batch)) {
    return Status::Corruption("WriteBatch has wrong count");
  }
  return Status::OK();
}

struct LogicalKeyLess {
  explicit LogicalKeyLess(const Comparator* comparator_arg)
      : comparator(comparator_arg) {}

  bool operator()(const std::string& lhs, const std::string& rhs) const {
    return CompareHashIndexKeyIdentityWithoutTimestamp(
               comparator, lhs, /*a_has_ts=*/false, rhs,
               /*b_has_ts=*/false) < 0;
  }

  const Comparator* comparator;
};

int CompareLogical(const Comparator* comparator, const Slice& lhs,
                   const Slice& rhs) {
  return comparator->CompareWithoutTimestamp(
      lhs, /*a_has_ts=*/false, rhs, /*b_has_ts=*/false);
}

}  // namespace

Status HashIndexWriteGate::Lock(DBImpl* db, Mode mode) {
  if (hash_index_write_owner != nullptr || IsWriteCallbackExecutingOn(db)) {
    return Status::Busy("reentrant hash index write is not allowed");
  }

  if (mode == Mode::kShared) {
    // Enter optimistically without taking the gate mutex. A DeleteRange
    // writer publishes waiting_writers_ before waiting for readers, so a
    // point writer that races with it either remains counted and is waited on,
    // or observes the pending writer and takes the slow path below.
    active_readers_.fetch_add(1, std::memory_order_seq_cst);
    if (!writer_active_.load(std::memory_order_seq_cst) &&
        waiting_writers_.load(std::memory_order_seq_cst) == 0) {
      hash_index_write_owner = db;
      return Status::OK();
    }
    active_readers_.fetch_sub(1, std::memory_order_seq_cst);
    cv_.notify_all();
  }

  std::unique_lock<std::mutex> lock(mutex_);
  if (mode == Mode::kExclusive) {
    waiting_writers_.fetch_add(1, std::memory_order_seq_cst);
    cv_.wait(lock, [this] {
      return !writer_active_.load(std::memory_order_seq_cst) &&
             active_readers_.load(std::memory_order_seq_cst) == 0;
    });
    // Publish the active writer before clearing the queued-writer flag. A
    // lock-free shared entrant must observe at least one of these conditions;
    // reversing the stores leaves a window where it can enter concurrently
    // with the exclusive DeleteRange rewrite.
    writer_active_.store(true, std::memory_order_seq_cst);
    waiting_writers_.fetch_sub(1, std::memory_order_seq_cst);
  } else {
    // Prefer queued DeleteRange rewrites so no new point writes can overtake
    // the physical key scan that defines a rewritten batch's delete set.
    cv_.wait(lock,
             [this] {
               return !writer_active_.load(std::memory_order_seq_cst) &&
                      waiting_writers_.load(std::memory_order_seq_cst) == 0;
             });
    active_readers_.fetch_add(1, std::memory_order_acquire);
  }
  hash_index_write_owner = db;
  return Status::OK();
}

void HashIndexWriteGate::Unlock(DBImpl* db, Mode mode) {
  assert(hash_index_write_owner == db);
  hash_index_write_owner = nullptr;
  if (mode == Mode::kShared) {
    const uint64_t previous =
        active_readers_.fetch_sub(1, std::memory_order_seq_cst);
    assert(previous > 0);
    if (previous == 1 &&
        waiting_writers_.load(std::memory_order_seq_cst) != 0) {
      // Synchronize with the writer's predicate check so the transition to
      // zero cannot be notified between that check and cv_.wait().
      std::lock_guard<std::mutex> lock(mutex_);
      cv_.notify_all();
    }
    return;
  }

  {
    std::lock_guard<std::mutex> lock(mutex_);
    assert(writer_active_.load(std::memory_order_relaxed));
    writer_active_.store(false, std::memory_order_seq_cst);
  }
  cv_.notify_all();
}

HashIndexWriteContext::HashIndexWriteContext(DBImpl* db,
                                             ColumnFamilyData* cfd,
                                             WriteBatch* batch,
                                             HashIndexWriteGate::Mode gate_mode)
    : db_(db), cfd_(cfd), batch_(batch), gate_mode_(gate_mode) {}

HashIndexWriteContext::~HashIndexWriteContext() {
  if (db_ != nullptr) {
    db_->ReleaseHashIndexWriteContext(this);
  }
}

Status WriteBatchInternal::RewriteHashIndexDeletes(
    const WriteBatch* source, uint32_t hash_index_cf_id,
    const Comparator* logical_comparator,
    const std::vector<std::string>& existing_keys,
    std::unique_ptr<WriteBatch>* rewritten) {
  if (source == nullptr || logical_comparator == nullptr ||
      rewritten == nullptr) {
    return Status::InvalidArgument("null hash DeleteRange rewrite input");
  }

  Status s = source->VerifyChecksum();
  if (!s.ok()) {
    return s;
  }

  auto output = std::make_unique<WriteBatch>(
      source->rep_.size(), source->max_bytes_, /*protection_bytes_per_key=*/0,
      source->default_cf_ts_sz_);
  SetSequence(output.get(), Sequence(source));
  output->is_latest_persistent_state_ = source->is_latest_persistent_state_;
  output->needs_in_place_update_ts_ = source->needs_in_place_update_ts_;
  output->has_key_with_ts_ = source->has_key_with_ts_;

  std::set<std::string, LogicalKeyLess> candidates{
      LogicalKeyLess(logical_comparator)};
  candidates.insert(existing_keys.begin(), existing_keys.end());

  const SavePoint& source_wal_end = source->wal_term_point_;
  const bool has_wal_end = !source_wal_end.is_cleared();
  if (has_wal_end &&
      (source_wal_end.size < kHeader ||
       source_wal_end.size > source->rep_.size())) {
    return Status::Corruption("invalid WriteBatch WAL termination point");
  }
  bool mapped_wal_end = false;
  SavePoint output_wal_end;
  if (has_wal_end && source_wal_end.size == kHeader) {
    output_wal_end = SavePoint(kHeader, 0, 1U /* ContentFlags::DEFERRED */);
    mapped_wal_end = true;
  }

  Slice input(source->rep_.data() + kHeader, source->rep_.size() - kHeader);
  uint64_t source_count = 0;
  uint64_t output_count = 0;
  while (!input.empty()) {
    const char* record_begin = input.data();
    const size_t source_offset =
        static_cast<size_t>(record_begin - source->rep_.data());
    Slice key;
    Slice value;
    Slice blob;
    Slice xid;
    CommitSequenceNumber csn = 0;
    std::map<SequenceNumber, size_t> unprepared_sequences;
    char tag = 0;
    uint32_t column_family = 0;
    s = ReadRecordFromWriteBatch(&input, &tag, &column_family, &key, &value,
                                 &blob, &xid, &csn,
                                 &unprepared_sequences);
    if (!s.ok()) {
      return s;
    }
    const size_t record_size =
        static_cast<size_t>(input.data() - record_begin);
    const size_t source_record_end = source_offset + record_size;
    if (IsCountedRecord(tag)) {
      ++source_count;
    }

    const bool hash_index_record = column_family == hash_index_cf_id;
    if (hash_index_record && IsRangeRecord(tag)) {
      const int range_order = CompareLogical(logical_comparator, key, value);
      if (range_order > 0) {
        return Status::InvalidArgument(
            "DeleteRange begin key sorts after end key");
      }
      if (range_order == 0) {
        // DeleteRange uses a half-open interval.  An empty interval is a
        // no-op in native RocksDB.  Do not preserve the record here: a hash
        // index cannot pass a range tombstone to WriteBatch::InsertInto(),
        // and retaining it would turn a valid empty delete into
        // NotSupported.
      } else {
        auto begin = candidates.lower_bound(key.ToString());
        while (begin != candidates.begin()) {
          auto previous = std::prev(begin);
          if (CompareLogical(logical_comparator, *previous, key) != 0) {
            break;
          }
          begin = previous;
        }

        std::vector<std::string> keys_to_delete;
        for (auto candidate = begin; candidate != candidates.end();
             ++candidate) {
          if (CompareLogical(logical_comparator, *candidate, value) >= 0) {
            break;
          }
          if (CompareLogical(logical_comparator, *candidate, key) >= 0) {
            keys_to_delete.push_back(*candidate);
          }
        }
        if (keys_to_delete.size() >
            std::numeric_limits<uint32_t>::max() - output_count) {
          return Status::InvalidArgument(
              "expanded hash DeleteRange has too many point deletes");
        }
        for (const auto& candidate : keys_to_delete) {
          s = Delete(output.get(), hash_index_cf_id, candidate);
          if (!s.ok()) {
            return s;
          }
          ++output_count;
          candidates.erase(candidate);
        }
      }
    } else if (hash_index_record && IsSingleDeleteRecord(tag)) {
      // SingleDelete is an optimization with a caller-side correctness
      // contract: it may only be used when it can cancel one matching Put.
      // Index maintenance can observe retries, duplicate logical keys, and
      // multi-version index records, so publish a normal tombstone instead.
      // This must happen before WAL insertion so recovery uses the same
      // deletion semantics as the original write.
      s = Delete(output.get(), hash_index_cf_id, key);
      if (!s.ok()) {
        return s;
      }
      ++output_count;
      candidates.erase(key.ToString());
    } else {
      if (record_size >
          std::numeric_limits<size_t>::max() - output->rep_.size()) {
        return Status::InvalidArgument("rewritten WriteBatch is too large");
      }
      if (output->max_bytes_ != 0 &&
          (output->rep_.size() > output->max_bytes_ ||
           record_size > output->max_bytes_ - output->rep_.size())) {
        return Status::MemoryLimit("rewritten WriteBatch exceeds max_bytes");
      }
      output->rep_.append(record_begin, record_size);
      if (IsCountedRecord(tag)) {
        if (output_count == std::numeric_limits<uint32_t>::max()) {
          return Status::InvalidArgument("rewritten WriteBatch count overflow");
        }
        ++output_count;
        SetCount(output.get(), static_cast<uint32_t>(output_count));
      }

      if (column_family == hash_index_cf_id) {
        if (AddsCandidate(tag)) {
          candidates.insert(key.ToString());
        } else if (RemovesCandidate(tag)) {
          candidates.erase(key.ToString());
        }
      }
    }

    if (has_wal_end && source_record_end == source_wal_end.size) {
      if (source_count != static_cast<uint64_t>(source_wal_end.count)) {
        return Status::Corruption(
            "WriteBatch WAL termination count is inconsistent");
      }
      if (output_count > static_cast<uint64_t>(std::numeric_limits<int>::max())) {
        return Status::InvalidArgument(
            "expanded WriteBatch WAL termination count overflow");
      }
      output_wal_end = SavePoint(
          output->rep_.size(), static_cast<int>(output_count),
          1U /* ContentFlags::DEFERRED */);
      mapped_wal_end = true;
    } else if (has_wal_end && source_offset < source_wal_end.size &&
               source_record_end > source_wal_end.size) {
      return Status::Corruption(
          "WriteBatch WAL termination point is not a record boundary");
    }
  }

  if (source_count != Count(source)) {
    return Status::Corruption("WriteBatch has wrong count");
  }
  if (has_wal_end && !mapped_wal_end) {
    return Status::Corruption(
        "WriteBatch WAL termination point is not a record boundary");
  }
  const SequenceNumber sequence = Sequence(source);
  if (sequence > kMaxSequenceNumber ||
      output_count > kMaxSequenceNumber - sequence) {
    return Status::InvalidArgument(
        "expanded hash DeleteRange sequence number overflow");
  }
  SetCount(output.get(), static_cast<uint32_t>(output_count));
  output->content_flags_.store(1U /* ContentFlags::DEFERRED */,
                               std::memory_order_relaxed);
  if (mapped_wal_end) {
    output->wal_term_point_ = output_wal_end;
  }

  const size_t protection_bytes = source->GetProtectionBytesPerKey();
  s = UpdateProtectionInfo(output.get(), protection_bytes);
  if (!s.ok()) {
    return s;
  }
  *rewritten = std::move(output);
  return Status::OK();
}

Status DBImpl::PrepareHashIndexWrite(
    WriteBatch* batch, std::unique_ptr<HashIndexWriteContext>* context,
    WriteBatch** prepared_batch) {
  if (batch == nullptr || context == nullptr || prepared_batch == nullptr) {
    return Status::InvalidArgument("null hash index write preparation input");
  }
  context->reset();
  *prepared_batch = batch;

  const uint32_t known_hash_index_cf_id =
      hash_index_cf_id_.load(std::memory_order_acquire);
  if (known_hash_index_cf_id == std::numeric_limits<uint32_t>::max()) {
    return Status::OK();
  }

  // Ordinary Put/Delete batches cannot need physical hash-key rewriting. They
  // participate in the shared gate only when they actually contain an index
  // CF record. Other CFs remain completely outside hash DeleteRange isolation.
  if (!batch->HasDeleteRange() && !batch->HasSingleDelete() &&
      !batch->HasBeginPrepare() && !batch->HasEndPrepare() &&
      !batch->HasCommit() && !batch->HasRollback()) {
    bool gate_locked = false;
    Status s = LockHashIndexPointWriteIfNeeded(batch, &gate_locked);
    if (!s.ok()) {
      return s;
    }
    if (!gate_locked) {
      return Status::OK();
    }
    const auto gate_mode = HashIndexWriteGate::Mode::kShared;
    *context = std::unique_ptr<HashIndexWriteContext>(
        new HashIndexWriteContext(this, nullptr, batch, gate_mode));
    return Status::OK();
  }

  std::vector<BatchRecord> records;
  Status s = ParseBatchRecords(batch, &records);
  if (!s.ok()) {
    return s;
  }

  bool has_hash_index_record = false;
  bool has_hash_index_range = false;
  bool has_hash_index_single_delete = false;
  for (const auto& record : records) {
    if (IsCountedRecord(record.tag) &&
        record.column_family == known_hash_index_cf_id) {
      has_hash_index_record = true;
      has_hash_index_range = has_hash_index_range || IsRangeRecord(record.tag);
      has_hash_index_single_delete =
          has_hash_index_single_delete || IsSingleDeleteRecord(record.tag);
    }
  }
  if (!has_hash_index_record) {
    return Status::OK();
  }

  const auto gate_mode = has_hash_index_range
                             ? HashIndexWriteGate::Mode::kExclusive
                             : HashIndexWriteGate::Mode::kShared;
  s = hash_index_write_gate_.Lock(this, gate_mode);
  if (!s.ok()) {
    return s;
  }

  if (!has_hash_index_range && !has_hash_index_single_delete) {
    *context = std::unique_ptr<HashIndexWriteContext>(
        new HashIndexWriteContext(this, nullptr, batch, gate_mode));
    return Status::OK();
  }

  ColumnFamilyData* hash_index_cfd = nullptr;
  {
    InstrumentedMutexLock lock(&mutex_);
    hash_index_cfd = versions_->GetColumnFamilySet()->GetColumnFamily(
        known_hash_index_cf_id);
    if (UsesHashCompaction(hash_index_cfd)) {
      hash_index_cfd->Ref();
    } else {
      hash_index_cfd = nullptr;
    }
  }
  if (hash_index_cfd == nullptr) {
    hash_index_write_gate_.Unlock(this, gate_mode);
    return Status::OK();
  }

  auto prepared = std::unique_ptr<HashIndexWriteContext>(
      new HashIndexWriteContext(this, hash_index_cfd, batch, gate_mode));
  if (has_hash_index_range || has_hash_index_single_delete) {
    std::vector<std::string> existing_keys;
    if (has_hash_index_range) {
      TEST_SYNC_POINT("DBImpl::PrepareHashIndexWrite:BeforeRangeScan");
      ReadOptions read_options;
      read_options.total_order_seek = true;
      read_options.fill_cache = false;
      read_options.ignore_range_deletions = true;

      SuperVersion* super_version =
          hash_index_cfd->GetReferencedSuperVersion(this);
      Arena arena;
      ScopedArenaIterator iterator(NewInternalIterator(
          read_options, hash_index_cfd, super_version, &arena,
          kMaxSequenceNumber, /*allow_unprepared_value=*/true));
      for (iterator->SeekToFirst(); iterator->Valid(); iterator->Next()) {
        ParsedInternalKey parsed;
        s = ParseInternalKey(iterator->key(), &parsed,
                             /*log_err_key=*/false);
        if (!s.ok()) {
          break;
        }
        if (!HashKeyAdapter::IsValidStoredUserKey(parsed.user_key)) {
          s = Status::Corruption(
              "hash index contains an internal key with an invalid hash prefix");
          break;
        }
        existing_keys.push_back(
            HashKeyAdapter::StripStoredUserKey(parsed.user_key).ToString());
      }
      if (s.ok()) {
        s = iterator->status();
      }
      TEST_SYNC_POINT("DBImpl::PrepareHashIndexWrite:AfterRangeScan");
    }
    if (s.ok()) {
      s = WriteBatchInternal::RewriteHashIndexDeletes(
          batch, hash_index_cfd->GetID(),
          hash_index_cfd->logical_user_comparator(), existing_keys,
          &prepared->rewritten_batch_);
    }
    if (!s.ok()) {
      return s;
    }
    prepared->batch_ = prepared->rewritten_batch_.get();
    prepared->delete_range_expanded_ = has_hash_index_range;
    *prepared_batch = prepared->batch_;
  }

  *context = std::move(prepared);
  return Status::OK();
}

Status DBImpl::LockHashIndexPointWriteIfNeeded(WriteBatch* batch,
                                               bool* locked) {
  if (batch == nullptr || locked == nullptr) {
    return Status::InvalidArgument("null hash index point write input");
  }
  *locked = false;
  const uint32_t known_hash_index_cf_id =
      hash_index_cf_id_.load(std::memory_order_acquire);
  if (known_hash_index_cf_id == std::numeric_limits<uint32_t>::max()) {
    return Status::OK();
  }

  bool contains_hash_index_record = false;
  Status s = BatchContainsColumnFamilyRecords(
      batch, known_hash_index_cf_id, &contains_hash_index_record);
  if (!s.ok() || !contains_hash_index_record) {
    return s;
  }
  s = hash_index_write_gate_.Lock(this, HashIndexWriteGate::Mode::kShared);
  if (s.ok()) {
    *locked = true;
  }
  return s;
}

void DBImpl::ReleaseHashIndexWriteContext(HashIndexWriteContext* context) {
  assert(context != nullptr);
  assert(context->db_ == this);
  ColumnFamilyData* cfd = context->cfd_;
  const HashIndexWriteGate::Mode gate_mode = context->gate_mode_;
  context->db_ = nullptr;
  context->cfd_ = nullptr;
  hash_index_write_gate_.Unlock(this, gate_mode);
  if (cfd != nullptr) {
    InstrumentedMutexLock lock(&mutex_);
    cfd->UnrefAndTryDelete();
  }
}

}  // namespace ROCKSDB_NAMESPACE

// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
// This source code is licensed under both the GPLv2 (found in the
// COPYING file in the root directory) and Apache 2.0 License
// (found in the LICENSE.Apache file in the root directory).

#include "tools/gdct_simulation_backup.h"

#include <algorithm>
#include <array>
#include <chrono>
#include <cstring>
#include <filesystem>
#include <limits>
#include <memory>
#include <new>
#include <set>
#include <system_error>
#include <utility>
#include <vector>

#include "rocksdb/comparator.h"
#include "rocksdb/db.h"
#include "rocksdb/env.h"
#include "rocksdb/iterator.h"
#include "rocksdb/wide_columns.h"
#include "util/coding.h"

namespace ROCKSDB_NAMESPACE {
namespace {

using Clock = std::chrono::steady_clock;

uint64_t ElapsedMicros(Clock::time_point start) {
  return static_cast<uint64_t>(
      std::chrono::duration_cast<std::chrono::microseconds>(Clock::now() -
                                                            start)
          .count());
}

class AccumulateTime {
 public:
  explicit AccumulateTime(uint64_t* elapsed)
      : elapsed_(elapsed), start_(Clock::now()) {}
  ~AccumulateTime() { *elapsed_ += ElapsedMicros(start_); }

 private:
  uint64_t* elapsed_;
  Clock::time_point start_;
};

// Fixed-size linked blocks avoid vector/string capacity growth exceeding the
// reference budget. The two CF buffers share one budget. Verification streams
// these bytes without constructing a second copy of the reference.
class ReferenceBuffer {
 private:
  struct Block {
    Block* next = nullptr;
    size_t used = 0;
    size_t capacity = 0;
    std::unique_ptr<char[]> data;
  };

 public:
  ReferenceBuffer() = default;
  ReferenceBuffer(const ReferenceBuffer&) = delete;
  ReferenceBuffer& operator=(const ReferenceBuffer&) = delete;
  ~ReferenceBuffer() {
    while (head_ != nullptr) {
      Block* next = head_->next;
      delete head_;
      head_ = next;
    }
  }

  Status AppendRecord(const Slice& key, const Slice& value,
                      uint64_t* remaining) {
    char lengths[16];
    EncodeFixed64(lengths, key.size());
    EncodeFixed64(lengths + 8, value.size());
    Status s = Append(Slice(lengths, sizeof(lengths)), remaining);
    if (s.ok()) s = Append(key, remaining);
    if (s.ok()) s = Append(value, remaining);
    return s;
  }

  class Cursor {
   public:
    explicit Cursor(const ReferenceBuffer& reference)
        : block_(reference.head_) {}

    bool Empty() const { return block_ == nullptr; }

    bool ReadLength(uint64_t* length) {
      char encoded[8];
      if (!Consume(sizeof(encoded), encoded, nullptr)) return false;
      *length = DecodeFixed64(encoded);
      return true;
    }

    bool Compare(const Slice& value) {
      return Consume(value.size(), nullptr, value.data());
    }

   private:
    bool Consume(size_t size, char* output, const char* expected) {
      while (size != 0) {
        if (block_ == nullptr) return false;
        const size_t count = std::min(size, block_->used - offset_);
        if (output != nullptr) {
          std::memcpy(output, block_->data.get() + offset_, count);
          output += count;
        }
        if (expected != nullptr) {
          if (std::memcmp(expected, block_->data.get() + offset_, count) != 0) {
            return false;
          }
          expected += count;
        }
        size -= count;
        offset_ += count;
        if (offset_ == block_->used) {
          block_ = block_->next;
          offset_ = 0;
        }
      }
      return true;
    }

    const Block* block_;
    size_t offset_ = 0;
  };

 private:
  Status Append(Slice bytes, uint64_t* remaining) {
    while (!bytes.empty()) {
      if (tail_ == nullptr || tail_->used == tail_->capacity) {
        if (*remaining <= sizeof(Block)) {
          return Status::MemoryLimit(
              "simulation backup reference_max_bytes exhausted");
        }
        const size_t capacity = static_cast<size_t>(
            std::min<uint64_t>(64 * 1024, *remaining - sizeof(Block)));
        std::unique_ptr<Block> block(new (std::nothrow) Block);
        if (!block) return Status::MemoryLimit("reference block allocation");
        block->data.reset(new (std::nothrow) char[capacity]);
        if (!block->data) {
          return Status::MemoryLimit("reference data allocation");
        }
        block->capacity = capacity;
        *remaining -= sizeof(Block) + capacity;
        if (tail_ == nullptr) {
          head_ = block.get();
        } else {
          tail_->next = block.get();
        }
        tail_ = block.release();
      }
      const size_t count =
          std::min(bytes.size(), tail_->capacity - tail_->used);
      std::memcpy(tail_->data.get() + tail_->used, bytes.data(), count);
      tail_->used += count;
      bytes.remove_prefix(count);
    }
    return Status::OK();
  }

  Block* head_ = nullptr;
  Block* tail_ = nullptr;
};

class MeasuredContext final : public TableBackupRuntimeContext {
 public:
  MeasuredContext(std::unique_ptr<TableBackupRuntimeContext> context,
                  uint64_t* hold_us)
      : context_(std::move(context)), hold_us_(hold_us), start_(Clock::now()) {}
  ~MeasuredContext() override {
    // Include release of the source lease and all local guards in hold time.
    context_.reset();
    *hold_us_ += ElapsedMicros(start_);
  }
  SequenceNumber snapshot_sequence() const override {
    return context_->snapshot_sequence();
  }
  CommitSequenceNumber snapshot_csn() const override {
    return context_->snapshot_csn();
  }
  Xid xmin() const override { return context_->xmin(); }
  const std::vector<DeltaKeyLayoutTableBackupTarget>& resolved_targets()
      const override {
    return context_->resolved_targets();
  }
  const std::vector<DeltaKeyLayoutTableBackupSpec>& resolved_tables()
      const override {
    return context_->resolved_tables();
  }
  Status NewIterator(ColumnFamilyHandle* cf, const ReadOptions& options,
                     std::unique_ptr<Iterator>* iterator) override {
    return context_->NewIterator(cf, options, iterator);
  }
  Status GetPlainValue(const Iterator& iterator, Slice* value) const override {
    return context_->GetPlainValue(iterator, value);
  }
  Status Revalidate() const override { return context_->Revalidate(); }

 private:
  std::unique_ptr<TableBackupRuntimeContext> context_;
  uint64_t* hold_us_;
  Clock::time_point start_;
};

ColumnFamilyOptions RestoreColumnFamilyOptions(const Options* source) {
  ColumnFamilyOptions result;
  if (source != nullptr) {
    // Copy format/interpretation requirements, not the source's transaction,
    // compaction, XLOG, listener or GDCT maintenance configuration.
    result.comparator = source->comparator;
    result.merge_operator = source->merge_operator;
    result.table_factory = source->table_factory;
  }
  result.disable_auto_compactions = true;
  result.delta_options.enable_gdct = false;
  result.delta_options.enable_l0_partition = false;
  return result;
}

class ReferenceProvider final : public TableBackupContextProvider {
 public:
  ReferenceProvider(
      DB* source, ColumnFamilyHandle* default_cf, ColumnFamilyHandle* delta_cf,
      TableBackupContextProvider* provider,
      const std::vector<TableBackupTargetIdentity>& restore_targets,
      uint64_t limit, SimulationBackupVerificationResult* result)
      : source_(source),
        handles_{{default_cf, delta_cf}},
        provider_(provider),
        requested_restore_targets_(restore_targets),
        remaining_(limit),
        result_(result) {
    restore_options_[0] = RestoreColumnFamilyOptions(nullptr);
    restore_options_[1] = RestoreColumnFamilyOptions(nullptr);
  }

  Status Acquire(const DeltaKeyLayoutTableBackupRuntimeRequest& request,
                 std::unique_ptr<TableBackupRuntimeContext>* context) override {
    if (context == nullptr || acquired_) {
      return Status::InvalidArgument("reference provider requires one Acquire");
    }
    context->reset();
    acquired_ = true;
    std::unique_ptr<TableBackupRuntimeContext> acquired;
    Status s;
    {
      AccumulateTime timer(&result_->acquire_us);
      s = provider_->Acquire(request, &acquired);
    }
    if (!s.ok()) return s;
    if (!acquired) return Status::Corruption("provider returned null context");
    std::unique_ptr<TableBackupRuntimeContext> measured(
        new MeasuredContext(std::move(acquired), &result_->context_hold_us));
    {
      AccumulateTime timer(&result_->reference_scan_us);
      s = Capture(request, measured.get());
    }
    if (!s.ok()) return s;
    // The engine now owns the same context through final publication/fsync.
    *context = std::move(measured);
    return Status::OK();
  }

  const ReferenceBuffer& reference(size_t cf) const { return references_[cf]; }
  const ColumnFamilyOptions& restore_options(size_t cf) const {
    return restore_options_[cf];
  }
  uint64_t restore_target_count() const { return restore_targets_.size(); }

 private:
  Status Capture(const DeltaKeyLayoutTableBackupRuntimeRequest& request,
                 TableBackupRuntimeContext* context) {
    Status s = context->Revalidate();
    if (!s.ok()) return s;
    std::vector<DeltaKeyLayoutTableBackupTarget> targets =
        context->resolved_targets();
    if (targets.empty()) {
      for (const auto& table : context->resolved_tables()) {
        for (auto cf : {TableBackupColumnFamily::kDefault,
                        TableBackupColumnFamily::kDelta}) {
          targets.push_back({cf, table.table, table.schema_fingerprint});
        }
      }
    }
    if (targets.empty()) {
      return Status::InvalidArgument("reference context has no targets");
    }
    // Numeric db/table ordering equals ordering of the fixed BE key prefix.
    std::sort(targets.begin(), targets.end(),
              [](const auto& lhs, const auto& rhs) {
                if (lhs.column_family != rhs.column_family) {
                  return lhs.column_family < rhs.column_family;
                }
                return lhs.table < rhs.table;
              });
    std::set<TableBackupTargetIdentity> backup_targets;
    for (const auto& target : targets) {
      if (static_cast<size_t>(target.column_family) >= handles_.size()) {
        return Status::InvalidArgument("invalid reference column family");
      }
      if (!backup_targets.insert({target.column_family, target.table}).second) {
        return Status::InvalidArgument("duplicate reference target");
      }
    }
    if (requested_restore_targets_.empty()) {
      restore_targets_ = backup_targets;
    } else {
      for (const auto& target : requested_restore_targets_) {
        if (backup_targets.count(target) == 0) {
          return Status::InvalidArgument(
              "restore target is not in resolved backup targets");
        }
        if (!restore_targets_.insert(target).second) {
          return Status::InvalidArgument("duplicate simulation restore target");
        }
      }
    }
    for (size_t i = 0; i < targets.size(); ++i) {
      const auto& target = targets[i];
      const size_t cf = static_cast<size_t>(target.column_family);
      const bool restore_selected =
          restore_targets_.count({target.column_family, target.table}) != 0;
      if (cf >= handles_.size() || handles_[cf] == nullptr) {
        return Status::InvalidArgument("selected reference CF is unavailable");
      }
      const char* expected_name = cf == 0 ? "default" : "delta";
      if (handles_[cf]->GetName() != expected_name) {
        return Status::InvalidArgument("reference CF handle has wrong name");
      }
      const Options options = source_->GetOptions(handles_[cf]);
      if (options.comparator == nullptr ||
          std::strcmp(options.comparator->Name(),
                      BytewiseComparator()->Name()) != 0 ||
          options.comparator->timestamp_size() != 0) {
        return Status::NotSupported("reference requires bytewise fixed keys");
      }
      restore_options_[cf] = RestoreColumnFamilyOptions(&options);
      const TableBackupKeyRange range =
          MakeDeltaTableBackupRange(target.table.db_id, target.table.table_id);
      const Slice lower(range.begin);
      const Slice upper(range.end);
      ReadOptions read;
      read.fill_cache = false;
      read.verify_checksums = true;
      read.total_order_seek = true;
      read.readahead_size = request.options.readahead_size;
      read.iterate_lower_bound = &lower;
      read.iterate_upper_bound = range.end_is_infinite ? nullptr : &upper;
      read.snapshot_csn = context->snapshot_csn();
      read.xmin = context->xmin();
      std::unique_ptr<Iterator> iterator;
      s = context->NewIterator(handles_[cf], read, &iterator);
      if (!s.ok()) return s;
      if (!iterator) return Status::Corruption("null reference iterator");
      iterator->Seek(lower);
      std::string previous;
      bool first = true;
      for (; iterator->Valid(); iterator->Next()) {
        const Slice key = iterator->key();
        if (!range.end_is_infinite && key.compare(upper) >= 0) break;
        if (key.compare(lower) < 0 ||
            (!first && key.compare(Slice(previous)) <= 0)) {
          return Status::Corruption("reference iterator order/range violation");
        }
        const bool valid = cf == 0 ? CUDescKeyBelongsToTable(key, target.table)
                                   : DeltaKeyBelongsToTable(key, target.table);
        if (!valid) return Status::Corruption("invalid reference table key");
        Slice value;
        s = context->GetPlainValue(*iterator, &value);
        if (!s.ok()) return s;
        if (value.size() > std::numeric_limits<uint64_t>::max() - key.size() ||
            key.size() + value.size() > std::numeric_limits<uint64_t>::max() -
                                            result_->reference_bytes ||
            result_->reference_entries ==
                std::numeric_limits<uint64_t>::max()) {
          return Status::MemoryLimit("reference counters overflow");
        }
        // The complete backup reference is scanned/counted above regardless
        // of selection. Keep only selected restore records in the buffer,
        // avoiding a second KV copy and allowing full-CF comparison to reject
        // any key from an unselected table or CF after ingestion/reopen.
        if (restore_selected) {
          s = references_[cf].AppendRecord(key, value, &remaining_);
          if (!s.ok()) return s;
          ++result_->restore_reference_entries;
          result_->restore_reference_bytes += key.size() + value.size();
        }
        ++result_->reference_entries;
        result_->reference_bytes += key.size() + value.size();
        previous.assign(key.data(), key.size());
        first = false;
      }
      s = iterator->status();
      if (!s.ok()) return s;
    }
    return context->Revalidate();
  }

  DB* source_;
  std::array<ColumnFamilyHandle*, 2> handles_;
  TableBackupContextProvider* provider_;
  const std::vector<TableBackupTargetIdentity>& requested_restore_targets_;
  std::set<TableBackupTargetIdentity> restore_targets_;
  uint64_t remaining_;
  SimulationBackupVerificationResult* result_;
  bool acquired_ = false;
  std::array<ReferenceBuffer, 2> references_;
  std::array<ColumnFamilyOptions, 2> restore_options_;
};

class RestoreDB {
 public:
  ~RestoreDB() { Close().PermitUncheckedError(); }

  Status Close() {
    for (auto* handle : handles) delete handle;
    handles.clear();
    if (db == nullptr) return Status::OK();
    Status s = db->Close();
    delete db;
    db = nullptr;
    return s;
  }

  DB* db = nullptr;
  std::vector<ColumnFamilyHandle*> handles;
};

Status CompareRestored(RestoreDB* restored,
                       const ReferenceProvider& reference) {
  if (restored->handles.size() != 2 || restored->db == nullptr) {
    return Status::Corruption("restore DB is missing default/delta handles");
  }
  for (size_t cf = 0; cf < restored->handles.size(); ++cf) {
    ReadOptions read;
    read.fill_cache = false;
    read.verify_checksums = true;
    read.total_order_seek = true;
    std::unique_ptr<Iterator> iterator(
        restored->db->NewIterator(read, restored->handles[cf]));
    if (!iterator) return Status::Corruption("null restored iterator");
    ReferenceBuffer::Cursor expected(reference.reference(cf));
    for (iterator->SeekToFirst(); iterator->Valid(); iterator->Next()) {
      uint64_t key_size = 0;
      uint64_t value_size = 0;
      const auto& columns = iterator->columns();
      if (columns.size() != 1 ||
          columns.front().name() != kDefaultWideColumnName) {
        return Status::Corruption("restored entry is not a plain key/value");
      }
      const Slice key = iterator->key();
      const Slice value = columns.front().value();
      if (!expected.ReadLength(&key_size) ||
          !expected.ReadLength(&value_size) || key_size != key.size() ||
          value_size != value.size() || !expected.Compare(key) ||
          !expected.Compare(value)) {
        return Status::Corruption("restored CF differs from snapshot reference",
                                  restored->handles[cf]->GetName());
      }
    }
    Status s = iterator->status();
    if (!s.ok()) return s;
    if (!expected.Empty()) {
      return Status::Corruption("restored CF is missing reference entries",
                                restored->handles[cf]->GetName());
    }
  }
  return Status::OK();
}

Status RequireAbsentRestorePath(const std::string& path) {
  std::error_code error;
  const auto info = std::filesystem::symlink_status(path, error);
  if (error && error != std::errc::no_such_file_or_directory) {
    return Status::IOError("check simulation restore directory",
                           error.message());
  }
  if (info.type() != std::filesystem::file_type::not_found) {
    return Status::InvalidArgument("simulation restore path already exists",
                                   path);
  }
  return Status::OK();
}

Status ClosePreservingError(RestoreDB* target, Status primary) {
  Status close = target->Close();
  if (close.ok()) return primary;
  if (primary.ok()) return close;
  return Status::IOError(primary.ToString(),
                         "target close: " + close.ToString());
}

}  // namespace

Status RunSimulationTableBackup(
    DB* source, ColumnFamilyHandle* default_cf, ColumnFamilyHandle* delta_cf,
    TableBackupContextProvider* provider,
    const DeltaKeyLayoutTableBackupRuntimeRequest& request,
    const std::vector<TableBackupTargetIdentity>& restore_targets,
    const std::string& restore_dir, uint64_t reference_max_bytes,
    SimulationBackupVerificationResult* result) {
  if (result == nullptr)
    return Status::InvalidArgument("null verification result");
  *result = SimulationBackupVerificationResult();
  result->restore_dir = restore_dir;
  if (source == nullptr || provider == nullptr || restore_dir.empty() ||
      reference_max_bytes == 0) {
    return Status::InvalidArgument(
        "source, provider, restore path and positive reference limit required");
  }
  Status s = RequireAbsentRestorePath(restore_dir);
  if (!s.ok()) return s;
  ReferenceProvider reference(source, default_cf, delta_cf, provider,
                              restore_targets, reference_max_bytes, result);
  {
    AccumulateTime timer(&result->backup_total_us);
    s = TableBackupEngine::CreateForDeltaKeyLayoutTablesAtRuntime(
        source, default_cf, delta_cf, &reference, request, &result->backup);
  }
  if (!s.ok()) return s;
  if (result->backup.entry_count != result->reference_entries ||
      result->backup.logical_bytes != result->reference_bytes) {
    return Status::Corruption(
        "backup statistics differ from snapshot reference");
  }

  // Use a plain DB, independent of the source's mock XLOG/transaction Env.
  // Always create both CFs so verification can also detect unselected data.
  DBOptions db_options;
  db_options.env = Env::Default();
  db_options.create_if_missing = true;
  db_options.create_missing_column_families = true;
  db_options.error_if_exists = true;
  std::vector<ColumnFamilyDescriptor> descriptors;
  descriptors.emplace_back(kDefaultColumnFamilyName,
                           reference.restore_options(0));
  descriptors.emplace_back("delta", reference.restore_options(1));
  RestoreDB target;
  {
    AccumulateTime timer(&result->restore_us);
    // Atomic final-component creation refuses existing files, directories and
    // symlinks, including paths created since the initial preflight. Parents
    // are never created or removed by this helper.
    std::error_code error;
    const bool created = std::filesystem::create_directory(restore_dir, error);
    if (error) {
      return Status::IOError("create simulation restore directory",
                             error.message());
    }
    if (!created) {
      return Status::InvalidArgument("simulation restore path already exists",
                                     restore_dir);
    }
    s = DB::Open(db_options, restore_dir, descriptors, &target.handles,
                 &target.db);
    if (s.ok()) {
      if (target.handles.size() != 2 || target.db == nullptr) {
        s = Status::Corruption("restore Open returned incomplete DB handles");
      } else {
        TableRestoreOptions restore;
        restore.backup_dir = result->backup.backup_dir;
        restore.targets = restore_targets;
        s = TableBackupEngine::Restore(target.db, target.handles[0],
                                       target.handles[1], restore,
                                       &result->restored);
        if (s.ok() &&
            (result->restored.entry_count !=
                 result->restore_reference_entries ||
             result->restored.target_count !=
                 reference.restore_target_count() ||
             result->restored.file_count > result->backup.file_count ||
             (restore_targets.empty() &&
              result->restored.file_count != result->backup.file_count))) {
          s = Status::Corruption(
              "restore statistics differ from selected snapshot reference");
        }
      }
    }
    if (!s.ok()) return ClosePreservingError(&target, s);
  }
  {
    AccumulateTime timer(&result->verify_us);
    s = CompareRestored(&target, reference);
    s = ClosePreservingError(&target, s);
    if (!s.ok()) return s;
    db_options.create_if_missing = false;
    db_options.create_missing_column_families = false;
    db_options.error_if_exists = false;
    s = DB::Open(db_options, restore_dir, descriptors, &target.handles,
                 &target.db);
    if (s.ok()) s = CompareRestored(&target, reference);
    s = ClosePreservingError(&target, s);
    if (!s.ok()) return s;
  }
  result->verified = true;
  return Status::OK();
}

}  // namespace ROCKSDB_NAMESPACE

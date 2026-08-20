//  Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).
//
// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.

#include "db/builder.h"

#include <algorithm>
#include <deque>
#include <memory>
#include <vector>

#include "db/blob/blob_file_builder.h"
#include "db/compaction/compaction_iterator.h"
#include "db/event_helpers.h"
#include "db/hash_compaction_util.h"
#include "db/internal_stats.h"
#include "db/merge_helper.h"
#include "db/output_validator.h"
#include "db/range_del_aggregator.h"
#include "db/table_cache.h"
#include "db/version_edit.h"
#include "file/file_util.h"
#include "file/filename.h"
#include "file/read_write_util.h"
#include "file/writable_file_writer.h"
#include "monitoring/iostats_context_imp.h"
#include "monitoring/thread_status_util.h"
#include "options/options_helper.h"
#include "rocksdb/db.h"
#include "rocksdb/env.h"
#include "rocksdb/iterator.h"
#include "rocksdb/options.h"
#include "rocksdb/table.h"
#include "table/block_based/block_based_table_builder.h"
#include "table/format.h"
#include "table/internal_iterator.h"
#include "table/unique_id_impl.h"
#include "test_util/sync_point.h"
#include "util/cast_util.h"
#include "util/hash_filter_types.h"
#include "util/hash_key_adapter.h"
#include "util/hash_tree_routing.h"
#include "util/stop_watch.h"

namespace ROCKSDB_NAMESPACE {

namespace {

bool HashTableBuildMetadataEnabled(const TableBuilderOptions& tboptions,
                                   HashFilterDelta* hash_filter_delta) {
  if (!tboptions.enable_hash_route_metadata ||
      !IsIndexColumnFamilyName(tboptions.column_family_name) ||
      !tboptions.ioptions.hash_cuckoo_filter_enabled) {
    return false;
  }
  if (!HashTreeRouting::IsValidFanout(tboptions.ioptions.hash_fanout)) {
    return false;
  }
  if (hash_filter_delta != nullptr) {
    return true;
  }
  return !tboptions.is_bottommost && tboptions.ioptions.table_factory != nullptr &&
         tboptions.ioptions.table_factory->IsInstanceOf(
             TableFactory::kBlockBasedTableName());
}

class HashTableBuildMetadataContext {
 public:
  HashTableBuildMetadataContext(const TableBuilderOptions& tboptions,
                                TableBuilder* builder, Version* version,
                                HashFilterDelta* hash_filter_delta)
      : hash_filter_delta_(hash_filter_delta),
        route_path_cache_(version != nullptr
                              ? version->route_path_location_cache()
                              : nullptr),
        fanout_(tboptions.ioptions.hash_fanout),
        bottom_level_(static_cast<uint32_t>(tboptions.ioptions.num_levels - 1)),
        logical_level_(static_cast<uint32_t>(tboptions.level_at_creation)) {
    assert(HashTableBuildMetadataEnabled(tboptions, hash_filter_delta));
    if (!tboptions.is_bottommost && builder != nullptr &&
        tboptions.ioptions.table_factory != nullptr &&
        tboptions.ioptions.table_factory->IsInstanceOf(
            TableFactory::kBlockBasedTableName())) {
      route_shard_builder_ =
          static_cast_with_check<BlockBasedTableBuilder>(builder);
      route_shard_builder_->RequireHashRouteShardForPointKeys();
    }

    if (route_path_cache_ == nullptr && version != nullptr) {
      version_storage_ = version->storage_info();
    }
  }

  Status Add(const Slice& internal_key, const ParsedInternalKey& ikey) {
    const Slice& user_key = ikey.user_key;
    if (!HashKeyAdapter::IsValidStoredUserKey(user_key)) {
      return Status::Corruption(
          "hash index table builder encountered an invalid hash prefix");
    }
    if (route_shard_builder_ != nullptr &&
        route_shard_builder_->HasHashRouteEntryForUserKey(user_key)) {
      return Status::OK();
    }
    if (route_shard_builder_ == nullptr && has_last_route_user_key_ &&
        Slice(last_route_user_key_) == user_key) {
      return Status::OK();
    }
    const uint32_t hash_value = HashKeyAdapter::ExtractHashValue(user_key);
    const bool hash_collision =
        route_shard_builder_ == nullptr && has_last_route_user_key_ &&
        last_route_hash_value_ == hash_value;
    if (route_shard_builder_ == nullptr) {
      last_route_user_key_.assign(user_key.data(), user_key.size());
      has_last_route_user_key_ = true;
      last_route_hash_value_ = hash_value;
    }
    KSE key_kse{};
    uint32_t partition_id = 0;
    uint32_t expected_partition_id = 0;
    if (!HashTreeRouting::TryGlobalPartitionIndex(
            fanout_, logical_level_, hash_value, &expected_partition_id)) {
      return Status::Corruption(
          "hash index table builder encountered an invalid logical level");
    }

    if (route_path_cache_ != nullptr) {
      const auto& context = route_path_cache_->Get(hash_value);
      key_kse = KSEHelper::Encode(context.current_epoch);
      if (context.HasPartitionLevel(logical_level_)) {
        partition_id = context.PartitionId(logical_level_);
      } else {
        partition_id = expected_partition_id;
      }
    } else if (version_storage_ != nullptr) {
      key_kse = KSEHelper::Encode(KSEHelper::ComputeEpochFromVersionStorage(
          fanout_, bottom_level_, *version_storage_, hash_value));
      partition_id = expected_partition_id;
    } else {
      partition_id = expected_partition_id;
    }
    if (partition_id != expected_partition_id) {
      return Status::Corruption(
          "hash index table builder route metadata disagrees with key hash");
    }

    uint16_t block_ordinal = kHashInvalidBlockOrdinal;
    bool route_shard_hash_collision = false;
    bool route_entry_added = true;
    if (route_shard_builder_ != nullptr) {
      block_ordinal = route_shard_builder_->AddHashRouteEntryForKey(
          internal_key, partition_id, hash_value, key_kse.value,
          &route_entry_added, &route_shard_hash_collision);
    }
    if (hash_filter_delta_ != nullptr && route_entry_added) {
      const uint64_t filter_key = HashKeyAdapter::MakeFilterKey(hash_value);
      if (hash_collision || route_shard_hash_collision) {
        hash_filter_delta_->RecordHashCollision(partition_id, filter_key);
      }
      hash_filter_delta_->AddUpsert(partition_id, filter_key, key_kse,
                                    block_ordinal);
    }
    return Status::OK();
  }

 private:
  HashFilterDelta* hash_filter_delta_;
  const KSEHelper::RoutePathLocationCache* route_path_cache_;
  const VersionStorageInfo* version_storage_ = nullptr;
  BlockBasedTableBuilder* route_shard_builder_ = nullptr;
  std::string last_route_user_key_;
  bool has_last_route_user_key_ = false;
  uint32_t last_route_hash_value_ = 0;
  const uint32_t fanout_;
  const uint32_t bottom_level_;
  const uint32_t logical_level_;
};

struct TableFileFinalizationIOStats {
  uint64_t bytes_read = 0;
  uint64_t bytes_written = 0;
  uint64_t open_nanos = 0;
  uint64_t allocate_nanos = 0;
  uint64_t write_nanos = 0;
  uint64_t read_nanos = 0;
  uint64_t range_sync_nanos = 0;
  uint64_t prepare_write_nanos = 0;
  uint64_t fsync_nanos = 0;
  uint64_t logger_nanos = 0;
  uint64_t cpu_write_nanos = 0;
  uint64_t cpu_read_nanos = 0;
  FileIOByTemperature file_io_stats_by_temperature{};

  void SetDifference(const IOStatsContext& before,
                     const IOStatsContext& after) {
    bytes_read = after.bytes_read - before.bytes_read;
    bytes_written = after.bytes_written - before.bytes_written;
    open_nanos = after.open_nanos - before.open_nanos;
    allocate_nanos = after.allocate_nanos - before.allocate_nanos;
    write_nanos = after.write_nanos - before.write_nanos;
    read_nanos = after.read_nanos - before.read_nanos;
    range_sync_nanos = after.range_sync_nanos - before.range_sync_nanos;
    prepare_write_nanos =
        after.prepare_write_nanos - before.prepare_write_nanos;
    fsync_nanos = after.fsync_nanos - before.fsync_nanos;
    logger_nanos = after.logger_nanos - before.logger_nanos;
    cpu_write_nanos = after.cpu_write_nanos - before.cpu_write_nanos;
    cpu_read_nanos = after.cpu_read_nanos - before.cpu_read_nanos;
    file_io_stats_by_temperature.hot_file_bytes_read =
        after.file_io_stats_by_temperature.hot_file_bytes_read -
        before.file_io_stats_by_temperature.hot_file_bytes_read;
    file_io_stats_by_temperature.warm_file_bytes_read =
        after.file_io_stats_by_temperature.warm_file_bytes_read -
        before.file_io_stats_by_temperature.warm_file_bytes_read;
    file_io_stats_by_temperature.cold_file_bytes_read =
        after.file_io_stats_by_temperature.cold_file_bytes_read -
        before.file_io_stats_by_temperature.cold_file_bytes_read;
    file_io_stats_by_temperature.hot_file_read_count =
        after.file_io_stats_by_temperature.hot_file_read_count -
        before.file_io_stats_by_temperature.hot_file_read_count;
    file_io_stats_by_temperature.warm_file_read_count =
        after.file_io_stats_by_temperature.warm_file_read_count -
        before.file_io_stats_by_temperature.warm_file_read_count;
    file_io_stats_by_temperature.cold_file_read_count =
        after.file_io_stats_by_temperature.cold_file_read_count -
        before.file_io_stats_by_temperature.cold_file_read_count;
  }

  void Accumulate() const {
    IOSTATS_ADD(bytes_read, bytes_read);
    IOSTATS_ADD(bytes_written, bytes_written);
    IOSTATS_ADD(open_nanos, open_nanos);
    IOSTATS_ADD(allocate_nanos, allocate_nanos);
    IOSTATS_ADD(write_nanos, write_nanos);
    IOSTATS_ADD(read_nanos, read_nanos);
    IOSTATS_ADD(range_sync_nanos, range_sync_nanos);
    IOSTATS_ADD(prepare_write_nanos, prepare_write_nanos);
    IOSTATS_ADD(fsync_nanos, fsync_nanos);
    IOSTATS_ADD(logger_nanos, logger_nanos);
    IOSTATS_ADD(cpu_write_nanos, cpu_write_nanos);
    IOSTATS_ADD(cpu_read_nanos, cpu_read_nanos);
    IOSTATS_ADD(file_io_stats_by_temperature.hot_file_bytes_read,
                file_io_stats_by_temperature.hot_file_bytes_read);
    IOSTATS_ADD(file_io_stats_by_temperature.warm_file_bytes_read,
                file_io_stats_by_temperature.warm_file_bytes_read);
    IOSTATS_ADD(file_io_stats_by_temperature.cold_file_bytes_read,
                file_io_stats_by_temperature.cold_file_bytes_read);
    IOSTATS_ADD(file_io_stats_by_temperature.hot_file_read_count,
                file_io_stats_by_temperature.hot_file_read_count);
    IOSTATS_ADD(file_io_stats_by_temperature.warm_file_read_count,
                file_io_stats_by_temperature.warm_file_read_count);
    IOSTATS_ADD(file_io_stats_by_temperature.cold_file_read_count,
                file_io_stats_by_temperature.cold_file_read_count);
  }
};

class TableFileFinalizationState {
 public:
  TableFileFinalizationState(
      const std::string& dbname, const ImmutableDBOptions& db_options,
      const TableBuilderOptions& tboptions, const FileOptions& file_options,
      TableCache* table_cache, InternalStats* internal_stats,
      EventLogger* event_logger, int job_id, bool paranoid_file_checks,
      FileMetaData* meta, std::vector<BlobFileAddition>* blob_file_additions,
      IOStatus* io_status, std::unique_ptr<WritableFileWriter> file_writer,
      std::unique_ptr<BlobFileBuilder> blob_file_builder,
      std::shared_ptr<std::vector<std::string>> blob_file_paths,
      std::shared_ptr<OutputValidator> output_validator,
      TableProperties table_properties, std::string fname)
      : dbname_(dbname),
        db_options_(db_options),
        tboptions_(tboptions),
        file_options_(file_options),
        table_cache_(table_cache),
        internal_stats_(internal_stats),
        event_logger_(event_logger),
        job_id_(job_id),
        paranoid_file_checks_(paranoid_file_checks),
        meta_(meta),
        blob_file_additions_(blob_file_additions),
        io_status_(io_status),
        file_writer_(std::move(file_writer)),
        blob_file_builder_(std::move(blob_file_builder)),
        blob_file_paths_(std::move(blob_file_paths)),
        output_validator_(std::move(output_validator)),
        table_properties_(std::move(table_properties)),
        fname_(std::move(fname)),
        perf_level_(GetPerfLevel()) {}

  Status Finalize() {
    assert(!finalized_);
    finalized_ = true;

    const PerfLevel previous_perf_level = GetPerfLevel();
    SetPerfLevel(perf_level_);
    const IOStatsContext before = *get_iostats_context();
    Status s = FinalizeImpl();
    const IOStatsContext after = *get_iostats_context();
    io_stats_.SetDifference(before, after);
    SetPerfLevel(previous_perf_level);
    return s;
  }

  void AccumulateIOStats() const { io_stats_.Accumulate(); }

 private:
  Status FinalizeImpl() {
    auto& ioptions = tboptions_.ioptions;
    auto& mutable_cf_options = tboptions_.moptions;
    Status s;
    std::string file_checksum = kUnknownFileChecksum;
    std::string file_checksum_func_name = kUnknownFileChecksumFuncName;

    TEST_SYNC_POINT("BuildTable:BeforeSyncTable");
    {
      StopWatch sw(ioptions.clock, ioptions.stats, TABLE_SYNC_MICROS);
      *io_status_ = file_writer_->Sync(ioptions.use_fsync);
    }
    TEST_SYNC_POINT("BuildTable:BeforeCloseTableFile");
    if (io_status_->ok()) {
      *io_status_ = file_writer_->Close();
    }
    if (io_status_->ok()) {
      meta_->file_checksum = file_writer_->GetFileChecksum();
      meta_->file_checksum_func_name = file_writer_->GetFileChecksumFuncName();
      file_checksum = meta_->file_checksum;
      file_checksum_func_name = meta_->file_checksum_func_name;
      if (!tboptions_.db_id.empty() && !tboptions_.db_session_id.empty()) {
        if (!GetSstInternalUniqueId(tboptions_.db_id, tboptions_.db_session_id,
                                    meta_->fd.GetNumber(), &(meta_->unique_id))
                 .ok()) {
          meta_->unique_id = kNullUniqueId64x2;
        }
      }
    }

    s = *io_status_;
    file_writer_.reset();
    TEST_SYNC_POINT_CALLBACK("BuildTable:ParallelFinalizationStatus", &s);
    if (blob_file_builder_) {
      if (s.ok()) {
        s = blob_file_builder_->Finish();
      } else {
        blob_file_builder_->Abandon(s);
      }
      blob_file_builder_.reset();
    }

    const auto* table_factory = tboptions_.ioptions.table_factory.get();
    const bool verify_file_size =
        table_factory != nullptr &&
        (table_factory->IsInstanceOf(TableFactory::kBlockBasedTableName()) ||
         table_factory->IsInstanceOf(TableFactory::kCuckooTableName()));
    if (s.ok() && verify_file_size) {
      uint64_t actual_file_size = 0;
      const IOStatus size_status = db_options_.fs->GetFileSize(
          fname_, IOOptions(), &actual_file_size, nullptr);
      if (!size_status.ok()) {
        s = size_status;
      } else if (actual_file_size != meta_->fd.GetFileSize()) {
        s = Status::Corruption(
            "SST file size mismatch after finalization: " + fname_ +
            ". Metadata size " + std::to_string(meta_->fd.GetFileSize()) +
            ", actual size " + std::to_string(actual_file_size));
      }
    }

    TEST_SYNC_POINT("BuildTable:BeforeOutputValidation");
    if (s.ok()) {
      ReadOptions read_options;
      std::unique_ptr<InternalIterator> it(table_cache_->NewIterator(
          read_options, file_options_, tboptions_.internal_comparator, *meta_,
          nullptr /* range_del_agg */, mutable_cf_options.prefix_extractor,
          nullptr,
          (internal_stats_ == nullptr)
              ? nullptr
              : internal_stats_->GetFileReadHist(0),
          TableReaderCaller::kFlush, /*arena=*/nullptr,
          /*skip_filter=*/false, tboptions_.level_at_creation,
          MaxFileSizeForL0MetaPin(mutable_cf_options),
          /*smallest_compaction_key=*/nullptr,
          /*largest_compaction_key=*/nullptr,
          /*allow_unprepared_value=*/false));
      s = it->status();
      if (s.ok() && paranoid_file_checks_) {
        OutputValidator file_validator(tboptions_.internal_comparator,
                                       /*enable_order_check=*/true,
                                       /*enable_hash=*/true);
        for (it->SeekToFirst(); it->Valid(); it->Next()) {
          file_validator.Add(it->key(), it->value()).PermitUncheckedError();
        }
        s = it->status();
        if (s.ok() &&
            !output_validator_->CompareValidator(file_validator)) {
          s = Status::Corruption("Paranoid checksums do not match");
        }
      }
    }

    if (!s.ok()) {
      TEST_SYNC_POINT("BuildTable:BeforeDeleteFile");
      constexpr IODebugContext* dbg = nullptr;
      Status ignored = db_options_.fs->DeleteFile(fname_, IOOptions(), dbg);
      ignored.PermitUncheckedError();

      assert(blob_file_additions_ || blob_file_paths_->empty());
      if (blob_file_additions_) {
        for (const std::string& blob_file_path : *blob_file_paths_) {
          ignored = DeleteDBFile(&db_options_, blob_file_path, dbname_,
                                 /*force_bg=*/false, /*force_fg=*/false);
          ignored.PermitUncheckedError();
          TEST_SYNC_POINT("BuildTable::AfterDeleteFile");
        }
      }
    }

    EventHelpers::LogAndNotifyTableFileCreationFinished(
        event_logger_, ioptions.listeners, dbname_,
        tboptions_.column_family_name, fname_, job_id_, meta_->fd,
        meta_->oldest_blob_file_number, table_properties_, tboptions_.reason, s,
        file_checksum, file_checksum_func_name);
    return s;
  }

  const std::string& dbname_;
  const ImmutableDBOptions& db_options_;
  TableBuilderOptions tboptions_;
  FileOptions file_options_;
  TableCache* table_cache_;
  InternalStats* internal_stats_;
  EventLogger* event_logger_;
  int job_id_;
  bool paranoid_file_checks_;
  FileMetaData* meta_;
  std::vector<BlobFileAddition>* blob_file_additions_;
  IOStatus* io_status_;
  std::unique_ptr<WritableFileWriter> file_writer_;
  std::unique_ptr<BlobFileBuilder> blob_file_builder_;
  std::shared_ptr<std::vector<std::string>> blob_file_paths_;
  std::shared_ptr<OutputValidator> output_validator_;
  TableProperties table_properties_;
  std::string fname_;
  PerfLevel perf_level_;
  TableFileFinalizationIOStats io_stats_;
  bool finalized_ = false;
};

}  // namespace

TableFileFinalizer::TableFileFinalizer() = default;

TableFileFinalizer::TableFileFinalizer(
    std::function<Status()> finalize,
    std::function<void()> accumulate_io_stats)
    : finalize_(std::move(finalize)),
      accumulate_io_stats_(std::move(accumulate_io_stats)) {}

TableFileFinalizer::~TableFileFinalizer() {
  if (valid()) {
    Finalize().PermitUncheckedError();
  }
}

TableFileFinalizer::TableFileFinalizer(TableFileFinalizer&& other) noexcept =
    default;

TableFileFinalizer& TableFileFinalizer::operator=(
    TableFileFinalizer&& other) noexcept {
  if (this != &other) {
    if (valid()) {
      Finalize().PermitUncheckedError();
    }
    finalize_ = std::move(other.finalize_);
    accumulate_io_stats_ = std::move(other.accumulate_io_stats_);
  }
  return *this;
}

Status TableFileFinalizer::Finalize() {
  if (!valid()) {
    return Status::InvalidArgument("Table file finalizer is not valid");
  }
  auto finalize = std::move(finalize_);
  return finalize();
}

void TableFileFinalizer::AccumulateIOStats() const {
  if (accumulate_io_stats_) {
    accumulate_io_stats_();
  }
}

TableBuilder* NewTableBuilder(const TableBuilderOptions& tboptions,
                              WritableFileWriter* file) {
  assert((tboptions.column_family_id ==
          TablePropertiesCollectorFactory::Context::kUnknownColumnFamily) ==
         tboptions.column_family_name.empty());
  return tboptions.ioptions.table_factory->NewTableBuilder(tboptions, file);
}

Status BuildHashTable(
    const std::string& dbname, VersionSet* versions,
    const ImmutableDBOptions& db_options, const TableBuilderOptions& tboptions,
    const FileOptions& file_options, TableCache* table_cache,
    InternalIterator* iter,
    std::vector<std::unique_ptr<FragmentedRangeTombstoneIterator>>
        range_del_iters,
    FileMetaData* meta, std::vector<BlobFileAddition>* blob_file_additions,
    std::vector<SequenceNumber> snapshots,
    SequenceNumber earliest_write_conflict_snapshot,
    SequenceNumber job_snapshot, SnapshotChecker* snapshot_checker,
    bool paranoid_file_checks, InternalStats* internal_stats,
    IOStatus* io_status, const std::shared_ptr<IOTracer>& io_tracer,
    BlobFileCreationReason blob_creation_reason,
    const SeqnoToTimeMapping& seqno_to_time_mapping, EventLogger* event_logger,
    int job_id, const Env::IOPriority io_priority,
    TableProperties* table_properties, Env::WriteLifeTimeHint write_hint,
    const std::string* full_history_ts_low,
    BlobFileCompletionCallback* blob_callback, Version* version,
    uint64_t* num_input_entries, uint64_t* memtable_payload_bytes,
    uint64_t* memtable_garbage_bytes, HashFilterDelta* hash_filter_delta,
    TableFileFinalizer* table_file_finalizer) {
  assert((tboptions.column_family_id ==
          TablePropertiesCollectorFactory::Context::kUnknownColumnFamily) ==
         tboptions.column_family_name.empty());
  if (table_file_finalizer != nullptr) {
    *table_file_finalizer = TableFileFinalizer();
  }
  auto& mutable_cf_options = tboptions.moptions;
  auto& ioptions = tboptions.ioptions;
  // Reports the IOStats for flush for every following bytes.
  const size_t kReportFlushIOStatsEvery = 1048576;
  auto output_validator = std::make_shared<OutputValidator>(
      tboptions.internal_comparator,
      /*enable_order_check=*/
      mutable_cf_options.check_flush_compaction_key_order,
      /*enable_hash=*/paranoid_file_checks);
  Status s;
  meta->fd.file_size = 0;
  iter->SeekToFirst();
  std::unique_ptr<CompactionRangeDelAggregator> range_del_agg(
      new CompactionRangeDelAggregator(&tboptions.internal_comparator,
                                       snapshots, full_history_ts_low));
  uint64_t num_unfragmented_tombstones = 0;
  uint64_t total_tombstone_payload_bytes = 0;
  for (auto& range_del_iter : range_del_iters) {
    num_unfragmented_tombstones +=
        range_del_iter->num_unfragmented_tombstones();
    total_tombstone_payload_bytes +=
        range_del_iter->total_tombstone_payload_bytes();
    range_del_agg->AddTombstones(std::move(range_del_iter));
  }

  std::string fname = TableFileName(ioptions.cf_paths, meta->fd.GetNumber(),
                                    meta->fd.GetPathId());
  auto blob_file_paths = std::make_shared<std::vector<std::string>>();
  std::string file_checksum = kUnknownFileChecksum;
  std::string file_checksum_func_name = kUnknownFileChecksumFuncName;
  EventHelpers::NotifyTableFileCreationStarted(ioptions.listeners, dbname,
                                               tboptions.column_family_name,
                                               fname, job_id, tboptions.reason);
  Env* env = db_options.env;
  assert(env);
  FileSystem* fs = db_options.fs.get();
  assert(fs);
  TableProperties tp;
  bool table_file_created = false;
  if (iter->Valid() || !range_del_agg->IsEmpty()) {
    std::unique_ptr<CompactionFilter> compaction_filter;
    if (ioptions.compaction_filter_factory != nullptr &&
        ioptions.compaction_filter_factory->ShouldFilterTableFileCreation(
            tboptions.reason)) {
      CompactionFilter::Context context;
      context.is_full_compaction = false;
      context.is_manual_compaction = false;
      context.column_family_id = tboptions.column_family_id;
      context.reason = tboptions.reason;
      compaction_filter =
          ioptions.compaction_filter_factory->CreateCompactionFilter(context);
      if (compaction_filter != nullptr &&
          !compaction_filter->IgnoreSnapshots()) {
        s.PermitUncheckedError();
        return Status::NotSupported(
            "CompactionFilter::IgnoreSnapshots() = false is not supported "
            "anymore.");
      }
    }

    TableBuilder* builder;
    std::unique_ptr<WritableFileWriter> file_writer;
    {
      std::unique_ptr<FSWritableFile> file;
#ifndef NDEBUG
      bool use_direct_writes = file_options.use_direct_writes;
      TEST_SYNC_POINT_CALLBACK("BuildTable:create_file", &use_direct_writes);
#endif  // !NDEBUG
      IOStatus io_s = NewWritableFile(fs, fname, &file, file_options);
      assert(s.ok());
      s = io_s;
      if (io_status->ok()) {
        *io_status = io_s;
      }
      if (!s.ok()) {
        EventHelpers::LogAndNotifyTableFileCreationFinished(
            event_logger, ioptions.listeners, dbname,
            tboptions.column_family_name, fname, job_id, meta->fd,
            kInvalidBlobFileNumber, tp, tboptions.reason, s, file_checksum,
            file_checksum_func_name);
        return s;
      }

      table_file_created = true;
      FileTypeSet tmp_set = ioptions.checksum_handoff_file_types;
      file->SetIOPriority(io_priority);
      file->SetWriteLifeTimeHint(write_hint);
      file_writer.reset(new WritableFileWriter(
          std::move(file), fname, file_options, ioptions.clock, io_tracer,
          ioptions.stats, ioptions.listeners,
          ioptions.file_checksum_gen_factory.get(),
          tmp_set.Contains(FileType::kTableFile), false));

      builder = NewTableBuilder(tboptions, file_writer.get());
    }
    std::unique_ptr<HashTableBuildMetadataContext> hash_metadata_context;
    if (HashTableBuildMetadataEnabled(tboptions, hash_filter_delta)) {
      hash_metadata_context.reset(new HashTableBuildMetadataContext(
          tboptions, builder, version, hash_filter_delta));
    }

    auto ucmp = tboptions.internal_comparator.user_comparator();
    MergeHelper merge(
        env, ucmp, ioptions.merge_operator.get(), compaction_filter.get(),
        ioptions.logger, true /* internal key corruption is not ok */,
        snapshots.empty() ? 0 : snapshots.back(), snapshot_checker);

    std::unique_ptr<BlobFileBuilder> blob_file_builder(
        (mutable_cf_options.enable_blob_files &&
         tboptions.level_at_creation >=
             mutable_cf_options.blob_file_starting_level &&
         blob_file_additions)
            ? new BlobFileBuilder(
                  versions, fs, &ioptions, &mutable_cf_options, &file_options,
                  tboptions.db_id, tboptions.db_session_id, job_id,
                  tboptions.column_family_id, tboptions.column_family_name,
                  io_priority, write_hint, io_tracer, blob_callback,
                  blob_creation_reason, blob_file_paths.get(),
                  blob_file_additions)
            : nullptr);

    const std::atomic<bool> kManualCompactionCanceledFalse{false};
    CompactionIterator c_iter(
        iter, ucmp, &merge, kMaxSequenceNumber, &snapshots,
        earliest_write_conflict_snapshot, job_snapshot, snapshot_checker, env,
        ShouldReportDetailedTime(env, ioptions.stats),
        true /* internal key corruption is not ok */, range_del_agg.get(),
        blob_file_builder.get(), ioptions.allow_data_in_errors,
        ioptions.enforce_single_del_contracts,
        /*manual_compaction_canceled=*/kManualCompactionCanceledFalse,
        /*compaction=*/nullptr, compaction_filter.get(),
        /*shutting_down=*/nullptr, db_options.info_log, full_history_ts_low);

    c_iter.SeekToFirst();
    if (hash_metadata_context != nullptr) {
      for (; c_iter.Valid(); c_iter.Next()) {
        const Slice& key = c_iter.key();
        const Slice& value = c_iter.value();
        const ParsedInternalKey& ikey = c_iter.ikey();
        // Generate a rolling 64-bit hash of the key and values
        // Note :
        // Here "key" integrates 'sequence_number'+'kType'+'user key'.
        s = output_validator->Add(key, value);
        if (!s.ok()) {
          break;
        }
        builder->Add(key, value);
        s = builder->status();
        if (!s.ok()) {
          break;
        }

        s = hash_metadata_context->Add(key, ikey);
        if (!s.ok()) {
          break;
        }
        s = builder->status();
        if (!s.ok()) {
          break;
        }

        s = meta->UpdateBoundaries(key, value, ikey.sequence, ikey.type);
        if (!s.ok()) {
          break;
        }

        // TODO(noetzli): Update stats after flush, too.
        if (io_priority == Env::IO_HIGH &&
            IOSTATS(bytes_written) >= kReportFlushIOStatsEvery) {
          ThreadStatusUtil::SetThreadOperationProperty(
              ThreadStatus::FLUSH_BYTES_WRITTEN, IOSTATS(bytes_written));
        }
      }
    } else {
      for (; c_iter.Valid(); c_iter.Next()) {
        const Slice& key = c_iter.key();
        const Slice& value = c_iter.value();
        const ParsedInternalKey& ikey = c_iter.ikey();
        // Generate a rolling 64-bit hash of the key and values
        // Note :
        // Here "key" integrates 'sequence_number'+'kType'+'user key'.
        s = output_validator->Add(key, value);
        if (!s.ok()) {
          break;
        }
        builder->Add(key, value);
        s = builder->status();
        if (!s.ok()) {
          break;
        }

        s = meta->UpdateBoundaries(key, value, ikey.sequence, ikey.type);
        if (!s.ok()) {
          break;
        }

        // TODO(noetzli): Update stats after flush, too.
        if (io_priority == Env::IO_HIGH &&
            IOSTATS(bytes_written) >= kReportFlushIOStatsEvery) {
          ThreadStatusUtil::SetThreadOperationProperty(
              ThreadStatus::FLUSH_BYTES_WRITTEN, IOSTATS(bytes_written));
        }
      }
    }
    if (!s.ok()) {
      c_iter.status().PermitUncheckedError();
    } else if (!c_iter.status().ok()) {
      s = c_iter.status();
    }

    if (s.ok()) {
      auto range_del_it = range_del_agg->NewIterator();
      Slice last_tombstone_start_user_key{};
      for (range_del_it->SeekToFirst(); range_del_it->Valid();
           range_del_it->Next()) {
        auto tombstone = range_del_it->Tombstone();
        auto kv = tombstone.Serialize();
        builder->Add(kv.first.Encode(), kv.second);
        InternalKey tombstone_end = tombstone.SerializeEndKey();
        meta->UpdateBoundariesForRange(kv.first, tombstone_end, tombstone.seq_,
                                       tboptions.internal_comparator);
        if (version) {
          if (last_tombstone_start_user_key.empty() ||
              ucmp->CompareWithoutTimestamp(last_tombstone_start_user_key,
                                            range_del_it->start_key()) < 0) {
            SizeApproximationOptions approx_opts;
            approx_opts.files_size_error_margin = 0.1;
            meta->compensated_range_deletion_size += versions->ApproximateSize(
                approx_opts, version, kv.first.Encode(), tombstone_end.Encode(),
                0 /* start_level */, -1 /* end_level */,
                TableReaderCaller::kFlush);
          }
          last_tombstone_start_user_key = range_del_it->start_key();
        }
      }
    }

    TEST_SYNC_POINT("BuildTable:BeforeFinishBuildTable");
    const bool empty = builder->IsEmpty();
    if (num_input_entries != nullptr) {
      *num_input_entries =
          c_iter.num_input_entry_scanned() + num_unfragmented_tombstones;
    }
    if (!s.ok() || empty) {
      builder->Abandon();
    } else {
      std::string seqno_time_mapping_str;
      seqno_to_time_mapping.Encode(
          seqno_time_mapping_str, meta->fd.smallest_seqno,
          meta->fd.largest_seqno, meta->file_creation_time);
      builder->SetSeqnoTimeTableProperties(
          seqno_time_mapping_str,
          ioptions.compaction_style == CompactionStyle::kCompactionStyleFIFO
              ? meta->file_creation_time
              : meta->oldest_ancester_time);
      s = builder->Finish();
    }
    if (io_status->ok()) {
      *io_status = builder->io_status();
    }

    if (s.ok() && !empty) {
      uint64_t file_size = builder->FileSize();
      meta->fd.file_size = file_size;
      meta->marked_for_compaction = builder->NeedCompact();
      assert(meta->fd.GetFileSize() > 0);
      tp = builder
               ->GetTableProperties();  // refresh now that builder is finished
      if (memtable_payload_bytes != nullptr &&
          memtable_garbage_bytes != nullptr) {
        const CompactionIterationStats& ci_stats = c_iter.iter_stats();
        uint64_t total_payload_bytes = ci_stats.total_input_raw_key_bytes +
                                       ci_stats.total_input_raw_value_bytes +
                                       total_tombstone_payload_bytes;
        uint64_t total_payload_bytes_written =
            (tp.raw_key_size + tp.raw_value_size);
        // Prevent underflow, which may still happen at this point
        // since we only support inserts, deletes, and deleteRanges.
        if (total_payload_bytes_written <= total_payload_bytes) {
          *memtable_payload_bytes = total_payload_bytes;
          *memtable_garbage_bytes =
              total_payload_bytes - total_payload_bytes_written;
        } else {
          *memtable_payload_bytes = 0;
          *memtable_garbage_bytes = 0;
        }
      }
      if (table_properties) {
        *table_properties = tp;
      }
    }
    delete builder;

    if (s.ok() && !iter->status().ok()) {
      s = iter->status();
    }

    if (s.ok() && !empty) {
      auto finalization_state = std::make_shared<TableFileFinalizationState>(
          dbname, db_options, tboptions, file_options, table_cache,
          internal_stats, event_logger, job_id, paranoid_file_checks, meta,
          blob_file_additions, io_status, std::move(file_writer),
          std::move(blob_file_builder), std::move(blob_file_paths),
          std::move(output_validator), std::move(tp), std::move(fname));
      TableFileFinalizer finalizer(
          [finalization_state]() { return finalization_state->Finalize(); },
          [finalization_state]() {
            finalization_state->AccumulateIOStats();
          });
      if (table_file_finalizer != nullptr) {
        *table_file_finalizer = std::move(finalizer);
        return Status::OK();
      }
      return finalizer.Finalize();
    }

    TEST_SYNC_POINT("BuildTable:BeforeSyncTable");
    TEST_SYNC_POINT("BuildTable:BeforeCloseTableFile");
    if (blob_file_builder) {
      if (s.ok()) {
        s = blob_file_builder->Finish();
      } else {
        blob_file_builder->Abandon(s);
      }
      blob_file_builder.reset();
    }
    TEST_SYNC_POINT("BuildTable:BeforeOutputValidation");
  }

  // Check for input iterator errors
  if (!iter->status().ok()) {
    s = iter->status();
  }

  if (!s.ok() || meta->fd.GetFileSize() == 0) {
    TEST_SYNC_POINT("BuildTable:BeforeDeleteFile");

    constexpr IODebugContext* dbg = nullptr;

    if (table_file_created) {
      Status ignored = fs->DeleteFile(fname, IOOptions(), dbg);
      ignored.PermitUncheckedError();
    }

    assert(blob_file_additions || blob_file_paths->empty());

    if (blob_file_additions) {
      for (const std::string& blob_file_path : *blob_file_paths) {
        Status ignored = DeleteDBFile(&db_options, blob_file_path, dbname,
                                      /*force_bg=*/false, /*force_fg=*/false);
        ignored.PermitUncheckedError();
        TEST_SYNC_POINT("BuildTable::AfterDeleteFile");
      }
    }
  }

  Status status_for_listener = s;
  if (meta->fd.GetFileSize() == 0) {
    fname = "(nil)";
    if (s.ok()) {
      status_for_listener = Status::Aborted("Empty SST file not kept");
    }
  }
  // Output to event logger and fire events.
  EventHelpers::LogAndNotifyTableFileCreationFinished(
      event_logger, ioptions.listeners, dbname, tboptions.column_family_name,
      fname, job_id, meta->fd, meta->oldest_blob_file_number, tp,
      tboptions.reason, status_for_listener, file_checksum,
      file_checksum_func_name);

  return s;
}

Status BuildTable(
    const std::string& dbname, VersionSet* versions,
    const ImmutableDBOptions& db_options, const TableBuilderOptions& tboptions,
    const FileOptions& file_options, TableCache* table_cache,
    InternalIterator* iter,
    std::vector<std::unique_ptr<FragmentedRangeTombstoneIterator>>
        range_del_iters,
    FileMetaData* meta, std::vector<BlobFileAddition>* blob_file_additions,
    std::vector<SequenceNumber> snapshots,
    SequenceNumber earliest_write_conflict_snapshot,
    SequenceNumber job_snapshot, SnapshotChecker* snapshot_checker,
    bool paranoid_file_checks, InternalStats* internal_stats,
    IOStatus* io_status, const std::shared_ptr<IOTracer>& io_tracer,
    BlobFileCreationReason blob_creation_reason,
    const SeqnoToTimeMapping& seqno_to_time_mapping, EventLogger* event_logger,
    int job_id, const Env::IOPriority io_priority,
    TableProperties* table_properties, Env::WriteLifeTimeHint write_hint,
    const std::string* full_history_ts_low,
    BlobFileCompletionCallback* blob_callback, Version* version,
    uint64_t* num_input_entries, uint64_t* memtable_payload_bytes,
    uint64_t* memtable_garbage_bytes, HashFilterDelta* hash_filter_delta,
    TableFileFinalizer* table_file_finalizer) {
  const bool hash_index_build =
      IsIndexColumnFamilyName(tboptions.column_family_name) &&
      HashTreeRouting::IsValidLayout(tboptions.ioptions.hash_fanout,
                                     tboptions.ioptions.num_levels);
  if (!hash_index_build) {
    if (table_file_finalizer != nullptr) {
      *table_file_finalizer = TableFileFinalizer();
    }
    return BuildNativeTable(
        dbname, versions, db_options, tboptions, file_options, table_cache,
        iter, std::move(range_del_iters), meta, blob_file_additions,
        std::move(snapshots), earliest_write_conflict_snapshot, job_snapshot,
        snapshot_checker, paranoid_file_checks, internal_stats, io_status,
        io_tracer, blob_creation_reason, seqno_to_time_mapping, event_logger,
        job_id, io_priority, table_properties, write_hint, full_history_ts_low,
        blob_callback, version, num_input_entries, memtable_payload_bytes,
        memtable_garbage_bytes);
  }
  return BuildHashTable(
      dbname, versions, db_options, tboptions, file_options, table_cache, iter,
      std::move(range_del_iters), meta, blob_file_additions,
      std::move(snapshots), earliest_write_conflict_snapshot, job_snapshot,
      snapshot_checker, paranoid_file_checks, internal_stats, io_status,
      io_tracer, blob_creation_reason, seqno_to_time_mapping, event_logger,
      job_id, io_priority, table_properties, write_hint, full_history_ts_low,
      blob_callback, version, num_input_entries, memtable_payload_bytes,
      memtable_garbage_bytes, hash_filter_delta, table_file_finalizer);
}

}  // namespace ROCKSDB_NAMESPACE

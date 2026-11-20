//  Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).
//
// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.

#include "db/flush_job.h"

#include <algorithm>
#include <array>
#include <atomic>
#include <cinttypes>
#include <vector>

#include "db/builder.h"
#include "db/db_iter.h"
#include "db/dbformat.h"
#include "db/delta_consume_projection.h"
#include "db/delta_memtable_reclaim.h"
#include "db/event_helpers.h"
#include "db/log_reader.h"
#include "db/log_writer.h"
#include "db/memtable.h"
#include "db/memtable_list.h"
#include "db/merge_context.h"
#include "db/range_tombstone_fragmenter.h"
#include "db/version_edit.h"
#include "db/version_set.h"
#include "file/file_util.h"
#include "file/filename.h"
#include "logging/event_logger.h"
#include "logging/log_buffer.h"
#include "logging/logging.h"
#include "monitoring/iostats_context_imp.h"
#include "monitoring/perf_context_imp.h"
#include "monitoring/thread_status_util.h"
#include "port/port.h"
#include "rocksdb/db.h"
#include "rocksdb/env.h"
#include "rocksdb/statistics.h"
#include "rocksdb/status.h"
#include "rocksdb/table.h"
#include "table/merging_iterator.h"
#include "table/table_builder.h"
#include "table/two_level_iterator.h"
#include "test_util/sync_point.h"
#include "util/coding.h"
#include "util/mutexlock.h"
#include "util/stop_watch.h"
#include "util/thread_guard.h"

namespace ROCKSDB_NAMESPACE {
namespace {
constexpr unsigned kMaxExtraDeltaFlushWorkers = 4;
std::atomic<unsigned> delta_flush_workers{0};

// A flush already has one worker. Reserve at most two more for an individual
// flush and bound the extra threads across concurrent DBs and flush jobs.
class DeltaFlushWorkerReservation {
 public:
  explicit DeltaFlushWorkerReservation(bool allow_parallel) {
    if (!allow_parallel) return;
    unsigned in_use = delta_flush_workers.load(std::memory_order_relaxed);
    do {
      count_ = std::min(2U, kMaxExtraDeltaFlushWorkers - in_use);
    } while (count_ != 0 && !delta_flush_workers.compare_exchange_weak(
                                in_use, in_use + count_,
                                std::memory_order_relaxed));
  }
  ~DeltaFlushWorkerReservation() {
    if (count_ != 0) {
      delta_flush_workers.fetch_sub(count_, std::memory_order_relaxed);
    }
  }
  unsigned count() const { return count_; }

 private:
  unsigned count_ = 0;
};

// A forward window over the immutable DATA stream, not an extra materialized
// copy. Keep each CU in one output file; target bytes are a soft boundary.
class DeltaCuFlushWindow final : public InternalIterator {
 public:
  DeltaCuFlushWindow(InternalIterator* input, uint64_t target,
                     const InternalKeyComparator* comparator)
      : input_(input), target_(std::max(uint64_t{1}, target)), comparator_(comparator) {
    input_->SeekToFirst();
  }
  DeltaCuFlushWindow(InternalIterator* input,
                     const InternalKeyComparator* comparator,
                     const Slice& first, const Slice& limit)
      : input_(input), target_(0), start_(first.ToString()), limit_(limit),
        comparator_(comparator) {}
  bool More() const { return input_->Valid(); }
  // BuildTable reports the encoded output size through this pointer. Keep it
  // separate from the input-byte counter used for the next CU boundary.
  uint64_t* OutputBytes() { return &output_bytes_; }
  void Begin() {
    start_ = input_->Valid() ? input_->key().ToString() : std::string();
    bytes_ = 0;
    output_bytes_ = 0;
    stopped_ = false;
  }
  bool Valid() const override { return !stopped_ && input_->Valid(); }
  Slice key() const override { return input_->key(); }
  Slice value() const override { return input_->value(); }
  Status status() const override { return input_->status(); }
  void SeekToFirst() override {
    bytes_ = 0;
    output_bytes_ = 0;
    stopped_ = false;
    if (!start_.empty()) {
      input_->Seek(start_);
    } else if (target_ == 0) {
      input_->SeekToFirst();
    }
    if (target_ == 0 && input_->Valid() && !limit_.empty()) {
      stopped_ = comparator_->Compare(input_->key(), limit_) >= 0;
    }
  }
  void Next() override {
    if (!input_->Valid()) return;
    if (target_ == 0) {
      input_->Next();
      stopped_ = input_->Valid() && !limit_.empty() &&
                 comparator_->Compare(input_->key(), limit_) >= 0;
      return;
    }
    // Account for the entry being consumed before deciding whether the next
    // user key is a safe CU boundary. BuildTable may filter this entry, but
    // using the input bytes keeps the window bounded without a second pass.
    const Slice user = ExtractUserKey(input_->key());
    std::array<char, 28> previous{};
    const bool delta_key = user.size() == previous.size();
    if (delta_key) memcpy(previous.data(), user.data(), previous.size());
    bytes_ += input_->key().size() + input_->value().size();
    input_->Next();
    if (!input_->Valid()) return;
    const Slice next = ExtractUserKey(input_->key());
    const bool different_cu = next.size() != 28 || !delta_key ||
        memcmp(next.data(), previous.data(), 16) != 0;
    stopped_ = bytes_ >= target_ && different_cu;
  }
  void Seek(const Slice& target) override {
    while (Valid() && comparator_->Compare(input_->key(), target) < 0) Next();
  }
  void Prev() override { assert(false); }
  void SeekForPrev(const Slice&) override { assert(false); }
  void SeekToLast() override { assert(false); }
 private:
  InternalIterator* input_;
  uint64_t target_, bytes_ = 0;
  uint64_t output_bytes_ = 0;
  bool stopped_ = false;
  std::string start_;
  Slice limit_;
  const InternalKeyComparator* comparator_;
};

// The immutable CU directory supplies a soft byte estimate. It chooses only
// fences: each builder still enumerates all DATA between consecutive fences.
std::vector<std::string> PlanDeltaFlushWindows(
    const autovector<MemTable*>& mems, uint64_t target,
    const std::vector<std::array<char, 16>>& scan_previews) {
  std::vector<MemTableRep::DeltaLifecycleSegment> segments;
  for (auto* mem : mems) mem->AppendDeltaLifecycleSegments(&segments);
  if (segments.empty()) return {};
  const auto less = [](const auto& a, const auto& b) {
    return memcmp(a.cu.data(), b.cu.data(), a.cu.size()) < 0;
  };
  std::sort(segments.begin(), segments.end(), less);
  struct CuBoundary {
    std::array<char, 16> cu;
    uint64_t prefix_bytes;
    bool previewed;
  };
  std::vector<CuBoundary> cus;
  std::vector<size_t> starts{0};
  uint64_t total = 0;
  uint64_t window_begin = 0;
  for (size_t i = 0; i < segments.size();) {
    const auto& cu = segments[i].cu;
    uint64_t cu_bytes = 0;
    do {
      cu_bytes += segments[i++].allocated_data_bytes;
    } while (i < segments.size() && segments[i].cu == cu);
    if (cu_bytes == 0) continue;
    if (total - window_begin >= target) {
      starts.push_back(cus.size());
      window_begin = total;
    }
    cus.push_back({cu, total, std::binary_search(scan_previews.begin(),
                                                scan_previews.end(), cu)});
    total += cu_bytes;
  }
  if (cus.empty()) return {};
  starts.push_back(cus.size());
  const auto bytes_at = [&](size_t position) {
    return position == cus.size() ? total : cus[position].prefix_bytes;
  };
  // Keep the original number of files and the same contiguous key order.
  // A scan is useful as a placement hint only when both prospective windows
  // still hold ordinary-sized input. It has no role in deletion proofs.
  const uint64_t allowance = target / 3;
  for (size_t i = 1; i + 1 < starts.size(); ++i) {
    const size_t boundary = starts[i];
    if (!cus[boundary - 1].previewed || !cus[boundary].previewed) continue;
    const uint64_t bytes = bytes_at(boundary);
    const uint64_t left = bytes_at(starts[i - 1]);
    const uint64_t right = bytes_at(starts[i + 1]);
    const uint64_t left_floor = std::min(bytes - left, target - allowance);
    const uint64_t right_floor = std::min(right - bytes, target - allowance);
    size_t before = boundary;
    while (before > starts[i - 1] + 1 && cus[before - 1].previewed &&
           bytes_at(before - 1) - left >= left_floor &&
           bytes - bytes_at(before - 1) <= allowance) {
      --before;
    }
    if (!cus[before - 1].previewed) {
      starts[i] = before;
      continue;
    }
    size_t after = boundary;
    while (after + 1 < starts[i + 1] && cus[after].previewed &&
           right - bytes_at(after + 1) >= right_floor &&
           bytes_at(after + 1) - bytes <= allowance) {
      ++after;
    }
    if (!cus[after].previewed) starts[i] = after;
  }
  std::vector<std::string> windows(1);
  for (size_t i = 1; i + 1 < starts.size(); ++i) {
    const auto& cu = cus[starts[i]].cu;
    InternalKey fence(Slice(cu.data(), cu.size()), kMaxSequenceNumber,
                      kValueTypeForSeek);
    windows.push_back(fence.Encode().ToString());
  }
  return windows;
}

// Use the existing native consume stream for CUs whose runs interleave. Seek
// past every other CU, keeping their compressed runs on the direct path.
class DeltaFlushConsumeConflicts final : public InternalIterator {
 public:
  DeltaFlushConsumeConflicts(
      InternalIterator* input, const std::vector<std::array<char, 16>>& cus)
      : input_(input), cus_(cus) {}

  bool Valid() const override { return next_cu_ < cus_.size() && input_->Valid(); }
  Slice key() const override { return input_->key(); }
  Slice value() const override { return input_->value(); }
  Status status() const override { return input_->status(); }
  bool GetCurrentConsumeSpan(MemTableRep::ConsumeSpan* span) const override {
    if (!input_->GetCurrentConsumeSpan(span)) return false;
    // Other histories in this CU can interleave with the source span.
    span->exact_coverage = false;
    return true;
  }
  void SeekToFirst() override {
    next_cu_ = 0;
    SeekToCu();
    SelectCu();
  }
  void Seek(const Slice& target) override {
    next_cu_ = 0;
    input_->Seek(target);
    SelectCu();
  }
  void Next() override {
    input_->Next();
    SelectCu();
  }
  void Prev() override { assert(false); }
  void SeekForPrev(const Slice&) override { assert(false); }
  void SeekToLast() override { assert(false); }

 private:
  void SeekToCu() {
    if (next_cu_ == cus_.size()) return;
    const auto& cu = cus_[next_cu_];
    InternalKey target(Slice(cu.data(), cu.size()), kMaxSequenceNumber,
                       kValueTypeForSeek);
    input_->Seek(target.Encode());
  }
  void SelectCu() {
    while (next_cu_ < cus_.size() && input_->Valid()) {
      const auto& cu = cus_[next_cu_];
      const int order = memcmp(input_->key().data(), cu.data(), cu.size());
      if (order == 0) return;
      if (order > 0) {
        ++next_cu_;
      } else {
        SeekToCu();
      }
    }
  }

  InternalIterator* input_;
  const std::vector<std::array<char, 16>>& cus_;
  size_t next_cu_ = 0;
};
}  // namespace


const char* GetFlushReasonString(FlushReason flush_reason) {
  switch (flush_reason) {
    case FlushReason::kOthers:
      return "Other Reasons";
    case FlushReason::kGetLiveFiles:
      return "Get Live Files";
    case FlushReason::kShutDown:
      return "Shut down";
    case FlushReason::kExternalFileIngestion:
      return "External File Ingestion";
    case FlushReason::kManualCompaction:
      return "Manual Compaction";
    case FlushReason::kWriteBufferManager:
      return "Write Buffer Manager";
    case FlushReason::kWriteBufferFull:
      return "Write Buffer Full";
    case FlushReason::kDeltaReclaim:
      return "Delta RAM Reclaim";
    case FlushReason::kTest:
      return "Test";
    case FlushReason::kDeleteFiles:
      return "Delete Files";
    case FlushReason::kAutoCompaction:
      return "Auto Compaction";
    case FlushReason::kManualFlush:
      return "Manual Flush";
    case FlushReason::kErrorRecovery:
      return "Error Recovery";
    case FlushReason::kWalFull:
      return "WAL Full";
    default:
      return "Invalid";
  }
}

FlushJob::FlushJob(
    const std::string& dbname, ColumnFamilyData* cfd,
    const ImmutableDBOptions& db_options,
    const MutableCFOptions& mutable_cf_options, uint64_t max_memtable_id,
    const FileOptions& file_options, VersionSet* versions,
    InstrumentedMutex* db_mutex, std::atomic<bool>* shutting_down,
    std::vector<SequenceNumber> existing_snapshots,
    SequenceNumber earliest_write_conflict_snapshot,
    SnapshotChecker* snapshot_checker, JobContext* job_context,
    FlushReason flush_reason, LogBuffer* log_buffer, FSDirectory* db_directory,
    FSDirectory* output_file_directory, CompressionType output_compression,
    Statistics* stats, EventLogger* event_logger, bool measure_io_stats,
    const bool sync_output_directory, const bool write_manifest,
    Env::Priority thread_pri, const std::shared_ptr<IOTracer>& io_tracer,
    const SeqnoToTimeMapping& seqno_time_mapping, const std::string& db_id,
    const std::string& db_session_id, std::string full_history_ts_low,
    BlobFileCompletionCallback* blob_callback)
    : dbname_(dbname),
      db_id_(db_id),
      db_session_id_(db_session_id),
      cfd_(cfd),
      db_options_(db_options),
      mutable_cf_options_(mutable_cf_options),
      max_memtable_id_(max_memtable_id),
      file_options_(file_options),
      versions_(versions),
      db_mutex_(db_mutex),
      shutting_down_(shutting_down),
      existing_snapshots_(std::move(existing_snapshots)),
      earliest_write_conflict_snapshot_(earliest_write_conflict_snapshot),
      snapshot_checker_(snapshot_checker),
      job_context_(job_context),
      flush_reason_(flush_reason),
      log_buffer_(log_buffer),
      db_directory_(db_directory),
      output_file_directory_(output_file_directory),
      output_compression_(output_compression),
      stats_(stats),
      event_logger_(event_logger),
      measure_io_stats_(measure_io_stats),
      sync_output_directory_(sync_output_directory),
      write_manifest_(write_manifest),
      edit_(nullptr),
      base_(nullptr),
      pick_memtable_called(false),
      thread_pri_(thread_pri),
      io_tracer_(io_tracer),
      clock_(db_options_.clock),
      full_history_ts_low_(std::move(full_history_ts_low)),
      blob_callback_(blob_callback),
      db_impl_seqno_time_mapping_(seqno_time_mapping) {
  // Update the thread status to indicate flush.
  ReportStartedFlush();
  TEST_SYNC_POINT("FlushJob::FlushJob()");
}

FlushJob::~FlushJob() { ThreadStatusUtil::ResetThreadStatus(); }

void FlushJob::ReportStartedFlush() {
  ThreadStatusUtil::SetColumnFamily(cfd_, cfd_->ioptions()->env,
                                    db_options_.enable_thread_tracking);
  ThreadStatusUtil::SetThreadOperation(ThreadStatus::OP_FLUSH);
  ThreadStatusUtil::SetThreadOperationProperty(ThreadStatus::COMPACTION_JOB_ID,
                                               job_context_->job_id);
  IOSTATS_RESET(bytes_written);
}

void FlushJob::ReportFlushInputSize(const autovector<MemTable*>& mems) {
  uint64_t input_size = 0;
  for (auto* mem : mems) {
    input_size += mem->ApproximateMemoryUsage();
  }
  ThreadStatusUtil::IncreaseThreadOperationProperty(
      ThreadStatus::FLUSH_BYTES_MEMTABLES, input_size);
}

void FlushJob::RecordFlushIOStats() {
  RecordTick(stats_, FLUSH_WRITE_BYTES, IOSTATS(bytes_written));
  ThreadStatusUtil::IncreaseThreadOperationProperty(
      ThreadStatus::FLUSH_BYTES_WRITTEN, IOSTATS(bytes_written));
  IOSTATS_RESET(bytes_written);
}
void FlushJob::PickMemTable() {
  db_mutex_->AssertHeld();
  assert(!pick_memtable_called);
  pick_memtable_called = true;

  // Maximum "NextLogNumber" of the memtables to flush.
  // When mempurge feature is turned off, this variable is useless
  // because the memtables are implicitly sorted by increasing order of creation
  // time. Therefore mems_->back()->GetNextLogNumber() is already equal to
  // max_next_log_number. However when Mempurge is on, the memtables are no
  // longer sorted by increasing order of creation time. Therefore this variable
  // becomes necessary because mems_->back()->GetNextLogNumber() is no longer
  // necessarily equal to max_next_log_number.
  uint64_t max_next_log_number = 0;

  // Save the contents of the earliest memtable as a new Table
  cfd_->imm()->PickMemtablesToFlush(max_memtable_id_, &mems_,
                                    &max_next_log_number);
  if (mems_.empty()) {
    return;
  }

  ReportFlushInputSize(mems_);

  // entries mems are (implicitly) sorted in ascending order by their created
  // time. We will use the first memtable's `edit` to keep the meta info for
  // this flush.
  MemTable* m = mems_[0];
  edit_ = m->GetEdits();
  edit_->SetPrevLogNumber(0);
  // SetLogNumber(log_num) indicates logs with number smaller than log_num
  // will no longer be picked up for recovery.
  edit_->SetLogNumber(max_next_log_number);
  edit_->SetColumnFamily(cfd_->GetID());

  // path 0 for level 0 file.
  meta_.fd = FileDescriptor(versions_->NewFileNumber(), 0, 0);
  meta_.epoch_number = cfd_->NewEpochNumber();

  base_ = cfd_->current();
  base_->Ref();  // it is likely that we do not need this reference
}

Status FlushJob::Run(LogsWithPrepTracker* prep_tracker, FileMetaData* file_meta,
                     bool* switched_to_mempurge) {
  TEST_SYNC_POINT("FlushJob::Start");
  db_mutex_->AssertHeld();
  assert(pick_memtable_called);
  // Mempurge threshold can be dynamically changed.
  // For sake of consistency, mempurge_threshold is
  // saved locally to maintain consistency in each
  // FlushJob::Run call.
  double mempurge_threshold =
      mutable_cf_options_.experimental_mempurge_threshold;

  AutoThreadOperationStageUpdater stage_run(ThreadStatus::STAGE_FLUSH_RUN);
  if (mems_.empty()) {
    ROCKS_LOG_BUFFER(log_buffer_, "[%s] Nothing in memtable to flush",
                     cfd_->GetName().c_str());
    return Status::OK();
  }

  // I/O measurement variables
  PerfLevel prev_perf_level = PerfLevel::kEnableTime;
  uint64_t prev_write_nanos = 0;
  uint64_t prev_fsync_nanos = 0;
  uint64_t prev_range_sync_nanos = 0;
  uint64_t prev_prepare_write_nanos = 0;
  uint64_t prev_cpu_write_nanos = 0;
  uint64_t prev_cpu_read_nanos = 0;
  if (measure_io_stats_) {
    prev_perf_level = GetPerfLevel();
    SetPerfLevel(PerfLevel::kEnableTime);
    prev_write_nanos = IOSTATS(write_nanos);
    prev_fsync_nanos = IOSTATS(fsync_nanos);
    prev_range_sync_nanos = IOSTATS(range_sync_nanos);
    prev_prepare_write_nanos = IOSTATS(prepare_write_nanos);
    prev_cpu_write_nanos = IOSTATS(cpu_write_nanos);
    prev_cpu_read_nanos = IOSTATS(cpu_read_nanos);
  }
  Status mempurge_s = Status::NotFound("No MemPurge.");
  // Delta survivors are materialized once through the ordinary flush path.
  // Retire payload-retaining MemPurge generations rather than repairing their
  // publication/requeue protocol; asynchronous writers can supersede them.
  if (!cfd_->ioptions()->enable_delta_local_lifecycle &&
      (mempurge_threshold > 0.0) &&
      (flush_reason_ == FlushReason::kWriteBufferFull) &&
      (!mems_.empty()) &&
      MemPurgeDecider(mempurge_threshold) &&
      !(db_options_.atomic_flush)) {
    cfd_->SetMempurgeUsed();
    mempurge_s = MemPurge();
    if (!mempurge_s.ok()) {
      // Mempurge is typically aborted when the output
      // bytes cannot be contained onto a single output memtable.
      if (mempurge_s.IsAborted()) {
        ROCKS_LOG_INFO(db_options_.info_log, "Mempurge process aborted: %s\n",
                       mempurge_s.ToString().c_str());
      } else {
        // However the mempurge process can also fail for
        // other reasons (eg: new_mem->Add() fails).
        ROCKS_LOG_WARN(db_options_.info_log, "Mempurge process failed: %s\n",
                       mempurge_s.ToString().c_str());
      }
    } else {
      if (switched_to_mempurge) {
        *switched_to_mempurge = true;
      } else {
        // The mempurge process was successful, but no switch_to_mempurge
        // pointer provided so no way to propagate the state of flush job.
        ROCKS_LOG_WARN(db_options_.info_log,
                       "Mempurge process succeeded"
                       "but no 'switched_to_mempurge' ptr provided.\n");
      }
    }
  }
  Status s;
  if (mempurge_s.ok()) {
    base_->Unref();
    s = Status::OK();
  } else {
    // This will release and re-acquire the mutex.
    s = WriteLevel0Table();
  }

  if (s.ok() && cfd_->IsDropped()) {
    s = Status::ColumnFamilyDropped("Column family dropped during compaction");
  }
  if ((s.ok() || s.IsColumnFamilyDropped()) &&
      shutting_down_->load(std::memory_order_acquire)) {
    s = Status::ShutdownInProgress("Database shutdown");
  }

  if (!s.ok()) {
    cfd_->imm()->RollbackMemtableFlush(mems_, meta_.fd.GetNumber());
  } else if (write_manifest_) {
    TEST_SYNC_POINT("FlushJob::InstallResults");
    // Replace immutable memtable with the generated Table
    s = cfd_->imm()->TryInstallMemtableFlushResults(
        cfd_, mutable_cf_options_, mems_, prep_tracker, versions_, db_mutex_,
        meta_.fd.GetNumber(), &job_context_->memtables_to_free, db_directory_,
        log_buffer_, &committed_flush_jobs_info_,
        !(mempurge_s.ok()) /* write_edit : true if no mempurge happened (or if aborted),
                              but 'false' if mempurge successful: no new min log number
                              or new level 0 file path to write to manifest. */);
  }

  if (s.ok() && file_meta != nullptr) {
    *file_meta = meta_;
  }
  RecordFlushIOStats();

  // When measure_io_stats_ is true, the default 512 bytes is not enough.
  auto stream = event_logger_->LogToBuffer(log_buffer_, 1024);
  stream << "job" << job_context_->job_id << "event"
         << "flush_finished";
  stream << "output_compression"
         << (table_properties_.compression_name.empty()
                 ? CompressionTypeToString(output_compression_)
                 : table_properties_.compression_name);
  stream << "lsm_state";
  stream.StartArray();
  auto vstorage = cfd_->current()->storage_info();
  for (int level = 0; level < vstorage->num_levels(); ++level) {
    stream << vstorage->NumLevelFiles(level);
  }
  stream.EndArray();

  const auto& blob_files = vstorage->GetBlobFiles();
  if (!blob_files.empty()) {
    assert(blob_files.front());
    stream << "blob_file_head" << blob_files.front()->GetBlobFileNumber();

    assert(blob_files.back());
    stream << "blob_file_tail" << blob_files.back()->GetBlobFileNumber();
  }

  stream << "immutable_memtables" << cfd_->imm()->NumNotFlushed();

  if (measure_io_stats_) {
    if (prev_perf_level != PerfLevel::kEnableTime) {
      SetPerfLevel(prev_perf_level);
    }
    stream << "file_write_nanos" << (IOSTATS(write_nanos) - prev_write_nanos);
    stream << "file_range_sync_nanos"
           << (IOSTATS(range_sync_nanos) - prev_range_sync_nanos);
    stream << "file_fsync_nanos" << (IOSTATS(fsync_nanos) - prev_fsync_nanos);
    stream << "file_prepare_write_nanos"
           << (IOSTATS(prepare_write_nanos) - prev_prepare_write_nanos);
    stream << "file_cpu_write_nanos"
           << (IOSTATS(cpu_write_nanos) - prev_cpu_write_nanos);
    stream << "file_cpu_read_nanos"
           << (IOSTATS(cpu_read_nanos) - prev_cpu_read_nanos);
  }

  return s;
}

void FlushJob::Cancel() {
  db_mutex_->AssertHeld();
  assert(base_ != nullptr);
  base_->Unref();
}

Status FlushJob::MemPurge() {
  Status s;
  db_mutex_->AssertHeld();
  // Delta lifecycle jobs always materialize survivors through WriteLevel0Table.
  assert(!cfd_->ioptions()->enable_delta_local_lifecycle);
  db_mutex_->Unlock();
  assert(!mems_.empty());

  // Measure purging time.
  const uint64_t start_micros = clock_->NowMicros();
  const uint64_t start_cpu_micros = clock_->CPUMicros();

  MemTable* new_mem = nullptr;
  // For performance/log investigation purposes:
  // look at how much useful payload we harvest in the new_mem.
  // This value is then printed to the DB log.
  double new_mem_capacity = 0.0;

  // Create two iterators, one for the memtable data (contains
  // info from puts + deletes), and one for the memtable
  // Range Tombstones (from DeleteRanges).
  ReadOptions ro;
  ro.total_order_seek = true;
  Arena arena;
  std::vector<InternalIterator*> memtables;
  std::vector<std::unique_ptr<FragmentedRangeTombstoneIterator>>
      range_del_iters;
  for (MemTable* m : mems_) {
    memtables.push_back(m->NewIterator(ro, &arena));
    auto* range_del_iter = m->NewRangeTombstoneIterator(
        ro, kMaxSequenceNumber, true /* immutable_memtable */);
    if (range_del_iter != nullptr) {
      range_del_iters.emplace_back(range_del_iter);
    }
  }

  assert(!memtables.empty());
  SequenceNumber first_seqno = kMaxSequenceNumber;
  SequenceNumber earliest_seqno = kMaxSequenceNumber;
  // Pick first and earliest seqno as min of all first_seqno
  // and earliest_seqno of the mempurged memtables.
  for (const auto& mem : mems_) {
    first_seqno = mem->GetFirstSequenceNumber() < first_seqno
                      ? mem->GetFirstSequenceNumber()
                      : first_seqno;
    earliest_seqno = mem->GetEarliestSequenceNumber() < earliest_seqno
                         ? mem->GetEarliestSequenceNumber()
                         : earliest_seqno;
  }

  ScopedArenaIterator iter(
      NewMergingIterator(&(cfd_->internal_comparator()), memtables.data(),
                         static_cast<int>(memtables.size()), &arena));

  auto* ioptions = cfd_->ioptions();

  // Place iterator at the First (meaning most recent) key node.
  iter->SeekToFirst();
  const std::string* const full_history_ts_low = &(cfd_->GetFullHistoryTsLow());
  std::unique_ptr<CompactionRangeDelAggregator> range_del_agg(
      new CompactionRangeDelAggregator(&(cfd_->internal_comparator()),
                                       existing_snapshots_,
                                       full_history_ts_low));
  for (auto& rd_iter : range_del_iters) {
    range_del_agg->AddTombstones(std::move(rd_iter));
  }

  // If there is valid data in the memtable,
  // or at least range tombstones, copy over the info
  // to the new memtable.
  if (iter->Valid() || !range_del_agg->IsEmpty()) {
    // MaxSize is the size of a memtable.
    size_t maxSize = mutable_cf_options_.write_buffer_size;
    std::unique_ptr<CompactionFilter> compaction_filter;
    if (ioptions->compaction_filter_factory != nullptr &&
        ioptions->compaction_filter_factory->ShouldFilterTableFileCreation(
            TableFileCreationReason::kFlush)) {
      CompactionFilter::Context ctx;
      ctx.is_full_compaction = false;
      ctx.is_manual_compaction = false;
      ctx.column_family_id = cfd_->GetID();
      ctx.reason = TableFileCreationReason::kFlush;
      compaction_filter =
          ioptions->compaction_filter_factory->CreateCompactionFilter(ctx);
      if (compaction_filter != nullptr &&
          !compaction_filter->IgnoreSnapshots()) {
        s = Status::NotSupported(
            "CompactionFilter::IgnoreSnapshots() = false is not supported "
            "anymore.");
        return s;
      }
    }

    new_mem = new MemTable((cfd_->internal_comparator()), *(cfd_->ioptions()),
                           mutable_cf_options_, cfd_->write_buffer_mgr(),
                           earliest_seqno, cfd_->GetID());
    assert(new_mem != nullptr);

    Env* env = db_options_.env;
    assert(env);
    MergeHelper merge(
        env, (cfd_->internal_comparator()).user_comparator(),
        (ioptions->merge_operator).get(), compaction_filter.get(),
        ioptions->logger, true /* internal key corruption is not ok */,
        existing_snapshots_.empty() ? 0 : existing_snapshots_.back(),
        snapshot_checker_);
    assert(job_context_);
    SequenceNumber job_snapshot_seq = job_context_->GetJobSnapshotSequence();
    const std::atomic<bool> kManualCompactionCanceledFalse{false};
    CompactionIterator c_iter(
        iter.get(), (cfd_->internal_comparator()).user_comparator(), &merge,
        kMaxSequenceNumber, &existing_snapshots_,
        earliest_write_conflict_snapshot_, job_snapshot_seq, snapshot_checker_,
        env, ShouldReportDetailedTime(env, ioptions->stats),
        true /* internal key corruption is not ok */, range_del_agg.get(),
        nullptr, ioptions->allow_data_in_errors,
        ioptions->enforce_single_del_contracts,
        /*manual_compaction_canceled=*/kManualCompactionCanceledFalse,
        /*compaction=*/nullptr, compaction_filter.get(),
        /*shutting_down=*/nullptr, ioptions->info_log, full_history_ts_low);

    if (cfd_->GetName() == "delta" &&
        !ioptions->enable_delta_cf_acceleration) {
      c_iter.UseBaselineDeltaSnapshotChecks();
    }

    // Set earliest sequence number in the new memtable
    // to be equal to the earliest sequence number of the
    // memtable being flushed (See later if there is a need
    // to update this number!).
    new_mem->SetEarliestSequenceNumber(earliest_seqno);
    // Likewise for first seq number.
    new_mem->SetFirstSequenceNumber(first_seqno);
    SequenceNumber new_first_seqno = kMaxSequenceNumber;

    c_iter.SeekToFirst();

    // Key transfer
    for (; c_iter.Valid(); c_iter.Next()) {
      const ParsedInternalKey ikey = c_iter.ikey();
      const Slice value = c_iter.value();
      new_first_seqno =
          ikey.sequence < new_first_seqno ? ikey.sequence : new_first_seqno;

      // Should we update "OldestKeyTime" ???? -> timestamp appear
      // to still be an "experimental" feature.
      s = new_mem->Add(
          ikey.sequence, ikey.type, ikey.user_key, value,
          nullptr,   // KV protection info set as nullptr since it
                     // should only be useful for the first add to
                     // the original memtable.
          false,     // : allow concurrent_memtable_writes_
                     // Not seen as necessary for now.
          nullptr,   // get_post_process_info(m) must be nullptr
                     // when concurrent_memtable_writes is switched off.
          nullptr);  // hint, only used when concurrent_memtable_writes_
                     // is switched on.
      if (!s.ok()) {
        break;
      }

      // If new_mem has size greater than maxSize,
      // then rollback to regular flush operation,
      // and destroy new_mem.
      if (new_mem->ApproximateMemoryUsage() > maxSize) {
        s = Status::Aborted("Mempurge filled more than one memtable.");
        new_mem_capacity = 1.0;
        break;
      }
    }

    // Check status and propagate
    // potential error status from c_iter
    if (!s.ok()) {
      c_iter.status().PermitUncheckedError();
    } else if (!c_iter.status().ok()) {
      s = c_iter.status();
    }

    // Range tombstone transfer.
    if (s.ok()) {
      auto range_del_it = range_del_agg->NewIterator();
      for (range_del_it->SeekToFirst(); range_del_it->Valid();
           range_del_it->Next()) {
        auto tombstone = range_del_it->Tombstone();
        new_first_seqno =
            tombstone.seq_ < new_first_seqno ? tombstone.seq_ : new_first_seqno;
        s = new_mem->Add(
            tombstone.seq_,        // Sequence number
            kTypeRangeDeletion,    // KV type
            tombstone.start_key_,  // Key is start key.
            tombstone.end_key_,    // Value is end key.
            nullptr,               // KV protection info set as nullptr since it
                                   // should only be useful for the first add to
                                   // the original memtable.
            false,                 // : allow concurrent_memtable_writes_
                                   // Not seen as necessary for now.
            nullptr,               // get_post_process_info(m) must be nullptr
                      // when concurrent_memtable_writes is switched off.
            nullptr);  // hint, only used when concurrent_memtable_writes_
                       // is switched on.

        if (!s.ok()) {
          break;
        }

        // If new_mem has size greater than maxSize,
        // then rollback to regular flush operation,
        // and destroy new_mem.
        if (new_mem->ApproximateMemoryUsage() > maxSize) {
          s = Status::Aborted(Slice("Mempurge filled more than one memtable."));
          new_mem_capacity = 1.0;
          break;
        }
      }
    }

    // If everything happened smoothly and new_mem contains valid data,
    // decide if it is flushed to storage or kept in the imm()
    // memtable list (memory).
    if (s.ok() && (new_first_seqno != kMaxSequenceNumber)) {
      // Rectify the first sequence number, which (unlike the earliest seq
      // number) needs to be present in the new memtable.
      new_mem->SetFirstSequenceNumber(new_first_seqno);

      // The new_mem is added to the list of immutable memtables
      // only if it filled at less than 100% capacity and isn't flagged
      // as in need of being flushed.
      if (new_mem->ApproximateMemoryUsage() < maxSize &&
          !(new_mem->ShouldFlushNow())) {
        // Construct fragmented memtable range tombstones without mutex
        new_mem->ConstructFragmentedRangeTombstones();
        db_mutex_->Lock();
        uint64_t new_mem_id = mems_[0]->GetID();

        new_mem->SetID(new_mem_id);
        new_mem->SetNextLogNumber(mems_[0]->GetNextLogNumber());

        // This addition will not trigger another flush, because
        // we do not call SchedulePendingFlush().
        cfd_->imm()->Add(new_mem, &job_context_->memtables_to_free);
        new_mem->Ref();
        // Piggyback FlushJobInfo on the first flushed memtable.
        db_mutex_->AssertHeld();
        meta_.fd.file_size = 0;
        mems_[0]->SetFlushJobInfo(GetFlushJobInfo());
        db_mutex_->Unlock();
      } else {
        s = Status::Aborted(Slice("Mempurge filled more than one memtable."));
        new_mem_capacity = 1.0;
        if (new_mem) {
          job_context_->memtables_to_free.push_back(new_mem);
        }
      }
    } else {
      // In this case, the newly allocated new_mem is empty.
      assert(new_mem != nullptr);
      job_context_->memtables_to_free.push_back(new_mem);
    }
  }

  // Reacquire the mutex for WriteLevel0 function.
  db_mutex_->Lock();

  // If mempurge successful, don't write input tables to level0,
  // but write any full output table to level0.
  if (s.ok()) {
    TEST_SYNC_POINT("DBImpl::FlushJob:MemPurgeSuccessful");
  } else {
    TEST_SYNC_POINT("DBImpl::FlushJob:MemPurgeUnsuccessful");
  }
  const uint64_t micros = clock_->NowMicros() - start_micros;
  const uint64_t cpu_micros = clock_->CPUMicros() - start_cpu_micros;
  ROCKS_LOG_INFO(db_options_.info_log,
                 "[%s] [JOB %d] Mempurge lasted %" PRIu64
                 " microseconds, and %" PRIu64
                 " cpu "
                 "microseconds. Status is %s ok. Perc capacity: %f\n",
                 cfd_->GetName().c_str(), job_context_->job_id, micros,
                 cpu_micros, s.ok() ? "" : "not", new_mem_capacity);

  return s;
}

bool FlushJob::MemPurgeDecider(double threshold) {
  // Never trigger mempurge if threshold is not a strictly positive value.
  if (!(threshold > 0.0)) {
    return false;
  }
  if (threshold > (1.0 * mems_.size())) {
    return true;
  }
  // Payload and useful_payload (in bytes).
  // The useful payload ratio of a given MemTable
  // is estimated to be useful_payload/payload.
  uint64_t payload = 0, useful_payload = 0, entry_size = 0;

  // Local variables used repetitively inside the for-loop
  // when iterating over the sampled entries.
  Slice key_slice, value_slice;
  ParsedInternalKey res;
  SnapshotImpl min_snapshot;
  std::string vget;
  Status mget_s, parse_s;
  MergeContext merge_context;
  SequenceNumber max_covering_tombstone_seq = 0, sqno = 0,
                 min_seqno_snapshot = 0;
  bool get_res, can_be_useful_payload, not_in_next_mems;

  // If estimated_useful_payload is > threshold,
  // then flush to storage, else MemPurge.
  double estimated_useful_payload = 0.0;
  // Cochran formula for determining sample size.
  // 95% confidence interval, 7% precision.
  //    n0 = (1.96*1.96)*0.25/(0.07*0.07) = 196.0
  double n0 = 196.0;
  ReadOptions ro;
  ro.total_order_seek = true;

  // Iterate over each memtable of the set.
  for (auto mem_iter = std::begin(mems_); mem_iter != std::end(mems_);
       mem_iter++) {
    MemTable* mt = *mem_iter;

    // Else sample from the table.
    uint64_t nentries = mt->num_entries();
    // Corrected Cochran formula for small populations
    // (converges to n0 for large populations).
    uint64_t target_sample_size =
        static_cast<uint64_t>(ceil(n0 / (1.0 + (n0 / nentries))));
    std::unordered_set<const char*> sentries = {};
    // Populate sample entries set.
    mt->UniqueRandomSample(target_sample_size, &sentries);
    TEST_SYNC_POINT_CALLBACK("FlushJob::MemPurgeSample", &sentries);

    // Estimate the garbage ratio by comparing if
    // each sample corresponds to a valid entry.
    for (const char* ss : sentries) {
      key_slice = GetLengthPrefixedSlice(ss);
      parse_s = ParseInternalKey(key_slice, &res, true /*log_err_key*/);
      if (!parse_s.ok()) {
        ROCKS_LOG_WARN(db_options_.info_log,
                       "Memtable Decider: ParseInternalKey did not parse "
                       "key_slice %s successfully.",
                       key_slice.data());
      }

      // Size of the entry is "key size (+ value size if KV entry)"
      entry_size = key_slice.size();
      if (res.type == kTypeValue) {
        value_slice =
            GetLengthPrefixedSlice(key_slice.data() + key_slice.size());
        entry_size += value_slice.size();
      }

      // Count entry bytes as payload.
      payload += entry_size;

      LookupKey lkey(res.user_key, kMaxSequenceNumber);

      // Paranoia: zero out these values just in case.
      max_covering_tombstone_seq = 0;
      sqno = 0;

      // Pick the oldest existing snapshot that is more recent
      // than the sequence number of the sampled entry.
      min_seqno_snapshot = kMaxSequenceNumber;
      for (SequenceNumber seq_num : existing_snapshots_) {
        if (seq_num > res.sequence && seq_num < min_seqno_snapshot) {
          min_seqno_snapshot = seq_num;
        }
      }
      min_snapshot.number_ = min_seqno_snapshot;
      ro.snapshot =
          min_seqno_snapshot < kMaxSequenceNumber ? &min_snapshot : nullptr;

      // Estimate if the sample entry is valid or not.
      get_res = mt->Get(lkey, &vget, /*columns=*/nullptr, /*timestamp=*/nullptr,
                        &mget_s, &merge_context, &max_covering_tombstone_seq,
                        &sqno, ro, true /* immutable_memtable */);
      if (!get_res) {
        ROCKS_LOG_WARN(
            db_options_.info_log,
            "Memtable Get returned false when Get(sampled entry). "
            "Yet each sample entry should exist somewhere in the memtable, "
            "unrelated to whether it has been deleted or not.");
      }

      // TODO(bjlemaire): evaluate typeMerge.
      // This is where the sampled entry is estimated to be
      // garbage or not. Note that this is a garbage *estimation*
      // because we do not include certain items such as
      // CompactionFitlers triggered at flush, or if the same delete
      // has been inserted twice or more in the memtable.

      // Evaluate if the entry can be useful payload
      // Situation #1: entry is a KV entry, was found in the memtable mt
      //               and the sequence numbers match.
      can_be_useful_payload = (res.type == kTypeValue) && get_res &&
                              mget_s.ok() && (sqno == res.sequence);

      // Situation #2: entry is a delete entry, was found in the memtable mt
      //               (because gres==true) and no valid KV entry is found.
      //               (note: duplicate delete entries are also taken into
      //               account here, because the sequence number 'sqno'
      //               in memtable->Get(&sqno) operation is set to be equal
      //               to the most recent delete entry as well).
      can_be_useful_payload |=
          ((res.type == kTypeDeletion) || (res.type == kTypeSingleDeletion)) &&
          mget_s.IsNotFound() && get_res && (sqno == res.sequence);

      // If there is a chance that the entry is useful payload
      // Verify that the entry does not appear in the following memtables
      // (memtables with greater memtable ID/larger sequence numbers).
      if (can_be_useful_payload) {
        not_in_next_mems = true;
        for (auto next_mem_iter = mem_iter + 1;
             next_mem_iter != std::end(mems_); next_mem_iter++) {
          if ((*next_mem_iter)
                  ->Get(lkey, &vget, /*columns=*/nullptr, /*timestamp=*/nullptr,
                        &mget_s, &merge_context, &max_covering_tombstone_seq,
                        &sqno, ro, true /* immutable_memtable */)) {
            not_in_next_mems = false;
            break;
          }
        }
        if (not_in_next_mems) {
          useful_payload += entry_size;
        }
      }
    }
    if (payload > 0) {
      // We use the estimated useful payload ratio to
      // evaluate how many of the memtable bytes are useful bytes.
      estimated_useful_payload +=
          (mt->ApproximateMemoryUsage()) * (useful_payload * 1.0 / payload);

      ROCKS_LOG_DEBUG(db_options_.info_log,
                     "Mempurge sampling [CF %s] - found garbage ratio from "
                     "sampling: %f. Threshold is %f\n",
                     cfd_->GetName().c_str(),
                     (payload - useful_payload) * 1.0 / payload, threshold);
    } else {
      ROCKS_LOG_WARN(db_options_.info_log,
                     "Mempurge sampling: null payload measured, and collected "
                     "sample size is %zu\n.",
                     sentries.size());
    }
  }
  // We convert the total number of useful payload bytes
  // into the proportion of memtable necessary to store all these bytes.
  // We compare this proportion with the threshold value.
  return ((estimated_useful_payload / mutable_cf_options_.write_buffer_size) <
          threshold);
}

Status FlushJob::WriteLevel0Table() {
  AutoThreadOperationStageUpdater stage_updater(
      ThreadStatus::STAGE_FLUSH_WRITE_L0);
  db_mutex_->AssertHeld();
  const uint64_t start_micros = clock_->NowMicros();
  const uint64_t start_cpu_micros = clock_->CPUMicros();
  uint64_t parallel_cpu_micros = 0;
  Status s;

  // Capture under DB mutex: a concurrent flush must not hide older input
  // generations from the proof. New mutable/immutable generations are newer
  // than this complete input prefix and cannot require its deletion markers.
  const bool delta_reclaim_covers_older_memtables =
      cfd_->ioptions()->enable_delta_local_lifecycle &&
      std::any_of(
          mems_.begin(), mems_.end(),
          [](const MemTable* mem) { return mem->num_deletes() != 0; }) &&
      mems_.size() == static_cast<size_t>(cfd_->imm()->NumNotFlushed()) &&
      !cfd_->ioptions()->allow_ingest_behind &&
      cfd_->user_comparator() == BytewiseComparator() &&
      cfd_->ioptions()->compaction_filter_factory == nullptr &&
      std::all_of(mems_.begin(), mems_.end(), [](const MemTable* mem) {
        return mem->SupportsDirectConsume() && !mem->HasRangeDeletions();
      });

  SequenceNumber smallest_seqno = mems_.front()->GetEarliestSequenceNumber();
  if (!db_impl_seqno_time_mapping_.Empty()) {
    // make a local copy, as the seqno_time_mapping from db_impl is not thread
    // safe, which will be used while not holding the db_mutex.
    seqno_to_time_mapping_ = db_impl_seqno_time_mapping_.Copy(smallest_seqno);
  }

  std::vector<BlobFileAddition> blob_file_additions;

  // Reserve numbers while the job owns the DB mutex. Both outputs belong to
  // this one immutable prefix and are published by the same VersionEdit.
  const bool separate_consumes =
      cfd_->ioptions()->enable_delta_local_lifecycle &&
      cfd_->user_comparator() == BytewiseComparator();
  std::vector<std::array<char, 16>> scanned_cus;
  if (separate_consumes) {
    consume_meta_.fd = FileDescriptor(versions_->NewFileNumber(), 0, 0);
    consume_meta_.epoch_number = cfd_->NewEpochNumber();
    scanned_cus.reserve(cfd_->delta_scan_previews.size());
    for (const auto& preview : cfd_->delta_scan_previews) {
      scanned_cus.push_back(preview.cu);
    }
    std::sort(scanned_cus.begin(), scanned_cus.end());
  }

  {
    auto write_hint = cfd_->CalculateSSTWriteHint(0);
    Env::IOPriority io_priority = GetRateLimiterPriorityForWrite();
    db_mutex_->Unlock();
    if (log_buffer_) {
      log_buffer_->FlushBufferToLog();
    }
    // memtables and range_del_iters store internal iterators over each data
    // memtable and its associated range deletion memtable, respectively, at
    // corresponding indexes.
    std::vector<InternalIterator*> memtables;
    std::vector<std::unique_ptr<FragmentedRangeTombstoneIterator>>
        range_del_iters;
    ReadOptions ro;
    ro.total_order_seek = true;
    Arena arena;
    std::vector<MemTableRep::ConsumeRun> direct_consume_spans;
    std::vector<std::array<char, 16>> consume_conflicts;
    // Delta reclaim now installs through the ordinary flush protocol too.
    // Keep consume spans encoded through this path instead of expanding them
    // into per-key deletion iterators solely because maintenance requested it.
    // The same snapshot, terminal-state and older-generation proofs below
    // still control filtering and elision; the flush reason grants nothing.
    bool direct_consume =
        !mems_.empty() &&
        full_history_ts_low_.empty() &&
        cfd_->ioptions()->compaction_filter_factory == nullptr &&
        cfd_->ioptions()->merge_operator == nullptr &&
        !mutable_cf_options_.paranoid_file_checks;
    uint64_t folded_consume_entries = 0;
    auto collect_consume_runs = [&]() {
      for (MemTable* mem : mems_) {
        if (mem->HasRangeDeletions() || !mem->SupportsDirectConsume()) {
          return false;
        }
        std::vector<MemTableRep::ConsumeRun> local;
        if (!mem->GetConsumeRuns(&local)) {
          return false;
        }
        direct_consume_spans.insert(direct_consume_spans.end(), local.begin(),
                                    local.end());
      }
      return true;
    };
    if (direct_consume) {
      direct_consume = collect_consume_runs();
      if (direct_consume && !direct_consume_spans.empty()) {
        folded_consume_entries = FoldDeltaConsumeHistory(
            &direct_consume_spans, existing_snapshots_, snapshot_checker_,
            job_context_->GetJobSnapshotSequence());
        direct_consume = OrderDeltaConsumeSpans(&direct_consume_spans);
        if (!direct_consume && separate_consumes) {
          // The compatibility stream reads the original history. Rebuild its
          // partition before counting folds or dropping any DATA.
          direct_consume_spans.clear();
          folded_consume_entries = 0;
          direct_consume = collect_consume_runs() &&
              OrderDeltaConsumeSpans(&direct_consume_spans, &consume_conflicts);
          if (direct_consume && !direct_consume_spans.empty()) {
            auto folded = direct_consume_spans;
            const auto removed = FoldDeltaConsumeHistory(
                &folded, existing_snapshots_, snapshot_checker_,
                job_context_->GetJobSnapshotSequence());
            if (removed != 0 && OrderDeltaConsumeSpans(&folded)) {
              direct_consume_spans.swap(folded);
              folded_consume_entries = removed;
            }
          }
        }
      }
    }
    uint64_t total_num_entries = 0, total_num_deletes = 0;
    uint64_t total_data_size = 0;
    size_t total_memory_usage = 0;
    const bool log_flush_details =
        event_logger_->IsEnabled(InfoLogLevel::DEBUG_LEVEL);
    // Used for testing:
    uint64_t mems_size = mems_.size();
    (void)mems_size;  // avoids unused variable error when
                      // TEST_SYNC_POINT_CALLBACK not used.
    TEST_SYNC_POINT_CALLBACK("FlushJob::WriteLevel0Table:num_memtables",
                             &mems_size);
    assert(job_context_);
    for (MemTable* m : mems_) {
      ROCKS_LOG_DEBUG(
          db_options_.info_log,
          "[%s] [JOB %d] Flushing memtable with next log file: %" PRIu64 "\n",
          cfd_->GetName().c_str(), job_context_->job_id, m->GetNextLogNumber());
      memtables.push_back(direct_consume ? m->NewDataIterator(ro, &arena)
                                         : m->NewIterator(ro, &arena));
      auto* range_del_iter = m->NewRangeTombstoneIterator(
          ro, kMaxSequenceNumber, true /* immutable_memtable */);
      if (range_del_iter != nullptr) {
        range_del_iters.emplace_back(range_del_iter);
      }
      total_num_entries += m->num_entries();
      total_data_size += m->get_data_size();
      if (log_flush_details) {
        total_num_deletes += m->num_deletes();
        total_memory_usage += m->ApproximateMemoryUsage();
      }
    }

    if (log_flush_details) {
      event_logger_->Log(InfoLogLevel::DEBUG_LEVEL)
          << "job" << job_context_->job_id << "event" << "flush_started"
          << "num_memtables" << mems_.size() << "num_entries"
          << total_num_entries << "num_deletes" << total_num_deletes
          << "total_data_size" << total_data_size << "memory_usage"
          << total_memory_usage << "flush_reason"
          << GetFlushReasonString(flush_reason_);
    }

    {
      ScopedArenaIterator iter(
          NewMergingIterator(&cfd_->internal_comparator(), memtables.data(),
                             static_cast<int>(memtables.size()), &arena));
      ROCKS_LOG_DEBUG(db_options_.info_log,
                     "[%s] [JOB %d] Level-0 flush table #%" PRIu64 ": started",
                     cfd_->GetName().c_str(), job_context_->job_id,
                     meta_.fd.GetNumber());

      TEST_SYNC_POINT_CALLBACK("FlushJob::WriteLevel0Table:output_compression",
                               &output_compression_);
      int64_t _current_time = 0;
      auto status = clock_->GetCurrentTime(&_current_time);
      // Safe to proceed even if GetCurrentTime fails. So, log and proceed.
      if (!status.ok()) {
        ROCKS_LOG_WARN(
            db_options_.info_log,
            "Failed to get current time to populate creation_time property. "
            "Status: %s",
            status.ToString().c_str());
      }
      const uint64_t current_time = static_cast<uint64_t>(_current_time);

      uint64_t oldest_key_time = mems_.front()->ApproximateOldestKeyTime();

      // It's not clear whether oldest_key_time is always available. In case
      // it is not available, use current_time.
      uint64_t oldest_ancester_time = std::min(current_time, oldest_key_time);

      TEST_SYNC_POINT_CALLBACK(
          "FlushJob::WriteLevel0Table:oldest_ancester_time",
          &oldest_ancester_time);
      meta_.oldest_ancester_time = oldest_ancester_time;
      meta_.file_creation_time = current_time;

      uint64_t num_input_entries = 0;
      uint64_t memtable_payload_bytes = 0;
      uint64_t memtable_garbage_bytes = 0;
      IOStatus io_s;

      const std::string* const full_history_ts_low =
          (full_history_ts_low_.empty()) ? nullptr : &full_history_ts_low_;
      TableBuilderOptions tboptions(
          *cfd_->ioptions(), mutable_cf_options_, cfd_->internal_comparator(),
          cfd_->int_tbl_prop_collector_factories(), output_compression_,
          mutable_cf_options_.compression_opts, cfd_->GetID(), cfd_->GetName(),
          0 /* level */, false /* is_bottommost */,
          TableFileCreationReason::kFlush, oldest_key_time, current_time,
          db_id_, db_session_id_, 0 /* target_file_size */,
          meta_.fd.GetNumber());
      const SequenceNumber job_snapshot_seq =
          job_context_->GetJobSnapshotSequence();
      if (separate_consumes && direct_consume) {
        // One coverage view spans every DATA output. A blocked history in an
        // earlier chunk must still retain its consume in the final output.
        DeltaMemtableReclaimFilter reclaim(
            &direct_consume_spans, existing_snapshots_, snapshot_checker_,
            job_snapshot_seq, true);
        struct DataOutput {
          FileMetaData metadata;
          TableProperties properties;
          uint64_t input_entries = 0;
          uint64_t payload = 0;
          uint64_t garbage = 0;
        };
        bool first_output = true;
        const auto prepare_output = [&](DataOutput* output) {
          if (first_output) {
            output->metadata = meta_;
          } else {
            output->metadata.fd = FileDescriptor(versions_->NewFileNumber(), 0, 0);
            output->metadata.epoch_number = meta_.epoch_number;
            output->metadata.oldest_ancester_time = oldest_ancester_time;
            output->metadata.file_creation_time = current_time;
          }
          first_output = false;
        };
        const auto collect_output = [&](DataOutput* output) {
          num_input_entries += output->input_entries;
          memtable_payload_bytes += output->payload;
          memtable_garbage_bytes += output->garbage;
          if (output->metadata.fd.GetNumber() == meta_.fd.GetNumber()) {
            meta_ = std::move(output->metadata);
            table_properties_ = std::move(output->properties);
          } else {
            extra_data_outputs_.emplace_back(std::move(output->metadata),
                                             std::move(output->properties));
          }
        };
        auto data_compression_opts = mutable_cf_options_.compression_opts;
        const auto data_compression = SelectDeltaDataCompression(
            output_compression_, &data_compression_opts,
            /*sample_dictionary=*/total_data_size >= (16U << 20));
        SequenceNumber delta_flush_min_sequence = kMaxSequenceNumber;
        for (auto* mem : mems_) {
          const auto first = mem->GetEarliestSequenceNumber();
          delta_flush_min_sequence = std::min(
              delta_flush_min_sequence,
              first == kMaxSequenceNumber ? SequenceNumber{0} : first);
        }
        const auto build_data = [&](
            DeltaCuFlushWindow* input, DataOutput* output,
            DeltaMemtableReclaimFilter* filter,
            std::vector<BlobFileAddition>* blobs, IOStatus* io_status) {
          TableBuilderOptions output_options(
              *cfd_->ioptions(), mutable_cf_options_, cfd_->internal_comparator(),
              cfd_->int_tbl_prop_collector_factories(), data_compression,
              data_compression_opts, cfd_->GetID(), cfd_->GetName(),
              0, false, TableFileCreationReason::kFlush, oldest_key_time,
              current_time, db_id_, db_session_id_, 0,
              output->metadata.fd.GetNumber());
          return BuildTable(
              dbname_, versions_, db_options_, output_options, file_options_,
              cfd_->table_cache(), input, {}, &output->metadata, blobs,
              existing_snapshots_, earliest_write_conflict_snapshot_,
              job_snapshot_seq, snapshot_checker_,
              mutable_cf_options_.paranoid_file_checks, cfd_->internal_stats(),
              io_status, io_tracer_, BlobFileCreationReason::kFlush,
              seqno_to_time_mapping_, event_logger_, job_context_->job_id,
              io_priority, &output->properties, write_hint, full_history_ts_low,
              blob_callback_, base_, &output->input_entries, &output->payload,
              &output->garbage, &direct_consume_spans, false, 0, filter, true,
              input->OutputBytes(), delta_flush_min_sequence);
        };
        const uint64_t target = mutable_cf_options_.target_file_size_base;
        const auto windows =
            PlanDeltaFlushWindows(mems_, std::max(uint64_t{1}, target),
                                  scanned_cus);
        size_t next_window = 0;
        const auto planned_start = [&]() -> const std::string& {
          return windows[next_window];
        };
        const auto planned_limit = [&]() -> Slice {
          return next_window + 1 == windows.size() ? Slice()
                                                  : Slice(windows[next_window + 1]);
        };
        if (!windows.empty()) {
          TEST_SYNC_POINT("FlushJob::DeltaCuDirectoryPlan");
        }
        DeltaFlushWorkerReservation workers(
            target != 0 && total_data_size / target >= 2 &&
            !mutable_cf_options_.enable_blob_files);
        DeltaCuFlushWindow window(iter.get(), target, &cfd_->internal_comparator());
        const auto more = [&]() {
          return windows.empty() ? window.More() : next_window < windows.size();
        };
        while (s.ok() && more()) {
          if (workers.count() == 0) {
            DataOutput output;
            prepare_output(&output);
            if (windows.empty()) {
              window.Begin();
              s = build_data(&window, &output, &reclaim, &blob_file_additions,
                             &io_s);
            } else {
              DeltaCuFlushWindow range(iter.get(), &cfd_->internal_comparator(),
                                       planned_start(), planned_limit());
              ++next_window;
              s = build_data(&range, &output, &reclaim, &blob_file_additions,
                             &io_s);
            }
            collect_output(&output);
            continue;
          }

          struct Task {
            std::string first, limit;
            DataOutput output;
            Status status;
            uint64_t cpu_micros = 0;
            uint64_t bytes_written = 0;
            uint64_t write_nanos = 0;
            uint64_t range_sync_nanos = 0;
            uint64_t fsync_nanos = 0;
            uint64_t prepare_write_nanos = 0;
            std::unique_ptr<DeltaMemtableReclaimFilter> filter;
          };
          std::array<Task, 3> tasks;
          unsigned task_count = 0;
          // Each task owns complete CUs and reopens the same pinned inputs.
          while (task_count <= workers.count() && more()) {
            auto& task = tasks[task_count++];
            if (windows.empty()) {
              task.first = iter->key().ToString();
              window.Begin();
              while (window.Valid()) window.Next();
              if (window.More()) task.limit = iter->key().ToString();
            } else {
              task.first = planned_start();
              task.limit = planned_limit().ToString();
              ++next_window;
            }
            prepare_output(&task.output);
          }
          if (!window.status().ok()) {
            s = window.status();
            break;
          }
          const auto perf_level = GetPerfLevel();
          const auto build_window = [&](Task& task, bool background) {
            if (background) SetPerfLevel(perf_level);
            const uint64_t cpu_start = clock_->CPUMicros();
            Arena local_arena;
            std::vector<InternalIterator*> data_inputs;
            data_inputs.reserve(mems_.size());
            for (auto* mem : mems_) {
              data_inputs.push_back(mem->NewDataIterator(ro, &local_arena));
            }
            ScopedArenaIterator data_iter(NewMergingIterator(
                &cfd_->internal_comparator(), data_inputs.data(),
                static_cast<int>(data_inputs.size()), &local_arena));
            DeltaCuFlushWindow range(data_iter.get(), &cfd_->internal_comparator(),
                                     task.first, task.limit);
            IOStatus task_io;
            task.status = build_data(&range, &task.output,
                                     background ? task.filter.get() : &reclaim,
                                     nullptr, &task_io);
            assert(!task.status.ok() || task_io.ok());
            task_io.PermitUncheckedError();
            if (background) {
              task.cpu_micros = clock_->CPUMicros() - cpu_start;
              task.bytes_written = IOSTATS(bytes_written);
              task.write_nanos = IOSTATS(write_nanos);
              task.range_sync_nanos = IOSTATS(range_sync_nanos);
              task.fsync_nanos = IOSTATS(fsync_nanos);
              task.prepare_write_nanos = IOSTATS(prepare_write_nanos);
            }
          };
          if (task_count > 1) {
            TEST_SYNC_POINT("FlushJob::DeltaCuParallelBuild");
          }
          std::vector<port::Thread> threads;
          threads.reserve(task_count - 1);
          for (unsigned i = 1; i < task_count; ++i) {
            tasks[i].filter =
                std::make_unique<DeltaMemtableReclaimFilter>(reclaim);
            threads.emplace_back([&, i]() {
              auto cleanup = MakeThreadCleanupScopeGuard();
              build_window(tasks[i], true);
            });
          }
          build_window(tasks[0], false);
          for (auto& thread : threads) thread.join();
          for (unsigned i = 0; i < task_count; ++i) {
            auto& task = tasks[i];
            if (task.filter) reclaim.MergeBlockedRuns(*task.filter);
            parallel_cpu_micros += task.cpu_micros;
            IOSTATS_ADD(bytes_written, task.bytes_written);
            IOSTATS_ADD(write_nanos, task.write_nanos);
            IOSTATS_ADD(range_sync_nanos, task.range_sync_nanos);
            IOSTATS_ADD(fsync_nanos, task.fsync_nanos);
            IOSTATS_ADD(prepare_write_nanos, task.prepare_write_nanos);
            if (s.ok()) s = task.status;
            task.status.PermitUncheckedError();
            collect_output(&task.output);
          }
        }
        if (s.ok()) s = window.status();
        if (s.ok() && !direct_consume_spans.empty()) {
          consume_meta_.oldest_ancester_time = oldest_ancester_time;
          consume_meta_.file_creation_time = current_time;
          TableBuilderOptions consume_options(
              *cfd_->ioptions(), mutable_cf_options_, cfd_->internal_comparator(),
              cfd_->int_tbl_prop_collector_factories(), output_compression_,
              mutable_cf_options_.compression_opts, cfd_->GetID(), cfd_->GetName(),
              0, false, TableFileCreationReason::kFlush, oldest_key_time,
              current_time, db_id_, db_session_id_, 0, consume_meta_.fd.GetNumber());
          std::unique_ptr<InternalIterator> empty(NewEmptyInternalIterator<Slice>());
          uint64_t consume_entries = 0;
          s = BuildTable(
              dbname_, versions_, db_options_, consume_options, file_options_,
              cfd_->table_cache(), empty.get(), {}, &consume_meta_, nullptr,
              existing_snapshots_, earliest_write_conflict_snapshot_,
              job_snapshot_seq, snapshot_checker_,
              mutable_cf_options_.paranoid_file_checks, cfd_->internal_stats(),
              &io_s, io_tracer_, BlobFileCreationReason::kFlush,
              seqno_to_time_mapping_, event_logger_, job_context_->job_id,
              io_priority, &consume_properties_, write_hint, nullptr, nullptr,
              base_, &consume_entries, nullptr, nullptr, &direct_consume_spans,
              delta_reclaim_covers_older_memtables, folded_consume_entries,
              &reclaim);
          num_input_entries += consume_entries;
        }
        if (s.ok() && !consume_conflicts.empty()) {
          TEST_SYNC_POINT("FlushJob::DeltaCuConsumeConflicts");
          ROCKS_LOG_DEBUG(db_options_.info_log,
                         "[%s] [JOB %d] Split Delta consume fallback for %zu CUs",
                         cfd_->GetName().c_str(), job_context_->job_id,
                         consume_conflicts.size());
          std::vector<InternalIterator*> inputs;
          inputs.reserve(mems_.size());
          for (auto* mem : mems_) inputs.push_back(mem->NewConsumeIterator(ro, &arena));
          ScopedArenaIterator consume_iter(NewMergingIterator(
              &cfd_->internal_comparator(), inputs.data(),
              static_cast<int>(inputs.size()), &arena));
          DeltaFlushConsumeConflicts conflicts(consume_iter.get(), consume_conflicts);
          FileMetaData metadata;
          metadata.fd = FileDescriptor(versions_->NewFileNumber(), 0, 0);
          metadata.epoch_number = cfd_->NewEpochNumber();
          metadata.oldest_ancester_time = oldest_ancester_time;
          metadata.file_creation_time = current_time;
          TableProperties properties;
          TableBuilderOptions consume_options(
              *cfd_->ioptions(), mutable_cf_options_, cfd_->internal_comparator(),
              cfd_->int_tbl_prop_collector_factories(), output_compression_,
              mutable_cf_options_.compression_opts, cfd_->GetID(), cfd_->GetName(),
              0, false, TableFileCreationReason::kFlush, oldest_key_time,
              current_time, db_id_, db_session_id_, 0, metadata.fd.GetNumber());
          uint64_t consume_entries = 0;
          s = BuildTable(
              dbname_, versions_, db_options_, consume_options, file_options_,
              cfd_->table_cache(), &conflicts, {}, &metadata, nullptr,
              existing_snapshots_, earliest_write_conflict_snapshot_,
              job_snapshot_seq, snapshot_checker_,
              mutable_cf_options_.paranoid_file_checks, cfd_->internal_stats(),
              &io_s, io_tracer_, BlobFileCreationReason::kFlush,
              seqno_to_time_mapping_, event_logger_, job_context_->job_id,
              io_priority, &properties, write_hint, nullptr, nullptr, base_,
              &consume_entries);
          num_input_entries += consume_entries;
          extra_data_outputs_.emplace_back(std::move(metadata), std::move(properties));
        }
      } else {
        s = BuildTable(
            dbname_, versions_, db_options_, tboptions, file_options_,
            cfd_->table_cache(), iter.get(), std::move(range_del_iters), &meta_,
            &blob_file_additions, existing_snapshots_,
            earliest_write_conflict_snapshot_, job_snapshot_seq,
            snapshot_checker_, mutable_cf_options_.paranoid_file_checks,
            cfd_->internal_stats(), &io_s, io_tracer_,
            BlobFileCreationReason::kFlush, seqno_to_time_mapping_, event_logger_,
            job_context_->job_id, io_priority, &table_properties_, write_hint,
            full_history_ts_low, blob_callback_, base_, &num_input_entries,
            &memtable_payload_bytes, &memtable_garbage_bytes,
            direct_consume ? &direct_consume_spans : nullptr,
            delta_reclaim_covers_older_memtables,
            direct_consume ? folded_consume_entries : 0);
      }
      // TODO: Cleanup io_status in BuildTable and table builders
      assert(!s.ok() || io_s.ok());
      io_s.PermitUncheckedError();
      if (num_input_entries != total_num_entries && s.ok()) {
        std::string msg = "Expected " + std::to_string(total_num_entries) +
                          " entries in memtables, but read " +
                          std::to_string(num_input_entries);
        ROCKS_LOG_WARN(db_options_.info_log, "[%s] [JOB %d] Level-0 flush %s",
                       cfd_->GetName().c_str(), job_context_->job_id,
                       msg.c_str());
        if (db_options_.flush_verify_memtable_count) {
          s = Status::Corruption(msg);
        }
      }
      if (tboptions.reason == TableFileCreationReason::kFlush) {
        TEST_SYNC_POINT("DBImpl::FlushJob:Flush");
        RecordTick(stats_, MEMTABLE_PAYLOAD_BYTES_AT_FLUSH,
                   memtable_payload_bytes);
        RecordTick(stats_, MEMTABLE_GARBAGE_BYTES_AT_FLUSH,
                   memtable_garbage_bytes);
      }
      LogFlush(db_options_.info_log);
    }
    ROCKS_LOG_BUFFER(log_buffer_,
                     "[%s] [JOB %d] Level-0 flush table #%" PRIu64 ": %" PRIu64
                     " bytes %s"
                     "%s",
                     cfd_->GetName().c_str(), job_context_->job_id,
                     meta_.fd.GetNumber(), meta_.fd.GetFileSize(),
                     s.ToString().c_str(),
                     meta_.marked_for_compaction ? " (needs compaction)" : "");

    if (s.ok() && output_file_directory_ != nullptr && sync_output_directory_) {
      s = output_file_directory_->FsyncWithDirOptions(
          IOOptions(), nullptr,
          DirFsyncOptions(DirFsyncOptions::FsyncReason::kNewFileSynced));
    }
    TEST_SYNC_POINT_CALLBACK("FlushJob::WriteLevel0Table", &mems_);
    db_mutex_->Lock();
  }
  base_->Unref();

  // Note that if file_size is zero, the file has been deleted and
  // should not be added to the manifest.
  const bool has_output = meta_.fd.GetFileSize() > 0;

  if (s.ok() && (has_output || !extra_data_outputs_.empty() ||
                 consume_meta_.fd.GetFileSize() > 0)) {
    TEST_SYNC_POINT("DBImpl::FlushJob:SSTFileCreated");
    // if we have more than 1 background thread, then we cannot
    // insert files directly into higher levels because some other
    // threads could be concurrently producing compacted files for
    // that key range.
    // Add file to L0
    if (has_output) edit_->AddFile(0, meta_);
    for (const auto& output : extra_data_outputs_)
      if (output.first.fd.GetFileSize()) edit_->AddFile(0, output.first);
    if (consume_meta_.fd.GetFileSize() > 0) edit_->AddFile(0, consume_meta_);
    edit_->SetBlobFileAdditions(std::move(blob_file_additions));
  }
  // Piggyback FlushJobInfo on the first first flushed memtable.
  mems_[0]->SetFlushJobInfo(has_output ? GetFlushJobInfo() : nullptr);
  for (const auto& output : extra_data_outputs_) {
    if (output.first.fd.GetFileSize())
      mems_[0]->AddFlushJobInfo(GetFlushJobInfo(output.first, output.second));
  }
  if (consume_meta_.fd.GetFileSize() > 0) {
    mems_[0]->AddFlushJobInfo(
        GetFlushJobInfo(consume_meta_, consume_properties_));
  }

  // Note that here we treat flush as level 0 compaction in internal stats
  InternalStats::CompactionStats stats(CompactionReason::kFlush, 1);
  const uint64_t micros = clock_->NowMicros() - start_micros;
  const uint64_t cpu_micros = clock_->CPUMicros() - start_cpu_micros +
                              parallel_cpu_micros;
  stats.micros = micros;
  stats.cpu_micros = cpu_micros;

  ROCKS_LOG_INFO(db_options_.info_log,
                 "[%s] [JOB %d] Flush lasted %" PRIu64
                 " microseconds, and %" PRIu64 " cpu microseconds.\n",
                 cfd_->GetName().c_str(), job_context_->job_id, micros,
                 cpu_micros);

  if (has_output) {
    stats.bytes_written = meta_.fd.GetFileSize();
    stats.num_output_files = 1;
  }
  for (const auto& output : extra_data_outputs_) {
    if (!output.first.fd.GetFileSize()) continue;
    stats.bytes_written += output.first.fd.GetFileSize();
    ++stats.num_output_files;
  }
  if (consume_meta_.fd.GetFileSize() > 0) {
    stats.bytes_written += consume_meta_.fd.GetFileSize();
    ++stats.num_output_files;
  }

  const auto& blobs = edit_->GetBlobFileAdditions();
  for (const auto& blob : blobs) {
    stats.bytes_written_blob += blob.GetTotalBlobBytes();
  }

  stats.num_output_files_blob = static_cast<int>(blobs.size());

  RecordTimeToHistogram(stats_, FLUSH_TIME, stats.micros);
  cfd_->internal_stats()->AddCompactionStats(0 /* level */, thread_pri_, stats);
  cfd_->internal_stats()->AddCFStats(
      InternalStats::BYTES_FLUSHED,
      stats.bytes_written + stats.bytes_written_blob);
  RecordFlushIOStats();

  return s;
}

Env::IOPriority FlushJob::GetRateLimiterPriorityForWrite() {
  if (versions_ && versions_->GetColumnFamilySet() &&
      versions_->GetColumnFamilySet()->write_controller()) {
    WriteController* write_controller =
        versions_->GetColumnFamilySet()->write_controller();
    if (write_controller->IsStopped() || write_controller->NeedsDelay()) {
      return Env::IO_USER;
    }
  }

  return Env::IO_HIGH;
}

std::unique_ptr<FlushJobInfo> FlushJob::GetFlushJobInfo() const {
  return GetFlushJobInfo(meta_, table_properties_);
}

std::unique_ptr<FlushJobInfo> FlushJob::GetFlushJobInfo(
    const FileMetaData& meta, const TableProperties& properties) const {
  db_mutex_->AssertHeld();
  std::unique_ptr<FlushJobInfo> info(new FlushJobInfo{});
  info->cf_id = cfd_->GetID();
  info->cf_name = cfd_->GetName();

  const uint64_t file_number = meta.fd.GetNumber();
  info->file_path =
      MakeTableFileName(cfd_->ioptions()->cf_paths[0].path, file_number);
  info->file_number = file_number;
  info->oldest_blob_file_number = meta.oldest_blob_file_number;
  info->thread_id = db_options_.env->GetThreadID();
  info->job_id = job_context_->job_id;
  info->smallest_seqno = meta.fd.smallest_seqno;
  info->largest_seqno = meta.fd.largest_seqno;
  info->table_properties = properties;
  info->flush_reason = flush_reason_;
  info->blob_compression_type = mutable_cf_options_.blob_compression_type;

  // Update BlobFilesInfo.
  for (const auto& blob_file : edit_->GetBlobFileAdditions()) {
    BlobFileAdditionInfo blob_file_addition_info(
        BlobFileName(cfd_->ioptions()->cf_paths.front().path,
                     blob_file.GetBlobFileNumber()) /*blob_file_path*/,
        blob_file.GetBlobFileNumber(), blob_file.GetTotalBlobCount(),
        blob_file.GetTotalBlobBytes());
    info->blob_file_addition_infos.emplace_back(
        std::move(blob_file_addition_info));
  }
  return info;
}

}  // namespace ROCKSDB_NAMESPACE

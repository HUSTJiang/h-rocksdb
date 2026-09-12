// for delta HUST
// SimulationTest: Multi-threaded benchmark simulating real Delta table workload.
// Compares native tombstone vs GDCT-suppressed delta merge at scale.

#include <algorithm>
#include <atomic>
#include <cassert>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <functional>
#include <iomanip>
#include <iostream>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <numeric>
#include <random>
#include <set>
#include <sstream>
#include <stdexcept>
#include <string>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "db/db_impl/db_impl.h"
#include "db/delta_l0.h"
#include "delta/hotspot_manager.h"
#include "rocksdb/db.h"
#include "rocksdb/env.h"
#include "rocksdb/gaussdb/xlog_applyer.h"
#include "rocksdb/options.h"
#include "rocksdb/slice.h"
#include "rocksdb/statistics.h"
#include "rocksdb/types.h"
#include "rocksdb/utilities/transaction.h"
#include "rocksdb/utilities/transaction_db.h"
#include "tools/gdct_simulation_backup.h"
#include "tools/gdct_simulation_backup_coordinator.h"
#include "utilities/transactions/gaussdb/gaussdb_txn.h"
#include "utilities/transactions/gaussdb/lsn_csn_log.h"
#include "utilities/transactions/gaussdb/utils/all_versions_iterator_impl.h"

namespace ROCKSDB_NAMESPACE {
namespace {

struct SimContext;

struct SimConfig {
  std::string db_root = "/home/wam/h-rocksdb/a_test_tmp/simulation";
  std::string archive_log_dir;
  std::string mode = "all";
  // "delta" keeps vanilla on the Delta transaction path. "default" is
  // retained for an apples-to-apples comparison with historical baselines.
  std::string vanilla_workload_cf = "delta";
  std::string workload_model = "table_active";
  std::string table_assignment = "contiguous";
  uint32_t table_id_base = 1;
  uint32_t table_count = 1;
  uint64_t cuid_count = 500;
  uint32_t rows_per_cuid = 60000;
  uint32_t active_table_count = 4;
  uint32_t writer_threads_per_table = 8;
  uint32_t update_rows_per_merge = 5000;
  uint32_t late_writer_rows_per_merge = 0;
  uint32_t update_percent = 80;       // legacy: each round updates 80% rows
  uint32_t update_merge_rounds = 2;   // fewer rounds, more rows per round
  uint32_t lifecycle_active_cuid_percent = 50;       // legacy
  uint32_t lifecycle_concurrent_writer_percent = 5;  // legacy
  uint32_t writer_threads = 32;        // legacy, or derived for table_active
  uint32_t scan_threads = 0;
  uint32_t scan_interval_ms = 2000;   // low-frequency user scan
  uint32_t scans_per_cuid = 0;        // 0 keeps legacy time-based scan mode
  uint32_t report_interval_seconds = 10;
  uint32_t scan_range_rows = 3000;
  uint32_t get_sample_interval = 200; // sample one Get every N rows
  uint32_t value_size = 200;
  uint32_t max_background_jobs = 8;
  uint32_t max_subcompactions = 1;
  bool destroy_after = false;
  bool compact_after_write = false;
  uint64_t write_buffer_size = 64ULL << 20;
  uint64_t target_file_size_base = 64ULL << 20;
  uint64_t l0_target_tables_per_partition = 32;
  uint64_t l0_split_factor = 2;
  uint64_t l0_min_tables_to_split = 16;
  uint64_t l0_max_partition_count = 256;
  uint32_t gdct_manifest_group_commit_records = 32;
  uint64_t gdct_manifest_group_commit_wait_us = 50000;
  int enable_partition_override = -1;
  int enable_gdct_override = -1;
  int enable_gdct_delete_fast_path_override = -1;
  int enable_gdct_delete_fast_path_skip_duplicate_locks_override = -1;
  int enable_gdct_barrier_wal_persist_override = -1;
  // Optional runtime backup demo; no snapshot is created by parsing/opening.
  std::string backup_mode = "off";
  std::string backup_cf;
  std::string backup_tables;
  std::vector<uint32_t> backup_table_ids;
  uint64_t backup_after_ms = 20;
  uint64_t backup_jitter_ms = 0;
  uint64_t backup_seed = 1;
  std::string backup_trigger_file;
  bool backup_cudesc = false;
  uint64_t backup_reference_max_bytes = 64ULL << 20;
  uint64_t backup_drain_timeout_ms = 5000;
  // Restore selectors are independent but must be a subset of this backup.
  // "all" below means all backed-up tables, not all source catalog tables.
  std::string restore_cf;
  std::string restore_tables = "all";
  std::vector<TableBackupTargetIdentity> restore_targets;
};

struct DeltaL0StatsSummary {
  bool available = false;
  uint64_t partition_count = 0;
  uint64_t split_count = 0;
  uint64_t directory_snapshot_bytes = 0;
  uint64_t get_l0_candidate_files_before_prune = 0;
  uint64_t get_l0_candidate_files_after_prune = 0;
  uint64_t get_l0_candidate_files_pruned = 0;
  double get_l0_candidate_file_prune_pct = 0;
  uint64_t scan_l0_candidate_files_before_prune = 0;
  uint64_t scan_l0_candidate_files_after_prune = 0;
  uint64_t scan_l0_candidate_files_pruned = 0;
  double scan_l0_candidate_file_prune_pct = 0;
  uint64_t legacy_l0_file_count_without_meta = 0;
  uint64_t old_parent_l0_file_count = 0;
  uint64_t total_partition_observed_table_count = 0;
  uint64_t non_empty_partition_count = 0;
  uint64_t total_partition_l0_file_count = 0;
  uint64_t total_partition_l0_bytes = 0;
  uint64_t max_partition_observed_table_count = 0;
  uint64_t max_partition_l0_file_count = 0;
  uint64_t max_partition_l0_bytes = 0;
};

struct ManifestFileStats {
  uint64_t write_io_count = 0;
  uint64_t file_count = 0;
  uint64_t total_bytes = 0;
  uint64_t max_file_bytes = 0;
};

struct SimResult {
  bool backup_requested = false;
  bool backup_triggered = false;
  std::string backup_status = "disabled";
  SimulationBackupVerificationResult backup;
  uint64_t backup_trigger_inserted_rows = 0;
  uint64_t backup_trigger_completed_cuids = 0;
  uint64_t backup_admission_wait_us = 0;
  uint64_t backup_publication_wait_us = 0;
  uint64_t backup_admission_wait_count = 0;
  uint64_t backup_publication_wait_count = 0;
  uint64_t backup_local_pause_us = 0;
  uint64_t backup_publication_fence_us = 0;
  uint64_t backup_drain_us = 0;
  std::string mode;
  std::string workload_cf;
  bool enable_partition = false;
  bool enable_gdct = false;
  bool enable_gdct_delete_fast_path = false;
  bool enable_gdct_delete_fast_path_skip_duplicate_locks = false;
  bool enable_gdct_barrier_wal_persist = false;
  uint64_t cuid_count = 0;
  std::atomic<uint64_t> completed_cuids{0};
  std::atomic<uint64_t> completed_tables{0};
  std::atomic<uint64_t> last_progress_report_micros{0};
  std::mutex progress_mutex;
  std::atomic<uint64_t> inserted_rows{0};
  std::atomic<uint64_t> merge_delete_rows{0};
  std::atomic<uint64_t> update_rows{0};
  std::atomic<uint64_t> scan_ops{0};
  std::atomic<uint64_t> scan_rows{0};
  std::atomic<uint64_t> get_samples{0};
  std::atomic<uint64_t> data_errors{0};  // correctness verification failures
  double total_seconds = 0;
  double writer_seconds = 0;
  double mode_wall_seconds = 0;
  double scan_seconds = 0;
  double manual_compact_seconds = 0;

  std::mutex latency_mutex;
  std::vector<double> insert_put_latency_us;
  std::vector<double> update_put_latency_us;
  std::vector<double> merge_txn_us;
  std::vector<double> merge_prescan_latency_us;
  std::vector<double> scan_latency_us;
  std::vector<double> get_latency_us;

  uint64_t live_sst_files = 0;
  uint64_t live_sst_bytes = 0;
  uint64_t wal_bytes = 0;
  uint64_t flush_write_bytes = 0;
  uint64_t compact_read_bytes = 0;
  uint64_t compact_write_bytes = 0;
  uint64_t manifest_write_io_count = 0;
  uint64_t manifest_file_count = 0;
  uint64_t manifest_total_bytes = 0;
  uint64_t manifest_max_file_bytes = 0;
  uint64_t flush_time_micros = 0;
  uint64_t flush_count = 0;
  uint64_t compaction_time_micros = 0;
  uint64_t compaction_count = 0;
  uint64_t subcompaction_setup_micros = 0;
  uint64_t subcompaction_setup_count = 0;
  uint64_t num_subcompactions_scheduled = 0;
  uint64_t estimate_live_data_size = 0;
  uint64_t gdct_read_visibility_checks = 0;
  uint64_t gdct_read_slow_path_checks = 0;
  uint64_t gdct_compaction_visibility_checks = 0;
  uint64_t gdct_compaction_slow_path_checks = 0;
  uint64_t gdct_lookup_row_csn_calls = 0;
  uint64_t gdct_lookup_row_csn_failures = 0;
  uint64_t gdct_journal_append_batches = 0;
  uint64_t gdct_journal_appended_records = 0;
  uint64_t gdct_journal_sync_calls = 0;
  uint64_t gdct_snapshot_schedule_calls = 0;
  uint64_t gdct_snapshot_rotate_calls = 0;
  uint64_t gdct_delete_fast_path_rows = 0;
  uint64_t gdct_delete_fast_path_markers = 0;
  uint64_t gdct_delete_fast_path_cuids = 0;
  uint64_t gdct_delete_fast_path_skipped_locks = 0;
  uint64_t gdct_intercepted_delete_records = 0;
  uint64_t gdct_committed_barriers = 0;
  uint64_t gdct_manifest_barrier_add_batches = 0;
  uint64_t gdct_manifest_barrier_add_records = 0;
  uint64_t gdct_manifest_barrier_add_waiters = 0;
  double gdct_manifest_barrier_add_avg_batch_size = 0.0;
  uint64_t gdct_memory_bytes = 0;
  DeltaL0StatsSummary delta_l0_precompact;
  DeltaL0StatsSummary delta_l0_postcompact;
};

struct MergeScanResult {
  std::vector<std::string> keys_to_delete;
  SequenceNumber max_visible_lsn = 0;
  CommitSequenceNumber max_visible_csn = 0;
};

struct ModeFeatures {
  bool enable_partition = false;
  bool enable_gdct = false;
};

CommitSequenceNumber CurrentReaderSnapshotCsn(const SimContext* ctx);

bool IsManifestFilePath(const std::string& path) {
  return std::filesystem::path(path).filename().string().rfind("MANIFEST-", 0) ==
         0;
}

class ManifestCountingWritableFile : public WritableFile {
 public:
  ManifestCountingWritableFile(std::unique_ptr<WritableFile>&& target,
                               std::shared_ptr<std::atomic<uint64_t>> counter)
      : target_(std::move(target)), counter_(std::move(counter)) {}

  Status Append(const Slice& data) override {
    counter_->fetch_add(1, std::memory_order_relaxed);
    return target_->Append(data);
  }

  Status Append(const Slice& data,
                const DataVerificationInfo& verification_info) override {
    counter_->fetch_add(1, std::memory_order_relaxed);
    return target_->Append(data, verification_info);
  }

  Status PositionedAppend(const Slice& data, uint64_t offset) override {
    counter_->fetch_add(1, std::memory_order_relaxed);
    return target_->PositionedAppend(data, offset);
  }

  Status PositionedAppend(
      const Slice& data, uint64_t offset,
      const DataVerificationInfo& verification_info) override {
    counter_->fetch_add(1, std::memory_order_relaxed);
    return target_->PositionedAppend(data, offset, verification_info);
  }

  Status Truncate(uint64_t size) override { return target_->Truncate(size); }
  Status Close() override { return target_->Close(); }
  Status Flush() override { return target_->Flush(); }
  Status Sync() override { return target_->Sync(); }
  Status Fsync() override { return target_->Fsync(); }
  bool IsSyncThreadSafe() const override {
    return target_->IsSyncThreadSafe();
  }
  bool use_direct_io() const override { return target_->use_direct_io(); }
  size_t GetRequiredBufferAlignment() const override {
    return target_->GetRequiredBufferAlignment();
  }
  Env::IOPriority GetIOPriority() override { return target_->GetIOPriority(); }
  void SetIOPriority(Env::IOPriority pri) override {
    target_->SetIOPriority(pri);
  }
  void SetWriteLifeTimeHint(Env::WriteLifeTimeHint hint) override {
    target_->SetWriteLifeTimeHint(hint);
  }
  Env::WriteLifeTimeHint GetWriteLifeTimeHint() override {
    return target_->GetWriteLifeTimeHint();
  }
  uint64_t GetFileSize() override { return target_->GetFileSize(); }
  void SetPreallocationBlockSize(size_t size) override {
    target_->SetPreallocationBlockSize(size);
  }
  void GetPreallocationStatus(size_t* block_size,
                              size_t* last_allocated_block) override {
    target_->GetPreallocationStatus(block_size, last_allocated_block);
  }
  size_t GetUniqueId(char* id, size_t max_size) const override {
    return target_->GetUniqueId(id, max_size);
  }
  Status InvalidateCache(size_t offset, size_t length) override {
    return target_->InvalidateCache(offset, length);
  }
  Status RangeSync(uint64_t offset, uint64_t nbytes) override {
    return target_->RangeSync(offset, nbytes);
  }
  void PrepareWrite(size_t offset, size_t len) override {
    target_->PrepareWrite(offset, len);
  }
  Status Allocate(uint64_t offset, uint64_t len) override {
    return target_->Allocate(offset, len);
  }
  Status InitFileSizeForReopen() override {
    return target_->InitFileSizeForReopen();
  }

 private:
  std::unique_ptr<WritableFile> target_;
  std::shared_ptr<std::atomic<uint64_t>> counter_;
};

class ManifestCountingEnv : public EnvWrapper {
 public:
  ManifestCountingEnv(Env* base_env,
                      std::shared_ptr<std::atomic<uint64_t>> counter)
      : EnvWrapper(base_env), counter_(std::move(counter)) {}

  Status NewWritableFile(const std::string& fname,
                         std::unique_ptr<WritableFile>* result,
                         const EnvOptions& options) override {
    Status s = target()->NewWritableFile(fname, result, options);
    MaybeWrap(fname, result, s);
    return s;
  }

  Status ReopenWritableFile(const std::string& fname,
                            std::unique_ptr<WritableFile>* result,
                            const EnvOptions& options) override {
    Status s = target()->ReopenWritableFile(fname, result, options);
    MaybeWrap(fname, result, s);
    return s;
  }

  Status ReuseWritableFile(const std::string& fname,
                           const std::string& old_fname,
                           std::unique_ptr<WritableFile>* result,
                           const EnvOptions& options) override {
    Status s = target()->ReuseWritableFile(fname, old_fname, result, options);
    MaybeWrap(fname, result, s);
    return s;
  }

 private:
  void MaybeWrap(const std::string& fname,
                 std::unique_ptr<WritableFile>* result,
                 const Status& status) {
    if (!status.ok() || result == nullptr || *result == nullptr ||
        !IsManifestFilePath(fname)) {
      return;
    }
    result->reset(new ManifestCountingWritableFile(std::move(*result),
                                                   counter_));
  }

  std::shared_ptr<std::atomic<uint64_t>> counter_;
};

uint32_t RowsForPercent(uint32_t rows, uint32_t percent) {
  if (percent == 0) {
    return 0;
  }
  return std::max<uint32_t>(1, rows * percent / 100);
}

uint64_t LifecycleActiveCuidCount(const SimConfig& config) {
  return config.cuid_count * config.lifecycle_active_cuid_percent / 100;
}

bool IsLifecycleActiveCuid(const SimConfig& config, uint64_t cuid) {
  const uint64_t active_count = LifecycleActiveCuidCount(config);
  if (active_count == 0) {
    return false;
  }
  return cuid > config.cuid_count - active_count;
}

bool UseTableActiveWorkload(const SimConfig& config) {
  return config.workload_model == "table_active";
}

uint32_t EffectiveWriterThreads(const SimConfig& config) {
  if (!UseTableActiveWorkload(config)) {
    return config.writer_threads;
  }
  const uint32_t active_tables =
      std::max<uint32_t>(1, std::min(config.active_table_count,
                                     config.table_count));
  return active_tables * config.writer_threads_per_table;
}

struct MockOldestXidGetter {
  struct ActiveReader {
    Xid xmin = kInvalidXid;
    CommitSequenceNumber snapshot_csn = kInvalidCsn;
  };

  Xid GetOldestXid() const {
    std::lock_guard<std::mutex> lock(mu_);
    return GetOldestXidLocked();
  }

  // Compute and pin the watermark in one critical section. No collector may
  // observe an advanced floor between these two operations.
  Xid RegisterReaderAtCurrentXmin(Xid xid, CommitSequenceNumber snapshot_csn) {
    std::lock_guard<std::mutex> lock(mu_);
    const Xid xmin = GetOldestXidLocked();
    active_readers_[xid] = ActiveReader{xmin, snapshot_csn};
    return xmin;
  }

  Xid AllocateWriter(std::atomic<Xid>* next_xid) {
    std::lock_guard<std::mutex> lock(mu_);
    const Xid xid = next_xid->fetch_add(1, std::memory_order_relaxed);
    active_writers_.insert(xid);
    return xid;
  }

 private:
  Xid GetOldestXidLocked() const {
    Xid oldest = writer_floor_xid_;
    if (!active_writers_.empty() && *active_writers_.begin() != kInvalidXid) {
      oldest = std::min(oldest, *active_writers_.begin());
    }
    for (const auto& reader : active_readers_) {
      if (reader.second.xmin != kInvalidXid) {
        oldest = std::min(oldest, reader.second.xmin);
      }
    }
    return oldest;
  }

 public:
  void RefreshWriterFloorXid(Xid xid) {
    std::lock_guard<std::mutex> lock(mu_);
    writer_floor_xid_ = xid;
  }

  void RegisterWriter(Xid xid) {
    if (xid == kInvalidXid) {
      return;
    }
    std::lock_guard<std::mutex> lock(mu_);
    active_writers_.insert(xid);
  }

  void UnregisterWriter(Xid xid) {
    if (xid == kInvalidXid) {
      return;
    }
    std::lock_guard<std::mutex> lock(mu_);
    active_writers_.erase(xid);
  }

  void RegisterReader(Xid xid, Xid xmin, CommitSequenceNumber snapshot_csn) {
    std::lock_guard<std::mutex> lock(mu_);
    active_readers_[xid] = ActiveReader{xmin, snapshot_csn};
  }

  void UnregisterReader(Xid xid) {
    std::lock_guard<std::mutex> lock(mu_);
    active_readers_.erase(xid);
  }

  CommitSequenceNumber GetOldestReaderSnapCsn() const {
    std::lock_guard<std::mutex> lock(mu_);
    if (active_readers_.empty()) {
      return std::numeric_limits<CommitSequenceNumber>::max();
    }
    CommitSequenceNumber oldest = std::numeric_limits<CommitSequenceNumber>::max();
    for (const auto& reader : active_readers_) {
      oldest = std::min(oldest, reader.second.snapshot_csn);
    }
    return oldest;
  }

 private:
  mutable std::mutex mu_;
  Xid writer_floor_xid_ = 1;
  std::set<Xid> active_writers_;
  std::map<Xid, ActiveReader> active_readers_;
};

struct MockXlog {
  IOStatus WriteToXlog(XlogDBId, uint16_t, LogDataType, const char*, size_t,
                       uint64_t* log_number, bool) {
    *log_number = next_log_number.fetch_add(1, std::memory_order_relaxed);
    return IOStatus::OK();
  }
  std::atomic<uint64_t> next_log_number{1};
};

// Standalone simulation of the DWS transaction-status service used when a
// reader encounters a COMMITTING CSNLOG entry.
class SimDwsTxnStatusRegistry {
 public:
  enum class State { kInProgress, kCommitting, kCommitted, kAborted };

  void Register(Xid xid) {
    std::lock_guard<std::mutex> lock(mu_);
    entries_[xid] = {State::kInProgress, kInvalidCsn};
  }

  void MarkCommitting(Xid xid) {
    std::lock_guard<std::mutex> lock(mu_);
    entries_[xid].state = State::kCommitting;
  }

  void MarkCommitted(Xid xid, CommitSequenceNumber commit_csn) {
    {
      std::lock_guard<std::mutex> lock(mu_);
      entries_[xid] = {State::kCommitted, commit_csn};
    }
    cv_.notify_all();
  }

  void MarkAborted(Xid xid) {
    {
      std::lock_guard<std::mutex> lock(mu_);
      entries_[xid] = {State::kAborted, kInvalidCsn};
    }
    cv_.notify_all();
  }

  CommitSequenceNumber GetDwsCsn(Xid xid) const {
    std::lock_guard<std::mutex> lock(mu_);
    const auto it = entries_.find(xid);
    if (it == entries_.end()) {
      return COMMITSEQNO_ABORTED;
    }
    switch (it->second.state) {
      case State::kInProgress:
        return COMMITSEQNO_INPROGRESS;
      case State::kCommitting:
        return PackXidAndCommitInProgress(xid);
      case State::kCommitted:
        return it->second.commit_csn;
      case State::kAborted:
        return COMMITSEQNO_ABORTED;
    }
    return COMMITSEQNO_ABORTED;
  }

  // The GaussDB callback returns true only when its wait times out.
  bool WaitForResolution(Xid xid, std::chrono::seconds timeout) {
    std::unique_lock<std::mutex> lock(mu_);
    const auto resolved = [this, xid]() {
      const auto it = entries_.find(xid);
      return it == entries_.end() || it->second.state == State::kCommitted ||
             it->second.state == State::kAborted;
    };
    return !cv_.wait_for(lock, timeout, resolved);
  }

 private:
  struct Entry {
    State state;
    CommitSequenceNumber commit_csn;
  };

  mutable std::mutex mu_;
  std::condition_variable cv_;
  std::unordered_map<Xid, Entry> entries_;
};

struct CuidScanProgress {
  uint32_t quota = 0;
  uint32_t scheduled = 0;
  uint32_t completed = 0;
  bool in_flight = false;
};

struct SimContext {
  SimulationBackupCoordinator backup_coordinator;
  TransactionDB* db = nullptr;
  ColumnFamilyHandle* workload_cf = nullptr;
  std::string workload_cf_name;
  ColumnFamilyHandle* delta_cf = nullptr;
  std::vector<ColumnFamilyHandle*> handles;
  Options options;
  TransactionDBOptions txn_db_options;
  std::shared_ptr<std::atomic<uint64_t>> manifest_write_io_count;
  std::shared_ptr<Env> manifest_counting_env;
  MockOldestXidGetter oldest_xid_getter;
  MockXlog xlog;
  SimDwsTxnStatusRegistry dws_txn_status;
  std::atomic<Xid> next_xid{1};
  std::atomic<CommitSequenceNumber> next_csn{COMMITSEQNO_FIRST_NORMAL};

  // Active CUIDs for scan threads
  std::mutex active_mutex;
  std::condition_variable active_cv;
  std::map<uint64_t, CuidScanProgress> active_cuids;
  std::atomic<bool> all_done{false};

  // CUID dispatch for writer threads
  std::atomic<uint64_t> next_cuid{1};
};

CommitSequenceNumber CurrentReaderSnapshotCsn(const SimContext* ctx) {
  return ctx->next_csn.load(std::memory_order_acquire);
}

// --- Helpers ---

void AppendBigEndian32(std::string* dst, uint32_t value) {
  for (int shift = 24; shift >= 0; shift -= 8)
    dst->push_back(static_cast<char>((value >> shift) & 0xff));
}

void AppendBigEndian64(std::string* dst, uint64_t value) {
  for (int shift = 56; shift >= 0; shift -= 8)
    dst->push_back(static_cast<char>((value >> shift) & 0xff));
}

std::string MakeDeltaKey(uint32_t dbid, uint32_t tableid, uint64_t cuid,
                         uint32_t rowid, uint64_t udseq) {
  std::string key;
  key.reserve(kDeltaBinaryKeySize);
  AppendBigEndian32(&key, dbid);
  AppendBigEndian32(&key, tableid);
  AppendBigEndian64(&key, cuid);
  AppendBigEndian32(&key, rowid);
  AppendBigEndian64(&key, udseq);
  return key;
}

uint64_t CuidsPerTable(const SimConfig& config) {
  const uint32_t table_count = std::max<uint32_t>(config.table_count, 1);
  return std::max<uint64_t>(1,
                            (config.cuid_count + table_count - 1) /
                                table_count);
}

uint64_t FirstCuidForTableOffset(const SimConfig& config,
                                 uint32_t table_offset) {
  return static_cast<uint64_t>(table_offset) * CuidsPerTable(config) + 1;
}

uint64_t LastCuidForTableOffset(const SimConfig& config,
                                uint32_t table_offset) {
  const uint64_t last =
      static_cast<uint64_t>(table_offset + 1) * CuidsPerTable(config);
  return std::min<uint64_t>(config.cuid_count, last);
}

uint32_t NonEmptyTableCount(const SimConfig& config) {
  const uint64_t cuids_per_table = CuidsPerTable(config);
  const uint64_t non_empty =
      (config.cuid_count + cuids_per_table - 1) / cuids_per_table;
  return static_cast<uint32_t>(
      std::min<uint64_t>(config.table_count, non_empty));
}

uint32_t TableIdForCuid(const SimConfig& config, uint64_t cuid) {
  const uint32_t table_count = std::max<uint32_t>(config.table_count, 1);
  const uint64_t zero_based_cuid = cuid - 1;
  if (config.table_assignment == "round_robin") {
    return config.table_id_base +
           static_cast<uint32_t>(zero_based_cuid % table_count);
  }
  const uint64_t table_offset =
      std::min<uint64_t>(table_count - 1,
                         zero_based_cuid / CuidsPerTable(config));
  return config.table_id_base + static_cast<uint32_t>(table_offset);
}

std::string MakeValue(uint32_t value_size) {
  return std::string(value_size, 'v');
}

std::vector<GDCTJournalRecord> GetCommittedBarriersForCuid(
    SimContext* ctx, uint32_t table_id, uint64_t cuid) {
  (void)table_id;
  std::vector<GDCTJournalRecord> records;
  auto* db_impl = static_cast<DBImpl*>(ctx->db->GetRootDB());
  auto* hotspot_mgr = db_impl == nullptr ? nullptr : db_impl->GetHotspotManager();
  if (hotspot_mgr == nullptr) {
    return records;
  }

  for (const auto& record : hotspot_mgr->GetDeleteTable().GetAllCommittedBarriers()) {
    if (record.key.cuid == cuid) {
      records.push_back(record);
    }
  }
  return records;
}

std::string SummarizeBarriers(const std::vector<GDCTJournalRecord>& records,
                              size_t limit = 4) {
  std::ostringstream oss;
  size_t emitted = 0;
  for (auto it = records.rbegin(); it != records.rend() && emitted < limit;
       ++it, ++emitted) {
    if (emitted > 0) {
      oss << ",";
    }
    oss << it->scan_min_csn << "/" << it->publish_csn << "/"
        << it->publish_lsn;
  }
  if (records.size() > limit) {
    oss << ",...";
  }
  return oss.str();
}

double SecondsSince(std::chrono::steady_clock::time_point start) {
  return std::chrono::duration<double>(
             std::chrono::steady_clock::now() - start).count();
}

double MicrosSince(std::chrono::steady_clock::time_point start) {
  return std::chrono::duration<double, std::micro>(
             std::chrono::steady_clock::now() - start).count();
}

uint64_t NowSteadyMicros() {
  return static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::microseconds>(
      std::chrono::steady_clock::now().time_since_epoch()).count());
}

double Percentile(std::vector<double>* v, double p) {
  if (v->empty()) return 0;
  std::sort(v->begin(), v->end());
  size_t idx = static_cast<size_t>(p * (v->size() - 1));
  return (*v)[idx];
}

double ReductionPercent(uint64_t before, uint64_t after) {
  if (before == 0 || after >= before) {
    return 0;
  }
  return static_cast<double>(before - after) * 100.0 /
         static_cast<double>(before);
}

double RatePerSecond(uint64_t count, double seconds) {
  return seconds > 0 ? static_cast<double>(count) / seconds : 0;
}

uint64_t GetMapUInt64(const std::map<std::string, std::string>& values,
                      const std::string& key) {
  const auto it = values.find(key);
  if (it == values.end()) {
    return 0;
  }
  return std::stoull(it->second);
}

HistogramData GetHistogramData(const std::shared_ptr<Statistics>& stats,
                               Histograms type) {
  HistogramData data{};
  if (stats != nullptr) {
    stats->histogramData(type, &data);
  }
  return data;
}

bool ParseBool(const std::string& value) {
  return value == "1" || value == "true" || value == "TRUE" ||
         value == "yes" || value == "YES";
}

ModeFeatures FeaturesForMode(const SimConfig& config,
                             const std::string& mode) {
  ModeFeatures features;
  if (mode == "partition" || mode == "gdct") {
    features.enable_partition = true;
  }
  if (mode == "gdct" || mode == "gdct_only") {
    features.enable_gdct = true;
  }
  if (config.enable_partition_override >= 0) {
    features.enable_partition = config.enable_partition_override != 0;
  }
  if (config.enable_gdct_override >= 0) {
    features.enable_gdct = config.enable_gdct_override != 0;
  }
  return features;
}

bool UseDefaultColumnFamilyForWorkload(const SimConfig& config,
                                       const std::string& mode) {
  return mode == "vanilla" && config.vanilla_workload_cf == "default";
}

// for delta HUST
void ArchiveRocksDBLogs(const std::string& db_path,
                        const std::string& archive_dir,
                        const std::string& mode) {
  if (archive_dir.empty()) {
    return;
  }
  namespace fs = std::filesystem;
  const fs::path src_dir(db_path);
  const fs::path dst_dir(archive_dir);
  std::error_code ec;
  fs::create_directories(dst_dir, ec);
  if (ec) {
    std::cerr << "WARN failed to create archive_log_dir " << dst_dir
              << ": " << ec.message() << "\n";
    return;
  }

  const auto maybe_copy = [&](const fs::path& src_path) {
    const std::string filename = src_path.filename().string();
    if (!(filename == "LOG" || filename.rfind("LOG.old", 0) == 0)) {
      return;
    }
    std::error_code status_ec;
    if (!fs::is_regular_file(src_path, status_ec)) {
      return;
    }
    fs::path dst_path = dst_dir / (mode + ".rocksdb." + filename);
    std::error_code copy_ec;
    fs::copy_file(src_path, dst_path, fs::copy_options::overwrite_existing,
                  copy_ec);
    if (copy_ec) {
      std::cerr << "WARN failed to archive RocksDB log " << src_path
                << " -> " << dst_path << ": " << copy_ec.message() << "\n";
    }
  };

  maybe_copy(src_dir / "LOG");
  if (fs::exists(src_dir, ec) && !ec) {
    for (const auto& entry : fs::directory_iterator(src_dir, ec)) {
      if (ec) {
        break;
      }
      if (entry.is_regular_file()) {
        maybe_copy(entry.path());
      }
    }
  }
}

void RequireOk(const Status& s, const char* step) {
  if (!s.ok()) {
    std::cerr << "FAIL at " << step << ": " << s.ToString() << "\n";
    std::exit(1);
  }
}

Transaction* BeginTxn(SimContext* ctx, Xid* xid_out) {
  ctx->backup_coordinator.EnterTransaction();
  WriteOptions wo;
  wo.sync = false;  // no WAL fsync per commit
  Transaction* txn = ctx->db->BeginTransaction(wo, TransactionOptions());
  Xid xid = ctx->oldest_xid_getter.AllocateWriter(&ctx->next_xid);
  RequireOk(txn->SetName(std::to_string(xid)), "SetName");
  ctx->dws_txn_status.Register(xid);
  if (xid_out != nullptr) {
    *xid_out = xid;
  }
  return txn;
}

Transaction* BeginTxn(SimContext* ctx) { return BeginTxn(ctx, nullptr); }

void CommitTxn(SimContext* ctx, Transaction* txn) {
  // Simulation-only publication contract: C cannot pass an incompletely
  // published commit (including its GDCT and DWS status publication).
  ctx->backup_coordinator.BeginPublication();
  const Xid xid = static_cast<Xid>(std::stoull(txn->GetName()));
  const CommitSequenceNumber csn =
      ctx->next_csn.fetch_add(1, std::memory_order_relaxed);
  ctx->dws_txn_status.MarkCommitting(xid);
  const Status status = txn->CommitWithCsn(csn);
  if (status.ok()) {
    ctx->dws_txn_status.MarkCommitted(xid, csn);
  } else {
    ctx->dws_txn_status.MarkAborted(xid);
  }
  ctx->oldest_xid_getter.UnregisterWriter(xid);
  ctx->oldest_xid_getter.RefreshWriterFloorXid(
      ctx->next_xid.load(std::memory_order_acquire));
  ctx->backup_coordinator.EndPublication();
  ctx->backup_coordinator.LeaveTransaction();
  RequireOk(status, "CommitWithCsn");
}

void RollbackTxn(SimContext* ctx, Transaction* txn) {
  const Xid xid = static_cast<Xid>(std::stoull(txn->GetName()));
  const Status status = txn->Rollback();
  ctx->dws_txn_status.MarkAborted(xid);
  ctx->oldest_xid_getter.UnregisterWriter(xid);
  ctx->oldest_xid_getter.RefreshWriterFloorXid(
      ctx->next_xid.load(std::memory_order_acquire));
  ctx->backup_coordinator.LeaveTransaction();
  RequireOk(status, "Rollback");
}

ReadOptions MakeReadOptions(SimContext* ctx,
                            CommitSequenceNumber snapshot_csn,
                            Xid xmin = kInvalidXid) {
  ReadOptions ro;
  ro.snapshot_csn = snapshot_csn;
  if (xmin != kInvalidXid) {
    ro.xmin = xmin;
    return ro;
  }
  ro.xmin = ctx->oldest_xid_getter.GetOldestXid();
  return ro;
}

void UpdateReaderWatermark(SimContext* ctx) {
  (void)ctx;
}

class ScopedRegisteredReader {
 public:
  ScopedRegisteredReader(SimContext* ctx, Xid xid,
                         CommitSequenceNumber snapshot_csn)
      : ctx_(ctx), xid_(xid) {
    if (ctx_ != nullptr && xid_ != kInvalidXid) {
      xmin_ = ctx_->oldest_xid_getter.RegisterReaderAtCurrentXmin(xid_,
                                                                  snapshot_csn);
      UpdateReaderWatermark(ctx_);
      registered_ = true;
    }
  }

  ~ScopedRegisteredReader() {
    if (registered_) {
      ctx_->oldest_xid_getter.UnregisterReader(xid_);
      UpdateReaderWatermark(ctx_);
    }
  }

  Xid GetXmin() const { return xmin_; }

 private:
  SimContext* ctx_ = nullptr;
  Xid xid_ = kInvalidXid;
  Xid xmin_ = kInvalidXid;
  bool registered_ = false;
};

std::string MakeDeltaCuidPrefix(uint32_t dbid, uint32_t tableid,
                                uint64_t cuid) {
  std::string prefix;
  prefix.reserve(kDeltaBinaryKeyCuidOffset + kDeltaBinaryKeyCuidSize);
  AppendBigEndian32(&prefix, dbid);
  AppendBigEndian32(&prefix, tableid);
  AppendBigEndian64(&prefix, cuid);
  return prefix;
}

void PutSyntheticCUDesc(const SimConfig& config, SimContext* ctx,
                        Transaction* txn, uint32_t table_id, uint64_t cuid,
                        const std::string& phase) {
  if (!config.backup_cudesc) return;
  // Real 16-byte key layout, deliberately synthetic metadata value. This is
  // NOT a catalog mapping or a backup of the CU's external column data files.
  const std::string value = "simulation-cudesc-v1:" + phase;
  RequireOk(txn->Put(ctx->handles.front(),
                     MakeDeltaCuidPrefix(1, table_id, cuid), value),
            "synthetic CUDesc put");
}

bool IsExpectedDeltaScanBoundary(const Status& status) {
  return status.IsAborted() &&
         status.ToString().find("Out of range") != std::string::npos;
}

MergeScanResult ScanVisibleRowsForCuid(SimContext* ctx, uint32_t table_id,
                                       uint64_t cuid,
                                       CommitSequenceNumber snapshot_csn,
                                       Xid reader_xid = kInvalidXid) {
  ScopedRegisteredReader registered_reader(ctx, reader_xid, snapshot_csn);
  ReadOptions ro =
      MakeReadOptions(ctx, snapshot_csn, registered_reader.GetXmin());
  std::string lower_prefix = MakeDeltaCuidPrefix(1, table_id, cuid);
  std::string upper_prefix = MakeDeltaCuidPrefix(1, table_id, cuid + 1);
  Slice lower_slice(lower_prefix);
  Slice upper_slice(upper_prefix);
  ro.iterate_lower_bound = &lower_slice;
  ro.iterate_upper_bound = &upper_slice;

  AllVersionsIterator* raw_iter =
      ctx->db->GetAllVersionsForDelta(ro, ctx->workload_cf);
  if (raw_iter == nullptr) {
    std::cerr << "FAIL at GetAllVersionsForDelta: returned null for cuid "
              << cuid << " xmin=" << ro.xmin
              << " snapshot_csn=" << ro.snapshot_csn << "\n";
    std::exit(1);
  }

  auto* delta_iter = static_cast<AllVersionsIteratorForDelta*>(raw_iter);
  MergeScanResult result;
  raw_iter->SeekToFirst();
  for (; raw_iter->Valid(); raw_iter->Next()) {
    const VersionEntry entry = raw_iter->Entry();
    const std::string key = entry.key.ToString();
    // Delta merge only needs one logical delete per row key. The iterator can
    // return multiple visible versions for the same key, so de-duplicate here.
    if (result.keys_to_delete.empty() || result.keys_to_delete.back() != key) {
      result.keys_to_delete.emplace_back(key);
    }
  }

  const Status scan_status = raw_iter->status();
  result.max_visible_lsn = delta_iter->GetMaxVisibleLsn();
  result.max_visible_csn = delta_iter->GetMaxVisibleCsn();
  delete raw_iter;

  if (!scan_status.ok() && !IsExpectedDeltaScanBoundary(scan_status)) {
    std::cerr << "FAIL at GetAllVersionsForDelta scan for cuid " << cuid
              << ": " << scan_status.ToString()
              << " keys=" << result.keys_to_delete.size()
              << " max_visible_lsn=" << result.max_visible_lsn
              << " max_visible_csn=" << result.max_visible_csn << "\n";
    std::exit(1);
  }

  return result;
}

void ApplyMergeDeletes(SimContext* ctx, Transaction* txn,
                       const MergeScanResult& scan,
                       CommitSequenceNumber snapshot_csn,
                       uint32_t table_id, uint64_t cuid,
                       const char* step_name) {
  for (const auto& key : scan.keys_to_delete) {
    Status s = txn->Delete(ctx->workload_cf, key);
    if (!s.ok()) {
      ReadOptions ro = MakeReadOptions(ctx, snapshot_csn);
      std::string point_value;
      const Status point_status =
          txn->Get(ro, ctx->workload_cf, key, &point_value);
      const auto barriers = GetCommittedBarriersForCuid(ctx, table_id, cuid);
      std::cerr << "FAIL at " << step_name << ": " << s.ToString()
                << " key_size=" << key.size()
                << " snapshot_csn=" << snapshot_csn
                << " point_status=" << point_status.ToString()
                << " point_value_size=" << point_value.size()
                << " barrier_count=" << barriers.size()
                << " barriers=" << SummarizeBarriers(barriers) << "\n";
      std::exit(1);
    }
  }
}

void PutRowRange(Transaction* txn, ColumnFamilyHandle* delta_cf,
                 uint32_t table_id, uint64_t cuid, uint32_t start_row,
                 uint32_t row_count, uint64_t udseq, const std::string& value,
                 const char* step_name, std::vector<double>* latency_us,
                 uint32_t sample_interval,
                 std::atomic<uint64_t>* row_counter) {
  if (row_count == 0) {
    return;
  }
  for (uint32_t offset = 0; offset < row_count; ++offset) {
    const uint32_t row = start_row + offset;
    const std::string key = MakeDeltaKey(1, table_id, cuid, row, udseq);
    const auto put_start = std::chrono::steady_clock::now();
    RequireOk(txn->Put(delta_cf, key, value), step_name);
    if (latency_us != nullptr && sample_interval != 0 &&
        (offset % sample_interval) == 0) {
      latency_us->push_back(MicrosSince(put_start));
    }
    if (row_counter != nullptr) {
      row_counter->fetch_add(1, std::memory_order_relaxed);
    }
  }
}

void VerifyPointState(Transaction* reader, ColumnFamilyHandle* delta_cf,
                      const ReadOptions& read_options, const std::string& key,
                      bool should_exist, SimResult* result,
                      const char* step_name) {
  std::string value;
  const Status status = reader->Get(read_options, delta_cf, key, &value);
  if (should_exist) {
    if (!status.ok()) {
      result->data_errors.fetch_add(1, std::memory_order_relaxed);
      if (result->data_errors.load(std::memory_order_relaxed) <= 5) {
        std::cerr << "[ERROR] " << step_name << " expected visible key"
                  << " got=" << status.ToString() << "\n";
      }
    }
  } else if (!status.IsNotFound()) {
    result->data_errors.fetch_add(1, std::memory_order_relaxed);
    if (result->data_errors.load(std::memory_order_relaxed) <= 5) {
      std::cerr << "[ERROR] " << step_name << " expected hidden key"
                << " got=" << status.ToString() << "\n";
    }
  }
}

// --- Scan Thread ---

void RunUserScanForCuid(SimContext* ctx, const SimConfig& config,
                        SimResult* result, std::mt19937* rng,
                        uint64_t target_cuid,
                        std::vector<double>* local_scan_us,
                        double* local_scan_seconds) {
  const uint32_t table_id = TableIdForCuid(config, target_cuid);
  const uint32_t max_scan_rows = std::max<uint32_t>(config.scan_range_rows, 1);
  uint32_t start_row = (*rng)() % config.rows_per_cuid;
  uint32_t scan_rows = 1 + ((*rng)() % max_scan_rows);
  uint32_t end_row = std::min(start_row + scan_rows, config.rows_per_cuid);

  const CommitSequenceNumber reader_snap_csn =
      ctx->next_csn.load(std::memory_order_acquire);
  Xid reader_xid = kInvalidXid;
  Transaction* reader = BeginTxn(ctx, &reader_xid);
  ScopedRegisteredReader registered_reader(ctx, reader_xid, reader_snap_csn);

  ReadOptions ro =
      MakeReadOptions(ctx, reader_snap_csn, registered_reader.GetXmin());
  std::string lower = MakeDeltaKey(1, table_id, target_cuid, start_row, 0);
  std::string upper = MakeDeltaKey(1, table_id, target_cuid, end_row, 0);
  Slice lower_slice(lower), upper_slice(upper);
  ro.iterate_lower_bound = &lower_slice;
  ro.iterate_upper_bound = &upper_slice;

  const auto scan_start = std::chrono::steady_clock::now();
  Iterator* iter = reader->GetIterator(ro, ctx->workload_cf);
  uint64_t rows = 0;
  for (iter->SeekToFirst(); iter->Valid(); iter->Next()) {
    ++rows;
  }
  delete iter;
  RollbackTxn(ctx, reader);
  delete reader;
  const double scan_us = MicrosSince(scan_start);
  local_scan_us->push_back(scan_us);
  *local_scan_seconds += scan_us / 1000000.0;
  result->scan_ops.fetch_add(1, std::memory_order_relaxed);
  result->scan_rows.fetch_add(rows, std::memory_order_relaxed);
}

uint32_t ScanQuotaForCheckpoint(const SimConfig& config, uint32_t checkpoint,
                                uint32_t total_checkpoints) {
  if (config.scans_per_cuid == 0 || total_checkpoints == 0) {
    return 0;
  }
  return static_cast<uint32_t>(
      (static_cast<uint64_t>(config.scans_per_cuid) * checkpoint +
       total_checkpoints - 1) /
      total_checkpoints);
}

void SetCuidScanQuota(SimContext* ctx, uint64_t cuid, uint32_t quota) {
  if (quota == 0) {
    return;
  }
  {
    std::lock_guard<std::mutex> lock(ctx->active_mutex);
    auto it = ctx->active_cuids.find(cuid);
    if (it != ctx->active_cuids.end()) {
      it->second.quota = std::max(it->second.quota, quota);
    }
  }
  ctx->active_cv.notify_all();
}

void WaitForCuidScans(SimContext* ctx, uint64_t cuid, uint32_t target) {
  if (target == 0) {
    return;
  }
  std::unique_lock<std::mutex> lock(ctx->active_mutex);
  ctx->active_cv.wait(lock, [&]() {
    auto it = ctx->active_cuids.find(cuid);
    return it == ctx->active_cuids.end() || it->second.completed >= target;
  });
}

void AdvanceCuidScanCheckpoint(SimContext* ctx, const SimConfig& config,
                               uint64_t cuid, uint32_t checkpoint,
                               uint32_t total_checkpoints) {
  const uint32_t quota =
      ScanQuotaForCheckpoint(config, checkpoint, total_checkpoints);
  SetCuidScanQuota(ctx, cuid, quota);
  WaitForCuidScans(ctx, cuid, quota);
}

std::vector<uint32_t> RandomUpdateRowsForRound(const SimConfig& config,
                                               uint64_t cuid,
                                               uint32_t round,
                                               uint32_t row_count) {
  std::vector<uint32_t> rows;
  if (row_count == 0) {
    return rows;
  }
  if (row_count >= config.rows_per_cuid) {
    rows.resize(config.rows_per_cuid);
    std::iota(rows.begin(), rows.end(), 0);
    return rows;
  }

  rows.reserve(row_count);
  std::unordered_set<uint32_t> selected;
  selected.reserve(row_count * 2);
  std::mt19937_64 rng(0x9e3779b97f4a7c15ULL ^
                      (cuid * 0xbf58476d1ce4e5b9ULL) ^
                      ((static_cast<uint64_t>(round) + 1) *
                       0x94d049bb133111ebULL));
  if (static_cast<uint64_t>(row_count) * 2 > config.rows_per_cuid) {
    rows.resize(config.rows_per_cuid);
    std::iota(rows.begin(), rows.end(), 0);
    std::shuffle(rows.begin(), rows.end(), rng);
    rows.resize(row_count);
    std::sort(rows.begin(), rows.end());
    return rows;
  }

  while (rows.size() < row_count) {
    const uint32_t row =
        static_cast<uint32_t>(rng() % config.rows_per_cuid);
    if (selected.insert(row).second) {
      rows.push_back(row);
    }
  }
  std::sort(rows.begin(), rows.end());
  return rows;
}

void ScanThreadFunc(SimContext* ctx, const SimConfig& config,
                    SimResult* result, uint32_t seed) {
  std::mt19937 rng(seed);
  std::vector<double> local_scan_us;
  double local_scan_seconds = 0;
  const bool quota_scan_mode = config.scans_per_cuid > 0;

  while (true) {
    uint64_t target_cuid = 0;
    bool has_target = false;
    {
      std::unique_lock<std::mutex> lock(ctx->active_mutex);
      if (quota_scan_mode) {
        for (auto& entry : ctx->active_cuids) {
          CuidScanProgress& progress = entry.second;
          if (progress.scheduled < progress.quota && !progress.in_flight) {
            target_cuid = entry.first;
            ++progress.scheduled;
            progress.in_flight = true;
            has_target = true;
            break;
          }
        }
      } else if (!ctx->active_cuids.empty()) {
        auto it = ctx->active_cuids.begin();
        std::advance(it, rng() % ctx->active_cuids.size());
        target_cuid = it->first;
        has_target = true;
      }

      if (!has_target) {
        if (ctx->all_done.load(std::memory_order_acquire)) {
          break;
        }
        ctx->active_cv.wait_for(lock, std::chrono::milliseconds(1));
        continue;
      }
    }

    RunUserScanForCuid(ctx, config, result, &rng, target_cuid,
                       &local_scan_us, &local_scan_seconds);

    if (quota_scan_mode) {
      {
        std::lock_guard<std::mutex> lock(ctx->active_mutex);
        auto it = ctx->active_cuids.find(target_cuid);
        if (it != ctx->active_cuids.end()) {
          ++it->second.completed;
          it->second.in_flight = false;
        }
      }
      ctx->active_cv.notify_all();
    } else {
      // Time-based scan mode keeps the historical low-frequency background read.
      uint32_t remaining_ms = config.scan_interval_ms;
      while (remaining_ms > 0 &&
             !ctx->all_done.load(std::memory_order_acquire)) {
        const uint32_t sleep_ms = std::min<uint32_t>(remaining_ms, 10);
        std::this_thread::sleep_for(std::chrono::milliseconds(sleep_ms));
        remaining_ms -= sleep_ms;
      }
    }
  }
  {
    std::lock_guard<std::mutex> lock(result->latency_mutex);
    result->scan_latency_us.insert(result->scan_latency_us.end(),
                                   local_scan_us.begin(), local_scan_us.end());
    result->scan_seconds += local_scan_seconds;
  }
}

// --- Writer Thread: processes CUID lifecycles ---

struct WriterLocalMetrics {
  std::vector<double> insert_put_us;
  std::vector<double> update_put_us;
  std::vector<double> merge_us;
  std::vector<double> merge_prescan_us;
  std::vector<double> get_us;
};

void MergeWriterLocalMetrics(SimResult* result,
                             const WriterLocalMetrics& local) {
  std::lock_guard<std::mutex> lock(result->latency_mutex);
  result->insert_put_latency_us.insert(result->insert_put_latency_us.end(),
                                       local.insert_put_us.begin(),
                                       local.insert_put_us.end());
  result->update_put_latency_us.insert(result->update_put_latency_us.end(),
                                       local.update_put_us.begin(),
                                       local.update_put_us.end());
  result->merge_txn_us.insert(result->merge_txn_us.end(),
                              local.merge_us.begin(), local.merge_us.end());
  result->merge_prescan_latency_us.insert(
      result->merge_prescan_latency_us.end(), local.merge_prescan_us.begin(),
      local.merge_prescan_us.end());
  result->get_latency_us.insert(result->get_latency_us.end(),
                                local.get_us.begin(), local.get_us.end());
}

void ReportCuidProgress(const SimConfig& config, const std::string& mode,
                        SimResult* result) {
  const uint64_t completed =
      result->completed_cuids.fetch_add(1, std::memory_order_relaxed) + 1;
  if (UseTableActiveWorkload(config)) {
    return;
  }
  bool should_report = (completed == config.cuid_count) ||
                       (completed % 50 == 0);
  if (!should_report && config.report_interval_seconds > 0) {
    const uint64_t now_micros = NowSteadyMicros();
    const uint64_t interval_micros =
        static_cast<uint64_t>(config.report_interval_seconds) * 1000000ULL;
    uint64_t last =
        result->last_progress_report_micros.load(std::memory_order_acquire);
    while (now_micros >= last + interval_micros) {
      if (result->last_progress_report_micros.compare_exchange_weak(
              last, now_micros, std::memory_order_acq_rel,
              std::memory_order_acquire)) {
        should_report = true;
        break;
      }
    }
  }
  if (should_report) {
    std::lock_guard<std::mutex> lock(result->progress_mutex);
    std::cerr << "[" << mode << "] " << completed << "/"
              << config.cuid_count << " CUIDs done\n";
  }
}

void ReportTableProgress(const SimConfig& config, const std::string& mode,
                         SimResult* result, uint32_t first_table_id,
                         uint32_t last_table_id, uint64_t first_cuid,
                         uint64_t last_cuid, uint64_t completed_in_wave) {
  if (completed_in_wave == 0) {
    return;
  }
  const uint64_t completed_tables =
      result->completed_tables.fetch_add(completed_in_wave,
                                         std::memory_order_relaxed) +
      completed_in_wave;
  const uint64_t completed_cuids =
      result->completed_cuids.load(std::memory_order_relaxed);
  std::lock_guard<std::mutex> lock(result->progress_mutex);
  std::cerr << "[" << mode << "] " << completed_tables << "/"
            << NonEmptyTableCount(config) << " tableids done"
            << " tableid=" << first_table_id;
  if (last_table_id != first_table_id) {
    std::cerr << "-" << last_table_id;
  }
  std::cerr << " cuid=" << first_cuid;
  if (last_cuid != first_cuid) {
    std::cerr << "-" << last_cuid;
  }
  std::cerr << " completed_cuids=" << completed_cuids << "/"
            << config.cuid_count << "\n";
}

void ProcessCuidLifecycle(SimContext* ctx, const SimConfig& config,
                          const std::string& mode, SimResult* result,
                          uint64_t cuid, uint32_t table_id, bool active_cuid,
                          WriterLocalMetrics* local) {
  const ModeFeatures features = FeaturesForMode(config, mode);
  const bool table_active_workload = UseTableActiveWorkload(config);
  const std::string val = MakeValue(config.value_size);
  const uint32_t update_rows_per_round =
      table_active_workload
          ? config.update_rows_per_merge
          : RowsForPercent(config.rows_per_cuid, config.update_percent);
  const uint32_t concurrent_rows =
      table_active_workload
          ? config.late_writer_rows_per_merge
          : RowsForPercent(config.rows_per_cuid,
                           config.lifecycle_concurrent_writer_percent);
  const uint32_t late_group_a_start =
      concurrent_rows == 0 ? 0 : config.rows_per_cuid - (2 * concurrent_rows);
  const uint32_t late_group_b_start =
      concurrent_rows == 0 ? 0 : config.rows_per_cuid - concurrent_rows;
  const uint32_t rounds =
      active_cuid ? config.update_merge_rounds
                  : std::min<uint32_t>(config.update_merge_rounds, 1);
  const uint32_t scan_checkpoints = 2 + rounds;
  uint32_t scan_checkpoint = 0;
  std::vector<uint32_t> final_update_rows;
  uint64_t final_update_udseq = 1;

  // --- Phase 1: Insert ---
  {
    Transaction* txn = BeginTxn(ctx);
    PutRowRange(txn, ctx->workload_cf, table_id, cuid, /*start_row=*/0,
                config.rows_per_cuid, /*udseq=*/1, val, "insert",
                &local->insert_put_us, config.get_sample_interval, nullptr);
    PutSyntheticCUDesc(config, ctx, txn, table_id, cuid, "insert");
    CommitTxn(ctx, txn);
    delete txn;
    result->inserted_rows.fetch_add(config.rows_per_cuid,
                                    std::memory_order_relaxed);
  }

  {
    std::lock_guard<std::mutex> lock(ctx->active_mutex);
    ctx->active_cuids.emplace(cuid, CuidScanProgress{});
  }
  ctx->active_cv.notify_all();
  AdvanceCuidScanCheckpoint(ctx, config, cuid, ++scan_checkpoint,
                            scan_checkpoints);

  // --- Phase 2: Insert Merge ---
  {
    auto t0 = std::chrono::steady_clock::now();
    Xid merge_xid = kInvalidXid;
    Transaction* txn = BeginTxn(ctx, &merge_xid);
    // A merge scan has one CSN boundary. Reuse it both for rows selected by
    // this scan and for the barrier that protects concurrent late commits.
    const CommitSequenceNumber scan_start_csn =
        CurrentReaderSnapshotCsn(ctx);
    // Mainline pessimistic transactions require this before merge deletes.
    // Delta visibility still uses scan_start_csn below.
    txn->SetSnapshot();
    if (features.enable_gdct) {
      RequireOk(txn->SetCsnForValidation(scan_start_csn), "SetCsn");
    }
    const auto prescan_start = std::chrono::steady_clock::now();
    MergeScanResult scan =
        ScanVisibleRowsForCuid(ctx, table_id, cuid, scan_start_csn, merge_xid);
    local->merge_prescan_us.push_back(MicrosSince(prescan_start));
    if (features.enable_gdct) {
      auto* gt = static_cast<GaussdbTxn*>(txn);
      gt->SetDeltaMergeScanBarrier(scan_start_csn);
    }
    ApplyMergeDeletes(ctx, txn, scan, scan_start_csn, table_id, cuid,
                      "ins merge del");
    PutSyntheticCUDesc(config, ctx, txn, table_id, cuid, "insert-merged");
    result->merge_delete_rows.fetch_add(scan.keys_to_delete.size(),
                                        std::memory_order_relaxed);
    CommitTxn(ctx, txn);
    delete txn;
    local->merge_us.push_back(MicrosSince(t0));
  }
  AdvanceCuidScanCheckpoint(ctx, config, cuid, ++scan_checkpoint,
                            scan_checkpoints);

  // --- Phase 3~N: Update + Merge rounds ---
  for (uint32_t round = 0; round < rounds; ++round) {
    std::vector<uint32_t> update_rows;
    if (table_active_workload) {
      update_rows =
          RandomUpdateRowsForRound(config, cuid, round, update_rows_per_round);
    } else {
      update_rows.resize(update_rows_per_round);
      std::iota(update_rows.begin(), update_rows.end(), 0);
    }

    if (!update_rows.empty()) {
      const uint64_t update_udseq = 2 + (static_cast<uint64_t>(round) * 2);
      Transaction* txn = BeginTxn(ctx);
      ReadOptions ro = MakeReadOptions(ctx, CurrentReaderSnapshotCsn(ctx));
      for (size_t index = 0; index < update_rows.size(); ++index) {
        const uint32_t row = update_rows[index];
        std::string key = MakeDeltaKey(1, table_id, cuid, row, update_udseq);
        if (index % config.get_sample_interval == 0) {
          std::string existing;
          auto t0 = std::chrono::steady_clock::now();
          txn->Get(ro, ctx->workload_cf, key, &existing)
              .PermitUncheckedError();
          local->get_us.push_back(MicrosSince(t0));
          result->get_samples.fetch_add(1, std::memory_order_relaxed);
        }
        auto put_t0 = std::chrono::steady_clock::now();
        RequireOk(txn->Put(ctx->workload_cf, key, val), "update put");
        if (index % config.get_sample_interval == 0) {
          local->update_put_us.push_back(MicrosSince(put_t0));
        }
      }
      CommitTxn(ctx, txn);
      delete txn;
      result->update_rows.fetch_add(update_rows.size(),
                                    std::memory_order_relaxed);
      final_update_rows = std::move(update_rows);
      final_update_udseq = update_udseq;
    }

    // Update Merge
    {
      auto t0 = std::chrono::steady_clock::now();
      Xid merge_xid = kInvalidXid;
      Transaction* txn = BeginTxn(ctx, &merge_xid);
      const CommitSequenceNumber scan_start_csn =
          CurrentReaderSnapshotCsn(ctx);
      // See the insert-merge path: use one CSN for the scan and barrier.
      txn->SetSnapshot();
      if (features.enable_gdct) {
        RequireOk(txn->SetCsnForValidation(scan_start_csn), "SetCsn");
      }
      const auto prescan_start = std::chrono::steady_clock::now();
      MergeScanResult scan =
          ScanVisibleRowsForCuid(ctx, table_id, cuid, scan_start_csn,
                                 merge_xid);
      local->merge_prescan_us.push_back(MicrosSince(prescan_start));
      if (features.enable_gdct) {
        auto* gt = static_cast<GaussdbTxn*>(txn);
        gt->SetDeltaMergeScanBarrier(scan_start_csn);
      }
      Transaction* late_txn = nullptr;
      if (active_cuid && concurrent_rows > 0) {
        late_txn = BeginTxn(ctx);
        const bool write_group_a = (round % 2) == 0;
        const uint32_t late_start =
            write_group_a ? late_group_a_start : late_group_b_start;
        const uint64_t late_udseq = 3 + (static_cast<uint64_t>(round) * 2);
        PutRowRange(late_txn, ctx->workload_cf, table_id, cuid, late_start,
                    concurrent_rows, late_udseq, val, "concurrent writer put",
                    &local->update_put_us, config.get_sample_interval,
                    &result->update_rows);
        RequireOk(late_txn->FlushWriteBufferToDB(), "concurrent writer flush");
      }
      ApplyMergeDeletes(ctx, txn, scan, scan_start_csn, table_id, cuid,
                        "upd merge del");
      PutSyntheticCUDesc(config, ctx, txn, table_id, cuid,
                         "merge-" + std::to_string(round));
      result->merge_delete_rows.fetch_add(scan.keys_to_delete.size(),
                                          std::memory_order_relaxed);
      CommitTxn(ctx, txn);
      delete txn;
      if (late_txn != nullptr) {
        CommitTxn(ctx, late_txn);
        delete late_txn;
      }
      local->merge_us.push_back(MicrosSince(t0));
    }
    AdvanceCuidScanCheckpoint(ctx, config, cuid, ++scan_checkpoint,
                              scan_checkpoints);
  }

  // Verify: retired CUIDs should be empty; active CUIDs should retain only
  // the newest concurrent-writer rows after the last merge.
  if (features.enable_gdct) {
    Xid verify_xid = kInvalidXid;
    Transaction* verify_txn = BeginTxn(ctx, &verify_xid);
    const CommitSequenceNumber verify_snapshot_csn =
        CurrentReaderSnapshotCsn(ctx);
    ScopedRegisteredReader registered_reader(ctx, verify_xid,
                                             verify_snapshot_csn);
    ReadOptions ro =
        MakeReadOptions(ctx, verify_snapshot_csn, registered_reader.GetXmin());
    for (size_t index = 0; index < final_update_rows.size();
         index += std::max<uint32_t>(1, config.get_sample_interval)) {
      VerifyPointState(verify_txn, ctx->workload_cf, ro,
                       MakeDeltaKey(1, table_id, cuid, final_update_rows[index],
                                    final_update_udseq),
                       false, result, "verify post-merge update rows");
    }
    if (active_cuid && concurrent_rows > 0) {
      const uint32_t final_late_start =
          (rounds % 2) == 1 ? late_group_a_start : late_group_b_start;
      const uint64_t final_late_udseq =
          3 + (static_cast<uint64_t>(rounds - 1) * 2);
      for (uint32_t offset = 0; offset < concurrent_rows;
           offset += std::max<uint32_t>(1, config.get_sample_interval)) {
        VerifyPointState(verify_txn, ctx->workload_cf, ro,
                         MakeDeltaKey(1, table_id, cuid,
                                      final_late_start + offset,
                                      final_late_udseq),
                         true, result, "verify active late-writer rows");
      }
    }
    RollbackTxn(ctx, verify_txn);
    delete verify_txn;
  }

  if (config.scans_per_cuid > 0) {
    SetCuidScanQuota(ctx, cuid, config.scans_per_cuid);
    WaitForCuidScans(ctx, cuid, config.scans_per_cuid);
  }

  {
    std::lock_guard<std::mutex> lock(ctx->active_mutex);
    ctx->active_cuids.erase(cuid);
  }
  ctx->active_cv.notify_all();

  ReportCuidProgress(config, mode, result);
}

void WriterThreadFunc(SimContext* ctx, const SimConfig& config,
                      const std::string& mode, SimResult* result) {
  WriterLocalMetrics local;
  while (true) {
    uint64_t cuid = ctx->next_cuid.fetch_add(1, std::memory_order_relaxed);
    if (cuid > config.cuid_count) break;
    ProcessCuidLifecycle(ctx, config, mode, result, cuid,
                         TableIdForCuid(config, cuid),
                         IsLifecycleActiveCuid(config, cuid), &local);
  }
  MergeWriterLocalMetrics(result, local);
}

struct TableWork {
  TableWork(uint64_t first, uint64_t last, uint32_t table_id_arg)
      : next_cuid(first), last_cuid(last), table_id(table_id_arg) {}

  std::atomic<uint64_t> next_cuid;
  uint64_t last_cuid;
  uint32_t table_id;
};

void TableActiveWriterThreadFunc(SimContext* ctx, const SimConfig& config,
                                 const std::string& mode, SimResult* result,
                                 TableWork* work) {
  WriterLocalMetrics local;
  while (true) {
    uint64_t cuid = work->next_cuid.fetch_add(1, std::memory_order_relaxed);
    if (cuid > work->last_cuid) break;
    ProcessCuidLifecycle(ctx, config, mode, result, cuid, work->table_id,
                         /*active_cuid=*/true, &local);
  }
  MergeWriterLocalMetrics(result, local);
}

void RunLegacyWriters(SimContext* ctx, const SimConfig& config,
                      const std::string& mode, SimResult* result) {
  std::vector<std::thread> writer_threads;
  for (uint32_t i = 0; i < config.writer_threads; ++i) {
    writer_threads.emplace_back(WriterThreadFunc, ctx, std::cref(config),
                                std::cref(mode), result);
  }
  for (auto& t : writer_threads) t.join();
}

void RunOneTableActiveTable(SimContext* ctx, const SimConfig& config,
                            const std::string& mode, SimResult* result,
                            uint32_t table_offset) {
  const uint64_t first_cuid = FirstCuidForTableOffset(config, table_offset);
  if (first_cuid > config.cuid_count) {
    return;
  }
  const uint64_t last_cuid = LastCuidForTableOffset(config, table_offset);
  const uint32_t table_id = config.table_id_base + table_offset;
  TableWork work(first_cuid, last_cuid, table_id);

  std::vector<std::thread> writer_threads;
  for (uint32_t i = 0; i < config.writer_threads_per_table; ++i) {
    writer_threads.emplace_back(TableActiveWriterThreadFunc, ctx,
                                std::cref(config), std::cref(mode), result,
                                &work);
  }
  for (auto& t : writer_threads) t.join();
  ReportTableProgress(config, mode, result, table_id, table_id, first_cuid,
                      last_cuid, 1);
}

void TableActiveSlotThreadFunc(SimContext* ctx, const SimConfig& config,
                               const std::string& mode, SimResult* result,
                               std::atomic<uint32_t>* next_table_offset) {
  while (true) {
    const uint32_t table_offset =
        next_table_offset->fetch_add(1, std::memory_order_relaxed);
    if (table_offset >= config.table_count ||
        FirstCuidForTableOffset(config, table_offset) > config.cuid_count) {
      break;
    }
    RunOneTableActiveTable(ctx, config, mode, result, table_offset);
  }
}

void RunTableActiveWriters(SimContext* ctx, const SimConfig& config,
                           const std::string& mode, SimResult* result) {
  const uint32_t active_tables =
      std::max<uint32_t>(1, std::min(config.active_table_count,
                                     NonEmptyTableCount(config)));
  std::atomic<uint32_t> next_table_offset{0};
  std::vector<std::thread> table_slots;
  for (uint32_t i = 0; i < active_tables; ++i) {
    table_slots.emplace_back(TableActiveSlotThreadFunc, ctx, std::cref(config),
                             std::cref(mode), result, &next_table_offset);
  }
  for (auto& t : table_slots) t.join();
}

// --- Open/Close DB ---

ColumnFamilyOptions DeltaColumnFamilyOptionsForMode(
    const Options& options, const SimConfig& config, const std::string& mode) {
  ColumnFamilyOptions cf_options(options);
  const ModeFeatures features = FeaturesForMode(config, mode);
  cf_options.delta_options.enable_l0_partition = features.enable_partition;
  cf_options.delta_options.enable_gdct = features.enable_gdct;
  cf_options.delta_options.enable_gdct_delete_fast_path =
      config.enable_gdct_delete_fast_path_override < 0
          ? true
          : config.enable_gdct_delete_fast_path_override != 0;
  cf_options.delta_options.enable_gdct_delete_fast_path_skip_duplicate_locks =
      config.enable_gdct_delete_fast_path_skip_duplicate_locks_override < 0
          ? true
          : config.enable_gdct_delete_fast_path_skip_duplicate_locks_override !=
                0;
  cf_options.delta_options.enable_gdct_barrier_wal_persist =
      config.enable_gdct_barrier_wal_persist_override < 0
          ? true
          : config.enable_gdct_barrier_wal_persist_override != 0;
  cf_options.delta_options.l0_target_tables_per_partition =
      config.l0_target_tables_per_partition;
  cf_options.delta_options.l0_split_factor = config.l0_split_factor;
  cf_options.delta_options.l0_min_tables_to_split =
      config.l0_min_tables_to_split;
  cf_options.delta_options.l0_max_partition_count =
      config.l0_max_partition_count;
  cf_options.delta_options.gdct_manifest_group_commit_records =
      config.gdct_manifest_group_commit_records;
  cf_options.delta_options.gdct_manifest_group_commit_wait_us =
      config.gdct_manifest_group_commit_wait_us;
  return cf_options;
}

void OpenDB(const SimConfig& config, const std::string& mode,
            const std::string& db_path, SimContext* ctx) {
  const std::string cf_name = "delta";
  const bool use_default_cf = UseDefaultColumnFamilyForWorkload(config, mode);
  Env* base_env = ctx->options.env != nullptr ? ctx->options.env : Env::Default();

  ctx->options.create_if_missing = true;
  ctx->options.create_missing_column_families = true;
  ctx->options.statistics = CreateDBStatistics();
  ctx->options.write_buffer_size = config.write_buffer_size;
  ctx->options.target_file_size_base = config.target_file_size_base;
  ctx->options.disable_auto_compactions = false;
  ctx->options.level0_file_num_compaction_trigger = 4;
  ctx->options.max_background_jobs = config.max_background_jobs;
  ctx->options.max_subcompactions = config.max_subcompactions;
  using namespace std::placeholders;
  ctx->options.write_to_xlog_func =
      std::bind(&MockXlog::WriteToXlog, &ctx->xlog, _1, _2, _3, _4, _5, _6,
                _7);
  ctx->txn_db_options.write_policy = TxnDBWritePolicy::GAUSSDB;
  ctx->txn_db_options.get_oldest_xid_callback =
      std::bind(&MockOldestXidGetter::GetOldestXid, &ctx->oldest_xid_getter);
  ctx->txn_db_options.rollback_deletion_type_callback =
      [](TransactionDB*, ColumnFamilyHandle*, const Slice&) { return false; };
  // for delta HUST
  // In this path, transaction_sync_timeout == 0 means immediate timeout.
  // Set a realistic timeout and a no-op callback so high-concurrency stress
  // reads of COMMITTING rows do not throw std::bad_function_call.
  ctx->txn_db_options.transaction_sync_timeout = 600;
  ctx->txn_db_options.transaction_sync_timeout_callback =
      [](uint64_t, SequenceNumber) {};
  ctx->txn_db_options.get_dws_csn_callback =
      [ctx](uint64_t xid) {
        return ctx->dws_txn_status.GetDwsCsn(static_cast<Xid>(xid));
      };
  ctx->txn_db_options.dws_sync_xid_callback = [ctx](uint64_t xid) {
    return ctx->dws_txn_status.WaitForResolution(
        static_cast<Xid>(xid),
        std::chrono::seconds(ctx->txn_db_options.transaction_sync_timeout));
  };
  ctx->txn_db_options.interrupt_callback = []() { return false; };
  ctx->manifest_write_io_count =
      std::make_shared<std::atomic<uint64_t>>(0);
  ctx->manifest_counting_env =
      std::make_shared<ManifestCountingEnv>(base_env,
                                            ctx->manifest_write_io_count);
  ctx->options.env = ctx->manifest_counting_env.get();

  if (config.backup_mode != "off") {
    // Reserve a fresh source directory atomically as well as checking during
    // argument parsing. A runtime backup demo never removes an existing DB,
    // including one created between validation and this open.
    std::error_code ec;
    std::filesystem::create_directories(
        std::filesystem::path(db_path).parent_path(), ec);
    RequireOk(ec ? Status::IOError("create simulation parent", ec.message())
                 : Status::OK(),
              "reserve backup source parent");
    const bool created = std::filesystem::create_directory(db_path, ec);
    RequireOk(
        ec ? Status::IOError("reserve simulation source", ec.message())
           : (created ? Status::OK()
                      : Status::InvalidArgument("source path already exists")),
        "reserve backup source directory");
  } else {
    std::filesystem::remove_all(db_path);
    std::filesystem::create_directories(
        std::filesystem::path(db_path).parent_path());
  }

  if (use_default_cf) {
    RequireOk(TransactionDB::Open(ctx->options, ctx->txn_db_options, db_path,
                                  &ctx->db),
              "open vanilla default CF");
    ctx->workload_cf = ctx->db->DefaultColumnFamily();
    ctx->workload_cf_name = kDefaultColumnFamilyName;
    ctx->delta_cf = nullptr;
    return;
  }

  RequireOk(TransactionDB::Open(ctx->options, ctx->txn_db_options, db_path,
                                &ctx->db), "open bootstrap");
  ColumnFamilyHandle* cf = nullptr;
  ColumnFamilyOptions delta_cf_options =
      DeltaColumnFamilyOptionsForMode(ctx->options, config, mode);
  RequireOk(ctx->db->CreateColumnFamily(delta_cf_options, cf_name, &cf),
            "create delta CF");
  delete cf;
  delete ctx->db;
  ctx->db = nullptr;

  std::vector<ColumnFamilyDescriptor> cfs;
  cfs.emplace_back(kDefaultColumnFamilyName, ColumnFamilyOptions(ctx->options));
  cfs.emplace_back(cf_name, delta_cf_options);
  RequireOk(TransactionDB::Open(ctx->options, ctx->txn_db_options, db_path, cfs,
                                &ctx->handles, &ctx->db), "open with delta CF");
  ctx->delta_cf = ctx->handles[1];
  ctx->workload_cf = ctx->delta_cf;
  ctx->workload_cf_name = cf_name;

  auto* db_impl = static_cast<DBImpl*>(ctx->db->GetRootDB());
  auto* hotspot_mgr = db_impl == nullptr ? nullptr : db_impl->GetHotspotManager();
  if (hotspot_mgr != nullptr) {
    // TODO(delta-bench): Restore production background Delta work once this
    // harness measures the full GDCT/file-ref lifecycle. Keeping the reference
    // behavior avoids asynchronous benchmark variance, but excludes barrier
    // prune and erase-persistence costs from its results.
    hotspot_mgr->SetScheduleDeltaWorkCallback({});
  }
}

void CloseDB(SimContext* ctx) {
  for (auto* h : ctx->handles) delete h;
  ctx->handles.clear();
  ctx->workload_cf = nullptr;
  ctx->workload_cf_name.clear();
  ctx->delta_cf = nullptr;
  delete ctx->db;
  ctx->db = nullptr;
}

DeltaL0StatsSummary CollectDeltaL0Stats(DB* db, ColumnFamilyHandle* delta_cf) {
  DeltaL0StatsSummary summary;
  if (db == nullptr || delta_cf == nullptr) {
    return summary;
  }

  std::map<std::string, std::string> stats;
  if (!db->GetMapProperty(delta_cf, DB::Properties::kDeltaL0Stats, &stats)) {
    return summary;
  }

  summary.available = true;
  summary.partition_count = GetMapUInt64(stats, "partition_count");
  summary.split_count = GetMapUInt64(stats, "split_count");
  summary.directory_snapshot_bytes =
      GetMapUInt64(stats, "directory_snapshot_bytes");
  summary.get_l0_candidate_files_before_prune =
      GetMapUInt64(stats, "get_l0_candidate_files_before_prune");
  summary.get_l0_candidate_files_after_prune =
      GetMapUInt64(stats, "get_l0_candidate_files_after_prune");
  summary.get_l0_candidate_files_pruned =
      summary.get_l0_candidate_files_before_prune >
              summary.get_l0_candidate_files_after_prune
          ? summary.get_l0_candidate_files_before_prune -
                summary.get_l0_candidate_files_after_prune
          : 0;
  summary.get_l0_candidate_file_prune_pct = ReductionPercent(
      summary.get_l0_candidate_files_before_prune,
      summary.get_l0_candidate_files_after_prune);
  summary.scan_l0_candidate_files_before_prune =
      GetMapUInt64(stats, "scan_l0_candidate_files_before_prune");
  summary.scan_l0_candidate_files_after_prune =
      GetMapUInt64(stats, "scan_l0_candidate_files_after_prune");
  summary.scan_l0_candidate_files_pruned =
      summary.scan_l0_candidate_files_before_prune >
              summary.scan_l0_candidate_files_after_prune
          ? summary.scan_l0_candidate_files_before_prune -
                summary.scan_l0_candidate_files_after_prune
          : 0;
  summary.scan_l0_candidate_file_prune_pct = ReductionPercent(
      summary.scan_l0_candidate_files_before_prune,
      summary.scan_l0_candidate_files_after_prune);
  summary.legacy_l0_file_count_without_meta =
      GetMapUInt64(stats, "legacy_l0_file_count_without_meta");
  summary.old_parent_l0_file_count =
      GetMapUInt64(stats, "old_parent_l0_file_count");

  for (uint64_t index = 0; index < summary.partition_count; ++index) {
    const std::string prefix = "partition." + std::to_string(index) + ".";
    const uint64_t observed =
        GetMapUInt64(stats, prefix + "observed_table_count");
    const uint64_t l0_files =
        GetMapUInt64(stats, prefix + "l0_file_count");
    const uint64_t l0_bytes =
        GetMapUInt64(stats, prefix + "l0_bytes");
    summary.total_partition_observed_table_count += observed;
    summary.total_partition_l0_file_count += l0_files;
    summary.total_partition_l0_bytes += l0_bytes;
    if (l0_files > 0) {
      ++summary.non_empty_partition_count;
    }
    summary.max_partition_observed_table_count =
        std::max(summary.max_partition_observed_table_count, observed);
    summary.max_partition_l0_file_count =
        std::max(summary.max_partition_l0_file_count, l0_files);
    summary.max_partition_l0_bytes =
        std::max(summary.max_partition_l0_bytes, l0_bytes);
  }
  return summary;
}

ManifestFileStats CollectManifestFileStats(const std::string& db_path,
                                           uint64_t write_io_count) {
  ManifestFileStats stats;
  stats.write_io_count = write_io_count;
  namespace fs = std::filesystem;

  const fs::path db_dir(db_path);
  std::error_code ec;
  if (!fs::exists(db_dir, ec) || ec) {
    return stats;
  }

  for (const auto& entry : fs::directory_iterator(db_dir, ec)) {
    if (ec) {
      break;
    }
    const fs::path path = entry.path();
    const std::string filename = path.filename().string();
    if (filename.rfind("MANIFEST-", 0) != 0) {
      continue;
    }
    std::error_code status_ec;
    if (!entry.is_regular_file(status_ec) || status_ec) {
      continue;
    }
    const uint64_t bytes = entry.file_size(status_ec);
    if (status_ec) {
      continue;
    }
    ++stats.file_count;
    stats.total_bytes += bytes;
    stats.max_file_bytes = std::max(stats.max_file_bytes, bytes);
  }
  return stats;
}

// --- Run ---

class SimulationBackupSourceLease final : public GaussdbTableBackupSourceLease {
 public:
  explicit SimulationBackupSourceLease(SimContext* ctx) : ctx_(ctx) {}
  ~SimulationBackupSourceLease() override {
    if (reader_xid_ != kInvalidXid) {
      ctx_->oldest_xid_getter.UnregisterReader(reader_xid_);
    }
  }
  void RegisterSnapshot() {
    // Local callers have drained all transactions before entering the native
    // provider. Upstream callers hold the publication fence here through S.
    read_options.snapshot_csn = CurrentReaderSnapshotCsn(ctx_);
    reader_xid_ = ctx_->next_xid.fetch_add(1, std::memory_order_relaxed);
    read_options.xmin = ctx_->oldest_xid_getter.RegisterReaderAtCurrentXmin(
        reader_xid_, read_options.snapshot_csn);
  }
  Status Revalidate() const override {
    // The simulation catalog is immutable for RunOneMode's entire lifetime;
    // reader ownership and both CF handles are retained through publication.
    if (reader_xid_ == kInvalidXid ||
        ctx_->oldest_xid_getter.GetOldestXid() > read_options.xmin) {
      return Status::Aborted("simulation backup reader lost its xmin pin");
    }
    return Status::OK();
  }
  Status SnapshotAcquired(SequenceNumber) override {
    publication_fence.reset();  // Only the short C/S publication window.
    return Status::OK();
  }
  std::unique_ptr<SimulationBackupCoordinator::LocalPause> local_pause;
  std::unique_ptr<SimulationBackupCoordinator::PublicationFence>
      publication_fence;

 private:
  SimContext* ctx_;
  Xid reader_xid_ = kInvalidXid;
};

Status RunRequestedBackup(SimContext* ctx, const SimConfig& config,
                          SimResult* result) {
  std::error_code ec;
  std::string job_dir;
  for (uint64_t attempt = 0; attempt < 100; ++attempt) {
    job_dir = config.db_root + "/backup-" + result->mode + "-" +
              std::to_string(NowSteadyMicros()) + "-" + std::to_string(attempt);
    if (std::filesystem::create_directory(job_dir, ec)) break;
    if (ec) return Status::IOError("create backup job directory", ec.message());
    job_dir.clear();
  }
  if (job_dir.empty()) return Status::IOError("cannot reserve backup job path");

  DeltaKeyLayoutTableBackupRuntimeRequest request;
  request.options.backup_root = job_dir;
  request.options.backup_id = "snapshot";
  for (const auto cf :
       {TableBackupColumnFamily::kDefault, TableBackupColumnFamily::kDelta}) {
    if (config.backup_cf != "both" &&
        config.backup_cf !=
            (cf == TableBackupColumnFamily::kDefault ? "default" : "delta"))
      continue;
    DeltaKeyLayoutTableBackupScope scope;
    scope.column_family = cf;
    scope.mode = config.backup_tables == "all"
                     ? TableBackupSelectionMode::kAll
                     : TableBackupSelectionMode::kExplicit;
    if (scope.mode == TableBackupSelectionMode::kExplicit) {
      for (const auto id : config.backup_table_ids)
        scope.tables.push_back({1, id});
    }
    request.scopes.push_back(std::move(scope));
  }

  const bool local = config.backup_mode == "local";
  // Lock order is EXTERNAL admission drain -> native local publication gate.
  // Draining in acquire_source would invert commit's order and can deadlock.
  std::unique_ptr<SimulationBackupCoordinator::LocalPause> local_pause;
  if (local) {
    const uint64_t start = NowSteadyMicros();
    Status s = ctx->backup_coordinator.AcquireLocalPause(
        config.backup_drain_timeout_ms, &local_pause);
    result->backup_drain_us = NowSteadyMicros() - start;
    if (!s.ok()) return s;
  }
  GaussdbTableBackupProviderOptions options;
  options.protection = local ? GaussdbTableBackupProtection::kLocalConservative
                             : GaussdbTableBackupProtection::kUpstreamManaged;
  options.publication_drain_timeout_ms = config.backup_drain_timeout_ms;
  options.acquire_source =
      [&](const DeltaKeyLayoutTableBackupRuntimeRequest& r,
          std::unique_ptr<GaussdbTableBackupSourceLease>* out) {
        auto lease = std::make_unique<SimulationBackupSourceLease>(ctx);
        if (local) {
          lease->local_pause = std::move(local_pause);
        } else {
          Status s = ctx->backup_coordinator.AcquirePublicationFence(
              config.backup_drain_timeout_ms, &lease->publication_fence);
          if (!s.ok()) return s;
        }
        lease->RegisterSnapshot();
        // This immutable synthetic catalog includes configured but unwritten
        // tables. It asserts no relationship to a production logical table ID.
        for (const auto& scope : r.scopes) {
          if (scope.mode == TableBackupSelectionMode::kAll) {
            for (uint32_t i = 0; i < config.table_count; ++i) {
              lease->targets.push_back({scope.column_family,
                                        {1, config.table_id_base + i},
                                        "simulation-fixed-schema-v1"});
            }
          } else {
            for (const auto& table : scope.tables) {
              lease->targets.push_back(
                  {scope.column_family, table, "simulation-fixed-schema-v1"});
            }
          }
        }
        *out = std::move(lease);
        return Status::OK();
      };
  std::unique_ptr<TableBackupContextProvider> provider;
  Status s = NewGaussdbTableBackupContextProvider(ctx->db, options, &provider);
  if (!s.ok()) return s;
  return RunSimulationTableBackup(
      ctx->db, ctx->handles.front(), ctx->delta_cf, provider.get(), request,
      config.restore_targets, job_dir + "/restored",
      config.backup_reference_max_bytes, &result->backup);
}

void BackupRequestThread(SimContext* ctx, const SimConfig& config,
                         SimResult* result,
                         std::chrono::steady_clock::time_point writer_start) {
  try {
    std::mt19937_64 rng(config.backup_seed);
    const auto delay = std::chrono::milliseconds(
        config.backup_after_ms + std::uniform_int_distribution<uint64_t>(
                                     0, config.backup_jitter_ms)(rng));
    // Only a request scheduler lives at startup. Acquire happens below, after
    // the external request/delay, first insert commit, and liveness checks.
    while (!ctx->all_done.load(std::memory_order_acquire)) {
      std::error_code ec;
      const bool arrived =
          config.backup_trigger_file.empty()
              ? std::chrono::steady_clock::now() >= writer_start + delay
              : std::filesystem::exists(config.backup_trigger_file, ec);
      if (ec) {
        result->backup_status = "request file error: " + ec.message();
        return;
      }
      if (arrived &&
          result->inserted_rows.load(std::memory_order_acquire) > 0) {
        const uint64_t completed = result->completed_cuids.load();
        if (completed >= config.cuid_count || ctx->all_done.load()) break;
        result->backup_triggered = true;
        result->backup_trigger_inserted_rows = result->inserted_rows.load();
        result->backup_trigger_completed_cuids = completed;
        std::cerr << "BACKUP_REQUEST_TRIGGERED mode=" << config.backup_mode
                  << " inserted_rows=" << result->backup_trigger_inserted_rows
                  << " completed_cuids=" << completed << "\n";
        result->backup_status =
            RunRequestedBackup(ctx, config, result).ToString();
        std::cerr << "BACKUP_REQUEST_FINISHED " << result->backup_status
                  << "\n";
        return;
      }
      std::unique_lock<std::mutex> lock(ctx->active_mutex);
      ctx->active_cv.wait_for(lock, std::chrono::milliseconds(1));
    }
    result->backup_status =
        "not executed: workload ended before runtime request";
  } catch (const std::exception& e) {
    result->backup_status = std::string("backup exception: ") + e.what();
  }
}

void RunOneMode(const SimConfig& config, const std::string& mode,
                SimResult* result) {
  const auto mode_start = std::chrono::steady_clock::now();
  SimContext ctx;
  result->backup_requested = config.backup_mode != "off";
  ctx.backup_coordinator.Enable(result->backup_requested);
  const ModeFeatures features = FeaturesForMode(config, mode);
  result->mode = mode;
  result->enable_partition = features.enable_partition;
  result->enable_gdct = features.enable_gdct;
  result->enable_gdct_delete_fast_path =
      features.enable_gdct &&
      (config.enable_gdct_delete_fast_path_override < 0 ||
       config.enable_gdct_delete_fast_path_override != 0);
  result->enable_gdct_delete_fast_path_skip_duplicate_locks =
      result->enable_gdct_delete_fast_path &&
      (config.enable_gdct_delete_fast_path_skip_duplicate_locks_override < 0 ||
       config.enable_gdct_delete_fast_path_skip_duplicate_locks_override != 0);
  result->enable_gdct_barrier_wal_persist =
      result->enable_gdct &&
      (config.enable_gdct_barrier_wal_persist_override < 0 ||
       config.enable_gdct_barrier_wal_persist_override != 0);
  result->cuid_count = config.cuid_count;
  result->last_progress_report_micros.store(
      NowSteadyMicros(), std::memory_order_release);

  std::string db_path = config.db_root + "/" + mode;
  std::cerr << "[" << mode << "] opening db at " << db_path << "\n";
  OpenDB(config, mode, db_path, &ctx);
  result->workload_cf = ctx.workload_cf_name;
  std::cerr << "[" << mode << "] db opened\n";

  // Start scan threads
  std::vector<std::thread> scan_threads;
  for (uint32_t i = 0; i < config.scan_threads; ++i) {
    scan_threads.emplace_back(ScanThreadFunc, &ctx, std::cref(config),
                              result, 42 + i);
  }

  const auto total_start = std::chrono::steady_clock::now();
  std::thread backup_thread;
  if (result->backup_requested) {
    std::cerr << "BACKUP_REQUEST_READY mode=" << config.backup_mode << "\n";
    backup_thread = std::thread(BackupRequestThread, &ctx, std::cref(config),
                                result, total_start);
  }
  if (UseTableActiveWorkload(config)) {
    RunTableActiveWriters(&ctx, config, mode, result);
  } else {
    RunLegacyWriters(&ctx, config, mode, result);
  }
  result->writer_seconds = SecondsSince(total_start);
  result->total_seconds = result->writer_seconds;

  // Stop scan threads
  ctx.all_done.store(true, std::memory_order_release);
  ctx.active_cv.notify_all();
  for (auto& t : scan_threads) t.join();
  // Source handles and business coordinators must outlive export/restore.
  // Manual compaction and CloseDB are deliberately after this join.
  if (backup_thread.joinable()) backup_thread.join();
  result->backup_admission_wait_us = ctx.backup_coordinator.admission_wait_us();
  result->backup_publication_wait_us =
      ctx.backup_coordinator.publication_wait_us();
  result->backup_admission_wait_count =
      ctx.backup_coordinator.admission_wait_count();
  result->backup_publication_wait_count =
      ctx.backup_coordinator.publication_wait_count();
  result->backup_local_pause_us = ctx.backup_coordinator.local_pause_us();
  result->backup_publication_fence_us =
      ctx.backup_coordinator.publication_fence_us();

  result->delta_l0_precompact = CollectDeltaL0Stats(ctx.db, ctx.delta_cf);

  if (config.compact_after_write) {
    const auto compact_start = std::chrono::steady_clock::now();
    CompactRangeOptions compact_options;
    compact_options.change_level = true;
    compact_options.allow_write_stall = true;
    compact_options.max_subcompactions = config.max_subcompactions;
    RequireOk(ctx.db->CompactRange(compact_options, ctx.workload_cf, nullptr,
                                   nullptr),
              "manual compact");
    result->manual_compact_seconds = SecondsSince(compact_start);
  }

  result->delta_l0_postcompact = CollectDeltaL0Stats(ctx.db, ctx.delta_cf);

  // Collect stats
  std::string val;
  ctx.db->GetProperty(ctx.workload_cf, "rocksdb.estimate-live-data-size", &val);
  result->estimate_live_data_size = std::stoull(val);
  ctx.db->GetProperty(ctx.workload_cf, "rocksdb.live-sst-files-size", &val);
  result->live_sst_bytes = std::stoull(val);

  auto* stats = ctx.options.statistics.get();
  result->wal_bytes = stats->getTickerCount(WAL_FILE_BYTES);
  result->flush_write_bytes = stats->getTickerCount(FLUSH_WRITE_BYTES);
  result->compact_read_bytes = stats->getTickerCount(COMPACT_READ_BYTES);
  result->compact_write_bytes = stats->getTickerCount(COMPACT_WRITE_BYTES);
  result->num_subcompactions_scheduled =
      GetHistogramData(ctx.options.statistics, NUM_SUBCOMPACTIONS_SCHEDULED)
          .sum;
  const HistogramData flush_time =
      GetHistogramData(ctx.options.statistics, FLUSH_TIME);
  result->flush_time_micros = flush_time.sum;
  result->flush_count = flush_time.count;
  const HistogramData compaction_time =
      GetHistogramData(ctx.options.statistics, COMPACTION_TIME);
  result->compaction_time_micros = compaction_time.sum;
  result->compaction_count = compaction_time.count;
  const HistogramData subcompaction_setup =
      GetHistogramData(ctx.options.statistics, SUBCOMPACTION_SETUP_TIME);
  result->subcompaction_setup_micros = subcompaction_setup.sum;
  result->subcompaction_setup_count = subcompaction_setup.count;

  auto* db_impl = static_cast<DBImpl*>(ctx.db->GetRootDB());
  auto* hotspot_mgr = db_impl == nullptr ? nullptr : db_impl->GetHotspotManager();
  if (hotspot_mgr != nullptr) {
    const auto gdct_stats = hotspot_mgr->GetRuntimeStats();
    result->gdct_read_visibility_checks = gdct_stats.read_visibility_checks;
    result->gdct_read_slow_path_checks = gdct_stats.read_slow_path_checks;
    result->gdct_compaction_visibility_checks =
        gdct_stats.compaction_visibility_checks;
    result->gdct_compaction_slow_path_checks =
        gdct_stats.compaction_slow_path_checks;
    result->gdct_lookup_row_csn_calls = gdct_stats.lookup_row_csn_calls;
    result->gdct_lookup_row_csn_failures = gdct_stats.lookup_row_csn_failures;
    result->gdct_journal_append_batches = gdct_stats.journal_append_batches;
    result->gdct_journal_appended_records = gdct_stats.journal_appended_records;
    result->gdct_journal_sync_calls = gdct_stats.journal_sync_calls;
    result->gdct_snapshot_schedule_calls = gdct_stats.snapshot_schedule_calls;
    result->gdct_snapshot_rotate_calls = gdct_stats.snapshot_rotate_calls;
    result->gdct_delete_fast_path_rows =
        gdct_stats.gdct_delete_fast_path_rows;
    result->gdct_delete_fast_path_markers =
        gdct_stats.gdct_delete_fast_path_markers;
    result->gdct_delete_fast_path_cuids =
        gdct_stats.gdct_delete_fast_path_cuids;
    result->gdct_delete_fast_path_skipped_locks =
        gdct_stats.gdct_delete_fast_path_skipped_locks;
    result->gdct_intercepted_delete_records =
        gdct_stats.gdct_intercepted_delete_records;
    result->gdct_committed_barriers = gdct_stats.gdct_committed_barriers;
    result->gdct_manifest_barrier_add_batches =
        gdct_stats.gdct_manifest_barrier_add_batches;
    result->gdct_manifest_barrier_add_records =
        gdct_stats.gdct_manifest_barrier_add_records;
    result->gdct_manifest_barrier_add_waiters =
        gdct_stats.gdct_manifest_barrier_add_waiters;
    result->gdct_manifest_barrier_add_avg_batch_size =
        gdct_stats.gdct_manifest_barrier_add_batches == 0
            ? 0.0
            : static_cast<double>(
                  gdct_stats.gdct_manifest_barrier_add_records) /
                  static_cast<double>(
                      gdct_stats.gdct_manifest_barrier_add_batches);
    result->gdct_memory_bytes = hotspot_mgr->ApproximateMemoryUsage();
  }

  CloseDB(&ctx);
  const uint64_t manifest_write_io_count =
      ctx.manifest_write_io_count == nullptr
          ? 0
          : ctx.manifest_write_io_count->load(std::memory_order_relaxed);
  const ManifestFileStats manifest_stats =
      CollectManifestFileStats(db_path, manifest_write_io_count);
  result->manifest_write_io_count = manifest_stats.write_io_count;
  result->manifest_file_count = manifest_stats.file_count;
  result->manifest_total_bytes = manifest_stats.total_bytes;
  result->manifest_max_file_bytes = manifest_stats.max_file_bytes;
  result->mode_wall_seconds = SecondsSince(mode_start);
  std::cerr << "[" << mode << "] db closed\n";
  ArchiveRocksDBLogs(db_path, config.archive_log_dir, mode);
  if (config.destroy_after) {
    std::filesystem::remove_all(db_path);
  }
}

void PrintDeltaL0StatsJson(const char* name, const DeltaL0StatsSummary& s,
                           bool trailing_comma) {
  std::cout
      << "  \"" << name << "\": {\n"
      << "    \"available\": " << (s.available ? "true" : "false") << ",\n"
      << "    \"partition_count\": " << s.partition_count << ",\n"
      << "    \"split_count\": " << s.split_count << ",\n"
      << "    \"directory_snapshot_bytes\": "
      << s.directory_snapshot_bytes << ",\n"
      << "    \"get_l0_candidate_files_before_prune\": "
      << s.get_l0_candidate_files_before_prune << ",\n"
      << "    \"get_l0_candidate_files_after_prune\": "
      << s.get_l0_candidate_files_after_prune << ",\n"
      << "    \"get_l0_candidate_files_pruned\": "
      << s.get_l0_candidate_files_pruned << ",\n"
      << "    \"get_l0_candidate_file_prune_pct\": "
      << s.get_l0_candidate_file_prune_pct << ",\n"
      << "    \"scan_l0_candidate_files_before_prune\": "
      << s.scan_l0_candidate_files_before_prune << ",\n"
      << "    \"scan_l0_candidate_files_after_prune\": "
      << s.scan_l0_candidate_files_after_prune << ",\n"
      << "    \"scan_l0_candidate_files_pruned\": "
      << s.scan_l0_candidate_files_pruned << ",\n"
      << "    \"scan_l0_candidate_file_prune_pct\": "
      << s.scan_l0_candidate_file_prune_pct << ",\n"
      << "    \"legacy_l0_file_count_without_meta\": "
      << s.legacy_l0_file_count_without_meta << ",\n"
      << "    \"old_parent_l0_file_count\": "
      << s.old_parent_l0_file_count << ",\n"
      << "    \"total_partition_observed_table_count\": "
      << s.total_partition_observed_table_count << ",\n"
      << "    \"non_empty_partition_count\": "
      << s.non_empty_partition_count << ",\n"
      << "    \"total_partition_l0_file_count\": "
      << s.total_partition_l0_file_count << ",\n"
      << "    \"total_partition_l0_bytes\": "
      << s.total_partition_l0_bytes << ",\n"
      << "    \"max_partition_observed_table_count\": "
      << s.max_partition_observed_table_count << ",\n"
      << "    \"max_partition_l0_file_count\": "
      << s.max_partition_l0_file_count << ",\n"
      << "    \"max_partition_l0_bytes\": "
      << s.max_partition_l0_bytes << "\n"
      << "  }" << (trailing_comma ? "," : "") << "\n";
}

std::string BackupJsonString(const std::string& value) {
  std::ostringstream out;
  out << '"';
  for (const unsigned char ch : value) {
    if (ch == '"' || ch == '\\')
      out << '\\' << ch;
    else if (ch < 0x20)
      out << "\\u" << std::hex << std::setw(4) << std::setfill('0')
          << static_cast<unsigned>(ch);
    else
      out << ch;
  }
  out << '"';
  return out.str();
}

void PrintBackupJson(const SimConfig& config, const SimResult& r) {
  const auto number = [](const char* key, uint64_t value) {
    std::cout << "  \"backup_" << key << "\": " << value << ",\n";
  };
  const auto string = [](const char* key, const std::string& value) {
    std::cout << "  \"backup_" << key << "\": " << BackupJsonString(value)
              << ",\n";
  };
  std::cout << "  \"backup_requested\": "
            << (r.backup_requested ? "true" : "false") << ",\n"
            << "  \"backup_triggered\": "
            << (r.backup_triggered ? "true" : "false") << ",\n"
            << "  \"backup_verified\": "
            << (r.backup.verified ? "true" : "false") << ",\n";
  string("mode", config.backup_mode);
  string("cf", config.backup_cf);
  string("tables", config.backup_tables);
  string("status", r.backup_status);
  string("dir", r.backup.backup.backup_dir);
  string("restore_dir", r.backup.restore_dir);
  string("restore_cf", config.restore_cf);
  string("restore_tables", config.restore_tables);
  number("restore_reference_entries", r.backup.restore_reference_entries);
  number("restore_reference_bytes", r.backup.restore_reference_bytes);
  number("restore_entry_count", r.backup.restored.entry_count);
  number("restore_target_count", r.backup.restored.target_count);
  number("restore_file_count", r.backup.restored.file_count);
  number("trigger_inserted_rows", r.backup_trigger_inserted_rows);
  number("trigger_completed_cuids", r.backup_trigger_completed_cuids);
  number("snapshot_sequence", r.backup.backup.snapshot_sequence);
  number("snapshot_csn", r.backup.backup.snapshot_csn);
  number("snapshot_xmin", r.backup.backup.xmin);
  number("reference_entries", r.backup.reference_entries);
  number("reference_bytes", r.backup.reference_bytes);
  number("entry_count", r.backup.backup.entry_count);
  number("target_count", r.backup.backup.target_count);
  number("file_count", r.backup.backup.file_count);
  number("acquire_us", r.backup.acquire_us);
  number("reference_scan_us", r.backup.reference_scan_us);
  number("context_hold_us", r.backup.context_hold_us);
  number("total_us", r.backup.backup_total_us);
  number("restore_us", r.backup.restore_us);
  number("verify_us", r.backup.verify_us);
  number("drain_us", r.backup_drain_us);
  number("admission_wait_us", r.backup_admission_wait_us);
  number("admission_wait_count", r.backup_admission_wait_count);
  number("publication_wait_us", r.backup_publication_wait_us);
  number("publication_wait_count", r.backup_publication_wait_count);
  number("local_pause_us", r.backup_local_pause_us);
  number("publication_fence_us", r.backup_publication_fence_us);
}

void PrintResult(const SimConfig& config, SimResult& r) {
  const uint64_t completed_cuids = r.completed_cuids.load();
  const uint64_t completed_tables = r.completed_tables.load();
  const uint64_t inserted_rows = r.inserted_rows.load();
  const uint64_t update_rows = r.update_rows.load();
  const uint64_t merge_delete_rows = r.merge_delete_rows.load();
  const uint64_t logical_write_ops =
      inserted_rows + update_rows + merge_delete_rows;
  const uint64_t merge_txns = r.merge_txn_us.size();

  std::cout << std::fixed << std::setprecision(1);
  std::cout << "{\n"
    << "  \"mode\": \"" << r.mode << "\",\n"
    << "  \"workload_cf\": \"" << r.workload_cf << "\",\n"
    << "  \"enable_partition\": "
    << (r.enable_partition ? "true" : "false") << ",\n"
    << "  \"enable_gdct\": " << (r.enable_gdct ? "true" : "false") << ",\n"
    << "  \"enable_gdct_delete_fast_path\": "
    << (r.enable_gdct_delete_fast_path ? "true" : "false") << ",\n"
    << "  \"enable_gdct_delete_fast_path_skip_duplicate_locks\": "
    << (r.enable_gdct_delete_fast_path_skip_duplicate_locks ? "true"
                                                            : "false")
    << ",\n"
    << "  \"enable_gdct_barrier_wal_persist\": "
    << (r.enable_gdct_barrier_wal_persist ? "true" : "false") << ",\n"
    << "  \"workload_model\": \"" << config.workload_model << "\",\n"
    << "  \"table_assignment\": \"" << config.table_assignment << "\",\n"
    << "  \"table_count\": " << config.table_count << ",\n"
    << "  \"non_empty_table_count\": " << NonEmptyTableCount(config) << ",\n"
    << "  \"cuid_count\": " << r.cuid_count << ",\n"
    << "  \"rows_per_cuid\": " << config.rows_per_cuid << ",\n"
    << "  \"active_table_count\": " << config.active_table_count << ",\n"
    << "  \"writer_threads_per_table\": "
    << config.writer_threads_per_table << ",\n"
    << "  \"update_rows_per_merge\": "
    << config.update_rows_per_merge << ",\n"
    << "  \"late_writer_rows_per_merge\": "
    << config.late_writer_rows_per_merge << ",\n"
    << "  \"update_percent\": " << config.update_percent << ",\n"
    << "  \"update_merge_rounds\": " << config.update_merge_rounds << ",\n"
    << "  \"lifecycle_active_cuid_percent\": "
    << config.lifecycle_active_cuid_percent << ",\n"
    << "  \"lifecycle_concurrent_writer_percent\": "
    << config.lifecycle_concurrent_writer_percent << ",\n"
    << "  \"writer_threads\": " << config.writer_threads << ",\n"
    << "  \"scan_threads\": " << config.scan_threads << ",\n"
    << "  \"scan_interval_ms\": " << config.scan_interval_ms << ",\n"
    << "  \"scans_per_cuid\": " << config.scans_per_cuid << ",\n"
    << "  \"scan_range_rows\": " << config.scan_range_rows << ",\n"
    << "  \"max_background_jobs\": " << config.max_background_jobs << ",\n"
    << "  \"max_subcompactions\": " << config.max_subcompactions << ",\n"
    << "  \"l0_target_tables_per_partition\": "
    << config.l0_target_tables_per_partition << ",\n"
    << "  \"l0_split_factor\": " << config.l0_split_factor << ",\n"
    << "  \"l0_min_tables_to_split\": "
    << config.l0_min_tables_to_split << ",\n"
    << "  \"l0_max_partition_count\": "
    << config.l0_max_partition_count << ",\n"
    << "  \"total_seconds\": " << r.total_seconds << ",\n"
    << "  \"writer_seconds\": " << r.writer_seconds << ",\n"
    << "  \"mode_wall_seconds\": " << r.mode_wall_seconds << ",\n"
    << "  \"manual_compact_seconds\": " << r.manual_compact_seconds << ",\n"
    << "  \"completed_cuids\": " << completed_cuids << ",\n"
    << "  \"completed_tables\": " << completed_tables << ",\n"
    << "  \"merge_txns\": " << merge_txns << ",\n"
    << "  \"inserted_rows\": " << inserted_rows << ",\n"
    << "  \"merge_delete_rows\": " << merge_delete_rows << ",\n"
    << "  \"update_rows\": " << update_rows << ",\n"
    << "  \"logical_write_ops\": " << logical_write_ops << ",\n"
    << "  \"cuid_per_sec\": "
    << RatePerSecond(completed_cuids, r.writer_seconds) << ",\n"
    << "  \"merge_txns_per_sec\": "
    << RatePerSecond(merge_txns, r.writer_seconds) << ",\n"
    << "  \"insert_rows_per_sec\": "
    << RatePerSecond(inserted_rows, r.writer_seconds) << ",\n"
    << "  \"update_rows_per_sec\": "
    << RatePerSecond(update_rows, r.writer_seconds) << ",\n"
    << "  \"merge_delete_rows_per_sec\": "
    << RatePerSecond(merge_delete_rows, r.writer_seconds) << ",\n"
    << "  \"logical_write_ops_per_sec\": "
    << RatePerSecond(logical_write_ops, r.writer_seconds) << ",\n"
    << "  \"scan_ops\": " << r.scan_ops.load() << ",\n"
    << "  \"scan_rows\": " << r.scan_rows.load() << ",\n"
    << "  \"get_samples\": " << r.get_samples.load() << ",\n"
    << "  \"data_errors\": " << r.data_errors.load() << ",\n"
    << "  \"insert_put_p50_us\": "
    << Percentile(&r.insert_put_latency_us, 0.50) << ",\n"
    << "  \"insert_put_p95_us\": "
    << Percentile(&r.insert_put_latency_us, 0.95) << ",\n"
    << "  \"insert_put_p99_us\": "
    << Percentile(&r.insert_put_latency_us, 0.99) << ",\n"
    << "  \"update_put_p50_us\": "
    << Percentile(&r.update_put_latency_us, 0.50) << ",\n"
    << "  \"update_put_p95_us\": "
    << Percentile(&r.update_put_latency_us, 0.95) << ",\n"
    << "  \"update_put_p99_us\": "
    << Percentile(&r.update_put_latency_us, 0.99) << ",\n"
    << "  \"merge_txn_p50_us\": " << Percentile(&r.merge_txn_us, 0.50) << ",\n"
    << "  \"merge_txn_p95_us\": " << Percentile(&r.merge_txn_us, 0.95) << ",\n"
    << "  \"merge_txn_p99_us\": " << Percentile(&r.merge_txn_us, 0.99) << ",\n"
    << "  \"merge_prescan_p50_us\": "
    << Percentile(&r.merge_prescan_latency_us, 0.50) << ",\n"
    << "  \"merge_prescan_p95_us\": "
    << Percentile(&r.merge_prescan_latency_us, 0.95) << ",\n"
    << "  \"merge_prescan_p99_us\": "
    << Percentile(&r.merge_prescan_latency_us, 0.99) << ",\n"
    << "  \"scan_seconds\": " << r.scan_seconds << ",\n"
    << "  \"scan_p50_us\": " << Percentile(&r.scan_latency_us, 0.50) << ",\n"
    << "  \"scan_p95_us\": " << Percentile(&r.scan_latency_us, 0.95) << ",\n"
    << "  \"scan_p99_us\": " << Percentile(&r.scan_latency_us, 0.99) << ",\n"
    << "  \"get_p50_us\": " << Percentile(&r.get_latency_us, 0.50) << ",\n"
    << "  \"get_p95_us\": " << Percentile(&r.get_latency_us, 0.95) << ",\n"
    << "  \"get_p99_us\": " << Percentile(&r.get_latency_us, 0.99) << ",\n"
    << "  \"estimate_live_data_size\": " << r.estimate_live_data_size << ",\n"
    << "  \"live_sst_bytes\": " << r.live_sst_bytes << ",\n"
    << "  \"wal_bytes\": " << r.wal_bytes << ",\n"
    << "  \"flush_write_bytes\": " << r.flush_write_bytes << ",\n"
    << "  \"compact_read_bytes\": " << r.compact_read_bytes << ",\n"
    << "  \"compact_write_bytes\": " << r.compact_write_bytes << ",\n"
    << "  \"manifest_write_io_count\": " << r.manifest_write_io_count
    << ",\n"
    << "  \"manifest_file_count\": " << r.manifest_file_count << ",\n"
    << "  \"manifest_total_bytes\": " << r.manifest_total_bytes << ",\n"
    << "  \"manifest_max_file_bytes\": "
    << r.manifest_max_file_bytes << ",\n"
    << "  \"flush_time_micros\": " << r.flush_time_micros << ",\n"
    << "  \"flush_count\": " << r.flush_count << ",\n"
    << "  \"compaction_time_micros\": " << r.compaction_time_micros << ",\n"
    << "  \"compaction_count\": " << r.compaction_count << ",\n"
    << "  \"subcompaction_setup_micros\": "
    << r.subcompaction_setup_micros << ",\n"
    << "  \"subcompaction_setup_count\": "
    << r.subcompaction_setup_count << ",\n"
    << "  \"num_subcompactions_scheduled\": "
    << r.num_subcompactions_scheduled << ",\n"
    << "  \"gdct_read_visibility_checks\": "
    << r.gdct_read_visibility_checks << ",\n"
    << "  \"gdct_read_slow_path_checks\": "
    << r.gdct_read_slow_path_checks << ",\n"
    << "  \"gdct_compaction_visibility_checks\": "
    << r.gdct_compaction_visibility_checks << ",\n"
    << "  \"gdct_compaction_slow_path_checks\": "
    << r.gdct_compaction_slow_path_checks << ",\n"
    << "  \"gdct_lookup_row_csn_calls\": "
    << r.gdct_lookup_row_csn_calls << ",\n"
    << "  \"gdct_lookup_row_csn_failures\": "
    << r.gdct_lookup_row_csn_failures << ",\n"
    << "  \"gdct_journal_append_batches\": "
    << r.gdct_journal_append_batches << ",\n"
    << "  \"gdct_journal_appended_records\": "
    << r.gdct_journal_appended_records << ",\n"
    << "  \"gdct_journal_sync_calls\": "
    << r.gdct_journal_sync_calls << ",\n"
    << "  \"gdct_snapshot_schedule_calls\": "
    << r.gdct_snapshot_schedule_calls << ",\n"
    << "  \"gdct_snapshot_rotate_calls\": "
    << r.gdct_snapshot_rotate_calls << ",\n"
    << "  \"gdct_delete_fast_path_rows\": "
    << r.gdct_delete_fast_path_rows << ",\n"
    << "  \"gdct_delete_fast_path_markers\": "
    << r.gdct_delete_fast_path_markers << ",\n"
    << "  \"gdct_delete_fast_path_cuids\": "
    << r.gdct_delete_fast_path_cuids << ",\n"
    << "  \"gdct_delete_fast_path_skipped_locks\": "
    << r.gdct_delete_fast_path_skipped_locks << ",\n"
    << "  \"gdct_intercepted_delete_records\": "
    << r.gdct_intercepted_delete_records << ",\n"
    << "  \"gdct_committed_barriers\": "
    << r.gdct_committed_barriers << ",\n"
    << "  \"gdct_manifest_barrier_add_batches\": "
    << r.gdct_manifest_barrier_add_batches << ",\n"
    << "  \"gdct_manifest_barrier_add_records\": "
    << r.gdct_manifest_barrier_add_records << ",\n"
    << "  \"gdct_manifest_barrier_add_waiters\": "
    << r.gdct_manifest_barrier_add_waiters << ",\n"
    << "  \"gdct_manifest_barrier_add_avg_batch_size\": "
    << std::fixed << std::setprecision(1)
    << r.gdct_manifest_barrier_add_avg_batch_size << ",\n"
    << "  \"gdct_memory_bytes\": " << r.gdct_memory_bytes << ",\n";
  PrintBackupJson(config, r);
  PrintDeltaL0StatsJson("delta_l0_precompact", r.delta_l0_precompact, true);
  PrintDeltaL0StatsJson("delta_l0_postcompact", r.delta_l0_postcompact, false);
  std::cout << "}\n";
}

uint64_t ParseBackupNumber(const std::string& value) {
  if (value.empty() ||
      value.find_first_not_of("0123456789") != std::string::npos) {
    throw std::invalid_argument(
        "backup numeric values must be unsigned decimal integers");
  }
  return std::stoull(value);
}

uint32_t ParseSimulationTableNumber(const std::string& value) {
  const uint64_t parsed = ParseBackupNumber(value);
  if (parsed > std::numeric_limits<uint32_t>::max()) {
    throw std::invalid_argument("table ID/count exceeds uint32");
  }
  return static_cast<uint32_t>(parsed);
}

SimConfig ParseArgs(int argc, char** argv) {
  SimConfig c;
  std::set<std::string> backup_args;
  bool explicit_db_root = false;
  for (int i = 1; i < argc; ++i) {
    std::string arg = argv[i];
    auto pos = arg.find('=');
    if (pos == std::string::npos || arg.rfind("--", 0) != 0) {
      if (arg.rfind("--backup_", 0) == 0 || arg.rfind("--restore_", 0) == 0) {
        throw std::invalid_argument(
            "backup/restore arguments require --key=value");
      }
      continue;
    }
    std::string key = arg.substr(2, pos - 2);
    std::string val = arg.substr(pos + 1);
    if (key.rfind("backup_", 0) == 0 || key.rfind("restore_", 0) == 0) {
      if (!backup_args.insert(key).second) {
        throw std::invalid_argument("duplicate backup/restore argument: " +
                                    key);
      }
      if (key == "backup_mode")
        c.backup_mode = val;
      else if (key == "backup_cf")
        c.backup_cf = val;
      else if (key == "backup_tables")
        c.backup_tables = val;
      else if (key == "restore_cf")
        c.restore_cf = val;
      else if (key == "restore_tables")
        c.restore_tables = val;
      else if (key == "backup_after_ms")
        c.backup_after_ms = ParseBackupNumber(val);
      else if (key == "backup_jitter_ms")
        c.backup_jitter_ms = ParseBackupNumber(val);
      else if (key == "backup_seed")
        c.backup_seed = ParseBackupNumber(val);
      else if (key == "backup_trigger_file")
        c.backup_trigger_file = val;
      else if (key == "backup_reference_max_bytes")
        c.backup_reference_max_bytes = ParseBackupNumber(val);
      else if (key == "backup_drain_timeout_ms")
        c.backup_drain_timeout_ms = ParseBackupNumber(val);
      else if (key == "backup_cudesc") {
        if (val != "true" && val != "false") {
          throw std::invalid_argument("backup_cudesc must be true or false");
        }
        c.backup_cudesc = val == "true";
      } else
        throw std::invalid_argument("unknown backup/restore argument: " + key);
      continue;
    }
    if (key == "db_root") {
      c.db_root = val;
      explicit_db_root = true;
    } else if (key == "mode")
      c.mode = val;
    else if (key == "vanilla_workload_cf") c.vanilla_workload_cf = val;
    else if (key == "archive_log_dir") c.archive_log_dir = val;
    else if (key == "workload_model") c.workload_model = val;
    else if (key == "table_assignment") c.table_assignment = val;
    else if (key == "table_id")
      c.table_id_base = ParseSimulationTableNumber(val);
    else if (key == "table_id_base")
      c.table_id_base = ParseSimulationTableNumber(val);
    else if (key == "table_count")
      c.table_count = ParseSimulationTableNumber(val);
    else if (key == "cuid_count") c.cuid_count = std::stoull(val);
    else if (key == "num_cuids") c.cuid_count = std::stoull(val);
    else if (key == "rows_per_cuid") c.rows_per_cuid = std::stoul(val);
    else if (key == "active_table_count") {
      c.active_table_count = std::stoul(val);
    } else if (key == "writer_threads_per_table") {
      c.writer_threads_per_table = std::stoul(val);
    } else if (key == "update_rows_per_merge") {
      c.update_rows_per_merge = std::stoul(val);
    } else if (key == "late_writer_rows_per_merge") {
      c.late_writer_rows_per_merge = std::stoul(val);
    }
    else if (key == "update_percent") c.update_percent = std::stoul(val);
    else if (key == "update_merge_rounds") c.update_merge_rounds = std::stoul(val);
    else if (key == "lifecycle_active_cuid_percent") {
      c.lifecycle_active_cuid_percent = std::stoul(val);
    } else if (key == "lifecycle_concurrent_writer_percent") {
      c.lifecycle_concurrent_writer_percent = std::stoul(val);
    }
    else if (key == "writer_threads") c.writer_threads = std::stoul(val);
    else if (key == "scan_threads") c.scan_threads = std::stoul(val);
    else if (key == "scan_interval_ms") c.scan_interval_ms = std::stoul(val);
    else if (key == "scans_per_cuid" || key == "scan_per_cuid") {
      c.scans_per_cuid = std::stoul(val);
    }
    else if (key == "report_interval_seconds") {
      c.report_interval_seconds = std::stoul(val);
    }
    else if (key == "scan_range_rows") c.scan_range_rows = std::stoul(val);
    else if (key == "get_sample_interval") c.get_sample_interval = std::stoul(val);
    else if (key == "value_size") c.value_size = std::stoul(val);
    else if (key == "max_background_jobs") {
      c.max_background_jobs = std::stoul(val);
    }
    else if (key == "max_subcompactions") {
      c.max_subcompactions = std::stoul(val);
    }
    else if (key == "destroy_after") c.destroy_after = ParseBool(val);
    else if (key == "compact_after_write") {
      c.compact_after_write = ParseBool(val);
    } else if (key == "enable_partition" || key == "enable_l0_partition") {
      c.enable_partition_override = ParseBool(val) ? 1 : 0;
    } else if (key == "enable_gdct") {
      c.enable_gdct_override = ParseBool(val) ? 1 : 0;
    } else if (key == "enable_gdct_delete_fast_path" ||
               key == "gdct_delete_fast_path") {
      c.enable_gdct_delete_fast_path_override = ParseBool(val) ? 1 : 0;
    } else if (key ==
                   "enable_gdct_delete_fast_path_skip_duplicate_locks" ||
               key == "gdct_delete_fast_path_skip_duplicate_locks") {
      c.enable_gdct_delete_fast_path_skip_duplicate_locks_override =
          ParseBool(val) ? 1 : 0;
    } else if (key == "enable_gdct_barrier_wal_persist" ||
               key == "gdct_barrier_wal_persist") {
      c.enable_gdct_barrier_wal_persist_override = ParseBool(val) ? 1 : 0;
    } else if (key == "write_buffer_size") {
      c.write_buffer_size = std::stoull(val);
    } else if (key == "target_file_size_base") {
      c.target_file_size_base = std::stoull(val);
    } else if (key == "l0_target_tables_per_partition") {
      c.l0_target_tables_per_partition = std::stoull(val);
    } else if (key == "l0_split_factor") {
      c.l0_split_factor = std::stoull(val);
    } else if (key == "l0_min_tables_to_split") {
      c.l0_min_tables_to_split = std::stoull(val);
    } else if (key == "l0_max_partition_count") {
      c.l0_max_partition_count = std::stoull(val);
    } else if (key == "gdct_manifest_group_commit_records") {
      c.gdct_manifest_group_commit_records = std::stoul(val);
    } else if (key == "gdct_manifest_group_commit_wait_us") {
      c.gdct_manifest_group_commit_wait_us = std::stoull(val);
    }
  }
  if (c.workload_model != "table_active" && c.workload_model != "legacy") {
    std::cerr << "--workload_model must be table_active or legacy\n";
    std::exit(1);
  }
  if (c.vanilla_workload_cf != "default" &&
      c.vanilla_workload_cf != "delta") {
    std::cerr << "--vanilla_workload_cf must be default or delta\n";
    std::exit(1);
  }
  if (c.update_percent > 100 || c.lifecycle_active_cuid_percent > 100 ||
      c.lifecycle_concurrent_writer_percent > 100) {
    std::cerr << "--update_percent, --lifecycle_active_cuid_percent and "
                 "--lifecycle_concurrent_writer_percent must be <= 100\n";
    std::exit(1);
  }
  if (c.update_merge_rounds == 0) {
    std::cerr << "--update_merge_rounds must be > 0\n";
    std::exit(1);
  }
  if (c.table_count == 0 || c.cuid_count == 0 || c.rows_per_cuid == 0 ||
      c.get_sample_interval == 0) {
    std::cerr << "--table_count, --cuid_count, --rows_per_cuid, "
                 "and --get_sample_interval must be > 0\n";
    std::exit(1);
  }
  if (c.table_assignment != "contiguous" &&
      c.table_assignment != "round_robin") {
    std::cerr << "--table_assignment must be contiguous or round_robin\n";
    std::exit(1);
  }
  if (UseTableActiveWorkload(c)) {
    if (c.table_assignment != "contiguous") {
      std::cerr << "--workload_model=table_active requires "
                   "--table_assignment=contiguous\n";
      std::exit(1);
    }
    if (c.active_table_count == 0 || c.writer_threads_per_table == 0) {
      std::cerr << "--active_table_count and --writer_threads_per_table "
                   "must be > 0\n";
      std::exit(1);
    }
    if (c.update_rows_per_merge > c.rows_per_cuid) {
      std::cerr << "--update_rows_per_merge must be <= --rows_per_cuid\n";
      std::exit(1);
    }
    if (static_cast<uint64_t>(c.late_writer_rows_per_merge) * 2 >
        c.rows_per_cuid) {
      std::cerr << "--late_writer_rows_per_merge * 2 must be <= "
                   "--rows_per_cuid\n";
      std::exit(1);
    }
    c.writer_threads = EffectiveWriterThreads(c);
  } else if (c.writer_threads == 0) {
    std::cerr << "--writer_threads must be > 0 for --workload_model=legacy\n";
    std::exit(1);
  }
  if (c.scans_per_cuid > 0 && c.scan_threads == 0) {
    std::cerr << "--scan_threads must be > 0 when --scans_per_cuid > 0\n";
    std::exit(1);
  }
  if (c.backup_mode != "off" && c.backup_mode != "local" &&
      c.backup_mode != "upstream") {
    throw std::invalid_argument("backup_mode must be off, local or upstream");
  }
  if (c.backup_mode == "off") {
    if (backup_args.size() > backup_args.count("backup_mode")) {
      throw std::invalid_argument(
          "backup options require backup_mode=local or upstream");
    }
    return c;
  }
  if (!explicit_db_root || c.db_root.empty()) {
    throw std::invalid_argument(
        "runtime backup demo requires an explicit fresh db_root");
  }
  if (c.mode != "vanilla" && c.mode != "partition" && c.mode != "gdct_only" &&
      c.mode != "gdct") {
    throw std::invalid_argument(
        "runtime backup requires one explicit workload mode");
  }
  if (c.vanilla_workload_cf != "delta") {
    throw std::invalid_argument(
        "backup demo requires delta workload; default historical workload uses "
        "28B keys");
  }
  if (c.backup_cf != "default" && c.backup_cf != "delta" &&
      c.backup_cf != "both") {
    throw std::invalid_argument(
        "explicit backup_cf=default, delta or both is required");
  }
  if (c.backup_cf != "delta" && !c.backup_cudesc) {
    throw std::invalid_argument(
        "default/both backup requires backup_cudesc=true (synthetic metadata)");
  }
  if (c.backup_reference_max_bytes == 0 || c.backup_drain_timeout_ms == 0 ||
      c.backup_drain_timeout_ms > 86400000 || c.backup_after_ms > 86400000 ||
      c.backup_jitter_ms > 86400000) {
    throw std::invalid_argument(
        "backup limits: reference bytes > 0, drain in [1,86400000] ms, "
        "delay/jitter <= 86400000 ms");
  }
  const uint64_t table_end =
      static_cast<uint64_t>(c.table_id_base) + c.table_count;
  if (table_end > (1ULL << 32))
    throw std::invalid_argument("table ID range overflows uint32");
  if (c.backup_tables.empty())
    throw std::invalid_argument(
        "explicit backup_tables=list or all is required");
  if (c.backup_tables != "all") {
    std::set<uint32_t> ids;
    size_t start = 0;
    do {
      const size_t end = c.backup_tables.find(',', start);
      const uint64_t id =
          ParseBackupNumber(c.backup_tables.substr(start, end - start));
      if (id < c.table_id_base || id >= table_end ||
          !ids.insert(static_cast<uint32_t>(id)).second) {
        throw std::invalid_argument(
            "backup table IDs must be unique and within configured catalog");
      }
      if (end == std::string::npos) break;
      start = end + 1;
    } while (true);
    c.backup_table_ids.assign(ids.begin(), ids.end());
  }
  if (!backup_args.count("restore_cf")) c.restore_cf = c.backup_cf;
  if (c.restore_cf != "default" && c.restore_cf != "delta" &&
      c.restore_cf != "both") {
    throw std::invalid_argument("restore_cf must be default, delta or both");
  }
  if (c.backup_cf != "both" && c.restore_cf != c.backup_cf) {
    throw std::invalid_argument("restore_cf must be included in backup_cf");
  }
  if (c.restore_tables.empty()) {
    throw std::invalid_argument(
        "restore_tables must be a nonempty list or all");
  }
  std::vector<uint32_t> restore_ids;
  if (c.restore_tables == "all") {
    if (c.backup_tables == "all") {
      for (uint64_t id = c.table_id_base; id < table_end; ++id) {
        restore_ids.push_back(static_cast<uint32_t>(id));
      }
    } else {
      restore_ids = c.backup_table_ids;
    }
  } else {
    std::set<uint32_t> ids;
    size_t start = 0;
    do {
      const size_t end = c.restore_tables.find(',', start);
      const uint64_t id =
          ParseBackupNumber(c.restore_tables.substr(start, end - start));
      if (id < c.table_id_base || id >= table_end ||
          (c.backup_tables != "all" &&
           !std::binary_search(c.backup_table_ids.begin(),
                               c.backup_table_ids.end(),
                               static_cast<uint32_t>(id))) ||
          !ids.insert(static_cast<uint32_t>(id)).second) {
        throw std::invalid_argument(
            "restore table IDs must be unique and included in backup_tables");
      }
      if (end == std::string::npos) break;
      start = end + 1;
    } while (true);
    restore_ids.assign(ids.begin(), ids.end());
  }
  for (const auto id : restore_ids) {
    if (c.restore_cf != "delta") {
      c.restore_targets.push_back({TableBackupColumnFamily::kDefault, {1, id}});
    }
    if (c.restore_cf != "default") {
      c.restore_targets.push_back({TableBackupColumnFamily::kDelta, {1, id}});
    }
  }
  if (backup_args.count("backup_trigger_file")) {
    if (c.backup_trigger_file.empty() || backup_args.count("backup_after_ms") ||
        backup_args.count("backup_jitter_ms")) {
      throw std::invalid_argument(
          "nonempty backup_trigger_file is exclusive with delay/jitter");
    }
    if (std::filesystem::exists(c.backup_trigger_file)) {
      throw std::invalid_argument(
          "backup trigger file must be created after workload starts");
    }
  }
  // OpenDB's historical behavior deletes its source path. Backup demos must
  // refuse a pre-existing source DB before any filesystem mutation.
  const auto source_path = std::filesystem::path(c.db_root) / c.mode;
  if (std::filesystem::symlink_status(source_path).type() !=
      std::filesystem::file_type::not_found) {
    throw std::invalid_argument(
        "backup demo source path must not already exist: " +
        source_path.string());
  }
  return c;
}

}  // namespace
}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  using namespace ROCKSDB_NAMESPACE;
  SimConfig config;
  try {
    config = ParseArgs(argc, argv);
  } catch (const std::exception& e) {
    std::cerr << "Invalid arguments: " << e.what() << "\n";
    return 2;
  }

  std::cerr << "Config: cuid_count=" << config.cuid_count
            << " rows_per_cuid=" << config.rows_per_cuid
            << " vanilla_workload_cf=" << config.vanilla_workload_cf
            << " workload_model=" << config.workload_model
            << " table_assignment=" << config.table_assignment
            << " table_count=" << config.table_count
            << " active_table_count=" << config.active_table_count
            << " writer_threads_per_table="
            << config.writer_threads_per_table
            << " update_rows_per_merge="
            << config.update_rows_per_merge
            << " late_writer_rows_per_merge="
            << config.late_writer_rows_per_merge
            << " update_percent=" << config.update_percent
            << " rounds=" << config.update_merge_rounds
            << " active_cuid_percent="
            << config.lifecycle_active_cuid_percent
            << " concurrent_writer_percent="
            << config.lifecycle_concurrent_writer_percent
            << " writers=" << config.writer_threads
            << " max_background_jobs=" << config.max_background_jobs
            << " max_subcompactions=" << config.max_subcompactions
            << " l0_target_tables_per_partition="
            << config.l0_target_tables_per_partition
            << " l0_split_factor=" << config.l0_split_factor
            << " l0_min_tables_to_split="
            << config.l0_min_tables_to_split
            << " l0_max_partition_count="
            << config.l0_max_partition_count
            << " gdct_manifest_group_commit_records="
            << config.gdct_manifest_group_commit_records
            << " gdct_manifest_group_commit_wait_us="
            << config.gdct_manifest_group_commit_wait_us
            << " scanners=" << config.scan_threads
            << " scan_interval_ms=" << config.scan_interval_ms
            << " scans_per_cuid=" << config.scans_per_cuid
            << " scan_range_rows=" << config.scan_range_rows
            << " compact_after_write="
            << (config.compact_after_write ? "true" : "false")
            << " enable_partition_override="
            << config.enable_partition_override
            << " enable_gdct_override=" << config.enable_gdct_override
            << " enable_gdct_delete_fast_path_override="
            << config.enable_gdct_delete_fast_path_override
            << " enable_gdct_delete_fast_path_skip_duplicate_locks_override="
            << config.enable_gdct_delete_fast_path_skip_duplicate_locks_override
            << " enable_gdct_barrier_wal_persist_override="
            << config.enable_gdct_barrier_wal_persist_override
            << " archive_log_dir=" << config.archive_log_dir
            << " mode=" << config.mode << "\n";

  // Enabled backup accepts only one mode, so it has an unambiguous result
  // and failure exit status; normal benchmark mode selection stays unchanged.
  if (config.backup_mode != "off") {
    auto r = std::make_unique<SimResult>();
    RunOneMode(config, config.mode, r.get());
    PrintResult(config, *r);
    return r->backup.verified && r->data_errors.load() == 0 ? 0 : 1;
  }
  const bool run_all = (config.mode == "all");
  if (run_all || config.mode == "vanilla") {
    auto r = std::make_unique<SimResult>();
    RunOneMode(config, "vanilla", r.get());
    PrintResult(config, *r);
  }
  if (run_all || config.mode == "partition") {
    auto r = std::make_unique<SimResult>();
    RunOneMode(config, "partition", r.get());
    PrintResult(config, *r);
  }
  if (run_all || config.mode == "gdct_only") {
    auto r = std::make_unique<SimResult>();
    RunOneMode(config, "gdct_only", r.get());
    PrintResult(config, *r);
  }
  if (run_all || config.mode == "gdct") {
    auto r = std::make_unique<SimResult>();
    RunOneMode(config, "gdct", r.get());
    PrintResult(config, *r);
  }
  // Legacy compat: "both" = partition + gdct, "tombstone" = vanilla
  if (config.mode == "both") {
    auto r1 = std::make_unique<SimResult>();
    RunOneMode(config, "partition", r1.get());
    PrintResult(config, *r1);
    auto r2 = std::make_unique<SimResult>();
    RunOneMode(config, "gdct", r2.get());
    PrintResult(config, *r2);
  }
  if (config.mode == "tombstone") {
    auto r = std::make_unique<SimResult>();
    RunOneMode(config, "vanilla", r.get());
    PrintResult(config, *r);
  }
  return 0;
}

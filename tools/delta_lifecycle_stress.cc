// Copyright (c) 2026. Licensed under Apache 2.0 / GPLv2.
//
// Self-contained high-concurrency Delta CU lifecycle stress test.
//
// The workload models the access-call shape:
//   writer txn:    PutUnlock(delta rows) + PutUnlock(index rows)
//                  + FlushWriteBufferToDB every N rows ... Prepare/CommitWithCsn
//   merge worker:  GetAllVersionsForDelta(one exact CU prefix)
//                  -> cudesc PutUnlock -> exact Delete(delta key/event)
//                  -> FlushWriteBufferToDB every N deletes ... CommitWithCsn
//
// The full CU lifecycle is exercised: open -> concurrent transactions ->
// close -> merge -> consume install -> direct-consume flush -> compaction ->
// checkpoint -> reopen. The test is self-verifying: after every CU is merged,
// no live Delta version may remain and every cudesc row must exist, both
// before and after reopen.
//
// This is a local benchmark/stress tool. It does not emulate a SQL server and
// never opens a remote connection.
//
// Delta modes (same workload, for A/B comparison):
//   --delta-mode=accel            Delta acceleration + CU memtable (default)
//   --delta-mode=accel-skiplist   lifecycle on, CU memtable off
//   --delta-mode=plain            Delta acceleration off (plain baseline)
//   --delta-mode=plain-all        Delta + index + cudesc acceleration off
//   --no-acceleration             alias for --delta-mode=plain

#include <sys/resource.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include "rocksdb/convenience.h"
#include "rocksdb/db.h"
#include "rocksdb/gaussdb/all_versions_iterator.h"
#include "rocksdb/options.h"
#include "rocksdb/utilities/delta_cu_memtable.h"
#include "rocksdb/utilities/transaction.h"
#include "rocksdb/utilities/transaction_db.h"
#include "tools/delta_tpcc_ingest_model.h"
#include "utilities/transactions/gaussdb/lsn_csn_log.h"

namespace ROCKSDB_NAMESPACE {
namespace {

void Check(const Status& status) {
  if (!status.ok()) {
    fprintf(stderr, "stress failed: %s\n", status.ToString().c_str());
    std::abort();
  }
}

void Require(bool valid, const char* what) {
  if (!valid) {
    fprintf(stderr, "stress invariant failed: %s\n", what);
    std::abort();
  }
}

uint64_t CpuNanos() {
  timespec time{};
  clock_gettime(CLOCK_PROCESS_CPUTIME_ID, &time);
  return static_cast<uint64_t>(time.tv_sec) * 1000000000 + time.tv_nsec;
}

uint64_t RssKb() {
  FILE* file = fopen("/proc/self/status", "r");
  if (file == nullptr) return 0;
  char line[256];
  uint64_t rss = 0;
  while (fgets(line, sizeof(line), file) != nullptr) {
    if (strncmp(line, "VmRSS:", 6) == 0) {
      rss = strtoull(line + 6, nullptr, 10);
      break;
    }
  }
  fclose(file);
  return rss;
}

std::string CudescKey(uint64_t cu, uint32_t column) {
  std::string key;
  delta_tpcc::Big(&key, 1, 4);
  delta_tpcc::Big(&key, 101, 4);  // fixed relation namespace for the stress
  delta_tpcc::Big(&key, column, 4);
  delta_tpcc::Big(&key, cu, 8);
  return key;
}

std::string Payload(uint64_t cu, uint32_t offset, size_t bytes) {
  std::string value(bytes, 'd');
  const uint64_t stamp = (cu << 32) | offset;
  for (unsigned i = 0; i < 8 && i < bytes; ++i) {
    value[i] = static_cast<char>(stamp >> (56 - 8 * i));
  }
  return value;
}

enum class DeltaMode { kAccel, kAccelSkiplist, kPlain, kPlainAll };

const char* DeltaModeName(DeltaMode mode) {
  switch (mode) {
    case DeltaMode::kAccel:
      return "accel";
    case DeltaMode::kAccelSkiplist:
      return "accel-skiplist";
    case DeltaMode::kPlain:
      return "plain";
    case DeltaMode::kPlainAll:
      return "plain-all";
  }
  return "unknown";
}

struct StressConfig {
  unsigned clients = 8;
  unsigned cus = 64;
  uint32_t rows_per_tx = 1000;
  uint32_t tx_per_cu = 4;
  size_t payload_bytes = 128;
  unsigned merge_threads = 4;
  unsigned flush_rows = 256;      // writer WBWI split within one transaction
  unsigned delete_flush = 128;    // merge WBWI split within one transaction
  unsigned index_every = 4;       // one index row per N delta rows
  unsigned probe_every = 4;       // probe 1 of every N index puts
  unsigned readers = 0;           // concurrent point/history reader threads
  unsigned columns = 4;
  unsigned merge_delay_ms = 0;    // access-call merge maturity delay
  unsigned write_buffer_mb = 64;  // delta CF only
  unsigned background_jobs = 8;
  DeltaMode delta_mode = DeltaMode::kAccel;
  bool keep_snapshot = true;
  bool compact = true;
  bool compact_all = false;
  bool verify = true;
  bool keep_data = false;
  std::string path;
};

struct CuState {
  explicit CuState(uint64_t n) : id(n) {}
  const uint64_t id;
  std::atomic<uint32_t> completed_tx{0};
  std::atomic<bool> closed{false};
  std::atomic<bool> claimed{false};
  std::atomic<bool> merged{false};
  std::atomic<uint32_t> merged_rows{0};
  std::chrono::steady_clock::time_point ready;
};

class Stress {
 public:
  explicit Stress(StressConfig config) : config_(std::move(config)) {
    if (config_.path.empty()) {
      char temporary[] = "/tmp/rocksdb_delta_lifecycle_stress.XXXXXX";
      const char* made = mkdtemp(temporary);
      Require(made != nullptr, "private stress directory");
      root_ = made;
    } else {
      root_ = config_.path;
      std::filesystem::remove_all(root_);
    }
    std::filesystem::create_directories(root_);
    path_ = root_ + "/db";
    for (unsigned n = 0; n < config_.cus; ++n) {
      cus_.push_back(std::make_shared<CuState>(1000 + n));
    }
    Open();
  }

  ~Stress() {
    Close();
    if (!config_.keep_data) {
      std::filesystem::remove_all(root_);
    }
  }

  void Run() {
    const uint64_t expected_per_cu =
        uint64_t(config_.rows_per_tx) * config_.tx_per_cu;
    const uint64_t total_rows = uint64_t(config_.cus) * expected_per_cu;
    printf(
        "delta_stress_config clients=%u cus=%u rows_per_tx=%u tx_per_cu=%u "
        "rows=%llu payload=%zu merge_threads=%u flush_rows=%u "
        "delete_flush=%u index_every=%u probe_every=%u readers=%u "
        "columns=%u merge_delay_ms=%u "
        "delta_mode=%s delta_write_buffer_mb=%u "
        "delta_write_buffer_requested_mb=%u "
        "background_jobs=%u snapshot=%u compact=%u "
        "compact_all=%u path=%s\n",
        config_.clients, config_.cus, config_.rows_per_tx, config_.tx_per_cu,
        static_cast<unsigned long long>(total_rows), config_.payload_bytes,
        config_.merge_threads, config_.flush_rows, config_.delete_flush,
        config_.index_every, config_.probe_every, config_.readers,
        config_.columns, config_.merge_delay_ms,
        DeltaModeName(config_.delta_mode), DeltaWriteBufferMb(),
        config_.write_buffer_mb, config_.background_jobs,
        config_.keep_snapshot ? 1 : 0, config_.compact ? 1 : 0,
        config_.compact_all ? 1 : 0, root_.c_str());
    fflush(stdout);

    const auto begin = std::chrono::steady_clock::now();
    const uint64_t cpu = CpuNanos();
    std::atomic<bool> sampling{true};
    std::thread sampler([this, &sampling] {
      while (sampling.load(std::memory_order_relaxed)) {
        const uint64_t rss = RssKb();
        uint64_t seen = peak_rss_kb_.load(std::memory_order_relaxed);
        while (rss > seen &&
               !peak_rss_kb_.compare_exchange_weak(
                   seen, rss, std::memory_order_relaxed)) {
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
      }
    });
    peak_rss_kb_.store(RssKb(), std::memory_order_relaxed);

    if (config_.keep_snapshot) {
      snapshot_ = db_->GetSnapshot();
    }

    std::vector<std::thread> writers;
    for (unsigned n = 0; n < config_.clients; ++n) {
      writers.emplace_back([this] { Writer(); });
    }
    std::vector<std::thread> mergers;
    for (unsigned n = 0; n < config_.merge_threads; ++n) {
      mergers.emplace_back([this] { Merger(); });
    }
    std::vector<std::thread> readers;
    for (unsigned n = 0; n < config_.readers; ++n) {
      readers.emplace_back([this] { Reader(); });
    }

    for (auto& thread : writers) thread.join();
    const auto ingest_end = std::chrono::steady_clock::now();
    {
      std::lock_guard<std::mutex> lock(mutex_);
      writers_done_ = true;
    }
    state_changed_.notify_all();
    for (auto& thread : mergers) thread.join();
    stop_readers_.store(true, std::memory_order_release);
    for (auto& thread : readers) thread.join();
    const auto merge_end = std::chrono::steady_clock::now();
    sampling.store(false, std::memory_order_relaxed);
    sampler.join();

    Require(merged_cus_.load() == config_.cus, "every CU merged exactly once");
    Require(merged_rows_.load() == total_rows, "every Delta row consumed");
    for (const auto& cu : cus_) {
      Require(cu->merged.load(), "CU merge flag");
      Require(cu->merged_rows.load() == expected_per_cu,
              "CU consumed row count");
    }

    uint64_t mem_delta = 0, mem_index = 0, mem_cudesc = 0;
    GetProperty(kDelta, DB::Properties::kCurSizeAllMemTables, &mem_delta);
    GetProperty(kIndex, DB::Properties::kCurSizeAllMemTables, &mem_index);
    GetProperty(kCudesc, DB::Properties::kCurSizeAllMemTables, &mem_cudesc);
    std::string merge_delta_stats = "{}";
    db_->GetProperty(handles_[kDelta], DB::Properties::kDeltaCuIndexStats,
                     &merge_delta_stats);

    if (snapshot_ != nullptr) {
      db_->ReleaseSnapshot(snapshot_);
      snapshot_ = nullptr;
    }

    for (auto* handle : handles_) {
      Check(db_->Flush(FlushOptions(), handle));
    }
    uint64_t flush_delta = 0, flush_index = 0, flush_cudesc = 0;
    GetProperty(kDelta, DB::Properties::kLiveSstFilesSize, &flush_delta);
    GetProperty(kIndex, DB::Properties::kLiveSstFilesSize, &flush_index);
    GetProperty(kCudesc, DB::Properties::kLiveSstFilesSize, &flush_cudesc);
    if (config_.compact) {
      CompactRangeOptions compact;
      compact.bottommost_level_compaction = BottommostLevelCompaction::kForce;
      Check(db_->CompactRange(compact, handles_[kDelta], nullptr, nullptr));
    }
    if (config_.compact_all) {
      CompactRangeOptions compact;
      compact.bottommost_level_compaction = BottommostLevelCompaction::kForce;
      for (auto* handle : handles_) {
        Check(db_->CompactRange(compact, handle, nullptr, nullptr));
      }
    }
    Check(db_->Checkpoint(&checkpoint_redo_, handles_, false));
    const auto drain_end = std::chrono::steady_clock::now();

    if (config_.verify) {
      Verify("after-drain");
    }

    const auto reopen_start = std::chrono::steady_clock::now();
    Close();
    Open();
    const auto reopen_end = std::chrono::steady_clock::now();
    if (config_.verify) {
      Verify("after-reopen");
    }

    uint64_t live_delta = 0, live_index = 0, live_cudesc = 0;
    uint64_t pending_delta = 0, pending_index = 0, pending_cudesc = 0;
    GetProperty(kDelta, DB::Properties::kLiveSstFilesSize, &live_delta);
    GetProperty(kIndex, DB::Properties::kLiveSstFilesSize, &live_index);
    GetProperty(kCudesc, DB::Properties::kLiveSstFilesSize, &live_cudesc);
    GetProperty(kDelta, DB::Properties::kEstimatePendingCompactionBytes,
                &pending_delta);
    GetProperty(kIndex, DB::Properties::kEstimatePendingCompactionBytes,
                &pending_index);
    GetProperty(kCudesc, DB::Properties::kEstimatePendingCompactionBytes,
                &pending_cudesc);
    std::string delta_stats = "{}";
    db_->GetProperty(handles_[kDelta], DB::Properties::kDeltaCuIndexStats,
                     &delta_stats);

    const double total_seconds = std::chrono::duration<double>(
                                     reopen_end - begin)
                                     .count();
    const double ingest_seconds = std::chrono::duration<double>(
                                      ingest_end - begin)
                                      .count();
    const double merge_seconds = std::chrono::duration<double>(
                                     merge_end - ingest_end)
                                     .count();
    const double drain_seconds = std::chrono::duration<double>(
                                     drain_end - merge_end)
                                     .count();
    const double reopen_seconds = std::chrono::duration<double>(
                                      reopen_end - reopen_start)
                                      .count();
    const uint64_t cpu_ns = CpuNanos() - cpu;
    printf(
        "delta_stress_complete rows=%llu clients=%u cus=%u delta_mode=%s "
        "ingest_seconds=%.6f merge_seconds=%.6f drain_seconds=%.6f "
        "reopen_seconds=%.6f total_seconds=%.6f rows_per_s=%.3f "
        "process_cpu_ns=%llu peak_rss_kb=%llu puts=%llu index_puts=%llu "
        "probes=%llu read_ops=%llu read_versions=%llu read_hits=%llu "
        "buffer_flushes=%llu delete_flushes=%llu merge_scans=%llu "
        "scanned_rows=%llu deleted_rows=%llu "
        "merge_jobs=%llu merge_retries=%llu cudesc_puts=%llu merged_cus=%llu "
        "mem_delta_bytes=%llu mem_index_bytes=%llu mem_cudesc_bytes=%llu "
        "delta_flush_sst_bytes=%llu index_flush_sst_bytes=%llu "
        "cudesc_flush_sst_bytes=%llu "
        "delta_live_sst_bytes=%llu index_live_sst_bytes=%llu "
        "cudesc_live_sst_bytes=%llu delta_pending_bytes=%llu "
        "index_pending_bytes=%llu cudesc_pending_bytes=%llu "
        "delta_merge_stats=%s delta_stats=%s data_errors=0\n",
        static_cast<unsigned long long>(total_rows), config_.clients,
        config_.cus, DeltaModeName(config_.delta_mode), ingest_seconds,
        merge_seconds, drain_seconds,
        reopen_seconds, total_seconds, total_rows / total_seconds,
        static_cast<unsigned long long>(cpu_ns),
        static_cast<unsigned long long>(
            peak_rss_kb_.load(std::memory_order_relaxed)),
        static_cast<unsigned long long>(puts_.load()),
        static_cast<unsigned long long>(index_puts_.load()),
        static_cast<unsigned long long>(probes_.load()),
        static_cast<unsigned long long>(read_ops_.load()),
        static_cast<unsigned long long>(read_versions_.load()),
        static_cast<unsigned long long>(read_hits_.load()),
        static_cast<unsigned long long>(buffer_flushes_.load()),
        static_cast<unsigned long long>(delete_flushes_.load()),
        static_cast<unsigned long long>(merge_scans_.load()),
        static_cast<unsigned long long>(scanned_rows_.load()),
        static_cast<unsigned long long>(deleted_rows_.load()),
        static_cast<unsigned long long>(merge_jobs_.load()),
        static_cast<unsigned long long>(merge_retries_.load()),
        static_cast<unsigned long long>(cudesc_puts_.load()),
        static_cast<unsigned long long>(merged_cus_.load()),
        static_cast<unsigned long long>(mem_delta),
        static_cast<unsigned long long>(mem_index),
        static_cast<unsigned long long>(mem_cudesc),
        static_cast<unsigned long long>(flush_delta),
        static_cast<unsigned long long>(flush_index),
        static_cast<unsigned long long>(flush_cudesc),
        static_cast<unsigned long long>(live_delta),
        static_cast<unsigned long long>(live_index),
        static_cast<unsigned long long>(live_cudesc),
        static_cast<unsigned long long>(pending_delta),
        static_cast<unsigned long long>(pending_index),
        static_cast<unsigned long long>(pending_cudesc),
        merge_delta_stats.c_str(), delta_stats.c_str());
    fflush(stdout);
  }

 private:
  enum Column : unsigned { kDefault = 0, kIndex = 1, kDelta = 2, kCudesc = 3 };

  unsigned DeltaWriteBufferMb() const {
    // Keep 256 MiB in every mode: the engine enforces this floor for the CU
    // memtable, and the plain baseline must not differ on buffer size alone.
    return std::max(config_.write_buffer_mb, 256U);
  }

  void Open() {
    ROCKSDB_NAMESPACE::Options options;
    options.create_if_missing = true;
    options.create_missing_column_families = true;
    options.write_wal_to_xlog = false;
    options.write_manifest_to_xlog = false;
    options.compression = kNoCompression;
    options.write_buffer_size = 64U << 20;
    options.target_file_size_base = 64U << 20;
    options.max_background_jobs = config_.background_jobs;
    const bool plain_all = config_.delta_mode == DeltaMode::kPlainAll;
    const bool accel =
        config_.delta_mode != DeltaMode::kPlain && !plain_all;
    const bool cu_memtable = config_.delta_mode == DeltaMode::kAccel;
    options.enable_delta_cf_acceleration = accel;
    options.enable_index_cf_acceleration = !plain_all;
    options.enable_cudesc_cf_acceleration = !plain_all;
    options.delta_cf_use_cu_memtable = cu_memtable;
    options.txndb_keep_min_log_policy = TxnDBKeepMinLogPolicy::kKeepEarliestWalLog;

    ColumnFamilyOptions ordinary(options);
    ColumnFamilyOptions delta(options);
    if (cu_memtable) {
      delta.memtable_factory = std::make_shared<DeltaCuMemTableFactory>();
    }
    delta.enable_delta_local_lifecycle = accel;
    // Keep the same effective buffer/merge thresholds in every mode so the
    // comparison isolates the Delta acceleration, not incidental CF defaults.
    delta.write_buffer_size = size_t{DeltaWriteBufferMb()} << 20;
    delta.max_write_buffer_number =
        std::max(3, delta.max_write_buffer_number);
    delta.min_write_buffer_number_to_merge =
        std::max(2, delta.min_write_buffer_number_to_merge);

    TransactionDBOptions txn;
    txn.write_policy = GAUSSDB;
    txn.default_write_batch_flush_threshold = 0;
    txn.get_oldest_xid_callback = [this] { return OldestSnapshotXmin(); };
    txn.get_dws_csn_callback = [](uint64_t) {
      return uint64_t{COMMITSEQNO_INPROGRESS};
    };
    txn.interrupt_callback = [] { return false; };
    txn.rollback_deletion_type_callback =
        [](TransactionDB*, ColumnFamilyHandle*, const Slice&) {
          return false;
        };

    std::vector<ColumnFamilyDescriptor> cfs{
        {kDefaultColumnFamilyName, ordinary},
        {"index", ordinary},
        {"delta", delta},
        {"cudesc", ordinary}};
    TransactionDB* raw = nullptr;
    Check(TransactionDB::Open(options, txn, path_, cfs, &handles_, &raw));
    db_.reset(raw);
  }

  void Close() {
    for (auto* handle : handles_) delete handle;
    handles_.clear();
    db_.reset();
  }

  Xid AllocateXid() {
    std::lock_guard<std::mutex> lock(xid_mutex_);
    const Xid xid = next_xid_++;
    active_xids_.insert(xid);
    // PG snapshots retain the running-XID floor captured at snapshot
    // creation. The callback must never return a value above a live snapshot
    // floor, or its reads would be rejected as stale.
    snapshot_xmins_[xid] = *active_xids_.begin();
    return xid;
  }

  void ReleaseXid(Xid xid) {
    std::lock_guard<std::mutex> lock(xid_mutex_);
    active_xids_.erase(xid);
    snapshot_xmins_.erase(xid);
  }

  Xid OldestSnapshotXmin() {
    std::lock_guard<std::mutex> lock(xid_mutex_);
    if (snapshot_xmins_.empty()) return next_xid_;
    Xid oldest = std::numeric_limits<Xid>::max();
    for (const auto& item : snapshot_xmins_) {
      oldest = std::min(oldest, item.second);
    }
    return oldest;
  }

  Xid ReadXmin(Transaction* tx) {
    const Xid xid = std::stoull(tx->GetName());
    {
      std::lock_guard<std::mutex> lock(xid_mutex_);
      const auto found = snapshot_xmins_.find(xid);
      if (found != snapshot_xmins_.end()) return found->second;
    }
    return OldestSnapshotXmin();
  }

  std::shared_ptr<Transaction> Begin() {
    const Xid xid = AllocateXid();
    WriteOptions write;
    write.protection_bytes_per_key = 8;
    Transaction* raw = db_->BeginTransaction(write);
    if (raw == nullptr) {
      ReleaseXid(xid);
      Require(false, "begin transaction");
    }
    std::shared_ptr<Transaction> tx(
        raw, [this, xid](Transaction* transaction) {
          delete transaction;
          ReleaseXid(xid);
        });
    Check(tx->SetName(std::to_string(xid)));
    tx->DisableIndexing();
    tx->SetSnapshot();
    return tx;
  }

  void Commit(Transaction* tx) {
    Check(tx->FlushWriteBufferToDB());
    Check(tx->Prepare());
    Check(tx->CommitWithCsn(csn_.fetch_add(1)));
  }

  void Probe(Transaction* tx, ColumnFamilyHandle* cf,
             const std::string& key) {
    const std::string after = key + '\0';
    Slice lower(key), upper(after);
    ReadOptions read;
    read.xmin = ReadXmin(tx);
    read.iterate_lower_bound = &lower;
    read.iterate_upper_bound = &upper;
    std::unique_ptr<AllVersionsIterator> iterator(
        db_->GetAllVersionsForDelta(read, cf));
    Require(iterator != nullptr, "uniqueness iterator");
    tx->RegisterAllversionIterator(iterator.get());
    iterator->SeekToFirst();
    Check(iterator->status());
    Require(!iterator->Valid(), "new key must have no visible version");
    iterator.reset();
    ++probes_;
  }

  void Writer() {
    const uint32_t total_slots = config_.cus * config_.tx_per_cu;
    while (true) {
      const uint32_t slot = next_slot_.fetch_add(1);
      if (slot >= total_slots) return;
      const uint32_t cu_slot = slot / config_.tx_per_cu;
      const uint32_t tx_slot = slot % config_.tx_per_cu;
      auto cu = cus_[cu_slot];
      auto tx = Begin();
      const uint32_t first = tx_slot * config_.rows_per_tx;
      uint32_t index_seq = 0;
      for (uint32_t row = 0; row < config_.rows_per_tx; ++row) {
        const uint32_t offset = first + row;
        const std::string key =
            delta_tpcc::DeltaKey(1, cu->id, offset, 1);
        Check(tx->PutUnlock(
            handles_[kDelta], key,
            Payload(cu->id, offset, config_.payload_bytes)));
        ++puts_;
        if (config_.index_every != 0 && row % config_.index_every == 0) {
          const std::string index_key = delta_tpcc::IndexKey(
              1, 0, 0, cu->id * 100000 + offset, 0);
          if (config_.probe_every == 0 ||
              index_seq % config_.probe_every == 0) {
            Probe(tx.get(), handles_[kIndex], index_key);
          }
          Check(tx->PutUnlock(handles_[kIndex], index_key,
                              delta_tpcc::Tid(cu->id, offset)));
          ++index_puts_;
          ++index_seq;
        }
        if (config_.flush_rows != 0 &&
            (row + 1) % config_.flush_rows == 0) {
          Check(tx->FlushWriteBufferToDB());
          ++buffer_flushes_;
        }
      }
      Commit(tx.get());
      tx.reset();
      if (cu->completed_tx.fetch_add(1) + 1 == config_.tx_per_cu) {
        cu->ready = std::chrono::steady_clock::now();
        cu->closed.store(true, std::memory_order_release);
        state_changed_.notify_all();
      }
    }
  }

  void Merger() {
    while (true) {
      std::shared_ptr<CuState> cu;
      {
        std::unique_lock<std::mutex> lock(mutex_);
        while (true) {
          const auto now = std::chrono::steady_clock::now();
          bool all_merged = true;
          for (const auto& candidate : cus_) {
            if (candidate->merged.load(std::memory_order_acquire)) continue;
            all_merged = false;
            if (!candidate->closed.load(std::memory_order_acquire) ||
                candidate->claimed.load(std::memory_order_acquire)) {
              continue;
            }
            // Access only merges naturally closed CUs. Once all writers are
            // done, any remaining closed CU is mergeable without waiting.
            if (!writers_done_.load() && config_.merge_delay_ms != 0 &&
                now - candidate->ready <
                    std::chrono::milliseconds(config_.merge_delay_ms)) {
              continue;
            }
            cu = candidate;
            break;
          }
          if (cu) {
            cu->claimed.store(true, std::memory_order_release);
            break;
          }
          if (all_merged) return;
          state_changed_.wait_for(lock, std::chrono::milliseconds(1));
        }
      }
      MergeCu(cu);
      state_changed_.notify_all();
    }
  }

  void Reader() {
    uint64_t state = 0x9e3779b97f4a7c15ULL;
    state ^= reader_seed_.fetch_add(0x9e3779b97f4a7c15ULL) + 0x517cc1b727220a95ULL;
    auto next = [&state] {
      state ^= state << 13;
      state ^= state >> 7;
      state ^= state << 17;
      return state;
    };
    const uint32_t offsets = config_.rows_per_tx * config_.tx_per_cu;
    const unsigned columns = std::max(1U, config_.columns);
    while (!stop_readers_.load(std::memory_order_acquire)) {
      const uint64_t cu = 1000 + next() % config_.cus;
      const uint32_t offset = next() % offsets;
      std::string value;
      if (db_->Get(ReadOptions(), handles_[kCudesc],
                   CudescKey(cu, next() % columns), &value)
              .ok()) {
        ++read_hits_;
      }
      ++read_ops_;

      // Access-style index point lookups.
      const auto index_key = delta_tpcc::IndexKey(1, 0, 0, cu * 100000 + offset, 0);
      const std::string index_after = index_key + '\0';
      {
        Slice lower(index_key), upper(index_after);
        ReadOptions read;
        read.xmin = 3;
        read.iterate_lower_bound = &lower;
        read.iterate_upper_bound = &upper;
        std::unique_ptr<AllVersionsIterator> iterator(
            db_->GetAllVersionsForDelta(read, handles_[kIndex]));
        if (iterator) {
          for (iterator->SeekToFirst(); iterator->Valid();
               iterator->Next()) {
            ++read_versions_;
          }
          iterator.reset();
        }
        ++read_ops_;
      }

      // Access-style stock history scan over one CU/offset prefix.
      const auto history_low =
          delta_tpcc::DeltaKey(1, cu, offset, 0).substr(0, 20);
      const auto history_high =
          delta_tpcc::DeltaKey(1, cu, offset + 1, 0).substr(0, 20);
      {
        Slice lower(history_low), upper(history_high);
        ReadOptions read;
        read.xmin = 3;
        read.iterate_lower_bound = &lower;
        read.iterate_upper_bound = &upper;
        std::unique_ptr<AllVersionsIterator> iterator(
            db_->GetAllVersionsForDelta(read, handles_[kDelta]));
        if (iterator) {
          for (iterator->SeekToFirst(); iterator->Valid();
               iterator->Next()) {
            ++read_versions_;
          }
          iterator.reset();
        }
        ++read_ops_;
      }
    }
  }

  void MergeCu(const std::shared_ptr<CuState>& cu) {
    const uint64_t expected =
        uint64_t(config_.rows_per_tx) * config_.tx_per_cu;
    for (unsigned attempt = 0;; ++attempt) {
      auto tx = Begin();
      const auto low =
          delta_tpcc::DeltaKey(1, cu->id, 0, 0).substr(0, 16);
      const auto high =
          delta_tpcc::DeltaKey(1, cu->id + 1, 0, 0).substr(0, 16);
      Slice lower(low), upper(high);
      ReadOptions read;
      read.xmin = ReadXmin(tx.get());
      read.snapshot_csn = csn_.load();
      read.iterate_lower_bound = &lower;
      read.iterate_upper_bound = &upper;
      std::unique_ptr<AllVersionsIterator> iter(
          db_->GetAllVersionsForDelta(read, handles_[kDelta]));
      Require(iter != nullptr, "merge iterator");
      tx->RegisterAllversionIterator(iter.get());
      std::vector<std::string> keys;
      keys.reserve(expected);
      bool unresolved = false;
      ++merge_scans_;
      for (iter->SeekToFirst(); iter->Valid(); iter->Next()) {
        const auto entry = iter->Entry();
        Require(entry.key.starts_with(lower) && entry.key.size() == 28,
                "merge exact CU prefix");
        ++scanned_rows_;
        if (entry.xmin_type != SequenceType::CSN) {
          unresolved = true;
          continue;
        }
        if (entry.xmin > read.snapshot_csn) continue;
        if (entry.xmax_type == SequenceType::CSN &&
            entry.xmax <= read.snapshot_csn) {
          continue;
        }
        if (entry.xmax_type == SequenceType::XID) {
          unresolved = true;
          continue;
        }
        keys.push_back(entry.key.ToString());
      }
      Check(iter->status());
      iter.reset();
      if (unresolved || keys.size() != expected) {
        Check(tx->Rollback());
        tx.reset();
        if (cu->merged.load(std::memory_order_acquire)) return;
        ++merge_retries_;
        if (attempt > 100) {
          fprintf(stderr,
                  "merge retry limit cu=%llu unresolved=%d keys=%zu "
                  "expected=%llu\n",
                  static_cast<unsigned long long>(cu->id),
                  unresolved ? 1 : 0, keys.size(),
                  static_cast<unsigned long long>(expected));
          std::abort();
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
        continue;
      }
      for (uint32_t column = 0; column < config_.columns; ++column) {
        const std::string key = CudescKey(cu->id, column);
        if (config_.probe_every != 0) {
          Probe(tx.get(), handles_[kCudesc], key);
        }
        Check(tx->PutUnlock(handles_[kCudesc], key,
                            "model-cu:" + std::to_string(keys.size())));
        ++cudesc_puts_;
      }
      uint32_t batch = 0;
      for (const auto& key : keys) {
        Check(tx->Delete(handles_[kDelta], key));
        ++deleted_rows_;
        ++batch;
        if (config_.delete_flush != 0 &&
            batch == config_.delete_flush) {
          Check(tx->FlushWriteBufferToDB());
          ++delete_flushes_;
          batch = 0;
        }
      }
      Commit(tx.get());
      tx.reset();
      cu->merged_rows.store(static_cast<uint32_t>(keys.size()));
      cu->merged.store(true, std::memory_order_release);
      ++merge_jobs_;
      ++merged_cus_;
      merged_rows_.fetch_add(keys.size(), std::memory_order_relaxed);
      return;
    }
  }

  void Verify(const char* phase) {
    auto reader = Begin();
    uint64_t checked_rows = 0;
    uint64_t residual_versions = 0;
    for (const auto& cu : cus_) {
      const auto low =
          delta_tpcc::DeltaKey(1, cu->id, 0, 0).substr(0, 16);
      const auto high =
          delta_tpcc::DeltaKey(1, cu->id + 1, 0, 0).substr(0, 16);
      Slice lower(low), upper(high);
      ReadOptions read;
      read.xmin = ReadXmin(reader.get());
      read.snapshot_csn = csn_.load();
      read.iterate_lower_bound = &lower;
      read.iterate_upper_bound = &upper;
      std::unique_ptr<AllVersionsIterator> iter(
          db_->GetAllVersionsForDelta(read, handles_[kDelta]));
      Require(iter != nullptr, "verify iterator");
      reader->RegisterAllversionIterator(iter.get());
      uint64_t live = 0;
      for (iter->SeekToFirst(); iter->Valid(); iter->Next()) {
        const auto entry = iter->Entry();
        Require(entry.key.starts_with(lower) && entry.key.size() == 28,
                "verify exact CU prefix");
        ++residual_versions;
        if (entry.xmin_type == SequenceType::CSN &&
            entry.xmin <= read.snapshot_csn &&
            !(entry.xmax_type == SequenceType::CSN &&
              entry.xmax <= read.snapshot_csn)) {
          ++live;
        }
      }
      Check(iter->status());
      iter.reset();
      if (live != 0) {
        fprintf(stderr,
                "%s: CU %llu still has %llu live Delta rows (%llu residual "
                "versions)\n",
                phase, static_cast<unsigned long long>(cu->id),
                static_cast<unsigned long long>(live),
                static_cast<unsigned long long>(residual_versions));
        std::abort();
      }
      for (uint32_t column = 0; column < config_.columns; ++column) {
        std::string value;
        const Status status = db_->Get(
            ReadOptions(), handles_[kCudesc], CudescKey(cu->id, column),
            &value);
        if (!status.ok()) {
          fprintf(stderr, "%s: CU %llu column %u cudesc: %s\n", phase,
                  static_cast<unsigned long long>(cu->id), column,
                  status.ToString().c_str());
          std::abort();
        }
        Require(Slice(value).starts_with("model-cu:"), "cudesc value shape");
      }
      checked_rows +=
          uint64_t(config_.rows_per_tx) * config_.tx_per_cu;
    }
    Check(reader->Rollback());
    reader.reset();
    Require(checked_rows ==
                uint64_t(config_.cus) * config_.rows_per_tx *
                    config_.tx_per_cu,
            "verified row count");
    printf(
        "delta_stress_verify phase=%s cus=%u rows=%llu residual_versions=%llu "
        "merged_cus=%llu\n",
        phase, config_.cus, static_cast<unsigned long long>(checked_rows),
        static_cast<unsigned long long>(residual_versions),
        static_cast<unsigned long long>(merged_cus_.load()));
    fflush(stdout);
  }

  void GetProperty(unsigned cf, const std::string& name, uint64_t* value) {
    if (!db_->GetIntProperty(handles_[cf], name, value)) {
      *value = 0;
    }
  }

  StressConfig config_;
  std::string root_;
  std::string path_;
  std::vector<std::shared_ptr<CuState>> cus_;
  std::vector<ColumnFamilyHandle*> handles_;
  std::unique_ptr<TransactionDB> db_;
  std::atomic<uint64_t> next_slot_{0};
  std::atomic<uint64_t> csn_{COMMITSEQNO_FIRST_NORMAL};
  std::atomic<uint64_t> puts_{0};
  std::atomic<uint64_t> index_puts_{0};
  std::atomic<uint64_t> probes_{0};
  std::atomic<uint64_t> read_ops_{0};
  std::atomic<uint64_t> read_versions_{0};
  std::atomic<uint64_t> read_hits_{0};
  std::atomic<uint64_t> reader_seed_{0};
  std::atomic<bool> stop_readers_{false};
  std::atomic<uint64_t> buffer_flushes_{0};
  std::atomic<uint64_t> delete_flushes_{0};
  std::atomic<uint64_t> merge_scans_{0};
  std::atomic<uint64_t> merge_jobs_{0};
  std::atomic<uint64_t> merge_retries_{0};
  std::atomic<uint64_t> scanned_rows_{0};
  std::atomic<uint64_t> deleted_rows_{0};
  std::atomic<uint64_t> cudesc_puts_{0};
  std::atomic<uint64_t> merged_cus_{0};
  std::atomic<uint64_t> merged_rows_{0};
  std::atomic<uint64_t> peak_rss_kb_{0};
  std::mutex mutex_;
  std::condition_variable state_changed_;
  std::atomic<bool> writers_done_{false};
  std::mutex xid_mutex_;
  Xid next_xid_ = 1000;
  std::set<Xid> active_xids_;
  std::map<Xid, Xid> snapshot_xmins_;
  const Snapshot* snapshot_ = nullptr;
  uint64_t checkpoint_redo_ = 1;
};

}  // namespace
}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ROCKSDB_NAMESPACE::StressConfig config;
  for (int i = 1; i < argc; ++i) {
    const std::string arg = argv[i];
    auto number = [&arg](size_t at) {
      return std::stoul(arg.substr(at));
    };
    if (arg.find("--clients=") == 0) config.clients = number(10);
    else if (arg.find("--cus=") == 0) config.cus = number(6);
    else if (arg.find("--merge-threads=") == 0)
      config.merge_threads = number(16);
    else if (arg.find("--rows-per-tx=") == 0)
      config.rows_per_tx = number(14);
    else if (arg.find("--tx-per-cu=") == 0)
      config.tx_per_cu = number(12);
    else if (arg.find("--payload=") == 0)
      config.payload_bytes = number(10);
    else if (arg.find("--flush-rows=") == 0)
      config.flush_rows = number(13);
    else if (arg.find("--delete-flush=") == 0)
      config.delete_flush = number(15);
    else if (arg.find("--index-every=") == 0)
      config.index_every = number(14);
    else if (arg.find("--probe-every=") == 0)
      config.probe_every = number(14);
    else if (arg.find("--readers=") == 0)
      config.readers = number(10);
    else if (arg.find("--columns=") == 0)
      config.columns = number(10);
    else if (arg.find("--merge-delay-ms=") == 0)
      config.merge_delay_ms = number(17);
    else if (arg.find("--write-buffer-mb=") == 0)
      config.write_buffer_mb = number(18);
    else if (arg.find("--background-jobs=") == 0)
      config.background_jobs = number(18);
    else if (arg == "--no-acceleration")
      config.delta_mode = ROCKSDB_NAMESPACE::DeltaMode::kPlain;
    else if (arg.find("--delta-mode=") == 0) {
      const std::string mode = arg.substr(13);
      if (mode == "accel" || mode == "cu") {
        config.delta_mode = ROCKSDB_NAMESPACE::DeltaMode::kAccel;
      } else if (mode == "accel-skiplist" || mode == "skiplist") {
        config.delta_mode = ROCKSDB_NAMESPACE::DeltaMode::kAccelSkiplist;
      } else if (mode == "plain" || mode == "off") {
        config.delta_mode = ROCKSDB_NAMESPACE::DeltaMode::kPlain;
      } else if (mode == "plain-all" || mode == "off-all") {
        config.delta_mode = ROCKSDB_NAMESPACE::DeltaMode::kPlainAll;
      } else {
        fprintf(stderr, "unknown delta mode: %s\n", mode.c_str());
        return 2;
      }
    }
    else if (arg == "--no-snapshot") config.keep_snapshot = false;
    else if (arg == "--no-compact") config.compact = false;
    else if (arg == "--compact-all") config.compact_all = true;
    else if (arg == "--no-verify") config.verify = false;
    else if (arg == "--keep-data") config.keep_data = true;
    else if (arg.find("--path=") == 0) config.path = arg.substr(7);
    else {
      fprintf(stderr,
              "usage: %s [--clients=N] [--cus=N] [--merge-threads=N] "
              "[--rows-per-tx=N] [--tx-per-cu=N] [--payload=N] "
              "[--flush-rows=N] [--delete-flush=N] [--index-every=N] "
              "[--probe-every=N] [--readers=N] "
              "[--columns=N] [--merge-delay-ms=N] [--write-buffer-mb=N] "
              "[--background-jobs=N] "
              "[--delta-mode=accel|accel-skiplist|plain|plain-all] "
              "[--no-acceleration] "
              "[--no-snapshot] [--no-compact] "
              "[--compact-all] [--no-verify] [--keep-data] [--path=DIR]\n",
              argv[0]);
      return 2;
    }
  }
  ROCKSDB_NAMESPACE::Stress stress(config);
  stress.Run();
  return 0;
}

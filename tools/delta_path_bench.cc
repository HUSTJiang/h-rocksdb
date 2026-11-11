// Copyright (c) 2026. Licensed under Apache 2.0 / GPLv2.
// Local-only, protected access-call simulation with per-phase CPU accounting.
// Both media are private local directories. No connector or remote requests.
#include <sched.h>
#include <sys/resource.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <deque>
#include <set>
#include <cstdio>
#include <cstdlib>
#include <ctime>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <functional>
#include <memory>
#include <map>
#include <mutex>
#include <string>
#include <thread>
#include <type_traits>
#include <vector>

#include "db/write_batch_internal.h"
#include "tools/delta_tpcc_ingest_model.h"
#include "env/env_chroot.h"
#include "rocksdb/convenience.h"
#include "rocksdb/db.h"
#include "rocksdb/listener.h"
#include "rocksdb/gaussdb/all_versions_iterator.h"
#include "rocksdb/utilities/tiered_sst_file_system.h"
#include "rocksdb/utilities/transaction_db.h"
#include "rocksdb/utilities/write_batch_with_index.h"
#include "rocksdb/utilities/delta_cu_memtable.h"
#include "rocksdb/write_buffer_manager.h"
#include "utilities/transactions/gaussdb/lsn_csn_log.h"
#include "utilities/transactions/gaussdb/gaussdb_txn.h"

namespace ROCKSDB_NAMESPACE {
namespace {
// Keep the identical workload source buildable against the control library.
// The experimental permission is internal and absent from the old headers.
template <class T, class = void>
struct AtomicProjectionRequest {
  static constexpr bool available = false;
  static void Set(WriteBatch*) {}
};
#ifndef DELTA_TPCC_REPLAY_ONLY
template <class T>
struct AtomicProjectionRequest<
    T, std::void_t<decltype(T::SetDeltaAtomicProjection(
           static_cast<WriteBatch*>(nullptr), true))>> {
  static constexpr bool available = true;
  static void Set(WriteBatch* batch) {
    T::SetDeltaAtomicProjection(batch, true);
  }
};
#endif

void Check(const Status& status) {
  if (!status.ok()) {
    fprintf(stderr, "simulation failed: %s\n", status.ToString().c_str());
    std::abort();
  }
}
void Require(bool valid, const char* what) {
  if (!valid) {
    fprintf(stderr, "simulation invariant failed: %s\n", what);
    std::abort();
  }
}
uint64_t CpuNanos() {
  timespec time{};
  clock_gettime(CLOCK_PROCESS_CPUTIME_ID, &time);
  return static_cast<uint64_t>(time.tv_sec) * 1000000000 + time.tv_nsec;
}
uint64_t ThreadNanos() {
  timespec value{};
  clock_gettime(CLOCK_THREAD_CPUTIME_ID, &value);
  return static_cast<uint64_t>(value.tv_sec) * 1000000000 +
         static_cast<uint64_t>(value.tv_nsec);
}
std::string Key(uint64_t cu, uint32_t row) {
  std::string key(28, '\0');
  key[3] = 1;  // fixed database/relation namespace, then CU/offset/eventseq
  key[7] = 2;
  for (unsigned i = 0; i < 8; ++i) key[8 + i] = char(cu >> (56 - i * 8));
  for (unsigned i = 0; i < 4; ++i) key[16 + i] = char(row >> (24 - i * 8));
  key[27] = 1;
  return key;
}
void EncodeKey(char* key, uint64_t cu, uint32_t row) {
  std::memset(key, 0, 28);
  key[3] = 1;  // fixed database/relation namespace, then CU/offset/eventseq
  key[7] = 2;
  for (unsigned i = 0; i < 8; ++i) key[8 + i] = char(cu >> (56 - i * 8));
  for (unsigned i = 0; i < 4; ++i) key[16 + i] = char(row >> (24 - i * 8));
  key[27] = 1;
}
bool DeltaSst(const std::string& name) {
  return name.find("/delta/") != std::string::npos && name.size() >= 4 &&
         name.compare(name.size() - 4, 4, ".sst") == 0;
}
class Namespace : public ChrootFileSystem {
 public:
  Namespace(const std::shared_ptr<FileSystem>& fs, const std::string& root)
      : ChrootFileSystem(fs, root) {}
  IOStatus ReopenWritableFile(const std::string& name, const FileOptions& fo,
                              std::unique_ptr<FSWritableFile>* out,
                              IODebugContext* dbg) override {
    auto mapped = EncodePath(name);
    return mapped.first.ok()
               ? target()->ReopenWritableFile(mapped.second, fo, out, dbg)
               : mapped.first;
  }
};
class CountedBackend : public FileSystemWrapper {
 public:
  explicit CountedBackend(const std::shared_ptr<FileSystem>& fs,
                          bool count_io = true)
      : FileSystemWrapper(fs), count_io_(count_io) {}
  const char* Name() const override { return "LocalDeltaSimulation"; }
  class Writer : public FSWritableFileOwnerWrapper {
   public:
    Writer(std::unique_ptr<FSWritableFile> file, CountedBackend* owner,
           bool delta, bool sst, bool wal)
        : FSWritableFileOwnerWrapper(std::move(file)), owner_(owner),
          delta_(delta), sst_(sst), wal_(wal) {}
    using FSWritableFileOwnerWrapper::Append;
    IOStatus Append(const Slice& data, const IOOptions& io,
                    IODebugContext* dbg) override {
      auto s = target()->Append(data, io, dbg);
      if (s.ok()) {
        owner_->engine_bytes.fetch_add(data.size(), std::memory_order_relaxed);
        if (delta_)
          owner_->bytes.fetch_add(data.size(), std::memory_order_relaxed);
        if (sst_)
          owner_->sst_bytes.fetch_add(data.size(), std::memory_order_relaxed);
        if (wal_)
          owner_->wal_bytes.fetch_add(data.size(), std::memory_order_relaxed);
      }
      return s;
    }

   private:
    CountedBackend* owner_;
    bool delta_, sst_, wal_;
  };
  IOStatus NewWritableFile(const std::string& name, const FileOptions& fo,
                           std::unique_ptr<FSWritableFile>* out,
                           IODebugContext* dbg) override {
    auto s = target()->NewWritableFile(name, fo, out, dbg);
    if (s.ok() && count_io_) Wrap(name, out);
    return s;
  }
  IOStatus ReopenWritableFile(const std::string& name, const FileOptions& fo,
                              std::unique_ptr<FSWritableFile>* out,
                              IODebugContext* dbg) override {
    auto s = target()->ReopenWritableFile(name, fo, out, dbg);
    if (s.ok() && count_io_) Wrap(name, out);
    return s;
  }
  IOStatus NewRandomAccessFile(const std::string& name, const FileOptions& fo,
                               std::unique_ptr<FSRandomAccessFile>* out,
                               IODebugContext* dbg) override {
    if (count_io_ && DeltaSst(name)) opens.fetch_add(1, std::memory_order_relaxed);
    return target()->NewRandomAccessFile(name, fo, out, dbg);
  }
  std::atomic<uint64_t> bytes{0}, opens{0};
  std::atomic<uint64_t> engine_bytes{0}, sst_bytes{0}, wal_bytes{0};

 private:
  void Wrap(const std::string& name, std::unique_ptr<FSWritableFile>* out) {
    const auto suffix = name.size() >= 4 ? name.substr(name.size() - 4) : "";
    out->reset(new Writer(std::move(*out), this, DeltaSst(name),
                           suffix == ".sst", suffix == ".log"));
  }
  const bool count_io_;
};

// Optional diagnostic callbacks run once per job/file, never per row.
class DeltaJobTrace : public EventListener {
 public:
  explicit DeltaJobTrace(bool trace = true) : trace_(trace) {}
  void OnFlushCompleted(DB*, const FlushJobInfo& info) override {
    if (info.cf_name != "delta") return;
    flush_entries += info.table_properties.num_entries;
    flush_deletions += info.table_properties.num_deletions;
    if (!trace_) return;
    printf("delta_job_flush job=%d reason=%d entries=%llu deletions=%llu "
           "raw_key_bytes=%llu raw_value_bytes=%llu\n", info.job_id,
           int(info.flush_reason),
           (unsigned long long)info.table_properties.num_entries,
           (unsigned long long)info.table_properties.num_deletions,
           (unsigned long long)info.table_properties.raw_key_size,
           (unsigned long long)info.table_properties.raw_value_size);
  }
  void OnCompactionCompleted(DB*, const CompactionJobInfo& info) override {
    if (info.cf_name != "delta") return;
    Check(info.status);
    compaction_input_records += info.stats.num_input_records;
    if (!trace_) return;
    printf("delta_job_compaction job=%d reason=%d input_level=%d "
           "output_level=%d input_bytes=%llu output_bytes=%llu "
           "input_records=%llu output_records=%llu elapsed_us=%llu\n",
           info.job_id, int(info.compaction_reason), info.base_input_level,
           info.output_level, (unsigned long long)info.stats.total_input_bytes,
           (unsigned long long)info.stats.total_output_bytes,
           (unsigned long long)info.stats.num_input_records,
           (unsigned long long)info.stats.num_output_records,
           (unsigned long long)info.stats.elapsed_micros);
  }
  void OnTableFileCreated(const TableFileCreationInfo& info) override {
    if (info.cf_name != "delta") return;
    if (info.status.IsAborted() && !info.file_size) return;
    Check(info.status);
    if (!info.file_size) return;
    sst_entries += info.table_properties.num_entries;
    sst_deletions += info.table_properties.num_deletions;
    const auto& props = info.table_properties.user_collected_properties;
    auto affine_entries_prop =
        props.find("rocksdb.delta.consume.affine.entries");
    auto affine_runs_prop = props.find("rocksdb.delta.consume.affine.runs");
    if (affine_entries_prop != props.end()) {
      this->affine_entries += std::stoull(affine_entries_prop->second);
    }
    if (affine_runs_prop != props.end()) {
      this->affine_runs += std::stoull(affine_runs_prop->second);
    }
    if (!trace_) return;
    printf("delta_job_file job=%d reason=%d bytes=%llu entries=%llu "
           "deletions=%llu value_bytes=%llu\n",
           info.job_id, int(info.reason), (unsigned long long)info.file_size,
           (unsigned long long)info.table_properties.num_entries,
           (unsigned long long)info.table_properties.num_deletions,
           (unsigned long long)info.table_properties.raw_value_size);
  }
  std::atomic<uint64_t> flush_entries{0}, flush_deletions{0};
  std::atomic<uint64_t> sst_entries{0}, sst_deletions{0};
  std::atomic<uint64_t> compaction_input_records{0};
  std::atomic<uint64_t> affine_entries{0}, affine_runs{0};

 private:
  bool trace_;
};

class Simulation {
 public:
  Simulation(bool profile, uint64_t budget, size_t protection, bool indexed,
             bool command_snapshot, bool scale = false, bool trace_jobs = false,
             unsigned cu_index = 0) {
    char temporary[] = "/tmp/rocksdb_delta_lifecycle.XXXXXX";
    const char* made = mkdtemp(temporary);
    Require(made != nullptr, "private simulation directory");
    root_ = made;
    path_ = root_ + "/db";
    std::filesystem::create_directories(path_);
    std::filesystem::create_directories(root_ + "/local" + path_);
    std::filesystem::create_directories(root_ + "/remote" + path_);
    auto local =
        std::make_shared<Namespace>(FileSystem::Default(), root_ + "/local");
    auto remote =
        std::make_shared<Namespace>(FileSystem::Default(), root_ + "/remote");
    Check(local->PrepareOptions(ConfigOptions()));
    Check(remote->PrepareOptions(ConfigOptions()));
    local_ = std::make_shared<CountedBackend>(local, !scale);
    remote_ = std::make_shared<CountedBackend>(remote, !scale);
    env_ = NewCompositeEnv(remote_);
    track_active_ = scale;
    protection_ = protection;
    indexed_ = indexed;
    command_snapshot_ = command_snapshot;
    memory_ = std::make_shared<WriteBufferManager>(uint64_t{1} << 50);
    Options options;
    job_stats_ = std::make_shared<DeltaJobTrace>(trace_jobs);
    options.listeners.push_back(job_stats_);
    options.env = env_.get();
    options.write_buffer_manager = memory_;
    options.enable_sst_tiering = true;
    options.sst_local_file_system = local_;
    options.create_if_missing = options.create_missing_column_families = true;
    options.write_wal_to_xlog = options.write_manifest_to_xlog = false;
    options.txndb_keep_min_log_policy =
        TxnDBKeepMinLogPolicy::kKeepEarliestWalLog;
    options.compression = kNoCompression;
    options.write_buffer_size = (scale ? 64U : 8U) << 20;
    options.target_file_size_base = (scale ? 64U : 1U) << 20;
    if (scale) options.max_background_jobs = 8;
    ColumnFamilyOptions ordinary(options), delta(options);
    if (cu_index == 1) delta.memtable_factory = std::make_shared<DeltaCuMemTableFactory>();
    printf("delta_engine memtable=%s lifecycle=%u\n",
           delta.memtable_factory->Name(), unsigned(profile));
    delta.enable_delta_local_lifecycle = profile;
    delta.sst_local_storage = profile;
    delta.sst_local_storage_budget = budget;
    delta.cf_paths = {{path_ + "/delta", 0}};
    TransactionDBOptions txn;
    txn.write_policy = GAUSSDB;
    txn.default_write_batch_flush_threshold = 0;
    txn.get_oldest_xid_callback = [&] {
      std::lock_guard<std::mutex> lock(callback_mutex_);
      if (cleanup_ && cleanup_->GetState() == Transaction::COMMITTED)
        return std::max(oldest_.load(), cleanup_xmin_);
      return oldest_.load();
    };
    txn.get_dws_csn_callback = [](uint64_t) {
      return uint64_t{COMMITSEQNO_INPROGRESS};
    };
    txn.interrupt_callback = [] { return false; };
    txn.rollback_deletion_type_callback =
        [](TransactionDB*, ColumnFamilyHandle*, const Slice&) { return false; };
    std::vector<ColumnFamilyDescriptor> cfs{
        {kDefaultColumnFamilyName, ordinary},
        {"index", ordinary},
        {"delta", delta},
        {"cudesc", ordinary}};
    open_options_ = options;
    txn_options_ = txn;
    descriptors_ = cfs;
    OpenEngine();
  }
  ~Simulation() {
    CloseEngine();
    // Only this mkdtemp-created simulation tree, never user DB paths.
    std::filesystem::remove_all(root_);
  }
  void RunScale(uint64_t rows, unsigned workers) {
    // Repeated COPY statements, each spanning four CUs. A CU is eligible for
    // merge only after the COPY transaction commits; never merge its live WB.
    // The round schedule is deliberately deterministic: each writer owns one
    // COPY slot per round, commits slots in COPY order, and each merger owns a
    // stable CU residue. One round (four COPYs with the formal eight-worker
    // configuration) is the fixed 16-CU ready window used by the real path.
    // These are the production CStore defaults from gaussdb-read-reference:
    // max_batchrow/m_rowsMaxNum is 60000.  StoreBufferForValues marks only
    // the last row of a full BulkloadRows batch for flush; a partial batch is
    // flushed once when the COPY batch ends.  The COPY/CU grouping and bounded
    // ready window remain fixed so every run has the same operation schedule.
    constexpr uint64_t cu_rows = 60000, cus_per_copy = 4, backlog = 16;
    const uint64_t cus = (rows + cu_rows - 1) / cu_rows;
    const unsigned writers = std::max(1U, workers / 2);
    const unsigned mergers = std::max(1U, workers - writers);
    const uint64_t copies = (cus + cus_per_copy - 1) / cus_per_copy;
    const uint64_t epochs = (copies + writers - 1) / writers;
    printf("delta_copy_config sql_input_rows=%llu rows_per_cu=%llu "
           "cus_per_copy=%llu writers=%u mergers=%u queued_cu_limit=%llu "
           "value_bytes=200 bulkload_rows=%llu protection=%zu indexed=%u "
           "command_snapshot=%u checkpoint_every_committed_cus=32\n",
           (unsigned long long)rows, (unsigned long long)cu_rows,
           (unsigned long long)cus_per_copy, writers, mergers,
           (unsigned long long)backlog, (unsigned long long)cu_rows,
           protection_,
           unsigned(indexed_), unsigned(command_snapshot_));
    fflush(stdout);
    const auto begin = std::chrono::steady_clock::now();
    const auto cpu = CpuNanos();
    std::atomic<uint64_t> inserted{0}, consumed{0};
    std::atomic<uint64_t> write_cpu{0}, scan_cpu{0}, delete_cpu{0};
    std::atomic<unsigned> writers_left{writers};
    std::mutex mutex;
    std::condition_variable changed;
    // All schedule state is guarded by mutex. The counters make the same
    // publication, merge, and checkpoint boundaries occur on every run.
    uint64_t commit_turn = 0;
    uint64_t flush_turn = 0;
    uint64_t delete_turn = 0;
    uint64_t committed_epoch = 0;
    uint64_t merged_epoch = 0;
    std::vector<unsigned> mergers_finished(epochs, 0);
    uint64_t committed_cus = 0;
    auto count_for = [&](uint64_t cu) {
      return static_cast<uint32_t>(std::min(cu_rows, rows - cu * cu_rows));
    };
    // One BulkloadRows batch fills one CU with the production default.  The
    // final row invokes FlushWriteBufferToDB through TxnPut's needFlush path;
    // there is no synthetic row interval between batch boundaries.
    std::vector<uint64_t> flush_base(copies + 1, 0);
    for (uint64_t copy = 0; copy < copies; ++copy) {
      const uint64_t first = copy * cus_per_copy;
      const uint64_t end = std::min(cus, first + cus_per_copy);
      flush_base[copy + 1] = flush_base[copy] + (end - first);
    }
    auto flush_batch = [&](Transaction* tx, uint64_t ticket) {
      {
        std::unique_lock<std::mutex> lock(mutex);
        changed.wait(lock, [&] { return flush_turn == ticket; });
      }
      Check(tx->FlushWriteBufferToDB());
      {
        std::lock_guard<std::mutex> lock(mutex);
        ++flush_turn;
      }
      changed.notify_all();
    };
    std::vector<std::thread> threads;
    for (unsigned i = 0; i < writers; ++i) {
      threads.emplace_back([&, i] {
        for (uint64_t epoch = 0; epoch < epochs; ++epoch) {
          const uint64_t copy = epoch * writers + i;
          if (copy >= copies) break;
          {
            std::unique_lock<std::mutex> lock(mutex);
            changed.wait(lock, [&] {
              // Permit one committed round to be consumed while the next
              // round is being written, preserving the production pipeline
              // without an order-dependent ready queue.
              return epoch <= merged_epoch + 1;
            });
          }
          const uint64_t first = copy * cus_per_copy;
          const auto end = std::min(cus, first + cus_per_copy);
          auto tx = Begin();
          const auto write_start = ThreadNanos();
          std::string value(200, 'd');
          uint64_t written = 0;
          uint64_t flush_event = 0;
          for (auto cu = first; cu < end; ++cu) {
            const uint32_t count = count_for(cu);
            std::array<char, 28> encoded_key{};
            for (uint32_t row = 0; row < count; ++row) {
              const uint64_t id = cu * cu_rows + row;
              std::memcpy(&value[0], &id, sizeof(id));
              EncodeKey(encoded_key.data(), 1000 + cu, row);
              Check(tx->PutUnlock(handles_[2],
                                  Slice(encoded_key.data(), encoded_key.size()),
                                  value));
            }
            // InsertMultiOprToHstoreOpt4LSM passes needFlush=true only for
            // this batch's final row.  A short final CU is the production
            // partial-batch case and is flushed at the same boundary.
            flush_batch(tx.get(), flush_base[copy] + flush_event++);
            written += count;
          }
          Require(flush_event == flush_base[copy + 1] - flush_base[copy],
                  "COPY batch flush ticket count");
          // Transaction commit order is part of the LSM input shape. Keep it
          // fixed while allowing the row writes of the four writers to run
          // concurrently.
          {
            std::unique_lock<std::mutex> lock(mutex);
            changed.wait(lock, [&] { return commit_turn == copy; });
          }
          Commit(tx.get());
          tx.reset();
          write_cpu.fetch_add(ThreadNanos() - write_start);
          inserted.fetch_add(written);
          {
            std::lock_guard<std::mutex> lock(mutex);
            ++commit_turn;
            committed_cus += end - first;
            const uint64_t epoch_end =
                std::min(copies, (epoch + 1) * uint64_t{writers});
            if (copy + 1 == epoch_end) committed_epoch = epoch + 1;
          }
          changed.notify_all();
        }
        {
          std::lock_guard<std::mutex> lock(mutex);
          writers_left.fetch_sub(1);
        }
        changed.notify_all();
      });
    }
    for (unsigned i = 0; i < mergers; ++i) {
      threads.emplace_back([&, i] {
        for (uint64_t epoch = 0; epoch < epochs; ++epoch) {
          {
            std::unique_lock<std::mutex> lock(mutex);
            changed.wait(lock, [&] { return committed_epoch > epoch; });
          }
          const uint64_t copy_begin = epoch * writers;
          const uint64_t copy_end = std::min(copies, copy_begin + writers);
          const uint64_t cu_begin = copy_begin * cus_per_copy;
          const uint64_t cu_end = std::min(cus, copy_end * cus_per_copy);
          for (uint64_t cu = cu_begin + i; cu < cu_end; cu += mergers) {
          auto tx = Begin();
          const auto scan_start = ThreadNanos();
          std::array<char, 28> low{}, high{};
          EncodeKey(low.data(), 1000 + cu, 0);
          EncodeKey(high.data(), 1001 + cu, 0);
          Slice lower(low.data(), 16), upper(high.data(), 16);
          ReadOptions ro;
          ro.xmin = oldest_;
          ro.iterate_lower_bound = &lower;
          ro.iterate_upper_bound = &upper;
          ro.readahead_size = 0;
          ro.prefix_same_as_start = true;
          ro.auto_prefix_mode = true;
          ro.disk_cache_priority = Env::DISK_CACHE_QUICKEVICT;
          std::unique_ptr<AllVersionsIterator> it(
              db_->GetAllVersionsForDelta(ro, handles_[2]));
          Require(it != nullptr, "COPY merge iterator");
          const uint32_t count = count_for(cu);
          std::vector<std::array<char, 28>> keys;
          keys.reserve(count);
          uint32_t row = 0;
          for (it->SeekToFirst(); it->Valid(); it->Next(), ++row) {
            Require(row < count, "COPY merge upper cardinality");
            const auto entry = it->Entry();
            uint64_t id = 0;
            std::array<char, 28> expected{};
            EncodeKey(expected.data(), 1000 + cu, row);
            Require(entry.value.size() == 200, "COPY source payload size");
            std::memcpy(&id, entry.value.data(), sizeof(id));
            Require(id == cu * cu_rows + row && entry.key.size() == 28 &&
                        entry.key == Slice(expected.data(), expected.size()),
                    "COPY exact source identity and forward order");
            keys.emplace_back();
            std::memcpy(keys.back().data(), entry.key.data(), 28);
          }
          Check(it->status());
          Require(row == count, "COPY merge exact CU cardinality");
          it.reset();
          scan_cpu.fetch_add(ThreadNanos() - scan_start);
          const auto delete_start = ThreadNanos();
          // HtapMergeCleanCU deletes saved exact keys after the forward scan.
          // TxnDelete does not explicitly publish every row or every batch.
          for (const auto& key : keys)
            Check(tx->Delete(handles_[2], Slice(key.data(), key.size())));
          {
            std::unique_lock<std::mutex> lock(mutex);
            changed.wait(lock, [&] { return delete_turn == cu; });
          }
          Commit(tx.get());
          tx.reset();
          {
            std::lock_guard<std::mutex> lock(mutex);
            ++delete_turn;
          }
          changed.notify_all();
          delete_cpu.fetch_add(ThreadNanos() - delete_start);
          {
            std::lock_guard<std::mutex> lock(mutex);
            consumed.fetch_add(row);
          }
          changed.notify_all();
          }
          {
            std::lock_guard<std::mutex> lock(mutex);
            if (++mergers_finished[epoch] == mergers) {
              merged_epoch = epoch + 1;
            }
          }
          changed.notify_all();
        }
      });
    }
    std::thread checkpoint([&] {
      uint64_t target = 32, redo = 1;
      for (;;) {
        {
          std::unique_lock<std::mutex> lock(mutex);
          changed.wait(lock, [&] { return committed_cus >= target || !writers_left.load(); });
          if (committed_cus < target) break;
        }
        Check(db_->Checkpoint(&redo, handles_, false));
        target += 32;
      }
    });
    // Only end-to-end completion/throughput determines performance acceptance.
    // No memory accounting or disk enumeration runs alongside the workload.
    while (consumed.load() < rows) {
      std::unique_lock<std::mutex> lock(mutex);
      changed.wait_for(lock, std::chrono::seconds(10),
                       [&] { return consumed.load() == rows; });
      lock.unlock();
      printf("delta_copy_progress input_rows=%llu merged_rows=%llu target=%llu\n",
             (unsigned long long)inserted.load(), (unsigned long long)consumed.load(),
             (unsigned long long)rows);
      fflush(stdout);
    }
    for (auto& thread : threads) thread.join();
    checkpoint.join();
    Require(inserted.load() == rows && consumed.load() == rows,
            "COPY total input and consumed row counts");
    const auto ingest_merge_end = std::chrono::steady_clock::now();
    uint64_t redo = 1;
    Check(db_->Checkpoint(&redo, handles_, false));
    CompactRangeOptions compact;
    compact.bottommost_level_compaction = BottommostLevelCompaction::kForce;
    Check(db_->CompactRange(compact, handles_[2], nullptr, nullptr));
    Check(db_->Checkpoint(&redo, handles_, false));
    auto tx = Begin();
    ReadOptions ro;
    ro.xmin = oldest_;
    ro.snapshot_csn = csn_;
    std::unique_ptr<Iterator> it(tx->GetIterator(ro, handles_[2]));
    it->SeekToFirst();
    Require(!it->Valid(), "COPY consumed rows stay absent after reclamation");
    Check(it->status());
    it.reset();
    Check(tx->Rollback());
    tx.reset();
    Check(db_->PauseBackgroundWork());
    const double seconds = std::chrono::duration<double>(
        std::chrono::steady_clock::now() - begin).count();
    printf("delta_copy_phases write_cpu_ns=%llu scan_cpu_ns=%llu "
           "delete_cpu_ns=%llu final_drain_seconds=%.6f\n",
           (unsigned long long)write_cpu.load(), (unsigned long long)scan_cpu.load(),
           (unsigned long long)delete_cpu.load(),
           std::chrono::duration<double>(std::chrono::steady_clock::now() -
                                         ingest_merge_end).count());
    printf("delta_copy_complete sql_input_rows=%llu delta_puts=%llu "
           "merge_scanned_rows=%llu delta_deletes=%llu "
           "ingest_merge_seconds=%.6f total_seconds=%.6f sql_rows_per_s=%.2f "
           "process_cpu_ns=%llu data_errors=0\n",
           (unsigned long long)rows, (unsigned long long)inserted.load(),
           (unsigned long long)consumed.load(), (unsigned long long)consumed.load(),
           std::chrono::duration<double>(ingest_merge_end - begin).count(), seconds,
           rows / seconds, (unsigned long long)(CpuNanos() - cpu));
    fflush(stdout);
    Check(db_->ContinueBackgroundWork());
  }
  void RunSpanTrim(const std::string& scenario, unsigned rounds, unsigned rows) {
    Require(rows > 1 && rows < 128, "span below automatic reclaim trigger");
    const bool other_event = scenario == "other_event" || scenario == "snapshot";
    const bool dense = scenario == "dense";
    const bool keep_snapshot = scenario == "snapshot";
    Require(other_event || dense || scenario == "sparse" || scenario == "max",
            "known consume-edge scenario");
    const uint32_t first = scenario == "max" ? UINT32_MAX - rows + 1 : 0;
    const auto key_for = [&](unsigned row) { return Key(1000, first + row); };
    auto seed_key = key_for(rows / 2);
    if (other_event) seed_key[27] = 2;
    const std::string payload(512, 'd');
    const auto begin = std::chrono::steady_clock::now();
    const auto cpu = CpuNanos();
    for (unsigned round = 0; round < rounds; ++round) {
      // A live different-event seed stays on disk for the entire positive
      // case. The sparse/dense cases refresh genuine older values each round
      // so an earlier compaction cannot accidentally remove the dependency.
      if (!other_event || round == 0) {
        auto old = Begin();
        if (dense) {
          for (unsigned row = 0; row < rows; ++row)
            Check(old->PutUnlock(handles_[2], key_for(row), "seed"));
        } else {
          Check(old->PutUnlock(handles_[2], seed_key, "seed"));
        }
        Commit(old.get());
        old.reset();
        Check(db_->Flush(FlushOptions(), handles_[2]));
      }
      auto writer = Begin();
      for (unsigned row = 0; row < rows; ++row)
        Check(writer->PutUnlock(handles_[2], key_for(row), payload));
      Commit(writer.get());
      writer.reset();
      oldest_ = next_xid_.load();
      const Snapshot* snapshot = keep_snapshot ? db_->GetSnapshot() : nullptr;
      auto cleanup = Begin();
      ReadOptions read;
      read.xmin = oldest_.load();
      read.snapshot_csn = csn_;
      // The consume follows actual reads of every row; an offset count is
      // never used as evidence of a durable base-generation publication.
      for (unsigned row = 0; row < rows; ++row) {
        std::string value;
        Check(cleanup->Get(read, handles_[2], key_for(row), &value));
        Require(value == payload, "span payload before consume");
      }
      for (unsigned row = 0; row < rows; ++row) {
        Check(cleanup->Delete(handles_[2], key_for(row)));
      }
      Check(cleanup->FlushWriteBufferToDB());
      Require(static_cast<GaussdbTxn*>(cleanup.get())
                      ->TEST_GetUnpreparedSequenceNumbers().size() == 1,
              "single same-sequence consume publication");
      Observe(cleanup);
      Commit(cleanup.get());
      Observe();
      cleanup.reset();
      oldest_ = next_xid_.load();
      Check(db_->Flush(FlushOptions(), handles_[2]));
      auto reader = Begin();
      read.xmin = oldest_.load();
      read.snapshot_csn = csn_;
      for (unsigned row = 0; row < rows; ++row) {
        std::string value;
        Require(reader->Get(read, handles_[2], key_for(row), &value).IsNotFound(),
                "trimmed consume remains absent");
        if (snapshot) {
          ReadOptions retained;
          retained.snapshot = snapshot;
          Check(db_->GetRootDB()->Get(retained, handles_[2], key_for(row), &value));
          Require(value == payload, "span native snapshot payload");
        }
      }
      if (other_event) {
        std::string value;
        Check(reader->Get(read, handles_[2], seed_key, &value));
        Require(value == "seed", "different event seed survives");
      }
      Check(reader->Rollback());
      reader.reset();
      if (snapshot) db_->ReleaseSnapshot(snapshot);
      Sample();
    }
    uint64_t redo = 1;
    Check(db_->Checkpoint(&redo, handles_, false));
    CompactRangeOptions compact;
    compact.bottommost_level_compaction = BottommostLevelCompaction::kForce;
    Check(db_->CompactRange(compact, handles_[2], nullptr, nullptr));
    Check(db_->PauseBackgroundWork());
    Check(db_->ContinueBackgroundWork());
    CloseEngine();
    OpenEngine();
    auto reader = Begin();
    ReadOptions read;
    read.xmin = oldest_.load();
    read.snapshot_csn = csn_;
    for (unsigned row = 0; row < rows; ++row) {
      std::string value;
      Require(reader->Get(read, handles_[2], key_for(row), &value).IsNotFound(),
              "recovered consumed offset");
    }
    std::unique_ptr<Iterator> iterator(reader->GetIterator(read, handles_[2]));
    iterator->SeekToFirst();
    if (other_event) {
      Require(iterator->Valid() && iterator->key() == seed_key &&
                  iterator->value() == "seed", "recovered exact seed");
      iterator->Next();
    }
    Require(!iterator->Valid(), "recovered exact live key set");
    Check(iterator->status());
    iterator.reset();
    Check(reader->Rollback());
    reader.reset();
    Check(db_->VerifyChecksum());
    const double seconds =
        std::chrono::duration<double>(std::chrono::steady_clock::now() - begin)
            .count();
    printf("delta_span_trim_bench mode=%s rows=%llu seconds=%.9f "
           "rows_per_s=%.3f cpu_ns_per_row=%.3f local_delta_written=%llu "
           "delta_flush_entries=%llu delta_flush_deletions=%llu "
           "delta_sst_entries=%llu delta_sst_deletions=%llu "
           "delta_compaction_input_records=%llu all_sst_append_bytes=%llu "
           "wal_append_bytes=%llu tracked_engine_append_bytes=%llu "
           "sampled_peak_mem=%llu durable_final=1 data_errors=0\n",
           scenario.c_str(), (unsigned long long)(uint64_t(rows) * rounds),
           seconds, double(rows) * rounds / seconds,
           double(CpuNanos() - cpu) / (uint64_t(rows) * rounds),
           (unsigned long long)local_->bytes.load(),
           (unsigned long long)job_stats_->flush_entries.load(),
           (unsigned long long)job_stats_->flush_deletions.load(),
           (unsigned long long)job_stats_->sst_entries.load(),
           (unsigned long long)job_stats_->sst_deletions.load(),
           (unsigned long long)job_stats_->compaction_input_records.load(),
           (unsigned long long)(local_->sst_bytes + remote_->sst_bytes),
           (unsigned long long)(local_->wal_bytes + remote_->wal_bytes),
           (unsigned long long)(local_->engine_bytes + remote_->engine_bytes),
           (unsigned long long)peak_memory_);
    fflush(stdout);
  }

#include "tools/delta_tpcc_ingest.inc"

  void Run(const char* mode, unsigned repeat, unsigned rounds, unsigned rows,
           unsigned checkpoint_every, unsigned retained_every, int cpu_id,
           unsigned consume_repeats, bool project_deletes,
           bool durable_final) {
    if (cpu_id >= 0) {
      // Create the standard worker pools before constraining the calling SQL
      // thread, so background workers retain their normal CPU placement.
      Env::Default()->SetBackgroundThreads(2, Env::HIGH);
      Env::Default()->SetBackgroundThreads(2, Env::LOW);
      cpu_set_t selected;
      CPU_ZERO(&selected);
      CPU_SET(cpu_id, &selected);
      Require(sched_setaffinity(0, sizeof(selected), &selected) == 0,
              "benchmark CPU affinity");
    }
    printf(
        "delta_workload mode=%s checkpoint_every=%u retained_every=%u "
        "main_cpu=%d consume_repeats=%u project_deletes=%u "
        "projection_available=%u durable_final=%u\n",
        mode, checkpoint_every, retained_every, cpu_id, consume_repeats,
        unsigned(project_deletes),
        unsigned(AtomicProjectionRequest<WriteBatchInternal>::available),
        unsigned(durable_final));
    fflush(stdout);
    const auto begin = std::chrono::steady_clock::now();
    const auto cpu = CpuNanos();
    const auto main_cpu = ThreadNanos();
    uint64_t writer_cpu = 0, scan_cpu = 0, delete_cpu = 0, publish_cpu = 0;
    uint64_t writer_commit_cpu = 0, scan_iterator_cpu = 0,
             cleanup_release_cpu = 0;
    uint64_t point_get_cpu = 0, all_versions_cpu = 0, reverse_iterator_cpu = 0;
    uint64_t deleted = 0;
    for (unsigned round = 0; round < rounds; ++round) {
      const uint64_t cu = 1000 + round;
      auto phase = ThreadNanos();
      auto writer = Begin();
      for (unsigned row = 0; row < rows; ++row) {
        const auto key = Key(cu, row);
        Check(writer->PutUnlock(handles_[2], key, std::string(512, 'd')));
        Probe(writer.get(), handles_[1], key);
        Check(writer->PutUnlock(handles_[1], key, "tid"));
        Check(writer->FlushWriteBufferToDB());
      }
      for (unsigned col = 0; col < 11; ++col) {
        const auto key = Key(cu, col);
        Probe(writer.get(), handles_[3], key);
        Check(writer->PutUnlock(handles_[3], key, "CUDesc"));
        Check(writer->FlushWriteBufferToDB());
      }
      const auto commit_start = ThreadNanos();
      Commit(writer.get());
      writer.reset();
      writer_commit_cpu += ThreadNanos() - commit_start;
      writer_cpu += ThreadNanos() - phase;
      phase = ThreadNanos();
      oldest_ = next_xid_.load();
      Sample();
      auto merge = Begin();
      const auto low_key = Key(cu, 0), high_key = Key(cu + 1, 0);
      Slice lower(low_key), upper(high_key);
      ReadOptions read;
      read.xmin = oldest_.load();
      read.snapshot_csn = csn_;
      read.iterate_lower_bound = &lower;
      read.iterate_upper_bound = &upper;
      const auto iterator_start = ThreadNanos();
      std::unique_ptr<Iterator> iterator(merge->GetIterator(read, handles_[2]));
      unsigned seen = 0;
      for (iterator->Seek(lower); iterator->Valid(); iterator->Next()) {
        Require(iterator->value().size() == 512, "Delta payload");
        ++seen;
      }
      Check(iterator->status());
      Require(seen == rows, "bounded CU scan count");
      iterator.reset();
      scan_iterator_cpu += ThreadNanos() - iterator_start;
      auto read_start = ThreadNanos();
      for (unsigned row = 0; row < rows; ++row) {
        std::string value;
        Check(merge->Get(read, handles_[2], Key(cu, row), &value));
        Require(value.size() == 512, "point Get payload");
      }
      point_get_cpu += ThreadNanos() - read_start;
      read_start = ThreadNanos();
      {
        // The access AllVersions API interprets its lower bound as a prefix.
        // A CU scan supplies 16 bytes, not the full 28-byte first row key.
        Slice cu_lower(low_key.data(), 16), cu_upper(high_key.data(), 16);
        ReadOptions all_read = read;
        all_read.iterate_lower_bound = &cu_lower;
        all_read.iterate_upper_bound = &cu_upper;
        std::unique_ptr<AllVersionsIterator> versions(
            db_->GetAllVersionsForDelta(all_read, handles_[2]));
        Require(versions != nullptr, "Delta AllVersions iterator");
        unsigned count = 0;
        for (versions->SeekToFirst(); versions->Valid(); versions->Next()) {
          Require(versions->Entry().value.size() == 512,
                  "AllVersions payload");
          ++count;
        }
        Check(versions->status());
        Require(count == rows, "AllVersions CU count");
      }
      all_versions_cpu += ThreadNanos() - read_start;
      read_start = ThreadNanos();
      {
        std::unique_ptr<Iterator> reverse(merge->GetIterator(read, handles_[2]));
        unsigned count = 0;
        for (reverse->SeekForPrev(upper); reverse->Valid(); reverse->Prev()) {
          Require(reverse->value().size() == 512, "reverse payload");
          ++count;
        }
        Check(reverse->status());
        Require(count == rows, "reverse CU count");
      }
      reverse_iterator_cpu += ThreadNanos() - read_start;
      scan_cpu += ThreadNanos() - phase;
      phase = ThreadNanos();
      if (round % retained_every != retained_every - 1) {
        for (unsigned consume = 0; consume < consume_repeats; ++consume)
          for (unsigned row = 0; row < rows; ++row)
            Check(merge->Delete(handles_[2], Key(cu, row)));
        delete_cpu += ThreadNanos() - phase;
        deleted += rows;
        Sample();
        phase = ThreadNanos();
        if (project_deletes)
          AtomicProjectionRequest<WriteBatchInternal>::Set(
              merge->GetWriteBatch()->GetWriteBatch());
        Observe(merge);
        Commit(merge.get());
        publish_cpu += ThreadNanos() - phase;
        Observe();
      } else {
        Check(merge->Rollback());
      }
      const auto release_start = ThreadNanos();
      merge.reset();
      cleanup_release_cpu += ThreadNanos() - release_start;
      oldest_ = next_xid_.load();
      if (checkpoint_every && (round + 1) % checkpoint_every == 0) {
        uint64_t redo = 1;
        Check(db_->Checkpoint(&redo, handles_, false));
      }
      Sample();
    }
    if (durable_final) {
      uint64_t redo = 1;
      Check(db_->Checkpoint(&redo, handles_, false));
    }
    CompactRangeOptions compact;
    compact.bottommost_level_compaction = BottommostLevelCompaction::kForce;
    Check(db_->CompactRange(compact, handles_[2], nullptr, nullptr));
    // Drain scheduled jobs, not IsFlushPending(): a retained MemPurge output
    // intentionally remains an unflushed immutable without a scheduled job.
    Check(db_->PauseBackgroundWork());
    Sample();
    // Capacity drain threads are owned by the filesystem, so
    // PauseBackgroundWork does not freeze them. Recompute the live set while
    // waiting: either side may legitimately change while a transfer finishes.
    auto live_local_bytes = [&]() {
      std::vector<LiveFileMetaData> live;
      db_->GetLiveFilesMetaData(&live);
      uint64_t active_local = 0;
      for (const auto& file : live) {
        const auto name =
            file.directory + (file.name.front() == '/' ? "" : "/") + file.name;
        SstFilePlacement where;
        Check(GetSstFilePlacement(db_->GetFileSystem(), name, &where));
        if (where == SstFilePlacement::kLocal) active_local += file.size;
      }
      return active_local;
    };
    LocalSstSpace space;
    SstDrainStatus drain;
    uint64_t active_local = live_local_bytes();
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(3);
    do {
      Check(GetLocalSstSpace(db_->GetFileSystem(), "", &space));
      Check(GetSstDrainStatus(db_->GetFileSystem(), "", &drain));
      if (drain.active_bytes == active_local && space.bytes >= active_local)
        break;
      active_local = live_local_bytes();
      Env::Default()->SleepForMicroseconds(100);
    } while (std::chrono::steady_clock::now() < deadline);
    // The drain's active-byte accounting must match live MANIFEST routes.
    Require(drain.active_bytes == active_local,
            "active local SST accounting matches live metadata");
    // GetLocalSstSpace deliberately includes retired reader-pinned copies, and
    // a table-cache reader may keep one alive after the route moved. Physical
    // space can therefore exceed active local space, but never be below it.
    Require(space.bytes >= active_local,
            "local SST space cannot be below active bytes");
    if (durable_final) {
      Check(db_->ContinueBackgroundWork());
      CloseEngine();
      OpenEngine();
      auto recovered_reader = Begin();
      ReadOptions recovered_read;
      recovered_read.xmin = oldest_.load();
      recovered_read.snapshot_csn = csn_;
      // Check every row, including deleted offsets, after real close/reopen.
      for (unsigned round = 0; round < rounds; ++round) {
        for (unsigned row = 0; row < rows; ++row) {
          std::string value;
          const auto status = recovered_reader->Get(
              recovered_read, handles_[2], Key(1000 + round, row), &value);
          if (round % retained_every == retained_every - 1) {
            Check(status);
            Require(value == std::string(512, 'd'), "recovered retained row");
          } else {
            Require(status.IsNotFound(), "recovered consumed row");
          }
        }
      }
      Check(recovered_reader->Rollback());
      recovered_reader.reset();
      Check(db_->VerifyChecksum());
      Check(db_->PauseBackgroundWork());
    }
    const double seconds =
        std::chrono::duration<double>(std::chrono::steady_clock::now() - begin)
            .count();
    const auto total_main_cpu = ThreadNanos() - main_cpu;
    const auto total_process_cpu = CpuNanos() - cpu;
    rusage usage{};
    getrusage(RUSAGE_SELF, &usage);
    fprintf(
        stdout,
        "delta_phase_cpu mode=%s protection_bytes=%zu indexed=%u "
        "command_snapshot=%u rows=%llu deleted=%llu main_ns=%llu "
        "writer_ns=%llu scan_ns=%llu delete_ns=%llu cleanup_publish_ns=%llu "
        "writer_commit_ns=%llu scan_iterator_ns=%llu cleanup_release_ns=%llu "
        "point_get_ns=%llu all_versions_ns=%llu reverse_iterator_ns=%llu "
        "sampled_physical_wbm_peak=%llu max_rss_kib=%llu\n",
        mode, protection_, unsigned(indexed_), unsigned(command_snapshot_),
        (unsigned long long)(uint64_t{rows} * rounds),
        (unsigned long long)deleted, (unsigned long long)total_main_cpu,
        (unsigned long long)writer_cpu, (unsigned long long)scan_cpu,
        (unsigned long long)delete_cpu, (unsigned long long)publish_cpu,
        (unsigned long long)writer_commit_cpu,
        (unsigned long long)scan_iterator_cpu,
        (unsigned long long)cleanup_release_cpu,
        (unsigned long long)point_get_cpu,
        (unsigned long long)all_versions_cpu,
        (unsigned long long)reverse_iterator_cpu,
        (unsigned long long)peak_physical_memory_,
        (unsigned long long)usage.ru_maxrss);
    const double cpu_ns = double(total_process_cpu) / (rounds * uint64_t{rows});
    // Validate retained CUs and consumed CUs after cleanup/compaction.
    auto reader = Begin();
    ReadOptions read;
    read.xmin = oldest_.load();
    read.snapshot_csn = csn_;
    for (unsigned round = 0; round < rounds; ++round) {
      std::string value;
      auto status =
          reader->Get(read, handles_[2], Key(1000 + round, 0), &value);
      if (round % retained_every == retained_every - 1) {
        Check(status);
        Require(value.size() == 512, "retained CU");
      } else {
        Require(status.IsNotFound(), "consumed CU remains absent");
      }
    }
    Check(reader->Rollback());
    printf(
        "delta_release_bench mode=%s repeat=%u rows=%llu seconds=%.6f "
        "rows_per_s=%.2f cpu_ns_per_row=%.2f local_delta_written=%llu "
        "remote_delta_written=%llu local_delta_opens=%llu "
        "remote_delta_opens=%llu sampled_peak_mem=%llu "
        "sampled_peak_all_cf_mem=%llu peak_known_local=%llu "
        "local_remaining=%llu durable_final=%u data_errors=0 "
        "delta_flush_entries=%llu delta_flush_deletions=%llu "
        "delta_sst_entries=%llu delta_sst_deletions=%llu "
        "delta_compaction_input_records=%llu all_sst_append_bytes=%llu "
        "wal_append_bytes=%llu tracked_engine_append_bytes=%llu\n",
        mode, repeat, static_cast<unsigned long long>(rounds * uint64_t{rows}),
        seconds, rounds * double(rows) / seconds, cpu_ns,
        static_cast<unsigned long long>(local_->bytes.load()),
        static_cast<unsigned long long>(remote_->bytes.load()),
        static_cast<unsigned long long>(local_->opens.load()),
        static_cast<unsigned long long>(remote_->opens.load()),
        static_cast<unsigned long long>(peak_memory_),
        static_cast<unsigned long long>(peak_all_memory_),
        static_cast<unsigned long long>(space.peak_bytes),
        static_cast<unsigned long long>(space.bytes), unsigned(durable_final),
        (unsigned long long)job_stats_->flush_entries.load(),
        (unsigned long long)job_stats_->flush_deletions.load(),
        (unsigned long long)job_stats_->sst_entries.load(),
        (unsigned long long)job_stats_->sst_deletions.load(),
        (unsigned long long)job_stats_->compaction_input_records.load(),
        (unsigned long long)(local_->sst_bytes + remote_->sst_bytes),
        (unsigned long long)(local_->wal_bytes + remote_->wal_bytes),
        (unsigned long long)(local_->engine_bytes + remote_->engine_bytes));
    fflush(stdout);
    Check(db_->ContinueBackgroundWork());
  }

 private:
  void OpenEngine() {
    TransactionDB* raw = nullptr;
    Check(TransactionDB::Open(open_options_, txn_options_, path_, descriptors_,
                              &handles_, &raw));
    db_.reset(raw);
  }
  void CloseEngine() {
    Observe();
    for (auto* h : handles_) delete h;
    handles_.clear();
    db_.reset();
  }
  std::shared_ptr<Transaction> Begin() {
    Xid xid;
    {
      std::lock_guard<std::mutex> lock(callback_mutex_);
      xid = next_xid_++;
      if (track_active_) {
        active_xids_.insert(xid);
        oldest_ = *active_xids_.begin();
        if (track_snapshot_xmin_) {
          // PG snapshots retain the running-XID floor captured at snapshot
          // creation, even after that older writer finishes. Do not inherit
          // another snapshot's floor into every new snapshot indefinitely.
          snapshot_xmins_[xid] = *active_xids_.begin();
          for (const auto& item : snapshot_xmins_)
            oldest_ = std::min(oldest_.load(), item.second);
        }
      }
    }
    WriteOptions write;
    write.protection_bytes_per_key = protection_;
    std::shared_ptr<Transaction> tx(db_->BeginTransaction(write),
        [this, xid](Transaction* transaction) {
          delete transaction;
          if (track_active_) {
            std::lock_guard<std::mutex> lock(callback_mutex_);
            active_xids_.erase(xid);
            snapshot_xmins_.erase(xid);
            oldest_ = active_xids_.empty() ? next_xid_.load() : *active_xids_.begin();
            for (const auto& item : snapshot_xmins_)
              oldest_ = std::min(oldest_.load(), item.second);
          }
        });
    Require(tx != nullptr, "begin transaction");
    Check(tx->SetName(std::to_string(xid)));
    if (!indexed_) tx->DisableIndexing();
    if (command_snapshot_) tx->SetSnapshot();
    return tx;
  }
  void Commit(Transaction* tx) {
    Check(tx->FlushWriteBufferToDB());
    Check(tx->Prepare());
    Check(tx->CommitWithCsn(csn_++));
  }
  void Probe(Transaction* writer, ColumnFamilyHandle* cf,
             const std::string& key) {
    ProbeAtXmin(writer, cf, key, ReadXmin(writer));
  }
  void ProbeAtXmin(Transaction* writer, ColumnFamilyHandle* cf,
                   const std::string& key, Xid xmin) {
    const std::string after = key + '\0';
    Slice lower(key), upper(after);
    ReadOptions read;
    read.xmin = xmin;
    read.iterate_lower_bound = &lower;
    read.iterate_upper_bound = &upper;
    std::unique_ptr<AllVersionsIterator> iterator(
        db_->GetAllVersionsForDelta(read, cf));
    Require(iterator != nullptr, "uniqueness iterator");
    writer->RegisterAllversionIterator(iterator.get());
    iterator->SeekToFirst();
    Check(iterator->status());
    Require(!iterator->Valid(), "new unique key");
  }
  Xid ReadXmin(Transaction* tx) {
    if (!track_snapshot_xmin_) return oldest_.load();
    std::lock_guard<std::mutex> lock(callback_mutex_);
    const auto found = snapshot_xmins_.find(std::stoull(tx->GetName()));
    Require(found != snapshot_xmins_.end(), "active PG snapshot floor");
    return found->second;
  }
  void Observe(std::shared_ptr<Transaction> tx = nullptr) {
    std::shared_ptr<Transaction> previous;
    {
      std::lock_guard<std::mutex> lock(callback_mutex_);
      previous.swap(cleanup_);
      cleanup_ = std::move(tx);
      cleanup_xmin_ = next_xid_;
    }
  }
  void Sample() {
    peak_physical_memory_ =
        std::max(peak_physical_memory_, uint64_t{memory_->memory_usage()});
    uint64_t total = 0;
    for (unsigned i = 0; i < handles_.size(); ++i) {
      uint64_t memory = 0;
      Require(db_->GetIntProperty(handles_[i],
                                  DB::Properties::kSizeAllMemTables, &memory),
              "memtable accounting");
      if (i == 2) peak_memory_ = std::max(peak_memory_, memory);
      total += memory;
    }
    peak_all_memory_ = std::max(peak_all_memory_, total);
  }
  size_t protection_ = 8;
  bool indexed_ = false, command_snapshot_ = true;
  std::shared_ptr<WriteBufferManager> memory_;
  uint64_t peak_physical_memory_ = 0;
  std::string root_, path_;
  std::shared_ptr<CountedBackend> local_, remote_;
  std::unique_ptr<Env> env_;
  std::unique_ptr<TransactionDB> db_;
  Options open_options_;
  TransactionDBOptions txn_options_;
  std::vector<ColumnFamilyDescriptor> descriptors_;
  std::shared_ptr<DeltaJobTrace> job_stats_;
  std::vector<ColumnFamilyHandle*> handles_;
  std::atomic<Xid> oldest_{100000};
  std::atomic<Xid> next_xid_{100001};
  Xid cleanup_xmin_ = 100000;
  std::atomic<uint64_t> csn_{COMMITSEQNO_FIRST_NORMAL};
  uint64_t peak_memory_ = 0;
  uint64_t peak_all_memory_ = 0;
  bool track_active_ = false;
  bool track_snapshot_xmin_ = false;
  std::set<Xid> active_xids_;
  // Bounded application-process snapshot bookkeeping, not a storage index.
  std::map<Xid, Xid> snapshot_xmins_;
  std::mutex callback_mutex_;
  std::shared_ptr<Transaction> cleanup_;
};
}  // namespace
}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  constexpr uint64_t kMaxScaleRows = 60000000;
  unsigned rows = 8192, rounds = 16, repeat = 1;
  unsigned checkpoint_every = 2, retained_every = 4;
  unsigned consume_repeats = 1;
  uint64_t scale_keys = 0;
  unsigned workers = 8;
  size_t protection = 8;
  bool indexed = false, command_snapshot = true, trace_jobs = false;
  bool project_deletes = false;
  bool durable_final = false;
  unsigned cu_index = 0;
  int cpu_id = -1;
  std::string selected_mode, span_trim, tpcc_trace;
  for (int i = 1; i < argc; ++i) {
    const std::string arg = argv[i];
    if (arg.find("--scale-keys=") == 0)
      scale_keys = std::stoull(arg.substr(13));
    else if (arg.find("--sql-rows=") == 0)
      scale_keys = std::stoull(arg.substr(11));
    else if (arg == "--memtable=cu") cu_index = 1;
    else if (arg == "--memtable=skiplist") cu_index = 0;
    else if (arg.find("--workers=") == 0)
      workers = static_cast<unsigned>(std::stoul(arg.substr(10)));
    else if (arg.find("--rows=") == 0)
      rows = static_cast<unsigned>(std::stoul(arg.substr(7)));
    else if (arg.find("--rounds=") == 0)
      rounds = static_cast<unsigned>(std::stoul(arg.substr(9)));
    else if (arg.find("--repeat=") == 0)
      repeat = static_cast<unsigned>(std::stoul(arg.substr(9)));
    else if (arg.find("--mode=") == 0)
      selected_mode = arg.substr(7);
    else if (arg.find("--span-trim=") == 0)
      span_trim = arg.substr(12);
    else if (arg.find("--tpcc-ingest-trace=") == 0)
      tpcc_trace = arg.substr(20);
    else if (arg.find("--protection=") == 0)
      protection = std::stoul(arg.substr(13));
    else if (arg.find("--checkpoint-every=") == 0)
      checkpoint_every = std::stoul(arg.substr(19));
    else if (arg.find("--retained-every=") == 0)
      retained_every = std::stoul(arg.substr(17));
    else if (arg.find("--consume-repeats=") == 0)
      consume_repeats = std::stoul(arg.substr(18));
    else if (arg == "--project-deletes")
      project_deletes = true;
    else if (arg == "--durable-final")
      durable_final = true;
    else if (arg.find("--cpu=") == 0)
      cpu_id = std::stoi(arg.substr(6));
    else if (arg == "--trace-jobs")
      trace_jobs = true;
    else if (arg == "--indexed")
      indexed = true;
    else if (arg == "--no-command-snapshot")
      command_snapshot = false;
    else {
      fprintf(stderr,
              "usage: %s [--sql-rows=60000000] [--workers=8] "
              "[--memtable=cu|skiplist]\n",
              argv[0]);
      return 2;
    }
  }
  if (!rows || !rounds || !repeat || !retained_every || !consume_repeats ||
      consume_repeats > 64 || cpu_id >= CPU_SETSIZE ||
      !workers || workers > 64 ||
      (protection != 0 && protection != 8) ||
      (!selected_mode.empty() && selected_mode != "original_remote" &&
       selected_mode != "local_lifecycle" &&
       selected_mode != "capacity_fallback"))
    return 2;
  if (!tpcc_trace.empty()) {
    if (scale_keys || project_deletes || !span_trim.empty() || indexed ||
        !command_snapshot || cpu_id >= 0 || repeat != 1 || protection != 8 ||
        cu_index != 1 || selected_mode != "local_lifecycle") return 2;
    ROCKSDB_NAMESPACE::Simulation simulation(true, uint64_t{64} << 20,
        protection, false, true, false, trace_jobs, cu_index);
    simulation.RunTpccIngest(tpcc_trace);
    return 0;
  }
  if (!span_trim.empty()) {
    if (scale_keys || project_deletes || rows < 2 || rows >= 128 ||
        cu_index != 1 || selected_mode != "local_lifecycle" ||
        command_snapshot || cpu_id >= 0 || repeat != 1)
      return 2;
    ROCKSDB_NAMESPACE::Simulation simulation(true, uint64_t{64} << 20,
        protection, indexed, false, false, trace_jobs, cu_index);
    simulation.RunSpanTrim(span_trim, rounds, rows);
    return 0;
  }
  if (scale_keys) {
    if (project_deletes || durable_final) return 2;
    if (scale_keys > kMaxScaleRows) {
      fprintf(stderr, "--sql-rows is limited to %llu\n",
              static_cast<unsigned long long>(kMaxScaleRows));
      return 2;
    }
    ROCKSDB_NAMESPACE::Simulation simulation(true, uint64_t{64} << 30,
                                            protection, indexed,
                                            command_snapshot, true, trace_jobs,
                                            cu_index);
    simulation.RunScale(scale_keys, workers);
    return 0;
  }
  const char* modes[] = {"original_remote", "local_lifecycle",
                         "capacity_fallback"};
  for (unsigned r = 0; r < repeat; ++r) {
    for (unsigned i = 0; i < 3; ++i) {
      const unsigned mode = (r + i) % 3;
      if (!selected_mode.empty() && selected_mode != modes[mode]) continue;
      ROCKSDB_NAMESPACE::Simulation simulation(
          mode != 0, mode == 2 ? 64U << 10 : 64U << 20, protection, indexed,
          command_snapshot, false, trace_jobs, cu_index);
      simulation.Run(modes[mode], r, rounds, rows, checkpoint_every,
                     retained_every, cpu_id, consume_repeats, project_deletes,
                     durable_final);
    }
  }
}

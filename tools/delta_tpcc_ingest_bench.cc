// Copyright (c) 2026. Licensed under Apache 2.0 / GPLv2.
// Local-only, protected access-call simulation with per-phase CPU accounting.
// Both media are private local directories. No connector or remote requests.
#include <sched.h>
#include <sys/resource.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cinttypes>
#include <cmath>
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
#include <string_view>
#include <thread>
#include <type_traits>
#include <vector>

#include "db/delta_file_role.h"
#include "db/delta_retired_extents.h"
#include "env/env_chroot.h"
#include "rocksdb/convenience.h"
#include "rocksdb/db.h"
#include "rocksdb/listener.h"
#include "rocksdb/statistics.h"
#include "rocksdb/gaussdb/all_versions_iterator.h"
#include "rocksdb/utilities/transaction_db.h"
#include "rocksdb/write_buffer_manager.h"
#include "utilities/transactions/gaussdb/lsn_csn_log.h"
#include "tools/delta_tpcc_ingest_model.h"
#if defined(DELTA_TPCC_STAGE4)
#include "rocksdb/utilities/tiered_sst_file_system.h"
#include "rocksdb/utilities/delta_cu_memtable.h"
#endif

#ifndef DELTA_TPCC_VARIANT
#define DELTA_TPCC_VARIANT "current"
#endif
namespace ROCKSDB_NAMESPACE {
namespace {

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
           bool delta, bool sst, bool wal, bool manifest)
        : FSWritableFileOwnerWrapper(std::move(file)), owner_(owner),
          delta_(delta), sst_(sst), wal_(wal), manifest_(manifest) {}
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
        if (manifest_) {
          owner_->manifest_bytes.fetch_add(data.size(), std::memory_order_relaxed);
        }
      }
      return s;
    }

   private:
    CountedBackend* owner_;
    bool delta_, sst_, wal_, manifest_;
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
  std::atomic<uint64_t> manifest_bytes{0};

 private:
  void Wrap(const std::string& name, std::unique_ptr<FSWritableFile>* out) {
    const auto suffix = name.size() >= 4 ? name.substr(name.size() - 4) : "";
    const auto filename = std::string_view(name).substr(name.rfind('/') + 1);
    out->reset(new Writer(std::move(*out), this, DeltaSst(name),
                          suffix == ".sst", suffix == ".log",
                          filename.substr(0, 9) == "MANIFEST-"));
  }
  const bool count_io_;
};

// Optional diagnostic callbacks run once per job/file, never per row.
class DeltaJobTrace : public EventListener {
 public:
  explicit DeltaJobTrace(bool trace = true) : trace_(trace) {}
  struct IO {
    uint64_t data_sst = 0;
    uint64_t consume_sst = 0;
    uint64_t mixed_sst = 0;
    uint64_t consume_pages = 0;
    uint64_t flush_output = 0;
    uint64_t compaction_input = 0;
    uint64_t compaction_output = 0;
    uint64_t vacuum_jobs = 0;
    uint64_t vacuum_input = 0;
    uint64_t vacuum_output = 0;
    uint64_t files_created = 0;
    uint64_t files_deleted = 0;
  };

  IO GetIO() const {
    std::lock_guard<std::mutex> lock(io_mutex_);
    return io_;
  }

  void OnTableFileDeleted(const TableFileDeletionInfo& info) override {
    if (info.status.ok() && DeltaSst(info.file_path)) {
      std::lock_guard<std::mutex> lock(io_mutex_);
      ++io_.files_deleted;
    }
  }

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
    {
      std::lock_guard<std::mutex> lock(io_mutex_);
      io_.compaction_input += info.stats.total_input_bytes;
      io_.compaction_output += info.stats.total_output_bytes;
      if (info.compaction_reason == CompactionReason::kFilesMarkedForCompaction &&
          info.base_input_level == info.output_level) {
        ++io_.vacuum_jobs;
        io_.vacuum_input += info.stats.total_input_bytes;
        io_.vacuum_output += info.stats.total_output_bytes;
      }
    }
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
    {
      std::lock_guard<std::mutex> lock(io_mutex_);
      switch (DeltaRoleFromProperties(info.table_properties)) {
        case DeltaFileRole::kData:
          io_.data_sst += info.file_size;
          break;
        case DeltaFileRole::kConsume:
          io_.consume_sst += info.file_size;
          break;
        default:
          io_.mixed_sst += info.file_size;
          break;
      }
      const auto consume_pages = props.find("rocksdb.delta.consume.page.bytes");
      if (consume_pages != props.end()) {
        io_.consume_pages += std::stoull(consume_pages->second);
      }
      if (info.reason == TableFileCreationReason::kFlush) {
        io_.flush_output += info.file_size;
      }
      ++io_.files_created;
    }
    auto entries = props.find("rocksdb.delta.consume.affine.entries");
    auto runs = props.find("rocksdb.delta.consume.affine.runs");
    if (entries != props.end()) affine_entries += std::stoull(entries->second);
    if (runs != props.end()) affine_runs += std::stoull(runs->second);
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
  mutable std::mutex io_mutex_;
  IO io_;
  bool trace_;
};

class Simulation {
 public:
  Simulation(bool profile, uint64_t budget, size_t protection, bool indexed,
             bool command_snapshot, bool scale = false, bool trace_jobs = false,
             unsigned cu_index = 0, DeltaMode delta_mode = DeltaMode::kAccel,
             double mempurge_threshold = -1.0) {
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
    track_active_ = true;
    track_snapshot_xmin_ = true;
    protection_ = protection;
    indexed_ = indexed;
    command_snapshot_ = command_snapshot;
    memory_ = std::make_shared<WriteBufferManager>(uint64_t{1} << 50);
    Options options;
    statistics_ = CreateDBStatistics();
    statistics_->set_stats_level(StatsLevel::kExceptHistogramOrTimers);
    options.statistics = statistics_;
    job_stats_ = std::make_shared<DeltaJobTrace>(trace_jobs);
    options.listeners.push_back(job_stats_);
    options.env = env_.get();
    options.write_buffer_manager = memory_;
    const bool plain_all = delta_mode == DeltaMode::kPlainAll;
    const bool accel = delta_mode == DeltaMode::kAccel ||
                       delta_mode == DeltaMode::kAccelSkiplist;
    const bool cu_memtable = delta_mode == DeltaMode::kAccel;
    options.enable_delta_cf_acceleration = accel;
    options.enable_index_cf_acceleration = !plain_all;
    options.enable_cudesc_cf_acceleration = !plain_all;
    options.delta_cf_use_cu_memtable = cu_memtable;
#if defined(DELTA_TPCC_STAGE4)
    options.enable_sst_tiering = true;
    options.sst_local_file_system = local_;
#endif
    options.create_if_missing = options.create_missing_column_families = true;
    options.write_wal_to_xlog = options.write_manifest_to_xlog = false;
    options.txndb_keep_min_log_policy =
        TxnDBKeepMinLogPolicy::kKeepEarliestWalLog;
    options.compression = kNoCompression;
    options.write_buffer_size = (scale ? 64U : 8U) << 20;
    options.target_file_size_base = (scale ? 64U : 1U) << 20;
    if (scale) options.max_background_jobs = 8;
    ColumnFamilyOptions ordinary(options), delta(options);
    if (mempurge_threshold >= 0.0) {
      delta.experimental_mempurge_threshold = mempurge_threshold;
    }
#if defined(DELTA_TPCC_STAGE4)
    if (cu_memtable) {
      delta.memtable_factory = std::make_shared<DeltaCuMemTableFactory>();
    }
    delta.enable_delta_local_lifecycle = accel;
    delta.sst_local_storage = true;
    delta.sst_local_storage_budget = budget;
#endif
    printf("delta_engine memtable=%s variant=%s delta_mode=%s lifecycle=%u\n",
           delta.memtable_factory ? delta.memtable_factory->Name() : "default",
           DELTA_TPCC_VARIANT, DeltaModeName(delta_mode), unsigned(accel));
    delta.cf_paths = {{path_ + "/delta", 0}};
    TransactionDBOptions txn;
    txn.write_policy = GAUSSDB;
    txn.default_write_batch_flush_threshold = 0;
    txn.get_oldest_xid_callback = [&] {
      std::lock_guard<std::mutex> lock(callback_mutex_);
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
    const auto effective = db_->GetOptions(handles_[2]);
    printf("delta_effective write_buffer_size=%llu max_buffers=%d "
           "min_buffers_to_merge=%d mempurge_threshold=%.3f\n",
           (unsigned long long)effective.write_buffer_size,
           effective.max_write_buffer_number,
           effective.min_write_buffer_number_to_merge,
           effective.experimental_mempurge_threshold);
  }
  ~Simulation() {
    CloseEngine();
    std::filesystem::remove_all(root_);
  }
#define DELTA_TPCC_IO_ATTRIBUTION
#include "tools/delta_tpcc_ingest.inc"
#undef DELTA_TPCC_IO_ATTRIBUTION
 private:
  void OpenEngine() {
    TransactionDB* raw = nullptr;
    Check(TransactionDB::Open(open_options_, txn_options_, path_, descriptors_,
                              &handles_, &raw));
    db_.reset(raw);
  }
  void CloseEngine() {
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
  std::shared_ptr<Statistics> statistics_;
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
  const char* trace = nullptr;
  double mempurge_threshold = -1.0;
  ROCKSDB_NAMESPACE::DeltaMode mode = ROCKSDB_NAMESPACE::DeltaMode::kAccel;
  for (int i = 1; i < argc; ++i) {
    const std::string arg = argv[i];
    if (arg.find("--mempurge-threshold=") == 0) {
      size_t parsed = 0;
      const std::string value = arg.substr(21);
      mempurge_threshold = std::stod(value, &parsed);
      ROCKSDB_NAMESPACE::Require(
          parsed == value.size() && std::isfinite(mempurge_threshold) &&
              mempurge_threshold >= 0.0,
          "nonnegative finite MemPurge threshold");
    } else if (arg.find("--delta-mode=") == 0) {
      const std::string value = arg.substr(13);
      if (value == "accel" || value == "cu") {
        mode = ROCKSDB_NAMESPACE::DeltaMode::kAccel;
      } else if (value == "accel-skiplist" || value == "skiplist") {
        mode = ROCKSDB_NAMESPACE::DeltaMode::kAccelSkiplist;
      } else if (value == "plain" || value == "off") {
        mode = ROCKSDB_NAMESPACE::DeltaMode::kPlain;
      } else if (value == "plain-all" || value == "off-all") {
        mode = ROCKSDB_NAMESPACE::DeltaMode::kPlainAll;
      } else {
        fprintf(stderr, "unknown delta mode: %s\n", value.c_str());
        return 2;
      }
    } else if (arg == "--no-acceleration") {
      mode = ROCKSDB_NAMESPACE::DeltaMode::kPlain;
    } else if (!arg.empty() && arg[0] == '-') {
      fprintf(stderr,
              "usage: %s TRACE_DIR "
              "[--delta-mode=accel|accel-skiplist|plain|plain-all] "
              "[--no-acceleration]\n",
              argv[0]);
      return 2;
    } else if (trace == nullptr) {
      trace = argv[i];
    } else {
      fprintf(stderr, "multiple trace directories\n");
      return 2;
    }
  }
  if (trace == nullptr) {
    fprintf(stderr,
            "usage: %s TRACE_DIR "
            "[--delta-mode=accel|accel-skiplist|plain|plain-all] "
            "[--no-acceleration]\n",
            argv[0]);
    return 2;
  }
  ROCKSDB_NAMESPACE::Simulation simulation(true, uint64_t{64} << 20, 8, false,
                                           true, false, false, 0, mode,
                                           mempurge_threshold);
  simulation.RunTpccIngest(trace);
  return 0;
}

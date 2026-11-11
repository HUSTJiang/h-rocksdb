// Copyright (c) 2026. Licensed under Apache 2.0 / GPLv2.
// Local-only simulation of access's transaction publication/Delta merge calls.
// Both media are private local directories. No connector or remote requests.
#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <ctime>
#include <filesystem>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

#include "env/env_chroot.h"
#include "rocksdb/convenience.h"
#include "rocksdb/db.h"
#include "rocksdb/gaussdb/all_versions_iterator.h"
#include "rocksdb/utilities/tiered_sst_file_system.h"
#include "rocksdb/utilities/transaction_db.h"
#include "utilities/transactions/gaussdb/lsn_csn_log.h"

namespace ROCKSDB_NAMESPACE {
namespace {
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
std::string Key(uint64_t cu, uint32_t row) {
  std::string key(28, '\0');
  key[3] = 1;  // fixed database/relation namespace, then CU/offset/eventseq
  key[7] = 2;
  for (unsigned i = 0; i < 8; ++i) key[8 + i] = char(cu >> (56 - i * 8));
  for (unsigned i = 0; i < 4; ++i) key[16 + i] = char(row >> (24 - i * 8));
  key[27] = 1;
  return key;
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
  explicit CountedBackend(const std::shared_ptr<FileSystem>& fs)
      : FileSystemWrapper(fs) {}
  const char* Name() const override { return "LocalDeltaSimulation"; }
  class Writer : public FSWritableFileOwnerWrapper {
   public:
    Writer(std::unique_ptr<FSWritableFile> file, std::atomic<uint64_t>* bytes)
        : FSWritableFileOwnerWrapper(std::move(file)), bytes_(bytes) {}
    using FSWritableFileOwnerWrapper::Append;
    IOStatus Append(const Slice& data, const IOOptions& io,
                    IODebugContext* dbg) override {
      auto s = target()->Append(data, io, dbg);
      if (s.ok()) bytes_->fetch_add(data.size(), std::memory_order_relaxed);
      return s;
    }

   private:
    std::atomic<uint64_t>* bytes_;
  };
  IOStatus NewWritableFile(const std::string& name, const FileOptions& fo,
                           std::unique_ptr<FSWritableFile>* out,
                           IODebugContext* dbg) override {
    auto s = target()->NewWritableFile(name, fo, out, dbg);
    if (s.ok() && DeltaSst(name))
      out->reset(new Writer(std::move(*out), &bytes));
    return s;
  }
  IOStatus NewRandomAccessFile(const std::string& name, const FileOptions& fo,
                               std::unique_ptr<FSRandomAccessFile>* out,
                               IODebugContext* dbg) override {
    if (DeltaSst(name)) opens.fetch_add(1, std::memory_order_relaxed);
    return target()->NewRandomAccessFile(name, fo, out, dbg);
  }
  std::atomic<uint64_t> bytes{0}, opens{0};
};

class Simulation {
 public:
  Simulation(bool profile, uint64_t budget) {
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
    local_ = std::make_shared<CountedBackend>(local);
    remote_ = std::make_shared<CountedBackend>(remote);
    env_ = NewCompositeEnv(remote_);
    Options options;
    options.env = env_.get();
    options.enable_sst_tiering = true;
    options.sst_local_file_system = local_;
    options.create_if_missing = options.create_missing_column_families = true;
    options.write_wal_to_xlog = options.write_manifest_to_xlog = false;
    options.txndb_keep_min_log_policy =
        TxnDBKeepMinLogPolicy::kKeepEarliestWalLog;
    options.compression = kNoCompression;
    options.disable_auto_compactions = true;
    options.write_buffer_size = 8U << 20;
    options.target_file_size_base = 1U << 20;
    ColumnFamilyOptions ordinary(options), delta(options);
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
    TransactionDB* raw = nullptr;
    Check(TransactionDB::Open(options, txn, path_, cfs, &handles_, &raw));
    db_.reset(raw);
  }
  ~Simulation() {
    Observe();
    for (auto* h : handles_) delete h;
    db_.reset();
    // Only this mkdtemp-created simulation tree, never user DB paths.
    std::filesystem::remove_all(root_);
  }
  void Run(const char* mode, unsigned repeat, unsigned rounds, unsigned rows) {
    const auto begin = std::chrono::steady_clock::now();
    const auto cpu = CpuNanos();
    for (unsigned round = 0; round < rounds; ++round) {
      const uint64_t cu = 1000 + round;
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
      Commit(writer.get());
      writer.reset();
      oldest_ = next_xid_;
      Sample();
      auto merge = Begin();
      const auto low_key = Key(cu, 0), high_key = Key(cu + 1, 0);
      Slice lower(low_key), upper(high_key);
      ReadOptions read;
      read.xmin = oldest_.load();
      read.snapshot_csn = csn_;
      read.iterate_lower_bound = &lower;
      read.iterate_upper_bound = &upper;
      std::unique_ptr<Iterator> iterator(merge->GetIterator(read, handles_[2]));
      unsigned seen = 0;
      for (iterator->Seek(lower); iterator->Valid(); iterator->Next()) {
        Require(iterator->value().size() == 512, "Delta payload");
        ++seen;
      }
      Check(iterator->status());
      Require(seen == rows, "bounded CU scan count");
      iterator.reset();
      if (round % 4 != 3) {
        for (unsigned row = 0; row < rows; ++row)
          Check(merge->Delete(handles_[2], Key(cu, row)));
        Observe(merge);
        Commit(merge.get());
        Observe();
      } else {
        Check(merge->Rollback());
      }
      merge.reset();
      oldest_ = next_xid_;
      WaitBackground();
      if ((round + 1) % 2 == 0) {
        uint64_t redo = 1;
        Check(db_->Checkpoint(&redo, handles_, false));
      }
      Sample();
    }
    CompactRangeOptions compact;
    compact.bottommost_level_compaction = BottommostLevelCompaction::kForce;
    Check(db_->CompactRange(compact, handles_[2], nullptr, nullptr));
    WaitBackground();
    Sample();
    // Capacity drain threads are owned by the filesystem and can finish a
    // transfer between the live-file listing and the space query. Recompute
    // both sides until they agree or the deadline expires.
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
    const double seconds =
        std::chrono::duration<double>(std::chrono::steady_clock::now() - begin)
            .count();
    const double cpu_ns = double(CpuNanos() - cpu) / (rounds * uint64_t{rows});
    // Validate retained CUs and consumed CUs after cleanup/compaction.
    auto reader = Begin();
    ReadOptions read;
    read.xmin = oldest_.load();
    read.snapshot_csn = csn_;
    for (unsigned round = 0; round < rounds; ++round) {
      std::string value;
      auto status =
          reader->Get(read, handles_[2], Key(1000 + round, 0), &value);
      if (round % 4 == 3) {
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
        "local_remaining=%llu\n",
        mode, repeat, static_cast<unsigned long long>(rounds * uint64_t{rows}),
        seconds, rounds * double(rows) / seconds, cpu_ns,
        static_cast<unsigned long long>(local_->bytes.load()),
        static_cast<unsigned long long>(remote_->bytes.load()),
        static_cast<unsigned long long>(local_->opens.load()),
        static_cast<unsigned long long>(remote_->opens.load()),
        static_cast<unsigned long long>(peak_memory_),
        static_cast<unsigned long long>(peak_all_memory_),
        static_cast<unsigned long long>(space.peak_bytes),
        static_cast<unsigned long long>(space.bytes));
    fflush(stdout);
  }

 private:
  std::shared_ptr<Transaction> Begin() {
    std::shared_ptr<Transaction> tx(db_->BeginTransaction(WriteOptions()));
    Require(tx != nullptr, "begin transaction");
    Check(tx->SetName(std::to_string(next_xid_++)));
    tx->DisableIndexing();
    return tx;
  }
  void Commit(Transaction* tx) {
    Check(tx->FlushWriteBufferToDB());
    Check(tx->Prepare());
    Check(tx->CommitWithCsn(csn_++));
  }
  void Probe(Transaction* writer, ColumnFamilyHandle* cf,
             const std::string& key) {
    const std::string after = key + '\0';
    Slice lower(key), upper(after);
    ReadOptions read;
    read.xmin = oldest_.load();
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
  void Observe(std::shared_ptr<Transaction> tx = nullptr) {
    std::shared_ptr<Transaction> previous;
    {
      std::lock_guard<std::mutex> lock(callback_mutex_);
      previous.swap(cleanup_);
      cleanup_ = std::move(tx);
      cleanup_xmin_ = next_xid_;
    }
  }
  void WaitBackground() {
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(30);
    for (;;) {
      uint64_t flush = 0, running = 0, flushing = 0;
      Require(db_->GetIntProperty(
                  handles_[2], DB::Properties::kMemTableFlushPending, &flush),
              "flush property");
      Require(
          db_->GetIntProperty(DB::Properties::kNumRunningCompactions, &running),
          "compaction property");
      Require(
          db_->GetIntProperty(DB::Properties::kNumRunningFlushes, &flushing),
          "running flush property");
      if (!flush && !running && !flushing) return;
      Require(std::chrono::steady_clock::now() < deadline,
              "background work completion");
      Env::Default()->SleepForMicroseconds(100);
    }
  }
  void Sample() {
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
  std::string root_, path_;
  std::shared_ptr<CountedBackend> local_, remote_;
  std::unique_ptr<Env> env_;
  std::unique_ptr<TransactionDB> db_;
  std::vector<ColumnFamilyHandle*> handles_;
  std::atomic<Xid> oldest_{100000};
  Xid next_xid_ = 100001, cleanup_xmin_ = 100000;
  uint64_t csn_ = COMMITSEQNO_FIRST_NORMAL, peak_memory_ = 0;
  uint64_t peak_all_memory_ = 0;
  std::mutex callback_mutex_;
  std::shared_ptr<Transaction> cleanup_;
};
}  // namespace
}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  unsigned rows = 2048, rounds = 8, repeat = 3;
  for (int i = 1; i < argc; ++i) {
    const std::string arg = argv[i];
    if (arg.find("--rows=") == 0)
      rows = static_cast<unsigned>(std::stoul(arg.substr(7)));
    else if (arg.find("--rounds=") == 0)
      rounds = static_cast<unsigned>(std::stoul(arg.substr(9)));
    else if (arg.find("--repeat=") == 0)
      repeat = static_cast<unsigned>(std::stoul(arg.substr(9)));
    else {
      fprintf(stderr, "usage: %s [--rows=2048] [--rounds=8] [--repeat=3]\n",
              argv[0]);
      return 2;
    }
  }
  if (!rows || !rounds || !repeat) return 2;
  const char* modes[] = {"original_remote", "local_lifecycle",
                         "capacity_fallback"};
  for (unsigned r = 0; r < repeat; ++r) {
    for (unsigned i = 0; i < 3; ++i) {
      const unsigned mode = (r + i) % 3;
      ROCKSDB_NAMESPACE::Simulation simulation(
          mode != 0, mode == 2 ? 64U << 10 : 64U << 20);
      simulation.Run(modes[mode], r, rounds, rows);
    }
  }
}

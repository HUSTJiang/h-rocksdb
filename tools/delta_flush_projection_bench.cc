// Copyright (c) 2026. Licensed under Apache 2.0 / GPLv2.
// Identical workload/options for HEAD and candidate libraries. This is an
// engine lifecycle benchmark, not a SQL/TPC-C benchmark. Each run owns its DB.
#include <sys/resource.h>

#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <memory>
#include <string>

#include "rocksdb/db.h"
#include "rocksdb/file_system.h"
#include "rocksdb/listener.h"
#include "rocksdb/statistics.h"
#include "rocksdb/utilities/delta_cu_memtable.h"

namespace r = ROCKSDB_NAMESPACE;
namespace {
void Check(const r::Status& s) {
  if (!s.ok()) {
    fprintf(stderr, "%s\n", s.ToString().c_str());
    std::abort();
  }
}
void Require(bool ok) {
  if (!ok) std::abort();
}
std::string Key(uint64_t cu, uint32_t row, unsigned event = 1) {
  std::string key(28, '\0');
  key[3] = 1;
  key[7] = 2;
  for (unsigned n = 0; n < 8; ++n) key[8 + n] = char(cu >> (56 - n * 8));
  for (unsigned n = 0; n < 4; ++n) key[16 + n] = char(row >> (24 - n * 8));
  key[27] = char(event);
  return key;
}
double Cpu() {
  rusage u{};
  getrusage(RUSAGE_SELF, &u);
  return u.ru_utime.tv_sec + u.ru_stime.tv_sec +
         1e-6 * (u.ru_utime.tv_usec + u.ru_stime.tv_usec);
}
struct Trace : r::EventListener {
  std::atomic<uint64_t> entries{0}, deletions{0}, sst_bytes{0}, files{0};
  std::atomic<uint64_t> compaction_input_records{0};
  void OnCompactionCompleted(r::DB*,
                             const r::CompactionJobInfo& info) override {
    Check(info.status);
    compaction_input_records += info.stats.num_input_records;
  }
  void OnTableFileCreated(const r::TableFileCreationInfo& i) override {
    if (i.status.IsAborted() && !i.file_size) return;
    Check(i.status);
    if (!i.file_size) return;
    entries += i.table_properties.num_entries;
    deletions += i.table_properties.num_deletions;
    sst_bytes += i.file_size;
    ++files;
  }
};
// Count appended payloads, including SSTs subsequently abandoned or deleted.
class CountedFs : public r::FileSystemWrapper {
 public:
  CountedFs() : FileSystemWrapper(r::FileSystem::Default()) {}
  const char* Name() const override { return "DeltaProjectionCountedFs"; }
  class Writer : public r::FSWritableFileOwnerWrapper {
   public:
    Writer(std::unique_ptr<r::FSWritableFile> file,
           std::atomic<uint64_t>* bytes)
        : FSWritableFileOwnerWrapper(std::move(file)), bytes_(bytes) {}
    using FSWritableFileOwnerWrapper::Append;
    r::IOStatus Append(const r::Slice& data, const r::IOOptions& options,
                       r::IODebugContext* debug) override {
      auto s = target()->Append(data, options, debug);
      if (s.ok()) *bytes_ += data.size();
      return s;
    }

   private:
    std::atomic<uint64_t>* bytes_;
  };
  r::IOStatus NewWritableFile(const std::string& name,
                              const r::FileOptions& options,
                              std::unique_ptr<r::FSWritableFile>* file,
                              r::IODebugContext* debug) override {
    auto s = target()->NewWritableFile(name, options, file, debug);
    if (s.ok() && name.size() >= 4 &&
        name.compare(name.size() - 4, 4, ".sst") == 0)
      file->reset(new Writer(std::move(*file), &bytes));
    return s;
  }
  std::atomic<uint64_t> bytes{0};
};
}  // namespace

int main(int argc, char** argv) {
  const std::string mode = argc > 1 ? argv[1] : "fresh";
  const unsigned rows = argc > 2 ? std::stoul(argv[2]) : 4096;
  const unsigned rounds = argc > 3 ? std::stoul(argv[3]) : 24;
  Require(rows > 0 && rounds > 0 &&
          (mode == "fresh" || mode == "mixed" || mode == "snapshot" ||
           mode == "separate" || mode == "rewrite" ||
           mode == "same_cu_gap" || mode == "same_cu_events" ||
           mode == "same_cu_snapshot" || mode == "same_cu_overlap"));
  const bool same_cu = mode.compare(0, 8, "same_cu_") == 0;
  const bool event_gap = mode == "same_cu_events";
  const unsigned events = event_gap ? 2 : 1;
  const unsigned offset = same_cu && !event_gap ? 1024 : 0;
  char temporary[] = "/tmp/delta_flush_projection.XXXXXX";
  Require(mkdtemp(temporary) != nullptr);
  const std::string path(temporary);
  r::Options options;
  auto fs = std::make_shared<CountedFs>();
  auto env = r::NewCompositeEnv(fs);
  options.env = env.get();
  options.sst_local_file_system = fs;
  options.create_if_missing = true;
  options.memtable_factory = std::make_shared<r::DeltaCuMemTableFactory>();
  options.enable_delta_local_lifecycle = true;
  options.enable_sst_tiering = true;
  options.compression = r::kNoCompression;
  options.write_buffer_size = 8U << 20;
  options.statistics = r::CreateDBStatistics();
  auto trace = std::make_shared<Trace>();
  options.listeners.push_back(trace);
  r::DB* raw = nullptr;
  Check(r::DB::Open(options, path, &raw));
  std::unique_ptr<r::DB> db(raw);
  const std::string payload(512, 'v');
  const auto start = std::chrono::steady_clock::now();
  const double cpu = Cpu();
  uint64_t input_operations = 0;
  // One live seed in the same CU remains durable throughout the run. The
  // workload never retires it just to make a broad absence proof succeed.
  const auto seed = Key(8, event_gap ? rows - 1 : 0, event_gap ? 3 : 1);
  if (same_cu) {
    Check(db->Put(r::WriteOptions(), seed, "surviving-seed"));
    ++input_operations;
    Check(db->Flush(r::FlushOptions()));
    if (mode == "same_cu_overlap") {
      r::WriteBatch old;
      for (unsigned row = 0; row < rows; ++row)
        Check(old.Put(Key(8, offset + row), "older-payload"));
      Check(db->Write(r::WriteOptions(), &old));
      input_operations += old.Count();
      Check(db->Flush(r::FlushOptions()));
    }
  }
  for (unsigned round = 0; round < rounds; ++round) {
    // Distinct CU ranges prevent accidental whole-file absence shortcuts.
    const uint64_t base = same_cu ? 8 : uint64_t(round + 1) * 8;
    const auto work_key = [&](unsigned row, unsigned event = 1) {
      return Key(base + (mode == "mixed" ? (row % 4) * 2 : 0),
                 mode == "mixed" ? row / 4 : offset + row, event);
    };
    if (mode == "mixed") {
      r::WriteBatch old;
      for (unsigned row = 0; row < rows / 4; ++row)
        Check(old.Put(Key(base + 2, row), "old"));
      Check(db->Write(r::WriteOptions(), &old));
      input_operations += old.Count();
      Check(db->Flush(r::FlushOptions()));
    }
    r::WriteBatch puts;
    for (unsigned event = 1; event <= events; ++event)
    for (unsigned row = 0; row < rows; ++row) {
      const auto key = work_key(row, event);
      Check(puts.Put(key, payload));
      if (mode == "rewrite") {
        Check(puts.Put(key, "transient"));
        Check(puts.Put(key, payload));
      }
    }
    Check(db->Write(r::WriteOptions(), &puts));
    input_operations += puts.Count();
    const r::Snapshot* snapshot =
        mode == "snapshot" || mode == "same_cu_snapshot"
            ? db->GetSnapshot() : nullptr;
    if (mode == "separate") Check(db->Flush(r::FlushOptions()));
    // Include actual reads in the lifecycle throughput, as the access merge
    // does. No pre-existing prefix or row-count assertion authorizes deletion.
    for (unsigned event = 1; event <= events; ++event)
    for (unsigned row = 0; row < rows; ++row) {
      const auto key = work_key(row, event);
      std::string value;
      Check(db->Get(r::ReadOptions(), key, &value));
      Require(value == payload);
    }
    r::WriteBatch deletes;
    for (unsigned event = 1; event <= events; ++event)
    for (unsigned row = 0; row < rows; ++row)
      Check(deletes.Delete(work_key(row, event)));
    Check(db->Write(r::WriteOptions(), &deletes));
    input_operations += deletes.Count();
    Check(db->Flush(r::FlushOptions()));
    for (unsigned event = 1; event <= events; ++event)
    for (unsigned row : {0U, rows - 1}) {
      const auto key = work_key(row, event);
      std::string value;
      Require(db->Get(r::ReadOptions(), key, &value).IsNotFound());
      if (snapshot) {
        r::ReadOptions read;
        read.snapshot = snapshot;
        Check(db->Get(read, key, &value));
        Require(value == payload);
      }
    }
    if (snapshot) db->ReleaseSnapshot(snapshot);
  }
  r::CompactRangeOptions compact;
  compact.bottommost_level_compaction = r::BottommostLevelCompaction::kForce;
  Check(db->CompactRange(compact, nullptr, nullptr));
  db.reset();
  Check(r::DB::Open(options, path, &raw));
  db.reset(raw);
  std::unique_ptr<r::Iterator> iterator(db->NewIterator(r::ReadOptions()));
  iterator->SeekToFirst();
  if (same_cu) {
    Require(iterator->Valid() && iterator->key() == seed &&
            iterator->value() == "surviving-seed");
    iterator->Next();
  }
  Require(!iterator->Valid());
  Check(iterator->status());
  iterator.reset();
  Check(db->VerifyChecksum());
  db.reset();
  const double seconds =
      std::chrono::duration<double>(std::chrono::steady_clock::now() - start)
          .count();
  printf(
      "{\"mode\":\"%s\",\"rows\":%llu,\"operations\":%llu,"
      "\"seconds\":%.9f,\"rows_per_s\":%.3f,\"cpu_seconds\":%.9f,"
      "\"sst_entries_written\":%llu,\"sst_deletions_written\":%llu,"
      "\"sst_bytes\":%llu,\"sst_files\":%llu,\"flush_bytes\":%llu,"
      "\"physical_sst_bytes\":%llu,"
      "\"compaction_input_records\":%llu,"
      "\"compaction_bytes\":%llu,\"wal_bytes\":%llu,\"data_errors\":0}\n",
      mode.c_str(), (unsigned long long)(uint64_t(rows) * rounds * events),
      (unsigned long long)input_operations, seconds,
      rows * double(rounds) * events / seconds, Cpu() - cpu,
      (unsigned long long)trace->entries.load(),
      (unsigned long long)trace->deletions.load(),
      (unsigned long long)trace->sst_bytes.load(),
      (unsigned long long)trace->files.load(),
      (unsigned long long)options.statistics->getTickerCount(
          r::FLUSH_WRITE_BYTES),
      (unsigned long long)fs->bytes.load(),
      (unsigned long long)trace->compaction_input_records.load(),
      (unsigned long long)options.statistics->getTickerCount(
          r::COMPACT_WRITE_BYTES),
      (unsigned long long)options.statistics->getTickerCount(
          r::WAL_FILE_BYTES));
  Check(r::DestroyDB(path, options));
}

// Copyright (c) 2026. Licensed under Apache 2.0 / GPLv2.
// Standalone reproducible index-CF benchmark. Every read checks its value.
#include <atomic>
#include <chrono>
#include <cstdlib>
#include <fstream>
#include <iostream>
#include <map>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "db/db_impl/db_impl.h"
#include "rocksdb/advanced_cache.h"
#include "rocksdb/convenience.h"
#include "rocksdb/db.h"
#include "rocksdb/filter_policy.h"
#include "rocksdb/table.h"
#include "rocksdb/table_properties.h"
#include "rocksdb/utilities/object_registry.h"
#include "rocksdb/utilities/options_util.h"
#include "test_util/kvpack_point_comparator.h"
#include "test_util/sync_point.h"
#include "util/compression.h"

using namespace ROCKSDB_NAMESPACE;
namespace {
using Clock = std::chrono::steady_clock;
class CandidateKVPackComparator : public test::KVPackPointComparator {
 public:
  const char* Name() const override { return "KVPack Comparator"; }
};

double Seconds(Clock::time_point begin) {
  return std::chrono::duration<double>(Clock::now() - begin).count();
}
void Check(const Status& s) {
  if (!s.ok()) {
    std::cerr << s.ToString() << '\n';
    std::exit(2);
  }
}
uint64_t Mix(uint64_t x) {
  x += 0x9e3779b97f4a7c15ULL;
  x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9ULL;
  x = (x ^ (x >> 27)) * 0x94d049bb133111ebULL;
  return x ^ (x >> 31);
}
std::string Key(uint64_t i, bool kvpack) {
  const uint64_t n = Mix(i);
  if (kvpack)
    return test::KVPackPointComparator::Pack(
        1, test::KVPackPointComparator::kAll, n, false, false,
        std::string(53, 'k'));
  std::string key(72, 'k');
  for (int b = 0; b < 8; ++b) key[b] = static_cast<char>(n >> (56 - 8 * b));
  return key;
}
std::string Value(uint64_t i) {
  std::string value(24, 'v');
  const uint64_t n = Mix(i);
  for (int b = 0; b < 8; ++b) value[b] = static_cast<char>(n >> (56 - 8 * b));
  return value;
}
void Report(const char* phase, uint64_t operations, double seconds) {
  std::cout << "phase=" << phase << " operations=" << operations
            << " seconds=" << seconds << " ops_per_sec=" << operations / seconds
            << std::endl;
}
}  // namespace
int main(int argc, char** argv) {
  std::map<std::string, std::string> args;
  for (int i = 1; i < argc; ++i) {
    std::string a = argv[i];
    const auto p = a.find('=');
    if (a.substr(0, 2) != "--" || p == std::string::npos) {
      std::cerr << "expected --name=value\n";
      return 2;
    }
    args[a.substr(2, p - 2)] = a.substr(p + 1);
  }
  auto arg = [&](const std::string& name, const std::string& fallback) {
    return args.count(name) ? args[name] : fallback;
  };
  const std::string path = arg("db", "/tmp/sst-point-bench"),
                    mode = arg("mode", "read");
  const uint64_t count = std::stoull(arg("keys", "40000000"));
  const uint64_t reads = std::stoull(arg("reads", std::to_string(count)));
  const int threads = std::stoi(arg("threads", "8"));
  if (!count || threads <= 0) return 2;
  const bool verify_acceleration = arg("verify_acceleration", "0") == "1";
#ifdef NDEBUG
  if (verify_acceleration) {
    std::cerr << "acceleration coverage verification requires a Debug build\n";
    return 2;
  }
#else
  std::atomic<uint64_t> comparator_point_hits{0}, comparator_index_builds{0};
  if (verify_acceleration) {
    SyncPoint::GetInstance()->SetCallBack(
        "IndexBlockIter::Seek:ComparatorPointIndex",
        [&](void*) { ++comparator_point_hits; });
    SyncPoint::GetInstance()->SetCallBack(
        "Block::BuildComparatorPointIndex",
        [&](void*) { ++comparator_index_builds; });
    SyncPoint::GetInstance()->EnableProcessing();
  }
#endif
  const bool kvpack = true;
  CandidateKVPackComparator comparator;
  ConfigOptions config;
  config.ignore_unknown_options = false;
  config.ignore_unsupported_options = false;
  config.registry->AddLibrary("native-benchmark")
      ->AddFactory<const Comparator>(
          "KVPack Comparator",
          [&](const std::string&, std::unique_ptr<const Comparator>*,
              std::string*) { return &comparator; });
  DBOptions options;
  std::vector<ColumnFamilyDescriptor> descriptors;
  Check(LoadOptionsFromFile(config, arg("options_file", ""), &options,
                            &descriptors));
  // The only authorized semantic deviation from the supplied options.
  options.write_wal_to_xlog = false;
  options.write_manifest_to_xlog = false;
  // Candidate-only differences requested for this comparison.
  options.enable_index_cf_acceleration = true;
  options.index_cf_cache_index_and_filter_blocks = false;
  // Relocate deployment-specific paths into this cohort's own DB directory.
  options.db_log_dir = path;
  options.wal_dir = path + "/wal";
  options.create_if_missing = mode == "prepare" || mode == "config";
  options.create_missing_column_families =
      mode == "prepare" || mode == "config";
  if (descriptors.size() != 4 || descriptors[1].name != "index") {
    std::cerr << "expected default,index,delta,cudesc column families\n";
    return 2;
  }
  if (descriptors[2].name != "delta" ||
      descriptors[2].options.table_properties_collector_factories.size() != 6) {
    std::cerr << "expected all six original delta collectors\n";
    return 2;
  }
  for (auto& cf : descriptors) {
    const auto* configured =
        cf.options.table_factory->GetOptions<BlockBasedTableOptions>();
    if (!configured) return 2;
    if (cf.name == "index") {
      auto table = *configured;
      table.block_cache =
          HyperClockCacheOptions(size_t{4} << 30, table.block_size, -1, false)
              .MakeSharedCache();
      cf.options.table_factory.reset(NewBlockBasedTableFactory(table));
    }
  }
  std::cout << "mode=" << mode << " db=" << path << " keys=" << count
            << " key_bytes=72 value_bytes=24 threads=" << threads
            << " candidate_acceleration=1 comparator=KVPackReferenceModel"
            << " options_file=" << arg("options_file", "")
            << " write_wal_to_xlog=0 write_manifest_to_xlog=0"
            << " native_wal=" << (arg("wal", "1") == "1")
            << " max_background_jobs=" << options.max_background_jobs
            << " max_subcompactions=" << options.max_subcompactions
            << " level_base_bytes="
            << descriptors[1].options.max_bytes_for_level_base
            << " compression="
            << CompressionTypeToString(descriptors[1].options.compression)
            << " cache_index_filter_in_reader=1 point_index_in_reader=1"
            << " cache_type=HyperClock cache_bytes="
            << (size_t{4} << 30) << std::endl;
  auto begin = Clock::now();
  DB* raw = nullptr;
  std::vector<ColumnFamilyHandle*> handles;
  Check(DB::Open(options, path, descriptors, &handles, &raw));
  std::unique_ptr<DB> db(raw);
  Report("open", 1, Seconds(begin));
  // Retain actual sanitized options for every process, outside measured phases.
  {
    std::ofstream dump(
        arg("effective_options", path + "/effective-options.txt"));
    if (!dump) return 2;
    ConfigOptions printable;
    printable.delimiter = "\n";
    std::string encoded;
    Check(GetStringFromDBOptions(printable, db->GetDBOptions(), &encoded));
    dump << "[DBOptions]\n" << encoded << "\n";
    for (size_t c = 0; c < handles.size(); ++c) {
      const auto actual = db->GetOptions(handles[c]);
      Check(GetStringFromColumnFamilyOptions(printable, actual, &encoded));
      dump << "[CFOptions \"" << handles[c]->GetName() << "\"]\n"
           << encoded << "\n";
      Check(actual.table_factory->GetOptionString(printable, &encoded));
      dump << "[TableOptions \"" << handles[c]->GetName() << "\"]\n"
           << encoded << "\n";
      const auto* t =
          actual.table_factory->GetOptions<BlockBasedTableOptions>();
      if (t && t->block_cache)
        dump << "actual_cache_type=" << t->block_cache->Name()
             << "\nactual_cache_bytes=" << t->block_cache->GetCapacity()
             << "\n";
    }
  }

  if (mode == "config") {
    // No load; validate options and effective engine configuration only.
  } else if (mode == "prepare" || mode == "update") {
    WriteOptions wo;
    wo.disableWAL = arg("wal", "1") == "0";
    begin = Clock::now();
    for (uint64_t i = 0; i < count; ++i)
      Check(db->Put(wo, handles[1], Key(i, kvpack), Value(i)));
    const double put_time = Seconds(begin);
    Report("put", count, put_time);
    begin = Clock::now();
    FlushOptions fo;
    fo.wait = true;
    Check(db->Flush(fo, handles[1]));
    const double flush_time = Seconds(begin);
    Report("flush", count, flush_time);
    begin = Clock::now();
    Check(static_cast<DBImpl*>(db.get())->WaitForCompact(true));
    const double drain_time = Seconds(begin);
    uint64_t pending = 0, running = 0, flushing = 0;
    if (!db->GetIntProperty(handles[1], "rocksdb.compaction-pending",
                            &pending) ||
        !db->GetIntProperty(handles[1], "rocksdb.num-running-compactions",
                            &running) ||
        !db->GetIntProperty(handles[1], "rocksdb.num-running-flushes",
                            &flushing)) {
      std::cerr << "missing drain properties" << std::endl;
      return 4;
    }
    std::cout << "drain_pending=" << pending << " drain_running=" << running
              << " drain_flushing=" << flushing << std::endl;
    if (pending || running || flushing) {
      std::cerr << "background work not drained" << std::endl;
      return 4;
    }
    Report("drain", count, drain_time);
    Report("put_flush_drain", count, put_time + flush_time + drain_time);
  } else if (mode == "compact") {
    begin = Clock::now();
    Check(
        db->CompactRange(CompactRangeOptions(), handles[1], nullptr, nullptr));
    Report("compact", count, Seconds(begin));
  } else if (mode == "read" || mode == "recover") {
    std::atomic<uint64_t> errors{0};
    auto run = [&](const char* phase, uint64_t n) {
      auto start = Clock::now();
      std::vector<std::thread> workers;
      for (int t = 0; t < threads; ++t)
        workers.emplace_back([&, t] {
          ReadOptions ro;
          for (uint64_t j = t; j < n; j += threads) {
            const uint64_t i = Mix(j) % count;
            std::string value;
            Status s = db->Get(ro, handles[1], Key(i, kvpack), &value);
            if (!s.ok() || value != Value(i)) ++errors;
          }
        });
      for (auto& worker : workers) worker.join();
      Report(phase, n, Seconds(start));
    };
    if (mode == "read")
      run("warmup", std::stoull(arg("warmup", std::to_string(count))));
    run(mode == "read" ? "point_hit" : "recovery_point_hit", reads);
    std::cout << "read_errors=" << errors.load() << std::endl;
    if (errors) return 3;
  } else if (mode == "range") {
    begin = Clock::now();
    uint64_t visited = 0, bytes = 0;
    std::unique_ptr<Iterator> it(db->NewIterator(ReadOptions(), handles[1]));
    for (it->SeekToFirst(); it->Valid(); it->Next()) {
      ++visited;
      bytes += it->key().size() + it->value().size();
    }
    Check(it->status());
    Report("range_scan", visited, Seconds(begin));
    std::cout << "range_keys=" << visited << " range_bytes=" << bytes
              << std::endl;
    if (visited != count) return 3;
  } else {
    std::cerr << "unknown mode\n";
    return 2;
  }
  std::string statistics;
  if (db->GetProperty(handles[1], "rocksdb.stats", &statistics))
    std::cout << statistics << std::endl;
  TablePropertiesCollection properties;
  Check(db->GetPropertiesOfAllTables(handles[1], &properties));
  uint64_t data_blocks = 0;
  for (const auto& table_properties : properties) {
    const auto& p = *table_properties.second;
    data_blocks += p.num_data_blocks;
  }
  std::cout << "data_blocks=" << data_blocks << std::endl;
  uint64_t metadata = 0;
  db->GetIntProperty(handles[1], "rocksdb.estimate-table-readers-mem",
                     &metadata);
  std::cout << "table_readers_bytes=" << metadata << std::endl;
  const auto* index_table =
      db->GetOptions(handles[1])
          .table_factory->GetOptions<BlockBasedTableOptions>();
  std::cout << "index_cache_table_slots="
            << index_table->block_cache->GetTableAddressCount() << std::endl;
#ifndef NDEBUG
  if (verify_acceleration) {
    std::cout << "comparator_point_hits=" << comparator_point_hits.load()
              << " comparator_index_builds=" << comparator_index_builds.load()
              << std::endl;
    if (comparator_point_hits == 0 || comparator_index_builds == 0) {
      std::cerr << "resident acceleration coverage verification failed\n";
      return 4;
    }
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  }
#endif
  for (auto* handle : handles) Check(db->DestroyColumnFamilyHandle(handle));
  Check(db->Close());
}

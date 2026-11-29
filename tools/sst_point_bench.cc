// Copyright (c) 2026. Licensed under Apache 2.0 / GPLv2.
// Standalone reproducible index-CF benchmark. Every read checks its value.
#include <atomic>
#include <algorithm>
#include <array>
#include <chrono>
#include <cstdlib>
#include <iostream>
#include <iomanip>
#include <map>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "db/db_impl/db_impl.h"
#include "rocksdb/advanced_cache.h"
#include "rocksdb/db.h"
#include "rocksdb/filter_policy.h"
#include "rocksdb/slice_transform.h"
#include "rocksdb/statistics.h"
#include "rocksdb/table.h"
#include "rocksdb/table_properties.h"
#include "test_util/kvpack_point_comparator.h"
#ifndef NDEBUG
#include "test_util/sync_point.h"
#endif

using namespace ROCKSDB_NAMESPACE;
namespace {
using Clock = std::chrono::steady_clock;
constexpr uint64_t kKVPackPrefixValues = 64;
double Seconds(Clock::time_point begin) {
  return std::chrono::duration<double>(Clock::now() - begin).count();
}
void Check(const Status& s) {
  if (!s.ok()) {
    std::cerr << s.ToString() << '\n';
    std::exit(2);
  }
}
bool ValidateBloomProperties(const TablePropertiesCollection& properties) {
  uint64_t bytes = 0, entries = 0, invalid_tables = 0;
  for (const auto& table : properties) {
    const auto& p = *table.second;
    bytes += p.filter_size;
    entries += p.num_filter_entries;
    if (p.num_data_blocks != 0 &&
        (p.filter_size == 0 || p.num_filter_entries == 0 ||
         p.prefix_extractor_name != "rocksdb.Noop")) {
      ++invalid_tables;
      std::cerr << "SST does not contain the configured Noop Bloom: "
                << table.first << " filter_bytes=" << p.filter_size
                << " filter_entries=" << p.num_filter_entries
                << " prefix_extractor=" << p.prefix_extractor_name << '\n';
    }
  }
  std::cout << "sst_filter_bytes=" << bytes
            << " sst_filter_entries=" << entries
            << " sst_invalid_bloom_tables=" << invalid_tables << std::endl;
  if (invalid_tables != 0) {
    std::cerr << "Rebuild the benchmark DB with the corrected Bloom settings; "
                 "reopening cannot add filters to existing SSTs."
              << std::endl;
  }
  return invalid_tables == 0;
}
uint64_t Mix(uint64_t x) {
  x += 0x9e3779b97f4a7c15ULL;
  x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9ULL;
  x = (x ^ (x >> 27)) * 0x94d049bb133111ebULL;
  return x ^ (x >> 31);
}
std::string Key(uint64_t i, bool kvpack, bool native_kvpack = false,
                bool sequential = false, bool desc = false) {
  const uint64_t n = sequential ? i : Mix(i);
  const uint64_t metadata_id =
      sequential ? 1 : 1 + i % kKVPackPrefixValues;
  if (native_kvpack) {
    return test::NativeKVPackComparator::Pack(
        metadata_id, test::KVPackPointComparator::kAll, n, desc, false,
        std::string(53, 'k'));
  }
  if (kvpack) {
    return test::KVPackPointComparator::Pack(
        metadata_id, test::KVPackPointComparator::kAll, n, desc, false,
        std::string(53, 'k'));
  }
  std::string key(72, 'k');
  for (int b = 0; b < 8; ++b) key[b] = static_cast<char>(n >> (56 - 8 * b));
  return key;
}
std::string Value(uint64_t i, bool sequential = false) {
  std::string value(24, 'v');
  const uint64_t n = sequential ? i : Mix(i);
  for (int b = 0; b < 8; ++b) value[b] = static_cast<char>(n >> (56 - 8 * b));
  return value;
}
void Report(const char* phase, uint64_t operations, double seconds) {
  std::cout << std::setprecision(10) << "phase=" << phase
            << " operations=" << operations << " seconds=" << seconds
            << " ops_per_sec=" << operations / seconds << std::endl;
}
bool GetL0FileCount(DB* db, ColumnFamilyHandle* cf, uint64_t* count) {
  std::string value;
  if (!db->GetProperty(cf, "rocksdb.num-files-at-level0", &value)) {
    return false;
  }
  char* end = nullptr;
  const unsigned long long parsed = std::strtoull(value.c_str(), &end, 10);
  if (end == value.c_str() || *end != '\0') return false;
  *count = static_cast<uint64_t>(parsed);
  return true;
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
  const bool compaction_dataset =
      mode == "prepare_compaction" || mode == "compact" || mode == "drain";
  const uint64_t count = std::stoull(arg("keys", "40000000"));
  const uint64_t reads = std::stoull(arg("reads", std::to_string(count)));
  const int threads = std::stoi(arg("threads", "8"));
  if (!count || threads <= 0) return 2;
  const std::string comparator_mode = arg("comparator", "kvpack");
  if (comparator_mode != "kvpack" && comparator_mode != "kvpack-native" &&
      comparator_mode != "bytewise") {
    std::cerr << "comparator must be kvpack, kvpack-native, or bytewise\n";
    return 2;
  }
  const bool kvpack = comparator_mode != "bytewise";
  const bool native_kvpack = comparator_mode == "kvpack-native";
  const bool disable_wal = arg("wal", "0") == "0";
  const bool level_route = arg("level_route", "0") == "1";
  const bool l0_filter_first = arg("l0_filter_first", "0") == "1";
  const bool latest_value_cache = arg("latest_value_cache", "0") == "1";
  const bool latest_cache_multiget =
      arg("latest_cache_multiget", "0") == "1";
  const size_t latest_cache_mb = std::stoull(arg("latest_cache_mb", "256"));
  const bool index_first_key = arg("index_first_key", "0") == "1";
  const bool pin_l0_meta = arg("pin_l0_meta", "0") == "1";
  const bool scan_resident_l0_meta =
      arg("scan_resident_l0_meta", "0") == "1";
  const bool scan_total_order = arg("scan_total_order", "0") == "1";
  const uint64_t hot_keys = std::stoull(arg("hot_keys", "0"));
  const size_t target_mb = std::stoull(arg("target_mb", "64"));
  const size_t write_buffer_mb = std::stoull(arg("write_buffer_mb", "64"));
  const uint64_t flush_every = std::stoull(arg("flush_every", "0"));
  const uint64_t l0_overlap_group = std::stoull(arg("l0_overlap_group", "1"));
  const uint64_t seek_count = std::stoull(arg("seeks", "100000"));
  const unsigned scan_rows = std::stoi(arg("scan_rows", "16"));
  const bool sequential = arg("sequential", "0") == "1";
  if (l0_overlap_group == 0 ||
      (l0_overlap_group > 1 &&
       (!sequential || flush_every == 0 || count % flush_every != 0 ||
        (count / flush_every) % l0_overlap_group != 0))) {
    std::cerr << "overlapping L0 groups require sequential keys and complete "
                 "groups of equally sized flushes\n";
    return 2;
  }
  const bool desc = arg("desc", "0") == "1";
  const bool report_cache_tickers = arg("cache_ticker_stats", "0") == "1";
  const bool maintenance_stats = arg("maintenance_stats", "0") == "1";
  test::KVPackPointComparator comparator;
  test::NativeKVPackComparator native_comparator(false);
  Options options;
  if (report_cache_tickers || maintenance_stats) options.statistics = CreateDBStatistics();
  options.comparator = comparator_mode == "kvpack-native"
                           ? static_cast<const Comparator*>(&native_comparator)
                           : (kvpack ? &comparator : BytewiseComparator());
  options.create_if_missing =
      mode == "prepare" || mode == "prepare_compaction";
  options.create_missing_column_families = options.create_if_missing;
  options.enable_index_cf_acceleration = arg("accelerate", "1") == "1";
  options.enable_index_cudesc_level_route = level_route;
  options.enable_index_cf_l0_filter_first = l0_filter_first;
  options.enable_index_cf_latest_value_cache = latest_value_cache;
  options.index_cf_latest_value_cache_bytes = latest_cache_mb << 20;
  options.enable_index_cf_latest_value_cache_multiget =
      latest_cache_multiget;
  options.enable_index_cf_scan_resident_l0_metadata = scan_resident_l0_meta;
  // Match the supplied index-CF configuration. With whole_key_filtering=false,
  // Noop must still feed the complete key into the prefix Bloom builder.
  options.prefix_extractor.reset(NewNoopTransform());
  options.index_cf_cache_index_and_filter_blocks =
      arg("cache_native", "0") == "1";
  const size_t cache_bytes = std::stoull(arg("cache_bytes", "4294967296"));
  options.write_buffer_size = write_buffer_mb << 20;
  options.target_file_size_base = target_mb << 20;
  options.max_write_buffer_number = 2;
  options.max_bytes_for_level_base = 512U << 20;
  options.num_levels = 5;
  options.max_background_jobs = 4;
  options.max_subcompactions = 2;
  options.max_open_files = -1;
  options.compaction_readahead_size = 10U << 20;
  options.level0_file_num_compaction_trigger = 4;
  options.level0_slowdown_writes_trigger = compaction_dataset ? 200 : 20;
  options.level0_stop_writes_trigger = compaction_dataset ? 256 : 36;
  options.max_compaction_bytes = 1677721600;
  options.soft_pending_compaction_bytes_limit = 536870912000;
  options.hard_pending_compaction_bytes_limit = 536870912000;
  options.disable_auto_compactions = compaction_dataset || flush_every > 0;
  if (flush_every > 0) {
    options.level0_file_num_compaction_trigger = 1000;
    options.level0_slowdown_writes_trigger = 2000;
    options.level0_stop_writes_trigger = 3000;
  }
  options.compression = kLZ4HCCompression;
  options.bottommost_compression = kLZ4HCCompression;
  BlockBasedTableOptions table;
  table.block_size = 4096;
  if (cache_bytes != 0) {
    table.block_cache = arg("cache_type", "hyperclock") == "lru"
        ? NewLRUCache(cache_bytes)
        : HyperClockCacheOptions(cache_bytes, table.block_size, -1, false)
              .MakeSharedCache();
  }
  table.metadata_block_size = 16384;
  table.checksum = kXXH3;
  table.data_block_index_type = BlockBasedTableOptions::kDataBlockBinaryAndHash;
  table.data_block_hash_table_util_ratio = 0.75;
  table.index_type = index_first_key
                         ? BlockBasedTableOptions::kBinarySearchWithFirstKey
                         : BlockBasedTableOptions::kBinarySearch;
  table.pin_l0_filter_and_index_blocks_in_cache = pin_l0_meta;
  table.index_block_restart_interval = 1;
  table.block_restart_interval = 16;
  table.format_version = 5;
  table.enable_index_compression = true;
  table.whole_key_filtering = false;
  table.filter_policy.reset(NewBloomFilterPolicy(10, false));
  options.table_factory.reset(NewBlockBasedTableFactory(table));
  std::cout << "mode=" << mode << " db=" << path << " keys=" << count
            << " key_bytes=72 value_bytes=24"
            << " data_bytes=4096 sst_bytes=67108864 write_buffer_bytes=67108864"
            << " threads=" << threads << " comparator="
            << (native_kvpack ? "NativeKVPackSemanticModel"
                              : (kvpack ? "KVPackReferenceModel" : "Bytewise"))
            << " kvpack_prefix_values=" << (kvpack ? kKVPackPrefixValues : 0)
            << " comparator_api=" << comparator_mode
            << " accelerate=" << options.enable_index_cf_acceleration
            << " xlog=off max_background_jobs=" << options.max_background_jobs
            << " max_subcompactions=" << options.max_subcompactions
            << " max_bytes_for_level_base=" << options.max_bytes_for_level_base
            << " num_levels=" << options.num_levels
            << " compression=LZ4HC table_index="
            << (index_first_key ? "BinarySearchWithFirstKey"
                                : "BinarySearch")
            << " pin_l0_meta=" << pin_l0_meta
            << " scan_resident_l0_meta=" << scan_resident_l0_meta
            << " scan_total_order=" << scan_total_order
            << " data_block_index=BinaryAndHash"
            << " level_route=" << level_route
            << " l0_filter_first=" << l0_filter_first
            << " latest_value_cache=" << latest_value_cache
            << " latest_cache_multiget=" << latest_cache_multiget
            << " latest_cache_mb=" << latest_cache_mb
            << " hot_keys=" << hot_keys
            << " write_buffer_bytes=" << options.write_buffer_size
            << " flush_every=" << flush_every
            << " l0_overlap_group=" << l0_overlap_group
            << " sequential=" << sequential
            << " target_file_size_bytes=" << options.target_file_size_base
            << " index_restart=1"
            << " metadata_bytes=16384 format_version=5"
            << " whole_key_filtering=" << table.whole_key_filtering
            << " prefix_extractor=" << options.prefix_extractor->AsString()
            << " filter_policy=bloomfilter:10:false"
            << " rocksdb_wal=" << !disable_wal
            << " auto_compactions=" << !options.disable_auto_compactions
            << " l0_stop_trigger=" << options.level0_stop_writes_trigger
            << " cache_native="
            << options.index_cf_cache_index_and_filter_blocks
            << " cache_bytes=" << cache_bytes
            << " cache_type=" << arg("cache_type", "hyperclock") << std::endl;
#ifndef NDEBUG
  std::atomic<uint64_t> comparator_hits{0}, comparator_builds{0},
      level_route_hits{0},
      l0_filter_skips{0}, l0_filter_probes{0};
  if (arg("point_stats", "0") == "1") {
    SyncPoint::GetInstance()->SetCallBack(
        "IndexBlockIter::Seek:ComparatorPointIndex",
        [&](void*) { ++comparator_hits; });
    SyncPoint::GetInstance()->SetCallBack("Block::BuildComparatorPointIndex",
                                          [&](void*) { ++comparator_builds; });
    SyncPoint::GetInstance()->SetCallBack(
        "LevelKeyRoute::LowerBound", [&](void*) { ++level_route_hits; });
    SyncPoint::GetInstance()->SetCallBack(
        "IndexCfL0FilterFirst::Skip", [&](void*) { ++l0_filter_skips; });
    SyncPoint::GetInstance()->SetCallBack(
        "IndexCfL0FilterFirst::Probe", [&](void*) { ++l0_filter_probes; });
    SyncPoint::GetInstance()->EnableProcessing();
  }
#endif
  auto begin = Clock::now();
  DB* raw = nullptr;
  std::vector<ColumnFamilyHandle*> handles;
  ColumnFamilyOptions default_cf_options(options);
  default_cf_options.comparator = BytewiseComparator();
  ColumnFamilyOptions index_cf_options(options);
  Check(DB::Open(options, path,
                 {{"default", default_cf_options},
                  {"index", index_cf_options}},
                 &handles, &raw));
  std::unique_ptr<DB> db(raw);
  const auto close_db = [&] {
    for (auto* handle : handles) Check(db->DestroyColumnFamilyHandle(handle));
    Check(db->Close());
  };
  Report("open", 1, Seconds(begin));
  for (int level = 0; level < 5; ++level) {
    std::string files;
    if (db->GetProperty(handles[1],
                        "rocksdb.num-files-at-level" + std::to_string(level),
                        &files)) {
      std::cout << "level" << level << "_files=" << files << std::endl;
    }
  }
  if (arg("prefill", "0") == "1" &&
      (mode == "read" || mode == "range_seek" || mode == "mixed")) {
    begin = Clock::now();
    std::unique_ptr<Iterator> prefill_it(
        db->NewIterator(ReadOptions(), handles[1]));
    uint64_t prefill_keys = 0;
    for (prefill_it->SeekToFirst(); prefill_it->Valid(); prefill_it->Next()) {
      ++prefill_keys;
    }
    Check(prefill_it->status());
    Report("prefill", prefill_keys, Seconds(begin));
    std::cout << "prefill_keys=" << prefill_keys << std::endl;
  }
  if (mode == "prepare" || mode == "update" ||
      mode == "prepare_compaction") {
    WriteOptions wo;
    wo.disableWAL = disable_wal;
    begin = Clock::now();
    uint64_t flushed = 0;
    for (uint64_t i = 0; i < count; ++i) {
      uint64_t key_number = i;
      if (l0_overlap_group > 1) {
        // Interleave keys within each group so the files overlap within one
        // band while leaving the other bands available for range pruning.
        const uint64_t flush = i / flush_every;
        const uint64_t first_flush = flush - flush % l0_overlap_group;
        key_number = first_flush * flush_every +
                     (i % flush_every) * l0_overlap_group + flush - first_flush;
      }
      Check(db->Put(wo, handles[1],
                    Key(key_number, kvpack, native_kvpack, sequential, desc),
                    Value(key_number, sequential)));
      if (flush_every > 0 && (i + 1) % flush_every == 0) {
        FlushOptions fo;
        fo.wait = true;
        Check(db->Flush(fo, handles[1]));
        ++flushed;
      }
    }
    const double put_time = Seconds(begin);
    Report("put", count, put_time);
    begin = Clock::now();
    if (flush_every == 0 || count % flush_every != 0) {
      FlushOptions fo;
      fo.wait = true;
      Check(db->Flush(fo, handles[1]));
      ++flushed;
    }
    const double flush_time = Seconds(begin);
    Report("flush", count, flush_time);
    std::cout << "flush_count=" << flushed << std::endl;
    if (mode == "prepare_compaction") {
      uint64_t l0_files = 0;
      if (!GetL0FileCount(db.get(), handles[1], &l0_files) || l0_files == 0) {
        std::cerr << "compaction seed produced no L0 files" << std::endl;
        return 4;
      }
      std::cout << "compaction_seed_l0_files=" << l0_files << std::endl;
      Report("put_flush_compaction_seed", count, put_time + flush_time);
    } else {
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
      std::cout << "drain_pending=" << pending
                << " drain_running=" << running
                << " drain_flushing=" << flushing << std::endl;
      if (pending || running || flushing) {
        std::cerr << "background work not drained" << std::endl;
        return 4;
      }
      Report("drain", count, drain_time);
      Report("put_flush_drain", count,
             put_time + flush_time + drain_time);
      for (int level = 0; level < 2; ++level) {
        std::string files;
        if (db->GetProperty(handles[1],
                            "rocksdb.num-files-at-level" + std::to_string(level),
                            &files)) {
          std::cout << "after_prepare_level" << level << "_files=" << files
                    << std::endl;
        }
      }
    }
  } else if (mode == "drain") {
    uint64_t l0_before = 0;
    if (!GetL0FileCount(db.get(), handles[1], &l0_before) || l0_before == 0) {
      std::cerr << "drain mode requires a prepared L0 workload" << std::endl;
      return 4;
    }
    std::cout << "drain_l0_files_before=" << l0_before << std::endl;
    begin = Clock::now();
    Check(db->EnableAutoCompaction({handles[1]}));
    Check(static_cast<DBImpl*>(db.get())->WaitForCompact(true));
    const double drain_time = Seconds(begin);
    uint64_t l0_after = 0, pending = 0, running = 0, flushing = 0;
    if (!GetL0FileCount(db.get(), handles[1], &l0_after) ||
        !db->GetIntProperty(handles[1], "rocksdb.compaction-pending", &pending) ||
        !db->GetIntProperty(handles[1], "rocksdb.num-running-compactions",
                            &running) ||
        !db->GetIntProperty(handles[1], "rocksdb.num-running-flushes",
                            &flushing)) {
      std::cerr << "missing drain completion properties" << std::endl;
      return 4;
    }
    std::cout << "drain_l0_files_after=" << l0_after
              << " drain_pending=" << pending << " drain_running=" << running
              << " drain_flushing=" << flushing << std::endl;
    if (l0_after != 0 || pending || running || flushing) {
      std::cerr << "background work not drained" << std::endl;
      return 4;
    }
    Report("drain", count, drain_time);
  } else if (mode == "compact") {
    uint64_t l0_before = 0;
    if (!GetL0FileCount(db.get(), handles[1], &l0_before) || l0_before == 0) {
      std::cerr << "compact mode requires a prepared L0 workload" << std::endl;
      return 4;
    }
    std::cout << "compact_l0_files_before=" << l0_before << std::endl;
    begin = Clock::now();
    Check(
        db->CompactRange(CompactRangeOptions(), handles[1], nullptr, nullptr));
    Report("compact", count, Seconds(begin));
    uint64_t l0_after = 0;
    GetL0FileCount(db.get(), handles[1], &l0_after);
    std::cout << "compact_l0_files_after=" << l0_after << std::endl;
  } else if (mode == "read" || mode == "recover") {
    TablePropertiesCollection before_reads;
    Check(db->GetPropertiesOfAllTables(handles[1], &before_reads));
    if (!ValidateBloomProperties(before_reads)) {
      close_db();
      return 4;
    }
    const uint64_t filter_hits_before =
        report_cache_tickers
            ? options.statistics->getTickerCount(BLOCK_CACHE_FILTER_HIT)
            : 0;
    const uint64_t filter_misses_before =
        report_cache_tickers
            ? options.statistics->getTickerCount(BLOCK_CACHE_FILTER_MISS)
            : 0;
    const uint64_t index_hits_before =
        report_cache_tickers
            ? options.statistics->getTickerCount(BLOCK_CACHE_INDEX_HIT)
            : 0;
    const uint64_t index_misses_before =
        report_cache_tickers
            ? options.statistics->getTickerCount(BLOCK_CACHE_INDEX_MISS)
            : 0;
    const uint64_t data_hits_before =
        report_cache_tickers
            ? options.statistics->getTickerCount(BLOCK_CACHE_DATA_HIT)
            : 0;
    const uint64_t data_misses_before =
        report_cache_tickers
            ? options.statistics->getTickerCount(BLOCK_CACHE_DATA_MISS)
            : 0;
    const bool point_miss = arg("miss", "0") == "1";
    const bool multiget = arg("multiget", "0") == "1";
    std::atomic<uint64_t> errors{0};
    auto run = [&](const char* phase, uint64_t n) {
      auto start = Clock::now();
      std::vector<std::thread> workers;
      for (int t = 0; t < threads; ++t)
        workers.emplace_back([&, t] {
          ReadOptions ro;
          constexpr size_t kBatch = 32;
          std::array<std::string, kBatch> key_storage;
          std::array<Slice, kBatch> keys;
          std::array<PinnableSlice, kBatch> values;
          std::array<Status, kBatch> statuses;
          std::array<uint64_t, kBatch> indices{};
          const uint64_t keys_per_call = multiget ? kBatch : 1;
          for (uint64_t j = static_cast<uint64_t>(t) * keys_per_call; j < n;
               j += threads * keys_per_call) {
            const uint64_t lookup_count = hot_keys != 0 ? hot_keys : count;
            if (!multiget) {
              const uint64_t i = Mix(j) % lookup_count;
              const uint64_t lookup = point_miss ? (i + count) : i;
              std::string value;
              Status s = db->Get(
                  ro, handles[1],
                  Key(lookup, kvpack, native_kvpack, sequential, desc), &value);
              if (point_miss) {
                if (!s.IsNotFound()) ++errors;
              } else if (!s.ok() || value != Value(i, sequential)) {
                ++errors;
              }
              continue;
            }
            for (size_t k = 0; k < kBatch && j + k < n; ++k) {
              const uint64_t i = Mix(j + k) % lookup_count;
              indices[k] = point_miss ? i + count : i;
              key_storage[k] =
                  Key(indices[k], kvpack, native_kvpack, sequential, desc);
              keys[k] = key_storage[k];
              values[k].Reset();
            }
            const size_t batch =
                static_cast<size_t>(std::min<uint64_t>(kBatch, n - j));
            db->MultiGet(ro, handles[1], batch, keys.data(), values.data(),
                         statuses.data());
            for (size_t k = 0; k < batch; ++k) {
              if (point_miss) {
                if (!statuses[k].IsNotFound()) ++errors;
              } else {
                const uint64_t i = indices[k];
                if (!statuses[k].ok() ||
                    values[k] != Slice(Value(i, sequential))) {
                  ++errors;
                }
              }
            }
          }
        });
      for (auto& worker : workers) worker.join();
      Report(phase, n, Seconds(start));
    };
    if (mode == "read")
      run("warmup", std::stoull(arg("warmup", std::to_string(count))));
    run(mode == "read" ? (point_miss ? "point_miss" : "point_hit")
                      : "recovery_point_hit",
        reads);
    std::cout << "read_errors=" << errors.load() << std::endl;
    if (errors) return 3;
    if (report_cache_tickers) {
      std::cout << "point_read_block_cache_tickers"
                << " filter_hit="
                << options.statistics->getTickerCount(BLOCK_CACHE_FILTER_HIT) -
                       filter_hits_before
                << " filter_miss="
                << options.statistics->getTickerCount(BLOCK_CACHE_FILTER_MISS) -
                       filter_misses_before
                << " index_hit="
                << options.statistics->getTickerCount(BLOCK_CACHE_INDEX_HIT) -
                       index_hits_before
                << " index_miss="
                << options.statistics->getTickerCount(BLOCK_CACHE_INDEX_MISS) -
                       index_misses_before
                << " data_hit="
                << options.statistics->getTickerCount(BLOCK_CACHE_DATA_HIT) -
                       data_hits_before
                << " data_miss="
                << options.statistics->getTickerCount(BLOCK_CACHE_DATA_MISS) -
                       data_misses_before
                << std::endl;
    }
  } else if (mode == "range_seek") {
    const uint64_t warmup = std::stoull(arg("warmup", "0"));
    const auto run_seeks = [&](uint64_t n, uint64_t* out_errors) {
      std::atomic<uint64_t> errors{0}, visited{0};
      std::vector<std::thread> workers;
      for (int t = 0; t < threads; ++t) {
        workers.emplace_back([&, t] {
          for (uint64_t j = t; j < n; j += threads) {
            const uint64_t i = Mix(j) % count;
            const std::string lo =
                Key(i, kvpack, native_kvpack, sequential, desc);
            ReadOptions ro;
            const Slice lower(lo);
            ro.iterate_lower_bound = &lower;
            ro.total_order_seek = scan_total_order;
            std::unique_ptr<Iterator> it(db->NewIterator(ro, handles[1]));
            it->Seek(lower);
            uint64_t rows = 0;
            while (it->Valid() && rows < scan_rows) {
              ++rows;
              it->Next();
            }
            if (!it->status().ok()) ++errors;
            visited += rows;
          }
        });
      }
      for (auto& worker : workers) worker.join();
      *out_errors = errors.load();
      return visited.load();
    };
    if (warmup != 0) {
      uint64_t warmup_errors = 0;
      const uint64_t warmup_rows = run_seeks(warmup, &warmup_errors);
      std::cout << "warmup_seeks=" << warmup << " warmup_rows=" << warmup_rows
                << " warmup_errors=" << warmup_errors << std::endl;
      if (warmup_errors) return 3;
    }
    uint64_t errors = 0;
    begin = Clock::now();
    const uint64_t visited = run_seeks(seek_count, &errors);
    Report("range_seek", seek_count, Seconds(begin));
    std::cout << "range_seek_errors=" << errors
              << " range_seek_rows=" << visited << std::endl;
    if (errors) return 3;
  } else if (mode == "mixed") {
    const uint64_t warmup = std::stoull(arg("warmup", "0"));
    const auto run_mixed = [&](uint64_t point_ops, uint64_t scan_ops,
                               uint64_t* out_point_errors,
                               uint64_t* out_scan_errors,
                               uint64_t* out_visited) {
      std::atomic<uint64_t> point_errors{0}, scan_errors{0}, visited{0};
      std::vector<std::thread> workers;
      const uint64_t iterations = std::max(point_ops, scan_ops);
      for (int t = 0; t < threads; ++t) {
        workers.emplace_back([&, t] {
          const uint64_t lookup_count = hot_keys != 0 ? hot_keys : count;
          for (uint64_t j = t; j < iterations; j += threads) {
            if (j < point_ops) {
              const uint64_t i = Mix(j) % lookup_count;
              std::string value;
              const std::string k =
                  Key(i, kvpack, native_kvpack, sequential, desc);
              const Status s = db->Get(ReadOptions(), handles[1], k, &value);
              if (!s.ok() || value != Value(i, sequential)) ++point_errors;
            }
            if (j < scan_ops) {
              const uint64_t i = Mix(j + point_ops) % count;
              const std::string lo =
                  Key(i, kvpack, native_kvpack, sequential, desc);
              ReadOptions ro;
              const Slice lower(lo);
              ro.iterate_lower_bound = &lower;
              ro.total_order_seek = scan_total_order;
              std::unique_ptr<Iterator> it(db->NewIterator(ro, handles[1]));
              it->Seek(lower);
              uint64_t rows = 0;
              while (it->Valid() && rows < scan_rows) {
                ++rows;
                it->Next();
              }
              if (!it->status().ok()) ++scan_errors;
              visited += rows;
            }
          }
        });
      }
      for (auto& worker : workers) worker.join();
      *out_point_errors = point_errors.load();
      *out_scan_errors = scan_errors.load();
      *out_visited = visited.load();
    };
    if (warmup != 0) {
      uint64_t warmup_point_errors = 0, warmup_scan_errors = 0,
               warmup_rows = 0;
      run_mixed(warmup, warmup, &warmup_point_errors, &warmup_scan_errors,
                &warmup_rows);
      std::cout << "warmup_point_ops=" << warmup
                << " warmup_scan_ops=" << warmup
                << " warmup_point_errors=" << warmup_point_errors
                << " warmup_scan_errors=" << warmup_scan_errors
                << " warmup_scan_rows=" << warmup_rows << std::endl;
      if (warmup_point_errors || warmup_scan_errors) return 3;
    }
    uint64_t point_errors = 0, scan_errors = 0, visited = 0;
    begin = Clock::now();
    run_mixed(reads, seek_count, &point_errors, &scan_errors, &visited);
    Report("mixed", reads + seek_count, Seconds(begin));
    std::cout << "mixed_point_ops=" << reads << " mixed_scan_ops=" << seek_count
              << " mixed_point_errors=" << point_errors
              << " mixed_scan_errors=" << scan_errors
              << " mixed_scan_rows=" << visited << std::endl;
    if (point_errors || scan_errors) return 3;
  } else if (mode == "range") {
    const uint64_t warmups = std::stoull(arg("range_warmup", "0"));
    const uint64_t repetitions = std::stoull(arg("range_repeats", "1"));
    if (repetitions == 0) return 2;
    begin = Clock::now();
    uint64_t visited = 0, bytes = 0;
    std::unique_ptr<Iterator> it(db->NewIterator(ReadOptions(), handles[1]));
    for (uint64_t pass = 0; pass < warmups + repetitions; ++pass) {
      if (pass == warmups) {
        begin = Clock::now();
        visited = 0;
        bytes = 0;
      }
      uint64_t in_pass = 0;
      for (it->SeekToFirst(); it->Valid(); it->Next()) {
        ++in_pass;
        ++visited;
        bytes += it->key().size() + it->value().size();
      }
      Check(it->status());
      if (in_pass != count) return 3;
    }
    Check(it->status());
    Report("range_scan", visited, Seconds(begin));
    std::cout << "range_keys=" << visited << " range_bytes=" << bytes
              << std::endl;
    if (visited != count * repetitions) return 3;
  } else if (mode == "range_delete") {
    const uint64_t n = std::stoull(arg("range_ops", "4096"));
    if (n == 0 || n >= count) return 2;
    std::vector<std::string> boundaries;
    for (uint64_t i = 0; i <= n; ++i)
      boundaries.push_back(
          Key(i * (count - 1) / n, kvpack, native_kvpack, sequential, desc));
    std::sort(boundaries.begin(), boundaries.end(),
              [&](const auto& a, const auto& b) {
                return options.comparator->Compare(a, b) < 0;
              });
    WriteOptions wo;
    wo.disableWAL = disable_wal;
    begin = Clock::now();
    for (uint64_t i = 0; i < n; ++i)
      Check(db->DeleteRange(wo, handles[1], boundaries[i], boundaries[i + 1]));
    Report("delete_range", n, Seconds(begin));
    const auto end_to_end = begin;
    FlushOptions fo;
    fo.wait = true;
    Check(db->Flush(fo, handles[1]));
    Check(static_cast<DBImpl*>(db.get())->WaitForCompact(true));
    Report("delete_range_flush_drain", n, Seconds(end_to_end));
  } else {
    std::cerr << "unknown mode\n";
    return 2;
  }
  if (maintenance_stats) {
    for (const auto& metric : std::vector<std::pair<Histograms, const char*>>{
             {FLUSH_TIME, "flush"},
             {COMPACTION_TIME, "compaction"},
             {COMPACTION_CPU_TIME, "compaction_cpu"}}) {
      HistogramData data;
      options.statistics->histogramData(metric.first, &data);
      std::cout << "maintenance=" << metric.second << " samples=" << data.count
                << " sum_micros=" << data.sum << std::endl;
    }
    std::cout << "flush_write_bytes="
              << options.statistics->getTickerCount(FLUSH_WRITE_BYTES)
              << " compact_read_bytes="
              << options.statistics->getTickerCount(COMPACT_READ_BYTES)
              << " compact_write_bytes="
              << options.statistics->getTickerCount(COMPACT_WRITE_BYTES)
              << std::endl;
  }
  // rocksdb.stats only prints the last collected cache snapshot, which can
  // predate warmup. Read live counters and request a fresh entry collection
  // after all timed phases so cache diagnostics do not affect throughput.
  uint64_t cache_capacity = 0, cache_usage = 0, cache_pinned = 0;
  if (!db->GetIntProperty(handles[1], DB::Properties::kBlockCacheCapacity,
                          &cache_capacity) ||
      !db->GetIntProperty(handles[1], DB::Properties::kBlockCacheUsage,
                          &cache_usage) ||
      !db->GetIntProperty(handles[1], DB::Properties::kBlockCachePinnedUsage,
                          &cache_pinned)) {
    std::cerr << "missing live block cache properties" << std::endl;
    return 4;
  }
  std::cout << "block_cache_capacity_bytes=" << cache_capacity
            << " block_cache_usage_bytes=" << cache_usage
            << " block_cache_pinned_bytes=" << cache_pinned << std::endl;
  std::string statistics;
  if (db->GetProperty(handles[1], DB::Properties::kBlockCacheEntryStats,
                      &statistics)) {
    std::cout << statistics << std::endl;
  }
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
  if (!ValidateBloomProperties(properties)) {
    close_db();
    return 4;
  }
  uint64_t metadata = 0;
  db->GetIntProperty(handles[1], "rocksdb.estimate-table-readers-mem",
                     &metadata);
  std::cout << "table_readers_bytes=" << metadata << std::endl;
#ifndef NDEBUG
  std::cout << "comparator_point_hits=" << comparator_hits.load()
            << " comparator_index_builds=" << comparator_builds.load()
            << " level_route_hits=" << level_route_hits.load()
            << " l0_filter_skips=" << l0_filter_skips.load()
            << " l0_filter_probes=" << l0_filter_probes.load()
            << std::endl;
  SyncPoint::GetInstance()->DisableProcessing();
  SyncPoint::GetInstance()->ClearAllCallBacks();
#endif
  close_db();
}

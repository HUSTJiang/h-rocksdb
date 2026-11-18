// Copyright (c) 2026. Licensed under Apache 2.0 / GPLv2.
// Reproducible cudesc-shaped point/scan benchmark. Every read checks its
// result. Keys use the 24-byte wire layout, not a test-only offset model.
#include <atomic>
#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <functional>
#include <iomanip>
#include <iostream>
#include <map>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "db/db_impl/db_impl.h"
#include "rocksdb/cache.h"
#include "rocksdb/db.h"
#include "rocksdb/filter_policy.h"
#include "rocksdb/options.h"
#include "rocksdb/slice_transform.h"
#include "rocksdb/statistics.h"
#include "rocksdb/table.h"

using namespace ROCKSDB_NAMESPACE;
namespace {
using Clock = std::chrono::steady_clock;

constexpr uint32_t kCluster = 1;
constexpr uint32_t kTablespace = 7;
constexpr uint32_t kDatabase = 9;
constexpr uint32_t kRelation = 11;
constexpr size_t kColumnPrefix = 20;
constexpr size_t kRelationPrefix = 16;

double Seconds(Clock::time_point begin) {
  return std::chrono::duration<double>(Clock::now() - begin).count();
}

void Check(const Status& s) {
  if (!s.ok()) {
    std::cerr << s.ToString() << '\n';
    std::exit(2);
  }
}

void Put32(std::string* out, uint32_t value) {
  for (int shift = 24; shift >= 0; shift -= 8) {
    out->push_back(static_cast<char>(value >> shift));
  }
}

std::string Key(uint32_t column, uint32_t cu, uint32_t relation = kRelation) {
  std::string key;
  key.reserve(24);
  for (uint32_t field :
       {kCluster, kTablespace, kDatabase, relation, column, cu}) {
    Put32(&key, field);
  }
  return key;
}

uint64_t Mix(uint64_t x);

std::string Value(uint32_t column, uint32_t cu, unsigned bytes) {
  std::string value(bytes < 8 ? 8 : bytes, 'v');
  for (unsigned i = 0; i < 4; ++i) {
    value[i] = static_cast<char>(column >> (24 - 8 * i));
    value[4 + i] = static_cast<char>(cu >> (24 - 8 * i));
  }
  const uint64_t seed = Mix((uint64_t{column} << 32) | cu);
  for (size_t i = 8; i < value.size(); ++i) {
    value[i] = static_cast<char>(Mix(seed + i * 0x9e3779b97f4a7c15ULL));
  }
  return value;
}

uint64_t Mix(uint64_t x) {
  x += 0x9e3779b97f4a7c15ULL;
  x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9ULL;
  x = (x ^ (x >> 27)) * 0x94d049bb133111ebULL;
  return x ^ (x >> 31);
}

bool Validate(const Slice& key, const Slice& value, unsigned value_bytes) {
  if (key.size() != 24 || value.size() != value_bytes) {
    return false;
  }
  for (unsigned i = 0; i < 4; ++i) {
    if (value[i] != key[16 + i] || value[4 + i] != key[20 + i]) {
      return false;
    }
  }
  return true;
}

Options MakeOptions(bool accelerate, bool bloom, bool l0_route,
                    bool level_route, bool partitioner, bool cache_metadata,
                    bool cu_fence, bool file_route, bool block_route,
                    size_t write_buffer_mb, size_t target_mb, size_t cache_mb,
                    unsigned block_restart_interval, bool point_hash,
                    bool whole_key_filter, bool auto_compaction,
                    bool hyperclock_cache, bool force_lru,
                    int cache_shard_bits) {
  Options options;
  options.create_if_missing = true;
  options.create_missing_column_families = true;
  options.comparator = BytewiseComparator();
  options.enable_cudesc_cf_acceleration = accelerate;
  options.enable_cudesc_cf_bloom_filter = bloom;
  options.enable_cudesc_cf_column_partitioner = partitioner;
  options.enable_cudesc_cf_cu_fence = cu_fence;
  options.enable_cudesc_cf_cu_file_route = file_route;
  options.enable_cudesc_cf_cu_block_route = block_route;
  options.cudesc_cf_cache_index_and_filter_blocks = cache_metadata;
  options.enable_index_cudesc_l0_interval_route = l0_route;
  options.enable_index_cudesc_level_route = level_route;
  options.enable_cudesc_cf_data_block_point_hash = point_hash;
  options.disable_auto_compactions = !auto_compaction;
  options.write_buffer_size = write_buffer_mb << 20;
  options.target_file_size_base = target_mb << 20;
  options.max_write_buffer_number = 2;
  options.compression = kLZ4HCCompression;
  options.bottommost_compression = kLZ4HCCompression;
  BlockBasedTableOptions table;
  table.block_size = 4096;
  if (cache_mb != 0) {
    if (hyperclock_cache) {
      table.block_cache =
          HyperClockCacheOptions(cache_mb << 20, table.block_size,
                                 cache_shard_bits, false)
              .MakeSharedCache();
    } else if (force_lru) {
      // The GaussDB NewLRUCache(capacity, 8) shim selects HCC. Use the options
      // form when a run intentionally needs an LRU control.
      LRUCacheOptions cache_options;
      cache_options.capacity = cache_mb << 20;
      cache_options.num_shard_bits = cache_shard_bits;
      table.block_cache = NewLRUCache(cache_options);
    } else {
      table.block_cache = NewLRUCache(cache_mb << 20, cache_shard_bits);
    }
  }
  table.block_restart_interval = block_restart_interval;
  table.index_block_restart_interval = 1;
  table.index_type = BlockBasedTableOptions::kBinarySearch;
  table.data_block_index_type = BlockBasedTableOptions::kDataBlockBinarySearch;
  table.format_version = 5;
  table.metadata_block_size = 16384;
  table.checksum = kXXH3;
  table.whole_key_filtering = whole_key_filter;
  table.filter_policy.reset(NewBloomFilterPolicy(10, false));
  options.table_factory.reset(NewBlockBasedTableFactory(table));
  return options;
}

struct Config {
  std::string db = "/tmp/cudesc-bench";
  std::string mode = "read";
  uint32_t columns = 64;
  uint32_t cus = 20000;
  unsigned value_bytes = 128;
  uint64_t flush_rows = 250000;
  uint64_t reads = 2000000;
  uint64_t scans = 64;
  unsigned threads = 8;
  unsigned scan_rows = 16;
  bool bloom = false;
  bool accelerate = true;
  bool whole_key_filter = false;
  bool l0_route = false;
  bool level_route = false;
  bool partitioner = false;
  bool cache_metadata = false;
  bool cu_fence = false;
  bool file_route = false;
  bool block_route = false;
  bool point_hash = false;
  bool column_major = false;
  bool skewed = false;
  bool compact = false;
  bool verify = true;
  bool auto_compaction = false;
  bool prefill = false;
  bool latest_value_cache = false;
  bool hyperclock_cache = false;
  bool force_lru = false;
  uint64_t warmup = 0;
  uint64_t hot_keys = 0;
  unsigned block_restart_interval = 16;
  size_t write_buffer_mb = 64;
  size_t target_mb = 64;
  size_t cache_mb = 4096;
  int cache_shard_bits = -1;
  size_t latest_cache_mb = 256;
};

void ApplyLatestValueCache(Options* options, const Config& c) {
  options->enable_cudesc_cf_latest_value_cache = c.latest_value_cache;
  options->cudesc_cf_latest_value_cache_bytes = c.latest_cache_mb << 20;
}

void Prepare(const Config& c) {
  Options options =
      MakeOptions(c.accelerate, c.bloom, c.l0_route, c.level_route,
                  c.partitioner, c.cache_metadata, c.cu_fence, c.file_route,
                  c.block_route, c.write_buffer_mb, c.target_mb, c.cache_mb,
                  c.block_restart_interval, c.point_hash,
                  c.whole_key_filter, c.auto_compaction,
                  c.hyperclock_cache, c.force_lru, c.cache_shard_bits);
  ApplyLatestValueCache(&options, c);
  std::vector<ColumnFamilyDescriptor> families;
  families.emplace_back("default", ColumnFamilyOptions(options));
  families.emplace_back("cudesc", ColumnFamilyOptions(options));
  std::vector<ColumnFamilyHandle*> handles;
  DB* raw = nullptr;
  Check(DB::Open(options, c.db, families, &handles, &raw));
  std::unique_ptr<DB> db(raw);

  WriteOptions write;
  write.disableWAL = true;
  auto begin = Clock::now();
  uint64_t written = 0, flushed = 0;
  const uint64_t total = uint64_t{c.columns} * c.cus;
  const auto put = [&](uint32_t column, uint32_t cu) {
    Check(db->Put(write, handles[1], Key(column, cu),
                  Value(column, cu, c.value_bytes)));
    ++written;
    if (c.flush_rows != 0 && written % c.flush_rows == 0) {
      FlushOptions flush;
      flush.wait = true;
      Check(db->Flush(flush, handles[1]));
      ++flushed;
    }
  };
  if (c.skewed) {
    // Same key domain and flush size as the banded layout, but each column
    // uses a different CU band order. Every (column, CU) is written exactly
    // once, while a file's per-column CU range stays narrow and its file-wide
    // [min_cu, max_cu] spans nearly the whole domain. This is the shape that
    // only an exact per-column fence can prune.
    if (c.columns == 0 || c.flush_rows % c.columns != 0) {
      std::cerr << "skewed prepare needs flush_rows divisible by columns\n";
      std::exit(2);
    }
    const uint32_t band_cus =
        static_cast<uint32_t>(c.flush_rows / c.columns);
    if (band_cus == 0 || c.cus % band_cus != 0) {
      std::cerr << "skewed prepare needs cus divisible by band size\n";
      std::exit(2);
    }
    const uint32_t num_bands = c.cus / band_cus;
    for (uint32_t band_index = 0; band_index < num_bands; ++band_index) {
      for (uint32_t column = 1; column <= c.columns; ++column) {
        const uint32_t shift = static_cast<uint32_t>(
            Mix(uint64_t{column} * 0x9e3779b97f4a7c15ULL) % num_bands);
        const uint32_t band = (band_index + shift) % num_bands;
        const uint32_t begin = band * band_cus;
        for (uint32_t cu = begin; cu < begin + band_cus; ++cu) {
          put(column, cu);
        }
      }
    }
  } else if (c.column_major) {
    for (uint32_t column = 1; column <= c.columns; ++column) {
      for (uint32_t cu = 0; cu < c.cus; ++cu) put(column, cu);
    }
  } else {
    for (uint32_t cu = 0; cu < c.cus; ++cu) {
      for (uint32_t column = 1; column <= c.columns; ++column) {
        put(column, cu);
      }
    }
  }
  {
    FlushOptions flush;
    flush.wait = true;
    Check(db->Flush(flush, handles[1]));
    ++flushed;
  }
  std::cout << "prepare_rows=" << total << " prepare_flushes=" << flushed
            << " prepare_seconds=" << Seconds(begin) << std::endl;
  if (c.auto_compaction) {
    begin = Clock::now();
    Check(static_cast<DBImpl*>(db.get())->WaitForCompact(true));
    std::cout << "auto_compaction_wait_seconds=" << Seconds(begin)
              << std::endl;
    uint64_t pending = 0, running = 0, flushing = 0;
    if (!db->GetIntProperty(handles[1], "rocksdb.compaction-pending",
                            &pending) ||
        !db->GetIntProperty(handles[1], "rocksdb.num-running-compactions",
                            &running) ||
        !db->GetIntProperty(handles[1], "rocksdb.num-running-flushes",
                            &flushing) ||
        pending != 0 || running != 0 || flushing != 0) {
      std::cerr << "background compaction did not drain: pending=" << pending
                << " running=" << running << " flushing=" << flushing
                << std::endl;
      std::exit(4);
    }
  }
  if (c.compact) {
    begin = Clock::now();
    Check(
        db->CompactRange(CompactRangeOptions(), handles[1], nullptr, nullptr));
    std::cout << "compact_seconds=" << Seconds(begin) << std::endl;
  }
  for (int level = 0; level < 6; ++level) {
    std::string count;
    if (db->GetProperty(handles[1],
                        "rocksdb.num-files-at-level" + std::to_string(level),
                        &count)) {
      std::cout << "level" << level << "_files=" << count << std::endl;
    }
  }
  TablePropertiesCollection properties;
  Check(db->GetPropertiesOfAllTables(handles[1], &properties));
  uint64_t filter_bytes = 0, filter_entries = 0, tables = 0;
  uint64_t entries = 0, raw_keys = 0, raw_values = 0, data_bytes = 0;
  for (const auto& table : properties) {
    const auto& p = *table.second;
    ++tables;
    filter_bytes += p.filter_size;
    filter_entries += p.num_filter_entries;
    entries += p.num_entries;
    raw_keys += p.raw_key_size;
    raw_values += p.raw_value_size;
    data_bytes += p.data_size;
  }
  std::cout << "tables=" << tables << " table_entries=" << entries
            << " raw_key_bytes=" << raw_keys
            << " raw_value_bytes=" << raw_values
            << " data_block_bytes=" << data_bytes
            << " filter_bytes=" << filter_bytes
            << " filter_entries=" << filter_entries << std::endl;
  for (auto* handle : handles) Check(db->DestroyColumnFamilyHandle(handle));
  Check(db->Close());
}

void RunReads(const Config& c) {
  Options options =
      MakeOptions(c.accelerate, c.bloom, c.l0_route, c.level_route,
                  c.partitioner, c.cache_metadata, c.cu_fence, c.file_route,
                  c.block_route, c.write_buffer_mb, c.target_mb, c.cache_mb,
                  c.block_restart_interval, c.point_hash,
                  c.whole_key_filter, c.auto_compaction,
                  c.hyperclock_cache, c.force_lru, c.cache_shard_bits);
  ApplyLatestValueCache(&options, c);
  options.create_if_missing = false;
  options.create_missing_column_families = false;
  options.statistics = CreateDBStatistics();
  std::vector<ColumnFamilyDescriptor> families;
  families.emplace_back("default", ColumnFamilyOptions(options));
  families.emplace_back("cudesc", ColumnFamilyOptions(options));
  std::vector<ColumnFamilyHandle*> handles;
  DB* raw = nullptr;
  Check(DB::Open(options, c.db, families, &handles, &raw));
  std::unique_ptr<DB> db(raw);
  {
    auto* impl = static_cast<DBImpl*>(db->GetRootDB());
    auto* cfd = static_cast<ColumnFamilyHandleImpl*>(handles[1])->cfd();
    auto* view = cfd->GetReferencedSuperVersion(impl);
    const auto& route = view->current->storage_info()->CudescCuRoute();
    size_t entries = 0, tree_bytes = 0, packed_bytes = 0, columns = 0;
    for (const auto& level : route.levels) {
      entries += level.entries.size();
      columns += level.columns.size();
      tree_bytes += level.max_tree.capacity() * sizeof(uint32_t);
      packed_bytes += (level.min_cus.capacity() + level.max_cus.capacity()) *
                      sizeof(uint32_t);
    }
    std::cout << "route_metadata entries=" << entries << " columns=" << columns
              << " max_tree_bytes=" << tree_bytes
              << " packed_bounds_bytes=" << packed_bytes << std::endl;
    impl->ReturnAndCleanupSuperVersion(cfd, view);
  }
  const auto finish = [&] {
    for (auto* handle : handles) Check(db->DestroyColumnFamilyHandle(handle));
    Check(db->Close());
  };

  if (c.prefill) {
    const auto prefill_begin = Clock::now();
    std::unique_ptr<Iterator> prefill_it(
        db->NewIterator(ReadOptions(), handles[1]));
    uint64_t prefill_keys = 0;
    for (prefill_it->SeekToFirst(); prefill_it->Valid(); prefill_it->Next()) {
      ++prefill_keys;
    }
    Check(prefill_it->status());
    const double prefill_seconds = Seconds(prefill_begin);
    std::cout << std::setprecision(10) << "phase=prefill operations="
              << prefill_keys << " seconds=" << prefill_seconds
              << " ops_per_sec=" << prefill_keys / prefill_seconds
              << " keys=" << prefill_keys << std::endl;
  }

  std::atomic<uint64_t> errors{0};
  const auto run_phase =
      [&](const char* name, uint64_t operations,
          const std::function<void(uint64_t, uint64_t*)>& body) {
        std::vector<std::thread> workers;
        std::vector<std::vector<uint64_t>> latency_ns(c.threads);
        std::atomic<uint64_t> rows{0};
        auto begin = Clock::now();
        for (unsigned t = 0; t < c.threads; ++t) {
          workers.emplace_back([&, t] {
            uint64_t local_rows = 0;
            for (uint64_t j = t; j < operations; j += c.threads) {
              // Keep enough observations for scan P99 even in small phases.
              const bool sample = operations <= 8192 ||
                                  (j / c.threads) % 64 == 0;
              const auto op_begin = sample ? Clock::now() : Clock::time_point{};
              body(j, &local_rows);
              if (sample) {
                latency_ns[t].push_back(
                    std::chrono::duration_cast<std::chrono::nanoseconds>(
                        Clock::now() - op_begin).count());
              }
            }
            rows.fetch_add(local_rows, std::memory_order_relaxed);
          });
        }
        for (auto& worker : workers) worker.join();
        const double seconds = Seconds(begin);
        std::vector<uint64_t> latencies;
        for (const auto& samples : latency_ns) {
          latencies.insert(latencies.end(), samples.begin(), samples.end());
        }
        std::sort(latencies.begin(), latencies.end());
        const double p99_us = latencies.empty() ? 0.0 :
            latencies[(latencies.size() * 99 - 1) / 100] / 1000.0;
        std::cout << std::setprecision(10) << "phase=" << name
                  << " operations=" << operations << " seconds=" << seconds
                  << " ops_per_sec=" << operations / seconds
                  << " rows=" << rows.load() << " errors=" << errors.load()
                  << " latency_samples=" << latencies.size()
                  << " p99_us=" << p99_us
                  << std::endl;
      };

  if (c.mode == "read" || c.mode == "all") {
    const auto point_body = [&](uint64_t j, uint64_t*) {
      const uint64_t logical = c.hot_keys ? j % c.hot_keys : j;
      const uint64_t h = Mix(logical);
      const uint32_t column = 1 + h % c.columns;
      const uint32_t cu = (h / c.columns) % c.cus;
      const std::string key = Key(column, cu);
      std::string value;
      const Status s = db->Get(ReadOptions(), handles[1], key, &value);
      if (!s.ok() || (c.verify && !Validate(key, value, c.value_bytes))) {
        errors.fetch_add(1, std::memory_order_relaxed);
      }
    };
    if (c.warmup != 0) {
      run_phase("warmup_point", c.warmup, point_body);
    }
    run_phase("point_hit", c.reads, point_body);
    run_phase("point_miss", c.reads / 2, [&](uint64_t j, uint64_t*) {
      const uint64_t h = Mix(j);
      const uint32_t column = 1 + h % c.columns;
      const uint32_t cu = c.cus + 1 + (h / c.columns) % 1024;
      std::string value;
      if (!db->Get(ReadOptions(), handles[1], Key(column, cu), &value)
               .IsNotFound()) {
        errors.fetch_add(1, std::memory_order_relaxed);
      }
    });
  }

  if (c.mode == "column_scan" || c.mode == "all") {
    run_phase("column_scan", c.scans, [&](uint64_t j, uint64_t* rows) {
      const uint32_t column = 1 + (Mix(j) % c.columns);
      const std::string lower = Key(column, 0).substr(0, kColumnPrefix);
      const std::string upper = Key(column + 1, 0).substr(0, kColumnPrefix);
      const Slice lower_slice(lower), upper_slice(upper);
      ReadOptions read;
      read.iterate_lower_bound = &lower_slice;
      read.iterate_upper_bound = &upper_slice;
      std::unique_ptr<Iterator> it(db->NewIterator(read, handles[1]));
      for (it->Seek(lower_slice); it->Valid(); it->Next()) {
        ++*rows;
        if (c.verify && !Validate(it->key(), it->value(), c.value_bytes)) {
          errors.fetch_add(1, std::memory_order_relaxed);
          break;
        }
      }
      if (!it->status().ok() || *rows % c.cus != 0) {
        errors.fetch_add(1, std::memory_order_relaxed);
      }
    });
  }

  if (c.mode == "bounded_scan" || c.mode == "all") {
    const auto scan_body = [&](uint64_t j, uint64_t* rows) {
      const uint64_t logical = c.hot_keys ? j % c.hot_keys : j;
      const uint64_t h = Mix(logical);
      const uint32_t column = 1 + h % c.columns;
      const uint32_t start =
          static_cast<uint32_t>((h / c.columns) % (c.cus - c.scan_rows));
      const std::string lower = Key(column, start);
      const std::string upper = Key(column, start + c.scan_rows);
      const Slice lower_slice(lower), upper_slice(upper);
      ReadOptions read;
      read.iterate_lower_bound = &lower_slice;
      read.iterate_upper_bound = &upper_slice;
      std::unique_ptr<Iterator> it(db->NewIterator(read, handles[1]));
      it->Seek(lower_slice);
      for (unsigned i = 0; i < c.scan_rows && it->Valid(); ++i, it->Next()) {
        ++*rows;
        if (c.verify && !Validate(it->key(), it->value(), c.value_bytes)) {
          errors.fetch_add(1, std::memory_order_relaxed);
          break;
        }
      }
      if (!it->status().ok() || *rows % c.scan_rows != 0) {
        errors.fetch_add(1, std::memory_order_relaxed);
      }
    };
    if (c.warmup != 0) {
      run_phase("warmup_bounded_scan", std::max<uint64_t>(1, c.warmup / 64),
                scan_body);
    }
    run_phase("bounded_scan", c.reads / 64, scan_body);
  }

  if (c.mode == "relation_scan" || c.mode == "all") {
    run_phase("relation_scan", c.scans / 16 + 1, [&](uint64_t, uint64_t* rows) {
      const std::string lower = Key(1, 0).substr(0, kRelationPrefix);
      const std::string upper =
          Key(1, 0, kRelation + 1).substr(0, kRelationPrefix);
      const Slice lower_slice(lower), upper_slice(upper);
      ReadOptions read;
      read.iterate_lower_bound = &lower_slice;
      read.iterate_upper_bound = &upper_slice;
      std::unique_ptr<Iterator> it(db->NewIterator(read, handles[1]));
      for (it->Seek(lower_slice); it->Valid(); it->Next()) {
        ++*rows;
      }
      if (!it->status().ok() || *rows % (uint64_t{c.columns} * c.cus) != 0) {
        errors.fetch_add(1, std::memory_order_relaxed);
      }
    });
  }

  if (c.mode == "prefix_scan" || c.mode == "all") {
    run_phase("prefix_scan", c.scans, [&](uint64_t j, uint64_t* rows) {
      const uint32_t column = 1 + (Mix(j) % c.columns);
      const std::string prefix = Key(column, 0).substr(0, kColumnPrefix);
      const Slice prefix_slice(prefix);
      std::unique_ptr<Iterator> it(db->NewIterator(ReadOptions(), handles[1]));
      for (it->Seek(prefix_slice);
           it->Valid() && it->key().starts_with(prefix_slice); it->Next()) {
        ++*rows;
      }
      if (!it->status().ok() || *rows % c.cus != 0) {
        errors.fetch_add(1, std::memory_order_relaxed);
      }
    });
  }

  if (options.statistics) {
    std::cout << "bloom_useful="
              << options.statistics->getTickerCount(BLOOM_FILTER_USEFUL)
              << " bloom_positive="
              << options.statistics->getTickerCount(BLOOM_FILTER_FULL_POSITIVE)
              << " bloom_prefix_checked="
              << options.statistics->getTickerCount(BLOOM_FILTER_PREFIX_CHECKED)
              << " bloom_prefix_useful="
              << options.statistics->getTickerCount(BLOOM_FILTER_PREFIX_USEFUL)
              << " background_write_bytes="
              << options.statistics->getTickerCount(COMPACT_WRITE_BYTES) +
                     options.statistics->getTickerCount(FLUSH_WRITE_BYTES)
              << std::endl;
  }
  finish();
}
}  // namespace

int main(int argc, char** argv) {
  Config c;
  for (int i = 1; i < argc; ++i) {
    std::string arg(argv[i]);
    const auto eq = arg.find('=');
    if (arg.rfind("--", 0) != 0 || eq == std::string::npos) {
      std::cerr << "expected --name=value\n";
      return 2;
    }
    const std::string name = arg.substr(2, eq - 2);
    const std::string value = arg.substr(eq + 1);
    const auto number = [&]() { return std::stoull(value); };
    if (name == "db") {
      c.db = value;
    } else if (name == "mode") {
      c.mode = value;
    } else if (name == "columns") {
      c.columns = static_cast<uint32_t>(number());
    } else if (name == "cus") {
      c.cus = static_cast<uint32_t>(number());
    } else if (name == "value_bytes") {
      c.value_bytes = static_cast<unsigned>(number());
    } else if (name == "flush_rows") {
      c.flush_rows = number();
    } else if (name == "reads") {
      c.reads = number();
    } else if (name == "scans") {
      c.scans = number();
    } else if (name == "threads") {
      c.threads = static_cast<unsigned>(number());
    } else if (name == "scan_rows") {
      c.scan_rows = static_cast<unsigned>(number());
    } else if (name == "hot_keys") {
      c.hot_keys = number();
    } else if (name == "warmup") {
      c.warmup = number();
    } else if (name == "bloom") {
      c.bloom = number() != 0;
    } else if (name == "accelerate") {
      c.accelerate = number() != 0;
    } else if (name == "whole_key_filter") {
      c.whole_key_filter = number() != 0;
    } else if (name == "auto_compaction") {
      c.auto_compaction = number() != 0;
    } else if (name == "prefill") {
      c.prefill = number() != 0;
    } else if (name == "latest_value_cache") {
      c.latest_value_cache = number() != 0;
    } else if (name == "latest_cache_mb") {
      c.latest_cache_mb = number();
    } else if (name == "hyperclock_cache") {
      c.hyperclock_cache = number() != 0;
    } else if (name == "force_lru") {
      c.force_lru = number() != 0;
    } else if (name == "l0_route") {
      c.l0_route = number() != 0;
    } else if (name == "level_route") {
      c.level_route = number() != 0;
    } else if (name == "partitioner") {
      c.partitioner = number() != 0;
    } else if (name == "cache_metadata") {
      c.cache_metadata = number() != 0;
    } else if (name == "cu_fence") {
      c.cu_fence = number() != 0;
    } else if (name == "file_route") {
      c.file_route = number() != 0;
    } else if (name == "block_route") {
      c.block_route = number() != 0;
    } else if (name == "point_hash") {
      c.point_hash = number() != 0;
    } else if (name == "column_major") {
      c.column_major = number() != 0;
    } else if (name == "skewed") {
      c.skewed = number() != 0;
    } else if (name == "compact") {
      c.compact = number() != 0;
    } else if (name == "verify") {
      c.verify = number() != 0;
    } else if (name == "block_restart_interval") {
      c.block_restart_interval = static_cast<unsigned>(number());
    } else if (name == "write_buffer_mb") {
      c.write_buffer_mb = number();
    } else if (name == "target_mb") {
      c.target_mb = number();
    } else if (name == "cache_mb") {
      c.cache_mb = number();
    } else if (name == "cache_shard_bits") {
      c.cache_shard_bits = static_cast<int>(number());
    } else {
      std::cerr << "unknown argument: " << name << '\n';
      return 2;
    }
  }
  if (c.columns == 0 || c.cus <= c.scan_rows || c.threads == 0) {
    return 2;
  }
  if (c.mode == "prepare") {
    Prepare(c);
  } else {
    RunReads(c);
  }
  return 0;
}

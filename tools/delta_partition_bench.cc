// DELTA_PARTITION_OBSERVABILITY_OR_TEST_ONLY: ad-hoc benchmark helper for
// evaluating Delta L0 partition effectiveness under a Delta-like lifecycle.

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <iostream>
#include <limits>
#include <map>
#include <memory>
#include <random>
#include <string>
#include <thread>
#include <vector>

#include "db/delta_l0.h"
#include "rocksdb/db.h"
#include "rocksdb/options.h"
#include "rocksdb/slice.h"
#include "rocksdb/table.h"
#include "rocksdb/write_batch.h"

namespace ROCKSDB_NAMESPACE {
namespace {

struct BenchOptions {
  std::string db_root = "db_perf_test/delta_partition_bench";
  std::string mode = "default";
  double target_seconds = 6.0;
  uint64_t min_passes = 1;
  uint64_t dbid = 1;
  uint64_t num_tables = 100;
  uint64_t tableid_start = 1;
  uint64_t flush_table_group_size = 1000;
  uint64_t cuids_per_table = 10;
  uint32_t worker_threads = 8;
  uint64_t concurrent_cuid_rounds = 4;
  uint64_t insert_rows_per_cuid = 32;
  uint64_t insert_chunk_rows = 8;
  uint64_t update_merge_rounds = 2;
  uint64_t updates_per_merge = 32;
  uint64_t update_chunk_ops = 8;
  uint64_t user_scans_per_insert_chunk = 1;
  uint64_t user_scans_per_update_chunk = 2;
  uint64_t range_scan_len = 8;
  uint64_t merge_delete_batch_ops = 1024;
  uint64_t value_size = 128;
  uint64_t seed = 7;
  bool random_update_rows = true;
  bool random_update_merge_table_order = true;
  bool disable_wal = true;

  size_t write_buffer_size = 2 << 20;
  uint64_t target_file_size_base = 2 << 20;
  int level0_file_num_compaction_trigger = 8;
  bool disable_auto_compactions = true;
  int max_background_jobs = 2;
  size_t block_size = 16 * 1024;

  uint64_t gdct_log_compact_size = 33554432;
  uint32_t gdct_flush_threshold_records = 15;
  uint64_t gdct_flush_interval_us = 30000000;
  uint64_t gdct_compact_interval_us = 600000000;
  uint32_t gdct_sharding_count = 128;
};

struct MetricCounter {
  uint64_t ops = 0;
  uint64_t rows = 0;
  double seconds = 0;
};

struct BenchStats {
  MetricCounter insert_puts;
  MetricCounter update_puts;
  MetricCounter merge_deletes;
  MetricCounter point_gets;
  MetricCounter user_scans;
  MetricCounter merge_scans;
  uint64_t point_get_hits = 0;
  uint64_t point_get_misses = 0;
  uint64_t insert_merge_count = 0;
  uint64_t update_merge_count = 0;
  uint64_t completed_passes = 0;
  uint64_t processed_cuids = 0;
};

struct BenchResult {
  std::string mode;
  std::string db_path;
  BenchStats stats;
  double total_seconds = 0;
};

void AppendBigEndian64(std::string* dst, uint64_t value) {
  for (int shift = 56; shift >= 0; shift -= 8) {
    dst->push_back(static_cast<char>((value >> shift) & 0xff));
  }
}

void AppendBigEndian32(std::string* dst, uint32_t value) {
  for (int shift = 24; shift >= 0; shift -= 8) {
    dst->push_back(static_cast<char>((value >> shift) & 0xff));
  }
}

std::string DeltaKey(uint64_t dbid, uint64_t tableid, uint64_t cuid,
                     uint64_t rowid, uint64_t event_seq = 1) {
  std::string key;
  key.reserve(kDeltaBinaryKeySize);
  AppendBigEndian32(&key, static_cast<uint32_t>(dbid));
  AppendBigEndian32(&key, static_cast<uint32_t>(tableid));
  AppendBigEndian64(&key, cuid);
  AppendBigEndian32(&key, static_cast<uint32_t>(rowid));
  AppendBigEndian64(&key, event_seq);
  return key;
}

std::string DeltaCuidLowerBound(uint64_t dbid, uint64_t tableid,
                                uint64_t cuid) {
  return DeltaKey(dbid, tableid, cuid, 0, 0);
}

std::string DeltaCuidUpperBound(uint64_t dbid, uint64_t tableid,
                                uint64_t cuid) {
  return DeltaKey(dbid, tableid, cuid + 1, 0, 0);
}

uint64_t CuidForTable(const BenchOptions& bench_options, uint64_t tableid,
                      uint64_t local_cuid_index) {
  const uint64_t table_offset = tableid - bench_options.tableid_start;
  return table_offset * bench_options.cuids_per_table + local_cuid_index + 1;
}

uint64_t TotalConfiguredCuids(const BenchOptions& bench_options) {
  return bench_options.num_tables * bench_options.cuids_per_table;
}

void RequireOk(const Status& status, const std::string& step) {
  if (!status.ok()) {
    std::cerr << "step=" << step << " status=" << status.ToString() << "\n";
    std::exit(1);
  }
}

bool ParseBool(const std::string& value) {
  return value == "1" || value == "true" || value == "TRUE" || value == "yes" ||
         value == "on";
}

BenchOptions ParseArgs(int argc, char** argv) {
  BenchOptions options;
  for (int i = 1; i < argc; ++i) {
    std::string arg = argv[i];
    const auto pos = arg.find('=');
    if (pos == std::string::npos || arg.rfind("--", 0) != 0) {
      continue;
    }
    const std::string key = arg.substr(2, pos - 2);
    const std::string value = arg.substr(pos + 1);
    if (key == "db_root") {
      options.db_root = value;
    } else if (key == "mode") {
      options.mode = value;
    } else if (key == "dbid") {
      options.dbid = std::stoull(value);
    } else if (key == "target_seconds") {
      options.target_seconds = std::stod(value);
    } else if (key == "min_passes") {
      options.min_passes = std::stoull(value);
    } else if (key == "num_tables") {
      options.num_tables = std::stoull(value);
    } else if (key == "tableid_start") {
      options.tableid_start = std::stoull(value);
    } else if (key == "flush_table_group_size") {
      options.flush_table_group_size = std::stoull(value);
    } else if (key == "cuids_per_table") {
      options.cuids_per_table = std::stoull(value);
    } else if (key == "worker_threads") {
      options.worker_threads = static_cast<uint32_t>(std::stoul(value));
    } else if (key == "concurrent_cuid_rounds") {
      options.concurrent_cuid_rounds = std::stoull(value);
    } else if (key == "insert_rows_per_cuid") {
      options.insert_rows_per_cuid = std::stoull(value);
    } else if (key == "insert_chunk_rows") {
      options.insert_chunk_rows = std::stoull(value);
    } else if (key == "update_merge_rounds") {
      options.update_merge_rounds = std::stoull(value);
    } else if (key == "updates_per_merge") {
      options.updates_per_merge = std::stoull(value);
    } else if (key == "update_chunk_ops") {
      options.update_chunk_ops = std::stoull(value);
    } else if (key == "user_scans_per_insert_chunk") {
      options.user_scans_per_insert_chunk = std::stoull(value);
    } else if (key == "user_scans_per_update_chunk") {
      options.user_scans_per_update_chunk = std::stoull(value);
    } else if (key == "range_scan_len") {
      options.range_scan_len = std::stoull(value);
    } else if (key == "merge_delete_batch_ops") {
      options.merge_delete_batch_ops = std::stoull(value);
    } else if (key == "value_size") {
      options.value_size = std::stoull(value);
    } else if (key == "seed") {
      options.seed = std::stoull(value);
    } else if (key == "random_update_rows") {
      options.random_update_rows = ParseBool(value);
    } else if (key == "random_update_merge_table_order") {
      options.random_update_merge_table_order = ParseBool(value);
    } else if (key == "disable_wal") {
      options.disable_wal = ParseBool(value);
    } else if (key == "write_buffer_size") {
      options.write_buffer_size = static_cast<size_t>(std::stoull(value));
    } else if (key == "target_file_size_base") {
      options.target_file_size_base = std::stoull(value);
    } else if (key == "level0_file_num_compaction_trigger") {
      options.level0_file_num_compaction_trigger = std::stoi(value);
    } else if (key == "disable_auto_compactions") {
      options.disable_auto_compactions = ParseBool(value);
    } else if (key == "max_background_jobs") {
      options.max_background_jobs = std::stoi(value);
    } else if (key == "block_size") {
      options.block_size = static_cast<size_t>(std::stoull(value));
    } else if (key == "gdct_log_compact_size") {
      options.gdct_log_compact_size = std::stoull(value);
    } else if (key == "gdct_flush_threshold_records") {
      options.gdct_flush_threshold_records =
          static_cast<uint32_t>(std::stoul(value));
    } else if (key == "gdct_flush_interval_us") {
      options.gdct_flush_interval_us = std::stoull(value);
    } else if (key == "gdct_compact_interval_us") {
      options.gdct_compact_interval_us = std::stoull(value);
    } else if (key == "gdct_sharding_count") {
      options.gdct_sharding_count = static_cast<uint32_t>(std::stoul(value));
    }
  }
  if (options.mode == "baseline") {
    options.mode = "default";
  }
  if (options.mode != "default" && options.mode != "delta" &&
      options.mode != "compare") {
    std::cerr << "Unsupported --mode=" << options.mode
              << " (expected default, baseline, delta, or compare)\n";
    std::exit(1);
  }
  options.target_seconds = std::max(1.0, options.target_seconds);
  options.min_passes = std::max<uint64_t>(1, options.min_passes);
  options.dbid = std::max<uint64_t>(1, options.dbid);
  options.num_tables = std::max<uint64_t>(1, options.num_tables);
  options.tableid_start = std::max<uint64_t>(1, options.tableid_start);
  options.flush_table_group_size =
      std::max<uint64_t>(1, options.flush_table_group_size);
  options.cuids_per_table = std::max<uint64_t>(1, options.cuids_per_table);
  options.worker_threads = std::max<uint32_t>(1, options.worker_threads);
  options.concurrent_cuid_rounds =
      std::max<uint64_t>(1, options.concurrent_cuid_rounds);
  options.insert_rows_per_cuid =
      std::max<uint64_t>(1, options.insert_rows_per_cuid);
  options.insert_chunk_rows = std::max<uint64_t>(1, options.insert_chunk_rows);
  options.update_merge_rounds =
      std::max<uint64_t>(1, options.update_merge_rounds);
  options.updates_per_merge = std::max<uint64_t>(1, options.updates_per_merge);
  options.update_chunk_ops = std::max<uint64_t>(1, options.update_chunk_ops);
  options.range_scan_len = std::max<uint64_t>(1, options.range_scan_len);
  options.merge_delete_batch_ops =
      std::max<uint64_t>(1, options.merge_delete_batch_ops);
  options.write_buffer_size = std::max<size_t>(1024, options.write_buffer_size);
  options.target_file_size_base =
      std::max<uint64_t>(1024, options.target_file_size_base);
  options.max_background_jobs = std::max(1, options.max_background_jobs);
  options.block_size = std::max<size_t>(1024, options.block_size);
  if (options.dbid > std::numeric_limits<uint32_t>::max()) {
    std::cerr << "--dbid must fit in the 32-bit Delta key field\n";
    std::exit(1);
  }
  if (options.tableid_start > std::numeric_limits<uint32_t>::max() ||
      options.num_tables >
          std::numeric_limits<uint32_t>::max() - options.tableid_start + 1) {
    std::cerr << "--tableid_start + --num_tables must fit in the 32-bit "
                 "Delta key tableid field\n";
    std::exit(1);
  }
  if (options.insert_rows_per_cuid > std::numeric_limits<uint32_t>::max()) {
    std::cerr << "--insert_rows_per_cuid must fit in the 32-bit Delta key "
                 "row_id field\n";
    std::exit(1);
  }
  if (options.cuids_per_table >
      std::numeric_limits<uint64_t>::max() / options.num_tables) {
    std::cerr << "--num_tables * --cuids_per_table overflows the 64-bit "
                 "Delta key cuid field\n";
    std::exit(1);
  }
  return options;
}

Options BuildOptions(const BenchOptions& bench_options) {
  Options options;
  options.create_if_missing = true;
  options.create_missing_column_families = true;
  options.compression = kNoCompression;
  options.write_buffer_size = bench_options.write_buffer_size;
  options.target_file_size_base = bench_options.target_file_size_base;
  options.max_open_files = -1;
  options.level0_file_num_compaction_trigger =
      bench_options.level0_file_num_compaction_trigger;
  options.disable_auto_compactions = bench_options.disable_auto_compactions;
  options.max_background_jobs = bench_options.max_background_jobs;
  options.delta_options.gdct_log_compact_size =
      bench_options.gdct_log_compact_size;
  options.delta_options.gdct_flush_threshold_records =
      bench_options.gdct_flush_threshold_records;
  options.delta_options.gdct_flush_interval_us =
      bench_options.gdct_flush_interval_us;
  options.delta_options.gdct_compact_interval_us =
      bench_options.gdct_compact_interval_us;
  options.delta_options.sharding_count = bench_options.gdct_sharding_count;

  BlockBasedTableOptions table_options;
  table_options.block_size = bench_options.block_size;
  options.table_factory.reset(NewBlockBasedTableFactory(table_options));
  return options;
}

struct DbHolder {
  DB* db = nullptr;
  ColumnFamilyHandle* handle = nullptr;
  std::vector<ColumnFamilyHandle*> handles;

  DbHolder() = default;
  DbHolder(const DbHolder&) = delete;
  DbHolder& operator=(const DbHolder&) = delete;
  DbHolder(DbHolder&& other) noexcept
      : db(other.db), handle(other.handle), handles(std::move(other.handles)) {
    other.db = nullptr;
    other.handle = nullptr;
  }
  DbHolder& operator=(DbHolder&& other) noexcept {
    if (this != &other) {
      db = other.db;
      handle = other.handle;
      handles = std::move(other.handles);
      other.db = nullptr;
      other.handle = nullptr;
    }
    return *this;
  }

  ~DbHolder() {
    if (db == nullptr) {
      return;
    }
    for (ColumnFamilyHandle* cfh : handles) {
      if (cfh != nullptr) {
        RequireOk(db->DestroyColumnFamilyHandle(cfh),
                  "DestroyColumnFamilyHandle");
      }
    }
    delete db;
  }
};

DbHolder OpenDb(const BenchOptions& bench_options, const Options& options,
                const std::string& db_path) {
  DestroyDB(db_path, options);

  DbHolder holder;
  if (bench_options.mode == "delta") {
    std::vector<ColumnFamilyDescriptor> cf_descriptors = {
        ColumnFamilyDescriptor(kDefaultColumnFamilyName,
                               ColumnFamilyOptions(options)),
        ColumnFamilyDescriptor("delta", ColumnFamilyOptions(options))};
    RequireOk(DB::Open(DBOptions(options), db_path, cf_descriptors,
                       &holder.handles, &holder.db),
              "OpenDeltaDb");
    holder.handle = holder.handles[1];
  } else {
    RequireOk(DB::Open(options, db_path, &holder.db), "OpenBaselineDb");
    holder.handle = holder.db->DefaultColumnFamily();
  }
  return holder;
}

double SecondsSince(const std::chrono::steady_clock::time_point& start_time) {
  return std::chrono::duration_cast<std::chrono::duration<double>>(
             std::chrono::steady_clock::now() - start_time)
      .count();
}

double Qps(uint64_t ops, double seconds) {
  return static_cast<double>(ops) / std::max(0.000001, seconds);
}

uint64_t TotalWriteOps(const BenchStats& stats) {
  return stats.insert_puts.ops + stats.update_puts.ops +
         stats.merge_deletes.ops;
}

double TotalWriteSeconds(const BenchStats& stats) {
  return stats.insert_puts.seconds + stats.update_puts.seconds +
         stats.merge_deletes.seconds;
}

uint64_t TotalMeasuredOps(const BenchStats& stats) {
  return TotalWriteOps(stats) + stats.point_gets.ops + stats.user_scans.ops +
         stats.merge_scans.ops;
}

void MergeMetric(MetricCounter* dst, const MetricCounter& src) {
  dst->ops += src.ops;
  dst->rows += src.rows;
  dst->seconds += src.seconds;
}

void MergeStats(BenchStats* dst, const BenchStats& src) {
  MergeMetric(&dst->insert_puts, src.insert_puts);
  MergeMetric(&dst->update_puts, src.update_puts);
  MergeMetric(&dst->merge_deletes, src.merge_deletes);
  MergeMetric(&dst->point_gets, src.point_gets);
  MergeMetric(&dst->user_scans, src.user_scans);
  MergeMetric(&dst->merge_scans, src.merge_scans);
  dst->point_get_hits += src.point_get_hits;
  dst->point_get_misses += src.point_get_misses;
  dst->insert_merge_count += src.insert_merge_count;
  dst->update_merge_count += src.update_merge_count;
  dst->processed_cuids += src.processed_cuids;
}

void AppendMetric(MetricCounter* metric, uint64_t ops, uint64_t rows,
                  double seconds) {
  metric->ops += ops;
  metric->rows += rows;
  metric->seconds += seconds;
}

void WriteAndFlush(DB* db, ColumnFamilyHandle* handle, WriteBatch* batch,
                   FlushOptions* flush_options, MetricCounter* metric,
                   uint64_t op_count, const BenchOptions& bench_options,
                   const std::string& step) {
  if (op_count == 0) {
    return;
  }
  WriteOptions write_options;
  write_options.disableWAL = bench_options.disable_wal;
  const auto start = std::chrono::steady_clock::now();
  RequireOk(db->Write(write_options, batch), step + "_Write");
  RequireOk(db->Flush(*flush_options, handle), step + "_Flush");
  AppendMetric(metric, op_count, op_count, SecondsSince(start));
}

std::string BuildValue(char tag, uint64_t ordinal, uint64_t value_size) {
  std::string value(value_size, tag);
  const std::string suffix = "_" + std::to_string(ordinal);
  if (suffix.size() <= value.size()) {
    value.replace(value.size() - suffix.size(), suffix.size(), suffix);
  }
  return value;
}

void RunUserRangeScans(DB* db, ColumnFamilyHandle* handle,
                       const BenchOptions& bench_options,
                       uint64_t local_cuid_index, uint64_t visible_rows,
                       uint64_t scans_per_chunk, std::mt19937_64* rng,
                       BenchStats* stats) {
  if (visible_rows == 0 || scans_per_chunk == 0) {
    return;
  }
  std::uniform_int_distribution<uint64_t> table_dist(
      bench_options.tableid_start,
      bench_options.tableid_start + bench_options.num_tables - 1);
  const uint64_t clamped_visible_rows =
      std::min<uint64_t>(visible_rows, bench_options.insert_rows_per_cuid);
  const uint64_t max_start =
      clamped_visible_rows > bench_options.range_scan_len
          ? clamped_visible_rows - bench_options.range_scan_len
          : 0;
  std::uniform_int_distribution<uint64_t> start_dist(0, max_start);
  for (uint64_t i = 0; i < scans_per_chunk; ++i) {
    const uint64_t tableid = table_dist(*rng);
    const uint64_t cuid =
        CuidForTable(bench_options, tableid, local_cuid_index);
    const uint64_t start_row = start_dist(*rng);
    const uint64_t end_row =
        std::min<uint64_t>(bench_options.insert_rows_per_cuid,
                           start_row + bench_options.range_scan_len);
    const std::string lower =
        DeltaKey(bench_options.dbid, tableid, cuid, start_row, 0);
    const std::string upper =
        DeltaKey(bench_options.dbid, tableid, cuid, end_row, 0);
    const Slice lower_slice(lower);
    const Slice upper_slice(upper);
    ReadOptions read_options;
    read_options.iterate_lower_bound = &lower_slice;
    read_options.iterate_upper_bound = &upper_slice;
    const auto start = std::chrono::steady_clock::now();
    std::unique_ptr<Iterator> iter(db->NewIterator(read_options, handle));
    uint64_t rows_read = 0;
    for (iter->Seek(lower);
         iter->Valid() && rows_read < bench_options.range_scan_len;
         iter->Next()) {
      ++rows_read;
    }
    if (!iter->status().ok()) {
      RequireOk(iter->status(), "UserRangeScan");
    }
    AppendMetric(&stats->user_scans, 1, rows_read, SecondsSince(start));
  }
}

void RunPointLookup(DB* db, ColumnFamilyHandle* handle,
                    const BenchOptions& bench_options, uint64_t tableid,
                    uint64_t cuid, uint64_t rowid, BenchStats* stats) {
  ReadOptions read_options;
  PinnableSlice value;
  const std::string key = DeltaKey(bench_options.dbid, tableid, cuid, rowid);
  const auto start = std::chrono::steady_clock::now();
  const Status status = db->Get(read_options, handle, key, &value);
  const double seconds = SecondsSince(start);
  if (status.ok()) {
    ++stats->point_get_hits;
  } else if (status.IsNotFound()) {
    ++stats->point_get_misses;
  } else {
    RequireOk(status, "UpdatePointLookup");
  }
  AppendMetric(&stats->point_gets, 1, 0, seconds);
}

std::vector<std::string> CollectVisibleKeysForCuid(
    DB* db, ColumnFamilyHandle* handle, uint64_t tableid, uint64_t cuid,
    const BenchOptions& bench_options, BenchStats* stats) {
  const std::string lower =
      DeltaCuidLowerBound(bench_options.dbid, tableid, cuid);
  const std::string upper =
      DeltaCuidUpperBound(bench_options.dbid, tableid, cuid);
  const Slice lower_slice(lower);
  const Slice upper_slice(upper);
  ReadOptions read_options;
  read_options.iterate_lower_bound = &lower_slice;
  read_options.iterate_upper_bound = &upper_slice;

  const auto start = std::chrono::steady_clock::now();
  std::unique_ptr<Iterator> iter(db->NewIterator(read_options, handle));
  std::vector<std::string> keys;
  for (iter->Seek(lower); iter->Valid(); iter->Next()) {
    keys.emplace_back(iter->key().ToString());
  }
  if (!iter->status().ok()) {
    RequireOk(iter->status(), "MergeScan");
  }
  AppendMetric(&stats->merge_scans, 1, keys.size(), SecondsSince(start));
  return keys;
}

void DeleteKeys(DB* db, ColumnFamilyHandle* handle,
                const std::vector<std::string>& keys,
                const BenchOptions& bench_options, FlushOptions* flush_options,
                BenchStats* stats, const std::string& merge_step) {
  if (keys.empty()) {
    return;
  }
  WriteBatch batch;
  uint64_t op_count = 0;
  const uint64_t batch_limit = bench_options.merge_delete_batch_ops;
  for (const std::string& key : keys) {
    RequireOk(batch.Delete(handle, key), merge_step + "_Delete");
    ++op_count;
    if (op_count >= batch_limit) {
      WriteAndFlush(db, handle, &batch, flush_options, &stats->merge_deletes,
                    op_count, bench_options, merge_step);
      batch.Clear();
      op_count = 0;
    }
  }
  if (op_count > 0) {
    WriteAndFlush(db, handle, &batch, flush_options, &stats->merge_deletes,
                  op_count, bench_options, merge_step);
  }
}

void ExecuteInsertLifecycle(DB* db, ColumnFamilyHandle* handle,
                            const BenchOptions& bench_options, uint64_t tableid,
                            uint64_t local_cuid_index,
                            FlushOptions* flush_options, std::mt19937_64* rng,
                            BenchStats* stats) {
  uint64_t value_ordinal = 1;
  const uint64_t cuid = CuidForTable(bench_options, tableid, local_cuid_index);
  for (uint64_t row_base = 0; row_base < bench_options.insert_rows_per_cuid;
       row_base += bench_options.insert_chunk_rows) {
    const uint64_t row_end =
        std::min<uint64_t>(bench_options.insert_rows_per_cuid,
                           row_base + bench_options.insert_chunk_rows);
    WriteBatch batch;
    uint64_t put_count = 0;
    for (uint64_t rowid = row_base; rowid < row_end; ++rowid) {
      RequireOk(
          batch.Put(handle, DeltaKey(bench_options.dbid, tableid, cuid, rowid),
                    BuildValue('i', value_ordinal++, bench_options.value_size)),
          "InsertPut");
      ++put_count;
    }
    WriteAndFlush(db, handle, &batch, flush_options, &stats->insert_puts,
                  put_count, bench_options, "InsertChunk");
    RunUserRangeScans(db, handle, bench_options, local_cuid_index, row_end,
                      bench_options.user_scans_per_insert_chunk, rng, stats);
  }

  std::vector<std::string> keys = CollectVisibleKeysForCuid(
      db, handle, tableid, cuid, bench_options, stats);
  DeleteKeys(db, handle, keys, bench_options, flush_options, stats,
             "InsertMerge");
  ++stats->insert_merge_count;
}

void ExecuteUpdateLifecycle(DB* db, ColumnFamilyHandle* handle,
                            const BenchOptions& bench_options, uint64_t tableid,
                            uint64_t local_cuid_index,
                            FlushOptions* flush_options, std::mt19937_64* rng,
                            BenchStats* stats) {
  uint64_t value_ordinal = 1;
  const uint64_t cuid = CuidForTable(bench_options, tableid, local_cuid_index);
  std::uniform_int_distribution<uint64_t> row_dist(
      0, bench_options.insert_rows_per_cuid - 1);
  for (uint64_t merge_round = 0;
       merge_round < bench_options.update_merge_rounds; ++merge_round) {
    for (uint64_t update_base = 0;
         update_base < bench_options.updates_per_merge;
         update_base += bench_options.update_chunk_ops) {
      const uint64_t update_end =
          std::min<uint64_t>(bench_options.updates_per_merge,
                             update_base + bench_options.update_chunk_ops);
      WriteBatch batch;
      uint64_t put_count = 0;
      for (uint64_t op_index = update_base; op_index < update_end; ++op_index) {
        const uint64_t rowid =
            bench_options.random_update_rows
                ? row_dist(*rng)
                : op_index % bench_options.insert_rows_per_cuid;
        RunPointLookup(db, handle, bench_options, tableid, cuid, rowid, stats);
        RequireOk(
            batch.Put(
                handle, DeltaKey(bench_options.dbid, tableid, cuid, rowid),
                BuildValue('u', value_ordinal++, bench_options.value_size)),
            "UpdatePut");
        ++put_count;
      }
      WriteAndFlush(db, handle, &batch, flush_options, &stats->update_puts,
                    put_count, bench_options, "UpdateChunk");
      const uint64_t visible_rows =
          bench_options.random_update_rows
              ? bench_options.insert_rows_per_cuid
              : std::min<uint64_t>(bench_options.insert_rows_per_cuid,
                                   update_end);
      RunUserRangeScans(db, handle, bench_options, local_cuid_index,
                        visible_rows, bench_options.user_scans_per_update_chunk,
                        rng, stats);
    }

    std::vector<std::string> keys = CollectVisibleKeysForCuid(
        db, handle, tableid, cuid, bench_options, stats);
    DeleteKeys(db, handle, keys, bench_options, flush_options, stats,
               "UpdateMerge");
    ++stats->update_merge_count;
  }
}

void RunLifecyclePass(DB* db, ColumnFamilyHandle* handle,
                      const BenchOptions& bench_options, uint64_t tableid,
                      uint64_t local_cuid_index, FlushOptions* flush_options,
                      std::mt19937_64* rng, BenchStats* stats) {
  ExecuteInsertLifecycle(db, handle, bench_options, tableid, local_cuid_index,
                         flush_options, rng, stats);
  ExecuteUpdateLifecycle(db, handle, bench_options, tableid, local_cuid_index,
                         flush_options, rng, stats);
  ++stats->processed_cuids;
}

struct LifecycleTask {
  uint64_t local_cuid_index = 0;
  uint64_t tableid = 0;
};

void RunConcurrentCuidRounds(DB* db, ColumnFamilyHandle* handle,
                             const BenchOptions& bench_options,
                             uint64_t first_local_cuid_index,
                             uint64_t round_count, BenchStats* stats) {
  std::vector<LifecycleTask> tasks;
  tasks.reserve(static_cast<size_t>(round_count * bench_options.num_tables));
  for (uint64_t round_offset = 0; round_offset < round_count; ++round_offset) {
    const uint64_t local_cuid_index = first_local_cuid_index + round_offset;
    for (uint64_t table_offset = 0; table_offset < bench_options.num_tables;
         ++table_offset) {
      tasks.push_back(LifecycleTask{
          local_cuid_index, bench_options.tableid_start + table_offset});
    }
  }

  const size_t worker_count =
      std::min<size_t>(bench_options.worker_threads, tasks.size());
  std::vector<BenchStats> worker_stats(worker_count);
  std::vector<std::thread> workers;
  workers.reserve(worker_count);
  for (size_t worker_id = 0; worker_id < worker_count; ++worker_id) {
    workers.emplace_back([&, worker_id]() {
      FlushOptions flush_options;
      flush_options.wait = true;
      std::mt19937_64 rng(bench_options.seed + 104729 * (worker_id + 1) +
                          1000003 * first_local_cuid_index);
      for (size_t task_index = worker_id; task_index < tasks.size();
           task_index += worker_count) {
        const LifecycleTask& task = tasks[task_index];
        RunLifecyclePass(db, handle, bench_options, task.tableid,
                         task.local_cuid_index, &flush_options, &rng,
                         &worker_stats[worker_id]);
      }
    });
  }
  for (std::thread& worker : workers) {
    worker.join();
  }

  for (const BenchStats& partial_stats : worker_stats) {
    MergeStats(stats, partial_stats);
  }
  stats->completed_passes += round_count;
}

void PrintDeltaStats(DB* db, ColumnFamilyHandle* handle) {
  std::map<std::string, std::string> delta_stats;
  if (!db->GetMapProperty(handle, DB::Properties::kDeltaL0Stats,
                          &delta_stats)) {
    std::cout << "delta_l0_stats_available=0\n";
    return;
  }
  std::cout << "delta_l0_stats_available=1\n";
  for (const auto& entry : delta_stats) {
    std::cout << "delta_l0_stats." << entry.first << "=" << entry.second
              << "\n";
  }
}

void PrintBenchStats(const BenchOptions& bench_options, const BenchStats& stats,
                     const std::string& db_path, double total_seconds, DB* db,
                     ColumnFamilyHandle* handle) {
  std::string num_l0_files;
  db->GetProperty(handle, DB::Properties::kNumFilesAtLevelPrefix + "0",
                  &num_l0_files);

  const uint64_t total_write_ops = TotalWriteOps(stats);
  const double total_write_seconds = TotalWriteSeconds(stats);

  std::cout << "mode=" << bench_options.mode << "\n";
  std::cout << "db_path=" << db_path << "\n";
  std::cout << "target_seconds=" << bench_options.target_seconds << "\n";
  std::cout << "min_passes=" << bench_options.min_passes << "\n";
  std::cout << "completed_passes=" << stats.completed_passes << "\n";
  std::cout << "processed_cuids=" << stats.processed_cuids << "\n";
  std::cout << "dbid=" << bench_options.dbid << "\n";
  std::cout << "tableid_start=" << bench_options.tableid_start << "\n";
  std::cout << "num_tables=" << bench_options.num_tables << "\n";
  std::cout << "flush_table_group_size=" << bench_options.flush_table_group_size
            << "\n";
  std::cout << "natural_sst_tableid_mixing=1\n";
  std::cout << "cuids_per_table=" << bench_options.cuids_per_table << "\n";
  std::cout << "worker_threads=" << bench_options.worker_threads << "\n";
  std::cout << "concurrent_cuid_rounds=" << bench_options.concurrent_cuid_rounds
            << "\n";
  std::cout << "total_configured_cuids=" << TotalConfiguredCuids(bench_options)
            << "\n";
  std::cout << "cuid_min=1\n";
  std::cout << "cuid_max=" << TotalConfiguredCuids(bench_options) << "\n";
  std::cout << "insert_rows_per_cuid=" << bench_options.insert_rows_per_cuid
            << "\n";
  std::cout << "insert_chunk_rows=" << bench_options.insert_chunk_rows << "\n";
  std::cout << "update_merge_rounds=" << bench_options.update_merge_rounds
            << "\n";
  std::cout << "updates_per_merge=" << bench_options.updates_per_merge << "\n";
  std::cout << "update_chunk_ops=" << bench_options.update_chunk_ops << "\n";
  std::cout << "user_scans_per_insert_chunk="
            << bench_options.user_scans_per_insert_chunk << "\n";
  std::cout << "user_scans_per_update_chunk="
            << bench_options.user_scans_per_update_chunk << "\n";
  std::cout << "range_scan_len=" << bench_options.range_scan_len << "\n";
  std::cout << "merge_delete_batch_ops=" << bench_options.merge_delete_batch_ops
            << "\n";
  std::cout << "value_size=" << bench_options.value_size << "\n";
  std::cout << "random_update_rows=" << bench_options.random_update_rows
            << "\n";
  std::cout << "random_update_merge_table_order="
            << bench_options.random_update_merge_table_order << "\n";
  std::cout << "disable_wal=" << bench_options.disable_wal << "\n";
  std::cout << "write_buffer_size=" << bench_options.write_buffer_size << "\n";
  std::cout << "target_file_size_base=" << bench_options.target_file_size_base
            << "\n";
  std::cout << "level0_file_num_compaction_trigger="
            << bench_options.level0_file_num_compaction_trigger << "\n";
  std::cout << "disable_auto_compactions="
            << bench_options.disable_auto_compactions << "\n";
  std::cout << "max_background_jobs=" << bench_options.max_background_jobs
            << "\n";
  std::cout << "block_size=" << bench_options.block_size << "\n";
  std::cout << "total_seconds=" << total_seconds << "\n";
  std::cout << "write_ops=" << total_write_ops << "\n";
  std::cout << "write_seconds=" << total_write_seconds << "\n";
  std::cout << "write_qps=" << Qps(total_write_ops, total_write_seconds)
            << "\n";
  std::cout << "insert_put_ops=" << stats.insert_puts.ops << "\n";
  std::cout << "insert_put_seconds=" << stats.insert_puts.seconds << "\n";
  std::cout << "insert_put_qps="
            << Qps(stats.insert_puts.ops, stats.insert_puts.seconds) << "\n";
  std::cout << "update_put_ops=" << stats.update_puts.ops << "\n";
  std::cout << "update_put_seconds=" << stats.update_puts.seconds << "\n";
  std::cout << "update_put_qps="
            << Qps(stats.update_puts.ops, stats.update_puts.seconds) << "\n";
  std::cout << "merge_delete_ops=" << stats.merge_deletes.ops << "\n";
  std::cout << "merge_delete_seconds=" << stats.merge_deletes.seconds << "\n";
  std::cout << "merge_delete_qps="
            << Qps(stats.merge_deletes.ops, stats.merge_deletes.seconds)
            << "\n";
  std::cout << "point_get_ops=" << stats.point_gets.ops << "\n";
  std::cout << "point_get_seconds=" << stats.point_gets.seconds << "\n";
  std::cout << "point_get_qps="
            << Qps(stats.point_gets.ops, stats.point_gets.seconds) << "\n";
  std::cout << "point_get_hits=" << stats.point_get_hits << "\n";
  std::cout << "point_get_misses=" << stats.point_get_misses << "\n";
  std::cout << "user_scan_ops=" << stats.user_scans.ops << "\n";
  std::cout << "user_scan_rows=" << stats.user_scans.rows << "\n";
  std::cout << "user_scan_seconds=" << stats.user_scans.seconds << "\n";
  std::cout << "user_scan_qps="
            << Qps(stats.user_scans.ops, stats.user_scans.seconds) << "\n";
  std::cout << "merge_scan_ops=" << stats.merge_scans.ops << "\n";
  std::cout << "merge_scan_rows=" << stats.merge_scans.rows << "\n";
  std::cout << "merge_scan_seconds=" << stats.merge_scans.seconds << "\n";
  std::cout << "merge_scan_qps="
            << Qps(stats.merge_scans.ops, stats.merge_scans.seconds) << "\n";
  std::cout << "insert_merge_count=" << stats.insert_merge_count << "\n";
  std::cout << "update_merge_count=" << stats.update_merge_count << "\n";
  std::cout << "num_files_at_level0=" << num_l0_files << "\n";

  if (bench_options.mode == "delta") {
    std::cout << "gdct_log_compact_size=" << bench_options.gdct_log_compact_size
              << "\n";
    std::cout << "gdct_flush_threshold_records="
              << bench_options.gdct_flush_threshold_records << "\n";
    std::cout << "gdct_flush_interval_us="
              << bench_options.gdct_flush_interval_us << "\n";
    std::cout << "gdct_compact_interval_us="
              << bench_options.gdct_compact_interval_us << "\n";
    std::cout << "gdct_sharding_count=" << bench_options.gdct_sharding_count
              << "\n";
    PrintDeltaStats(db, handle);
  }
}

double ChangePercent(double base_value, double test_value) {
  if (base_value == 0) {
    return test_value == 0 ? 0 : 100;
  }
  return (test_value - base_value) * 100.0 / base_value;
}

void PrintCompareMetric(const std::string& name, double default_value,
                        double delta_value) {
  std::cout << "compare." << name << ".default=" << default_value << "\n";
  std::cout << "compare." << name << ".delta=" << delta_value << "\n";
  std::cout << "compare." << name
            << ".delta_minus_default=" << (delta_value - default_value) << "\n";
  std::cout << "compare." << name << ".delta_vs_default_pct="
            << ChangePercent(default_value, delta_value) << "\n";
}

void PrintComparison(const BenchResult& default_result,
                     const BenchResult& delta_result) {
  const BenchStats& default_stats = default_result.stats;
  const BenchStats& delta_stats = delta_result.stats;

  std::cout << "compare.mode=default_vs_delta\n";
  std::cout << "compare.default.db_path=" << default_result.db_path << "\n";
  std::cout << "compare.delta.db_path=" << delta_result.db_path << "\n";

  PrintCompareMetric("total_seconds", default_result.total_seconds,
                     delta_result.total_seconds);
  PrintCompareMetric("completed_passes", default_stats.completed_passes,
                     delta_stats.completed_passes);
  PrintCompareMetric("processed_cuids", default_stats.processed_cuids,
                     delta_stats.processed_cuids);

  PrintCompareMetric("overall_ops", TotalMeasuredOps(default_stats),
                     TotalMeasuredOps(delta_stats));
  PrintCompareMetric(
      "overall_ops_per_wall_sec",
      Qps(TotalMeasuredOps(default_stats), default_result.total_seconds),
      Qps(TotalMeasuredOps(delta_stats), delta_result.total_seconds));

  PrintCompareMetric("write_ops", TotalWriteOps(default_stats),
                     TotalWriteOps(delta_stats));
  PrintCompareMetric(
      "write_ops_per_wall_sec",
      Qps(TotalWriteOps(default_stats), default_result.total_seconds),
      Qps(TotalWriteOps(delta_stats), delta_result.total_seconds));
  PrintCompareMetric(
      "write_qps",
      Qps(TotalWriteOps(default_stats), TotalWriteSeconds(default_stats)),
      Qps(TotalWriteOps(delta_stats), TotalWriteSeconds(delta_stats)));

  PrintCompareMetric("insert_put_ops", default_stats.insert_puts.ops,
                     delta_stats.insert_puts.ops);
  PrintCompareMetric(
      "insert_put_ops_per_wall_sec",
      Qps(default_stats.insert_puts.ops, default_result.total_seconds),
      Qps(delta_stats.insert_puts.ops, delta_result.total_seconds));

  PrintCompareMetric("update_ops", default_stats.update_puts.ops,
                     delta_stats.update_puts.ops);
  PrintCompareMetric(
      "update_ops_per_wall_sec",
      Qps(default_stats.update_puts.ops, default_result.total_seconds),
      Qps(delta_stats.update_puts.ops, delta_result.total_seconds));
  PrintCompareMetric(
      "update_qps",
      Qps(default_stats.update_puts.ops, default_stats.update_puts.seconds),
      Qps(delta_stats.update_puts.ops, delta_stats.update_puts.seconds));

  PrintCompareMetric("merge_delete_ops", default_stats.merge_deletes.ops,
                     delta_stats.merge_deletes.ops);
  PrintCompareMetric(
      "merge_delete_ops_per_wall_sec",
      Qps(default_stats.merge_deletes.ops, default_result.total_seconds),
      Qps(delta_stats.merge_deletes.ops, delta_result.total_seconds));

  PrintCompareMetric("point_get_ops", default_stats.point_gets.ops,
                     delta_stats.point_gets.ops);
  PrintCompareMetric(
      "point_get_ops_per_wall_sec",
      Qps(default_stats.point_gets.ops, default_result.total_seconds),
      Qps(delta_stats.point_gets.ops, delta_result.total_seconds));
  PrintCompareMetric(
      "point_get_qps",
      Qps(default_stats.point_gets.ops, default_stats.point_gets.seconds),
      Qps(delta_stats.point_gets.ops, delta_stats.point_gets.seconds));

  PrintCompareMetric("user_scan_ops", default_stats.user_scans.ops,
                     delta_stats.user_scans.ops);
  PrintCompareMetric(
      "user_scan_ops_per_wall_sec",
      Qps(default_stats.user_scans.ops, default_result.total_seconds),
      Qps(delta_stats.user_scans.ops, delta_result.total_seconds));
  PrintCompareMetric(
      "user_scan_qps",
      Qps(default_stats.user_scans.ops, default_stats.user_scans.seconds),
      Qps(delta_stats.user_scans.ops, delta_stats.user_scans.seconds));
  PrintCompareMetric("user_scan_rows", default_stats.user_scans.rows,
                     delta_stats.user_scans.rows);

  PrintCompareMetric("merge_scan_ops", default_stats.merge_scans.ops,
                     delta_stats.merge_scans.ops);
  PrintCompareMetric(
      "merge_scan_ops_per_wall_sec",
      Qps(default_stats.merge_scans.ops, default_result.total_seconds),
      Qps(delta_stats.merge_scans.ops, delta_result.total_seconds));
  PrintCompareMetric(
      "merge_scan_qps",
      Qps(default_stats.merge_scans.ops, default_stats.merge_scans.seconds),
      Qps(delta_stats.merge_scans.ops, delta_stats.merge_scans.seconds));
  PrintCompareMetric("merge_scan_rows", default_stats.merge_scans.rows,
                     delta_stats.merge_scans.rows);
}

BenchResult RunOneBenchmark(const BenchOptions& bench_options) {
  const Options options = BuildOptions(bench_options);
  const std::string db_path =
      bench_options.db_root + "/" + bench_options.mode + "_db";

  std::filesystem::create_directories(bench_options.db_root);
  DbHolder db_holder = OpenDb(bench_options, options, db_path);

  BenchStats stats;
  const auto total_start = std::chrono::steady_clock::now();
  uint64_t next_local_cuid_index = 0;
  while ((stats.completed_passes < bench_options.min_passes ||
          SecondsSince(total_start) < bench_options.target_seconds) &&
         next_local_cuid_index < bench_options.cuids_per_table) {
    const uint64_t remaining_cuid_rounds =
        bench_options.cuids_per_table - next_local_cuid_index;
    const uint64_t round_count = std::min<uint64_t>(
        bench_options.concurrent_cuid_rounds, remaining_cuid_rounds);
    RunConcurrentCuidRounds(db_holder.db, db_holder.handle, bench_options,
                            next_local_cuid_index, round_count, &stats);
    next_local_cuid_index += round_count;
    if (stats.completed_passes >= bench_options.min_passes &&
        SecondsSince(total_start) >= bench_options.target_seconds) {
      break;
    }
  }
  const double total_seconds = SecondsSince(total_start);

  PrintBenchStats(bench_options, stats, db_path, total_seconds, db_holder.db,
                  db_holder.handle);
  return BenchResult{bench_options.mode, db_path, stats, total_seconds};
}

}  // namespace

int DeltaPartitionBenchMain(int argc, char** argv) {
  const BenchOptions bench_options = ParseArgs(argc, argv);
  if (bench_options.mode == "compare") {
    BenchOptions default_options = bench_options;
    default_options.mode = "default";
    const BenchResult default_result = RunOneBenchmark(default_options);

    BenchOptions delta_options = bench_options;
    delta_options.mode = "delta";
    const BenchResult delta_result = RunOneBenchmark(delta_options);

    PrintComparison(default_result, delta_result);
    return 0;
  }

  RunOneBenchmark(bench_options);
  return 0;
}

}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  return ROCKSDB_NAMESPACE::DeltaPartitionBenchMain(argc, argv);
}

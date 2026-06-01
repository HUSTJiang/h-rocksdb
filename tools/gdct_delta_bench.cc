// for delta HUST
// Fixed-workload benchmark for comparing native tombstone delta merge with
// GDCT-suppressed delta merge.

#include <algorithm>
#include <atomic>
#include <cassert>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <functional>
#include <iomanip>
#include <iostream>
#include <memory>
#include <numeric>
#include <sstream>
#include <string>
#include <vector>

#include "delta/hotspot_manager.h"
#include "db/delta_l0.h"
#include "rocksdb/db.h"
#include "rocksdb/env.h"
#include "rocksdb/gaussdb/xlog_applyer.h"
#include "rocksdb/options.h"
#include "rocksdb/slice.h"
#include "rocksdb/statistics.h"
#include "rocksdb/types.h"
#include "rocksdb/utilities/transaction.h"
#include "rocksdb/utilities/transaction_db.h"
#include "utilities/transactions/gaussdb/lsn_csn_log.h"
#include "utilities/transactions/gaussdb/gaussdb_txn.h"
#include "db/db_impl/db_impl.h"

namespace ROCKSDB_NAMESPACE {
namespace {

struct BenchConfig {
  std::string db_root = "/home/wam/h-rocksdb/a_test_tmp";
  std::string mode = "both";
  std::string workload = "simple";
  bool verify = true;
  uint32_t table_id = 1;
  uint64_t cuid_count = 1000;
  uint32_t rows_per_cuid = 100;
  uint64_t merge_percent = 50;
  uint32_t lifecycle_post_update_percent = 10;
  uint32_t lifecycle_final_update_percent = 5;
  uint32_t lifecycle_active_cuid_percent = 50;
  uint32_t lifecycle_update_merge_rounds = 3;
  uint32_t lifecycle_concurrent_writer_percent = 5;
  uint32_t value_size = 128;
  uint32_t point_gets = 20000;
  uint32_t scan_cuids = 200;
  // for delta HUST
  bool simulate_merge_scan = false;
  uint32_t range_scan_ops = 0;
  uint32_t range_scan_rows = 1000;
  bool destroy_after = false;
  bool compact_after_merge = true;
  bool disable_auto_compactions = false;
  uint64_t write_buffer_size = 64ULL << 20;
  uint64_t target_file_size_base = 64ULL << 20;
  bool verify_reopen = true;
};

struct MockOldestXidGetter {
  Xid GetOldestXid() const { return oldest_xid.load(std::memory_order_acquire); }
  void RefreshOldestXid(Xid xid) {
    oldest_xid.store(xid, std::memory_order_release);
  }

  std::atomic<Xid> oldest_xid{1};
};

struct MockXlog {
  IOStatus WriteToXlog(XlogDBId, uint16_t, unsigned char, const char*, size_t,
                       uint64_t* log_number) {
    *log_number = next_log_number.fetch_add(1, std::memory_order_relaxed);
    return IOStatus::OK();
  }

  std::atomic<uint64_t> next_log_number{1};
};

struct BenchContext {
  TransactionDB* db = nullptr;
  ColumnFamilyHandle* default_cf = nullptr;
  ColumnFamilyHandle* delta_cf = nullptr;
  std::vector<ColumnFamilyHandle*> handles;
  Options options;
  TransactionDBOptions txn_db_options;
  MockOldestXidGetter oldest_xid_getter;
  MockXlog xlog;
  std::atomic<Xid> next_xid{1};
  std::atomic<CommitSequenceNumber> next_csn{COMMITSEQNO_FIRST_NORMAL};
};

struct BenchResult {
  std::string mode;
  std::string workload;
  double verify_seconds = 0;
  uint64_t verified_cuids = 0;
  uint64_t verified_visible_rows = 0;
  bool verification_passed = true;
  double reopen_verify_seconds = 0;
  uint64_t reopened_barriers = 0;
  uint64_t inserted_rows = 0;
  uint64_t merge_delete_rows = 0;
  uint64_t update_rows = 0;
  uint64_t lifecycle_txns = 0;
  uint64_t point_get_hits = 0;
  uint64_t point_get_misses = 0;
  uint64_t scan_rows = 0;
  // for delta HUST
  uint64_t merge_scan_rows = 0;
  uint64_t range_scan_rows = 0;
  double lifecycle_seconds = 0;
  double insert_seconds = 0;
  double flush_after_insert_seconds = 0;
  double merge_seconds = 0;
  double flush_after_merge_seconds = 0;
  double compact_seconds = 0;
  double point_get_seconds = 0;
  double scan_seconds = 0;
  // for delta HUST
  double merge_scan_seconds = 0;
  double range_scan_seconds = 0;
  double merge_txn_p50_us = 0;
  double merge_txn_p95_us = 0;
  double merge_txn_p99_us = 0;
  double point_get_p50_us = 0;
  double point_get_p95_us = 0;
  double point_get_p99_us = 0;
  uint64_t live_sst_files = 0;
  uint64_t live_sst_bytes = 0;
  uint64_t l0_files = 0;
  uint64_t wal_bytes = 0;
  uint64_t bytes_written = 0;
  uint64_t bytes_read = 0;
  // for delta HUST
  uint64_t merge_scan_bytes_read = 0;
  uint64_t range_scan_bytes_read = 0;
  uint64_t scan_bytes_read = 0;
  uint64_t compact_read_bytes = 0;
  uint64_t compact_write_bytes = 0;
  uint64_t estimate_live_data_size = 0;
};

void AppendBigEndian32(std::string* dst, uint32_t value) {
  for (int shift = 24; shift >= 0; shift -= 8) {
    dst->push_back(static_cast<char>((value >> shift) & 0xff));
  }
}

void AppendBigEndian64(std::string* dst, uint64_t value) {
  for (int shift = 56; shift >= 0; shift -= 8) {
    dst->push_back(static_cast<char>((value >> shift) & 0xff));
  }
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

std::string MakeValue(uint64_t cuid, uint32_t rowid, uint32_t value_size) {
  std::string prefix =
      "v-c" + std::to_string(cuid) + "-r" + std::to_string(rowid) + "-";
  if (prefix.size() >= value_size) {
    prefix.resize(value_size);
    return prefix;
  }
  prefix.append(value_size - prefix.size(), 'x');
  return prefix;
}

void RequireOk(const Status& status, const std::string& step) {
  if (!status.ok()) {
    std::cerr << "step=" << step << " status=" << status.ToString() << "\n";
    std::exit(1);
  }
}

void RequireCondition(bool condition, const std::string& step,
                      const std::string& detail) {
  if (!condition) {
    std::cerr << "step=" << step << " detail=" << detail << "\n";
    std::exit(1);
  }
}

bool ParseBool(const std::string& value) {
  return value == "1" || value == "true" || value == "TRUE" ||
         value == "yes" || value == "YES";
}

CommitSequenceNumber CurrentReaderSnapshotCsn(const BenchContext* ctx) {
  return ctx->next_csn.load(std::memory_order_acquire);
}

CommitSequenceNumber CurrentScanMinCsn(const BenchContext* ctx) {
  // In this benchmark we model scan_min_csn as the merge scan snapshot CSN
  // boundary. This matches the current implementation/tests, where rows
  // visible to the merge scan satisfy row_csn < scan_min_csn.
  return CurrentReaderSnapshotCsn(ctx);
}

BenchConfig ParseArgs(int argc, char** argv) {
  BenchConfig config;
  for (int i = 1; i < argc; ++i) {
    std::string arg = argv[i];
    if (arg == "--help") {
      std::cout
          << "Usage: gdct_delta_bench [--mode=both|tombstone|gdct] "
             "[--workload=simple|lifecycle] "
           "[--verify=true] "
             "[--db_root=/home/wam/h-rocksdb/a_test_tmp] [--cuid_count=1000] "
             "[--rows_per_cuid=100] [--merge_percent=50] "
             "[--lifecycle_post_update_percent=10] "
             "[--lifecycle_final_update_percent=5] "
             "[--lifecycle_active_cuid_percent=50] "
             "[--lifecycle_update_merge_rounds=3] "
             "[--lifecycle_concurrent_writer_percent=5] "
             "[--point_gets=20000] [--scan_cuids=200] "
             "[--simulate_merge_scan=false] "
             "[--range_scan_ops=0] [--range_scan_rows=1000] "
             "[--verify_reopen=true] "
             "[--value_size=128]\n";
      std::exit(0);
    }

    const auto pos = arg.find('=');
    if (pos == std::string::npos || arg.rfind("--", 0) != 0) {
      std::cerr << "Ignoring malformed arg: " << arg << "\n";
      continue;
    }

    const std::string key = arg.substr(2, pos - 2);
    const std::string value = arg.substr(pos + 1);
    if (key == "db_root") {
      config.db_root = value;
    } else if (key == "mode") {
      config.mode = value;
    } else if (key == "workload") {
      config.workload = value;
    } else if (key == "verify") {
      config.verify = ParseBool(value);
    } else if (key == "verify_reopen") {
      config.verify_reopen = ParseBool(value);
    } else if (key == "table_id") {
      config.table_id = static_cast<uint32_t>(std::stoul(value));
    } else if (key == "cuid_count") {
      config.cuid_count = std::stoull(value);
    } else if (key == "rows_per_cuid") {
      config.rows_per_cuid = static_cast<uint32_t>(std::stoul(value));
    } else if (key == "merge_percent") {
      config.merge_percent = std::stoull(value);
    } else if (key == "lifecycle_post_update_percent") {
      config.lifecycle_post_update_percent =
          static_cast<uint32_t>(std::stoul(value));
    } else if (key == "lifecycle_final_update_percent") {
      config.lifecycle_final_update_percent =
          static_cast<uint32_t>(std::stoul(value));
    } else if (key == "lifecycle_active_cuid_percent") {
      config.lifecycle_active_cuid_percent =
          static_cast<uint32_t>(std::stoul(value));
    } else if (key == "lifecycle_update_merge_rounds") {
      config.lifecycle_update_merge_rounds =
          static_cast<uint32_t>(std::stoul(value));
    } else if (key == "lifecycle_concurrent_writer_percent") {
      config.lifecycle_concurrent_writer_percent =
          static_cast<uint32_t>(std::stoul(value));
    } else if (key == "value_size") {
      config.value_size = static_cast<uint32_t>(std::stoul(value));
    } else if (key == "point_gets") {
      config.point_gets = static_cast<uint32_t>(std::stoul(value));
    } else if (key == "scan_cuids") {
      config.scan_cuids = static_cast<uint32_t>(std::stoul(value));
    } else if (key == "simulate_merge_scan") {
      // for delta HUST
      config.simulate_merge_scan = ParseBool(value);
    } else if (key == "range_scan_ops") {
      // for delta HUST
      config.range_scan_ops = static_cast<uint32_t>(std::stoul(value));
    } else if (key == "range_scan_rows") {
      // for delta HUST
      config.range_scan_rows = static_cast<uint32_t>(std::stoul(value));
    } else if (key == "destroy_after") {
      config.destroy_after = ParseBool(value);
    } else if (key == "compact_after_merge") {
      config.compact_after_merge = ParseBool(value);
    } else if (key == "disable_auto_compactions") {
      config.disable_auto_compactions = ParseBool(value);
    } else if (key == "write_buffer_size") {
      config.write_buffer_size = std::stoull(value);
    } else if (key == "target_file_size_base") {
      config.target_file_size_base = std::stoull(value);
    } else {
      std::cerr << "Ignoring unknown arg: " << arg << "\n";
    }
  }

  if (config.merge_percent > 100) {
    std::cerr << "--merge_percent must be <= 100\n";
    std::exit(1);
  }
  if (config.lifecycle_post_update_percent > 100 ||
      config.lifecycle_final_update_percent > 100 ||
      config.lifecycle_active_cuid_percent > 100 ||
      config.lifecycle_concurrent_writer_percent > 100) {
    std::cerr << "--lifecycle_*_percent values must be <= 100\n";
    std::exit(1);
  }
  if (config.lifecycle_update_merge_rounds == 0) {
    std::cerr << "--lifecycle_update_merge_rounds must be > 0\n";
    std::exit(1);
  }
  if (config.cuid_count == 0 || config.rows_per_cuid == 0) {
    std::cerr << "--cuid_count and --rows_per_cuid must be > 0\n";
    std::exit(1);
  }
  if (config.range_scan_rows == 0) {
    std::cerr << "--range_scan_rows must be > 0\n";
    std::exit(1);
  }
  return config;
}

double SecondsSince(std::chrono::steady_clock::time_point start) {
  using Seconds = std::chrono::duration<double>;
  return std::chrono::duration_cast<Seconds>(
             std::chrono::steady_clock::now() - start)
      .count();
}

double MicrosSince(std::chrono::steady_clock::time_point start) {
  using Micros = std::chrono::duration<double, std::micro>;
  return std::chrono::duration_cast<Micros>(
             std::chrono::steady_clock::now() - start)
      .count();
}

double Percentile(std::vector<double>* samples, double pct) {
  if (samples->empty()) {
    return 0;
  }
  std::sort(samples->begin(), samples->end());
  const double rank = pct * static_cast<double>(samples->size() - 1);
  return (*samples)[static_cast<size_t>(rank)];
}

ReadOptions MakeReadOptions(CommitSequenceNumber csn, Xid xmin) {
  ReadOptions read_options;
  read_options.snapshot_csn = csn;
  read_options.xmin = xmin;
  return read_options;
}

DBImpl* GetDBImpl(BenchContext* ctx) {
  return static_cast<DBImpl*>(ctx->db->GetRootDB());
}

HotspotManager* GetHotspotManager(BenchContext* ctx) {
  return GetDBImpl(ctx)->GetHotspotManager();
}

// for delta HUST
uint64_t TickerCount(BenchContext* ctx, Tickers ticker) {
  return ctx->options.statistics == nullptr
             ? 0
             : ctx->options.statistics->getTickerCount(ticker);
}

// for delta HUST
uint64_t ScanDeltaRange(Transaction* reader, ColumnFamilyHandle* delta_cf,
                        const ReadOptions& read_options,
                        const std::string& lower,
                        const std::string& upper,
                        const std::string& step) {
  uint64_t rows = 0;
  std::unique_ptr<Iterator> iter(reader->GetIterator(read_options, delta_cf));
  for (iter->Seek(lower); iter->Valid() && iter->key().compare(upper) < 0;
       iter->Next()) {
    ++rows;
  }
  RequireOk(iter->status(), step);
  return rows;
}

// for delta HUST
uint64_t ScanWholeCUID(Transaction* reader, ColumnFamilyHandle* delta_cf,
                       const ReadOptions& read_options, uint32_t table_id,
                       uint64_t cuid, const std::string& step) {
  const std::string lower = MakeDeltaKey(1, table_id, cuid, 0, 0);
  const std::string upper = MakeDeltaKey(1, table_id, cuid + 1, 0, 0);
  return ScanDeltaRange(reader, delta_cf, read_options, lower, upper, step);
}

Transaction* BeginTxn(BenchContext* ctx) {
  Transaction* txn =
      ctx->db->BeginTransaction(WriteOptions(), TransactionOptions());
  if (txn == nullptr) {
    std::cerr << "BeginTransaction returned null\n";
    std::exit(1);
  }
  const Xid xid = ctx->next_xid.fetch_add(1, std::memory_order_relaxed);
  RequireOk(txn->SetName(std::to_string(xid)), "txn.SetName");
  return txn;
}

void CommitTxn(BenchContext* ctx, Transaction* txn) {
  const CommitSequenceNumber commit_csn =
      ctx->next_csn.fetch_add(1, std::memory_order_relaxed);
  RequireOk(txn->CommitWithCsn(commit_csn), "txn.CommitWithCsn");
  ctx->oldest_xid_getter.RefreshOldestXid(
      ctx->next_xid.load(std::memory_order_acquire));
}

void CloseDB(BenchContext* ctx) {
  for (auto* handle : ctx->handles) {
    delete handle;
  }
  ctx->handles.clear();
  ctx->default_cf = nullptr;
  ctx->delta_cf = nullptr;
  delete ctx->db;
  ctx->db = nullptr;
}

void PopulateOptions(const BenchConfig& config, BenchContext* ctx) {
  ctx->options.create_if_missing = true;
  ctx->options.create_missing_column_families = true;
  ctx->options.statistics = CreateDBStatistics();
  ctx->options.write_buffer_size = config.write_buffer_size;
  ctx->options.target_file_size_base = config.target_file_size_base;
  ctx->options.disable_auto_compactions = config.disable_auto_compactions;
  ctx->options.level0_file_num_compaction_trigger = 4;
  ctx->options.max_background_jobs = 4;

  using namespace std::placeholders;
  ctx->options.write_to_xlog_func =
      std::bind(&MockXlog::WriteToXlog, &ctx->xlog, _1, _2, _3, _4, _5, _6);

  ctx->txn_db_options.write_policy = TxnDBWritePolicy::GAUSSDB;
  ctx->txn_db_options.get_oldest_xid_callback =
      std::bind(&MockOldestXidGetter::GetOldestXid, &ctx->oldest_xid_getter);
}

void OpenFreshDB(const BenchConfig& config, const std::string& db_path,
                 BenchContext* ctx) {
  PopulateOptions(config, ctx);
  DestroyDB(db_path, ctx->options).PermitUncheckedError();
  std::filesystem::remove_all(db_path);
  std::filesystem::create_directories(std::filesystem::path(db_path).parent_path());

  RequireOk(TransactionDB::Open(ctx->options, ctx->txn_db_options, db_path,
                                &ctx->db),
            "open bootstrap DB");
  ColumnFamilyHandle* delta_cf = nullptr;
  RequireOk(ctx->db->CreateColumnFamily(ColumnFamilyOptions(ctx->options),
                                        "delta", &delta_cf),
            "create delta CF");
  delete delta_cf;
  delete ctx->db;
  ctx->db = nullptr;

  std::vector<ColumnFamilyDescriptor> cfs;
  cfs.emplace_back(kDefaultColumnFamilyName, ColumnFamilyOptions(ctx->options));
  cfs.emplace_back("delta", ColumnFamilyOptions(ctx->options));
  RequireOk(TransactionDB::Open(ctx->options, ctx->txn_db_options, db_path, cfs,
                                &ctx->handles, &ctx->db),
            "open DB with delta CF");
  if (ctx->handles.size() != 2) {
    std::cerr << "expected 2 column families, got " << ctx->handles.size()
              << "\n";
    std::exit(1);
  }
  ctx->default_cf = ctx->handles[0];
  ctx->delta_cf = ctx->handles[1];
}

void ReopenExistingDB(const BenchConfig& config, const std::string& db_path,
                      BenchContext* ctx) {
  PopulateOptions(config, ctx);
  std::vector<ColumnFamilyDescriptor> cfs;
  cfs.emplace_back(kDefaultColumnFamilyName, ColumnFamilyOptions(ctx->options));
  cfs.emplace_back("delta", ColumnFamilyOptions(ctx->options));
  RequireOk(TransactionDB::Open(ctx->options, ctx->txn_db_options, db_path, cfs,
                                &ctx->handles, &ctx->db),
            "reopen DB with delta CF");
  RequireCondition(ctx->handles.size() == 2, "reopen DB with delta CF",
                   "expected 2 column families");
  ctx->default_cf = ctx->handles[0];
  ctx->delta_cf = ctx->handles[1];
}

uint64_t MergedCuidCount(const BenchConfig& config) {
  return config.cuid_count * config.merge_percent / 100;
}

uint32_t RowsForPercent(uint32_t rows, uint32_t percent) {
  if (percent == 0) {
    return 0;
  }
  return std::max<uint32_t>(1, rows * percent / 100);
}

uint64_t LifecycleActiveCuidCount(const BenchConfig& config) {
  if (config.workload != "lifecycle") {
    return 0;
  }
  return config.cuid_count * config.lifecycle_active_cuid_percent / 100;
}

bool IsLifecycleActiveCuid(const BenchConfig& config, uint64_t cuid) {
  const uint64_t active = LifecycleActiveCuidCount(config);
  if (active == 0) {
    return false;
  }
  return cuid > config.cuid_count - active;
}

// for delta HUST
void SimulateMergeScanIfNeeded(const BenchConfig& config, BenchContext* ctx,
                               Transaction* txn, uint64_t cuid,
                               const std::string& step, BenchResult* result) {
  if (!config.simulate_merge_scan) {
    return;
  }
  const ReadOptions read_options = MakeReadOptions(
      CurrentReaderSnapshotCsn(ctx),
      ctx->oldest_xid_getter.GetOldestXid());
  const uint64_t before_bytes = TickerCount(ctx, BYTES_READ);
  const auto start = std::chrono::steady_clock::now();
  result->merge_scan_rows +=
      ScanWholeCUID(txn, ctx->delta_cf, read_options, config.table_id, cuid,
                    step + ".merge_scan");
  result->merge_scan_seconds += SecondsSince(start);
  result->merge_scan_bytes_read += TickerCount(ctx, BYTES_READ) - before_bytes;
}

void InsertBaseline(const BenchConfig& config, BenchContext* ctx,
                    BenchResult* result) {
  const auto start = std::chrono::steady_clock::now();
  for (uint64_t cuid = 1; cuid <= config.cuid_count; ++cuid) {
    Transaction* txn = BeginTxn(ctx);
    for (uint32_t row = 1; row <= config.rows_per_cuid; ++row) {
      const std::string key = MakeDeltaKey(1, config.table_id, cuid, row, 1);
      RequireOk(txn->Put(ctx->delta_cf, key,
                         MakeValue(cuid, row, config.value_size)),
                "baseline Put");
      ++result->inserted_rows;
    }
    CommitTxn(ctx, txn);
    delete txn;
  }
  result->insert_seconds = SecondsSince(start);
}

void MergeDeleteWorkload(const BenchConfig& config, const std::string& mode,
                         BenchContext* ctx, BenchResult* result) {
  std::vector<double> merge_txn_us;
  merge_txn_us.reserve(static_cast<size_t>(MergedCuidCount(config)));
  const auto start = std::chrono::steady_clock::now();

  const uint64_t merged_cuids = MergedCuidCount(config);
  for (uint64_t cuid = 1; cuid <= merged_cuids; ++cuid) {
    const auto txn_start = std::chrono::steady_clock::now();
    Transaction* txn = BeginTxn(ctx);

    // for delta HUST
    SimulateMergeScanIfNeeded(config, ctx, txn, cuid, "simple.merge", result);
    if (mode == "gdct") {
      RequireOk(txn->SetCsnForValidation(
                    CurrentReaderSnapshotCsn(ctx)),
                "txn.SetCsnForValidation");
      // for delta HUST: scan_min_csn models the latest committed CSN visible
      // when merge scan starts.
      auto* gaussdb_txn = static_cast<GaussdbTxn*>(txn);
      gaussdb_txn->SetDeltaMergeScanBarrier(CurrentScanMinCsn(ctx));
    }

    for (uint32_t row = 1; row <= config.rows_per_cuid; ++row) {
      const std::string key = MakeDeltaKey(1, config.table_id, cuid, row, 1);
      RequireOk(txn->Delete(ctx->delta_cf, key), "merge Delete");
      ++result->merge_delete_rows;
    }

    if (mode == "gdct") {
      RequireOk(txn->FlushWriteBufferToDB(), "txn.FlushWriteBufferToDB");
    }
    CommitTxn(ctx, txn);
    delete txn;
    merge_txn_us.push_back(MicrosSince(txn_start));
  }

  result->merge_seconds = SecondsSince(start);
  result->merge_txn_p50_us = Percentile(&merge_txn_us, 0.50);
  result->merge_txn_p95_us = Percentile(&merge_txn_us, 0.95);
  result->merge_txn_p99_us = Percentile(&merge_txn_us, 0.99);
}

void SetLifecycleMergeBarrier(const std::string& mode, BenchContext* ctx,
                              Transaction* txn, const std::string& step) {
  if (mode == "gdct") {
    RequireOk(txn->SetCsnForValidation(
                  CurrentReaderSnapshotCsn(ctx)),
              step + ".SetCsnForValidation");
    // for delta HUST: scan_min_csn models the latest committed CSN visible
    // when merge scan starts.
    auto* gaussdb_txn = static_cast<GaussdbTxn*>(txn);
    gaussdb_txn->SetDeltaMergeScanBarrier(CurrentScanMinCsn(ctx));
  } else {
    RequireOk(txn->FlushWriteBufferToDB(), step + ".FlushWriteBufferToDB");
  }
}

void PutRowRange(Transaction* txn, ColumnFamilyHandle* delta_cf, uint32_t table_id,
                 uint64_t cuid, uint32_t start_row, uint32_t row_count,
                 uint32_t value_size, const std::string& prefix,
                 const std::string& step, uint64_t* update_rows) {
  if (row_count == 0) {
    return;
  }
  for (uint32_t i = 0; i < row_count; ++i) {
    const uint32_t row = start_row + i;
    const std::string key = MakeDeltaKey(1, table_id, cuid, row, 1);
    RequireOk(txn->Put(delta_cf, key,
                       prefix + MakeValue(cuid, row, value_size)),
              step);
    if (update_rows != nullptr) {
      ++(*update_rows);
    }
  }
}

void DeleteRowRange(Transaction* txn, ColumnFamilyHandle* delta_cf,
                    uint32_t table_id, uint64_t cuid, uint32_t start_row,
                    uint32_t row_count, const std::string& step,
                    uint64_t* delete_rows) {
  if (row_count == 0) {
    return;
  }
  for (uint32_t i = 0; i < row_count; ++i) {
    const uint32_t row = start_row + i;
    const std::string key = MakeDeltaKey(1, table_id, cuid, row, 1);
    RequireOk(txn->Delete(delta_cf, key), step);
    if (delete_rows != nullptr) {
      ++(*delete_rows);
    }
  }
}

void LifecycleWorkload(const BenchConfig& config, const std::string& mode,
                       BenchContext* ctx, BenchResult* result) {
  std::vector<double> lifecycle_txn_us;
  lifecycle_txn_us.reserve(static_cast<size_t>(config.cuid_count));

  const uint32_t post_update_rows =
      RowsForPercent(config.rows_per_cuid, config.lifecycle_post_update_percent);
  const uint32_t final_update_rows =
      RowsForPercent(config.rows_per_cuid, config.lifecycle_final_update_percent);
  const uint32_t concurrent_rows_requested =
      RowsForPercent(config.rows_per_cuid,
                     config.lifecycle_concurrent_writer_percent);
  const uint32_t concurrent_rows =
      config.rows_per_cuid > post_update_rows
          ? std::min<uint32_t>(concurrent_rows_requested,
                               (config.rows_per_cuid - post_update_rows) / 2)
          : 0;
  const uint32_t late_group_a_start =
      concurrent_rows == 0 ? 1
                           : config.rows_per_cuid - (2 * concurrent_rows) + 1;
  const uint32_t late_group_b_start =
      concurrent_rows == 0 ? 1
                           : config.rows_per_cuid - concurrent_rows + 1;

  const auto start = std::chrono::steady_clock::now();
  for (uint64_t cuid = 1; cuid <= config.cuid_count; ++cuid) {
    const auto txn_start = std::chrono::steady_clock::now();
    const bool active_cuid = IsLifecycleActiveCuid(config, cuid);

    // --- Phase 1: Insert (separate txn) ---
    {
      Transaction* insert_txn = BeginTxn(ctx);
      for (uint32_t row = 1; row <= config.rows_per_cuid; ++row) {
        const std::string key = MakeDeltaKey(1, config.table_id, cuid, row, 1);
        RequireOk(insert_txn->Put(ctx->delta_cf, key,
                           MakeValue(cuid, row, config.value_size)),
                  "lifecycle insert Put");
        ++result->inserted_rows;
      }
      CommitTxn(ctx, insert_txn);
      delete insert_txn;
    }

    // --- Phase 2: Insert Merge (separate txn, deletes all inserted rows) ---
    {
      Transaction* merge_txn = BeginTxn(ctx);
      SimulateMergeScanIfNeeded(config, ctx, merge_txn, cuid,
                                "lifecycle.insert_merge", result);
      SetLifecycleMergeBarrier(mode, ctx, merge_txn, "lifecycle.insert_merge");
      DeleteRowRange(merge_txn, ctx->delta_cf, config.table_id, cuid,
                     /*start_row=*/1, config.rows_per_cuid,
                     "lifecycle insert merge Delete",
                     &result->merge_delete_rows);
      RequireOk(merge_txn->FlushWriteBufferToDB(),
                "lifecycle insert merge flush");
      CommitTxn(ctx, merge_txn);
      delete merge_txn;
    }

    // Retired CUIDs fully churn to zero. Active CUIDs keep going through more
    // update-merge rounds and preserve rows written by a concurrent late
    // writer that commits after each merge.
    if (active_cuid) {
      for (uint32_t round = 1; round <= config.lifecycle_update_merge_rounds;
           ++round) {
        const bool write_group_a = (round % 2) == 1;
        const uint32_t current_late_start =
            write_group_a ? late_group_a_start : late_group_b_start;
        const uint32_t previous_late_start =
            round == 1 ? 0
                       : (write_group_a ? late_group_b_start
                                        : late_group_a_start);
        if (post_update_rows > 0) {
          Transaction* update_txn = BeginTxn(ctx);
          PutRowRange(update_txn, ctx->delta_cf, config.table_id, cuid,
                      /*start_row=*/1, post_update_rows, config.value_size,
                      "act-upd" + std::to_string(round) + "-",
                      "lifecycle active update Put", &result->update_rows);
          CommitTxn(ctx, update_txn);
          delete update_txn;
        }

        {
          Transaction* merge_txn = BeginTxn(ctx);
          SimulateMergeScanIfNeeded(config, ctx, merge_txn, cuid,
                                    "lifecycle.active_merge", result);
          SetLifecycleMergeBarrier(mode, ctx, merge_txn,
                                   "lifecycle.active_merge");

          Transaction* late_txn = nullptr;
          if (concurrent_rows > 0) {
            late_txn = BeginTxn(ctx);
            PutRowRange(late_txn, ctx->delta_cf, config.table_id, cuid,
                        current_late_start, concurrent_rows, config.value_size,
                        "late-" + std::to_string(round) + "-",
                        "lifecycle concurrent writer Put",
                        &result->update_rows);
            RequireOk(late_txn->FlushWriteBufferToDB(),
                      "lifecycle concurrent writer flush");
          }

          DeleteRowRange(merge_txn, ctx->delta_cf, config.table_id, cuid,
                         /*start_row=*/1, post_update_rows,
                         "lifecycle active merge Delete",
                         &result->merge_delete_rows);
          if (previous_late_start != 0) {
            DeleteRowRange(merge_txn, ctx->delta_cf, config.table_id, cuid,
                           previous_late_start, concurrent_rows,
                           "lifecycle active merge Delete previous late rows",
                           &result->merge_delete_rows);
          }
          RequireOk(merge_txn->FlushWriteBufferToDB(),
                    "lifecycle active merge flush");
          CommitTxn(ctx, merge_txn);
          delete merge_txn;

          if (late_txn != nullptr) {
            CommitTxn(ctx, late_txn);
            delete late_txn;
          }
        }

        {
          Transaction* scan_reader = BeginTxn(ctx);
          const ReadOptions ro = MakeReadOptions(
              CurrentReaderSnapshotCsn(ctx),
              ctx->oldest_xid_getter.GetOldestXid());
          result->scan_rows += ScanWholeCUID(scan_reader, ctx->delta_cf, ro,
                                             config.table_id, cuid,
                                             "lifecycle active scan");
          delete scan_reader;
        }
      }
    } else {
      if (post_update_rows > 0) {
        Transaction* update_txn = BeginTxn(ctx);
        PutRowRange(update_txn, ctx->delta_cf, config.table_id, cuid,
                    /*start_row=*/1, post_update_rows, config.value_size,
                    "ret-upd-", "lifecycle retired update Put",
                    &result->update_rows);
        CommitTxn(ctx, update_txn);
        delete update_txn;

        Transaction* merge_txn = BeginTxn(ctx);
        SimulateMergeScanIfNeeded(config, ctx, merge_txn, cuid,
                                  "lifecycle.retired_merge", result);
        SetLifecycleMergeBarrier(mode, ctx, merge_txn,
                                 "lifecycle.retired_merge");
        DeleteRowRange(merge_txn, ctx->delta_cf, config.table_id, cuid,
                       /*start_row=*/1, post_update_rows,
                       "lifecycle retired merge Delete",
                       &result->merge_delete_rows);
        RequireOk(merge_txn->FlushWriteBufferToDB(),
                  "lifecycle retired merge flush");
        CommitTxn(ctx, merge_txn);
        delete merge_txn;
      }

      if (final_update_rows > 0) {
        Transaction* final_update_txn = BeginTxn(ctx);
        PutRowRange(final_update_txn, ctx->delta_cf, config.table_id, cuid,
                    /*start_row=*/1, final_update_rows, config.value_size,
                    "ret-final-", "lifecycle retired final update Put",
                    &result->update_rows);
        CommitTxn(ctx, final_update_txn);
        delete final_update_txn;

        Transaction* final_merge_txn = BeginTxn(ctx);
        SimulateMergeScanIfNeeded(config, ctx, final_merge_txn, cuid,
                                  "lifecycle.final_merge", result);
        SetLifecycleMergeBarrier(mode, ctx, final_merge_txn,
                                 "lifecycle.final_merge");
        DeleteRowRange(final_merge_txn, ctx->delta_cf, config.table_id, cuid,
                       /*start_row=*/1, final_update_rows,
                       "lifecycle final merge Delete",
                       &result->merge_delete_rows);
        RequireOk(final_merge_txn->FlushWriteBufferToDB(),
                  "lifecycle final merge flush");
        CommitTxn(ctx, final_merge_txn);
        delete final_merge_txn;
      }
    }

    ++result->lifecycle_txns;
    lifecycle_txn_us.push_back(MicrosSince(txn_start));
  }

  result->lifecycle_seconds = SecondsSince(start);
  result->merge_seconds = result->lifecycle_seconds;
  result->merge_txn_p50_us = Percentile(&lifecycle_txn_us, 0.50);
  result->merge_txn_p95_us = Percentile(&lifecycle_txn_us, 0.95);
  result->merge_txn_p99_us = Percentile(&lifecycle_txn_us, 0.99);
}

void FlushDeltaCF(BenchContext* ctx, double* seconds) {
  FlushOptions flush_options;
  flush_options.wait = true;
  const auto start = std::chrono::steady_clock::now();
  RequireOk(ctx->db->Flush(flush_options, ctx->delta_cf), "Flush(delta)");
  *seconds = SecondsSince(start);
}

void CompactDeltaCF(BenchContext* ctx, double* seconds) {
  CompactRangeOptions compact_options;
  compact_options.change_level = true;
  compact_options.target_level = 1;
  const auto start = std::chrono::steady_clock::now();
  RequireOk(ctx->db->CompactRange(compact_options, ctx->delta_cf, nullptr,
                                  nullptr),
            "CompactRange(delta)");
  *seconds = SecondsSince(start);
}

void PointGetWorkload(const BenchConfig& config, BenchContext* ctx,
                      BenchResult* result) {
  std::vector<double> point_get_us;
  point_get_us.reserve(config.point_gets);
  const auto start = std::chrono::steady_clock::now();

  Transaction* reader = BeginTxn(ctx);
  const ReadOptions read_options = MakeReadOptions(
      CurrentReaderSnapshotCsn(ctx),
      ctx->oldest_xid_getter.GetOldestXid());

  for (uint32_t i = 0; i < config.point_gets; ++i) {
    const uint64_t cuid = (i % config.cuid_count) + 1;
    const uint32_t row = (i % config.rows_per_cuid) + 1;
    const std::string key = MakeDeltaKey(1, config.table_id, cuid, row, 1);
    std::string value;
    const auto op_start = std::chrono::steady_clock::now();
    Status s = reader->Get(read_options, ctx->delta_cf, key, &value);
    point_get_us.push_back(MicrosSince(op_start));
    if (s.ok()) {
      ++result->point_get_hits;
    } else if (s.IsNotFound()) {
      ++result->point_get_misses;
    } else {
      RequireOk(s, "point Get");
    }
  }

  delete reader;
  result->point_get_seconds = SecondsSince(start);
  result->point_get_p50_us = Percentile(&point_get_us, 0.50);
  result->point_get_p95_us = Percentile(&point_get_us, 0.95);
  result->point_get_p99_us = Percentile(&point_get_us, 0.99);
}

void ScanWorkload(const BenchConfig& config, BenchContext* ctx,
                  BenchResult* result) {
  const auto start = std::chrono::steady_clock::now();
  const uint64_t before_bytes = TickerCount(ctx, BYTES_READ);
  Transaction* reader = BeginTxn(ctx);
  const ReadOptions read_options = MakeReadOptions(
      CurrentReaderSnapshotCsn(ctx),
      ctx->oldest_xid_getter.GetOldestXid());

  const uint64_t scan_count =
      std::min<uint64_t>(config.scan_cuids, config.cuid_count);
  for (uint64_t i = 0; i < scan_count; ++i) {
    const uint64_t cuid = (i % config.cuid_count) + 1;
    result->scan_rows +=
        ScanWholeCUID(reader, ctx->delta_cf, read_options, config.table_id,
                      cuid, "full-cuid scan iterator");
  }

  delete reader;
  result->scan_seconds = SecondsSince(start);
  result->scan_bytes_read = TickerCount(ctx, BYTES_READ) - before_bytes;
}

// for delta HUST
uint64_t NextRand(uint64_t* state) {
  *state = (*state * 6364136223846793005ULL) + 1442695040888963407ULL;
  return *state;
}

// for delta HUST
void RandomRangeScanWorkload(const BenchConfig& config, BenchContext* ctx,
                             BenchResult* result) {
  if (config.range_scan_ops == 0) {
    return;
  }

  const auto start = std::chrono::steady_clock::now();
  const uint64_t before_bytes = TickerCount(ctx, BYTES_READ);
  Transaction* reader = BeginTxn(ctx);
  const ReadOptions read_options = MakeReadOptions(
      CurrentReaderSnapshotCsn(ctx),
      ctx->oldest_xid_getter.GetOldestXid());

  uint64_t rng = 0x9e3779b97f4a7c15ULL ^
                 (config.cuid_count << 32) ^ config.rows_per_cuid;
  const uint32_t range_rows =
      std::min<uint32_t>(config.range_scan_rows, config.rows_per_cuid);
  const uint32_t max_start_row = config.rows_per_cuid - range_rows + 1;
  for (uint32_t i = 0; i < config.range_scan_ops; ++i) {
    const uint64_t cuid = (NextRand(&rng) % config.cuid_count) + 1;
    const uint32_t start_row =
        static_cast<uint32_t>(NextRand(&rng) % max_start_row) + 1;
    const uint32_t end_row = start_row + range_rows;
    const std::string lower =
        MakeDeltaKey(1, config.table_id, cuid, start_row, 0);
    const std::string upper =
        end_row > config.rows_per_cuid
            ? MakeDeltaKey(1, config.table_id, cuid + 1, 0, 0)
            : MakeDeltaKey(1, config.table_id, cuid, end_row, 0);
    result->range_scan_rows +=
        ScanDeltaRange(reader, ctx->delta_cf, read_options, lower, upper,
                       "random range scan iterator");
  }

  delete reader;
  result->range_scan_seconds = SecondsSince(start);
  result->range_scan_bytes_read = TickerCount(ctx, BYTES_READ) - before_bytes;
}

uint64_t GetIntPropertyOrZero(DB* db, ColumnFamilyHandle* cf,
                              const std::string& property) {
  uint64_t value = 0;
  if (!db->GetIntProperty(cf, property, &value)) {
    return 0;
  }
  return value;
}

uint64_t ExpectedVisibleRowsForCuid(const BenchConfig& config,
                                    uint64_t cuid) {
  if (config.workload == "simple") {
    return cuid <= MergedCuidCount(config) ? 0 : config.rows_per_cuid;
  }
  return IsLifecycleActiveCuid(config, cuid)
             ? RowsForPercent(config.rows_per_cuid,
                              config.lifecycle_concurrent_writer_percent)
             : 0;
}

void VerifyPointState(Transaction* reader, ColumnFamilyHandle* delta_cf,
                      const ReadOptions& read_options,
                      const std::string& key, const std::string& expected_value,
                      bool should_exist, const std::string& step) {
  std::string value;
  const Status status = reader->Get(read_options, delta_cf, key, &value);
  if (should_exist) {
    RequireOk(status, step + ".Get");
    RequireCondition(value == expected_value, step,
                     "unexpected visible value");
  } else {
    RequireCondition(status.IsNotFound(), step,
                     "expected key to be logically absent");
  }
}

void VerifyFinalState(const BenchConfig& config, BenchContext* ctx,
                      BenchResult* result) {
  if (!config.verify) {
    return;
  }

  const auto start = std::chrono::steady_clock::now();
  Transaction* reader = BeginTxn(ctx);
  const ReadOptions read_options = MakeReadOptions(
      CurrentReaderSnapshotCsn(ctx),
      ctx->oldest_xid_getter.GetOldestXid());

  for (uint64_t cuid = 1; cuid <= config.cuid_count; ++cuid) {
    const uint64_t expected_rows = ExpectedVisibleRowsForCuid(config, cuid);
    const uint64_t actual_rows =
        ScanWholeCUID(reader, ctx->delta_cf, read_options, config.table_id,
                      cuid, "verify.final_state.scan");
    RequireCondition(actual_rows == expected_rows, "verify.final_state.scan",
                     "unexpected visible row count for cuid=" +
                         std::to_string(cuid));
    ++result->verified_cuids;
    result->verified_visible_rows += actual_rows;
  }

  if (config.workload == "simple") {
    const uint64_t merged_cuids = MergedCuidCount(config);
    if (merged_cuids > 0) {
      VerifyPointState(reader, ctx->delta_cf, read_options,
                       MakeDeltaKey(1, config.table_id, 1, 1, 1),
                       std::string(), false,
                       "verify.simple.first_merged");
      VerifyPointState(reader, ctx->delta_cf, read_options,
                       MakeDeltaKey(1, config.table_id, merged_cuids, 1, 1),
                       std::string(), false,
                       "verify.simple.last_merged");
    }
    if (merged_cuids < config.cuid_count) {
      const uint64_t live_cuid = merged_cuids + 1;
      VerifyPointState(reader, ctx->delta_cf, read_options,
                       MakeDeltaKey(1, config.table_id, live_cuid, 1, 1),
                       MakeValue(live_cuid, 1, config.value_size), true,
                       "verify.simple.first_live");
      VerifyPointState(reader, ctx->delta_cf, read_options,
                       MakeDeltaKey(1, config.table_id, config.cuid_count, 1,
                                    1),
                       MakeValue(config.cuid_count, 1, config.value_size),
                       true, "verify.simple.last_live");
    }
  } else {
    VerifyPointState(reader, ctx->delta_cf, read_options,
                     MakeDeltaKey(1, config.table_id, 1, 1, 1),
                     std::string(), false,
                     "verify.lifecycle.first_retired_cuid_absent");
    const uint64_t active_count = LifecycleActiveCuidCount(config);
    if (active_count > 0) {
      const uint64_t first_active_cuid = config.cuid_count - active_count + 1;
      const uint32_t concurrent_rows_requested =
          RowsForPercent(config.rows_per_cuid,
                         config.lifecycle_concurrent_writer_percent);
      const uint32_t concurrent_rows =
          config.rows_per_cuid > RowsForPercent(config.rows_per_cuid,
                                                config.lifecycle_post_update_percent)
              ? std::min<uint32_t>(
                    concurrent_rows_requested,
                    (config.rows_per_cuid -
                     RowsForPercent(config.rows_per_cuid,
                                    config.lifecycle_post_update_percent)) /
                        2)
              : 0;
      if (concurrent_rows > 0) {
        const uint32_t late_group_a_start =
            config.rows_per_cuid - (2 * concurrent_rows) + 1;
        const uint32_t late_group_b_start =
            config.rows_per_cuid - concurrent_rows + 1;
        const uint32_t final_late_start =
            (config.lifecycle_update_merge_rounds % 2) == 1
                ? late_group_a_start
                : late_group_b_start;
        VerifyPointState(reader, ctx->delta_cf, read_options,
                         MakeDeltaKey(1, config.table_id, first_active_cuid,
                                      final_late_start, 1),
                         "late-" +
                             std::to_string(
                                 config.lifecycle_update_merge_rounds) +
                             "-" +
                             MakeValue(first_active_cuid, final_late_start,
                                       config.value_size),
                         true, "verify.lifecycle.first_active_cuid_visible");
        VerifyPointState(reader, ctx->delta_cf, read_options,
                         MakeDeltaKey(1, config.table_id, config.cuid_count,
                                      final_late_start, 1),
                         "late-" +
                             std::to_string(
                                 config.lifecycle_update_merge_rounds) +
                             "-" +
                             MakeValue(config.cuid_count, final_late_start,
                                       config.value_size),
                         true, "verify.lifecycle.last_active_cuid_visible");
      }
    } else {
      VerifyPointState(reader, ctx->delta_cf, read_options,
                       MakeDeltaKey(1, config.table_id, config.cuid_count, 1,
                                    1),
                       std::string(), false,
                       "verify.lifecycle.last_cuid_absent");
    }
  }

  delete reader;
  result->verify_seconds = SecondsSince(start);
}

void SortBarrierRecords(std::vector<GDCTJournalRecord>* records) {
  std::sort(records->begin(), records->end(),
            [](const GDCTJournalRecord& a, const GDCTJournalRecord& b) {
              if (a.key.cuid != b.key.cuid) return a.key.cuid < b.key.cuid;
              if (a.publish_csn != b.publish_csn) {
                return a.publish_csn < b.publish_csn;
              }
              if (a.publish_lsn != b.publish_lsn) {
                return a.publish_lsn < b.publish_lsn;
              }
              return a.scan_min_csn < b.scan_min_csn;
            });
}

void VerifyGDCTPersistenceAfterReopen(const BenchConfig& config,
                                      const std::string& db_path,
                                      BenchContext* ctx,
                                      BenchResult* result) {
  if (!config.verify || !config.verify_reopen) {
    return;
  }

  HotspotManager* hotspot_manager = GetHotspotManager(ctx);
  RequireCondition(hotspot_manager != nullptr, "verify.gdct.reopen",
                   "hotspot manager is null");
  auto before = hotspot_manager->GetDeleteTable().GetAllCommittedBarriers();
  for (const auto& record : before) {
    RequireCondition(record.scan_min_csn > 0, "verify.gdct.reopen",
                     "barrier scan_min_csn must be positive");
    RequireCondition(record.publish_csn > 0, "verify.gdct.reopen",
                     "barrier publish_csn must be positive");
    RequireCondition(record.publish_lsn > 0, "verify.gdct.reopen",
                     "barrier publish_lsn must be positive");
  }
  SortBarrierRecords(&before);

  const auto start = std::chrono::steady_clock::now();
  CloseDB(ctx);
  ReopenExistingDB(config, db_path, ctx);
  result->reopen_verify_seconds = SecondsSince(start);

  hotspot_manager = GetHotspotManager(ctx);
  RequireCondition(hotspot_manager != nullptr, "verify.gdct.reopen",
                   "hotspot manager after reopen is null");
  auto after = hotspot_manager->GetDeleteTable().GetAllCommittedBarriers();
  SortBarrierRecords(&after);
  result->reopened_barriers = after.size();
  RequireCondition(before.size() == after.size(), "verify.gdct.reopen",
                   "barrier count changed after reopen");
  for (size_t i = 0; i < before.size(); ++i) {
    RequireCondition(before[i].key.cuid == after[i].key.cuid,
                     "verify.gdct.reopen", "barrier cuid mismatch");
    RequireCondition(before[i].scan_min_csn == after[i].scan_min_csn,
                     "verify.gdct.reopen", "barrier scan_min_csn mismatch");
    RequireCondition(before[i].publish_csn == after[i].publish_csn,
                     "verify.gdct.reopen", "barrier publish_csn mismatch");
    RequireCondition(before[i].publish_lsn == after[i].publish_lsn,
                     "verify.gdct.reopen", "barrier publish_lsn mismatch");
  }

  if (config.workload == "simple") {
    const uint64_t merged_cuids = MergedCuidCount(config);
    if (merged_cuids < config.cuid_count) {
      GDCTKey sample_key;
      sample_key.cuid = merged_cuids + 1;
      RequireCondition(hotspot_manager->GetDeleteTable().IsTracked(sample_key),
                       "verify.gdct.reopen",
                       "live CUID lost tracking after reopen");
      RequireCondition(
          hotspot_manager->GetDeleteTable().GetRefCount(sample_key) > 0,
          "verify.gdct.reopen",
          "live CUID lost file_ref after reopen live sweep");
    }
  }
}

void CollectFinalStats(BenchContext* ctx, BenchResult* result) {
  std::vector<LiveFileMetaData> files;
  ctx->db->GetLiveFilesMetaData(&files);
  for (const auto& file : files) {
    if (file.column_family_name != "delta") {
      continue;
    }
    ++result->live_sst_files;
    result->live_sst_bytes += file.size;
    if (file.level == 0) {
      ++result->l0_files;
    }
  }

  result->estimate_live_data_size = GetIntPropertyOrZero(
      ctx->db, ctx->delta_cf, DB::Properties::kEstimateLiveDataSize);

  if (ctx->options.statistics) {
    result->wal_bytes = ctx->options.statistics->getTickerCount(WAL_FILE_BYTES);
    result->bytes_written =
        ctx->options.statistics->getTickerCount(BYTES_WRITTEN);
    result->bytes_read = ctx->options.statistics->getTickerCount(BYTES_READ);
    result->compact_read_bytes =
        ctx->options.statistics->getTickerCount(COMPACT_READ_BYTES);
    result->compact_write_bytes =
        ctx->options.statistics->getTickerCount(COMPACT_WRITE_BYTES);
  }
}

std::string JsonString(const std::string& value) {
  std::ostringstream oss;
  oss << '"';
  for (char c : value) {
    if (c == '"' || c == '\\') {
      oss << '\\';
    }
    oss << c;
  }
  oss << '"';
  return oss.str();
}

void PrintJsonResult(const BenchConfig& config, const BenchResult& result) {
  const double insert_rows_per_sec =
      result.insert_seconds > 0
          ? static_cast<double>(result.inserted_rows) / result.insert_seconds
          : 0;
  const double merge_rows_per_sec =
      result.merge_seconds > 0 ? static_cast<double>(result.merge_delete_rows) /
                                     result.merge_seconds
                               : 0;
  const double point_get_ops_per_sec =
      result.point_get_seconds > 0
          ? static_cast<double>(config.point_gets) / result.point_get_seconds
          : 0;

  std::cout << std::fixed << std::setprecision(3);
  std::cout << "{"
            << "\"mode\":" << JsonString(result.mode)
            << ",\"workload\":" << JsonString(result.workload)
            << ",\"verify_enabled\":"
            << (config.verify ? "true" : "false")
            << ",\"verify_seconds\":" << result.verify_seconds
            << ",\"verified_cuids\":" << result.verified_cuids
            << ",\"verified_visible_rows\":"
            << result.verified_visible_rows
            << ",\"verification_passed\":"
            << (result.verification_passed ? "true" : "false")
            << ",\"verify_reopen\":"
            << (config.verify_reopen ? "true" : "false")
            << ",\"reopen_verify_seconds\":" << result.reopen_verify_seconds
            << ",\"reopened_barriers\":" << result.reopened_barriers
            << ",\"cuid_count\":" << config.cuid_count
            << ",\"rows_per_cuid\":" << config.rows_per_cuid
            << ",\"merge_percent\":" << config.merge_percent
            << ",\"lifecycle_post_update_percent\":"
            << config.lifecycle_post_update_percent
            << ",\"lifecycle_final_update_percent\":"
            << config.lifecycle_final_update_percent
            << ",\"lifecycle_active_cuid_percent\":"
            << config.lifecycle_active_cuid_percent
            << ",\"lifecycle_update_merge_rounds\":"
            << config.lifecycle_update_merge_rounds
            << ",\"lifecycle_concurrent_writer_percent\":"
            << config.lifecycle_concurrent_writer_percent
            << ",\"simulate_merge_scan\":"
            << (config.simulate_merge_scan ? "true" : "false")
            << ",\"range_scan_ops\":" << config.range_scan_ops
            << ",\"range_scan_rows_per_op\":" << config.range_scan_rows
            << ",\"inserted_rows\":" << result.inserted_rows
            << ",\"merge_delete_rows\":" << result.merge_delete_rows
            << ",\"update_rows\":" << result.update_rows
            << ",\"lifecycle_txns\":" << result.lifecycle_txns
            << ",\"lifecycle_seconds\":" << result.lifecycle_seconds
            << ",\"insert_seconds\":" << result.insert_seconds
            << ",\"insert_rows_per_sec\":" << insert_rows_per_sec
            << ",\"flush_after_insert_seconds\":"
            << result.flush_after_insert_seconds
            << ",\"merge_seconds\":" << result.merge_seconds
            << ",\"merge_scan_seconds\":" << result.merge_scan_seconds
            << ",\"merge_scan_rows\":" << result.merge_scan_rows
            << ",\"merge_rows_per_sec\":" << merge_rows_per_sec
            << ",\"merge_txn_p50_us\":" << result.merge_txn_p50_us
            << ",\"merge_txn_p95_us\":" << result.merge_txn_p95_us
            << ",\"merge_txn_p99_us\":" << result.merge_txn_p99_us
            << ",\"flush_after_merge_seconds\":"
            << result.flush_after_merge_seconds
            << ",\"compact_seconds\":" << result.compact_seconds
            << ",\"point_get_seconds\":" << result.point_get_seconds
            << ",\"point_get_ops_per_sec\":" << point_get_ops_per_sec
            << ",\"point_get_p50_us\":" << result.point_get_p50_us
            << ",\"point_get_p95_us\":" << result.point_get_p95_us
            << ",\"point_get_p99_us\":" << result.point_get_p99_us
            << ",\"point_get_hits\":" << result.point_get_hits
            << ",\"point_get_misses\":" << result.point_get_misses
            << ",\"scan_seconds\":" << result.scan_seconds
            << ",\"scan_rows\":" << result.scan_rows
            << ",\"range_scan_seconds\":" << result.range_scan_seconds
            << ",\"range_scan_rows\":" << result.range_scan_rows
            << ",\"live_sst_files\":" << result.live_sst_files
            << ",\"live_sst_bytes\":" << result.live_sst_bytes
            << ",\"l0_files\":" << result.l0_files
            << ",\"estimate_live_data_size\":"
            << result.estimate_live_data_size
            << ",\"wal_bytes\":" << result.wal_bytes
            << ",\"bytes_written\":" << result.bytes_written
            << ",\"bytes_read\":" << result.bytes_read
            << ",\"merge_scan_bytes_read\":"
            << result.merge_scan_bytes_read
            << ",\"scan_bytes_read\":" << result.scan_bytes_read
            << ",\"range_scan_bytes_read\":"
            << result.range_scan_bytes_read
            << ",\"compact_read_bytes\":" << result.compact_read_bytes
            << ",\"compact_write_bytes\":" << result.compact_write_bytes
            << "}" << std::endl;
}

BenchResult RunOneMode(const BenchConfig& config, const std::string& mode) {
  BenchContext ctx;
  BenchResult result;
  result.mode = mode;
  result.workload = config.workload;

  const std::string db_path = config.db_root + "/" + config.workload + "/" +
                              mode;
  OpenFreshDB(config, db_path, &ctx);

  if (config.workload == "simple") {
    InsertBaseline(config, &ctx, &result);
    FlushDeltaCF(&ctx, &result.flush_after_insert_seconds);
    MergeDeleteWorkload(config, mode, &ctx, &result);
  } else {
    LifecycleWorkload(config, mode, &ctx, &result);
  }
  FlushDeltaCF(&ctx, &result.flush_after_merge_seconds);

  if (config.compact_after_merge) {
    CompactDeltaCF(&ctx, &result.compact_seconds);
  }

  PointGetWorkload(config, &ctx, &result);
  ScanWorkload(config, &ctx, &result);
  // for delta HUST
  RandomRangeScanWorkload(config, &ctx, &result);
  CollectFinalStats(&ctx, &result);
  if (mode == "gdct") {
    VerifyGDCTPersistenceAfterReopen(config, db_path, &ctx, &result);
  }
  VerifyFinalState(config, &ctx, &result);

  CloseDB(&ctx);
  if (config.destroy_after) {
    DestroyDB(db_path, ctx.options).PermitUncheckedError();
    std::filesystem::remove_all(db_path);
  }
  return result;
}

}  // namespace
}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  using namespace ROCKSDB_NAMESPACE;

  const BenchConfig config = ParseArgs(argc, argv);
  if (config.mode != "both" && config.mode != "tombstone" &&
      config.mode != "gdct") {
    std::cerr << "--mode must be both, tombstone, or gdct\n";
    return 1;
  }
  if (config.workload != "simple" && config.workload != "lifecycle") {
    std::cerr << "--workload must be simple or lifecycle\n";
    return 1;
  }

  if (config.mode == "both" || config.mode == "tombstone") {
    PrintJsonResult(config, RunOneMode(config, "tombstone"));
  }
  if (config.mode == "both" || config.mode == "gdct") {
    PrintJsonResult(config, RunOneMode(config, "gdct"));
  }

  return 0;
}

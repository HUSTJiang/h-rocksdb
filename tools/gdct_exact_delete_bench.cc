// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
// This source code is licensed under both the GPLv2 (found in the
// COPYING file in the root directory) and Apache 2.0 License
// (found in the LICENSE.Apache file in the root directory).

// One fresh database and one configuration per process; all timed rounds reuse
// that same database. The native/exact/marker modes change only the GDCT options
// and use ordinary GaussDB transactions, native WAL, and the same operations.

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <functional>
#include <iomanip>
#include <iostream>
#include <limits>
#include <map>
#include <memory>
#include <sstream>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include "rocksdb/db.h"
#include "rocksdb/gaussdb/all_versions_iterator.h"
#include "rocksdb/options.h"
#include "rocksdb/statistics.h"
#include "rocksdb/table_properties.h"
#include "rocksdb/utilities/transaction.h"
#include "rocksdb/utilities/transaction_db.h"
#include "utilities/transactions/gaussdb/gaussdb_txn_db.h"
#include "utilities/transactions/gaussdb/lsn_csn_log.h"

namespace ROCKSDB_NAMESPACE {
namespace {

using Clock = std::chrono::steady_clock;

struct Config {
  bool optimized = true;
  bool batch_markers = true;
  uint32_t tables = 2;
  uint32_t cus_per_table = 4;
  uint32_t rows = 4096;
  uint32_t rounds = 3;
  uint32_t duration_seconds = 0;
  uint32_t compact_every = 0;
  uint32_t validate_sample = 0;
  uint32_t value_size = 128;
  uint32_t offset_stride = 1;
  uint32_t read_repeats = 2;
  int64_t flush_threshold = 0;
  bool seed_flush = true;
  bool sync = false;
  bool keep_db = false;
  bool retain_history = true;
  bool interleaved = false;
  std::string scan_mode = "mixed";
  std::string eventseq_mode = "shared";
  std::string root = "/tmp";
  std::string progress_file;
};

void Check(const Status& status, const std::string& where) {
  if (!status.ok()) {
    throw std::runtime_error(where + ": " + status.ToString());
  }
}

void Require(bool condition, const std::string& message) {
  if (!condition) {
    throw std::runtime_error(message);
  }
}

template <typename F>
double Seconds(F&& work) {
  const auto start = Clock::now();
  work();
  return std::chrono::duration<double>(Clock::now() - start).count();
}

std::string JsonString(const std::string& text) {
  std::ostringstream out;
  out << '"';
  for (unsigned char c : text) {
    if (c == '"' || c == '\\') {
      out << '\\' << static_cast<char>(c);
    } else if (c < 32) {
      out << "\\u" << std::hex << std::setw(4) << std::setfill('0')
          << static_cast<unsigned>(c) << std::dec;
    } else {
      out << static_cast<char>(c);
    }
  }
  out << '"';
  return out.str();
}

uint64_t Number(const std::string& value) {
  Require(!value.empty() && value[0] != '-', "expected unsigned number");
  size_t used = 0;
  const uint64_t number = std::stoull(value, &used);
  Require(used == value.size(), "invalid number: " + value);
  return number;
}

bool Boolean(const std::string& value) {
  Require(value == "0" || value == "1", "boolean options require 0 or 1");
  return value == "1";
}

Config Parse(int argc, char** argv) {
  Config config;
  for (int i = 1; i < argc; ++i) {
    const std::string argument(argv[i]);
    const size_t equal = argument.find('=');
    Require(argument.rfind("--", 0) == 0 && equal != std::string::npos,
            "use --name=value arguments (or --help)");
    const std::string name = argument.substr(2, equal - 2);
    const std::string value = argument.substr(equal + 1);
    if (name == "optimized") {
      config.optimized = Boolean(value);
    } else if (name == "batch-markers") {
      config.batch_markers = Boolean(value);
    } else if (name == "seed-flush") {
      config.seed_flush = Boolean(value);
    } else if (name == "sync") {
      config.sync = Boolean(value);
    } else if (name == "keep-db") {
      config.keep_db = Boolean(value);
    } else if (name == "retain-history") {
      config.retain_history = Boolean(value);
    } else if (name == "interleaved") {
      config.interleaved = Boolean(value);
    } else if (name == "root") {
      config.root = value;
    } else if (name == "progress-file") {
      config.progress_file = value;
    } else if (name == "scan-mode") {
      Require(value == "mixed" || value == "allversions",
              "scan-mode must be mixed or allversions");
      config.scan_mode = value;
    } else if (name == "eventseq-mode") {
      Require(value == "shared" || value == "per-row",
              "eventseq-mode must be shared or per-row");
      config.eventseq_mode = value;
    } else if (name == "flush-threshold") {
      const uint64_t threshold = Number(value);
      Require(threshold <= static_cast<uint64_t>(INT64_MAX),
              "flush-threshold too large");
      config.flush_threshold = static_cast<int64_t>(threshold);
    } else {
      const uint64_t number = Number(value);
      Require(number > 0 && number <= UINT32_MAX,
              "count options must be positive 32-bit integers");
      const uint32_t count = static_cast<uint32_t>(number);
      if (name == "tables") {
        config.tables = count;
      } else if (name == "cus-per-table") {
        config.cus_per_table = count;
      } else if (name == "rows") {
        config.rows = count;
      } else if (name == "rounds") {
        config.rounds = count;
      } else if (name == "duration-seconds") {
        config.duration_seconds = count;
      } else if (name == "compact-every") {
        config.compact_every = count;
      } else if (name == "validate-sample") {
        config.validate_sample = count;
      } else if (name == "value-size") {
        config.value_size = count;
      } else if (name == "offset-stride") {
        config.offset_stride = count;
      } else if (name == "read-repeats") {
        config.read_repeats = count;
      } else {
        throw std::runtime_error("unknown option: " + name);
      }
    }
  }
  Require(uint64_t{config.rows - 1} * config.offset_stride <= UINT32_MAX,
          "offset range exceeds uint32");
  Require(config.cus_per_table < UINT32_MAX, "too many CUs");
  return config;
}

void AppendBigEndian(std::string* key, uint64_t value, unsigned bytes) {
  for (unsigned i = bytes; i > 0; --i) {
    key->push_back(static_cast<char>(value >> (8 * (i - 1))));
  }
}

std::string Prefix(uint32_t table, uint64_t cuid) {
  std::string key;
  AppendBigEndian(&key, 1, 4);
  AppendBigEndian(&key, table, 4);
  AppendBigEndian(&key, cuid, 8);
  return key;
}

std::string Key(uint32_t table, uint64_t cuid, uint32_t offset,
                uint64_t eventseq) {
  std::string key = Prefix(table, cuid);
  AppendBigEndian(&key, offset, 4);
  AppendBigEndian(&key, eventseq, 8);
  return key;
}

std::string CuKey(uint32_t table, uint64_t cuid) {
  return "cu/" + std::to_string(table) + "/" + std::to_string(cuid);
}

std::string Value(const Config& config, uint32_t round) {
  std::string value(config.value_size, static_cast<char>('a' + round % 26));
  value[0] = static_cast<char>(round & 255);
  return value;
}

struct MemStats {
  uint64_t delta_memtable_bytes = 0;
  uint64_t all_cf_memtable_bytes = 0;
  uint64_t codec_bytes = 0;
  uint64_t codec_deletes = 0;
  uint64_t codec_groups = 0;
  uint64_t persistent_bytes = 0;
  uint64_t persistent_deletes = 0;
  std::string fallback_reason;
};

struct RoundStats {
  uint32_t round = 0;
  double seed_seconds = 0;
  double seed_flush_seconds = 0;
  double full_scan_seconds = 0;
  double cu_write_seconds = 0;
  double delete_stage_seconds = 0;
  double commit_seconds = 0;
  double merge_seconds = 0;
  double point_read_seconds = 0;
  double multiget_seconds = 0;
  double iterator_seconds = 0;
  double allversions_seconds = 0;
  double flush_seconds = 0;
  double compaction_seconds = 0;
  double validation_seconds = 0;
  double elapsed_seconds = 0;
  double round_seconds = 0;
  std::vector<double> cu_merge_seconds;
  uint64_t deleted_rows = 0;
  uint64_t point_queries = 0;
  uint64_t multiget_queries = 0;
  uint64_t allversions_live = 0;
  uint64_t allversions_deleted = 0;
  uint64_t checksum = 0;
  MemStats before_seed_flush;
  MemStats before_delete;
  MemStats after_delete;
  MemStats after_flush;
  MemStats after_compact;
  uint64_t delta_sst_deletions = 0;
  uint64_t wal_bytes = 0;
  uint64_t flush_write_bytes = 0;
  uint64_t compact_read_bytes = 0;
  uint64_t compact_write_bytes = 0;
  uint64_t live_sst_bytes = 0;
  uint64_t manifest_bytes = 0;
  uint64_t live_wal_bytes = 0;
  uint64_t latest_sequence = 0;
  uint64_t oldest_sequence = 0;
};

class Bench {
 public:
  Bench(const Config& config, std::string path)
      : config_(config), path_(std::move(path)) {
    options_.create_if_missing = true;
    options_.create_missing_column_families = true;
    options_.write_wal_to_xlog = false;
    options_.write_manifest_to_xlog = false;
    options_.write_buffer_size = 128ULL << 20;
    options_.target_file_size_base = 8ULL << 20;
    options_.max_background_jobs = 2;
    options_.disable_auto_compactions = true;
    options_.compression = kNoCompression;
    options_.statistics = CreateDBStatistics();
    options_.merge_operator.reset();
    options_.txndb_keep_min_log_policy = TxnDBKeepMinLogPolicy::kDoNotKeepLog;
    txn_options_.write_policy = GAUSSDB;
    txn_options_.default_write_batch_flush_threshold = config_.flush_threshold;
    txn_options_.transaction_lock_timeout = 1000;
    txn_options_.default_lock_timeout = 1000;
    txn_options_.get_oldest_xid_callback = [this]() {
      return config_.retain_history ? Xid{1} : oldest_xid_;
    };
    txn_options_.rollback_deletion_type_callback =
        [](TransactionDB*, ColumnFamilyHandle*, const Slice&) { return false; };
    txn_options_.interrupt_callback = []() { return false; };
  }

  ~Bench() { Close(); }

  void Open() {
    ColumnFamilyOptions delta_options(options_);
    delta_options.delta_options.enable_gdct_delete_fast_path = config_.optimized;
    delta_options.delta_options.enable_gdct_batch_markers = config_.batch_markers;
    std::vector<ColumnFamilyDescriptor> descriptors = {
        {kDefaultColumnFamilyName, ColumnFamilyOptions(options_)},
        {"delta", delta_options}};
    Check(TransactionDB::Open(options_, txn_options_, path_, descriptors,
                              &handles_, &db_),
          "open transaction database");
  }

  void Close() {
    for (auto* handle : handles_) {
      delete handle;
    }
    handles_.clear();
    delete db_;
    db_ = nullptr;
  }

  std::unique_ptr<Transaction> Begin() {
    WriteOptions write;
    write.sync = config_.sync;
    TransactionOptions transaction;
    transaction.write_batch_flush_threshold = config_.flush_threshold;
    std::unique_ptr<Transaction> txn(db_->BeginTransaction(write, transaction));
    Require(txn != nullptr, "BeginTransaction returned null");
    const Xid xid = next_xid_++;
    oldest_xid_ = xid;
    Check(txn->SetName(std::to_string(xid)), "name transaction");
    return txn;
  }

  void Commit(Transaction* txn) {
    Check(txn->CommitWithCsn(next_csn_++), "commit transaction");
    oldest_xid_ = next_xid_;
  }

  ReadOptions Read() const {
    ReadOptions read;
    read.snapshot_csn = next_csn_;
    read.xmin = config_.retain_history ? Xid{1} : oldest_xid_;
    return read;
  }

  MemStats Memory() const {
    MemStats result;
    Require(db_->GetIntProperty(handles_[1], "rocksdb.cur-size-all-mem-tables",
                                &result.delta_memtable_bytes),
            "missing delta memtable memory property");
    Require(db_->GetAggregatedIntProperty("rocksdb.cur-size-all-mem-tables",
                                          &result.all_cf_memtable_bytes),
            "missing aggregate memtable memory property");
    std::map<std::string, std::string> stats;
    Require(db_->GetMapProperty(handles_[1], "rocksdb.gdct-delete-stats", &stats),
            "missing GDCT compression counters");
    result.codec_bytes = Number(stats.at("storage_bytes"));
    result.codec_deletes = Number(stats.at("delete_count"));
    result.codec_groups = Number(stats.at("logical_groups"));
    result.persistent_bytes = Number(stats.at("persistent_storage_bytes"));
    result.persistent_deletes = Number(stats.at("persistent_delete_count"));
    result.fallback_reason = stats.at("fallback_reason");
    Require(stats.at("enabled") == (config_.optimized ? "1" : "0"),
            "compression gate does not match requested mode");
    return result;
  }

  uint64_t Ticker(Tickers ticker) const {
    return options_.statistics->getTickerCount(ticker);
  }

  void SeedSentinels() {
    auto txn = Begin();
    for (uint32_t table = 1; table <= config_.tables; ++table) {
      sentinels_.push_back(Key(table, uint64_t{config_.cus_per_table} + 1, 0, 1));
      Check(txn->Put(handles_[1], sentinels_.back(), "retained"), "put sentinel");
    }
    Commit(txn.get());
    Check(db_->Flush(FlushOptions(), handles_[1]), "flush sentinels");
  }

  struct Selected {
    std::vector<std::string> keys;
    std::string cu_value;
  };

  static void CheckScanStatus(const Status& status) {
    if (status.IsAborted() &&
        status.ToString().find("Out of range") != std::string::npos) {
      return;
    }
    Check(status, "scan iterator");
  }

  bool IsLive(const VersionEntry& entry) const {
    Require(entry.xmin_type == SequenceType::CSN,
            "unexpected uncommitted creator in sequential workload");
    Require(entry.xmax_type != SequenceType::XID,
            "unexpected pending delete in sequential workload");
    return entry.xmin < next_csn_ &&
           (entry.xmax_type == SequenceType::UNKNOWN || entry.xmax >= next_csn_);
  }

  Selected FullScan(uint32_t table, uint64_t cuid, bool all_versions) {
    Selected selected;
    selected.keys.reserve(config_.rows);
    selected.cu_value.reserve(size_t{config_.rows} * config_.value_size);
    const std::string lower = Prefix(table, cuid);
    const std::string upper = Prefix(table, cuid + 1);
    const Slice lower_slice(lower), upper_slice(upper);
    ReadOptions read = Read();
    read.iterate_lower_bound = &lower_slice;
    read.iterate_upper_bound = &upper_slice;
    if (all_versions) {
      std::unique_ptr<AllVersionsIterator> iterator(
          db_->GetAllVersionsForDelta(read, handles_[1]));
      Require(iterator != nullptr, "null AllVersions iterator");
      for (iterator->SeekToFirst(); iterator->Valid(); iterator->Next()) {
        const VersionEntry entry = iterator->Entry();
        if (IsLive(entry)) {
          selected.keys.push_back(entry.key.ToString());
          selected.cu_value.append(entry.value.data(), entry.value.size());
        }
      }
      CheckScanStatus(iterator->status());
    } else {
      auto reader = Begin();
      read.xmin = config_.retain_history ? Xid{1} : oldest_xid_;
      std::unique_ptr<Iterator> iterator(reader->GetIterator(read, handles_[1]));
      for (iterator->SeekToFirst(); iterator->Valid(); iterator->Next()) {
        selected.keys.push_back(iterator->key().ToString());
        selected.cu_value.append(iterator->value().data(), iterator->value().size());
      }
      Check(iterator->status(), "MVCC full scan");
    }
    return selected;
  }

  // Update merge pre-advances the iterator before deleting the returned row,
  // matching DirtyScanGetNext / HtapMergeCleanRow in the supplied caller. A
  // threshold of one makes each Delete reach the mutable memtable immediately.
  Selected ScanAndDelete(uint32_t table, uint64_t cuid, Transaction* txn,
                         RoundStats* stats) {
    Selected selected;
    selected.keys.reserve(config_.rows);
    selected.cu_value.reserve(size_t{config_.rows} * config_.value_size);
    const std::string lower = Prefix(table, cuid);
    const std::string upper = Prefix(table, cuid + 1);
    const Slice lower_slice(lower), upper_slice(upper);
    ReadOptions read = Read();
    read.iterate_lower_bound = &lower_slice;
    read.iterate_upper_bound = &upper_slice;
    double delete_seconds = 0;
    const double scan_and_delete_seconds = Seconds([&]() {
      if (config_.scan_mode == "allversions") {
        std::unique_ptr<AllVersionsIterator> iterator(
            db_->GetAllVersionsForDelta(read, handles_[1]));
        Require(iterator != nullptr, "null interleaved AllVersions iterator");
        iterator->SeekToFirst();
        while (iterator->Valid()) {
          const VersionEntry entry = iterator->Entry();
          if (!IsLive(entry)) {
            iterator->Next();
            continue;
          }
          selected.keys.push_back(entry.key.ToString());
          selected.cu_value.append(entry.value.data(), entry.value.size());
          iterator->Next();
          delete_seconds += Seconds([&]() {
            Check(txn->Delete(handles_[1], selected.keys.back()),
                  "interleaved delta Delete");
          });
        }
        CheckScanStatus(iterator->status());
      } else {
        std::unique_ptr<Iterator> iterator(txn->GetIterator(read, handles_[1]));
        iterator->SeekToFirst();
        while (iterator->Valid()) {
          selected.keys.push_back(iterator->key().ToString());
          selected.cu_value.append(iterator->value().data(), iterator->value().size());
          iterator->Next();
          delete_seconds += Seconds([&]() {
            Check(txn->Delete(handles_[1], selected.keys.back()),
                  "interleaved delta Delete");
          });
        }
        Check(iterator->status(), "interleaved MVCC iterator");
      }
    });
    stats->delete_stage_seconds += delete_seconds;
    stats->full_scan_seconds += scan_and_delete_seconds - delete_seconds;
    return selected;
  }

  RoundStats Round(uint32_t round) {
    const auto round_start = Clock::now();
    RoundStats stats;
    stats.round = round;
    last_round_ = round;
    const uint64_t initial_wal = Ticker(WAL_FILE_BYTES);
    const uint64_t initial_flush = Ticker(FLUSH_WRITE_BYTES);
    const uint64_t initial_compact_read = Ticker(COMPACT_READ_BYTES);
    const uint64_t initial_compact_write = Ticker(COMPACT_WRITE_BYTES);
    const std::string value = Value(config_, round);
    std::vector<std::string> round_keys;
    round_keys.reserve(size_t{config_.tables} * config_.cus_per_table * config_.rows);
    stats.seed_seconds = Seconds([&]() {
      for (uint32_t table = 1; table <= config_.tables; ++table) {
        for (uint64_t cuid = 1; cuid <= config_.cus_per_table; ++cuid) {
          auto txn = Begin();
          for (uint32_t row = 0; row < config_.rows; ++row) {
            const uint64_t eventseq = config_.eventseq_mode == "shared"
                                          ? uint64_t{round} + 1
                                          : uint64_t{round} * config_.rows + row + 1;
            round_keys.push_back(Key(table, cuid, row * config_.offset_stride,
                                     eventseq));
            Check(txn->Put(handles_[1], round_keys.back(), value), "seed delta");
          }
          Commit(txn.get());
        }
      }
    });
    stats.before_seed_flush = Memory();
    if (config_.seed_flush) {
      stats.seed_flush_seconds = Seconds([&]() {
        Check(db_->Flush(FlushOptions(), handles_[1]), "flush seeded rows");
      });
    }
    stats.before_delete = Memory();
    stats.merge_seconds = Seconds([&]() {
      for (uint32_t table = 1; table <= config_.tables; ++table) {
        for (uint64_t cuid = 1; cuid <= config_.cus_per_table; ++cuid) {
          const auto merge_start = Clock::now();
          Selected selected;
          std::unique_ptr<Transaction> txn;
          const bool interleaved = config_.interleaved && round != 0;
          if (interleaved) {
            txn = Begin();
            selected = ScanAndDelete(table, cuid, txn.get(), &stats);
          } else {
            stats.full_scan_seconds += Seconds([&]() {
              selected = FullScan(table, cuid,
                                  round == 0 || config_.scan_mode == "allversions");
            });
            txn = Begin();
          }
          Require(selected.keys.size() == config_.rows,
                  "merge selected unexpected number of rows");
          Require(selected.cu_value.size() == size_t{config_.rows} * config_.value_size,
                  "merge selected unexpected value bytes");
          stats.cu_write_seconds += Seconds([&]() {
            Check(txn->Put(handles_[0], CuKey(table, cuid), selected.cu_value),
                  "write merged CU");
          });
          if (!interleaved) {
            stats.delete_stage_seconds += Seconds([&]() {
              for (const auto& key : selected.keys) {
                Check(txn->Delete(handles_[1], key), "delete merged delta row");
              }
            });
          }
          stats.commit_seconds += Seconds([&]() { Commit(txn.get()); });
          stats.deleted_rows += selected.keys.size();
          stats.cu_merge_seconds.push_back(
              std::chrono::duration<double>(Clock::now() - merge_start).count());
        }
      }
    });
    stats.after_delete = Memory();
    // An asynchronous GC pass can erase older generations while this round
    // runs. Its seed SST is still live (automatic compaction is disabled), so
    // all current-round logical deletions must remain represented.
    Require(config_.optimized
                ? stats.after_delete.codec_deletes >= stats.deleted_rows &&
                      stats.after_delete.codec_deletes <=
                          stats.before_delete.codec_deletes + stats.deleted_rows
                : stats.after_delete.codec_deletes == 0,
            "compressed delete count does not cover the current round");
    ReadMetrics(round_keys, &stats);
    const std::vector<std::string> validation_keys = ValidationKeys(round_keys);
    stats.validation_seconds +=
        Seconds([&]() { ValidateDeleted(validation_keys); });
    all_deleted_.insert(all_deleted_.end(), validation_keys.begin(),
                        validation_keys.end());
    stats.flush_seconds = Seconds([&]() {
      Check(db_->Flush(FlushOptions(), handles_), "flush after merge");
    });
    stats.after_flush = Memory();
    TablePropertiesCollection properties;
    Check(db_->GetPropertiesOfAllTables(handles_[1], &properties),
          "read delta SST properties");
    for (const auto& item : properties) {
      stats.delta_sst_deletions += item.second->num_deletions;
    }
    if (config_.optimized) {
      Require(stats.delta_sst_deletions == 0,
              "logical delta deletes expanded into data SST tombstones");
      // Flush installation may also reclaim older logical deletions whose
      // covered data has disappeared. Current reads and the subsequent
      // reopen check verify persistence without assuming append-only GDCT.
      Require(stats.after_flush.persistent_deletes <=
                  stats.after_delete.codec_deletes,
              "flush unexpectedly duplicated exact GDCT deletes");
    }
    stats.validation_seconds +=
        Seconds([&]() { ValidateDeleted(validation_keys); });
    if (config_.compact_every != 0 &&
        (round + 1) % config_.compact_every == 0) {
      stats.compaction_seconds = Compact();
      stats.validation_seconds +=
          Seconds([&]() { ValidateDeleted(validation_keys); });
    }
    stats.after_compact = Memory();
    const auto disk = LiveDiskBytes();
    stats.live_wal_bytes = disk.wal;
    stats.live_sst_bytes = disk.sst;
    stats.manifest_bytes = disk.manifest;
    stats.latest_sequence = db_->GetLatestSequenceNumber();
    stats.oldest_sequence =
        static_cast<GaussdbTxnDB*>(db_)->GetOldestSequenceNumber();
    stats.wal_bytes = Ticker(WAL_FILE_BYTES) - initial_wal;
    stats.flush_write_bytes = Ticker(FLUSH_WRITE_BYTES) - initial_flush;
    stats.compact_read_bytes = Ticker(COMPACT_READ_BYTES) - initial_compact_read;
    stats.compact_write_bytes = Ticker(COMPACT_WRITE_BYTES) - initial_compact_write;
    stats.round_seconds =
        std::chrono::duration<double>(Clock::now() - round_start).count();
    return stats;
  }

  std::vector<std::string> ValidationKeys(
      const std::vector<std::string>& keys) const {
    if (config_.validate_sample == 0 || keys.size() <= config_.validate_sample) {
      return keys;
    }
    std::vector<std::string> sampled;
    sampled.reserve(config_.validate_sample + 1);
    for (size_t i = 0; i < config_.validate_sample; ++i) {
      sampled.push_back(keys[i * keys.size() / config_.validate_sample]);
    }
    sampled.push_back(keys.back());
    return sampled;
  }

  void ReadMetrics(const std::vector<std::string>& deleted, RoundStats* stats) {
    std::vector<std::string> samples;
    const size_t stride = std::max<size_t>(1, deleted.size() / 256);
    for (size_t i = 0; i < deleted.size(); i += stride) {
      samples.push_back(deleted[i]);
    }
    samples.insert(samples.end(), sentinels_.begin(), sentinels_.end());
    const uint64_t expected_hits = uint64_t{config_.read_repeats} * sentinels_.size();
    const uint64_t expected_misses = uint64_t{config_.read_repeats} *
                                   (samples.size() - sentinels_.size());
    auto reader = Begin();
    ReadOptions read = Read();
    uint64_t hits = 0;
    uint64_t misses = 0;
    stats->point_read_seconds = Seconds([&]() {
      for (uint32_t repeat = 0; repeat < config_.read_repeats; ++repeat) {
        for (const auto& key : samples) {
          std::string result;
          const Status status = reader->Get(read, handles_[1], key, &result);
          if (status.ok()) {
            ++hits;
            stats->checksum += result.size();
          } else if (status.IsNotFound()) {
            ++misses;
          } else {
            Check(status, "point read");
          }
        }
      }
    });
    Require(hits == expected_hits && misses == expected_misses,
            "point-read result count mismatch");
    stats->point_queries = hits + misses;
    std::vector<Slice> slices;
    for (const auto& key : samples) {
      slices.emplace_back(key);
    }
    std::vector<ColumnFamilyHandle*> cfs(samples.size(), handles_[1]);
    hits = misses = 0;
    stats->multiget_seconds = Seconds([&]() {
      for (uint32_t repeat = 0; repeat < config_.read_repeats; ++repeat) {
        std::vector<std::string> values;
        const auto statuses = reader->MultiGet(read, cfs, slices, &values);
        for (size_t i = 0; i < statuses.size(); ++i) {
          if (statuses[i].ok()) {
            ++hits;
            stats->checksum += values[i].size();
          } else if (statuses[i].IsNotFound()) {
            ++misses;
          } else {
            Check(statuses[i], "MultiGet");
          }
        }
      }
    });
    Require(hits == expected_hits && misses == expected_misses,
            "MultiGet result count mismatch");
    stats->multiget_queries = hits + misses;
    uint64_t rows = 0;
    stats->iterator_seconds = Seconds([&]() {
      for (uint32_t repeat = 0; repeat < config_.read_repeats; ++repeat) {
        std::unique_ptr<Iterator> iterator(reader->GetIterator(read, handles_[1]));
        for (iterator->SeekToFirst(); iterator->Valid(); iterator->Next()) {
          ++rows;
          stats->checksum += iterator->key().size() + iterator->value().size();
        }
        Check(iterator->status(), "post-merge iterator");
      }
    });
    Require(rows == expected_hits, "post-merge iterator row count mismatch");
    stats->allversions_seconds = Seconds([&]() {
      for (uint32_t repeat = 0; repeat < config_.read_repeats; ++repeat) {
        std::unique_ptr<AllVersionsIterator> iterator(
            db_->GetAllVersionsForDelta(read, handles_[1]));
        Require(iterator != nullptr, "null AllVersions iterator");
        for (iterator->SeekToFirst(); iterator->Valid(); iterator->Next()) {
          const VersionEntry entry = iterator->Entry();
          if (IsLive(entry)) {
            ++stats->allversions_live;
          } else {
            Require(entry.xmax_type == SequenceType::CSN,
                    "historical version has no committed deletion");
            ++stats->allversions_deleted;
          }
          stats->checksum += entry.key.size() + entry.value.size();
        }
        CheckScanStatus(iterator->status());
      }
    });
    Require(stats->allversions_live == expected_hits,
            "AllVersions live row count mismatch");
    if (config_.retain_history) {
      Require(stats->allversions_deleted >=
                  uint64_t{config_.read_repeats} * deleted.size(),
              "AllVersions omitted current-round deletion history");
    }
  }

  void ValidateDeleted(const std::vector<std::string>& keys) {
    auto reader = Begin();
    const ReadOptions read = Read();
    for (const auto& key : keys) {
      std::string value;
      const Status status = reader->Get(read, handles_[1], key, &value);
      Require(status.IsNotFound(), "deleted key survived: " + status.ToString());
    }
    for (const auto& key : sentinels_) {
      std::string value;
      Check(reader->Get(read, handles_[1], key, &value), "read retained sentinel");
      Require(value == "retained", "retained sentinel value mismatch");
    }
  }

  double Compact() {
    return Seconds([&]() {
      CompactRangeOptions compact;
      compact.bottommost_level_compaction = BottommostLevelCompaction::kForce;
      Check(db_->CompactRange(compact, handles_[1], nullptr, nullptr),
            "compact delta CF");
    });
  }

  void ValidateReopen() {
    ValidateDeleted(all_deleted_);
    std::unique_ptr<LogFile> log;
    Check(db_->GetCurrentWalFile(&log), "current WAL");
    uint64_t redo = log->LogNumber();
    Check(db_->Checkpoint(&redo, handles_), "checkpoint before reopen");
    Close();
    Open();
    ValidateDeleted(all_deleted_);
    auto reader = Begin();
    const ReadOptions read = Read();
    const std::string row_value = Value(config_, last_round_);
    std::string expected;
    expected.reserve(size_t{config_.rows} * config_.value_size);
    for (uint32_t row = 0; row < config_.rows; ++row) {
      expected += row_value;
    }
    for (uint32_t table = 1; table <= config_.tables; ++table) {
      for (uint64_t cuid = 1; cuid <= config_.cus_per_table; ++cuid) {
        std::string actual;
        Check(reader->Get(read, handles_[0], CuKey(table, cuid), &actual),
              "reopened CU read");
        Require(actual == expected, "reopened CU value mismatch");
      }
    }
  }

  struct DiskBytes {
    uint64_t wal = 0;
    uint64_t sst = 0;
    uint64_t manifest = 0;
    uint64_t other = 0;
  };

  DiskBytes LiveDiskBytes() {
    DiskBytes result;
    Check(db_->FlushWAL(false), "flush WAL buffers before accounting");
    VectorLogPtr logs;
    Check(db_->GetSortedWalFiles(logs), "list WAL files");
    for (const auto& log : logs) {
      result.wal += log->SizeFileBytes();
    }
    std::vector<LiveFileMetaData> files;
    db_->GetLiveFilesMetaData(&files);
    for (const auto& file : files) {
      result.sst += file.size;
    }
    // GDCT payloads are persisted in MANIFEST. Report that footprint
    // explicitly as well as the RocksDB flush/compaction I/O tickers.
    for (const auto& entry : std::filesystem::recursive_directory_iterator(path_)) {
      if (!entry.is_regular_file()) {
        continue;
      }
      const std::string name = entry.path().filename().string();
      if (name.compare(0, 9, "MANIFEST-") == 0) {
        result.manifest += entry.file_size();
      } else if (entry.path().extension() != ".sst" &&
                 entry.path().extension() != ".log") {
        // Includes transaction status files, options, and diagnostic logs.
        result.other += entry.file_size();
      }
    }
    return result;
  }

 private:
  const Config& config_;
  std::string path_;
  Options options_;
  TransactionDBOptions txn_options_;
  TransactionDB* db_ = nullptr;
  std::vector<ColumnFamilyHandle*> handles_;
  Xid next_xid_ = 10;
  Xid oldest_xid_ = 10;
  CommitSequenceNumber next_csn_ = COMMITSEQNO_FIRST_NORMAL;
  std::vector<std::string> sentinels_;
  std::vector<std::string> all_deleted_;
  uint32_t last_round_ = 0;
};

void PrintMemory(const MemStats& stats, std::ostream& out = std::cout) {
  out << "{\"delta_memtable_bytes\":" << stats.delta_memtable_bytes
            << ",\"all_cf_memtable_bytes\":" << stats.all_cf_memtable_bytes
            << ",\"codec_bytes\":" << stats.codec_bytes
            << ",\"codec_deletes\":" << stats.codec_deletes
            << ",\"codec_groups\":" << stats.codec_groups
            << ",\"persistent_bytes\":" << stats.persistent_bytes
            << ",\"persistent_deletes\":" << stats.persistent_deletes
            << ",\"delta_state_bytes\":"
            << stats.delta_memtable_bytes + stats.persistent_bytes
            << ",\"fallback_reason\":" << JsonString(stats.fallback_reason) << '}';
}

void PrintRound(const RoundStats& stats, std::ostream& out = std::cout) {
  out << "{\"round\":" << stats.round
            << ",\"seed_seconds\":" << stats.seed_seconds
            << ",\"seed_flush_seconds\":" << stats.seed_flush_seconds
            << ",\"full_scan_seconds\":" << stats.full_scan_seconds
            << ",\"cu_write_seconds\":" << stats.cu_write_seconds
            << ",\"delete_stage_seconds\":" << stats.delete_stage_seconds
            << ",\"commit_seconds\":" << stats.commit_seconds
            << ",\"merge_seconds\":" << stats.merge_seconds
            << ",\"point_read_seconds\":" << stats.point_read_seconds
            << ",\"multiget_seconds\":" << stats.multiget_seconds
            << ",\"iterator_seconds\":" << stats.iterator_seconds
            << ",\"allversions_seconds\":" << stats.allversions_seconds
            << ",\"flush_seconds\":" << stats.flush_seconds
            << ",\"compaction_seconds\":" << stats.compaction_seconds
            << ",\"validation_seconds\":" << stats.validation_seconds
            << ",\"elapsed_seconds\":" << stats.elapsed_seconds
            << ",\"round_seconds\":" << stats.round_seconds
            << ",\"deleted_rows\":" << stats.deleted_rows
            << ",\"point_queries\":" << stats.point_queries
            << ",\"multiget_queries\":" << stats.multiget_queries
            << ",\"allversions_live\":" << stats.allversions_live
            << ",\"allversions_deleted\":" << stats.allversions_deleted
            << ",\"checksum\":" << stats.checksum
            << ",\"wal_bytes_written\":" << stats.wal_bytes
            << ",\"flush_bytes_written\":" << stats.flush_write_bytes
            << ",\"compact_bytes_read\":" << stats.compact_read_bytes
            << ",\"compact_bytes_written\":" << stats.compact_write_bytes
            << ",\"live_sst_bytes\":" << stats.live_sst_bytes
            << ",\"manifest_bytes\":" << stats.manifest_bytes
            << ",\"live_wal_bytes\":" << stats.live_wal_bytes
            << ",\"latest_sequence\":" << stats.latest_sequence
            << ",\"oldest_sequence\":" << stats.oldest_sequence
            << ",\"delta_sst_deletions\":" << stats.delta_sst_deletions
            << ",\"before_seed_flush\":";
  PrintMemory(stats.before_seed_flush, out);
  out << ",\"before_delete\":";
  PrintMemory(stats.before_delete, out);
  out << ",\"after_delete\":";
  PrintMemory(stats.after_delete, out);
  out << ",\"after_flush\":";
  PrintMemory(stats.after_flush, out);
  out << ",\"after_compact\":";
  PrintMemory(stats.after_compact, out);
  out << ",\"cu_merge_seconds\":[";
  for (size_t i = 0; i < stats.cu_merge_seconds.size(); ++i) {
    if (i != 0) {
      out << ',';
    }
    out << stats.cu_merge_seconds[i];
  }
  out << ']';
  out << '}';
}

int Run(int argc, char** argv) {
  if (argc == 2 && std::string(argv[1]) == "--help") {
    std::cout << "gdct_exact_delete_bench --optimized=0|1 --batch-markers=0|1 --tables=2 "
                 "--cus-per-table=4 --rows=4096 --rounds=3 --value-size=128 "
                 "--flush-threshold=0|1|65536 --offset-stride=1|8 "
                 "--seed-flush=1|0 --read-repeats=2 --sync=0|1 "
                 "--scan-mode=mixed|allversions --retain-history=1|0 "
                 "--interleaved=0|1 "
                 "--eventseq-mode=shared|per-row "
                 "--duration-seconds=90 --compact-every=4 "
                 "--validate-sample=256 --progress-file=/tmp/progress.jsonl "
                 "--root=/tmp --keep-db=0|1\n";
    return 0;
  }
  std::string path;
  try {
    const Config config = Parse(argc, argv);
    Require(std::filesystem::is_directory(config.root), "root must exist");
    std::string pattern = config.root + "/gdct-exact-delete-XXXXXX";
    std::vector<char> name(pattern.begin(), pattern.end());
    name.push_back('\0');
    Require(mkdtemp(name.data()) != nullptr, "mkdtemp failed");
    path = name.data();
    Bench bench(config, path);
    bench.Open();
    bench.SeedSentinels();
    std::ofstream progress;
    if (!config.progress_file.empty()) {
      Require(!std::filesystem::exists(config.progress_file),
              "progress-file already exists");
      progress.open(config.progress_file);
      Require(progress.good(), "cannot open progress-file");
      progress << std::setprecision(9);
    }
    std::vector<RoundStats> rounds;
    const auto workload_start = Clock::now();
    for (uint32_t round = 0; ; ++round) {
      rounds.push_back(bench.Round(round));
      rounds.back().elapsed_seconds = std::chrono::duration<double>(
          Clock::now() - workload_start).count();
      if (progress.is_open()) {
        PrintRound(rounds.back(), progress);
        progress << '\n';
        progress.flush();
      }
      if (config.duration_seconds != 0
              ? rounds.back().elapsed_seconds >= config.duration_seconds
              : rounds.size() >= config.rounds) {
        break;
      }
    }
    const double workload_wall_seconds = std::chrono::duration<double>(
        Clock::now() - workload_start).count();
    const double compact_seconds = bench.Compact();
    const auto after_compact = bench.Memory();
    const auto disk = bench.LiveDiskBytes();
    const uint64_t wal_bytes = bench.Ticker(WAL_FILE_BYTES);
    const uint64_t flush_bytes = bench.Ticker(FLUSH_WRITE_BYTES);
    const uint64_t compact_read_bytes = bench.Ticker(COMPACT_READ_BYTES);
    const uint64_t compact_write_bytes = bench.Ticker(COMPACT_WRITE_BYTES);
    const double verification_seconds = Seconds([&]() { bench.ValidateReopen(); });
    bench.Close();
    if (!config.keep_db) {
      std::filesystem::remove_all(path);
    }
    std::cout << std::setprecision(9)
              << "{\"benchmark\":\"gdct_exact_delete\",\"data_errors\":0"
              << ",\"reopen_verified\":true,\"optimized\":" << config.optimized
              << ",\"batch_markers\":" << config.batch_markers
              << ",\"tables\":" << config.tables
              << ",\"cus_per_table\":" << config.cus_per_table
              << ",\"rows_per_cu\":" << config.rows
              << ",\"round_count\":" << rounds.size()
              << ",\"duration_seconds\":" << config.duration_seconds
              << ",\"compact_every\":" << config.compact_every
              << ",\"validation_sample_size\":" << config.validate_sample
              << ",\"workload_wall_seconds\":" << workload_wall_seconds
              << ",\"validation_scope\":"
              << JsonString(config.validate_sample == 0
                                ? "all deleted keys and all live scan results"
                                : "sampled deleted keys and all live scan results")
              << ",\"value_size\":" << config.value_size
              << ",\"offset_stride\":" << config.offset_stride
              << ",\"flush_threshold\":" << config.flush_threshold
              << ",\"seed_flush\":" << config.seed_flush
              << ",\"sync\":" << config.sync
              << ",\"retain_history\":" << config.retain_history
              << ",\"interleaved\":" << config.interleaved
              << ",\"scan_mode\":" << JsonString(config.scan_mode)
              << ",\"eventseq_mode\":" << JsonString(config.eventseq_mode)
              << ",\"auto_compactions\":false,\"sst_compression\":\"none\""
              << ",\"db_path\":" << JsonString(path)
              << ",\"db_kept\":" << config.keep_db
              << ",\"compaction_seconds\":" << compact_seconds
              << ",\"verification_seconds\":" << verification_seconds
              << ",\"wal_bytes_written\":" << wal_bytes
              << ",\"flush_bytes_written\":" << flush_bytes
              << ",\"compact_bytes_read\":" << compact_read_bytes
              << ",\"compact_bytes_written\":" << compact_write_bytes
              << ",\"live_wal_bytes_before_checkpoint\":" << disk.wal
              << ",\"live_sst_bytes_before_checkpoint\":" << disk.sst
              << ",\"manifest_bytes_before_checkpoint\":" << disk.manifest
              << ",\"other_file_bytes_before_checkpoint\":" << disk.other
              << ",\"after_compact\":";
    PrintMemory(after_compact);
    std::cout << ",\"rounds\":[";
    for (size_t i = 0; i < rounds.size(); ++i) {
      if (i != 0) {
        std::cout << ',';
      }
      PrintRound(rounds[i]);
    }
    std::cout << "]}\n";
    return 0;
  } catch (const std::exception& error) {
    std::cout << "{\"benchmark\":\"gdct_exact_delete\",\"data_errors\":1,"
                 "\"error\":"
              << JsonString(error.what()) << ",\"db_path\":" << JsonString(path)
              << "}\n";
    return 1;
  }
}

}  // namespace
}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) { return ROCKSDB_NAMESPACE::Run(argc, argv); }

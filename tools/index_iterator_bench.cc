// Copyright (c) 2026. Licensed under Apache 2.0 / GPLv2.
// Index-only projection of the supplied GaussDB workload. Both engines must
// build this exact source; no candidate-specific API or performance shortcut.
#ifdef __linux__
#include <linux/perf_event.h>
#include <sched.h>
#include <sys/ioctl.h>
#include <sys/syscall.h>
#endif
#include <sys/wait.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstdlib>
#include <ctime>
#include <filesystem>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <map>
#include <memory>
#include <mutex>
#include <random>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include "db/db_impl/db_impl.h"
#include "rocksdb/advanced_cache.h"
#include "rocksdb/filter_policy.h"
#include "rocksdb/gaussdb/all_versions_iterator.h"
#include "rocksdb/listener.h"
#include "rocksdb/slice_transform.h"
#include "rocksdb/statistics.h"
#include "rocksdb/table.h"
#include "rocksdb/utilities/checkpoint.h"
#include "rocksdb/utilities/transaction_db.h"
#include "table/block_based/block.h"
#include "table/block_based/block_builder.h"
#include "table/block_based/block_cache.h"
#include "table/get_context.h"
#include "test_util/kvpack_point_comparator.h"
#include "utilities/transactions/gaussdb/gaussdb_txn.h"
#include "utilities/transactions/gaussdb/gaussdb_txn_db.h"
#include "utilities/write_batch_with_index/write_batch_with_index_internal.h"

using namespace ROCKSDB_NAMESPACE;
namespace {
using Clock = std::chrono::steady_clock;
thread_local Xid thread_snapshot_xmin = kInvalidXid;
void Check(const Status& s) {
  if (!s.ok()) throw std::runtime_error(s.ToString());
}
void Require(bool ok, const std::string& s) {
  if (!ok) throw std::runtime_error(s);
}
uint64_t Mix(uint64_t x) {
  x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9ULL;
  x = (x ^ (x >> 27)) * 0x94d049bb133111ebULL;
  return x ^ (x >> 31);
}
void BE(std::string* s, uint64_t v, unsigned bytes) {
  for (unsigned n = bytes; n != 0; --n)
    s->push_back(static_cast<char>(v >> (8 * (n - 1))));
}
uint64_t UnBE(const char* p, unsigned bytes) {
  uint64_t v = 0;
  for (unsigned n = 0; n < bytes; ++n)
    v = (v << 8) | static_cast<unsigned char>(p[n]);
  return v;
}
enum Role {
  Warehouse,
  District,
  Customer,
  Item,
  Stock,
  Orders,
  NewOrder,
  Line
};
std::string Key(Role role, uint32_t w, uint32_t d = 0, uint64_t a = 0,
                uint64_t b = 0, bool prefix = false) {
  const uint64_t metadata = 1 + unsigned(role) * 8 + (w - 1) % 8;
  uint64_t number = (uint64_t{w} << 32) | d;
  std::string tail;
  switch (role) {
    case Warehouse:
    case Item:
      number = w;
      break;
    case Stock:
      number = (uint64_t{w} << 32) | a;
      break;
    case Customer:
      if (!prefix) BE(&tail, a, 4);
      break;
    case Orders:
      if (!prefix) {
        BE(&tail, a, 4);
        BE(&tail, b, 8);
      }
      break;
    case NewOrder:
      if (!prefix) BE(&tail, a, 8);
      break;
    case Line:
      if (!prefix) {
        BE(&tail, a, 8);
        BE(&tail, b, 4);
      }
      break;
    default:
      break;
  }
  if (!prefix) tail.resize(53, 'k');
  return test::NativeKVPackComparator::Pack(
      metadata, test::KVPackPointComparator::kAll, number, false, false, tail);
}
// All fixture keys have a fixed padding field. This is a legal bound in the
// model's all-bytewise tail, generated from that known field, not a generic
// KVPack byte-successor operation.
std::string Upper(std::string key) {
  Require(key.size() == 72 && key.back() == 'k', "invalid exact key");
  key.back() = 'l';
  return key;
}
std::string Value(const std::string& key) {
  Require(key.size() == 72, "value requires a complete key");
  return key.substr(0, 8) + key.substr(11, 8) + key.substr(19, 8);
}
std::string SeedKey(uint64_t n) {
  if (n < 100) return Key(Warehouse, static_cast<uint32_t>(n + 1));
  n -= 100;
  if (n < 1000) return Key(District, n / 10 + 1, n % 10 + 1);
  n -= 1000;
  if (n < 3000000)
    return Key(Customer, n / 30000 + 1, n / 3000 % 10 + 1, n % 3000 + 1);
  n -= 3000000;
  if (n < 100000) return Key(Item, n + 1);
  n -= 100000;
  if (n < 10000000) return Key(Stock, n / 100000 + 1, 0, n % 100000 + 1);
  n -= 10000000;
  if (n < 3000000)
    return Key(Orders, n / 30000 + 1, n / 3000 % 10 + 1, n % 3000 + 1,
               n % 3000 + 1);
  n -= 3000000;
  if (n < 900000)
    return Key(NewOrder, n / 9000 + 1, n / 900 % 10 + 1, n % 900 + 2101);
  n -= 900000;
  const auto o = n / 10;
  return Key(Line, o / 30000 + 1, o / 3000 % 10 + 1, o % 3000 + 1, n % 10 + 1);
}
// Optional per-worker diagnostics, used only by isolated protection guards.
// No per-operation instrumentation or engine changes.
class TaskCounter {
 public:
  TaskCounter(bool enabled, bool instructions) {
    if (!enabled) return;
#ifdef __linux__
    perf_event_attr attr{};
    attr.size = sizeof(attr);
    attr.type = PERF_TYPE_HARDWARE;
    attr.config =
        instructions ? PERF_COUNT_HW_INSTRUCTIONS : PERF_COUNT_HW_CPU_CYCLES;
    attr.disabled = 1;
    attr.exclude_hv = 1;
    attr.read_format =
        PERF_FORMAT_TOTAL_TIME_ENABLED | PERF_FORMAT_TOTAL_TIME_RUNNING;
    fd_ = static_cast<int>(syscall(__NR_perf_event_open, &attr, 0, -1, -1, 0));
    Require(fd_ >= 0, "perf_event_open failed");
    Require(ioctl(fd_, PERF_EVENT_IOC_ENABLE, 0) == 0, "perf enable failed");
#else
    (void)instructions;
    Require(false, "hardware counters require Linux");
#endif
  }
  ~TaskCounter() {
    if (fd_ >= 0) close(fd_);
  }
  uint64_t Finish() {
    if (fd_ < 0) return 0;
#ifdef __linux__
    Require(ioctl(fd_, PERF_EVENT_IOC_DISABLE, 0) == 0, "perf disable failed");
    uint64_t data[3];
    Require(read(fd_, data, sizeof(data)) == sizeof(data), "perf read failed");
    Require(data[2] != 0, "perf counter not scheduled");
    return static_cast<uint64_t>(static_cast<long double>(data[0]) * data[1] /
                                 data[2]);
#else
    return 0;
#endif
  }

 private:
  int fd_ = -1;
};
struct Config {
  std::string mode = "suite", path, checkpoint, locate = "iterator";
  uint64_t keys = 40000000, reads = 40000000, seeks = 200000;
  unsigned threads = 8, clients = 16, batches = 100, guard_batches = 20;
  bool warm = false, cached = false, pin_workers = false, hardware = false;
  bool accelerate = true, long_scans = true, run_directory = false;
  bool level_route = false;
  bool l0_filter_first = false;
  bool latest_value_cache = false, latest_cache_multiget = false;
  size_t latest_cache_mb = 256;
  unsigned scan_rows = 128;
  unsigned short_queries = 10000, stock_queries = 1000;
};
uint64_t ThreadCPU();
struct Maintenance : EventListener {
  std::atomic<uint64_t> flushes{0}, flushed_bytes{0}, compactions{0},
      compact_input{0}, compact_output{0}, compact_us{0}, compact_cpu_us{0};
  std::atomic<uint64_t> flush_us{0}, flush_worker_cpu_us{0}, flush_entries{0};
  std::mutex timing_mutex;
  std::map<std::pair<uint64_t, int>, std::pair<Clock::time_point, uint64_t>>
      timing;
  void OnFlushBegin(DB*, const FlushJobInfo& i) override {
    if (i.cf_name != "index") return;
    std::lock_guard<std::mutex> lock(timing_mutex);
    timing[{i.thread_id, i.job_id}] = {Clock::now(), ThreadCPU()};
  }
  void OnFlushCompleted(DB*, const FlushJobInfo& i) override {
    if (i.cf_name != "index") return;
    ++flushes;
    flushed_bytes += i.table_properties.data_size +
                     i.table_properties.index_size +
                     i.table_properties.filter_size;
    flush_entries += i.table_properties.num_entries;
    std::lock_guard<std::mutex> lock(timing_mutex);
    const auto it = timing.find({i.thread_id, i.job_id});
    if (it != timing.end()) {
      flush_us += std::chrono::duration_cast<std::chrono::microseconds>(
                      Clock::now() - it->second.first)
                      .count();
      flush_worker_cpu_us += (ThreadCPU() - it->second.second) / 1000;
      timing.erase(it);
    }
  }
  void OnCompactionCompleted(DB*, const CompactionJobInfo& i) override {
    if (i.cf_name != "index") return;
    ++compactions;
    compact_input += i.stats.total_input_bytes;
    compact_output += i.stats.total_output_bytes;
    compact_us += i.stats.elapsed_micros;
    compact_cpu_us += i.stats.cpu_micros;
  }
};
struct Result {
  uint64_t operations = 0, examined = 0, found = 0, writes = 0, commits = 0,
           checksum = 0, cpu_ns = 0;
  uint64_t cycles = 0, instructions = 0;
};
uint64_t ThreadCPU() {
  timespec t{};
  if (clock_gettime(CLOCK_THREAD_CPUTIME_ID, &t) != 0)
    throw std::runtime_error("clock_gettime failed");
  return uint64_t(t.tv_sec) * 1000000000 + t.tv_nsec;
}
class Bench {
 public:
  explicit Bench(Config c) : c_(std::move(c)), listener_(new Maintenance) {
    for (auto& a : active_) a.store(UINT64_MAX);
    for (auto& a : running_) a.store(UINT64_MAX);
    options_.create_if_missing = c_.mode == "prepare" ||
                                 c_.mode == "correctness" ||
                                 c_.mode == "crash_writer" ||
                                 c_.mode == "l0_multi_run";
    options_.create_missing_column_families = options_.create_if_missing;
    options_.comparator = &cmp_;
    options_.write_wal_to_xlog = false;
    options_.write_manifest_to_xlog = false;
    options_.enable_index_cf_acceleration = c_.accelerate;
    options_.enable_delta_cf_acceleration = c_.accelerate;
    options_.enable_cudesc_cf_acceleration = c_.accelerate;
    options_.enable_index_cudesc_l0_interval_route = c_.run_directory;
    options_.enable_index_cudesc_level_route = c_.level_route;
    options_.enable_index_cf_l0_filter_first = c_.l0_filter_first;
    options_.enable_index_cf_latest_value_cache = c_.latest_value_cache;
    options_.index_cf_latest_value_cache_bytes = c_.latest_cache_mb << 20;
    options_.enable_index_cf_latest_value_cache_multiget =
        c_.latest_cache_multiget;
    if (c_.mode == "l0_multi_run") {
      options_.disable_auto_compactions = true;
      options_.write_buffer_size = 64U << 10;
      options_.max_write_buffer_number = 8;
    }
    options_.index_cf_cache_index_and_filter_blocks = c_.cached;
    options_.write_buffer_size = 64U << 20;
    options_.max_write_buffer_number = 2;
    options_.target_file_size_base = 64U << 20;
    options_.max_bytes_for_level_base = 512U << 20;
    options_.num_levels = 5;
    options_.max_background_jobs = 4;
    options_.max_subcompactions = 2;
    options_.max_open_files = -1;
    options_.compaction_readahead_size = 10U << 20;
    options_.level0_file_num_compaction_trigger = 4;
    options_.level0_slowdown_writes_trigger = 20;
    options_.level0_stop_writes_trigger = 36;
    options_.max_compaction_bytes = 1677721600;
    options_.soft_pending_compaction_bytes_limit = 536870912000ULL;
    options_.hard_pending_compaction_bytes_limit = 536870912000ULL;
    options_.compression = kLZ4HCCompression;
    options_.bottommost_compression = kLZ4HCCompression;
    // A missing compression library is an error, never a silent new baseline.
    if (c_.mode == "correctness" || c_.mode == "crash_writer")
      options_.compression = options_.bottommost_compression = kNoCompression;
    options_.prefix_extractor.reset(NewNoopTransform());
    BlockBasedTableOptions table;
    table.block_size = 4096;
    table.block_cache =
        HyperClockCacheOptions(size_t{4} << 30, table.block_size, -1, false)
            .MakeSharedCache();
    table.metadata_block_size = 16384;
    table.checksum = kXXH3;
    table.format_version = 5;
    table.data_block_index_type =
        BlockBasedTableOptions::kDataBlockBinaryAndHash;
    table.data_block_hash_table_util_ratio = 0.75;
    table.index_block_restart_interval = 1;
    table.block_restart_interval = 16;
    table.enable_index_compression = true;
    table.whole_key_filtering = false;
    table.filter_policy.reset(NewBloomFilterPolicy(10, false));
    options_.table_factory.reset(NewBlockBasedTableFactory(table));
    options_.statistics = CreateDBStatistics();
    options_.listeners.push_back(listener_);
    options_.txndb_keep_min_log_policy = TxnDBKeepMinLogPolicy::kDoNotKeepLog;
    txn_options_.write_policy = GAUSSDB;
    txn_options_.default_write_batch_flush_threshold = 0;
    // The real callback is a cheap published scalar too. Scanning 64 tool
    // slots on every Get would turn this benchmark into an XID-loop benchmark.
    txn_options_.get_oldest_xid_callback = [this]() {
      return oldest_xid_.load();
    };
    txn_options_.get_dws_csn_callback = [](uint64_t) {
      return uint64_t(COMMITSEQNO_INPROGRESS);
    };
    txn_options_.interrupt_callback = [] { return false; };
    txn_options_.rollback_deletion_type_callback =
        [](TransactionDB*, ColumnFamilyHandle*, const Slice&) { return false; };
    Open();
  }
  ~Bench() { Close(); }
  void Open() {
    Require(db_ == nullptr, "already open");
    ColumnFamilyOptions ordinary(options_);
    ordinary.comparator = BytewiseComparator();
    Check(TransactionDB::Open(options_, txn_options_, c_.path,
                              {{kDefaultColumnFamilyName, ordinary},
                               {"index", ColumnFamilyOptions(options_)}},
                              &handles_, &db_));
    std::ifstream in(c_.path + "/INDEX_ITERATOR_STATE");
    uint64_t xid, csn, keys;
    if (in >> xid >> csn >> keys) {
      next_xid_ = xid;
      next_csn_ = csn;
      oldest_xid_ = xid;
      Require(keys == c_.keys, "fixture key count does not match --keys");
    } else if (!options_.create_if_missing) {
      throw std::runtime_error("missing INDEX_ITERATOR_STATE");
    }
  }
  void Close() {
    for (auto* h : handles_) delete h;
    handles_.clear();
    delete db_;
    db_ = nullptr;
  }
  void Save() {
    std::ofstream out(c_.path + "/INDEX_ITERATOR_STATE", std::ios::trunc);
    out << next_xid_.load() << ' ' << next_csn_.load() << ' ' << c_.keys
        << '\n';
    out.close();
    Require(bool(out), "cannot save fixture state");
  }
  std::unique_ptr<Transaction> Begin(unsigned slot) {
    uint64_t xid;
    {
      std::lock_guard<std::mutex> guard(xid_mutex_);
      xid = next_xid_.fetch_add(1);
      running_.at(slot) = xid;
      uint64_t xmin = xid;
      for (const auto& a : running_) xmin = std::min(xmin, a.load());
      // A live snapshot pins its own xmin even when the transaction that
      // originally supplied that xmin has completed. New snapshots derive
      // theirs from running XIDs, not recursively from older snapshot xmins.
      active_.at(slot) = xmin;
      thread_snapshot_xmin = xmin;
      RefreshOldest();
    }
    TransactionOptions t;
    t.write_batch_flush_threshold = 0;
    std::unique_ptr<Transaction> txn(db_->BeginTransaction(WriteOptions(), t));
    Require(txn != nullptr, "BeginTransaction failed");
    Check(txn->SetName(std::to_string(xid)));
    return txn;
  }
  void Commit(Transaction* txn, unsigned slot) {
    Check(txn->Prepare());
    Check(txn->CommitWithCsn(next_csn_.fetch_add(1)));
    End(slot);
  }
  void RefreshOldest() {
    uint64_t oldest = next_xid_.load();
    for (const auto& a : active_) oldest = std::min(oldest, a.load());
    oldest_xid_ = oldest;
  }
  void End(unsigned slot) {
    std::lock_guard<std::mutex> guard(xid_mutex_);
    active_.at(slot) = UINT64_MAX;
    running_.at(slot) = UINT64_MAX;
    thread_snapshot_xmin = kInvalidXid;
    RefreshOldest();
  }
  ReadOptions Read() const {
    ReadOptions ro;
    // Noop's prefix is the complete key. A shorter (w,d) SQL range is not
    // one such prefix; auto mode must validate the upper bound before Bloom.
    ro.auto_prefix_mode = true;
    Require(thread_snapshot_xmin != kInvalidXid,
            "Read requires an active transaction");
    ro.xmin = thread_snapshot_xmin;
    ro.snapshot_csn = next_csn_.load();
    return ro;
  }
  ColumnFamilyHandle* CF() const { return handles_.at(1); }
  void Drain(const std::string& stage) {
    const auto begin = Clock::now();
    FlushOptions f;
    f.wait = true;
    Check(db_->Flush(f, CF()));
    const double flush =
        std::chrono::duration<double>(Clock::now() - begin).count();
    Check(static_cast<DBImpl*>(db_->GetRootDB())->WaitForCompact(true));
    const double total =
        std::chrono::duration<double>(Clock::now() - begin).count();
    std::cout << "{\"phase\":\"" << stage
              << "\",\"flush_wait_seconds\":" << flush
              << ",\"flush_drain_seconds\":" << total << "}" << std::endl;
  }
  void State(const std::string& stage) {
    std::cout << "{\"state\":\"" << stage << "\",\"next_xid\":" << next_xid_
              << ",\"next_csn\":" << next_csn_;
    for (unsigned l = 0; l < 5; ++l) {
      std::string text;
      Require(
          db_->GetProperty(
              CF(), "rocksdb.num-files-at-level" + std::to_string(l), &text),
          "missing level property");
      const auto n = std::stoull(text);
      std::cout << ",\"L" << l << "\":" << n;
    }
    uint64_t mem = 0;
    uint64_t reader_memory = 0;
    db_->GetIntProperty(CF(), "rocksdb.cur-size-all-mem-tables", &mem);
    db_->GetIntProperty(CF(), "rocksdb.estimate-table-readers-mem",
                        &reader_memory);
    const auto actual_options = db_->GetOptions(CF());
    const auto* actual_table =
        actual_options.table_factory->GetOptions<BlockBasedTableOptions>();
    Require(actual_table != nullptr && actual_table->block_cache != nullptr,
            "missing index cache");
    std::cout << ",\"memtable_bytes\":" << mem
              << ",\"table_reader_bytes\":" << reader_memory
              << ",\"cache_capacity\":"
              << actual_table->block_cache->GetCapacity()
              << ",\"cache_usage\":" << actual_table->block_cache->GetUsage()
              << ",\"cache_pinned\":"
              << actual_table->block_cache->GetPinnedUsage()
              << ",\"flushes\":" << listener_->flushes
              << ",\"flush_payload_bytes\":" << listener_->flushed_bytes
              << ",\"flush_entries\":" << listener_->flush_entries
              << ",\"flush_us\":" << listener_->flush_us
              << ",\"flush_worker_cpu_us\":" << listener_->flush_worker_cpu_us
              << ",\"compactions\":" << listener_->compactions
              << ",\"compact_input\":" << listener_->compact_input
              << ",\"compact_output\":" << listener_->compact_output
              << ",\"compact_us\":" << listener_->compact_us
              << ",\"compact_cpu_us\":" << listener_->compact_cpu_us
              << ",\"wal_bytes\":"
              << options_.statistics->getTickerCount(WAL_FILE_BYTES) << "}"
              << std::endl;
  }
  void ValidateBloom() {
    TablePropertiesCollection props;
    Check(db_->GetPropertiesOfAllTables(CF(), &props));
    for (const auto& p : props) {
      const auto& v = *p.second;
      Require(v.num_data_blocks == 0 ||
                  (v.filter_size != 0 && v.num_filter_entries != 0 &&
                   v.prefix_extractor_name == "rocksdb.Noop"),
              "fixture has no configured Bloom");
    }
    Require(!props.empty(), "fixture has no SST");
  }
  template <class Work>
  void Parallel(const std::string& stage, unsigned threads, Work work) {
    Require(threads > 0 && threads <= active_.size(), "invalid thread count");
    std::vector<Result> results(threads);
    std::vector<std::thread> workers;
    std::mutex error_mutex;
    std::exception_ptr error;
    std::atomic<unsigned> ready{0};
    std::atomic<bool> start{false};
    for (unsigned t = 0; t < threads; ++t)
      workers.emplace_back([&, t] {
        bool affinity_ok = true;
        if (c_.pin_workers) {
#ifdef __linux__
          cpu_set_t mask;
          CPU_ZERO(&mask);
          CPU_SET(t, &mask);
          affinity_ok = sched_setaffinity(0, sizeof(mask), &mask) == 0;
#else
          affinity_ok = false;
#endif
        }
        ++ready;
        while (!start.load(std::memory_order_acquire))
          std::this_thread::yield();
        const auto cpu = ThreadCPU();
        try {
          Require(affinity_ok, "worker CPU affinity failed");
          TaskCounter cycles(c_.hardware, false);
          TaskCounter instructions(c_.hardware, true);
          work(t, results[t]);
          results[t].cycles = cycles.Finish();
          results[t].instructions = instructions.Finish();
        } catch (...) {
          std::lock_guard<std::mutex> l(error_mutex);
          if (!error) error = std::current_exception();
        }
        results[t].cpu_ns = ThreadCPU() - cpu;
        End(t);
      });
    while (ready.load() != threads) std::this_thread::yield();
    const auto begin = Clock::now();
    start.store(true, std::memory_order_release);
    for (auto& w : workers) w.join();
    if (error) std::rethrow_exception(error);
    const double secs =
        std::chrono::duration<double>(Clock::now() - begin).count();
    Result r;
    for (const auto& x : results) {
      r.operations += x.operations;
      r.examined += x.examined;
      r.found += x.found;
      r.writes += x.writes;
      r.commits += x.commits;
      r.checksum += x.checksum;
      r.cpu_ns += x.cpu_ns;
      r.cycles += x.cycles;
      r.instructions += x.instructions;
    }
    std::cout << "{\"phase\":\"" << stage << "\",\"threads\":" << threads
              << ",\"operations\":" << r.operations << ",\"seconds\":" << secs
              << ",\"ops_per_sec\":" << r.operations / secs
              << ",\"examined\":" << r.examined << ",\"found\":" << r.found
              << ",\"writes\":" << r.writes << ",\"commits\":" << r.commits
              << ",\"checksum\":" << r.checksum << ",\"cpu_ns\":" << r.cpu_ns
              << ",\"cycles\":" << r.cycles
              << ",\"instructions\":" << r.instructions << "}" << std::endl;
  }
  void L0MultiRun() {
    // Four disjoint groups, each with four mutually overlapping files.
    // Original merge fan-in is 16; the run directory keeps four runs.
    constexpr unsigned kGroups = 4;
    constexpr unsigned kFilesPerGroup = 4;
    constexpr unsigned kSpan = 16;
    FlushOptions flush;
    flush.wait = true;
    for (unsigned g = 0; g < kGroups; ++g) {
      for (unsigned f = 0; f < kFilesPerGroup; ++f) {
        auto txn = Begin(0);
        const uint32_t base = g * 1000 + f * 10;
        for (uint32_t i = 0; i <= kSpan; ++i) {
          const auto key = Key(Customer, 1, 1, base + i);
          Check(txn->PutUnlock(CF(), key, Value(key)));
        }
        Commit(txn.get(), 0);
        Check(db_->Flush(flush, CF()));
      }
    }

    std::string files;
    std::string runs;
    Require(db_->GetProperty(CF(), "rocksdb.num-files-at-level0", &files),
            "missing L0 property");
    Require(db_->GetProperty(CF(), DB::Properties::kL0IntervalRouteStats, &runs),
            "missing run directory property");

    std::mt19937_64 rng(0x5eed);
    constexpr uint64_t kReads = 500000;
    std::vector<std::string> probes;
    probes.reserve(kReads);
    for (uint64_t i = 0; i < kReads; ++i) {
      const uint32_t g = static_cast<uint32_t>(rng() % kGroups);
      const uint32_t n = g * 1000 + static_cast<uint32_t>(rng() % 47);
      probes.push_back(Key(Customer, 1, 1, n));
    }

    // GaussDB txn DB does not expose DB::NewIterator; use one read
    // transaction for point and range reads.
    std::unique_ptr<Transaction> reader = Begin(0);
    ReadOptions ro = Read();
    std::string value;
    uint64_t checksum = 0;
    auto begin = Clock::now();
    for (const auto& key : probes) {
      const Status s = reader->Get(ro, CF(), key, &value);
      Require(s.ok() || s.IsNotFound(), s.ToString());
      for (unsigned char ch : value) checksum += ch;
    }
    const double get_seconds =
        std::chrono::duration<double>(Clock::now() - begin).count();

    constexpr uint64_t kSeeks = 200000;
    std::unique_ptr<Iterator> iterator(reader->GetIterator(ro, CF()));
    Require(iterator != nullptr, "GetIterator returned null");
    begin = Clock::now();
    for (uint64_t i = 0; i < kSeeks; ++i) {
      const auto& key = probes[i % probes.size()];
      iterator->Seek(key);
      Require(iterator->Valid(), "seek missed");
      checksum += iterator->key().size();
    }
    const double seek_seconds =
        std::chrono::duration<double>(Clock::now() - begin).count();

    constexpr unsigned kScans = 100;
    begin = Clock::now();
    uint64_t scanned = 0;
    for (unsigned i = 0; i < kScans; ++i) {
      iterator->SeekToFirst();
      while (iterator->Valid()) {
        checksum += iterator->value().size();
        ++scanned;
        iterator->Next();
      }
      Require(iterator->status().ok(), iterator->status().ToString());
    }
    const double scan_seconds =
        std::chrono::duration<double>(Clock::now() - begin).count();
    iterator.reset();
    reader.reset();
    End(0);

    std::cout << "{\"phase\":\"l0_multi_run\",\"l0_files\":" << files
              << ",\"directory\":" << runs << ",\"reads\":" << kReads
              << ",\"get_seconds\":" << get_seconds
              << ",\"get_ops_per_sec\":" << kReads / get_seconds
              << ",\"seeks\":" << kSeeks
              << ",\"seek_seconds\":" << seek_seconds
              << ",\"seek_ops_per_sec\":" << kSeeks / seek_seconds
              << ",\"scans\":" << kScans << ",\"scanned\":" << scanned
              << ",\"scan_seconds\":" << scan_seconds << ",\"checksum\":"
              << checksum << "}" << std::endl;
  }

  void Prepare() {
    Require(c_.keys >= 20000000,
            "prepare requires >=20M keys for the table population");
    Parallel("prepare", c_.threads, [&](unsigned t, Result& r) {
      for (uint64_t begin = uint64_t{t} * 8192; begin < c_.keys;
           begin += uint64_t{c_.threads} * 8192) {
        auto txn = Begin(t);
        for (uint64_t i = begin; i < std::min(c_.keys, begin + 8192); ++i) {
          const auto key = SeedKey(i);
          Check(txn->PutUnlock(CF(), key, Value(key)));
          ++r.operations;
          ++r.writes;
        }
        Commit(txn.get(), t);
        ++r.commits;
      }
    });
    Drain("prepare_drain");
    ValidateBloom();
    Save();
    State("prepared");
    if (!c_.checkpoint.empty()) {
      Snapshot(c_.checkpoint);
    }
  }
  void Snapshot(const std::string& destination) {
    Checkpoint* raw = nullptr;
    Check(Checkpoint::Create(db_, &raw));
    std::unique_ptr<Checkpoint> cp(raw);
    Check(cp->CreateCheckpoint(destination));
    Save();
    // Native Checkpoint lists SST/MANIFEST/WAL, not the GaussDB CSNLOG and
    // two-phase directories. Quiesce and close the source before copying those
    // transaction files; a checkpoint without them is not a valid fixture.
    Close();
    for (const auto& file : std::filesystem::directory_iterator(c_.path)) {
      if (file.is_directory()) {
        std::filesystem::copy(
            file.path(),
            std::filesystem::path(destination) / file.path().filename(),
            std::filesystem::copy_options::recursive |
                std::filesystem::copy_options::overwrite_existing);
      }
    }
    std::filesystem::copy_file(
        c_.path + "/INDEX_ITERATOR_STATE",
        destination + "/INDEX_ITERATOR_STATE",
        std::filesystem::copy_options::overwrite_existing);
  }
  std::unique_ptr<AllVersionsIterator> Versions(Transaction* txn,
                                                const ReadOptions& ro) {
    std::unique_ptr<AllVersionsIterator> it(
        db_->GetAllVersionsForDelta(ro, CF()));
    Require(it != nullptr, "null versions iterator");
    if (txn)
      static_cast<GaussdbTxn*>(txn)->RegisterAllversionIterator(it.get());
    return it;
  }
  bool Locate(Transaction* txn, const std::string& key, Result& r) {
    if (c_.locate == "get") {
      std::string v;
      auto s = txn->Get(Read(), CF(), key, &v);
      if (s.IsNotFound()) return false;
      Check(s);
      Require(v == Value(key), "Get value mismatch");
      ++r.examined;
      ++r.found;
      return true;
    }
    auto high = Upper(key);
    Slice low(key), upper(high);
    auto ro = Read();
    ro.iterate_lower_bound = &low;
    ro.iterate_upper_bound = &upper;
    std::unique_ptr<Iterator> it(txn->GetIterator(ro, CF()));
    it->Seek(key);
    const bool found = it->Valid();
    if (found) {
      Require(it->key() == Slice(key) && it->value() == Slice(Value(key)),
              "Seek value mismatch");
      ++r.examined;
      ++r.found;
    }
    Check(it->status());
    return found;
  }
  void UniquePut(Transaction* txn, const std::string& key, Result& r) {
    std::lock_guard<std::mutex> lock(
        pk_locks_[Mix(UnBE(key.data() + 19, 8)) % pk_locks_.size()]);
    const auto high = Upper(key);
    Slice low(key), upper(high);
    auto ro = Read();
    ro.iterate_lower_bound = &low;
    ro.iterate_upper_bound = &upper;
    ro.prefix_same_as_start = true;
    ro.auto_prefix_mode = true;
    auto it = Versions(txn, ro);
    it->SeekToFirst();
    Require(!it->Valid(), "unexpected duplicate in new-key workload");
    Check(it->status());
    it.reset();
    Check(txn->PutUnlock(CF(), key, Value(key)));
    Check(static_cast<GaussdbTxn*>(txn)->FlushWriteBufferToDB());
    ++r.operations;
    ++r.writes;
  }
  void PointReads(const std::string& stage, uint64_t reads, bool raw = false,
                  bool buffered = false) {
    Parallel(stage, c_.threads, [&](unsigned t, Result& r) {
      auto txn = Begin(t);
      const auto local = Key(Line, 1, 1, 95000000, 1);
      if (buffered) {
        Check(txn->PutUnlock(CF(), local, Value(local)));
        Require(txn->GetWriteBatch()->GetWriteBatch()->Count() != 0,
                "nonempty point batch was unexpectedly published");
      }
      for (uint64_t n = t; n < reads; n += c_.threads) {
        auto key =
            buffered && n % 8 == 0 ? local : SeedKey(Mix(n + 17) % c_.keys);
        std::string v;
        Check(raw ? db_->GetRootDB()->Get(Read(), CF(), key, &v)
                  : txn->Get(Read(), CF(), key, &v));
        Require(v == Value(key), "point value mismatch");
        ++r.operations;
        r.checksum += static_cast<unsigned char>(v[7]);
      }
    });
  }
  void MultiPointReads(const std::string& stage, bool buffered) {
    constexpr size_t batch = 32;
    Parallel(stage, c_.threads, [&](unsigned t, Result& r) {
      auto txn = Begin(t);
      const auto local = Key(Line, 1, 1, 95000000, 1);
      if (buffered) {
        Check(txn->PutUnlock(CF(), local, Value(local)));
        Require(txn->GetWriteBatch()->GetWriteBatch()->Count() != 0,
                "nonempty multi batch was unexpectedly published");
      }
      std::vector<std::string> storage(batch);
      std::vector<Slice> keys(batch);
      std::vector<PinnableSlice> values(batch);
      std::vector<Status> statuses(batch);
      for (uint64_t begin = uint64_t{t} * batch; begin < c_.reads;
           begin += uint64_t{c_.threads} * batch) {
        const size_t count = std::min<uint64_t>(batch, c_.reads - begin);
        for (size_t i = 0; i < count; ++i) {
          const auto n = begin + i;
          storage[i] =
              buffered && n % 8 == 0 ? local : SeedKey(Mix(n + 17) % c_.keys);
          keys[i] = storage[i];
        }
        txn->MultiGet(Read(), CF(), count, keys.data(), values.data(),
                      statuses.data(), false);
        for (size_t i = 0; i < count; ++i) {
          Check(statuses[i]);
          Require(values[i] == Slice(Value(storage[i])),
                  "multi value mismatch");
          ++r.operations;
          r.checksum += static_cast<unsigned char>(values[i][7]);
        }
      }
    });
  }
  void BatchHitReads(bool multi) {
    constexpr size_t count = 128, batch = 32;
    Parallel(multi ? "txn_multiget_batch_hit_128" : "txn_get_batch_hit_128",
             c_.threads, [&](unsigned t, Result& r) {
               auto txn = Begin(t);
               std::vector<std::string> storage(count), expected(count);
               for (size_t i = 0; i < count; ++i) {
                 storage[i] = Key(Line, 1, 1, 96000000 + i, 1);
                 expected[i] = Value(storage[i]);
               }
               // Eight rewrites exercise native overwrite-key index ordering.
               // Nothing is published; the read sees the final value through
               // the real WBWI.
               for (unsigned round = 0; round < 8; ++round)
                 for (size_t i = 0; i < count; ++i)
                   Check(txn->PutUnlock(CF(), storage[i], expected[i]));
               Require(
                   txn->GetWriteBatch()->GetWriteBatch()->Count() == count * 8,
                   "batch setup unexpectedly published");
               std::array<Slice, batch> keys;
               std::array<size_t, batch> positions;
               std::array<PinnableSlice, batch> values;
               std::array<Status, batch> statuses;
               const size_t step = multi ? batch : 1;
               for (uint64_t begin = uint64_t{t} * step; begin < c_.reads;
                    begin += uint64_t{c_.threads} * step) {
                 const size_t n = std::min<uint64_t>(step, c_.reads - begin);
                 for (size_t i = 0; i < n; ++i) {
                   positions[i] = Mix(begin + i + 17) % count;
                   keys[i] = storage[positions[i]];
                 }
                 if (multi) {
                   txn->MultiGet(Read(), CF(), n, keys.data(), values.data(),
                                 statuses.data(), false);
                 } else {
                   statuses[0] = txn->Get(Read(), CF(), keys[0], &values[0]);
                 }
                 for (size_t i = 0; i < n; ++i) {
                   Check(statuses[i]);
                   Require(values[i] == Slice(expected[positions[i]]),
                           "batch-hit value");
                   ++r.operations;
                   r.checksum += positions[i];
                   values[i].Reset();
                 }
               }
             });
  }
  void ReadLayout() {
    std::cout << "{\"layout\":\"native\",\"wbwi\":"
              << sizeof(WriteBatchWithIndex)
              << ",\"wbwi_iter\":" << sizeof(WBWIIteratorImpl)
              << ",\"txn\":" << sizeof(GaussdbTxn)
              << ",\"data_iter\":" << sizeof(DataBlockIter)
              << ",\"data_block\":" << sizeof(Block_kData)
              << ",\"index_block\":" << sizeof(Block_kIndex)
              << ",\"get_context\":" << sizeof(GetContext) << "}" << std::endl;
  }
  void LatestPointSuite() {
    ReadLayout();
    ValidateBloom();
    State("start");
    PointReads("directory_warmup", c_.keys, true);
    PointReads("classic_db_get", c_.reads, true);
    PointReads("txn_get_empty", c_.reads);
    PointReads("txn_get_buffered", c_.reads, false, true);
    MultiPointReads("txn_multiget_buffered_32", true);
    BatchHitReads(false);
    BatchHitReads(true);
    ShortRanges();
    Ranges(false);
    Ranges(true);
    State("before_writes");
    Mixed(false);
    Mixed(true);
    Drain("mixed_flush_drain");
    State("after_mixed_drain");
    PureWrite(false);
    PureWrite(true);
    Drain("pure_guard_drain");
    State("finish");
    Save();
  }
  void DataPointMicro() {
    BlockBuilder builder(16, true, false,
                         BlockBasedTableOptions::kDataBlockBinaryAndHash);
    std::vector<std::string> probes;
    std::vector<std::string> expected;
    for (unsigned i = 0; i < 32; ++i) {
      const auto user = Key(Line, 1, 1, i + 1, 1);
      const auto internal =
          InternalKey(user, 100, kTypeValue).Encode().ToString();
      builder.Add(internal, Value(user));
      expected.push_back(Value(user));
      probes.push_back(InternalKey(user, kMaxSequenceNumber, kValueTypeForSeek)
                           .Encode()
                           .ToString());
    }
    BlockContents contents;
    contents.data = builder.Finish();
    Block_kData block(std::move(contents));
    Parallel("data_block_hash", c_.threads, [&](unsigned t, Result& r) {
      DataBlockIter it;
      block.NewDataIterator(&cmp_, kDisableGlobalSequenceNumber, &it);
      for (uint64_t n = t; n < c_.reads; n += c_.threads) {
        const auto i = Mix(n + 17) % probes.size();
        bool match = false;
        Require(it.SeekForGet(probes[i], &match) && it.Valid() && match,
                "DATA point positioning");
        Require(ExtractUserKey(it.key()) == ExtractUserKey(probes[i]),
                "DATA point key");
        Require(it.value() == Slice(expected[i]), "DATA point value");
        ++r.operations;
        r.checksum += i;
      }
      Check(it.status());
    });
  }
  void PointCpuSuite() {
    ValidateBloom();
    State("start");
    ReadLayout();
    DataPointMicro();
    PointReads("directory_warmup", c_.keys, true);
    PointReads("classic_db_get", c_.reads, true);
    PointReads("txn_get_empty", c_.reads);
    PointReads("txn_get_buffered", c_.reads, false, true);
    MultiPointReads("txn_multiget_empty_32", false);
    MultiPointReads("txn_multiget_buffered_32", true);
    ShortRanges();
    StockLevel();
    Ranges(false);
    Ranges(true);
    State("before_writes");
    Mixed(false);
    Mixed(true);
    Drain("mixed_flush_drain");
    State("after_mixed_drain");
    PureWrite(false);
    PureWrite(true);
    Drain("pure_guard_drain");
    State("finish");
    Save();
  }
  void Seeks(bool allversions, const std::string& stage) {
    Parallel(stage, c_.threads, [&](unsigned t, Result& r) {
      auto txn = Begin(t);
      for (uint64_t n = t; n < c_.seeks; n += c_.threads) {
        const auto key = SeedKey(Mix(n + 43) % c_.keys), high = Upper(key);
        Slice lower(key), upper(high);
        auto ro = Read();
        ro.iterate_lower_bound = &lower;
        ro.iterate_upper_bound = &upper;
        if (allversions) {
          ro.prefix_same_as_start = true;
          ro.auto_prefix_mode = true;
          auto it = Versions(txn.get(), ro);
          it->SeekToFirst();
          Require(it->Valid() && it->Entry().key == Slice(key) &&
                      it->Entry().value == Slice(Value(key)),
                  "version seek mismatch");
          Check(it->status());
        } else {
          Require(Locate(txn.get(), key, r), "existing key not found");
        }
        ++r.operations;
      }
    });
  }
  struct Location {
    unsigned w, d;
  };
  std::vector<Location> Locations(unsigned client) {
    std::mt19937 rng(20001 + client);
    std::vector<Location> out;
    for (unsigned b = 0; b < c_.batches; ++b)
      out.push_back({static_cast<unsigned>(1 + rng() % 100),
                     static_cast<unsigned>(1 + rng() % 10)});
    return out;
  }
  void Mixed(bool deleting) {
    Parallel(deleting ? "delete_update" : "mixed_insert", c_.clients,
             [&](unsigned t, Result& r) {
               const auto locs = Locations(t);
               for (unsigned b = 0; b < c_.batches; ++b) {
                 const auto p = locs[b];
                 const uint64_t order =
                     10000000 + uint64_t{t + 1} * c_.batches * 700 + b * 700;
                 auto txn = Begin(t);
                 for (unsigned i = 0; i < 500; ++i) {
                   auto key = Key(Line, p.w, p.d, order, i + 1);
                   if (!deleting)
                     UniquePut(txn.get(), key, r);
                   else {
                     Require(Locate(txn.get(), key, r), "line delete missed");
                     Check(txn->Delete(CF(), key));
                     ++r.operations;
                     ++r.writes;
                   }
                 }
                 if (!deleting) {
                   for (unsigned i = 0; i < 300; ++i) {
                     Require(Locate(txn.get(), Key(Stock, p.w, 0, 1000 + i), r),
                             "stock missed");
                     ++r.operations;
                   }
                 } else {
                   // Missing c_id: preserve the full (w,d) scan and o_id
                   // filtering.
                   auto lo = Key(Orders, p.w, p.d, 0, 0, true);
                   auto hi = Key(Orders, p.w, p.d + 1, 0, 0, true);
                   Slice lower(lo), upper(hi);
                   auto ro = Read();
                   ro.iterate_lower_bound = &lower;
                   ro.iterate_upper_bound = &upper;
                   std::unique_ptr<Iterator> it(txn->GetIterator(ro, CF()));
                   uint64_t matched = 0;
                   for (it->Seek(lo); it->Valid(); it->Next()) {
                     ++r.examined;
                     Require(it->value() == Slice(Value(it->key().ToString())),
                             "orders scan value");
                     const auto oid = UnBE(it->key().data() + 23, 8);
                     if (oid >= order + 500 && oid < order + 800) ++matched;
                   }
                   Check(it->status());
                   Require(matched == 200, "orders missing-c_id match count=" +
                                               std::to_string(matched));
                   r.operations += matched;
                   r.found += matched;
                 }
                 for (unsigned i = 0; i < 200; ++i) {
                   if (!deleting) {
                     UniquePut(txn.get(),
                               Key(Orders, p.w, p.d, 1 + Mix(order + i) % 3000,
                                   order + 500 + i),
                               r);
                     UniquePut(txn.get(),
                               Key(NewOrder, p.w, p.d, order + 500 + i), r);
                   } else {
                     auto key = Key(NewOrder, p.w, p.d, order + 500 + i);
                     Require(Locate(txn.get(), key, r),
                             "new_order delete missed");
                     Check(txn->Delete(CF(), key));
                     ++r.operations;
                     ++r.writes;
                   }
                 }
                 Commit(txn.get(), t);
                 ++r.commits;
               }
             });
    Save();
  }
  void PureWrite(bool deleting, bool unique = false) {
    Parallel(
        unique ? (deleting ? "unique_cleanup" : "unique_insert")
               : (deleting ? "pure_delete" : "pure_put_publish"),
        c_.threads, [&](unsigned t, Result& r) {
          for (unsigned b = 0; b < c_.guard_batches; ++b) {
            auto txn = Begin(t);
            for (unsigned i = 0; i < 500; ++i) {
              auto key = Key(Line, 1 + t, 1, (unique ? 60000000 : 50000000) + b,
                             i + 1);
              if (unique && !deleting) {
                UniquePut(txn.get(), key, r);
                continue;
              }
              if (deleting)
                Check(txn->Delete(CF(), key));
              else
                Check(txn->PutUnlock(CF(), key, Value(key)));
              Check(
                  static_cast<GaussdbTxn*>(txn.get())->FlushWriteBufferToDB());
              ++r.operations;
              ++r.writes;
            }
            Commit(txn.get(), t);
            ++r.commits;
          }
        });
    Save();
  }
  void Ranges(bool reverse, const std::string& stage = "") {
    Parallel(
        stage.empty() ? (reverse ? "long_reverse" : "long_forward") : stage, 1,
        [&](unsigned t, Result& r) {
          auto txn = Begin(t);
          std::unique_ptr<Iterator> it(txn->GetIterator(Read(), CF()));
          if (reverse)
            it->SeekToLast();
          else
            it->SeekToFirst();
          for (; it->Valid(); reverse ? it->Prev() : it->Next()) {
            const auto key = it->key().ToString();
            Require(it->value() == Slice(Value(key)),
                    "long scan value mismatch");
            ++r.operations;
            r.checksum += static_cast<unsigned char>(key[7]);
          }
          Check(it->status());
        });
  }
  void ShortRanges() {
    Parallel("order_line_short_range", c_.threads, [&](unsigned t, Result& r) {
      auto txn = Begin(t);
      for (unsigned q = t; q < c_.short_queries; q += c_.threads) {
        const uint64_t o = 1 + q % 2000;
        auto lo = Key(Line, 1, 1, o, 1), hi = Key(Line, 1, 1, o, 11);
        Slice lower(lo), upper(hi);
        auto ro = Read();
        ro.iterate_lower_bound = &lower;
        ro.iterate_upper_bound = &upper;
        std::unique_ptr<Iterator> it(txn->GetIterator(ro, CF()));
        unsigned rows = 0;
        for (it->Seek(lo); it->Valid(); it->Next()) {
          Require(it->value() == Slice(Value(it->key().ToString())),
                  "short range value");
          ++rows;
        }
        Check(it->status());
        Require(rows == 10, "short range row count");
        ++r.operations;
        r.examined += rows;
      }
    });
  }
  void Profile() {
    auto txn = Begin(0);
    for (bool versions : {true, false}) {
      std::array<std::vector<uint64_t>, 3> ns;
      for (unsigned i = 0; i < 4000; ++i) {
        auto key = i % 2 ? SeedKey(Mix(i + 43) % c_.keys)
                         : Key(Line, 1, 1, 90000000 + i, 1);
        auto high = Upper(key);
        Slice lower(key), upper(high);
        auto ro = Read();
        ro.iterate_lower_bound = &lower;
        ro.iterate_upper_bound = &upper;
        ro.prefix_same_as_start = versions;
        ro.auto_prefix_mode = true;
        const auto t0 = Clock::now();
        std::unique_ptr<AllVersionsIterator> av;
        std::unique_ptr<Iterator> it;
        if (versions)
          av = Versions(txn.get(), ro);
        else
          it.reset(txn->GetIterator(ro, CF()));
        const auto t1 = Clock::now();
        if (versions)
          av->SeekToFirst();
        else
          it->Seek(key);
        Require((versions ? av->Valid() : it->Valid()) == bool(i % 2),
                "profile existence");
        if (i % 2) {
          Require((versions ? av->Entry().key : it->key()) == Slice(key),
                  "profile key");
          Require(
              (versions ? av->Entry().value : it->value()) == Slice(Value(key)),
              "profile value");
        }
        Check(versions ? av->status() : it->status());
        const auto t2 = Clock::now();
        av.reset();
        it.reset();
        const auto t3 = Clock::now();
        ns[0].push_back(
            std::chrono::duration_cast<std::chrono::nanoseconds>(t1 - t0)
                .count());
        ns[1].push_back(
            std::chrono::duration_cast<std::chrono::nanoseconds>(t2 - t1)
                .count());
        ns[2].push_back(
            std::chrono::duration_cast<std::chrono::nanoseconds>(t3 - t2)
                .count());
      }
      for (unsigned j = 0; j < ns.size(); ++j) {
        auto& v = ns[j];
        std::sort(v.begin(), v.end());
        uint64_t total = 0;
        for (auto n : v) total += n;
        std::cout << "{\"profile\":\""
                  << (versions ? "allversions" : "iterator")
                  << "\",\"stage\":" << j << ",\"samples\":" << v.size()
                  << ",\"mean_ns\":" << total / v.size()
                  << ",\"p50_ns\":" << v[v.size() / 2]
                  << ",\"p95_ns\":" << v[v.size() * 95 / 100]
                  << ",\"p99_ns\":" << v[v.size() * 99 / 100] << "}"
                  << std::endl;
      }
    }
    txn.reset();
    End(0);
  }
  void StockLevel() {
    Parallel(
        "stock_level_index_projection", c_.threads, [&](unsigned t, Result& r) {
          auto txn = Begin(t);
          for (unsigned q = t; q < c_.stock_queries; q += c_.threads) {
            Require(Locate(txn.get(), Key(District, 1, 1), r),
                    "district lookup");
            auto lo = Key(Line, 1, 1, 100, 1), hi = Key(Line, 1, 1, 120, 1);
            Slice lower(lo), upper(hi);
            auto ro = Read();
            ro.iterate_lower_bound = &lower;
            ro.iterate_upper_bound = &upper;
            std::unique_ptr<Iterator> it(txn->GetIterator(ro, CF()));
            unsigned rows = 0;
            for (it->Seek(lo); it->Valid(); it->Next()) {
              Require(it->value() == Slice(Value(it->key().ToString())),
                      "stock-level line value");
              // SQL obtains ol_i_id from CU. The index-only projection supplies
              // a deterministic item id and makes no claim about CU/join costs.
              const auto item =
                  1 + Mix(UnBE(it->key().data() + 19, 8) + rows) % 100000;
              Require(Locate(txn.get(), Key(Stock, 1, 0, item), r),
                      "stock-level stock lookup");
              ++rows;
            }
            Check(it->status());
            Require(rows == 200, "stock-level range count");
            ++r.operations;
            r.examined += rows;
          }
        });
  }
  void ConcurrentRanges(bool reverse) {
    Require(c_.scan_rows > 0 && c_.scan_rows < 100000, "invalid scan rows");
    Parallel(reverse ? "concurrent_reverse" : "concurrent_forward", c_.threads,
             [&](unsigned t, Result& r) {
      auto txn = Begin(t);
      for (uint64_t q = t; q < c_.seeks; q += c_.threads) {
        const uint64_t hash = Mix(q + 91);
        const unsigned w = 1 + hash % 100;
        const unsigned first = 1 + (hash / 100) % (100000 - c_.scan_rows);
        auto lo = Key(Stock, w, 0, first);
        auto hi = Key(Stock, w, 0, first + c_.scan_rows);
        Slice lower(lo), upper(hi);
        auto ro = Read();
        ro.iterate_lower_bound = &lower; ro.iterate_upper_bound = &upper;
        std::unique_ptr<Iterator> it(txn->GetIterator(ro, CF()));
        if (reverse) it->SeekForPrev(hi); else it->Seek(lo);
        unsigned rows = 0;
        for (; it->Valid(); reverse ? it->Prev() : it->Next()) {
          const auto expected = Key(Stock, w, 0,
              reverse ? first + c_.scan_rows - 1 - rows : first + rows);
          Require(it->key() == Slice(expected) &&
                      it->value() == Slice(Value(expected)), "range mismatch");
          ++rows;
        }
        Check(it->status());
        Require(rows == c_.scan_rows, "bounded range count mismatch");
        ++r.operations; r.examined += rows;
      }
    });
  }
  // Read-only phases use the same immutable SST fixture for both acceleration
  // settings. There is no write/drain timing difference to change the layout.
  void ReadStress() {
    Require(c_.keys >= 20000000, "read stress requires full stock fixture");
    ValidateBloom(); State("start");
    Seeks(true, "allversions_cold");
    Seeks(false, "iterator_cold");
    if (c_.warm) PointReads("directory_warmup", c_.keys, true);
    PointReads("txn_get_empty", c_.reads);
    PointReads("txn_get_buffered", c_.reads, false, true);
    Seeks(true, "allversions_warm");
    Seeks(false, "iterator_warm");
    ConcurrentRanges(false); ConcurrentRanges(true);
    ShortRanges(); StockLevel();
    if (c_.long_scans) { Ranges(false); Ranges(true); }
    State("finish");
  }
  void SqlReadStress() {
    ValidateBloom(); State("start");
    PointReads("cache_pressure", c_.reads);
    Seeks(false, "iterator_warm");
    ShortRanges(); StockLevel();
    State("finish");
  }
  void Suite() {
    ValidateBloom();
    State("start");
    Seeks(true, "allversions_cold");
    Seeks(false, "iterator_cold");
    Profile();
    Mixed(false);
    State("after_insert");
    Mixed(true);
    State("after_delete");
    Drain("mixed_flush_drain");
    State("after_drain");
    if (c_.warm) PointReads("directory_warmup", c_.keys);
    Seeks(true, "allversions_after_warmup");
    Seeks(false, "iterator_after_warmup");
    PointReads("point_read", c_.reads);
    ShortRanges();
    StockLevel();
    Ranges(false);
    Ranges(true);
    PureWrite(false, true);
    PureWrite(true, true);
    PureWrite(false);
    PureWrite(true);
    Drain("guard_flush_drain");
    State("finish");
    Save();
  }
  void Correctness();
  void CrashWriter();

 private:
  Config c_;
  test::NativeKVPackComparator cmp_{false};
  Options options_;
  TransactionDBOptions txn_options_;
  std::shared_ptr<Maintenance> listener_;
  TransactionDB* db_ = nullptr;
  std::vector<ColumnFamilyHandle*> handles_;
  std::atomic<uint64_t> next_xid_{100000}, next_csn_{COMMITSEQNO_FIRST_NORMAL};
  std::atomic<uint64_t> oldest_xid_{100000};
  std::mutex xid_mutex_;
  std::array<std::atomic<uint64_t>, 64> active_;
  std::array<std::atomic<uint64_t>, 64> running_;
  std::array<std::mutex, 256> pk_locks_;
};

void Bench::CrashWriter() {
  auto txn = Begin(0);
  auto key = Key(Line, 1, 1, 123, 1);
  Check(txn->PutUnlock(CF(), key, Value(key)));
  Commit(txn.get(), 0);
  txn = Begin(0);
  Check(txn->PutUnlock(CF(), Key(Line, 1, 1, 124, 1), "prepared"));
  Check(static_cast<GaussdbTxn*>(txn.get())->FlushWriteBufferToDB());
  Check(txn->Prepare());
  Save();
  Check(db_->GetRootDB()->FlushWAL(true));
  std::_Exit(0);
}
void Bench::Correctness() {
  const auto saved_reads = c_.reads;
  c_.reads = 257;
  BatchHitReads(false);
  BatchHitReads(true);
  c_.reads = saved_reads;
  auto key = Key(Line, 1, 1, 123, 1), high = Upper(key);
  Slice lower(key), upper(high);
  auto txn = Begin(0);
  Check(txn->PutUnlock(CF(), key, Value(key)));
  Commit(txn.get(), 0);
  // Match GaussDB's snapshot-xmin protection, including the hand-off where
  // an older writer ends before a younger reader starts its iterator.
  {
    auto a = Begin(0);
    auto b = Begin(1);
    const auto b_ro = Read();
    Commit(a.get(), 0);
    std::unique_ptr<Iterator> bi(b->GetIterator(b_ro, CF()));
    bi->Seek(key);
    Require(bi->Valid(), "snapshot xmin advanced past a live reader");
    Check(bi->status());
    bi.reset();
    auto c = Begin(2);
    const auto c_ro = Read();
    Check(b->Rollback());
    End(1);
    std::unique_ptr<Iterator> ci(c->GetIterator(c_ro, CF()));
    ci->Seek(key);
    Require(ci->Valid(), "snapshot xmin hand-off failed");
    Check(ci->status());
    ci.reset();
    Check(c->Rollback());
    End(2);
  }
  const auto old_csn = next_csn_.load();
  auto old = Begin(1);
  auto ro = Read();
  ro.snapshot_csn = old_csn;
  ro.iterate_lower_bound = &lower;
  ro.iterate_upper_bound = &upper;
  std::unique_ptr<Iterator> old_view(old->GetIterator(ro, CF()));
  old_view->Seek(key);
  Require(old_view->Valid(), "old iterator missing key");
  for (unsigned round = 0; round < 8; ++round) {
    txn = Begin(0);
    Check(txn->Delete(CF(), key));
    Check(static_cast<GaussdbTxn*>(txn.get())->FlushWriteBufferToDB());
    auto vr = Read();
    vr.iterate_lower_bound = &lower;
    vr.iterate_upper_bound = &upper;
    auto versions = Versions(txn.get(), vr);
    versions->SeekToFirst();
    Require(
        versions->Valid() && versions->Entry().xmax_type == SequenceType::XID,
        "pending delete is not exposed as XID");
    versions.reset();
    Check(txn->Rollback());
    End(0);
    txn = Begin(0);
    txn->SetSavePoint();
    Check(txn->PutUnlock(CF(), key, "savepoint"));
    Check(static_cast<GaussdbTxn*>(txn.get())->FlushWriteBufferToDB());
    Check(txn->RollbackToSavePoint());
    Check(txn->Rollback());
    End(0);
    Check(db_->Flush(FlushOptions(), CF()));
  }
  txn = Begin(0);
  Result result;
  Require(Locate(txn.get(), key, result), "rollback lost committed value");
  Check(db_->CompactRange(CompactRangeOptions(), CF(), nullptr, nullptr));
  old_view->Seek(key);
  Require(old_view->Valid() && old_view->value() == Slice(Value(key)),
          "old view changed");
  old_view.reset();
  old.reset();
  End(1);
  // Expand a bound and reverse a live iterator; no permanently pruned files.
  auto left = Key(Line, 1, 1, 1, 1), right = Key(Line, 1, 1, 999, 1);
  for (const auto& k : {left, right}) Check(txn->PutUnlock(CF(), k, Value(k)));
  Commit(txn.get(), 0);
  Check(db_->Flush(FlushOptions(), CF()));
  Check(db_->CompactRange(CompactRangeOptions(), CF(), nullptr, nullptr));
  // Exercise real MultiGet in the tool before performance: repeated,
  // unordered keys and per-key deletion, both empty and nonempty WBWI.
  {
    auto reader = Begin(0);
    const auto missing = Key(Line, 1, 1, 99999999, 1);
    std::array<Slice, 4> keys{right, left, right, missing};
    for (bool buffered : {false, true}) {
      if (buffered) {
        Check(reader->PutUnlock(CF(), left, Value(left)));
        Check(reader->Delete(CF(), right));
      }
      std::array<PinnableSlice, 4> values;
      std::array<Status, 4> statuses;
      reader->MultiGet(Read(), CF(), keys.size(), keys.data(), values.data(),
                       statuses.data(), false);
      for (size_t i = 0; i < keys.size(); ++i) {
        std::string value;
        auto expected = reader->Get(Read(), CF(), keys[i], &value);
        Require(expected.ToString() == statuses[i].ToString(), "multi status");
        if (expected.ok()) Require(values[i] == Slice(value), "multi result");
      }
    }
    Check(reader->Rollback());
    End(0);
  }
  // Exercise the actual missing-c_id range on SST, not only exact-key
  // probes in memtables: Noop Bloom must not reject its shorter prefix.
  txn = Begin(0);
  for (unsigned i = 0; i < 200; ++i) {
    auto order = Key(Orders, 1, 1, 1 + i % 7, 10000000 + i);
    Check(txn->PutUnlock(CF(), order, Value(order)));
  }
  Commit(txn.get(), 0);
  Check(db_->Flush(FlushOptions(), CF()));
  txn = Begin(0);
  {
    auto first = Key(Orders, 1, 1, 0, 0, true);
    auto last = Key(Orders, 1, 2, 0, 0, true);
    Slice lo(first), hi(last);
    auto range = Read();
    range.iterate_lower_bound = &lo;
    range.iterate_upper_bound = &hi;
    std::unique_ptr<Iterator> scan(txn->GetIterator(range, CF()));
    unsigned rows = 0;
    for (scan->Seek(first); scan->Valid(); scan->Next()) {
      const auto oid = UnBE(scan->key().data() + 23, 8);
      Require(oid >= 10000000 && oid < 10000200, "orders range escaped");
      Require(scan->value() == Slice(Value(scan->key().ToString())),
              "orders range value");
      ++rows;
    }
    Check(scan->status());
    Require(rows == 200, "orders range missed SST keys");
  }
  txn.reset();
  End(0);
  txn = Begin(0);
  auto small = Key(Line, 1, 1, 2, 1);
  Slice mutable_upper(small);
  ro = Read();
  ro.iterate_upper_bound = &mutable_upper;
  std::unique_ptr<Iterator> it(txn->GetIterator(ro, CF()));
  it->Seek(key);
  Require(!it->Valid(), "upper bound ignored");
  auto large = Upper(right);
  mutable_upper = Slice(large);
  it->Seek(key);
  Require(it->Valid() && it->key() == Slice(key), "bound expansion failed");
  it->SeekForPrev(right);
  Require(it->Valid() && it->key() == Slice(right), "reverse failed");
  it.reset();
  txn.reset();
  End(0);
  // Validate the actual concurrent insert/delete projection before any timed
  // 40M run. It includes the Noop partial-key range and snapshot-xmin handoff.
  txn = Begin(0);
  for (unsigned w = 1; w <= 100; ++w) {
    for (unsigned i = 1000; i < 1300; ++i) {
      auto stock = Key(Stock, w, 0, i);
      Check(txn->PutUnlock(CF(), stock, Value(stock)));
    }
  }
  Commit(txn.get(), 0);
  txn.reset();
  const auto clients = c_.clients, batches = c_.batches;
  c_.clients = 4;
  c_.batches = 2;
  Mixed(false);
  Mixed(true);
  c_.clients = clients;
  c_.batches = batches;
  Snapshot(c_.path + "-checkpoint");
  {
    Config frozen = c_;
    frozen.path += "-checkpoint";
    Bench snapshot(frozen);
    auto reader = snapshot.Begin(0);
    Require(snapshot.Locate(reader.get(), key, result),
            "checkpoint lost committed key");
    reader.reset();
    snapshot.End(0);
  }
  Open();
  txn = Begin(0);
  Require(Locate(txn.get(), key, result), "reopen lost key");
  txn.reset();
  End(0);
  Close();
  const std::string child_path = c_.path + "-crash";
  const auto pid = fork();
  Require(pid >= 0, "fork failed");
  if (pid == 0) {
    const std::string arg = "--db=" + child_path;
    const std::string count = "--keys=" + std::to_string(c_.keys);
    execl("/proc/self/exe", "index_iterator_bench", "--mode=crash_writer",
          arg.c_str(), count.c_str(), static_cast<char*>(nullptr));
    std::_Exit(127);
  }
  int status = 0;
  Require(waitpid(pid, &status, 0) == pid && WIFEXITED(status) &&
              WEXITSTATUS(status) == 0,
          "crash writer failed");
  Config recovery = c_;
  recovery.path = child_path;
  Bench recovered(recovery);
  std::vector<Transaction*> prepared =
      recovered.db_->GetAllRecoveredPreparedTransactions();
  Require(prepared.size() == 1, "prepared recovery count");
  for (auto* p : prepared) {
    Check(p->Rollback());
    delete p;
  }
  auto rtxn = recovered.Begin(0);
  Require(recovered.Locate(rtxn.get(), key, result),
          "WAL recovery lost committed key");
  std::string v;
  Require(
      rtxn->Get(recovered.Read(), recovered.CF(), Key(Line, 1, 1, 124, 1), &v)
          .IsNotFound(),
      "prepared rollback visible");
  rtxn.reset();
  recovered.End(0);
  std::cout << "{\"correctness\":\"passed\",\"coverage\":\"versions,rollback,"
               "savepoint,flush,compaction,old-view,bounds,reverse,reopen,WAL,"
               "prepared-recovery\"}"
            << std::endl;
}
}  // namespace
int main(int argc, char** argv) {
  try {
    Config c;
    for (int i = 1; i < argc; ++i) {
      std::string arg(argv[i]);
      auto eq = arg.find('=');
      Require(arg.rfind("--", 0) == 0 && eq != std::string::npos,
              "use --name=value");
      const auto name = arg.substr(2, eq - 2), val = arg.substr(eq + 1);
      if (name == "mode")
        c.mode = val;
      else if (name == "db")
        c.path = val;
      else if (name == "checkpoint")
        c.checkpoint = val;
      else if (name == "locate")
        c.locate = val;
      else if (name == "keys")
        c.keys = std::stoull(val);
      else if (name == "reads")
        c.reads = std::stoull(val);
      else if (name == "seeks")
        c.seeks = std::stoull(val);
      else if (name == "threads")
        c.threads = std::stoul(val);
      else if (name == "clients")
        c.clients = std::stoul(val);
      else if (name == "batches")
        c.batches = std::stoul(val);
      else if (name == "pin-workers")
        c.pin_workers = val == "1";
      else if (name == "hardware")
        c.hardware = val == "1";
      else if (name == "guard-batches")
        c.guard_batches = std::stoul(val);
      else if (name == "warm")
        c.warm = val == "1";
      else if (name == "accelerate")
        c.accelerate = val == "1";
      else if (name == "run-directory")
        c.run_directory = val == "1";
      else if (name == "level-route")
        c.level_route = val == "1";
      else if (name == "l0-filter-first")
        c.l0_filter_first = val == "1";
      else if (name == "latest-value-cache")
        c.latest_value_cache = val == "1";
      else if (name == "latest-cache-multiget")
        c.latest_cache_multiget = val == "1";
      else if (name == "latest-cache-mb")
        c.latest_cache_mb = std::stoul(val);
      else if (name == "long-scans")
        c.long_scans = val == "1";
      else if (name == "scan-rows")
        c.scan_rows = std::stoul(val);
      else if (name == "short-queries")
        c.short_queries = std::stoul(val);
      else if (name == "stock-queries")
        c.stock_queries = std::stoul(val);
      else if (name == "cached")
        c.cached = val == "1";
      else
        throw std::runtime_error("unknown argument: " + name);
    }
    Require(!c.path.empty() && c.keys != 0, "--db and nonzero --keys required");
    Require(c.locate == "get" || c.locate == "iterator", "invalid --locate");
    std::cout << std::setprecision(12)
              << "{\"config\":\"index-only\",\"mode\":\"" << c.mode
              << "\",\"keys\":" << c.keys
              << ",\"metadata\":64,\"key_bytes\":72,\"value_bytes\":24,\"cache_"
                 "bytes\":4294967296,\"cache\":\"HyperClock\",\"cached_index\":"
              << c.cached << ",\"accelerate\":" << c.accelerate
              << ",\"run_directory\":" << c.run_directory
              << ",\"level_route\":" << c.level_route
              << ",\"latest_value_cache\":" << c.latest_value_cache
              << ",\"latest_cache_multiget\":" << c.latest_cache_multiget
              << ",\"scan_rows\":" << c.scan_rows
              << ",\"short_queries\":" << c.short_queries
              << ",\"stock_queries\":" << c.stock_queries
              << ",\"long_scans\":" << c.long_scans << ",\"warm\":" << c.warm
              << ",\"XLOG\":false,\"WAL\":true,\"locate\":\"" << c.locate
              << "\"}" << std::endl;
    Bench b(c);
    if (c.mode == "prepare")
      b.Prepare();
    else if (c.mode == "staged_pure_guard") {
      b.State("start");
      b.PureWrite(false);
      b.State("after_put");
      b.Drain("put_flush_drain");
      b.State("before_delete");
      b.PureWrite(true);
      b.State("after_delete");
      b.Drain("delete_flush_drain");
      b.State("finish");
    } else if (c.mode == "forward_guard") {
      b.State("start");
      b.Ranges(false, "forward_guard_warmup");
      b.Ranges(false, "forward_guard_measure");
      b.State("finish");
    } else if (c.mode == "latest_point")
      b.LatestPointSuite();
    else if (c.mode == "point_cpu")
      b.PointCpuSuite();
    else if (c.mode == "read_stress")
      b.ReadStress();
    else if (c.mode == "sql_read_stress")
      b.SqlReadStress();
    else if (c.mode == "suite")
      b.Suite();
    else if (c.mode == "prepare_delete") {
      // A repeatable deletion guard uses one identical, quiescent post-insert
      // snapshot. Otherwise faster insertions change the background overlap
      // of the immediately following deletion phase.
      Require(!c.checkpoint.empty(), "prepare_delete requires --checkpoint");
      b.Mixed(false);
      b.Drain("prepare_delete_drain");
      b.Snapshot(c.checkpoint);
    } else if (c.mode == "delete_guard") {
      b.State("start");
      b.Mixed(true);
      b.Drain("delete_guard_drain");
      b.State("after_delete");
      b.PureWrite(false);
      b.PureWrite(true);
      b.Drain("pure_guard_drain");
      b.State("finish");
    } else if (c.mode == "pure_guard") {
      b.State("start");
      b.PureWrite(false);
      b.PureWrite(true);
      b.Drain("pure_guard_drain");
      b.State("finish");
    } else if (c.mode == "l0_multi_run")
      b.L0MultiRun();
    else if (c.mode == "correctness")
      b.Correctness();
    else if (c.mode == "crash_writer")
      b.CrashWriter();
    else
      throw std::runtime_error("unknown mode");
    return 0;
  } catch (const std::exception& e) {
    std::cerr << "index_iterator_bench: " << e.what() << std::endl;
    return 2;
  }
}

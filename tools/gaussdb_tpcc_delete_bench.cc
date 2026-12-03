// Copyright (c) 2026. Licensed under Apache 2.0 / GPLv2.
// Storage replay of gen_workload_delete.py, not a SQL executor. See plan's
// explicit fixture projections. JSON parsing and plan compilation are untimed.
#include <rapidjson/document.h>
#include <algorithm>
#include <array>
#include <atomic>
#include <charconv>
#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <ctime>
#include <deque>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <memory>
#include <mutex>
#include <numeric>
#include <set>
#include <stdexcept>
#include <string_view>
#include <thread>
#include <vector>

#include "rocksdb/advanced_cache.h"
#include "rocksdb/db.h"
#include "rocksdb/slice_transform.h"
#include "rocksdb/statistics.h"
#include "rocksdb/table.h"
#include "rocksdb/utilities/transaction_db.h"
#include "test_util/kvpack_point_comparator.h"
#include "tools/gaussdb_delta_validation_fs.h"
#include "utilities/transactions/gaussdb/lsn_csn_log.h"

namespace ROCKSDB_NAMESPACE {
namespace delete_replay {
using Clock = std::chrono::steady_clock;
constexpr unsigned kWorkers = 64, kIndex = 1, kDelta = 2, kDesc = 3;
constexpr unsigned kHistory = 8;
constexpr uint64_t kCuRows = 60000;
constexpr const char* kNames[] = {"default", "index", "delta", "cudesc"};
constexpr unsigned kColumns[] = {9, 11, 21, 5, 17, 8, 4, 10, 8};
constexpr unsigned kInsertBytes[] = {128, 192, 768, 128, 384, 96, 48, 128, 96};
constexpr unsigned kPatchBytes[] = {40, 48, 64, 40, 48, 40, 32, 40, 40};
void Require(bool ok, const std::string& message) {
  if (!ok) throw std::runtime_error(message);
}
void Check(const Status& status) { Require(status.ok(), status.ToString()); }
uint64_t ParseNumber(std::string_view text) {
  uint64_t number = 0;
  const auto result =
      std::from_chars(text.data(), text.data() + text.size(), number);
  Require(result.ec == std::errc() && result.ptr == text.data() + text.size(),
          "invalid unsigned option value");
  return number;
}
double Seconds(Clock::time_point start) {
  return std::chrono::duration<double>(Clock::now() - start).count();
}
void Big(std::string& out, uint64_t n, unsigned bytes = 8) {
  for (unsigned i = bytes; i; --i) out.push_back(char(n >> ((i - 1) * 8)));
}
uint64_t Number(const char* p, unsigned n = 8) {
  uint64_t out = 0;
  for (unsigned i = 0; i < n; ++i) out = (out << 8) | uint8_t(p[i]);
  return out;
}
std::string Unhex(const char* text) {
  std::string out;
  auto digit = [](char c) { return c <= '9' ? c - '0' : c - 'a' + 10; };
  for (; *text; text += 2) out.push_back(char(digit(text[0]) * 16 + digit(text[1])));
  return out;
}
std::string Meta(unsigned table, bool index = false) {
  std::string out;
  Big(out, 1, 4);
  Big(out, 100 + table + (index ? 1000 : 0), 4);
  if (index) { out.push_back(char(test::KVPackPointComparator::kNoTag)); out.append(2, '\0'); }
  return out;
}
std::string Delta(unsigned table, uint64_t tid, uint64_t event = 0) {
  auto out = Meta(table);
  Big(out, tid / kCuRows + 1);
  Big(out, tid % kCuRows, 4);
  if (event) Big(out, event);
  return out;
}
std::string CompactDeleteKey(unsigned table, uint64_t cuid, uint64_t event) {
  auto out = Meta(table);
  Big(out, cuid);
  Big(out, UINT32_MAX, 4);
  Big(out, event);
  return out;
}
std::string CompactDeleteBitmap(const std::vector<uint64_t>& tids) {
  std::string value(1 + (kCuRows + 7) / 8, '\0');
  value[0] = 1;  // Benchmark tag standing in for the reference BITMAP_MODE.
  for (uint64_t tid : tids) {
    const auto offset = tid % kCuRows;
    value[1 + offset / 8] |= char(1U << (offset % 8));
  }
  return value;
}
std::string Desc(unsigned table, uint64_t cu, unsigned col) {
  auto out = Meta(table); Big(out, col, 4); Big(out, cu); return out;
}
std::string Value(unsigned table, uint64_t tid, uint64_t event, bool initial) {
  std::string out; Big(out, tid); Big(out, event);
  out.resize(initial ? kInsertBytes[table] : kPatchBytes[table], char(table + 1));
  return out;
}
uint64_t Hash(unsigned cf, const Slice& key, const Slice& value) {
  uint64_t hash = cf;
  for (char c : key.ToStringView()) hash = (hash ^ uint8_t(c)) * UINT64_C(1099511628211);
  for (char c : value.ToStringView()) hash = (hash ^ uint8_t(c)) * UINT64_C(1099511628211);
  return hash;
}
struct Seed {
  unsigned table;
  uint64_t tid;
  std::string key;
  bool delta;
  std::atomic<bool> alive{true};
};
struct Command {
  unsigned table;
  bool remove;
  std::string kind, prefix, lower, upper;
  uint64_t statement, event;
  std::vector<uint64_t> expected;
  unsigned logical_commands = 1;
  bool warehouse_increment = false;
};
struct Result {
  uint64_t commands = 0, transactions = 0, rows = 0, index_get = 0, index_seek = 0,
           index_next = 0, delta_seek = 0, delta_next = 0, desc_get = 0,
           delta_put = 0, delta_bitmap_put = 0, index_delete = 0,
           delta_delete = 0, history_predicates = 0, history_statements = 0,
           warehouse_statements_saved = 0;
  std::vector<uint64_t> latency;
  std::array<std::vector<uint64_t>, 9> table_latency;
  std::array<uint64_t, 9> table_delta_next{};
  std::array<uint64_t, 9> table_index_next{};
};
struct ReplayOptions {
  bool acceleration = true;
  bool reference_transactions = false;
  bool cu_memtable = true;
  bool history_relation_scan = false;
  bool concurrent_memtable_writes = true;
  unsigned active_clients = kWorkers;
  unsigned stock_statements_per_txn = 1;
  unsigned history_predicates_per_delete = 1;
  unsigned warehouse_statements_per_update = 1;
  uint64_t write_group_bytes = DBOptions().max_write_batch_group_size_bytes;
  uint64_t write_yield_us = DBOptions().write_thread_max_yield_usec;
};
class Engine;
class Txn {
 public:
  Txn(Engine& engine, unsigned worker);
  ~Txn();
  void Commit();
  ReadOptions Read() const;
  Engine& engine;
  unsigned worker;
  uint64_t snapshot;
  uint64_t xmin;
  std::unique_ptr<Transaction> tx;
};
class Engine {
 public:
  Engine(std::string path, const ReplayOptions& replay, bool recover)
      : reference_transactions(replay.reference_transactions),
        path_(std::move(path)) {
    Require(std::filesystem::exists(path_) == recover,
            recover ? "existing DB path required for WAL recovery"
                    : "new DB path required");
    active_.fill(UINT64_MAX);
    xmins_.fill(UINT64_MAX);
    fs_ = std::make_shared<read_chain_bench::ValidationCountFS>();
    env_ = NewCompositeEnv(fs_);
    cache_ = HyperClockCacheOptions(UINT64_C(6) << 30, 4096, 8).MakeSharedCache();
    options_.env = env_.get();
    options_.listeners.push_back(fs_);
    options_.create_if_missing = options_.create_missing_column_families =
        !recover;
    options_.write_wal_to_xlog = options_.write_manifest_to_xlog = false;
    options_.txndb_keep_min_log_policy = TxnDBKeepMinLogPolicy::kDoNotKeepLog;
    options_.statistics = CreateDBStatistics();
    options_.allow_concurrent_memtable_write = replay.concurrent_memtable_writes;
    options_.max_write_batch_group_size_bytes = replay.write_group_bytes;
    options_.write_thread_max_yield_usec = replay.write_yield_us;
#ifndef DELETE_GDCT
    options_.enable_sst_tiering = false;
    options_.enable_index_cf_acceleration = replay.acceleration;
    options_.enable_delta_cf_acceleration = replay.acceleration;
    options_.delta_cf_use_cu_memtable = replay.acceleration && replay.cu_memtable;
    options_.enable_cudesc_cf_acceleration = replay.acceleration;
    options_.index_cf_cache_index_and_filter_blocks = false;
    options_.delta_cf_cache_index_and_filter_blocks = false;
    options_.cudesc_cf_cache_index_and_filter_blocks = false;
#endif
    txn_options_.write_policy = GAUSSDB;
    txn_options_.default_write_batch_flush_threshold = 0;
    txn_options_.get_oldest_xid_callback = [this] { return oldest_.load(); };
    txn_options_.get_dws_csn_callback = [](uint64_t) { return uint64_t(COMMITSEQNO_INPROGRESS); };
    txn_options_.interrupt_callback = [] { return false; };
    txn_options_.rollback_deletion_type_callback = [](TransactionDB*, ColumnFamilyHandle*, const Slice&) { return false; };
    for (unsigned cf = 0; cf < 4; ++cf) {
      ColumnFamilyOptions o;
      if (cf == kDelta) {
        o.write_buffer_size = size_t{256} << 20;
        o.max_write_buffer_number = 3;
        o.min_write_buffer_number_to_merge = 2;
        o.arena_block_size = 64U << 10;
        o.prefix_extractor.reset(NewCappedPrefixTransform(16));
#ifdef DELETE_GDCT
        o.delta_options.enable_gdct = replay.acceleration;
#endif
      }
      if (cf == kIndex) { o.comparator = &comparator_; o.prefix_extractor.reset(NewNoopTransform()); }
      BlockBasedTableOptions table;
      table.block_cache = cache_;
      table.cache_index_and_filter_blocks = false;
      table.cache_index_and_filter_blocks_with_high_priority = false;
      table.pin_l0_filter_and_index_blocks_in_cache = false;
      o.table_factory.reset(NewBlockBasedTableFactory(table));
      descriptors_.emplace_back(kNames[cf], o);
    }
    Open();
    std::cout << "effective db write_group_bytes=" << replay.write_group_bytes
              << " write_yield_us=" << replay.write_yield_us
              << " concurrent_memtable_writes="
              << replay.concurrent_memtable_writes
              << " reference_transactions=" << reference_transactions << '\n';
    for (unsigned cf = 0; cf < 4; ++cf) {
      const auto o = db->GetOptions(handles[cf]);
      const auto* table = o.table_factory->GetOptions<BlockBasedTableOptions>();
      Require(table && table->block_cache == cache_ && !table->cache_index_and_filter_blocks,
              "cache/metadata policy mismatch");
      std::cout << "effective cf=" << kNames[cf] << " buffer=" << o.write_buffer_size
                << " max_buffers=" << o.max_write_buffer_number
                << " min_merge=" << o.min_write_buffer_number_to_merge
                << " memtable=" << o.memtable_factory->Name() << '\n';
    }
  }
  ~Engine() { Close(); }
  void Open() { Check(TransactionDB::Open(options_, txn_options_, path_, descriptors_, &handles, &db)); }
  void Close() {
    for (auto* h : handles) delete h;
    handles.clear(); delete db; db = nullptr;
  }
  void RefreshOldest() {
    uint64_t oldest = next_xid_;
    for (auto xid : active_) oldest = std::min(oldest, xid);
    for (auto xmin : xmins_) oldest = std::min(oldest, xmin);
    oldest_.store(oldest);
  }
  std::array<uint64_t, 4> Digest(CommitSequenceNumber recovery_snapshot = 0) {
    std::array<uint64_t, 4> out{};
    Txn tx(*this, 0);
    for (unsigned cf = 1; cf < 4; ++cf) {
      auto ro = tx.Read(); ro.total_order_seek = true;
      if (recovery_snapshot != 0) ro.snapshot_csn = recovery_snapshot;
      std::unique_ptr<Iterator> it(tx.tx->GetIterator(ro, handles[cf]));
      for (it->SeekToFirst(); it->Valid(); it->Next()) {
        ++out[cf];
        out[0] += Hash(cf, it->key(), it->value());
      }
      Check(it->status());
    }
    return out;
  }
  void Drain() {
    FlushOptions flush; flush.wait = true;
    Check(db->Flush(flush, handles));
    // DB wait uses native running/pending counters, not a fixed arbitrary delay.
    for (;;) {
      uint64_t pending = 0, n;
      for (auto* cf : handles)
        for (const auto& p : {DB::Properties::kMemTableFlushPending, DB::Properties::kCompactionPending,
                              DB::Properties::kNumRunningFlushes, DB::Properties::kNumRunningCompactions}) {
          Require(db->GetIntProperty(cf, p, &n), "missing drain property"); pending += n;
        }
      if (!pending) break;
      std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    Check(db->FlushWAL(true));
    Check(db->VerifyChecksum());
  }
  void CheckpointSeed() {
    uint64_t redo_log_number = 1;
    Check(db->Checkpoint(&redo_log_number, handles));
    std::cout << "WAL_SEED_CHECKPOINT redo_log_number=" << redo_log_number
              << '\n';
  }
  [[noreturn]] void ExitWithoutDrain() {
    uint64_t active = 0;
    Require(db->GetIntProperty(handles[kDelta],
                               DB::Properties::kNumEntriesActiveMemTable,
                               &active),
            "missing Delta memtable entry count");
    Require(active > 0, "WAL trial requires unflushed Delta records");
    Check(db->FlushWAL(true));
    std::cout << "WAL_SYNCED_BEFORE_EXIT delta_active_entries=" << active
              << '\n';
    std::_Exit(0);
  }
  void IO(const char* label) {
    constexpr const char* cf_names[] = {"delta", "index", "cudesc", "default", "unattributed"};
    uint64_t total = 0;
    for (unsigned cf = 0; cf < 5; ++cf) {
      uint64_t flush = fs_->cf_bytes[cf][0].load(), compact = fs_->cf_bytes[cf][1].load();
      total += flush + compact;
      std::cout << "io phase=" << label << " cf=" << cf_names[cf]
                << " flush=" << flush << " compact=" << compact << " total=" << flush + compact
                << " measured_flush=" << fs_->measured_cf_bytes[cf][0].load()
                << " measured_compact=" << fs_->measured_cf_bytes[cf][1].load() << '\n';
    }
    Require(total == fs_->sst.load() && fs_->cf_bytes[4][0].load() + fs_->cf_bytes[4][1].load() == 0,
            "SST attribution mismatch");
    Require(fs_->failed_write_requests.load() == 0, "failed filesystem writes");
    std::cout << "io_total phase=" << label << " sst=" << fs_->sst.load() << " wal=" << fs_->wal.load()
              << " other=" << fs_->other.load()
              << " measured_wal=" << fs_->measured_wal.load()
              << " measured_other=" << fs_->measured_other.load() << '\n';
    uint64_t retained_wal = 0, retained_metadata = 0;
    for (const auto& file : std::filesystem::recursive_directory_iterator(path_)) {
      if (!file.is_regular_file()) continue;
      if (file.path().extension() == ".log") retained_wal += file.file_size();
      else if (file.path().extension() != ".sst") retained_metadata += file.file_size();
    }
    std::cout << "retained phase=" << label << " wal=" << retained_wal
              << " metadata=" << retained_metadata << '\n';
  }
  TransactionDB* db = nullptr;
  const bool reference_transactions;
  std::vector<ColumnFamilyHandle*> handles;
  std::mutex state_mutex_;
  std::array<std::mutex, 256> row_locks;
  std::array<uint64_t, kWorkers> active_;
  std::array<uint64_t, kWorkers> xmins_;
  uint64_t next_xid_ = 10000;
  std::atomic<uint64_t> next_csn_{100}, oldest_{10000};
  std::shared_ptr<Statistics> stats() { return options_.statistics; }
  uint64_t cache_misses() { return stats()->getTickerCount(BLOCK_CACHE_MISS); }
  void BeginMeasurement() { fs_->measuring.store(true); }
 private:
  std::string path_;
  std::shared_ptr<read_chain_bench::ValidationCountFS> fs_;
  std::unique_ptr<Env> env_;
  std::shared_ptr<Cache> cache_;
  test::NativeKVPackComparator comparator_;
  DBOptions options_;
  TransactionDBOptions txn_options_;
  std::vector<ColumnFamilyDescriptor> descriptors_;
};
Txn::Txn(Engine& e, unsigned id) : engine(e), worker(id) {
  uint64_t xid;
  { std::lock_guard<std::mutex> lock(e.state_mutex_);
    xid = e.next_xid_++; e.active_[id] = xid;
    xmin = xid; for (auto active : e.active_) xmin = std::min(xmin, active);
    e.xmins_[id] = xmin; e.RefreshOldest(); snapshot = e.next_csn_.load(); }
  WriteOptions write;
  TransactionOptions transaction;
  if (e.reference_transactions) {
    write.protection_bytes_per_key = 8;
    transaction.deadlock_detect = true;
  }
  tx.reset(e.db->BeginTransaction(write, transaction));
  Require(tx != nullptr, "BeginTransaction failed");
  if (e.reference_transactions) {
    tx->SetSnapshot();
    tx->DisableIndexing();
  }
  Check(tx->SetName(std::to_string(xid)));
}
Txn::~Txn() {
  tx.reset();
  std::lock_guard<std::mutex> lock(engine.state_mutex_);
  engine.active_[worker] = engine.xmins_[worker] = UINT64_MAX; engine.RefreshOldest();
}
void Txn::Commit() { Check(tx->Prepare()); Check(tx->CommitWithCsn(engine.next_csn_.fetch_add(1))); }
ReadOptions Txn::Read() const {
  ReadOptions ro; ro.xmin = xmin; ro.snapshot_csn = snapshot;
  ro.auto_prefix_mode = true; return ro;
}
class Replay {
 public:
  Replay(Engine& engine, const rapidjson::Document& plan,
         bool compact_order_line, const ReplayOptions& options)
      : e(engine),
        compact_order_line_(compact_order_line),
        active_clients_(std::min(options.active_clients, plan["clients"].Size())),
        stock_statements_per_txn_(options.stock_statements_per_txn),
        history_predicates_per_delete_(options.history_predicates_per_delete),
        warehouse_statements_per_update_(options.warehouse_statements_per_update),
        history_relation_scan_(options.history_relation_scan),
        indexed_history_(plan["config"].HasMember("history_index") &&
                         plan["config"]["history_index"].GetBool()) {
    Require(!indexed_history_ ||
                (!history_relation_scan_ && history_predicates_per_delete_ == 1),
            "history relation scans and grouped scan predicates require an unindexed plan");
    for (const auto& source : plan["seed"].GetArray()) {
      seeds.emplace_back(); auto& row = seeds.back();
      row.table = source["table"].GetUint(); row.tid = source["tid"].GetUint64();
      auto tail = Unhex(source["key"].GetString());
      if (!tail.empty()) row.key = Meta(row.table, true) + tail;
      row.delta = source["delta"].GetBool();
      by_table[row.table].push_back(&row);
      cus.emplace(row.table, row.tid / kCuRows + 1);
    }
    const auto& history = plan["base_rows"]["history"];
    for (uint64_t row = 0; row < history.GetUint64(); row += kCuRows) {
      cus.emplace(kHistory, row / kCuRows + 1);
    }
    for (const auto& client : plan["clients"].GetArray()) {
      const auto client_id = commands.size();
      commands.emplace_back();
      for (const auto& source : client.GetArray()) {
        Command c; c.table = source["table"].GetUint(); c.remove = source["delete"].GetBool();
        c.kind = source["kind"].GetString(); c.statement = source["statement"].GetUint64();
        c.event = 2 + (uint64_t(client_id) << 40) + c.statement;
        c.prefix = Meta(c.table, true) + Unhex(source["prefix"].GetString());
        c.lower = Meta(c.table, true) + Unhex(source["lower"].GetString());
        if (*source["upper"].GetString()) c.upper = Meta(c.table, true) + Unhex(source["upper"].GetString());
        for (const auto& tid : source["expected"].GetArray()) c.expected.push_back(tid.GetUint64());
        c.warehouse_increment = source.HasMember("warehouse_increment") &&
                                source["warehouse_increment"].GetBool();
        auto& stream = commands.back();
        // Generated warehouse updates are positive additions to one balance.
        // The SQL candidate sums adjacent increments before writing one version.
        if (warehouse_statements_per_update_ > 1 && c.warehouse_increment &&
            !stream.empty()) {
          auto& previous = stream.back();
          if (previous.warehouse_increment && previous.prefix == c.prefix &&
              previous.expected == c.expected &&
              previous.logical_commands < warehouse_statements_per_update_) {
            ++previous.logical_commands;
            continue;
          }
        }
        stream.push_back(std::move(c));
      }
    }
    Require(!commands.empty(), "replay needs at least one client stream");
  }
  Seed& Row(unsigned table, uint64_t tid) {
    auto& rows = by_table[table];
    auto it = std::lower_bound(rows.begin(), rows.end(), tid, [](const Seed* a, uint64_t b) { return a->tid < b; });
    Require(it != rows.end() && (*it)->tid == tid, "unseeded row returned by engine"); return **it;
  }
  template<class F> void Parallel(F fn) {
    std::mutex mutex; std::condition_variable ready_cv;
    unsigned ready = 0; bool go = false; std::exception_ptr error;
    std::vector<std::thread> workers;
    for (unsigned id = 0; id < active_clients_; ++id) workers.emplace_back([&, id] {
      { std::unique_lock<std::mutex> lock(mutex); ++ready; ready_cv.notify_all(); ready_cv.wait(lock, [&] { return go; }); }
      try { fn(id); } catch (...) { std::lock_guard<std::mutex> lock(mutex); if (!error) error = std::current_exception(); }
    });
    { std::unique_lock<std::mutex> lock(mutex); ready_cv.wait(lock, [&] { return ready == active_clients_; }); go = true; }
    ready_cv.notify_all(); for (auto& t : workers) t.join(); if (error) std::rethrow_exception(error);
  }
  void Prepare(bool persist) {
    auto start = Clock::now();
    std::vector<Seed*> rows; for (auto& row : seeds) rows.push_back(&row);
    std::atomic<size_t> next{0};
    Parallel([&](unsigned id) {
      for (;;) {
        const auto first = next.fetch_add(256); if (first >= rows.size()) break;
        Txn tx(e, id);
        for (size_t i = first; i < std::min(first + 256, rows.size()); ++i) {
          const auto& row = *rows[i]; std::string tid; Big(tid, row.tid);
          if (!row.key.empty()) Check(tx.tx->PutUnlock(e.handles[kIndex], row.key, tid));
          if (row.delta) Check(tx.tx->PutUnlock(e.handles[kDelta], Delta(row.table, row.tid, 1), Value(row.table, row.tid, 1, true)));
        }
        Check(tx.tx->FlushWriteBufferToDB()); tx.Commit();
      }
    });
    { Txn tx(e, 0);
      for (auto cu : cus) for (unsigned col = 0; col <= Columns(cu.first); ++col)
        Check(tx.tx->PutUnlock(e.handles[kDesc], Desc(cu.first, cu.second, col), std::string(256, char(cu.first + 1))));
      Check(tx.tx->FlushWriteBufferToDB()); tx.Commit(); }
    if (persist) e.Drain();
    // Warm through the transaction API; a root/native implicit iterator would
    // disable optional payload retirement by changing the read contract.
    const auto digest = e.Digest();
    std::cout << "prepare seconds=" << Seconds(start) << " seed_rows=" << rows.size()
              << " index=" << digest[kIndex] << " delta=" << digest[kDelta]
              << " persist=" << persist << " cache_misses=" << e.cache_misses() << '\n';
  }
  void ReadRow(Txn& tx, unsigned table, uint64_t tid, Result& r, std::set<uint64_t>& seen) {
    auto prefix = Delta(table, tid); auto ro = tx.Read(); ro.prefix_same_as_start = true;
    std::unique_ptr<Iterator> it(tx.tx->GetIterator(ro, e.handles[kDelta])); ++r.delta_seek;
    for (it->Seek(prefix); it->Valid() && it->key().starts_with(prefix); it->Next()) ++r.delta_next;
    Check(it->status());
    const auto cu = tid / kCuRows + 1;
    if (!seen.insert(cu).second) return;
    const unsigned columns = table == 7 ? kColumns[table] : std::min(3U, kColumns[table]);
    for (unsigned col = 0; col <= columns; ++col) {
      std::string value; Check(tx.tx->Get(ro, e.handles[kDesc], Desc(table, cu, col), &value)); ++r.desc_get;
    }
  }
  void Execute(const Command& c, Txn& tx, Result& r) {
    const auto delta_next_before = r.delta_next;
    const auto index_next_before = r.index_next;
    auto ro = tx.Read();
    std::vector<uint64_t> found;
    if (c.kind == "get") {
      std::string tid; auto s = tx.tx->Get(ro, e.handles[kIndex], c.prefix, &tid); ++r.index_get;
      if (!s.IsNotFound()) { Check(s); Require(tid.size() == 8, "bad TID"); found.push_back(Number(tid.data())); }
    } else {
      Require(c.kind == "prefix", "unexpected indexed lookup");
      std::unique_ptr<Iterator> it(tx.tx->GetIterator(ro, e.handles[kIndex])); ++r.index_seek;
      for (it->Seek(c.lower); it->Valid() && it->key().starts_with(c.prefix) &&
                                   (c.upper.empty() || it->key().compare(c.upper) < 0); it->Next()) {
        ++r.index_next; Require(it->value().size() == 8, "bad range TID");
        const auto tid = Number(it->value().data());
        // Predicate evaluation is an upper-layer projection, not an alternate
        // key lookup. All real index candidates are visited before filtering.
        if (c.table == kHistory ||
            std::binary_search(c.expected.begin(), c.expected.end(), tid)) {
          found.push_back(tid);
        }
      }
      Check(it->status());
    }
    std::sort(found.begin(), found.end()); found.erase(std::unique(found.begin(), found.end()), found.end());
    Require(found == c.expected, "SQL predicate cardinality/identity mismatch table=" + std::to_string(c.table));
    WriteRows(c, found, tx, r);
    r.table_delta_next[c.table] += r.delta_next - delta_next_before;
    r.table_index_next[c.table] += r.index_next - index_next_before;
    if (c.table == kHistory) {
      ++r.history_predicates;
      ++r.history_statements;
    }
  }
  void ExecuteHistory(const Command* first, const Command* end, Txn& tx,
                      Result& r) {
    // A grouped DELETE evaluates one union of predicates at one snapshot. The
    // fixture projects the predicates onto TIDs; all real Delta entries are
    // still visited. Preserve per-predicate event keys for the recovery audit.
    std::vector<uint64_t> expected;
    for (auto c = first; c != end; ++c) {
      expected.insert(expected.end(), c->expected.begin(), c->expected.end());
    }
    std::sort(expected.begin(), expected.end());
    Require(std::adjacent_find(expected.begin(), expected.end()) == expected.end(),
            "history oracle assigned a row to multiple predicates");
    const auto delta_next_before = r.delta_next;
    auto ro = tx.Read();
    std::vector<uint64_t> found;
    const auto scan = [&](const std::string& prefix, const ReadOptions& read,
                          uint64_t cu) {
      std::unique_ptr<Iterator> it(tx.tx->GetIterator(read, e.handles[kDelta]));
      ++r.delta_seek;
      for (it->Seek(prefix); it->Valid() && it->key().starts_with(prefix);
           it->Next()) {
        ++r.delta_next;
        const auto key = it->key();
        const auto cuid = cu == 0 ? Number(key.data() + 8) : cu;
        const auto tid = (cuid - 1) * kCuRows + Number(key.data() + 16, 4);
        if (std::binary_search(expected.begin(), expected.end(), tid) &&
            Row(kHistory, tid).alive.load()) {
          found.push_back(tid);
        }
      }
      Check(it->status());
    };
    for (auto cu = cus.lower_bound({kHistory, 0});
         cu != cus.end() && cu->first == kHistory; ++cu) {
      std::string value;
      Check(tx.tx->Get(ro, e.handles[kDesc], Desc(kHistory, cu->second, 0), &value));
      ++r.desc_get;
      if (!history_relation_scan_) {
        auto prefix = Meta(kHistory);
        Big(prefix, cu->second);
        scan(prefix, ro, cu->second);
      }
    }
    if (history_relation_scan_) {
      // Match DeltaRelMvccScanBegin's bounded relation cursor on this single
      // bucket. Descriptor reads are counted separately from Delta seeks.
      const auto lower_key = Meta(kHistory);
      const auto upper_key = Meta(kHistory + 1);
      const Slice lower(lower_key), upper(upper_key);
      ro.iterate_lower_bound = &lower;
      ro.iterate_upper_bound = &upper;
      ro.disk_cache_priority = Env::DISK_CACHE_QUICKEVICT;
      scan(lower_key, ro, 0);
    }
    std::sort(found.begin(), found.end());
    found.erase(std::unique(found.begin(), found.end()), found.end());
    Require(found == expected, "history predicate cardinality/identity mismatch");
    for (auto c = first; c != end; ++c) {
      WriteRows(*c, c->expected, tx, r);
    }
    r.history_predicates += end - first;
    ++r.history_statements;
    r.table_delta_next[kHistory] += r.delta_next - delta_next_before;
  }
  void WriteRows(const Command& c, const std::vector<uint64_t>& found, Txn& tx,
                 Result& r) {
    std::set<uint64_t> seen;
    std::vector<uint64_t> compact_order_line_offsets;
    for (auto tid : found) {
      if (c.kind != "scan") ReadRow(tx, c.table, tid, r, seen);
      auto& row = Row(c.table, tid);
      if (c.remove && !row.key.empty()) { Check(tx.tx->Delete(e.handles[kIndex], row.key)); ++r.index_delete; }
      // The reference batches order_line deletes by CU and writes one
      // HSTOREOPT_COMPACT_RECORD_OFFSET bitmap when the batch crosses its
      // compact threshold. This workload contributes 2,000 offsets in one CU
      // per command. The threshold and relation-mode definitions are outside
      // the supplied reference tree, so this projection is opt-in rather than
      // an assertion that the reference always selects it. 200-row new_order
      // batches retain the existing row-event projection.
      if (c.remove && c.table == 7 && compact_order_line_) {
        compact_order_line_offsets.push_back(tid);
        continue;
      }
      // Reference DELETE records carry the CU/offset/event key with NULL
      // update payload; UPDATE records carry the serialized patch body.
      const std::string payload = c.remove ? std::string()
                                           : Value(c.table, tid, c.event, false);
      Check(tx.tx->PutUnlock(e.handles[kDelta], Delta(c.table, tid, c.event), payload));
      ++r.delta_put; Check(tx.tx->FlushWriteBufferToDB());
    }
    if (!compact_order_line_offsets.empty()) {
      const auto cuid = compact_order_line_offsets.front() / kCuRows + 1;
      Check(tx.tx->PutUnlock(
          e.handles[kDelta], CompactDeleteKey(c.table, cuid, c.event),
          CompactDeleteBitmap(compact_order_line_offsets)));
      ++r.delta_bitmap_put;
    }
    Check(tx.tx->FlushWriteBufferToDB());
    r.commands += c.logical_commands;
    r.warehouse_statements_saved += c.logical_commands - 1;
    r.rows += found.size();
  }
  void RunClient(unsigned client, unsigned worker) {
    const auto& stream = commands[client];
    auto& result = results[worker];
    const auto stock = [](const Command& command) {
      return command.table == 4 && command.kind == "get" && !command.remove;
    };
    const auto history = [](const Command& command) {
      return command.table == kHistory && command.kind == "scan" && command.remove;
    };
    for (size_t first = 0; first < stream.size();) {
      const auto& head = stream[first];
      size_t end = first + 1;
      if (stock(head)) {
        while (end < stream.size() && end - first < stock_statements_per_txn_ &&
               stock(stream[end])) {
          ++end;
        }
      } else if (history(head)) {
        while (end < stream.size() &&
               end - first < history_predicates_per_delete_ &&
               history(stream[end])) {
          ++end;
        }
      }
      const auto begin = Clock::now();
      {
        std::unique_lock<std::mutex> row_lock;
        if (head.table == 0 && !head.expected.empty()) {
          row_lock = std::unique_lock<std::mutex>(
              e.row_locks[head.expected[0] % e.row_locks.size()]);
        }
        Txn tx(e, worker);
        if (history(head)) {
          ExecuteHistory(stream.data() + first, stream.data() + end, tx, result);
        } else {
          for (size_t i = first; i < end; ++i) {
            if (i != first) tx.tx->SetSnapshot();
            Execute(stream[i], tx, result);
          }
        }
        tx.Commit();
        if (head.remove) {
          for (size_t i = first; i < end; ++i) {
            for (auto tid : stream[i].expected) {
              Row(stream[i].table, tid).alive.store(false);
            }
          }
        }
      }
      const auto latency = std::chrono::duration_cast<std::chrono::nanoseconds>(
          Clock::now() - begin).count();
      ++result.transactions;
      result.latency.push_back(latency);
      result.table_latency[head.table].push_back(latency);
      first = end;
    }
  }
  void Run() {
    const auto start = Clock::now(); const auto cpu = std::clock(); const auto misses = e.cache_misses();
    const auto stats = e.stats();
    const auto stalls = stats->getTickerCount(STALL_MICROS);
    const auto leaders = stats->getTickerCount(WRITE_DONE_BY_SELF);
    const auto followers = stats->getTickerCount(WRITE_DONE_BY_OTHER);
    const auto wal = stats->getTickerCount(WAL_FILE_BYTES);
    std::atomic<unsigned> next_client{0};
    Parallel([&](unsigned worker) {
      for (;;) {
        const unsigned client = next_client.fetch_add(1, std::memory_order_relaxed);
        if (client >= commands.size()) break;
        RunClient(client, worker);
      }
    });
    Print("delete_update", Seconds(start), double(std::clock() - cpu) / CLOCKS_PER_SEC, e.cache_misses() - misses);
    std::cout << "waiting phase=delete_update stall_us="
              << stats->getTickerCount(STALL_MICROS) - stalls
              << " leaders=" << stats->getTickerCount(WRITE_DONE_BY_SELF) - leaders
              << " followers="
              << stats->getTickerCount(WRITE_DONE_BY_OTHER) - followers
              << " wal_bytes=" << stats->getTickerCount(WAL_FILE_BYTES) - wal << '\n';
  }
  void Cleanup() {
    // Supplementary real merge cleanup. The reference shell does not invoke
    // this automatically; report it independently from the DELETE phase.
    const auto start = Clock::now(); std::vector<std::pair<unsigned, uint64_t>> work(cus.begin(), cus.end());
    std::atomic<size_t> next{0}; std::atomic<uint64_t> consumed{0};
    Parallel([&](unsigned id) {
      for (;;) {
        auto n = next.fetch_add(1); if (n >= work.size()) break;
        auto cu = work[n]; Txn tx(e, id); auto ro = tx.Read();
        auto prefix = Meta(cu.first); Big(prefix, cu.second);
        std::vector<std::string> keys;
        { std::unique_ptr<Iterator> it(tx.tx->GetIterator(ro, e.handles[kDelta]));
          for (it->Seek(prefix); it->Valid() && it->key().starts_with(prefix); it->Next()) keys.push_back(it->key().ToString());
          Check(it->status()); }
        if (keys.empty()) continue;
        for (unsigned col = 0; col <= kColumns[cu.first]; ++col)
          Check(tx.tx->PutUnlock(e.handles[kDesc], Desc(cu.first, cu.second, col), std::string(256, char(cu.first + 1))));
        for (const auto& key : keys) Check(tx.tx->Delete(e.handles[kDelta], key));
        Check(tx.tx->FlushWriteBufferToDB()); tx.Commit(); consumed.fetch_add(keys.size());
      }
    });
    std::cout << "supplementary_cleanup seconds=" << Seconds(start) << " consumed=" << consumed.load() << '\n';
  }
  void Print(const char* phase, double seconds, double cpu, uint64_t misses) {
    std::vector<uint64_t> latencies; Result total;
    for (const auto& r : results) {
      total.commands += r.commands; total.rows += r.rows;
      total.transactions += r.transactions;
      total.index_get += r.index_get; total.index_seek += r.index_seek; total.index_next += r.index_next;
      total.delta_seek += r.delta_seek; total.delta_next += r.delta_next; total.desc_get += r.desc_get;
      total.delta_put += r.delta_put; total.index_delete += r.index_delete;
      total.delta_bitmap_put += r.delta_bitmap_put;
      total.history_predicates += r.history_predicates;
      total.history_statements += r.history_statements;
      total.warehouse_statements_saved += r.warehouse_statements_saved;
      latencies.insert(latencies.end(), r.latency.begin(), r.latency.end());
    }
    std::sort(latencies.begin(), latencies.end());
    Require(!latencies.empty(), "empty latency sample");
    const auto percentile = [&](size_t percent) {
      return latencies[(latencies.size() - 1) * percent / 100] / 1000.0;
    };
    std::cout << "measurement phase=" << phase << " threads=" << active_clients_
              << " client_streams=" << commands.size()
              << " stock_statements_per_txn=" << stock_statements_per_txn_
              << " history_predicates_per_delete=" << history_predicates_per_delete_
              << " warehouse_statements_per_update=" << warehouse_statements_per_update_
              << " history_scan="
              << (indexed_history_ ? "index" : history_relation_scan_ ? "relation" : "cu")
              << " seconds=" << seconds << " commands=" << total.commands << " rows=" << total.rows
              << " transactions=" << total.transactions
              << " sql_statements="
              << total.commands - total.history_predicates + total.history_statements -
                     total.warehouse_statements_saved
              << " commands_per_sec=" << total.commands / seconds << " rows_per_sec=" << total.rows / seconds
              << " p50_us=" << percentile(50) << " p95_us=" << percentile(95)
              << " p99_us=" << percentile(99)
              << " cpu_seconds=" << cpu << " cache_misses=" << misses
              << " index_get=" << total.index_get << " index_seek=" << total.index_seek << " index_next=" << total.index_next
              << " delta_seek=" << total.delta_seek << " delta_next=" << total.delta_next << " desc_get=" << total.desc_get
              << " delta_put=" << total.delta_put
              << " delta_bitmap_put=" << total.delta_bitmap_put
              << " index_delete=" << total.index_delete
              << " history_predicates=" << total.history_predicates
              << " history_statements=" << total.history_statements << '\n';
    for (unsigned table = 0; table < 9; ++table) {
      std::vector<uint64_t> samples;
      uint64_t delta_next = 0;
      uint64_t index_next = 0;
      for (const auto& r : results) {
        samples.insert(samples.end(), r.table_latency[table].begin(),
                       r.table_latency[table].end());
        delta_next += r.table_delta_next[table];
        index_next += r.table_index_next[table];
      }
      if (samples.empty()) continue;
      std::sort(samples.begin(), samples.end());
      std::cout << "latency table=" << table << " transactions=" << samples.size()
                << " p99_us=" << samples[(samples.size() - 1) * 99 / 100] / 1000.0
                << " delta_next=" << delta_next << " index_next=" << index_next
                << " total_client_ms="
                << std::accumulate(samples.begin(), samples.end(), uint64_t{0}) / 1e6
                << '\n';
    }
  }
  std::array<uint64_t, 4> Expected(bool cleanup) const {
    std::array<uint64_t, 4> out{};
    std::set<std::pair<unsigned, uint64_t>> deleted;
    for (const auto& client : commands) for (const auto& c : client)
      if (c.remove) for (auto tid : c.expected) deleted.emplace(c.table, tid);
    auto add = [&](unsigned cf, const std::string& key, const std::string& value) {
      ++out[cf]; out[0] += Hash(cf, key, value);
    };
    for (const auto& row : seeds) {
      if (!row.key.empty() && !deleted.count({row.table, row.tid})) {
        std::string tid; Big(tid, row.tid); add(kIndex, row.key, tid);
      }
      if (!cleanup && row.delta) add(kDelta, Delta(row.table, row.tid, 1), Value(row.table, row.tid, 1, true));
    }
    if (!cleanup) for (unsigned id = 0; id < commands.size(); ++id)
      for (const auto& c : commands[id]) {
        const uint64_t event = 2 + (uint64_t(id) << 40) + c.statement;
        if (c.remove && c.table == 7 && compact_order_line_ &&
            !c.expected.empty()) {
          const auto cuid = c.expected.front() / kCuRows + 1;
          add(kDelta, CompactDeleteKey(c.table, cuid, event),
              CompactDeleteBitmap(c.expected));
        } else {
          for (auto tid : c.expected) {
            add(kDelta, Delta(c.table, tid, event),
                c.remove ? std::string() : Value(c.table, tid, event, false));
          }
        }
      }
    for (auto cu : cus) for (unsigned col = 0; col <= Columns(cu.first); ++col)
      add(kDesc, Desc(cu.first, cu.second, col), std::string(256, char(cu.first + 1)));
    return out;
  }
  Engine& e;
  std::deque<Seed> seeds;
  std::array<std::vector<Seed*>, 9> by_table;
  std::set<std::pair<unsigned, uint64_t>> cus;
  std::vector<std::vector<Command>> commands;
  std::array<Result, kWorkers> results;
  const bool compact_order_line_;
  const unsigned active_clients_;
  const unsigned stock_statements_per_txn_;
  const unsigned history_predicates_per_delete_;
  const unsigned warehouse_statements_per_update_;
  const bool history_relation_scan_;
  const bool indexed_history_;

 private:
  unsigned Columns(unsigned table) const {
    return kColumns[table] + (table == kHistory && indexed_history_);
  }
};
int Run(int argc, char** argv) {
  std::string plan_path, db_path;
  ReplayOptions replay_options;
  bool persist = false, cleanup = false;
  bool cleanup_after_drain = false;
  bool compact_order_line = false;
  bool exit_before_drain = false;
  bool recover = false;
  for (int i = 1; i < argc; ++i) {
    std::string arg(argv[i]);
    if (arg.rfind("--plan=", 0) == 0) plan_path = arg.substr(7);
    else if (arg.rfind("--db=", 0) == 0) db_path = arg.substr(5);
    else if (arg == "--off") replay_options.acceleration = false;
    else if (arg == "--reference-transactions") replay_options.reference_transactions = true;
    else if (arg == "--delta-skiplist") replay_options.cu_memtable = false;
    else if (arg == "--history-relation-scan") replay_options.history_relation_scan = true;
    else if (arg == "--serial-memtable-writes") replay_options.concurrent_memtable_writes = false;
    else if (arg.rfind("--active-clients=", 0) == 0) {
      const auto count = ParseNumber(std::string_view(arg).substr(17));
      Require(count > 0 && count <= kWorkers, "--active-clients must be in [1,64]");
      replay_options.active_clients = static_cast<unsigned>(count);
    } else if (arg.rfind("--stock-statements-per-txn=", 0) == 0) {
      const auto count = ParseNumber(std::string_view(arg).substr(27));
      Require(count > 0 && count <= 1000,
              "--stock-statements-per-txn must be in [1,1000]");
      replay_options.stock_statements_per_txn = static_cast<unsigned>(count);
    } else if (arg.rfind("--history-predicates-per-delete=", 0) == 0) {
      const auto count = ParseNumber(std::string_view(arg).substr(
          sizeof("--history-predicates-per-delete=") - 1));
      Require(count > 0 && count <= 64,
              "--history-predicates-per-delete must be in [1,64]");
      replay_options.history_predicates_per_delete = static_cast<unsigned>(count);
    } else if (arg.rfind("--warehouse-statements-per-update=", 0) == 0) {
      const auto count = ParseNumber(std::string_view(arg).substr(
          sizeof("--warehouse-statements-per-update=") - 1));
      Require(count > 0 && count <= 1000,
              "--warehouse-statements-per-update must be in [1,1000]");
      replay_options.warehouse_statements_per_update = static_cast<unsigned>(count);
    } else if (arg.rfind("--write-group-bytes=", 0) == 0) {
      replay_options.write_group_bytes = ParseNumber(std::string_view(arg).substr(20));
      Require(replay_options.write_group_bytes >= 8,
              "--write-group-bytes must be at least 8");
    } else if (arg.rfind("--write-yield-us=", 0) == 0) {
      replay_options.write_yield_us = ParseNumber(std::string_view(arg).substr(17));
    }
    else if (arg == "--persist-seed") persist = true;
    else if (arg == "--cleanup") cleanup = true;
    else if (arg == "--cleanup-after-drain") cleanup_after_drain = true;
    else if (arg == "--exit-before-drain") exit_before_drain = true;
    else if (arg == "--recover-wal") recover = true;
    else if (arg == "--row-order-line-deletes") compact_order_line = false;
    else if (arg == "--compact-order-line-deletes") compact_order_line = true;
    else throw std::runtime_error("unknown argument: " + arg);
  }
  Require(!plan_path.empty() && !db_path.empty(), "--plan and --db required");
  Require(!(exit_before_drain && recover) &&
              (!(exit_before_drain || recover) || !cleanup),
          "WAL validation modes run without merge cleanup");
  std::ifstream file(plan_path); Require(file.good(), "plan missing");
  std::string text{std::istreambuf_iterator<char>(file), std::istreambuf_iterator<char>()};
  rapidjson::Document plan; plan.Parse(text.c_str());
  Require(!plan.HasParseError(), "invalid plan JSON");
  Engine engine(db_path, replay_options, recover);
  Replay replay(engine, plan, compact_order_line, replay_options);
  if (recover) {
    const auto recovered = engine.Digest(MAX_COMMITSEQNO);
    const auto expected = replay.Expected(false);
    std::cout << "recovery_audit index=" << recovered[kIndex]
              << " expected_index=" << expected[kIndex]
              << " delta=" << recovered[kDelta]
              << " expected_delta=" << expected[kDelta]
              << " cudesc=" << recovered[kDesc]
              << " expected_cudesc=" << expected[kDesc]
              << " digest=" << recovered[0]
              << " expected_digest=" << expected[0] << '\n';
    Require(recovered == expected,
            "WAL recovery changed the unflushed DML state");
    Check(engine.db->VerifyChecksum());
    std::cout << "RESULT PASS WAL recovery index=" << recovered[kIndex]
              << " delta=" << recovered[kDelta] << " digest=" << recovered[0]
              << '\n';
    return 0;
  }
  replay.Prepare(persist);
  // A durable GaussDB fixture includes CSNLOG in addition to its SST and WAL.
  if (exit_before_drain) engine.CheckpointSeed();
  engine.BeginMeasurement();
  const auto start = Clock::now(); replay.Run();
  const auto audit_start = Clock::now();
  const auto after_dml = engine.Digest();
  Require(after_dml[kIndex] == plan["final_index_rows"].GetUint64(), "final index cardinality mismatch");
  Require(after_dml == replay.Expected(false), "post-delete bytes differ from independent plan oracle");
  if (exit_before_drain) engine.ExitWithoutDrain();
  double audit_seconds = Seconds(audit_start);
  if (cleanup_after_drain) {
    Require(cleanup, "--cleanup-after-drain requires --cleanup");
    // Model the reference's merge worker observing a durable delete stream,
    // rather than deleting the mutable event batch before its first flush.
    engine.Drain();
  }
  if (cleanup) replay.Cleanup();
  engine.Drain();
  const auto final_audit_start = Clock::now(); const auto before = engine.Digest();
  Require(before == replay.Expected(cleanup), "durable bytes differ from independent plan oracle");
  audit_seconds += Seconds(final_audit_start);
  if (cleanup) Require(before[kDelta] == 0, "physical cleanup left Delta rows");
  engine.Close(); engine.IO("closed");
  const auto durable_seconds = Seconds(start) - audit_seconds;
  const auto reopen = Clock::now(); engine.Open();
  Require(engine.Digest() == before, "close/reopen changed visible data");
  Check(engine.db->VerifyChecksum());
  std::cout << "RESULT PASS durable_seconds=" << durable_seconds << " reopen_seconds=" << Seconds(reopen)
            << " index=" << before[kIndex] << " delta=" << before[kDelta] << " digest=" << before[0]
            << " cleanup=" << cleanup << " audit_seconds=" << audit_seconds << " WAL=1 sync=0\n";
  return 0;
}
}  // namespace delete_replay
}  // namespace ROCKSDB_NAMESPACE
int main(int argc, char** argv) {
  std::cout.setf(std::ios::unitbuf);
  try { return ROCKSDB_NAMESPACE::delete_replay::Run(argc, argv); }
  catch (const std::exception& error) { std::cerr << "RESULT FAIL: " << error.what() << '\n'; return 1; }
}

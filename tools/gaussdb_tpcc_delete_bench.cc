// Copyright (c) 2026. Licensed under Apache 2.0 / GPLv2.
// Storage replay of gen_workload_delete.py, not a SQL executor. See plan's
// explicit fixture projections. JSON parsing and plan compilation are untimed.
#include <rapidjson/document.h>
#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <ctime>
#include <deque>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <memory>
#include <mutex>
#include <set>
#include <stdexcept>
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
constexpr uint64_t kCuRows = 60000;
constexpr const char* kNames[] = {"default", "index", "delta", "cudesc"};
constexpr unsigned kColumns[] = {9, 11, 21, 5, 17, 8, 4, 10, 8};
constexpr unsigned kInsertBytes[] = {128, 192, 768, 128, 384, 96, 48, 128, 96};
constexpr unsigned kPatchBytes[] = {40, 48, 64, 40, 48, 40, 32, 40, 40};
void Require(bool ok, const std::string& message) {
  if (!ok) throw std::runtime_error(message);
}
void Check(const Status& status) { Require(status.ok(), status.ToString()); }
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
  uint64_t statement;
  std::vector<uint64_t> expected;
};
struct Result {
  uint64_t commands = 0, rows = 0, index_get = 0, index_seek = 0,
           index_next = 0, delta_seek = 0, delta_next = 0, desc_get = 0,
           delta_put = 0, delta_bitmap_put = 0, index_delete = 0,
           delta_delete = 0;
  std::vector<uint64_t> latency;
  std::array<std::vector<uint64_t>, 9> table_latency;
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
  Engine(std::string path, bool acceleration) : path_(std::move(path)) {
    Require(!std::filesystem::exists(path_), "new DB path required");
    active_.fill(UINT64_MAX);
    xmins_.fill(UINT64_MAX);
    fs_ = std::make_shared<read_chain_bench::ValidationCountFS>();
    env_ = NewCompositeEnv(fs_);
    cache_ = HyperClockCacheOptions(UINT64_C(6) << 30, 4096, 8).MakeSharedCache();
    options_.env = env_.get();
    options_.listeners.push_back(fs_);
    options_.create_if_missing = options_.create_missing_column_families = true;
    options_.write_wal_to_xlog = options_.write_manifest_to_xlog = false;
    options_.txndb_keep_min_log_policy = TxnDBKeepMinLogPolicy::kDoNotKeepLog;
    options_.statistics = CreateDBStatistics();
#ifndef DELETE_GDCT
    options_.enable_sst_tiering = false;
    options_.enable_index_cf_acceleration = acceleration;
    options_.enable_delta_cf_acceleration = acceleration;
    options_.delta_cf_use_cu_memtable = acceleration;
    options_.enable_cudesc_cf_acceleration = acceleration;
    options_.index_cf_cache_index_and_filter_blocks = false;
    options_.delta_cf_cache_index_and_filter_blocks = false;
    options_.cudesc_cf_cache_index_and_filter_blocks = false;
#else
    (void)acceleration;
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
        o.delta_options.enable_gdct = acceleration;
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
  std::array<uint64_t, 4> Digest() {
    std::array<uint64_t, 4> out{};
    Txn tx(*this, 0);
    for (unsigned cf = 1; cf < 4; ++cf) {
      auto ro = tx.Read(); ro.total_order_seek = true;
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
  tx.reset(e.db->BeginTransaction(WriteOptions()));
  Require(tx != nullptr, "BeginTransaction failed"); Check(tx->SetName(std::to_string(xid)));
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
         bool compact_order_line)
      : e(engine), compact_order_line_(compact_order_line) {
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
    for (uint64_t row = 0; row < history.GetUint64(); row += kCuRows) cus.emplace(8, row / kCuRows + 1);
    for (const auto& client : plan["clients"].GetArray()) {
      commands.emplace_back();
      for (const auto& source : client.GetArray()) {
        Command c; c.table = source["table"].GetUint(); c.remove = source["delete"].GetBool();
        c.kind = source["kind"].GetString(); c.statement = source["statement"].GetUint64();
        c.prefix = Meta(c.table, true) + Unhex(source["prefix"].GetString());
        c.lower = Meta(c.table, true) + Unhex(source["lower"].GetString());
        if (*source["upper"].GetString()) c.upper = Meta(c.table, true) + Unhex(source["upper"].GetString());
        for (const auto& tid : source["expected"].GetArray()) c.expected.push_back(tid.GetUint64());
        commands.back().push_back(std::move(c));
      }
    }
    Require(commands.size() <= kWorkers, "at most 64 clients");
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
    for (unsigned id = 0; id < commands.size(); ++id) workers.emplace_back([&, id] {
      { std::unique_lock<std::mutex> lock(mutex); ++ready; ready_cv.notify_all(); ready_cv.wait(lock, [&] { return go; }); }
      try { fn(id); } catch (...) { std::lock_guard<std::mutex> lock(mutex); if (!error) error = std::current_exception(); }
    });
    { std::unique_lock<std::mutex> lock(mutex); ready_cv.wait(lock, [&] { return ready == commands.size(); }); go = true; }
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
      for (auto cu : cus) for (unsigned col = 0; col <= kColumns[cu.first]; ++col)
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
  void Execute(const Command& c, unsigned id, Result& r) {
    const auto begin = Clock::now();
    {
    std::unique_lock<std::mutex> row_lock;
    if (c.table == 0 && !c.expected.empty()) row_lock = std::unique_lock<std::mutex>(e.row_locks[c.expected[0] % e.row_locks.size()]);
    Txn tx(e, id); auto ro = tx.Read();
    std::vector<uint64_t> found;
    if (c.kind == "get") {
      std::string tid; auto s = tx.tx->Get(ro, e.handles[kIndex], c.prefix, &tid); ++r.index_get;
      if (!s.IsNotFound()) { Check(s); Require(tid.size() == 8, "bad TID"); found.push_back(Number(tid.data())); }
    } else if (c.kind == "prefix") {
      std::unique_ptr<Iterator> it(tx.tx->GetIterator(ro, e.handles[kIndex])); ++r.index_seek;
      for (it->Seek(c.lower); it->Valid() && it->key().starts_with(c.prefix) &&
                                   (c.upper.empty() || it->key().compare(c.upper) < 0); it->Next()) {
        ++r.index_next; Require(it->value().size() == 8, "bad range TID");
        const auto tid = Number(it->value().data());
        // Predicate evaluation is an upper-layer projection, not an alternate
        // key lookup. All real index candidates are visited before filtering.
        if (std::binary_search(c.expected.begin(), c.expected.end(), tid)) found.push_back(tid);
      }
      Check(it->status());
    } else {
      // history has no PK. Enumerate virtual descriptors and scan each CU's
      // Delta stream. Predicate matches come from original generated literals.
      for (const auto& cu : cus) if (cu.first == 8) {
        std::string value; Check(tx.tx->Get(ro, e.handles[kDesc], Desc(8, cu.second, 0), &value)); ++r.desc_get;
        auto prefix = Meta(8); Big(prefix, cu.second);
        std::unique_ptr<Iterator> it(tx.tx->GetIterator(ro, e.handles[kDelta])); ++r.delta_seek;
        for (it->Seek(prefix); it->Valid() && it->key().starts_with(prefix); it->Next()) {
          ++r.delta_next;
          const auto tid = (cu.second - 1) * kCuRows + Number(it->key().data() + 16, 4);
          if (std::binary_search(c.expected.begin(), c.expected.end(), tid) && Row(8, tid).alive.load()) found.push_back(tid);
        }
        Check(it->status());
      }
    }
    std::sort(found.begin(), found.end()); found.erase(std::unique(found.begin(), found.end()), found.end());
    Require(found == c.expected, "SQL predicate cardinality/identity mismatch table=" + std::to_string(c.table));
    std::set<uint64_t> seen;
    std::vector<uint64_t> compact_order_line_offsets;
    for (auto tid : found) {
      if (c.kind != "scan") ReadRow(tx, c.table, tid, r, seen);
      auto& row = Row(c.table, tid);
      if (c.remove && !row.key.empty()) { Check(tx.tx->Delete(e.handles[kIndex], row.key)); ++r.index_delete; }
      const uint64_t event = 2 + (uint64_t(id) << 40) + c.statement;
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
                                           : Value(c.table, tid, event, false);
      Check(tx.tx->PutUnlock(e.handles[kDelta], Delta(c.table, tid, event), payload));
      ++r.delta_put; Check(tx.tx->FlushWriteBufferToDB());
    }
    if (!compact_order_line_offsets.empty()) {
      const auto cuid = compact_order_line_offsets.front() / kCuRows + 1;
      Check(tx.tx->PutUnlock(
          e.handles[kDelta], CompactDeleteKey(c.table, cuid,
                                               2 + (uint64_t(id) << 40) + c.statement),
          CompactDeleteBitmap(compact_order_line_offsets)));
      ++r.delta_bitmap_put;
    }
    Check(tx.tx->FlushWriteBufferToDB()); tx.Commit();
    if (c.remove) for (auto tid : found) Row(c.table, tid).alive.store(false);
    ++r.commands; r.rows += found.size();
    }  // Include transaction teardown and row-lock release in latency.
    const auto latency = uint64_t(std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() - begin).count());
    r.latency.push_back(latency); r.table_latency[c.table].push_back(latency);
  }
  void Run() {
    const auto start = Clock::now(); const auto cpu = std::clock(); const auto misses = e.cache_misses();
    const auto stalls = e.stats()->getTickerCount(STALL_MICROS);
    Parallel([&](unsigned id) { for (const auto& c : commands[id]) Execute(c, id, results[id]); });
    Print("delete_update", Seconds(start), double(std::clock() - cpu) / CLOCKS_PER_SEC, e.cache_misses() - misses);
    std::cout << "waiting phase=delete_update stall_us=" << e.stats()->getTickerCount(STALL_MICROS) - stalls << '\n';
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
      total.index_get += r.index_get; total.index_seek += r.index_seek; total.index_next += r.index_next;
      total.delta_seek += r.delta_seek; total.delta_next += r.delta_next; total.desc_get += r.desc_get;
      total.delta_put += r.delta_put; total.index_delete += r.index_delete;
      total.delta_bitmap_put += r.delta_bitmap_put;
      latencies.insert(latencies.end(), r.latency.begin(), r.latency.end());
    }
    std::sort(latencies.begin(), latencies.end());
    Require(!latencies.empty(), "empty latency sample");
    std::cout << "measurement phase=" << phase << " threads=" << commands.size()
              << " seconds=" << seconds << " commands=" << total.commands << " rows=" << total.rows
              << " commands_per_sec=" << total.commands / seconds << " rows_per_sec=" << total.rows / seconds
              << " p99_us=" << latencies[(latencies.size() - 1) * 99 / 100] / 1000.0
              << " cpu_seconds=" << cpu << " cache_misses=" << misses
              << " index_get=" << total.index_get << " index_seek=" << total.index_seek << " index_next=" << total.index_next
              << " delta_seek=" << total.delta_seek << " delta_next=" << total.delta_next << " desc_get=" << total.desc_get
              << " delta_put=" << total.delta_put
              << " delta_bitmap_put=" << total.delta_bitmap_put
              << " index_delete=" << total.index_delete << '\n';
    for (unsigned table = 0; table < 9; ++table) {
      std::vector<uint64_t> samples;
      for (const auto& r : results) samples.insert(samples.end(), r.table_latency[table].begin(), r.table_latency[table].end());
      if (samples.empty()) continue;
      std::sort(samples.begin(), samples.end());
      std::cout << "latency table=" << table << " commands=" << samples.size()
                << " p99_us=" << samples[(samples.size() - 1) * 99 / 100] / 1000.0 << '\n';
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
    for (auto cu : cus) for (unsigned col = 0; col <= kColumns[cu.first]; ++col)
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
};
int Run(int argc, char** argv) {
  std::string plan_path, db_path;
  bool acceleration = true, persist = false, cleanup = false;
  bool cleanup_after_drain = false;
  bool compact_order_line = false;
  for (int i = 1; i < argc; ++i) {
    std::string arg(argv[i]);
    if (arg.rfind("--plan=", 0) == 0) plan_path = arg.substr(7);
    else if (arg.rfind("--db=", 0) == 0) db_path = arg.substr(5);
    else if (arg == "--off") acceleration = false;
    else if (arg == "--persist-seed") persist = true;
    else if (arg == "--cleanup") cleanup = true;
    else if (arg == "--cleanup-after-drain") cleanup_after_drain = true;
    else if (arg == "--row-order-line-deletes") compact_order_line = false;
    else if (arg == "--compact-order-line-deletes") compact_order_line = true;
    else throw std::runtime_error("unknown argument: " + arg);
  }
  Require(!plan_path.empty() && !db_path.empty(), "--plan and --db required");
  std::ifstream file(plan_path); Require(file.good(), "plan missing");
  std::string text{std::istreambuf_iterator<char>(file), std::istreambuf_iterator<char>()};
  rapidjson::Document plan; plan.Parse(text.c_str());
  Require(!plan.HasParseError(), "invalid plan JSON");
  Engine engine(db_path, acceleration);
  Replay replay(engine, plan, compact_order_line);
  replay.Prepare(persist); engine.BeginMeasurement();
  const auto start = Clock::now(); replay.Run();
  const auto audit_start = Clock::now();
  const auto after_dml = engine.Digest();
  Require(after_dml[kIndex] == plan["final_index_rows"].GetUint64(), "final index cardinality mismatch");
  Require(after_dml == replay.Expected(false), "post-delete bytes differ from independent plan oracle");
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

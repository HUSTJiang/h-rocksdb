// Copyright (c) 2026. Licensed under Apache 2.0 / GPLv2.
// Engine stress derived from the reference call chains; not a SQL benchmark.
#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <filesystem>
#include <iostream>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include "rocksdb/db.h"
#include "rocksdb/gaussdb/all_versions_iterator.h"
#include "rocksdb/listener.h"
#include "rocksdb/slice_transform.h"
#include "rocksdb/statistics.h"
#include "rocksdb/table.h"
#include "rocksdb/utilities/transaction_db.h"
#include "test_util/kvpack_point_comparator.h"
#include "utilities/transactions/gaussdb/lsn_csn_log.h"

namespace ROCKSDB_NAMESPACE {
namespace sync_bench {
using Clock = std::chrono::steady_clock;
void Check(const Status& s) {
  if (!s.ok()) throw std::runtime_error(s.ToString());
}
void Require(bool b, const char* s) {
  if (!b) throw std::runtime_error(s);
}
void Big(std::string& s, uint64_t n, unsigned bytes = 8) {
  for (unsigned i = bytes; i; --i) s.push_back(char(n >> (8 * (i - 1))));
}
std::string IndexKey(unsigned t, unsigned n) {
  std::string s; Big(s, 1, 4); Big(s, 1100, 4);
  s.push_back(char(test::KVPackPointComparator::kNoTag)); s.append(2, '\0');
  Big(s, t); Big(s, n); return s;
}
std::string DeltaKey(uint64_t cu, unsigned row, uint64_t event) {
  std::string s; Big(s, 1, 4); Big(s, 100, 4); Big(s, cu);
  Big(s, row, 4); Big(s, event); return s;
}
struct Gate {
  std::mutex mu; std::condition_variable cv; unsigned ready = 0;
  bool go = false;
  void Arrive() {
    std::unique_lock<std::mutex> l(mu); ++ready; cv.notify_all();
    cv.wait(l, [&] { return go; });
  }
  void Start(unsigned n) {
    std::unique_lock<std::mutex> l(mu);
    cv.wait(l, [&] { return ready == n; }); go = true; cv.notify_all();
  }
};
struct Sample {
  std::vector<double> us;
  uint64_t writes = 0, reads = 0, logical_bytes = 0;
};
struct MaintenanceListener : EventListener {
  std::atomic<unsigned> reclaim_flushes{0};
  void OnFlushCompleted(DB*, const FlushJobInfo& info) override {
    if (info.flush_reason == FlushReason::kDeltaReclaim) ++reclaim_flushes;
  }
};
int Run(int argc, char** argv) {
  std::string path, mode = "index"; unsigned threads = 128, rounds = 256;
  bool sync = true;
  for (int i = 1; i < argc; ++i) {
    std::string a(argv[i]); auto p = a.find('=');
    Require(p != std::string::npos, "use --name=value");
    auto k = a.substr(0, p), v = a.substr(p + 1);
    if (k == "--db") path = v;
    else if (k == "--mode") mode = v;
    else if (k == "--threads") threads = unsigned(std::stoul(v));
    else if (k == "--rounds") rounds = unsigned(std::stoul(v));
    else if (k == "--sync") sync = std::stoul(v) != 0;
    else throw std::runtime_error("unknown argument: " + k);
  }
  Require(!path.empty() && !std::filesystem::exists(path), "new --db required");
  Require(threads >= 4 && threads <= 1024 && rounds > 0, "invalid load");
  const bool index = mode == "index" || mode == "index-fixed";
  const bool lifecycle = mode == "delta-reclaim";
  Require(index || mode == "delta-hot" || mode == "delta-sharded" || lifecycle, "invalid mode");
  const unsigned writers = threads * 3 / 4;
  DBOptions opt; opt.create_if_missing = opt.create_missing_column_families = true;
  opt.enable_index_cf_acceleration = true;
  opt.enable_delta_cf_acceleration = opt.delta_cf_use_cu_memtable = true;
  opt.enable_cudesc_cf_acceleration = true;
  opt.write_wal_to_xlog = opt.write_manifest_to_xlog = false;
  opt.txndb_keep_min_log_policy = TxnDBKeepMinLogPolicy::kDoNotKeepLog;
  auto stats = CreateDBStatistics(); opt.statistics = stats;
  auto maintenance = std::make_shared<MaintenanceListener>();
  opt.listeners.push_back(maintenance);
  test::NativeKVPackComparator cmp(false);
  ColumnFamilyOptions cf;
  cf.write_buffer_size = 64U << 20;
  ColumnFamilyOptions idx(cf); idx.comparator = &cmp;
  idx.prefix_extractor.reset(NewNoopTransform());
  ColumnFamilyOptions delta(cf); delta.prefix_extractor.reset(NewCappedPrefixTransform(16));
  delta.enable_delta_local_lifecycle = lifecycle;
  std::vector<ColumnFamilyDescriptor> desc{{"default", cf}, {"index", idx},
                                          {"delta", delta}, {"cudesc", cf}};
  std::vector<ColumnFamilyHandle*> handles;
  TransactionDBOptions tx; tx.write_policy = GAUSSDB;
  tx.default_write_batch_flush_threshold = 0;
  // A conservative retention boundary; no external GTM is simulated.
  std::atomic<uint64_t> oldest{3};
  tx.get_oldest_xid_callback = [&] { return oldest.load(std::memory_order_acquire); };
  tx.get_dws_csn_callback = [](uint64_t) { return uint64_t(COMMITSEQNO_INPROGRESS); };
  tx.interrupt_callback = [] { return false; };
  tx.rollback_deletion_type_callback = [](TransactionDB*, ColumnFamilyHandle*, const Slice&) { return false; };
  TransactionDB* raw = nullptr;
  Check(TransactionDB::Open(opt, tx, path, desc, &handles, &raw));
  std::unique_ptr<TransactionDB> db(raw);
  WriteOptions wo; wo.sync = sync;
  TransactionOptions to; to.write_batch_flush_threshold = 0;
  std::atomic<uint64_t> xid{100}, csn{100};
  auto begin_tx = [&] {
    std::unique_ptr<Transaction> t(db->BeginTransaction(wo, to));
    Check(t->SetName(std::to_string(xid.fetch_add(1)))); return t;
  };
  auto commit = [&](Transaction* t) { Check(t->Prepare()); Check(t->CommitWithCsn(csn.fetch_add(1))); };
  std::unique_ptr<std::atomic<unsigned>[]> published(new std::atomic<unsigned>[writers]);
  const std::string value(128, 'v');
  for (unsigned t = 0; t < writers; ++t) {
    published[t].store(0);
    if (index) {
      auto txn = begin_tx(); Check(txn->PutUnlock(handles[1], IndexKey(t, 0), value));
      Check(txn->FlushWriteBufferToDB()); commit(txn.get());
    } else {
      auto txn = begin_tx();
      Check(txn->PutUnlock(handles[2], DeltaKey(mode == "delta-hot" ? 1 : t + 1,
                                              0xffffffffU, 1), value));
      Check(txn->FlushWriteBufferToDB()); commit(txn.get());
    }
  }
  auto probe = [&](Transaction* txn, const std::string& key, bool expect) {
    std::string upper = key;
    for (size_t i = upper.size(); i; --i) if (++upper[i - 1] != 0) break;
    Slice lo(key), hi(upper); ReadOptions ro;
    ro.iterate_lower_bound = &lo; ro.iterate_upper_bound = &hi;
    ro.snapshot_csn = UINT64_C(0x3fffffffffffffff);
    ro.xmin = oldest.load(std::memory_order_acquire);
    ro.prefix_same_as_start = true;
    std::unique_ptr<AllVersionsIterator> it(db->GetAllVersionsForDelta(ro, handles[1]));
    Require(bool(it), "missing AllVersions"); txn->RegisterAllversionIterator(it.get());
    it->SeekToFirst(); Check(it->status());
    Require(it->Valid() == expect, "AllVersions presence oracle");
    if (expect) {
      Require(it->Entry().value == Slice(value), "AllVersions value oracle");
      Require(it->Entry().xmin_type == SequenceType::CSN, "committed CSN oracle");
    }
  };
  Gate gate, midpoint; std::vector<std::thread> workers; std::vector<Sample> samples(threads);
  std::atomic<unsigned> errors{0}; std::mutex error_mu; std::string error;
  const auto before_wal = stats->getTickerCount(WAL_FILE_BYTES);
  const auto before_sst = stats->getTickerCount(FLUSH_WRITE_BYTES) + stats->getTickerCount(COMPACT_WRITE_BYTES);
  Clock::time_point start;
  for (unsigned t = 0; t < threads; ++t) workers.emplace_back([&, t] {
    auto& s = samples[t]; s.us.reserve(rounds);
    gate.Arrive();
    try {
      std::unique_ptr<Transaction> reader;
      if (t >= writers) reader = begin_tx();
      for (unsigned n = 1; n <= rounds; ++n) {
        if (lifecycle && n == rounds / 2 + 1) {
          if (reader) { Check(reader->Rollback()); reader.reset(); }
          midpoint.Arrive();
          if (t >= writers) reader = begin_tx();
        }
        auto at = Clock::now();
        if (index) {
          if (t < writers) {
            auto txn = begin_tx();
            probe(txn.get(), IndexKey(t, n - 1), true);
            auto key = IndexKey(t, n); probe(txn.get(), key, false);
            Check(txn->PutUnlock(handles[1], key, value));
            Check(txn->FlushWriteBufferToDB()); commit(txn.get());
            published[t].store(n, std::memory_order_release);
            s.writes++; s.reads += 2; s.logical_bytes += key.size() + value.size();
          } else {
            for (unsigned j = 0; j < 4; ++j) {
              unsigned owner = (t + n * 7 + j) % writers;
              const auto ordinal = mode == "index-fixed" ? 0U :
                  published[owner].load(std::memory_order_acquire);
              probe(reader.get(), IndexKey(owner, ordinal), true);
              ++s.reads;
            }
          }
        } else if (t < writers) {
          const uint64_t cu = mode == "delta-hot" ? 1 : t + 1;
          auto txn = begin_tx(); std::vector<std::string> keys;
          for (unsigned j = 0; j < 16; ++j) {
            const uint64_t event = ((uint64_t(n - 1) * writers + t) * 16 + j) + 2;
            const unsigned row = lifecycle ? (n - 1) * 16 + j :
                unsigned((event * 7919) % 60000);
            auto key = DeltaKey(cu, row, event);
            Check(txn->PutUnlock(handles[2], key, value)); keys.push_back(key);
            s.logical_bytes += key.size() * 2 + value.size();
          }
          Check(txn->FlushWriteBufferToDB());
          for (const auto& key : keys) Check(txn->Delete(handles[2], key));
          Check(txn->FlushWriteBufferToDB()); commit(txn.get()); s.writes += 32;
        } else {
          for (unsigned j = 0; j < 4; ++j) {
            auto key = DeltaKey(mode == "delta-hot" ? 1 : (t + n + j) % writers + 1,
                                0xffffffffU, 1);
            ReadOptions ro; ro.snapshot_csn = UINT64_C(0x3fffffffffffffff);
            ro.xmin = oldest.load(std::memory_order_acquire);
            std::string got; Check(reader->Get(ro, handles[2], key, &got));
            Require(got == value, "Delta sentinel oracle"); ++s.reads;
          }
        }
        s.us.push_back(std::chrono::duration<double, std::micro>(Clock::now() - at).count());
      }
      if (reader) Check(reader->Rollback());
    } catch (const std::exception& e) {
      ++errors;
      { std::lock_guard<std::mutex> l(error_mu); error = e.what(); }
      { std::lock_guard<std::mutex> l(midpoint.mu); midpoint.cv.notify_all(); }
    }
  });
  // The gate is common harness work, outside each operation's latency sample.
  start = Clock::now(); gate.Start(threads);
  if (lifecycle) {
    // All transactions from the first wave have ended, including readers.
    // Advance xmin once at this quiescent boundary, before new XID admission.
    // This models a safe PG retention advance while the second wave writes.
    std::unique_lock<std::mutex> l(midpoint.mu);
    midpoint.cv.wait(l, [&] { return midpoint.ready == threads || errors.load(); });
    oldest.store(xid.load(), std::memory_order_release);
    midpoint.go = true; midpoint.cv.notify_all();
  }
  for (auto& w : workers) w.join();
  const double seconds = std::chrono::duration<double>(Clock::now() - start).count();
  Require(errors.load() == 0, error.c_str());
  if (index) {
    auto txn = begin_tx();
    for (unsigned t = 0; t < writers; ++t)
      for (unsigned n = 0; n <= rounds; ++n) probe(txn.get(), IndexKey(t, n), true);
    Check(txn->Rollback());
  } else {
    std::unique_ptr<Iterator> it(db->GetRootDB()->NewIterator(ReadOptions(), handles[2]));
    uint64_t count = 0;
    for (it->SeekToFirst(); it->Valid(); it->Next()) {
      Require(it->value() == Slice(value), "Delta final value"); ++count;
    }
    Check(it->status());
    Require(count == (mode == "delta-hot" ? 1U : writers), "Delta final cardinality");
  }
  FlushOptions fo; fo.wait = true;
  for (auto* h : handles) Check(db->Flush(fo, h));
  // Explicitly drain compaction before comparing write debt and write bytes.
  for (auto* h : handles) Check(db->CompactRange(CompactRangeOptions(), h, nullptr, nullptr));
  uint64_t wal = stats->getTickerCount(WAL_FILE_BYTES) - before_wal;
  uint64_t sst = stats->getTickerCount(FLUSH_WRITE_BYTES) + stats->getTickerCount(COMPACT_WRITE_BYTES) - before_sst;
  std::vector<double> lat; uint64_t writes = 0, reads = 0, logical = 0;
  std::vector<double> writer_lat, reader_lat;
  for (unsigned t = 0; t < threads; ++t) {
    auto& out = t < writers ? writer_lat : reader_lat;
    out.insert(out.end(), samples[t].us.begin(), samples[t].us.end());
  }
  std::sort(writer_lat.begin(), writer_lat.end());
  std::sort(reader_lat.begin(), reader_lat.end());
  for (auto& s : samples) { lat.insert(lat.end(), s.us.begin(), s.us.end());
    writes += s.writes; reads += s.reads; logical += s.logical_bytes; }
  std::sort(lat.begin(), lat.end());
  std::cout << "result={\"mode\":\"" << mode << "\",\"threads\":" << threads
            << ",\"writers\":" << writers << ",\"rounds\":" << rounds
            << ",\"sync\":" << sync << ",\"writes\":" << writes << ",\"reads\":" << reads
            << ",\"lifecycle\":" << lifecycle
            << ",\"logical_bytes\":" << logical << ",\"seconds\":" << seconds
            << ",\"throughput\":" << (uint64_t(threads) * rounds / seconds)
            << ",\"p99_us\":" << lat[lat.size() * 99 / 100]
            << ",\"writer_p99_us\":" << writer_lat[writer_lat.size() * 99 / 100]
            << ",\"reader_p99_us\":" << reader_lat[reader_lat.size() * 99 / 100]
            << ",\"wal_bytes\":" << wal << ",\"sst_bytes\":" << sst
            << ",\"reclaim_flushes\":" << maintenance->reclaim_flushes.load()
            << ",\"errors\":0}" << std::endl;
  for (auto* h : handles) Check(db->DestroyColumnFamilyHandle(h));
  Check(db->Close()); db.reset(); return 0;
}
}  // namespace sync_bench
}  // namespace ROCKSDB_NAMESPACE
int main(int argc, char** argv) {
  try { return ROCKSDB_NAMESPACE::sync_bench::Run(argc, argv); }
  catch (const std::exception& e) { std::cerr << e.what() << std::endl; return 1; }
}

// Copyright (c) 2026. Licensed under Apache 2.0 / GPLv2.
// Pure RocksDB read/write chains derived from gaussdb-read-reference/test.
// No SQL executor, tuple/CU file IO, transaction journal, or commit simulation.
#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cmath>
#include <condition_variable>
#include <cstdio>
#include <filesystem>
#include <iostream>
#include <limits>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "rocksdb/advanced_cache.h"
#include "rocksdb/cache.h"
#include "rocksdb/db.h"
#include "rocksdb/gaussdb/all_versions_iterator.h"
#include "rocksdb/slice_transform.h"
#include "rocksdb/statistics.h"
#include "rocksdb/table.h"
#include "rocksdb/utilities/transaction_db.h"
#include "rocksdb/write_batch.h"
#include "test_util/kvpack_point_comparator.h"
#include "utilities/transactions/gaussdb/lsn_csn_log.h"

namespace ROCKSDB_NAMESPACE {
namespace read_chain_bench {
using Clock = std::chrono::steady_clock;
constexpr unsigned kThreads = 8;
enum Table {
  Warehouse,
  District,
  Customer,
  Item,
  Stock,
  Orders,
  NewOrder,
  Line,
  History,
  TableCount
};
enum CF { DefaultCF, IndexCF, DeltaCF, CudescCF };
const char* const kNames[] = {"default", "index", "delta", "cudesc"};
const unsigned kColumns[] = {8, 9, 13, 4, 5, 5, 3, 6, 8};
void Require(bool ok, const std::string& what) {
  if (!ok) throw std::runtime_error(what);
}
void Check(const Status& s) { Require(s.ok(), s.ToString()); }
uint64_t Mix(uint64_t n) {
  n = (n ^ (n >> 30)) * UINT64_C(0xbf58476d1ce4e5b9);
  n = (n ^ (n >> 27)) * UINT64_C(0x94d049bb133111eb);
  return n ^ (n >> 31);
}
void Big(std::string* s, uint64_t n, unsigned bytes = 8) {
  for (unsigned i = bytes; i > 0; --i) s->push_back(char(n >> ((i - 1) * 8)));
}
uint64_t Decode(const std::string& s, size_t off = 0) {
  Require(s.size() >= off + 8, "short encoded value");
  uint64_t n = 0;
  for (unsigned i = 0; i < 8; ++i) n = (n << 8) | uint8_t(s[off + i]);
  return n;
}
std::string Meta(Table t, bool index = false) {
  std::string s;
  Big(&s, 1, 4);
  Big(&s, 100 + unsigned(t) + (index ? 1000 : 0), 4);
  return s;
}
std::string Key(Table t, const std::vector<uint64_t>& fields) {
  auto s = Meta(t, true);
  s.push_back(char(test::KVPackPointComparator::kNoTag));
  s.append(2, '\0');
  for (auto f : fields) Big(&s, f);
  return s;
}
struct Config {
  std::string db, mode = "read", benchmarks = "index_point,index_scan";
  unsigned warehouses = 8, districts = 10, customers = 3000, items = 10000;
  unsigned orders = 1000, lines = 10, cu_rows = 60000;
  unsigned delta_percent = 25, events = 3, consume_percent = 50;
  unsigned delta_value_bytes = 128, cudesc_value_bytes = 256;
  unsigned seconds = 30, warmup = 100, sample = 64;
  uint64_t reads = 0, seed = 20261107, cache_bytes = UINT64_C(6) << 30;
  std::string read_mode = "pure", cache_type = "lru";
  bool cf_acceleration = true, metadata_in_cache = true;
  bool memtable_tail = false;
  bool verify = true, phase = false, stats = false;
  bool reference_values = false;
  double delta_mempurge_threshold = -1.0;
  unsigned batch_rows = 256, order_batch = 4, wal = 1, sync = 0;
  unsigned merge_every_rows = 60000, merge_tail = 1;
  uint64_t IndexCacheBytes() const { return cache_bytes / 2; }
  uint64_t SharedCacheBytes() const { return cache_bytes - IndexCacheBytes(); }
  std::string Manifest() const {
    // Uniform keeps the frozen v2 identity so existing fixtures stay usable.
    // Only the reference value profile changes stored bytes and gets v3.
    std::string base = "read-chain-v2:" + std::to_string(warehouses) + ":" +
           std::to_string(districts) + ":" + std::to_string(customers) + ":" +
           std::to_string(items) + ":" + std::to_string(orders) + ":" +
           std::to_string(lines) + ":" + std::to_string(cu_rows) + ":" +
           std::to_string(delta_percent) + ":" + std::to_string(events) + ":" +
           std::to_string(consume_percent) + ":" + std::to_string(seed) + ":" +
           std::to_string(delta_value_bytes) + ":" +
           std::to_string(cudesc_value_bytes);
    if (reference_values) base = "read-chain-v3:" + base.substr(13) + ":reference-values";
    // Acceleration changes the SST/memtable format, so an accelerated and a
    // baseline fixture must never be mixed. Cache type/placement do not.
    if (!cf_acceleration) base += ":accel=0";
    // Fixtures built with engine-default auto compaction, write buffers,
    // compression, L0 triggers, and table format. Older fixtures disabled
    // compaction and must not be accepted by this build.
    base += ":auto-compaction-defaults";
    return base;
  }
};
void Help() {
  std::cout
      << "gaussdb_read_chain_bench --db=PATH "
         "[--mode=prepare|read|prepare_read]\n"
         "  --benchmarks=index_point,index_scan (optional: "
         "stock_level,point,q1,...,q15)\n"
         "  write: --mode=write --benchmarks=ingest|concurrent_write|delete\n"
         "  --batch_rows=256 --order_batch=4 --wal=1 --sync=0\n"
         "  --merge_every_rows=60000 --merge_tail=1 (ingest; CU-sized "
         "synchronous "
         "merge)\n"
         "  --delta_mempurge_threshold=N (optional explicit Delta CF value)\n"
         "  --operations=N aliases --reads=N; --threads=8\n"
         "  --seconds=30 --reads=0 (positive reads replaces seconds, per "
         "profile)\n"
         "  --warmup=100 --sample=64 --cache_bytes=6442450944 --seed=20261107\n"
         "  --warehouses=8 --districts=10 --customers=3000 --items=10000\n"
         "  --orders=1000 --lines=10 --cu_rows=60000\n"
         "  --delta_percent=25 --events=3 --consume_percent=50\n"
         "  --delta_value_bytes=128 --cudesc_value_bytes=256\n"
         "  --value_profile=uniform|reference (reference: per-table widths)\n"
         "  --read_mode=pure|checked (pure: no snapshot/value decode/checks; "
         "checked: legacy validated path)\n"
         "  --cf_acceleration=0|1 (Index CF) --cache_type=lru|hyperclock\n"
         "  --metadata_in_cache=0|1 (0: filter/index resident in TableReader)\n"
         "  --verify=1 --phase=0 --stats=0 (phase/stats are diagnostics)\n"
         "  --memtable_tail=0 (1: prepare_read only; leave final event in "
         "memory)\n"
         "Index uses half of --cache_bytes. Default, Delta and CUDesc share "
         "the remaining bytes. Auto compaction is enabled. prepare waits for "
         "a stable LSM before exiting and refuses an existing path.\n";
}
Config Parse(int argc, char** argv) {
  Config c;
  bool lines_explicit = false, merge_explicit = false;
  for (int i = 1; i < argc; ++i) {
    std::string arg = argv[i];
    if (arg == "--help") {
      Help();
      std::exit(0);
    }
    auto p = arg.find('=');
    Require(arg.substr(0, 2) == "--" && p != std::string::npos,
            "expected --name=value: " + arg);
    auto name = arg.substr(2, p - 2), v = arg.substr(p + 1);
    if (name == "db") {
      c.db = v;
      continue;
    }
    if (name == "mode") {
      c.mode = v;
      continue;
    }
    if (name == "benchmarks") {
      c.benchmarks = v;
      continue;
    }
    if (name == "value_profile") {
      Require(v == "uniform" || v == "reference",
              "value_profile must be uniform or reference");
      c.reference_values = v == "reference";
      continue;
    }
    if (name == "read_mode") {
      Require(v == "pure" || v == "checked",
              "read_mode must be pure or checked");
      c.read_mode = v;
      continue;
    }
    if (name == "cache_type") {
      Require(v == "lru" || v == "hyperclock",
              "cache_type must be lru or hyperclock");
      c.cache_type = v;
      continue;
    }
    if (name == "cf_acceleration" || name == "metadata_in_cache") {
      Require(v == "0" || v == "1", "expected 0 or 1: " + arg);
      bool enabled = v == "1";
      if (name == "cf_acceleration") c.cf_acceleration = enabled;
      if (name == "metadata_in_cache") c.metadata_in_cache = enabled;
      continue;
    }
    if (name == "verify" || name == "phase" || name == "stats") {
      Require(v == "0" || v == "1", "expected 0 or 1: " + arg);
      bool enabled = v == "1";
      if (name == "verify") c.verify = enabled;
      if (name == "phase") c.phase = enabled;
      if (name == "stats") c.stats = enabled;
      continue;
    }
    if (name == "delta_mempurge_threshold") {
      size_t used = 0;
      c.delta_mempurge_threshold = std::stod(v, &used);
      Require(used == v.size() && std::isfinite(c.delta_mempurge_threshold) &&
                  c.delta_mempurge_threshold >= 0.0,
              "expected nonnegative finite threshold");
      continue;
    }
    if (name == "lines") lines_explicit = true;
    if (name == "merge_every_rows") merge_explicit = true;
    size_t used = 0;
    Require(!v.empty() && v[0] != '-', "expected unsigned value: " + arg);
    uint64_t n = std::stoull(v, &used);
    Require(used == v.size(), "invalid value: " + arg);
    if (name == "cache_bytes") {
      c.cache_bytes = n;
      continue;
    }
    if (name == "reads" || name == "operations") {
      c.reads = n;
      continue;
    }
    if (name == "seed") {
      c.seed = n;
      continue;
    }
    Require(n <= std::numeric_limits<unsigned>::max(),
            "value too large: " + arg);
    if (name == "threads") {
      Require(n == kThreads, "threads must be 8");
      continue;
    }
#define ARG(field)         \
  if (name == #field) {    \
    c.field = unsigned(n); \
    continue;              \
  }
    ARG(merge_every_rows);
    ARG(merge_tail);
    ARG(batch_rows);
    ARG(order_batch);
    ARG(wal);
    ARG(sync);
    ARG(warehouses);
    ARG(districts);
    ARG(customers);
    ARG(items);
    ARG(orders);
    ARG(lines);
    ARG(cu_rows);
    ARG(delta_percent);
    ARG(events);
    ARG(consume_percent);
    ARG(delta_value_bytes);
    ARG(cudesc_value_bytes);
    ARG(seconds);
    ARG(warmup);
    ARG(sample);
#undef ARG
    if (name == "memtable_tail") {
      Require(n <= 1, "memtable_tail must be 0 or 1");
      c.memtable_tail = n != 0;
      continue;
    }
    throw std::runtime_error("unknown option: " + name);
  }
  Require(!c.db.empty(), "--db is required");
  Require(c.mode == "read" || c.mode == "prepare" ||
              (c.mode == "prepare_read" || c.mode == "write"),
          "invalid mode");
  Require(c.warehouses && c.districts && c.customers && c.items &&
              c.orders >= 20 && c.lines && c.cu_rows && c.events && c.sample &&
              (c.seconds || c.reads),
          "invalid zero/dimension option");
  Require(c.cache_bytes >= 2,
          "--cache_bytes must provide at least one byte per cache");
  Require(c.delta_percent <= 100 && c.consume_percent <= 100 &&
              c.events <= 32 && c.delta_value_bytes >= 24 &&
              c.cudesc_value_bytes >= 16,
          "invalid fixture options");
  Require(c.batch_rows && c.order_batch && c.order_batch % 4 == 0 &&
              c.order_batch <= 100000 && c.wal <= 1 && c.sync <= 1 &&
              (!c.sync || c.wal),
          "invalid write options");
  if (c.mode == "write" && c.benchmarks == "delete") {
    if (!lines_explicit) c.lines = 10 * c.order_batch;
    Require(c.lines == 10 * c.order_batch,
            "delete requires lines=10*order_batch to model one batch order");
  }
  // Full-lifecycle merge is the ingest default. Other profiles do not run
  // ingestion merges; preserve explicit requests for the validation below.
  if (!merge_explicit && !(c.mode == "write" && c.benchmarks == "ingest"))
    c.merge_every_rows = 0;
  if (c.merge_every_rows) {
    Require(c.mode == "write" && c.benchmarks == "ingest",
            "merge_every_rows requires ingest");
    Require(c.cudesc_value_bytes >= 32, "merge needs cudesc_value_bytes>=32");
    c.cu_rows =
        c.merge_every_rows;  // Logical CU size; never a memtable option.
  }
  Require(c.merge_tail <= 1, "merge_tail must be 0 or 1");
  Require(c.mode != "write" || c.warehouses >= kThreads,
          "write workloads need warehouses>=8 for disjoint writer ownership");
  Require(!c.memtable_tail || c.mode == "prepare_read",
          "memtable_tail requires prepare_read");
  return c;
}
struct Counters {
  uint64_t queries = 0, rows = 0, index_get = 0, index_seek = 0, index_next = 0;
  uint64_t delta_seek = 0, delta_next = 0, delta_entries = 0, cudesc_get = 0;
  uint64_t bytes = 0, checksum = 0;
  uint64_t index_get_ns = 0, delta_ns = 0, cudesc_ns = 0, scan_ns = 0;
  std::array<uint64_t, 16> classes{};
  void Merge(const Counters& b) {
#define SUM(f) f += b.f
    SUM(queries);
    SUM(rows);
    SUM(index_get);
    SUM(index_seek);
    SUM(index_next);
    SUM(delta_seek);
    SUM(delta_next);
    SUM(delta_entries);
    SUM(cudesc_get);
    SUM(bytes);
    SUM(index_get_ns);
    SUM(delta_ns);
    SUM(cudesc_ns);
    SUM(scan_ns);
    checksum ^= b.checksum;
#undef SUM
    for (unsigned i = 0; i < classes.size(); ++i) classes[i] += b.classes[i];
  }
};
uint64_t ElapsedNs(Clock::time_point begin) {
  return uint64_t(std::chrono::duration_cast<std::chrono::nanoseconds>(
                      Clock::now() - begin)
                      .count());
}
class Fixture {
 public:
  explicit Fixture(Config config) : c(std::move(config)) {
    uint64_t districts = Product(c.warehouses, c.districts);
    counts = {c.warehouses,
              districts,
              Product(districts, c.customers),
              c.items,
              Product(c.warehouses, c.items),
              Product(districts, c.orders),
              Product(districts, c.orders),
              Product(Product(districts, c.orders), c.lines),
              Product(districts, c.customers)};
    const bool prepare = c.mode != "read";
    if (prepare)
      Require(!std::filesystem::exists(c.db), "prepare needs a new path");
    DBOptions options;
    options.create_if_missing = prepare;
    options.create_missing_column_families = prepare;
    options.enable_index_cf_acceleration = c.cf_acceleration;
    options.index_cf_cache_index_and_filter_blocks = c.metadata_in_cache;
    options.index_cf_block_cache_size = c.IndexCacheBytes();
    options.index_cf_block_cache_type =
        c.cache_type == "hyperclock"
            ? DBOptions::IndexCFBlockCacheType::kHyperClock
            : DBOptions::IndexCFBlockCacheType::kLRU;
    if (c.stats) {
      stats_ = CreateDBStatistics();
      options.statistics = stats_;
    }
    std::shared_ptr<Cache> cache;
    if (c.cache_type == "hyperclock") {
      cache = HyperClockCacheOptions(c.SharedCacheBytes(), 4096, 8)
                  .MakeSharedCache();
    } else {
      cache = NewLRUCache(c.SharedCacheBytes(), 8);
    }
    std::vector<ColumnFamilyDescriptor> desc;
    for (unsigned i = 0; i < 4; ++i) {
      // Defaults for everything except the shared cache, metadata placement,
      // and the data-model comparator/prefix extractors. Auto compaction,
      // write buffers, compression, L0 triggers, and table format stay at
      // their engine defaults.
      ColumnFamilyOptions o;
      BlockBasedTableOptions t;
      t.block_cache = cache;
      // false keeps INDEX/FILTER resident in the table reader.
      t.cache_index_and_filter_blocks = c.metadata_in_cache;
      t.cache_index_and_filter_blocks_with_high_priority =
          c.metadata_in_cache;
      t.pin_l0_filter_and_index_blocks_in_cache = c.metadata_in_cache;
      if (i == IndexCF) {
        o.comparator = &comparator;
        o.prefix_extractor.reset(NewNoopTransform());
      }
      if (i == DeltaCF) {
        o.prefix_extractor.reset(NewCappedPrefixTransform(16));
        if (c.delta_mempurge_threshold >= 0.0) {
          o.experimental_mempurge_threshold = c.delta_mempurge_threshold;
        }
      }
      o.table_factory.reset(NewBlockBasedTableFactory(t));
      desc.emplace_back(kNames[i], o);
    }
    DB* raw = nullptr;
    Status s;
    if (c.mode == "write" && c.benchmarks == "ingest") {
      options.write_wal_to_xlog = false;
      options.write_manifest_to_xlog = false;
      options.txndb_keep_min_log_policy = TxnDBKeepMinLogPolicy::kDoNotKeepLog;
      TransactionDBOptions tx;
      tx.write_policy = GAUSSDB;
      tx.default_write_batch_flush_threshold = 0;
      // External transaction service is replaced by a published scalar. Only
      // begin/end updates scan worker slots, never each row lookup.
      active_xids.fill(UINT64_MAX);
      active_snapshot_xmins.fill(UINT64_MAX);
      tx.get_oldest_xid_callback = [this] { return oldest_xid.load(); };
      tx.get_dws_csn_callback = [](uint64_t) {
        return uint64_t(COMMITSEQNO_INPROGRESS);
      };
      tx.interrupt_callback = [] { return false; };
      tx.rollback_deletion_type_callback = [](TransactionDB*,
                                              ColumnFamilyHandle*,
                                              const Slice&) { return false; };
      s = TransactionDB::Open(options, tx, c.db, desc, &handles, &ingest_db);
      raw = ingest_db;
    } else {
      s = prepare ? DB::Open(options, c.db, desc, &handles, &raw)
                  : DB::OpenForReadOnly(options, c.db, desc, &handles, &raw);
    }
    if (!s.ok()) {
      for (auto* h : handles) delete h;
      delete raw;
      Check(s);
    }
    db.reset(raw);
    if (c.stats) {
      for (unsigned cf = 0; cf < 4; ++cf) {
        const auto effective = db->GetOptions(handles[cf]);
        std::cout << "effective cf=" << kNames[cf]
                  << " write_buffer_size=" << effective.write_buffer_size
                  << " max_buffers=" << effective.max_write_buffer_number
                  << " min_buffers_to_merge="
                  << effective.min_write_buffer_number_to_merge
                  << " mempurge_threshold="
                  << effective.experimental_mempurge_threshold << '\n';
      }
    }
  }
  ~Fixture() {
    for (auto* h : handles) delete h;
  }
  static uint64_t Product(uint64_t a, uint64_t b) {
    Require(!b || a <= UINT64_MAX / b, "fixture dimensions overflow");
    return a * b;
  }
  uint64_t Cu(uint64_t row) const { return row / c.cu_rows + 1; }
  std::string DeltaPrefix(Table t, uint64_t row) const {
    auto key = Meta(t);
    Big(&key, Cu(row));
    Big(&key, row % c.cu_rows, 4);
    return key;
  }
  std::string DeltaKey(Table t, uint64_t row, unsigned event) const {
    auto key = DeltaPrefix(t, row);
    Big(&key, event);
    return key;
  }
  // Uniform values keep the original frozen workload. The reference profile
  // uses per-table widths derived from the reference schemas: inserts carry a
  // full row image, updates only the changed column group, and delete events
  // are small markers. It is a width model, not a byte-level KVPack encoding.
  unsigned DeltaValueSize(Table t, char type) const {
    static const unsigned kInsert[] = {128, 192, 768, 128, 384,
                                       96,  48,  128, 96};
    static const unsigned kUpdate[] = {40, 48, 64, 40, 48, 40, 32, 40, 40};
    if (!c.reference_values) return c.delta_value_bytes;
    unsigned bytes = type == 'I' ? kInsert[t] : kUpdate[t];
    return std::max(24U, bytes);
  }
  std::string DescKey(Table t, uint64_t cu, unsigned col) const {
    auto key = Meta(t);
    Big(&key, col, 4);
    Big(&key, cu);
    return key;
  }
  uint64_t Hash(Table t, uint64_t row) const {
    return Mix(row ^ (uint64_t(t + 1) << 56) ^ c.seed);
  }
  bool HasDelta(Table t, uint64_t row) const {
    return Hash(t, row) % 100 < c.delta_percent;
  }
  bool Consumed(Table t, uint64_t row) const {
    return c.events > 1 && Mix(Hash(t, row)) % 100 < c.consume_percent;
  }
  uint64_t Aux(Table t, uint64_t row) const {
    if (t == District) return c.orders + 1;
    if (t == Line) return 1 + Hash(t, row) % c.items;
    if (t == Stock) return Hash(t, row) % 100;
    return Hash(t, row);
  }
  // Number of Delta events a row must return under the seeded fixture. The
  // pure reader uses this instead of decoding values and asserting history.
  uint64_t DeltaEntries(Table t, uint64_t row) const {
    if (!HasDelta(t, row)) return 0;
    return c.events - unsigned(Consumed(t, row));
  }
  uint64_t LineRow(uint64_t w, uint64_t d, uint64_t oid,
                   uint64_t lineno) const {
    uint64_t district = (w - 1) * c.districts + (d - 1);
    uint64_t order = district * c.orders + (oid - 1);
    return order * c.lines + (lineno - 1);
  }
  std::vector<uint64_t> Fields(Table t, uint64_t row) const {
    if (t == Warehouse || t == Item) return {row + 1};
    if (t == Stock) return {row / c.items + 1, row % c.items + 1};
    if (t == District) return {row / c.districts + 1, row % c.districts + 1};
    if (t == Customer || t == History) {
      uint64_t d = row / c.customers;
      return {d / c.districts + 1, d % c.districts + 1, row % c.customers + 1};
    }
    uint64_t order = t == Line ? row / c.lines : row;
    uint64_t d = order / c.orders, oid = order % c.orders + 1;
    std::vector<uint64_t> f{d / c.districts + 1, d % c.districts + 1};
    if (t == Orders) f.push_back((oid - 1) % c.customers + 1);
    f.push_back(oid);
    if (t == Line) f.push_back(row % c.lines + 1);
    f.push_back(1700000000 + oid);  // Timestamp suffix omitted by SQL equality.
    return f;
  }
  void Prepare() {
    WriteBatch batch;
    auto drain = [&] {
      if (batch.Count()) {
        Check(db->Write(WriteOptions(), &batch));
        batch.Clear();
      }
    };
    auto put = [&](CF cf, const std::string& key, const std::string& value) {
      Check(batch.Put(handles[cf], key, value));
      if (batch.Count() >= 4096) drain();
    };
    auto flush = [&](CF cf) {
      FlushOptions o;
      o.wait = true;
      Check(db->Flush(o, handles[cf]));
    };
    for (unsigned ti = 0; ti < TableCount; ++ti) {
      Table t = Table(ti);
      for (uint64_t row = 0; t != History && row < counts[t]; ++row) {
        std::string value;
        Big(&value, row);
        put(IndexCF, Key(t, Fields(t, row)), value);
      }
      for (uint64_t cu = 1; cu <= Cu(counts[t] - 1); ++cu) {
        for (unsigned col = 0; col <= kColumns[t]; ++col) {
          std::string value;
          Big(&value, cu);
          Big(&value, col);
          value.resize(c.cudesc_value_bytes, char(t + 1));
          put(CudescCF, DescKey(t, cu, col), value);
        }
      }
    }
    drain();
    flush(IndexCF);
    flush(CudescCF);
    for (unsigned event = 1; event <= c.events; ++event) {
      for (unsigned ti = 0; ti < TableCount; ++ti) {
        Table t = Table(ti);
        for (uint64_t row = 0; row < counts[t]; ++row) {
          if (!HasDelta(t, row)) continue;
          if (event == c.events && Consumed(t, row)) {
            Check(batch.Delete(handles[DeltaCF], DeltaKey(t, row, 1)));
          }
          std::string value;
          Big(&value, row);
          Big(&value, Aux(t, row));
          Big(&value, event);
          value.resize(DeltaValueSize(t, 'I'), char(event));
          put(DeltaCF, DeltaKey(t, row, event), value);
        }
      }
      drain();
      if (!(c.memtable_tail && event == c.events)) flush(DeltaCF);
    }
    Check(db->Put(WriteOptions(), handles[DefaultCF], "read-chain-manifest",
                  c.Manifest()));
    flush(DefaultCF);
    WaitForLSMStable();
  }
  void PrintLevels(const char* label) {
    std::cout << label;
    for (unsigned i = 1; i < 4; ++i) {
      std::cout << " cf=" << kNames[i] << " files=";
      for (int level = 0; level <= 6; ++level) {
        std::string v;
        if (!db->GetProperty(
                handles[i],
                DB::Properties::kNumFilesAtLevelPrefix + std::to_string(level),
                &v))
          v = "?";
        std::cout << "L" << level << ":" << v;
        if (level != 6) std::cout << ",";
      }
    }
    std::cout << '\n';
  }
  void WaitForLSMStable() {
    if (c.mode != "read") {
      FlushOptions o;
      o.wait = true;
      Check(db->Flush(o, handles));
    }
    auto stable = [&] {
      // mem-table-flush-pending and compaction-pending are per-CF, so a
      // single default-CF check can miss index/delta/cudesc work.
      for (auto* handle : handles) {
        for (const auto& k :
             {DB::Properties::kMemTableFlushPending,
              DB::Properties::kCompactionPending}) {
          uint64_t v = 0;
          Require(db->GetIntProperty(handle, k, &v),
                  "GetIntProperty failed: " + k);
          if (v != 0) return false;
        }
      }
      for (const auto& k : {DB::Properties::kNumRunningFlushes,
                            DB::Properties::kNumRunningCompactions}) {
        uint64_t v = 0;
        Require(db->GetIntProperty(handles[DefaultCF], k, &v),
                "GetIntProperty failed: " + k);
        if (v != 0) return false;
      }
      return true;
    };
    auto begin = Clock::now();
    std::cout << "waiting for LSM to stabilize with auto compaction..."
              << std::endl;
    PrintLevels("lsm-progress");
    unsigned ticks = 0;
    while (!stable()) {
      std::this_thread::sleep_for(std::chrono::seconds(1));
      if (++ticks % 30 == 0) PrintLevels("lsm-progress");
    }
    // The check races with background jobs scheduling follow-up work; require
    // two consecutive quiet checks, like db_bench's waitforcompaction.
    std::this_thread::sleep_for(std::chrono::seconds(1));
    while (!stable()) {
      std::this_thread::sleep_for(std::chrono::seconds(1));
    }
    std::cout << "lsm_stable_seconds="
              << std::chrono::duration<double>(Clock::now() - begin).count()
              << '\n';
    PrintLevels("lsm-stable");
  }
  void Validate() {
    std::string manifest;
    Check(db->Get(ReadOptions(), handles[DefaultCF], "read-chain-manifest",
                  &manifest));
    Require(manifest == c.Manifest(),
            "fixture options do not match stored manifest");
    std::cout << "fixture=" << manifest
              << " threads=8 cache="
              << (c.cache_type == "hyperclock" ? "HyperClock" : "LRU")
              << " index_cache_bytes=" << c.IndexCacheBytes()
              << " shared_cache_bytes=" << c.SharedCacheBytes()
              << " index_acceleration="
              << (c.cf_acceleration ? "on" : "off") << " metadata="
              << (c.metadata_in_cache ? "block_cache" : "table_reader")
              << " read_mode=" << c.read_mode
              << " compactions=default(auto)"
              << "\n";
    for (unsigned i = 1; i < 4; ++i) {
      std::cout << "cf=" << kNames[i];
      for (const auto* property :
           {"rocksdb.cur-size-all-mem-tables", "rocksdb.live-sst-files-size",
            "rocksdb.num-files-at-level0", "rocksdb.estimate-num-keys",
            "rocksdb.total-sst-files-size"}) {
        std::string v;
        if (db->GetProperty(handles[i], property, &v))
          std::cout << " " << property << "=" << v;
      }
      for (const auto& property :
           {DB::Properties::kMemTableFlushPending,
            DB::Properties::kCompactionPending}) {
        uint64_t v = 0;
        if (db->GetIntProperty(handles[i], property, &v))
          std::cout << " " << property << "=" << v;
      }
      std::cout << '\n';
    }
    for (const auto& property : {DB::Properties::kNumRunningFlushes,
                                 DB::Properties::kNumRunningCompactions}) {
      uint64_t v = 0;
      if (db->GetIntProperty(handles[DefaultCF], property, &v))
        std::cout << property << "=" << v << " ";
    }
    std::cout << '\n';
    PrintLevels("lsm-read-start");
  }
  void PrintStats(const std::string& label) {
    if (!stats_) return;
    std::cout << "stats=" << label;
    for (const auto& ticker :
         std::initializer_list<std::pair<Tickers, const char*>>{
             {BLOCK_CACHE_HIT, "cache_hit"},
             {BLOCK_CACHE_MISS, "cache_miss"},
             {BLOOM_FILTER_USEFUL, "bloom_useful"},
             {MEMTABLE_HIT, "memtable_hit"},
             {MEMTABLE_MISS, "memtable_miss"},
             {NUMBER_KEYS_READ, "keys_read"},
             {NUMBER_KEYS_WRITTEN, "keys_written"},
             {BYTES_WRITTEN, "logical_write_bytes"},
             {WAL_FILE_BYTES, "wal_write_bytes"},
             {COMPACT_READ_BYTES, "compact_read_bytes"},
             {COMPACT_WRITE_BYTES, "compact_write_bytes"},
             {FLUSH_WRITE_BYTES, "flush_write_bytes"},
             {STALL_MICROS, "stall_us"}}) {
      std::cout << " " << ticker.second << "="
                << stats_->getTickerCount(ticker.first);
    }
    for (const auto& histogram :
         std::initializer_list<std::pair<Histograms, const char*>>{
             {DB_GET, "get"}, {DB_SEEK, "seek"},
             {COMPACTION_TIME, "compact"}, {FLUSH_TIME, "flush"}}) {
      HistogramData data;
      stats_->histogramData(histogram.first, &data);
      std::cout << " " << histogram.second << "_us:count=" << data.count
                << ",p50=" << data.median << ",p95=" << data.percentile95
                << ",p99=" << data.percentile99 << ",max=" << data.max;
    }
    std::cout << std::endl;
  }
  Config c;
  std::array<uint64_t, TableCount> counts;
  test::NativeKVPackComparator comparator;
  std::shared_ptr<Statistics> stats_;
  std::atomic<uint64_t> next_xid{3}, next_csn{100}, oldest_xid{3};
  std::mutex xid_mutex;
  std::array<uint64_t, kThreads> active_xids;
  std::array<uint64_t, kThreads> active_snapshot_xmins;
  uint64_t Activate(unsigned id) {
    std::lock_guard<std::mutex> lock(xid_mutex);
    uint64_t xid = next_xid.fetch_add(1);
    active_xids[id] = xid;
    // Pin this worker's read horizon until commit. Loading the published
    // global oldest_xid in IngestRead() alone is insufficient: another worker
    // can finish and advance it before Get/Seek validates the snapshot.
    uint64_t xmin = xid;
    for (auto active : active_xids) xmin = std::min(xmin, active);
    active_snapshot_xmins[id] = xmin;
    RefreshOldest();
    return xid;
  }
  void Deactivate(unsigned id) {
    std::lock_guard<std::mutex> lock(xid_mutex);
    active_xids[id] = UINT64_MAX;
    active_snapshot_xmins[id] = UINT64_MAX;
    RefreshOldest();
  }
  void RefreshOldest() {
    uint64_t oldest = next_xid.load();
    for (auto xid : active_xids) oldest = std::min(oldest, xid);
    for (auto xmin : active_snapshot_xmins) oldest = std::min(oldest, xmin);
    oldest_xid.store(oldest);
  }
  std::unique_ptr<DB> db;
  TransactionDB* ingest_db = nullptr;
  std::vector<ColumnFamilyHandle*> handles;
};
struct SnapshotGuard {
  DB* db;
  const Snapshot* snapshot;
  explicit SnapshotGuard(DB* p) : db(p), snapshot(p->GetSnapshot()) {
    Require(snapshot != nullptr, "snapshot unsupported");
  }
  ~SnapshotGuard() { db->ReleaseSnapshot(snapshot); }
};
struct ReadSeen {
  Table table;
  uint64_t cu;
  unsigned columns;
};
class Reader {
 public:
  Reader(Fixture& fixture, unsigned id, bool check_history = true,
         bool pure = false)
      : f(fixture),
        rng(Mix(f.c.seed + id + 1)),
        check_history_(fixture.c.verify && check_history),
        pure_(pure) {
    if (pure_) {
      pure_ro_.auto_prefix_mode = true;
      pure_delta_ro_ = pure_ro_;
      pure_delta_ro_.prefix_same_as_start = true;
      pure_delta_ro_.readahead_size = 0;
      // One cursor per worker; Seek/Next still issue the same RocksDB calls.
      pure_delta_it_.reset(
          f.db->NewIterator(pure_delta_ro_, f.handles[DeltaCF]));
      pure_index_it_.reset(
          f.db->NewIterator(pure_ro_, f.handles[IndexCF]));
    }
    index_key_.reserve(64);
    scan_start_.reserve(64);
    scan_upper_.reserve(64);
    delta_prefix_.reserve(32);
    desc_key_.reserve(32);
    pure_seen_.reserve(256);
  }
  uint64_t Random(uint64_t n) {
    rng += UINT64_C(0x9e3779b97f4a7c15);
    return Mix(rng) % n;
  }
  void Query(unsigned profile) {
    if (pure_) {
      QueryPure(profile);
      return;
    }
    SnapshotGuard snapshot(f.db.get());
    ReadOptions ro;
    ro.snapshot = snapshot.snapshot;
    ro.auto_prefix_mode = true;
    seen.clear();
    unsigned q = profile == 0 ? unsigned(Random(15) + 1) : profile;
    if (profile == 17) {
      static const unsigned points[] = {1, 2, 3, 4, 5, 10, 11, 12, 13, 14};
      q = points[Random(10)];
    } else if (profile == 18) {
      static const unsigned scans[] = {6, 7, 8, 9, 15};
      q = scans[Random(5)];
    }
    if (q == 16)
      StockLevel(ro);
    else
      Point(q, ro);
    ++stats.queries;
    ++stats.classes[q - 1];
  }
  void Begin() {
    seen.clear();
    pure_seen_.clear();
  }
  uint64_t Row(Table t, uint64_t row, unsigned columns, const ReadOptions& ro) {
    Require(row < f.counts[t], "index returned out-of-range TID");
    ++stats.rows;
    auto prefix = f.DeltaPrefix(t, row);
    ReadOptions delta = ro;
    delta.prefix_same_as_start = true;
    delta.readahead_size = 0;
    auto it =
        std::unique_ptr<Iterator>(f.db->NewIterator(delta, f.handles[DeltaCF]));
    ++stats.delta_seek;
    uint64_t aux = f.Aux(t, row), entries = 0, last = 0;
    auto delta_begin = f.c.phase ? Clock::now() : Clock::time_point{};
    for (it->Seek(prefix); it->Valid() && it->key().starts_with(prefix);
         it->Next()) {
      ++stats.delta_next;
      ++stats.delta_entries;
      ++entries;
      std::string v = it->value().ToString();
      Require(Decode(v) == row, "Delta row mismatch");
      uint64_t event = Decode(v, 16);
      Require(event > last, "Delta events not ordered");
      last = event;
      aux = Decode(v, 8);
      stats.bytes += v.size();
      stats.checksum += Mix(event ^ aux);
    }
    Check(it->status());
    if (f.c.phase) stats.delta_ns += ElapsedNs(delta_begin);
    if (check_history_) {
      uint64_t expected =
          f.HasDelta(t, row) ? f.c.events - unsigned(f.Consumed(t, row)) : 0;
      Require(entries == expected && (!entries || last == f.c.events),
              "Delta history/consume mismatch");
    }
    // Cache CUDesc only within this query, matching reuse for rows in one CU.
    auto found = std::find_if(seen.begin(), seen.end(), [&](const Seen& s) {
      return s.table == t && s.cu == f.Cu(row);
    });
    unsigned first = found == seen.end() ? 0 : found->columns + 1;
    auto cudesc_begin = f.c.phase ? Clock::now() : Clock::time_point{};
    for (unsigned col = first; col <= columns; ++col) {
      std::string v;
      ++stats.cudesc_get;
      Check(
          f.db->Get(ro, f.handles[CudescCF], f.DescKey(t, f.Cu(row), col), &v));
      Require(Decode(v) == f.Cu(row) && Decode(v, 8) == col, "CUDesc mismatch");
      stats.bytes += v.size();
      stats.checksum += Decode(v) + col;
    }
    if (f.c.phase) stats.cudesc_ns += ElapsedNs(cudesc_begin);
    if (found == seen.end())
      seen.push_back({t, f.Cu(row), columns});
    else
      found->columns = std::max(found->columns, columns);
    stats.checksum += Mix(row ^ aux ^ uint64_t(t));
    return aux;
  }
  uint64_t Get(Table t, uint64_t row, unsigned columns, const ReadOptions& ro) {
    std::string value;
    ++stats.index_get;
    auto begin = f.c.phase ? Clock::now() : Clock::time_point{};
    Check(f.db->Get(ro, f.handles[IndexCF], Key(t, f.Fields(t, row)), &value));
    if (f.c.phase) stats.index_get_ns += ElapsedNs(begin);
    stats.bytes += value.size();
    Require(Decode(value) == row, "Index TID mismatch");
    return Row(t, row, columns, ro);
  }
  template <class Callback>
  void Scan(const std::string& start, const std::string& prefix,
            const std::string& end, const ReadOptions& ro, Callback callback) {
    ReadOptions options = ro;
    // NoopTransform produces full keys; a partial Index prefix is NOT a
    // prefix_same_as_start scan. Bounds plus comparator seek preserve it.
    Slice upper(end);
    if (!end.empty()) options.iterate_upper_bound = &upper;
    auto it = std::unique_ptr<Iterator>(
        f.db->NewIterator(options, f.handles[IndexCF]));
    ++stats.index_seek;
    auto begin = f.c.phase ? Clock::now() : Clock::time_point{};
    for (it->Seek(start); it->Valid() && it->key().starts_with(prefix);
         it->Next()) {
      ++stats.index_next;
      auto value = it->value().ToString();
      stats.bytes += value.size();
      callback(Decode(value));
    }
    Check(it->status());
    if (f.c.phase) stats.scan_ns += ElapsedNs(begin);
  }
  void Point(unsigned q, const ReadOptions& ro) {
    static const Table tables[] = {Warehouse, District,  Customer, Item,
                                   Stock,     Orders,    NewOrder, Line,
                                   Line,      Customer,  Stock,    District,
                                   Item,      Warehouse, Orders};
    static const unsigned columns[] = {8, 9, 13, 4, 5, 5, 3, 6,
                                       5, 4, 3,  3, 2, 2, 3};
    Table t = tables[q - 1];
    uint64_t row = Random(f.counts[t]);
    if (q == 6 || q == 7 || q == 8 || q == 9 || q == 15) {
      auto fields = f.Fields(t, row);
      fields.pop_back();
      if (q == 9) fields.pop_back();
      auto prefix = Key(t, fields);
      uint64_t rows = 0;
      Scan(prefix, prefix, "", ro, [&](uint64_t tid) {
        Row(t, tid, columns[q - 1], ro);
        ++rows;
      });
      Require(rows == (q == 9 ? f.c.lines : 1),
              "Index prefix cardinality mismatch");
    } else
      Get(t, row, columns[q - 1], ro);
  }
  void StockLevel(const ReadOptions& ro) {
    uint64_t drow = Random(f.counts[District]);
    uint64_t w = drow / f.c.districts + 1, d = drow % f.c.districts + 1;
    uint64_t lower = Get(District, drow, 1, ro) - 20;
    uint64_t upper = Get(District, drow, 1, ro);
    auto prefix = Key(Line, {w, d});
    distinct.clear();
    uint64_t lines = 0;
    Scan(Key(Line, {w, d, lower}), prefix, Key(Line, {w, d, upper}), ro,
         [&](uint64_t row) {
           uint64_t item = Row(Line, row, 1, ro);
           auto quantity = Get(Stock, (w - 1) * f.c.items + item - 1, 1, ro);
           if (quantity < 15) distinct.push_back(item);
           ++lines;
         });
    Require(lines == uint64_t(20) * f.c.lines,
            "Stock-Level range cardinality mismatch");
    std::sort(distinct.begin(), distinct.end());
    stats.checksum +=
        std::unique(distinct.begin(), distinct.end()) - distinct.begin();
  }

  // Pure read path: no snapshot, no value copy/decode, no validation, no
  // checksum, and no benchmark-side key/value allocation. It issues exactly
  // the same native DB Get/Iterator calls as the checked path; row identities
  // come from the deterministic fixture instead of decoding values.
  static unsigned FieldCount(Table t) {
    switch (t) {
      case Warehouse:
      case Item:
        return 1;
      case District:
      case Stock:
        return 2;
      case Customer:
      case History:
        return 3;
      case NewOrder:
        return 4;
      case Orders:
      case Line:
        return 5;
      default:
        return 0;
    }
  }
  uint64_t Field(Table t, uint64_t row, unsigned i) const {
    switch (t) {
      case Warehouse:
      case Item:
        return row + 1;
      case District:
        return i == 0 ? row / f.c.districts + 1 : row % f.c.districts + 1;
      case Customer:
      case History: {
        uint64_t d = row / f.c.customers;
        if (i == 0) return d / f.c.districts + 1;
        if (i == 1) return d % f.c.districts + 1;
        return row % f.c.customers + 1;
      }
      case Stock:
        return i == 0 ? row / f.c.items + 1 : row % f.c.items + 1;
      case Orders: {
        uint64_t d = row / f.c.orders, oid = row % f.c.orders + 1;
        if (i == 0) return d / f.c.districts + 1;
        if (i == 1) return d % f.c.districts + 1;
        if (i == 2) return (oid - 1) % f.c.customers + 1;
        if (i == 3) return oid;
        return 1700000000 + oid;
      }
      case NewOrder: {
        uint64_t d = row / f.c.orders, oid = row % f.c.orders + 1;
        if (i == 0) return d / f.c.districts + 1;
        if (i == 1) return d % f.c.districts + 1;
        if (i == 2) return oid;
        return 1700000000 + oid;
      }
      case Line: {
        uint64_t order = row / f.c.lines, d = order / f.c.orders;
        uint64_t oid = order % f.c.orders + 1;
        if (i == 0) return d / f.c.districts + 1;
        if (i == 1) return d % f.c.districts + 1;
        if (i == 2) return oid;
        if (i == 3) return row % f.c.lines + 1;
        return 1700000000 + oid;
      }
      default:
        return 0;
    }
  }
  void BuildKey(Table t, uint64_t row, unsigned drop_last,
                std::string* out) const {
    out->clear();
    Big(out, 1, 4);
    Big(out, 100 + unsigned(t) + 1000, 4);
    out->push_back(char(test::KVPackPointComparator::kNoTag));
    out->append(2, '\0');
    unsigned n = FieldCount(t);
    Require(drop_last < n, "key drop exceeds field count");
    for (unsigned i = 0; i + drop_last < n; ++i)
      Big(out, Field(t, row, i));
  }
  void BuildLinePrefix(uint64_t w, uint64_t d, uint64_t oid,
                       std::string* out) const {
    out->clear();
    Big(out, 1, 4);
    Big(out, 100 + unsigned(Line) + 1000, 4);
    out->push_back(char(test::KVPackPointComparator::kNoTag));
    out->append(2, '\0');
    Big(out, w);
    Big(out, d);
    Big(out, oid);
  }
  void BuildDeltaPrefix(Table t, uint64_t row, std::string* out) const {
    out->clear();
    Big(out, 1, 4);
    Big(out, 100 + unsigned(t), 4);
    Big(out, f.Cu(row));
    Big(out, row % f.c.cu_rows, 4);
  }
  void BuildDescKey(Table t, uint64_t cu, unsigned col,
                    std::string* out) const {
    out->clear();
    Big(out, 1, 4);
    Big(out, 100 + unsigned(t), 4);
    Big(out, col, 4);
    Big(out, cu);
  }
  void GetPureKey(Table t, uint64_t row, unsigned columns) {
    ++stats.index_get;
    auto begin = f.c.phase ? Clock::now() : Clock::time_point{};
    pure_value_.Reset();
    f.db->Get(pure_ro_, f.handles[IndexCF], index_key_, &pure_value_);
    if (f.c.phase) stats.index_get_ns += ElapsedNs(begin);
    RowPure(t, row, columns);
  }
  void GetPure(Table t, uint64_t row, unsigned columns) {
    BuildKey(t, row, 0, &index_key_);
    GetPureKey(t, row, columns);
  }
  void RowPure(Table t, uint64_t row, unsigned columns) {
    ++stats.rows;
    BuildDeltaPrefix(t, row, &delta_prefix_);
    ++stats.delta_seek;
    auto delta_begin = f.c.phase ? Clock::now() : Clock::time_point{};
    pure_delta_it_->Seek(delta_prefix_);
    uint64_t entries = f.DeltaEntries(t, row);
    for (uint64_t i = 0; i < entries; ++i) {
      ++stats.delta_entries;
      ++stats.delta_next;
      pure_delta_it_->Next();
    }
    if (f.c.phase) stats.delta_ns += ElapsedNs(delta_begin);
    uint64_t cu = f.Cu(row);
    unsigned first = 0;
    bool found = false;
    for (size_t i = 0; i < pure_seen_.size(); ++i) {
      if (pure_seen_[i].table == t && pure_seen_[i].cu == cu) {
        first = pure_seen_[i].columns + 1;
        if (columns > pure_seen_[i].columns)
          pure_seen_[i].columns = columns;
        found = true;
        break;
      }
    }
    if (!found) pure_seen_.push_back({t, cu, columns});
    auto cudesc_begin = f.c.phase ? Clock::now() : Clock::time_point{};
    for (unsigned col = first; col <= columns; ++col) {
      ++stats.cudesc_get;
      BuildDescKey(t, cu, col, &desc_key_);
      pure_value_.Reset();
      f.db->Get(pure_ro_, f.handles[CudescCF], desc_key_, &pure_value_);
    }
    if (f.c.phase) stats.cudesc_ns += ElapsedNs(cudesc_begin);
  }
  template <class Callback>
  void ScanPure(const std::string& start, const std::string& upper,
                uint64_t hits, Callback&& callback) {
    Iterator* it = pure_index_it_.get();
    std::unique_ptr<Iterator> bounded;
    Slice upper_slice(upper);
    if (!upper.empty()) {
      ReadOptions options = pure_ro_;
      options.iterate_upper_bound = &upper_slice;
      bounded.reset(f.db->NewIterator(options, f.handles[IndexCF]));
      it = bounded.get();
    }
    ++stats.index_seek;
    it->Seek(start);
    for (uint64_t i = 0; i < hits; ++i) {
      ++stats.index_next;
      callback(i);
      it->Next();
    }
  }
  void PointPure(unsigned q) {
    static const Table tables[] = {Warehouse, District,  Customer, Item,
                                   Stock,     Orders,    NewOrder, Line,
                                   Line,      Customer,  Stock,    District,
                                   Item,      Warehouse, Orders};
    static const unsigned columns[] = {8, 9, 13, 4, 5, 5, 3, 6,
                                       5, 4, 3,  3, 2, 2, 3};
    Table t = tables[q - 1];
    uint64_t row = Random(f.counts[t]);
    if (q == 6 || q == 7 || q == 8 || q == 9 || q == 15) {
      BuildKey(t, row, q == 9 ? 2 : 1, &scan_start_);
      scan_upper_.clear();
      uint64_t hits = q == 9 ? f.c.lines : 1;
      uint64_t first = q == 9 ? (row / f.c.lines) * f.c.lines : row;
      ScanPure(scan_start_, scan_upper_, hits, [&](uint64_t i) {
        RowPure(t, first + i, columns[q - 1]);
      });
    } else {
      GetPure(t, row, columns[q - 1]);
    }
  }
  void StockLevelPure() {
    uint64_t drow = Random(f.counts[District]);
    uint64_t w = drow / f.c.districts + 1, d = drow % f.c.districts + 1;
    BuildKey(District, drow, 0, &index_key_);
    GetPureKey(District, drow, 1);
    GetPureKey(District, drow, 1);
    uint64_t lower = f.c.orders + 1 - 20, upper = f.c.orders + 1;
    uint64_t first_line = f.LineRow(w, d, lower, 1);
    BuildLinePrefix(w, d, lower, &scan_start_);
    BuildLinePrefix(w, d, upper, &scan_upper_);
    ScanPure(scan_start_, scan_upper_, uint64_t(20) * f.c.lines,
             [&](uint64_t i) {
               uint64_t line_row = first_line + i;
               RowPure(Line, line_row, 1);
               uint64_t item = f.Aux(Line, line_row);
               uint64_t stock_row = (w - 1) * f.c.items + item - 1;
               GetPure(Stock, stock_row, 1);
             });
  }
  void QueryPure(unsigned profile) {
    Begin();
    unsigned q = profile == 0 ? unsigned(Random(15) + 1) : profile;
    if (profile == 17) {
      static const unsigned points[] = {1, 2, 3, 4, 5, 10, 11, 12, 13, 14};
      q = points[Random(10)];
    } else if (profile == 18) {
      static const unsigned scans[] = {6, 7, 8, 9, 15};
      q = scans[Random(5)];
    }
    if (q == 16)
      StockLevelPure();
    else
      PointPure(q);
    ++stats.queries;
    ++stats.classes[q - 1];
  }
  Counters stats;

 private:
  struct Seen {
    Table table;
    uint64_t cu;
    unsigned columns;
  };
  Fixture& f;
  uint64_t rng;
  bool check_history_;
  bool pure_;
  std::vector<Seen> seen;
  std::vector<uint64_t> distinct;
  ReadOptions pure_ro_, pure_delta_ro_;
  std::unique_ptr<Iterator> pure_delta_it_, pure_index_it_;
  PinnableSlice pure_value_;
  std::vector<ReadSeen> pure_seen_;
  std::string index_key_, scan_start_, scan_upper_, delta_prefix_, desc_key_;
};
unsigned Profile(const std::string& s) {
  if (s == "ingest") return 20;
  if (s == "concurrent_write") return 21;
  if (s == "delete") return 22;
  if (s == "index_point") return 17;
  if (s == "index_scan") return 18;
  if (s == "point") return 0;
  if (s == "stock_level") return 16;
  for (unsigned q = 1; q <= 15; ++q)
    if (s == "q" + std::to_string(q)) return q;
  throw std::runtime_error("unknown benchmark: " + s);
}
void Run(Fixture& f, const std::string& name, unsigned profile) {
  struct Result {
    Counters stats;
    std::vector<uint64_t> ns;
    std::string error;
  };
  std::array<Result, kThreads> results;
  std::vector<std::thread> threads;
  std::mutex mutex;
  std::condition_variable cv;
  unsigned ready = 0;
  bool go = false;
  Clock::time_point deadline;
  auto worker = [&](unsigned id) {
    std::unique_ptr<Reader> reader;
    try {
      reader.reset(new Reader(f, id, true, f.c.read_mode == "pure"));
      for (unsigned i = 0; i < f.c.warmup; ++i) reader->Query(profile);
      reader->stats = Counters{};
    } catch (const std::exception& e) {
      results[id].error = e.what();
    }
    {
      std::unique_lock<std::mutex> lock(mutex);
      ++ready;
      cv.notify_all();
      cv.wait(lock, [&] { return go; });
    }
    if (!results[id].error.empty()) return;
    try {
      uint64_t quota = f.c.reads / kThreads + (id < f.c.reads % kThreads);
      for (uint64_t i = 0; f.c.reads ? i < quota : Clock::now() < deadline;
           ++i) {
        // Randomized sampling phase avoids correlating with the 15-way mix.
        bool sample = (i + id * 17) % f.c.sample == 0;
        auto begin = sample ? Clock::now() : Clock::time_point{};
        reader->Query(profile);
        if (sample)
          results[id].ns.push_back(
              uint64_t(std::chrono::duration_cast<std::chrono::nanoseconds>(
                           Clock::now() - begin)
                           .count()));
      }
      results[id].stats = reader->stats;
    } catch (const std::exception& e) {
      results[id].error = e.what();
    }
  };
  for (unsigned i = 0; i < kThreads; ++i) threads.emplace_back(worker, i);
  Clock::time_point begin;
  {
    std::unique_lock<std::mutex> lock(mutex);
    cv.wait(lock, [&] { return ready == kThreads; });
    begin = Clock::now();
    deadline = begin + std::chrono::seconds(f.c.seconds);
    go = true;
  }
  cv.notify_all();
  for (auto& t : threads) t.join();
  double seconds = std::chrono::duration<double>(Clock::now() - begin).count();
  Counters total;
  std::vector<uint64_t> latency;
  for (auto& result : results) {
    Require(result.error.empty(), "worker failed: " + result.error);
    total.Merge(result.stats);
    latency.insert(latency.end(), result.ns.begin(), result.ns.end());
  }
  std::sort(latency.begin(), latency.end());
  auto percentile = [&](double p) {
    return latency.empty() ? 0.0
                           : latency[size_t(p * (latency.size() - 1))] / 1000.0;
  };
  std::printf(
      "%s: queries=%llu seconds=%.6f queries/sec=%.2f rows=%llu bytes=%llu "
      "checksum=%llu\n",
      name.c_str(), (unsigned long long)total.queries, seconds,
      total.queries / seconds, (unsigned long long)total.rows,
      (unsigned long long)total.bytes, (unsigned long long)total.checksum);
  std::printf(
      "  complete-query latency(us) sampled=%zu p50=%.3f p95=%.3f p99=%.3f\n",
      latency.size(), percentile(.50), percentile(.95), percentile(.99));
  std::printf(
      "  index:Get=%llu Seek=%llu Next=%llu delta:Seek=%llu Next=%llu "
      "entries=%llu cudesc:Get=%llu\n",
      (unsigned long long)total.index_get, (unsigned long long)total.index_seek,
      (unsigned long long)total.index_next,
      (unsigned long long)total.delta_seek,
      (unsigned long long)total.delta_next,
      (unsigned long long)total.delta_entries,
      (unsigned long long)total.cudesc_get);
  std::cout << "  classes:";
  for (unsigned i = 0; i < 16; ++i)
    if (total.classes[i])
      std::cout << " "
                << (i == 15 ? "stock_level" : "q" + std::to_string(i + 1))
                << "=" << total.classes[i];
  std::cout << std::endl;
  if (f.c.phase) {
    std::printf(
        "  phase: index_Get=%.6f delta_read=%.6f cudesc_Get=%.6f "
        "index_scan=%.6f (seconds, summed over 8 workers)\n",
        total.index_get_ns / 1e9, total.delta_ns / 1e9,
        total.cudesc_ns / 1e9, total.scan_ns / 1e9);
  }
  f.PrintStats(name);
}
// These profiles measure native DB operations, not the SQL transaction manager.
struct WriteCounters {
  uint64_t units = 0, inserted = 0, updated = 0, deleted = 0;
  uint64_t writes = 0, bytes = 0, begins = 0, commits = 0, unique_seeks = 0;
  uint64_t merges = 0, merged_rows = 0, merge_ns = 0, base_rows = 0;
  // Diagnostic phase attribution. Zero unless --phase=1. The read side is
  // carried by Counters; these cover native write/commit sections.
  uint64_t write_ns = 0, unique_ns = 0, index_put_ns = 0, txn_ns = 0;
  uint64_t merge_scan_ns = 0, cudesc_put_ns = 0, delta_delete_ns = 0;
  uint64_t mixed_line_ns = 0, mixed_stock_ns = 0, mixed_order_ns = 0;
  uint64_t mixed_scalar_ns = 0, mixed_history_ns = 0;
  uint64_t del_line_ns = 0, del_stock_ns = 0, del_order_ns = 0;
  uint64_t del_scalar_ns = 0, del_history_ns = 0;
  std::array<uint64_t, 4> puts{}, deletes{};
  void Merge(const WriteCounters& s) {
    units += s.units;
    inserted += s.inserted;
    updated += s.updated;
    deleted += s.deleted;
    writes += s.writes;
    merges += s.merges;
    merged_rows += s.merged_rows;
    merge_ns += s.merge_ns;
    base_rows += s.base_rows;
    begins += s.begins;
    commits += s.commits;
    unique_seeks += s.unique_seeks;
    bytes += s.bytes;
    write_ns += s.write_ns;
    unique_ns += s.unique_ns;
    index_put_ns += s.index_put_ns;
    txn_ns += s.txn_ns;
    merge_scan_ns += s.merge_scan_ns;
    cudesc_put_ns += s.cudesc_put_ns;
    delta_delete_ns += s.delta_delete_ns;
    mixed_line_ns += s.mixed_line_ns;
    mixed_stock_ns += s.mixed_stock_ns;
    mixed_order_ns += s.mixed_order_ns;
    mixed_scalar_ns += s.mixed_scalar_ns;
    mixed_history_ns += s.mixed_history_ns;
    del_line_ns += s.del_line_ns;
    del_stock_ns += s.del_stock_ns;
    del_order_ns += s.del_order_ns;
    del_scalar_ns += s.del_scalar_ns;
    del_history_ns += s.del_history_ns;
    for (unsigned i = 0; i < 4; ++i) {
      puts[i] += s.puts[i];
      deletes[i] += s.deletes[i];
    }
  }
};
class Writer {
  Fixture& f;
  unsigned id;

 public:
  Writer(Fixture& fixture, unsigned worker)
      : f(fixture), id(worker), reader(f, id, false) {
    options.disableWAL = !f.c.wal;
    options.sync = f.c.sync != 0;
  }
  void Put(WriteBatch& batch, CF cf, const std::string& key,
           const std::string& value) {
    Check(batch.Put(f.handles[cf], key, value));
    ++stats.puts[cf];
    stats.bytes += key.size() + value.size();
    samples[cf] = {key, value};
  }
  void Delete(WriteBatch& batch, CF cf, const std::string& key) {
    Check(batch.Delete(f.handles[cf], key));
    ++stats.deletes[cf];
    stats.bytes += key.size();
    deleted_index = key;
  }
  void Write(WriteBatch& batch) {
    if (!batch.Count()) return;
    auto begin = f.c.phase ? Clock::now() : Clock::time_point{};
    Check(f.db->Write(options, &batch));
    if (f.c.phase) stats.write_ns += ElapsedNs(begin);
    ++stats.writes;
    batch.Clear();
  }
  uint64_t Event() { return f.c.events + 1 + (sequence++ * kThreads) + id; }
  void Delta(WriteBatch& batch, Table t, uint64_t row, uint64_t aux,
             char type) {
    uint64_t event = Event();
    std::string value;
    Big(&value, row);
    Big(&value, aux);
    Big(&value, event);
    value.resize(f.DeltaValueSize(t, type), type);
    Put(batch, DeltaCF, f.DeltaPrefix(t, row) + Encoded(event), value);
  }
  static std::string Encoded(uint64_t n) {
    std::string s;
    Big(&s, n);
    return s;
  }
  uint64_t Owned(Table t) {
    uint64_t n = (f.counts[t] - 1 - id) / kThreads + 1;
    return id + kThreads * reader.Random(n);
  }
  std::string NewIndex(Table t, uint64_t serial) {
    uint64_t oid = f.c.orders + 1 + serial;
    if (t == Line)
      return Key(t,
                 {id + 1, 1, f.c.orders + 1 + serial / (10 * f.c.order_batch),
                  serial % (10 * f.c.order_batch) + 1, 1700000000 + serial});
    if (t == Orders)
      return Key(
          t, {id + 1, 1, serial % f.c.customers + 1, oid, 1700000000 + serial});
    return Key(t, {id + 1, 1, oid, 1700000000 + serial});
  }
  void Insert(Table t, unsigned n) {
    SnapshotGuard snapshot(f.db.get());
    ReadOptions ro;
    ro.snapshot = snapshot.snapshot;
    WriteBatch batch;
    for (unsigned i = 0; i < n; ++i) {
      uint64_t serial = next[t]++, row = f.counts[t] + serial * kThreads + id;
      if (t != History) {
        auto key = NewIndex(t, serial);
        std::string value;
        ++reader.stats.index_get;
        auto status = f.db->Get(ro, f.handles[IndexCF], key, &value);
        Require(status.IsNotFound(),
                "insert uniqueness probe: " + status.ToString());
        Put(batch, IndexCF, key, Encoded(row));
      }
      Delta(batch, t, row, f.Aux(t, row), 'I');
      ++stats.inserted;
    }
    Write(batch);
  }
  void Update(Table t) {
    SnapshotGuard snapshot(f.db.get());
    ReadOptions ro;
    ro.snapshot = snapshot.snapshot;
    ro.auto_prefix_mode = true;
    reader.Begin();
    uint64_t row = Owned(t),
             aux = reader.Get(t, row, std::min(3U, kColumns[t]), ro);
    WriteBatch batch;
    Delta(batch, t, row, aux + 1, 'U');
    Write(batch);
    ++stats.updated;
  }
  // A generator batch, scaled from config.json ratios. Every scalar UPDATE
  // remains a separate native Write, rather than one giant combined batch.
  void Mixed() {
    unsigned n = f.c.order_batch;
    auto mark = [&] { return f.c.phase ? Clock::now() : Clock::time_point{}; };
    auto begin = mark();
    Insert(Line, 10 * n);
    if (f.c.phase) stats.mixed_line_ns += ElapsedNs(begin);
    begin = mark();
    for (unsigned i = 0; i < 10 * n; ++i) Update(Stock);
    if (f.c.phase) stats.mixed_stock_ns += ElapsedNs(begin);
    begin = mark();
    for (unsigned i = 0; i < n; ++i)
      Insert(Orders, 1);  // Fresh-key UPSERT branch.
    Insert(NewOrder, n);
    if (f.c.phase) stats.mixed_order_ns += ElapsedNs(begin);
    begin = mark();
    for (unsigned i = 0; i < n / 4; ++i) Update(Warehouse);
    for (unsigned i = 0; i < n / 4; ++i) Update(District);
    for (unsigned i = 0; i < n / 2; ++i) Update(Customer);
    if (f.c.phase) stats.mixed_scalar_ns += ElapsedNs(begin);
    begin = mark();
    for (unsigned i = 0; i < n; ++i) Insert(History, 1);
    if (f.c.phase) stats.mixed_history_ns += ElapsedNs(begin);
    ++stats.units;
  }
  void RemoveRange(Table t, uint64_t drow, uint64_t first, uint64_t end) {
    SnapshotGuard snapshot(f.db.get());
    ReadOptions ro;
    ro.snapshot = snapshot.snapshot;
    ro.auto_prefix_mode = true;
    reader.Begin();
    uint64_t w = drow / f.c.districts + 1, d = drow % f.c.districts + 1;
    WriteBatch batch;
    uint64_t matched = 0;
    reader.Scan(Key(t, {w, d, first}), Key(t, {w, d}), Key(t, {w, d, end}), ro,
                [&](uint64_t row) {
                  reader.Row(t, row, kColumns[t], ro);
                  // SQL DELETE appends an event; native Delta Delete is
                  // reclamation.
                  Delta(batch, t, row, 0, 'D');
                  Delete(batch, IndexCF, Key(t, f.Fields(t, row)));
                  ++stats.deleted;
                  ++matched;
                });
    Require(matched == (end - first) * (t == Line ? f.c.lines : 1),
            "delete range cardinality mismatch");
    Write(batch);
  }
  void UpdateOrders(uint64_t drow, uint64_t first, uint64_t end) {
    SnapshotGuard snapshot(f.db.get());
    ReadOptions ro;
    ro.snapshot = snapshot.snapshot;
    ro.auto_prefix_mode = true;
    reader.Begin();
    WriteBatch batch;
    uint64_t w = drow / f.c.districts + 1, d = drow % f.c.districts + 1;
    auto prefix = Key(Orders, {w, d});
    uint64_t matched = 0;
    // o_c_id precedes o_id: the SQL o_id range cannot be a tight key range.
    reader.Scan(prefix, prefix, "", ro, [&](uint64_t row) {
      uint64_t oid = row % f.c.orders + 1;
      if (oid < first || oid >= end) return;
      auto aux = reader.Row(Orders, row, 2, ro);
      Delta(batch, Orders, row, aux + 1, 'U');
      ++stats.updated;
      ++matched;
    });
    Require(matched == end - first, "orders update range cardinality mismatch");
    Write(batch);
  }
  void RemoveHistory(uint64_t row) {
    SnapshotGuard snapshot(f.db.get());
    ReadOptions ro;
    ro.snapshot = snapshot.snapshot;
    reader.Begin();
    // history has no PK in 03_create_indexes.sql. Its column predicate runs
    // outside RocksDB; retain descriptor enumeration instead of inventing Get.
    std::string start = Meta(History);
    Big(&start, 1, 4);
    std::string end = Meta(History);
    Big(&end, 2, 4);
    Slice bound(end);
    ro.iterate_upper_bound = &bound;
    auto it =
        std::unique_ptr<Iterator>(f.db->NewIterator(ro, f.handles[CudescCF]));
    ++history_seeks;
    for (it->Seek(start); it->Valid(); it->Next()) {
      ++history_next;
      reader.stats.bytes += it->value().size();
    }
    Check(it->status());
    ro.iterate_upper_bound = nullptr;
    reader.Row(History, row, 4, ro);
    WriteBatch batch;
    Delta(batch, History, row, 0, 'D');
    Write(batch);
    ++stats.deleted;
  }
  bool Remove(uint64_t cycle) {
    uint64_t blocks = f.c.orders / f.c.order_batch;
    if (cycle >= blocks * f.c.districts) return false;
    uint64_t d = cycle / blocks, first = (cycle % blocks) * f.c.order_batch + 1;
    uint64_t drow = uint64_t(id) * f.c.districts + d;
    auto mark = [&] { return f.c.phase ? Clock::now() : Clock::time_point{}; };
    auto begin = mark();
    RemoveRange(Line, drow, first, first + 1);
    if (f.c.phase) stats.del_line_ns += ElapsedNs(begin);
    begin = mark();
    for (unsigned i = 0; i < 10 * f.c.order_batch; ++i) Update(Stock);
    if (f.c.phase) stats.del_stock_ns += ElapsedNs(begin);
    begin = mark();
    RemoveRange(NewOrder, drow, first, first + f.c.order_batch);
    UpdateOrders(drow, first, first + f.c.order_batch);
    if (f.c.phase) stats.del_order_ns += ElapsedNs(begin);
    begin = mark();
    for (unsigned i = 0; i < f.c.order_batch / 4; ++i) Update(Warehouse);
    for (unsigned i = 0; i < f.c.order_batch / 4; ++i) Update(District);
    for (unsigned i = 0; i < f.c.order_batch / 2; ++i) Update(Customer);
    if (f.c.phase) stats.del_scalar_ns += ElapsedNs(begin);
    begin = mark();
    for (unsigned i = 0; i < f.c.order_batch; ++i)
      RemoveHistory(drow * f.c.customers + first - 1 + i);
    if (f.c.phase) stats.del_history_ns += ElapsedNs(begin);
    ++stats.units;
    return true;
  }
  void TxnPut(Transaction* txn, CF cf, const std::string& key,
              const std::string& value) {
    Check(txn->PutUnlock(f.handles[cf], key, value));
    ++stats.puts[cf];
    stats.bytes += key.size() + value.size();
    samples[cf] = {key, value};
  }
  void TxnFlush(Transaction* txn) {
    auto begin = f.c.phase ? Clock::now() : Clock::time_point{};
    Check(txn->FlushWriteBufferToDB());
    if (f.c.phase) stats.write_ns += ElapsedNs(begin);
    ++stats.writes;
  }
  std::unique_ptr<Transaction> BeginIngestTxn() {
    uint64_t xid = f.Activate(id);
    TransactionOptions tx;
    tx.write_batch_flush_threshold = 0;
    std::unique_ptr<Transaction> txn(
        f.ingest_db->BeginTransaction(options, tx));
    Require(txn != nullptr, "BeginTransaction failed");
    Check(txn->SetName(std::to_string(xid)));
    ++stats.begins;
    return txn;
  }
  void CommitIngestTxn(std::unique_ptr<Transaction>& txn) {
    if (!txn) return;
    auto begin = f.c.phase ? Clock::now() : Clock::time_point{};
    Check(txn->Prepare());
    Check(txn->CommitWithCsn(f.next_csn.fetch_add(1)));
    if (f.c.phase) stats.txn_ns += ElapsedNs(begin);
    ++stats.commits;
    txn.reset();
    f.Deactivate(id);
  }
  ReadOptions IngestRead() const {
    ReadOptions ro;
    ro.xmin = f.active_snapshot_xmins[id];
    Require(ro.xmin != UINT64_MAX, "ingest read requires an active transaction");
    ro.snapshot_csn = f.next_csn.load();
    ro.auto_prefix_mode = true;
    return ro;
  }
  void IndexRow(Transaction* txn, Table t, uint64_t row) {
    auto key = Key(t, f.Fields(t, row)), successor = key;
    for (size_t i = successor.size(); i > 0; --i) {
      auto byte = uint8_t(successor[i - 1]);
      successor[i - 1] = char(unsigned(byte) + 1);
      if (byte != 255) break;
    }
    Slice lo(key), hi(successor);
    auto unique = IngestRead();
    unique.iterate_lower_bound = &lo;
    unique.iterate_upper_bound = &hi;
    unique.prefix_same_as_start = true;
    auto unique_begin = f.c.phase ? Clock::now() : Clock::time_point{};
    {
      auto versions = std::unique_ptr<AllVersionsIterator>(
          f.ingest_db->GetAllVersionsForDelta(unique, f.handles[IndexCF]));
      Require(versions != nullptr, "all-versions iterator unavailable");
      txn->RegisterAllversionIterator(versions.get());
      ++stats.unique_seeks;
      versions->SeekToFirst();
      Require(!versions->Valid(), "index build duplicate key");
      Check(versions->status());
    }
    if (f.c.phase) stats.unique_ns += ElapsedNs(unique_begin);
    auto put_begin = f.c.phase ? Clock::now() : Clock::time_point{};
    TxnPut(txn, IndexCF, key, Encoded(row));
    TxnFlush(txn);
    if (f.c.phase) stats.index_put_ns += ElapsedNs(put_begin);
  }
  void MergeCU(Table t, uint64_t first, uint64_t end) {
    auto begin = Clock::now();
    auto txn = BeginIngestTxn();
    auto ro = IngestRead();
    auto lower = f.DeltaPrefix(t, first), upper = f.DeltaPrefix(t, end);
    Slice bound(upper);
    ro.iterate_upper_bound = &bound;
    std::vector<std::string> consumed;
    auto scan_begin = f.c.phase ? Clock::now() : Clock::time_point{};
    {
      auto it =
          std::unique_ptr<Iterator>(txn->GetIterator(ro, f.handles[DeltaCF]));
      ++reader.stats.delta_seek;
      for (it->Seek(lower); it->Valid(); it->Next()) {
        auto value = it->value().ToString();
        Require(
            Decode(value) == first + consumed.size() && Decode(value, 16) == 1,
            "merge Delta source mismatch");
        consumed.push_back(it->key().ToString());
        ++reader.stats.delta_next;
        ++reader.stats.delta_entries;
        reader.stats.bytes += value.size();
        reader.stats.checksum += Mix(Decode(value));
      }
      Check(it->status());
    }
    if (f.c.phase) stats.merge_scan_ns += ElapsedNs(scan_begin);
    Require(consumed.size() == end - first, "merge missing Delta rows");
    // Column bodies are outside RocksDB. Publish their synthetic descriptors,
    // then consume exact event keys in the same native transaction.
    static const unsigned columns[] = {9, 11, 21, 5, 17, 8, 4, 10, 8};
    auto cudesc_begin = f.c.phase ? Clock::now() : Clock::time_point{};
    for (unsigned col = 0; col <= columns[t]; ++col) {
      auto value =
          Encoded(f.Cu(first)) + Encoded(col) + Encoded(first) + Encoded(end);
      value.resize(f.c.cudesc_value_bytes, char(t + 1));
      TxnPut(txn.get(), CudescCF, f.DescKey(t, f.Cu(first), col), value);
      TxnFlush(txn.get());
    }
    if (f.c.phase) stats.cudesc_put_ns += ElapsedNs(cudesc_begin);
    auto del_begin = f.c.phase ? Clock::now() : Clock::time_point{};
    for (const auto& key : consumed) {
      Check(txn->Delete(f.handles[DeltaCF], key));
      ++stats.deletes[DeltaCF];
      stats.bytes += key.size();
      if (samples[DeltaCF].first == key) samples[DeltaCF] = {};
    }
    if (f.c.phase) stats.delta_delete_ns += ElapsedNs(del_begin);
    TxnFlush(txn.get());
    CommitIngestTxn(txn);
    // Keep a consumed key for a latest-snapshot, post-measurement check.
    consumed_sample = consumed.back();
    ++stats.merges;
    stats.merged_rows += end - first;
    stats.merge_ns +=
        uint64_t(std::chrono::duration_cast<std::chrono::nanoseconds>(
                     Clock::now() - begin)
                     .count());
  }
  uint64_t IngestEnd(Table t, uint64_t first) const {
    uint64_t end = std::min(f.counts[t], first + f.c.batch_rows);
    if (f.c.merge_every_rows)
      end = std::min(end, (first / f.c.cu_rows + 1) * f.c.cu_rows);
    return end;
  }
  // Native access APIs; merge mode assigns complete CUs to a single owner.
  void Ingest(bool index_phase) {
    uint64_t ordinal = 0, cu_ordinal = 0;
    for (unsigned ti = 0; ti < TableCount; ++ti) {
      Table t = Table(ti);
      uint64_t table_cu_ordinal = cu_ordinal;
      cu_ordinal += f.Cu(f.counts[t] - 1);
      if (index_phase && t == History) continue;
      std::unique_ptr<Transaction> txn;
      uint64_t cached_cu = 0;
      bool base = false;
      for (uint64_t first = 0; first < f.counts[t];
           first = IngestEnd(t, first), ++ordinal) {
        uint64_t owner = f.c.merge_every_rows
                             ? table_cu_ordinal + first / f.c.cu_rows
                             : ordinal;
        if (owner % kThreads != id) continue;
        bool sample = stats.units % f.c.sample == 0;
        auto begin = sample ? Clock::now() : Clock::time_point{};
        if (!txn) txn = BeginIngestTxn();
        uint64_t end = IngestEnd(t, first);
        if (!index_phase) {
          for (uint64_t row = first; row < end; ++row) {
            auto value = Encoded(row) + Encoded(f.Aux(t, row)) + Encoded(1);
            value.resize(f.DeltaValueSize(t, 'I'), 'I');
            TxnPut(txn.get(), DeltaCF, f.DeltaKey(t, row, 1), value);
          }
          TxnFlush(txn.get());
          if (f.c.merge_every_rows &&
              (end % f.c.cu_rows == 0 || end == f.counts[t])) {
            CommitIngestTxn(txn);  // Merge must never consume uncommitted COPY.
            uint64_t cu_first = (first / f.c.cu_rows) * f.c.cu_rows;
            if (end - cu_first == f.c.merge_every_rows || f.c.merge_tail)
              MergeCU(t, cu_first, end);
          }
        } else {
          auto ro = IngestRead();
          if (f.c.merge_every_rows && cached_cu != f.Cu(first)) {
            cached_cu = f.Cu(first);
            std::string value;
            ++reader.stats.cudesc_get;
            auto status = txn->Get(ro, f.handles[CudescCF],
                                   f.DescKey(t, cached_cu, 0), &value);
            base = status.ok();
            if (base) {
              Require(Decode(value) == cached_cu &&
                          Decode(value, 16) == first &&
                          Decode(value, 24) ==
                              std::min(f.counts[t], first + f.c.cu_rows),
                      "merged CU coverage mismatch");
              reader.stats.bytes += value.size();
              static const unsigned key_columns[] = {1, 2, 3, 1, 2, 5, 4, 5, 0};
              for (unsigned col = 1; col <= key_columns[t]; ++col) {
                ++reader.stats.cudesc_get;
                Check(txn->Get(ro, f.handles[CudescCF],
                               f.DescKey(t, cached_cu, col), &value));
                Require(Decode(value) == cached_cu && Decode(value, 8) == col,
                        "merged key CUDesc mismatch");
                reader.stats.bytes += value.size();
              }
            } else
              Require(status.IsNotFound(), status.ToString());
          }
          if (base) {
            // CU body read/decoding is external; synthesize its numeric keys.
            for (uint64_t row = first; row < end; ++row)
              IndexRow(txn.get(), t, row);
            stats.base_rows += end - first;
          } else {
            auto lower = f.DeltaPrefix(t, first), upper = f.DeltaPrefix(t, end);
            Slice bound(upper);
            ro.iterate_upper_bound = &bound;
            auto it = std::unique_ptr<Iterator>(
                txn->GetIterator(ro, f.handles[DeltaCF]));
            ++reader.stats.delta_seek;
            uint64_t matched = 0;
            for (it->Seek(lower); it->Valid(); it->Next()) {
              auto value = it->value().ToString();
              uint64_t row = Decode(value);
              Require(row == first + matched && Decode(value, 16) == 1,
                      "index build Delta source mismatch");
              IndexRow(txn.get(), t, row);
              ++matched;
              ++reader.stats.delta_next;
              ++reader.stats.delta_entries;
              reader.stats.bytes += value.size();
              reader.stats.checksum += Mix(row);
            }
            Check(it->status());
            Require(matched == end - first,
                    "index build Delta source missing rows");
          }
        }
        stats.inserted += end - first;
        ++stats.units;
        if (sample)
          ingest_latency.push_back(
              uint64_t(std::chrono::duration_cast<std::chrono::nanoseconds>(
                           Clock::now() - begin)
                           .count()));
      }
      CommitIngestTxn(txn);
    }
  }
  void Verify() {
    if (!f.c.verify) return;
    if (!consumed_sample.empty()) {
      std::string value;
      // All workers have joined; verification uses the final published state.
      ReadOptions ro;
      ro.xmin = f.oldest_xid.load();
      ro.snapshot_csn = f.next_csn.load();
      Require(f.db->Get(ro, f.handles[DeltaCF], consumed_sample, &value)
                  .IsNotFound(),
              "merge consumption verification failed");
    }
    for (unsigned cf = 1; cf < 4; ++cf) {
      if (samples[cf].first.empty()) continue;
      std::string value;
      ReadOptions ro;
      if (f.ingest_db) {
        ro.xmin = f.oldest_xid.load();
        ro.snapshot_csn = f.next_csn.load();
      }
      Check(f.db->Get(ro, f.handles[cf], samples[cf].first, &value));
      Require(value == samples[cf].second, "last-write verification failed");
    }
    if (!deleted_index.empty()) {
      std::string value;
      Require(
          f.db->Get(ReadOptions(), f.handles[IndexCF], deleted_index, &value)
              .IsNotFound(),
          "index deletion verification failed");
    }
  }
  WriteCounters stats;
  Reader reader;
  uint64_t history_seeks = 0, history_next = 0;
  std::vector<uint64_t> ingest_latency;

 private:
  WriteOptions options;
  uint64_t sequence = 0;
  std::array<uint64_t, TableCount> next{};
  std::array<std::pair<std::string, std::string>, 4> samples;
  std::string deleted_index, consumed_sample;
};
double RunWrite(Fixture& f, unsigned profile, bool index_phase = false) {
  struct Result {
    WriteCounters writes;
    Counters reads;
    std::vector<uint64_t> latency;
    std::string error;
    uint64_t history_seeks = 0, history_next = 0;
    bool exhausted = false;
  };
  std::array<Result, kThreads> results;
  std::array<std::unique_ptr<Writer>, kThreads> writers;
  std::mutex mutex;
  std::condition_variable cv;
  unsigned ready = 0;
  bool go = false;
  Clock::time_point deadline;
  std::vector<std::thread> threads;
  auto worker = [&](unsigned id) {
    // Construct after barrier so exceptions cannot strand other participants.
    {
      std::unique_lock<std::mutex> lock(mutex);
      ++ready;
      cv.notify_all();
      cv.wait(lock, [&] { return go; });
    }
    try {
      writers[id].reset(new Writer(f, id));
      auto& writer = *writers[id];
      if (profile == 20)
        writer.Ingest(index_phase);
      else {
        uint64_t quota = f.c.reads / kThreads + (id < f.c.reads % kThreads);
        for (uint64_t cycle = 0;
             f.c.reads ? cycle < quota : Clock::now() < deadline; ++cycle) {
          bool sample = (cycle + id * 17) % f.c.sample == 0;
          auto begin = sample ? Clock::now() : Clock::time_point{};
          if (profile == 21)
            writer.Mixed();
          else if (!writer.Remove(cycle)) {
            results[id].exhausted = true;
            break;
          }
          if (sample)
            results[id].latency.push_back(
                uint64_t(std::chrono::duration_cast<std::chrono::nanoseconds>(
                             Clock::now() - begin)
                             .count()));
        }
      }
      if (profile == 20) results[id].latency = std::move(writer.ingest_latency);
      results[id].writes = writer.stats;
      results[id].reads = writer.reader.stats;
      results[id].history_seeks = writer.history_seeks;
      results[id].history_next = writer.history_next;
      // Verification happens below, outside the measured interval.

    } catch (const std::exception& e) {
      results[id].error = e.what();
    }
  };
  for (unsigned id = 0; id < kThreads; ++id) threads.emplace_back(worker, id);
  Clock::time_point begin;
  {
    std::unique_lock<std::mutex> lock(mutex);
    cv.wait(lock, [&] { return ready == kThreads; });
    begin = Clock::now();
    deadline = begin + std::chrono::seconds(f.c.seconds);
    go = true;
  }
  cv.notify_all();
  for (auto& thread : threads) thread.join();
  double seconds = std::chrono::duration<double>(Clock::now() - begin).count();
  WriteCounters writes;
  Counters reads;
  std::vector<uint64_t> latency;
  uint64_t history_seeks = 0, history_next = 0;
  unsigned exhausted = 0;
  for (unsigned id = 0; id < kThreads; ++id) {
    auto& r = results[id];
    Require(r.error.empty(), "writer failed: " + r.error);
    writers[id]->Verify();
    writes.Merge(r.writes);
    reads.Merge(r.reads);
    latency.insert(latency.end(), r.latency.begin(), r.latency.end());
    history_seeks += r.history_seeks;
    history_next += r.history_next;
    exhausted += r.exhausted;
  }
  std::sort(latency.begin(), latency.end());
  auto percentile = [&](double p) {
    return latency.empty() ? 0.0
                           : latency[size_t(p * (latency.size() - 1))] / 1000.0;
  };
  const char* name = profile == 20
                         ? (index_phase ? "ingest_index_build" : "ingest_delta")
                     : profile == 21 ? "concurrent_write"
                                     : "delete";
  uint64_t rows = writes.inserted + writes.updated + writes.deleted;
  std::printf(
      "%s: threads=8 seconds=%.6f units=%llu units/sec=%.2f rows=%llu "
      "rows/sec=%.2f "
      "writes=%llu writes/sec=%.2f key_value_MiB/sec=%.2f "
      "exhausted_workers=%u\n",
      name, seconds, (unsigned long long)writes.units, writes.units / seconds,
      (unsigned long long)rows, rows / seconds,
      (unsigned long long)writes.writes, writes.writes / seconds,
      writes.bytes / seconds / (1024 * 1024), exhausted);
  std::printf(
      "  inserted=%llu updated=%llu deleted=%llu sampled_cycle_latency_us: "
      "n=%zu p50=%.3f p95=%.3f p99=%.3f\n",
      (unsigned long long)writes.inserted, (unsigned long long)writes.updated,
      (unsigned long long)writes.deleted, latency.size(), percentile(.50),
      percentile(.95), percentile(.99));
  for (unsigned cf = 1; cf < 4; ++cf)
    std::printf("  %s: Put=%llu Delete=%llu\n", kNames[cf],
                (unsigned long long)writes.puts[cf],
                (unsigned long long)writes.deletes[cf]);
  std::printf(
      "  reads: index_Get=%llu index_Seek=%llu index_Next=%llu delta_Seek=%llu "
      "delta_Next=%llu "
      "cudesc_Get=%llu history_cudesc_Seek=%llu history_cudesc_Next=%llu "
      "checksum=%llu\n",
      (unsigned long long)reads.index_get, (unsigned long long)reads.index_seek,
      (unsigned long long)reads.index_next,
      (unsigned long long)reads.delta_seek,
      (unsigned long long)reads.delta_next,
      (unsigned long long)reads.cudesc_get, (unsigned long long)history_seeks,
      (unsigned long long)history_next, (unsigned long long)reads.checksum);
  std::cout << "  merges=" << writes.merges
            << " merged_rows=" << writes.merged_rows
            << " merge_worker_seconds=" << writes.merge_ns / 1e9
            << " index_rows_from_CU=" << writes.base_rows << "\n";
  std::cout << "  txn_begin=" << writes.begins
            << " txn_commit=" << writes.commits
            << " index_unique_allversions_seek=" << writes.unique_seeks << "\n";
  if (f.c.phase) {
    std::printf(
        "  phase_write: write=%.6f unique=%.6f index_put=%.6f txn=%.6f "
        "merge_scan=%.6f cudesc_put=%.6f delta_delete=%.6f\n",
        writes.write_ns / 1e9, writes.unique_ns / 1e9,
        writes.index_put_ns / 1e9, writes.txn_ns / 1e9,
        writes.merge_scan_ns / 1e9, writes.cudesc_put_ns / 1e9,
        writes.delta_delete_ns / 1e9);
    std::printf(
        "  phase_read: index_Get=%.6f delta=%.6f cudesc=%.6f scan=%.6f\n",
        reads.index_get_ns / 1e9, reads.delta_ns / 1e9,
        reads.cudesc_ns / 1e9, reads.scan_ns / 1e9);
    if (profile == 21)
      std::printf(
          "  phase_mixed: line=%.6f stock=%.6f order=%.6f scalar=%.6f "
          "history=%.6f\n",
          writes.mixed_line_ns / 1e9, writes.mixed_stock_ns / 1e9,
          writes.mixed_order_ns / 1e9, writes.mixed_scalar_ns / 1e9,
          writes.mixed_history_ns / 1e9);
    if (profile == 22)
      std::printf(
          "  phase_delete: line=%.6f stock=%.6f order=%.6f scalar=%.6f "
          "history=%.6f\n",
          writes.del_line_ns / 1e9, writes.del_stock_ns / 1e9,
          writes.del_order_ns / 1e9, writes.del_scalar_ns / 1e9,
          writes.del_history_ns / 1e9);
  }
  f.PrintStats(name);
  std::cout << "  last-write verification="
            << (f.c.verify ? "passed" : "skipped") << "; WAL=" << f.c.wal
            << " sync=" << f.c.sync << std::endl;
  return seconds;
}
void WriteMain(Fixture& f, unsigned profile) {
  if (profile == 22)
    Require(f.c.customers >= f.c.orders && f.c.order_batch <= f.c.orders,
            "delete needs customers>=orders>=order_batch");
  Require(profile != 20 || !f.c.reads,
          "ingest uses finite fixture dimensions, not operations");
  if (profile != 20) {
    f.Prepare();
    // Finish seed compactions before timing. Timed writes use normal LSM
    // compaction and write-stall limits, unlike the frozen read-only fixture.
    for (unsigned cf = 1; cf < 4; ++cf)
      Check(f.db->CompactRange(CompactRangeOptions(), f.handles[cf], nullptr,
                               nullptr));
    f.Validate();
  }
  for (unsigned cf = 0; cf < 4; ++cf) {
    Check(f.db->SetOptions(f.handles[cf],
                           {{"level0_slowdown_writes_trigger", "20"},
                            {"level0_stop_writes_trigger", "36"}}));
  }
  Check(f.db->EnableAutoCompaction(f.handles));
  // Mark this as a write fixture before mutation; read-chain expectations must
  // never silently accept a modified fixture.
  if (profile != 20)
    Check(f.db->Put(WriteOptions(), f.handles[DefaultCF], "read-chain-manifest",
                    "write-fixture"));
  std::cout << "write_fixture threads=8 cache="
            << (f.c.cache_type == "hyperclock" ? "HyperClock" : "LRU")
            << " index_cache_bytes=" << f.c.IndexCacheBytes()
            << " shared_cache_bytes=" << f.c.SharedCacheBytes()
            << " index_acceleration=" << (f.c.cf_acceleration ? "on" : "off")
            << " metadata="
            << (f.c.metadata_in_cache ? "block_cache" : "table_reader")
            << " WAL=" << f.c.wal << " sync=" << f.c.sync
            << " order_batch=" << f.c.order_batch
            << " merge_every_rows=" << f.c.merge_every_rows
            << " merge_tail=" << f.c.merge_tail
            << " write_warmup=0 compactions=enabled\n";
  double foreground = RunWrite(f, profile);
  if (profile == 20) foreground += RunWrite(f, profile, true);
  std::cout << "combined_foreground_seconds=" << foreground << std::endl;
  f.PrintStats("write-done");
  auto drain_begin = Clock::now();
  FlushOptions flush;
  flush.wait = true;
  Check(f.db->Flush(flush, f.handles));
  f.WaitForLSMStable();
  Check(f.db->VerifyChecksum());
  f.PrintStats("write-drained");
  std::cout << "post_measurement_flush_seconds="
            << std::chrono::duration<double>(Clock::now() - drain_begin).count()
            << " (excluded from foreground throughput; includes flush, "
               "compaction drain and checksum verification)\n";
}

int Main(int argc, char** argv) {
  auto config = Parse(argc, argv);
  std::vector<std::pair<std::string, unsigned>> profiles;
  size_t pos = 0;
  while (pos < config.benchmarks.size()) {
    auto end = config.benchmarks.find(',', pos);
    auto name = config.benchmarks.substr(
        pos, end == std::string::npos ? end : end - pos);
    profiles.emplace_back(name, Profile(name));
    if (end == std::string::npos) break;
    pos = end + 1;
  }
  Require(!profiles.empty(), "empty benchmark list");
  bool writing = config.mode == "write";
  for (const auto& p : profiles)
    Require((p.second >= 20) == writing,
            "write profiles require --mode=write; read profiles require "
            "read/prepare modes");
  Require(!writing || profiles.size() == 1,
          "run each write profile separately in a new directory");
  Fixture fixture(std::move(config));
  if (writing) {
    WriteMain(fixture, profiles.front().second);
    return 0;
  }
  if (fixture.c.mode != "read") fixture.Prepare();
  fixture.Validate();
  if (fixture.c.mode == "read") fixture.WaitForLSMStable();
  if (fixture.c.mode != "prepare")
    for (const auto& p : profiles) Run(fixture, p.first, p.second);
  return 0;
}
}  // namespace read_chain_bench
}  // namespace ROCKSDB_NAMESPACE
int main(int argc, char** argv) {
  try {
    return ROCKSDB_NAMESPACE::read_chain_bench::Main(argc, argv);
  } catch (const std::exception& e) {
    std::fprintf(stderr, "ERROR: %s\n", e.what());
    return 1;
  }
}

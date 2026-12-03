// Copyright (c) 2026. Licensed under Apache 2.0 / GPLv2.
// Execute the access/kvstore GaussDB call protocol against real RocksDB.
// SQL execution, tuple serialization and XLOG storage are represented locally;
// transaction, visibility, SST, CSN and recovery code is the actual engine.
#include <unistd.h>
#include <fcntl.h>
#include <sys/resource.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <cstring>
#include <exception>
#include <filesystem>
#include <fstream>
#include <future>
#include <map>
#include <memory>
#include <mutex>
#include <set>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include "rocksdb/convenience.h"
#include "rocksdb/advanced_cache.h"
#include "rocksdb/filter_policy.h"
#include "rocksdb/gaussdb/all_versions_iterator.h"
#include "rocksdb/gaussdb/xlog_applyer.h"
#include "rocksdb/listener.h"
#include "rocksdb/memtablerep.h"
#include "rocksdb/metadata.h"
#include "rocksdb/perf_context.h"
#include "rocksdb/slice_transform.h"
#include "rocksdb/statistics.h"
#include "rocksdb/table.h"
#include "rocksdb/utilities/checkpoint.h"
#include "rocksdb/utilities/table_properties_collectors.h"
#include "rocksdb/utilities/transaction.h"
#include "rocksdb/utilities/transaction_db.h"
#include "test_util/kvpack_point_comparator.h"
#include "util/crc32c.h"
#include "utilities/transactions/gaussdb/lsn_csn_log.h"

namespace ROCKSDB_NAMESPACE {
namespace gaussdb_sim {
namespace fs = std::filesystem;
using Clock = std::chrono::steady_clock;
constexpr unsigned kIndex = 1, kDelta = 2, kCudesc = 3;
// Reserved virtual-column ID in the bytewise key model, not a PG codec constant.
constexpr unsigned kModelVirtualColumn = UINT32_MAX;
constexpr uint64_t kDatabase = 1, kRelation = 100, kIndexRelation = 101;
constexpr std::array<const char*, 4> kNames{
    {"default", "index", "delta", "cudesc"}};

void Require(bool condition, const std::string& message) {
  if (!condition) throw std::runtime_error(message);
}
void Check(const Status& s) { Require(s.ok(), s.ToString()); }
void Big(std::string* s, uint64_t n, unsigned bytes) {
  for (unsigned i = bytes; i; --i) s->push_back(char(n >> (8 * (i - 1))));
}
uint64_t Number(const char* p, unsigned bytes) {
  uint64_t n = 0;
  for (unsigned i = 0; i < bytes; ++i) n = (n << 8) | uint8_t(p[i]);
  return n;
}
std::string Meta(uint64_t relation) {
  std::string s;
  Big(&s, kDatabase, 4);
  Big(&s, relation, 4);
  return s;
}
double Seconds(Clock::time_point start) {
  return std::chrono::duration<double>(Clock::now() - start).count();
}

double CpuSeconds(const timeval& elapsed) {
  return elapsed.tv_sec + elapsed.tv_usec * 1e-6;
}

// Time coarse, non-overlapping foreground operation groups, not each row.
// Background flush/compaction CPU is not attributed by these wall clocks.
class TimedGroup {
 public:
  explicit TimedGroup(std::atomic<uint64_t>* total) : total_(total) {
    if (total_) start_ = Clock::now();
  }
  ~TimedGroup() {
    if (total_)
      total_->fetch_add(static_cast<uint64_t>(
          std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() -
                                                               start_)
              .count()));
  }

 private:
  std::atomic<uint64_t>* total_;
  Clock::time_point start_;
};

struct FileCloser {
  void operator()(FILE* file) const { std::fclose(file); }
};

struct Config {
  uint64_t rows = 1024, batch_rows = 0, cu_rows = 60000;
  uint64_t batches_per_txn = 0;
  uint64_t batches_per_route = 1;
  uint64_t write_yield_us = DBOptions().write_thread_max_yield_usec;
  uint64_t write_group_bytes = DBOptions().max_write_batch_group_size_bytes;
  unsigned threads = 1, buckets = 1, columns = 4;
  unsigned drain_workers = 1;
  size_t delta_bytes = 128, cudesc_bytes = 4096;
  bool ingest_only = false, full_ingest = false, native = false;
  bool local_wal = false, seed_index = false;
  bool bucket_local_cu = false;
  bool serial_memtable_writes = false;
  bool verify_delta_reclaim = false;
  // Explicit benchmark caches, shared across buckets for each CF. Zero keeps
  // the table factory's default cache behavior.
  std::array<size_t, 4> cache_bytes{};
  size_t shared_cache_bytes = 0;
  std::string root;
};
Config Parse(int argc, char** argv) {
  Config c;
  for (int i = 1; i < argc; ++i) {
    std::string a(argv[i]);
    if (a == "--ingest-only") {
      c.ingest_only = true;
      continue;
    }
    if (a == "--full-ingest") {
      c.full_ingest = true;
      continue;
    }
    if (a == "--native") {
      c.native = true;
      continue;
    }
    if (a == "--local-wal") {
      c.local_wal = true;
      continue;
    }
    if (a == "--seed-index") {
      c.seed_index = true;
      continue;
    }
    if (a == "--bucket-local-cu") {
      c.bucket_local_cu = true;
      continue;
    }
    if (a == "--serial-memtable-writes") {
      c.serial_memtable_writes = true;
      continue;
    }
    if (a == "--verify-delta-reclaim") {
      c.verify_delta_reclaim = true;
      continue;
    }
    if (a == "--help") {
      std::puts(
          "gaussdb_bulk_load_simulator [--rows=N] [--batch_rows=N] "
          "[--threads=N] [--buckets=N] [--cu_rows=N] [--columns=N] "
          "[--delta_bytes=N] [--cudesc_bytes=N] [--root=NEW_DIRECTORY] "
          "[--delta_cache_bytes=N] [--index_cache_bytes=N] "
          "[--cudesc_cache_bytes=N] [--shared_cache_bytes=N] "
          "[--full-ingest | --ingest-only] [--native] [--write_yield_us=N]\n"
          "--ingest-only and --full-ingest accept --local-wal for native "
          "durability and --batches_per_txn=N for bounded transactions.\n"
          "--ingest-only --local-wal --seed-index persists existing Index "
          "keys before timing the append.\n"
          "--bucket-local-cu routes whole batches round-robin before CU "
          "allocation in the two ingest measurement modes.\n"
          "--batches_per_route=N keeps N consecutive batches on the same "
          "bucket with --bucket-local-cu (default 1).\n"
          "--full-ingest --local-wal --drain_workers=N caps concurrent "
          "bucket drains (default 1).\n"
          "--full-ingest --local-wal --verify-delta-reclaim checks a held "
          "snapshot during compaction and physical removal after release.\n"
          "--serial-memtable-writes disables parallel apply for diagnosis.\n"
          "--write_group_bytes=N controls the RocksDB maximum write group size.\n"
          "--full-ingest measures all CUs: insert, scan/materialize, "
          "descriptors, "
          "Delta cleanup and durable drain; verifies all data and reopens.\n"
          "Default: all CF accelerations and Delta CU memtable ON.\n"
          "--native disables CF accelerations, using native SkipList Delta; "
          "index/filter metadata is cached.\n"
          "--shared_cache_bytes uses one HyperClock object across all CFs/buckets.\n"
          "Explicit CF *_cache_bytes options use HyperClock, shared per CF "
          "across buckets; omitted options retain table factory defaults.\n"
          "Default: 1024 rows, one worker/bucket, batch_rows=cu_rows=60000.\n"
          "The new output directory is preserved, including XLOG and logs.");
      std::exit(0);
    }
    const auto split = a.find('=');
    Require(split != std::string::npos, "expected --name=value: " + a);
    const auto key = a.substr(0, split), value = a.substr(split + 1);
    if (key == "--root") {
      c.root = value;
      continue;
    }
    Require(!value.empty() &&
                value.find_first_not_of("0123456789") == std::string::npos,
            "expected unsigned integer: " + a);
    const uint64_t n = std::stoull(value);
    if (key == "--write_yield_us") {
      c.write_yield_us = n;
      continue;
    }
    Require(n > 0, "option must be positive: " + a);
    if (key == "--rows")
      c.rows = n;
    else if (key == "--batch_rows")
      c.batch_rows = n;
    else if (key == "--batches_per_txn")
      c.batches_per_txn = n;
    else if (key == "--batches_per_route")
      c.batches_per_route = n;
    else if (key == "--write_group_bytes")
      c.write_group_bytes = n;
    else if (key == "--cu_rows")
      c.cu_rows = n;
    else if (key == "--threads") {
      Require(n <= 128, a);
      c.threads = unsigned(n);
    } else if (key == "--buckets") {
      Require(n <= 64, a);
      c.buckets = unsigned(n);
    } else if (key == "--drain_workers") {
      Require(n <= 64, a);
      c.drain_workers = unsigned(n);
    } else if (key == "--columns") {
      Require(n <= 1024, a);
      c.columns = unsigned(n);
    } else if (key == "--delta_bytes")
      c.delta_bytes = n;
    else if (key == "--cudesc_bytes")
      c.cudesc_bytes = n;
    else if (key == "--shared_cache_bytes")
      c.shared_cache_bytes = n;
    else if (key == "--delta_cache_bytes")
      c.cache_bytes[kDelta] = n;
    else if (key == "--index_cache_bytes")
      c.cache_bytes[kIndex] = n;
    else if (key == "--cudesc_cache_bytes")
      c.cache_bytes[kCudesc] = n;
    else
      throw std::runtime_error("unknown option: " + a);
  }
  Require(!c.shared_cache_bytes ||
              std::all_of(c.cache_bytes.begin(), c.cache_bytes.end(),
                          [](size_t bytes) { return bytes == 0; }),
          "shared and per-CF cache options are mutually exclusive");
  Require(c.rows <= (uint64_t{1} << 40) && c.cu_rows <= 60000,
          "rows must be <= 2^40 and cu_rows <= 60000");
  if (c.batch_rows == 0) c.batch_rows = c.cu_rows;
  Require(c.batch_rows <= c.cu_rows,
          "batch_rows must not exceed the modeled RelationGetMaxBatchRows "
          "(cu_rows)");
  Require(c.delta_bytes >= 32 && c.cudesc_bytes >= 32,
          "values must hold the 32-byte workload identity");
  Require(!(c.ingest_only && c.full_ingest),
          "ingest-only and full-ingest are mutually exclusive");
  Require(c.ingest_only || c.full_ingest ||
              (!c.local_wal && c.batches_per_txn == 0),
          "--local-wal and --batches_per_txn require an ingest measurement mode");
  Require(!c.seed_index || (c.ingest_only && c.local_wal),
          "--seed-index requires --ingest-only --local-wal");
  Require(!c.bucket_local_cu || c.ingest_only || c.full_ingest,
          "--bucket-local-cu requires an ingest measurement mode");
  Require(c.batches_per_route == 1 || c.bucket_local_cu,
          "--batches_per_route requires --bucket-local-cu");
  Require(c.drain_workers == 1 || (c.full_ingest && c.local_wal),
          "parallel --drain_workers requires --full-ingest --local-wal");
  Require(!c.verify_delta_reclaim || (c.full_ingest && c.local_wal),
          "--verify-delta-reclaim requires --full-ingest --local-wal");
  Require(!c.full_ingest || c.cudesc_bytes >= 40,
          "full-ingest descriptor model requires cudesc_bytes >= 40");
  return c;
}

// Local stand-in for XLogExternalInsertFromRocksDB/XLogFlush. Opaque engine
// records are never reconstructed from logical rows. LSN is the journal offset.
class Journal {
 public:
  struct SyncStats {
    uint64_t calls = 0;
    uint64_t nanoseconds = 0;
  };
  struct Record {
    uint64_t db, lsn;
    uint16_t bucket;
    LogDataType type;
    std::string bytes;
  };
  explicit Journal(const std::string& path) {
    file_ = std::fopen(path.c_str(), "wb");
    Require(file_ != nullptr, "cannot create XLOG journal");
    Require(std::fwrite("GSQLSIM1", 1, 8, file_) == 8, "write XLOG header");
  }
  ~Journal() {
    if (file_) std::fclose(file_);
  }
  IOStatus Append(XlogDBId db, uint16_t bucket, LogDataType type,
                  const char* data, size_t size, uint64_t* lsn, bool sync) {
    std::lock_guard<std::mutex> lock(mutex_);
    const auto offset = std::ftell(file_);
    if (offset < 0) return IOStatus::IOError("XLOG ftell");
    *lsn = uint64_t(offset);
    std::string record;
    Big(&record, db, 8);
    Big(&record, bucket, 2);
    Big(&record, uint8_t(type), 1);
    Big(&record, *lsn, 8);
    Big(&record, size, 8);
    record.append(data, size);
    Big(&record, crc32c::Value(record.data(), record.size()), 4);
    if (std::fwrite(record.data(), 1, record.size(), file_) != record.size())
      return IOStatus::IOError("XLOG append");
    ++records_;
    bytes_ += size;
    if (sync && !SyncLocked()) return IOStatus::IOError("XLOG sync");
    return IOStatus::OK();
  }
  void Sync() {
    std::lock_guard<std::mutex> lock(mutex_);
    Require(SyncLocked(), "XLogFlush");
  }
  SyncStats GetSyncStats() {
    std::lock_guard<std::mutex> lock(mutex_);
    return sync_stats_;
  }
  uint64_t EndLsn() {
    std::lock_guard<std::mutex> lock(mutex_);
    const auto end = std::ftell(file_);
    Require(end > 0, "XLOG end LSN");
    return uint64_t(end);
  }
  static void Read(const std::string& path,
                   const std::function<void(const Record&)>& apply) {
    std::ifstream in(path, std::ios::binary);
    std::array<char, 8> magic{};
    in.read(magic.data(), magic.size());
    Require(in.good() && std::memcmp(magic.data(), "GSQLSIM1", 8) == 0,
            "bad XLOG header");
    while (in.peek() != EOF) {
      const auto offset = in.tellg();
      std::string header(27, '\0');
      in.read(&header[0], header.size());
      Require(in.good(), "truncated XLOG record header");
      Record r{Number(header.data(), 8),
               Number(header.data() + 11, 8),
               uint16_t(Number(header.data() + 8, 2)),
               LogDataType(uint8_t(header[10])),
               {}};
      const auto size = Number(header.data() + 19, 8);
      Require(size <= (uint64_t{1} << 32) && r.lsn == uint64_t(offset),
              "invalid XLOG length/LSN");
      r.bytes.resize(size);
      in.read(&r.bytes[0], size);
      std::array<char, 4> checksum{};
      in.read(checksum.data(), checksum.size());
      Require(in.good(), "truncated XLOG record payload");
      auto crc = crc32c::Extend(crc32c::Value(header.data(), header.size()),
                                r.bytes.data(), size);
      Require(crc == Number(checksum.data(), 4), "XLOG checksum mismatch");
      apply(r);
    }
  }
  void Report() const {
    std::printf("xlog records=%llu payload_bytes=%llu\n",
                (unsigned long long)records_, (unsigned long long)bytes_);
  }

 private:
  bool SyncLocked() {
    const auto start = Clock::now();
    const bool ok = std::fflush(file_) == 0 && ::fsync(::fileno(file_)) == 0;
    ++sync_stats_.calls;
    sync_stats_.nanoseconds += static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() -
                                                           start)
            .count());
    return ok;
  }
  FILE* file_ = nullptr;
  std::mutex mutex_;
  SyncStats sync_stats_;
  uint64_t records_ = 0, bytes_ = 0;
};

struct Calls {
  std::atomic<uint64_t> get{0}, put{0}, del{0}, scan{0}, all_versions{0};
  std::atomic<uint64_t> write_batch_applies{0};
};
class Jobs : public EventListener {
 public:
  void OnFlushCompleted(DB*, const FlushJobInfo&) override { ++flushes; }
  void OnCompactionCompleted(DB*, const CompactionJobInfo&) override {
    ++compactions;
  }
  std::atomic<uint64_t> flushes{0}, compactions{0};
};

class Simulation;
class SqlTxn {
 public:
  explicit SqlTxn(Simulation* owner);
  ~SqlTxn();
  Transaction* Get(unsigned bucket);
  void FlushCommand();
  void Prepare();
  void Commit(const char* kind);
  void Rollback();
  void LeavePrepared();
  uint64_t xid, snapshot, xmin;

 private:
  Simulation* owner_;
  std::map<unsigned, std::unique_ptr<Transaction>> transactions_;
  bool finished_ = false;
};

class Simulation {
 public:
  explicit Simulation(Config c) : cfg(std::move(c)) {
    if (cfg.bucket_local_cu) PlanBucketCus();
    if (cfg.root.empty()) {
      char name[] = "/tmp/gaussdb-bulk-sim-XXXXXX";
      const char* root = ::mkdtemp(name);
      Require(root != nullptr, "mkdtemp failed");
      cfg.root = root;
    } else {
      Require(!fs::exists(cfg.root), "--root must name a new directory");
      fs::create_directories(cfg.root);
    }
    cfg.root = fs::absolute(cfg.root).string();
    std::printf("artifacts=%s\n", cfg.root.c_str());
    std::fflush(stdout);
    if (cfg.local_wal) {
      statistics = CreateDBStatistics();
    } else {
      journal.reset(new Journal(cfg.root + "/xlog.bin"));
    }
    trace.open(cfg.root + "/transactions.tsv");
    Require(trace.good(), "create transaction trace");
    trace << "xid\tkind\tsnapshot_csn\tcommit_csn\tbuckets\n";
    buckets.resize(cfg.buckets);
    jobs = std::make_shared<Jobs>();
    if (cfg.shared_cache_bytes) {
      // Match access ownership: a single object, reused by every CF/bucket.
      auto cache = HyperClockCacheOptions(cfg.shared_cache_bytes, 4096, 8)
                       .MakeSharedCache();
      cf_caches.fill(std::move(cache));
    }
    for (unsigned cf = 1; cf <= 3; ++cf) {
      if (cfg.cache_bytes[cf])
        cf_caches[cf] =
            HyperClockCacheOptions(cfg.cache_bytes[cf], 4096).MakeSharedCache();
    }
  }
  ~Simulation() { Close(); }
  struct Bucket {
    std::unique_ptr<TransactionDB> db;
    std::vector<ColumnFamilyHandle*> handles;
  };
  Config cfg;
  std::array<std::shared_ptr<Cache>, 4> cf_caches;
  std::vector<Bucket> buckets;
  std::array<Calls, 4> calls;
  std::array<std::atomic<uint64_t>, 4> cf_ns{};
  std::atomic<uint64_t> commit_ns{0}, cu_ns{0};
  std::atomic<uint64_t> index_probe_ns{0}, index_write_ns{0};
  std::atomic<uint64_t> index_write_wait_ns{0}, index_wal_ns{0};
  std::atomic<uint64_t> index_memtable_ns{0};
  std::atomic<uint64_t> ingest_transactions{0};
  std::vector<std::vector<double>> ingest_txn_ms;
  struct ColumnRef {
    uint64_t offset, bytes;
    uint32_t crc;
  };
  struct FullCu {
    uint64_t rows;
    std::vector<ColumnRef> columns;
  };
  std::vector<FullCu> full_cus;
  uint64_t full_scanned_rows = 0;

  std::shared_ptr<Jobs> jobs;
  std::shared_ptr<Statistics> statistics;
  std::unique_ptr<Journal> journal;
  // Existing reference-semantic KVPack model: no PostgreSQL/ICU dependency.
  // A numeric unique index uses metadata-first + bytewise-tail ordering.
  test::NativeKVPackComparator comparator;
  std::mutex state_mutex, commit_mutex;
  std::condition_variable state_changed;
  std::atomic<uint64_t> unique_waits{0};
  std::array<std::mutex, 256> primary_key_locks;
  std::map<uint64_t, uint64_t> xid_status;
  std::set<uint64_t> active;
  std::map<uint64_t, uint64_t> snapshot_xmins;
  uint64_t next_xid = 10000, published_csn = 100;
  std::ofstream trace;
  uint64_t committed_probe = 0, merged_rows = 0;
  bool tail_written = false;

  bool IsCommittedProbe(uint64_t row) const {
    return row == committed_probe || (tail_written && row == Probe(5));
  }

  uint64_t RowsPerCu() const {
    return (cfg.cu_rows / cfg.batch_rows) * cfg.batch_rows;
  }
  struct CuPosition {
    uint64_t id;
    uint64_t offset;
  };
  struct BucketCu {
    unsigned bucket;
    uint64_t rows;
    std::vector<uint64_t> batch_starts;
  };
  std::vector<CuPosition> batch_positions;
  std::vector<BucketCu> bucket_cus;

  unsigned BatchBucket(uint64_t batch) const {
    return unsigned((batch / cfg.batches_per_route) % cfg.buckets);
  }
  // Freeze physical positions in input order before timing. The caller's
  // bucket is known before reserving a whole batch, as in HtapInsertSpcMgr.
  // Serialized bytes are assumed to fit its independent byte limit.
  void PlanBucketCus() {
    std::vector<uint64_t> open_cu(cfg.buckets);
    for (uint64_t first = 0; first < cfg.rows; first += cfg.batch_rows) {
      const auto bucket = BatchBucket(batch_positions.size());
      auto& id = open_cu[bucket];
      const auto incoming = std::min(cfg.batch_rows, cfg.rows - first);
      if (!id || bucket_cus[id - 1].rows + incoming > cfg.cu_rows) {
        bucket_cus.push_back({bucket, 0, {}});
        id = bucket_cus.size();
      }
      auto& cu = bucket_cus[id - 1];
      batch_positions.push_back({id, cu.rows});
      cu.batch_starts.push_back(first);
      cu.rows += incoming;
    }
  }
  CuPosition Position(uint64_t row) const {
    if (cfg.bucket_local_cu && row < cfg.rows) {
      const auto& batch = batch_positions[row / cfg.batch_rows];
      return {batch.id, batch.offset + row % cfg.batch_rows};
    }
    const auto rows_per_cu = RowsPerCu();
    if (cfg.bucket_local_cu) {
      // The point-audit probes lie outside the frozen workload.
      const auto probe = row - cfg.rows;
      return {bucket_cus.size() + 1 + probe / rows_per_cu, probe % rows_per_cu};
    }
    const auto tail = cfg.rows % cfg.batch_rows;
    const auto tail_start = cfg.rows - tail;
    auto cu = row / rows_per_cu;
    if (tail && tail_start && row >= tail_start && row < cfg.rows &&
        tail_start % rows_per_cu == 0 && tail <= cfg.cu_rows - rows_per_cu) {
      --cu;
    }
    return {cu + 1, row - cu * rows_per_cu};
  }
  uint64_t Cu(uint64_t row) const { return Position(row).id; }
  uint64_t CuCount() const {
    return cfg.bucket_local_cu ? bucket_cus.size() : Cu(cfg.rows - 1);
  }
  uint64_t CuRow(uint64_t cu, uint64_t offset = 0) const {
    if (!cfg.bucket_local_cu) return (cu - 1) * RowsPerCu() + offset;
    if (cu <= bucket_cus.size()) {
      const auto& layout = bucket_cus[cu - 1];
      return layout.batch_starts.at(offset / cfg.batch_rows) +
             offset % cfg.batch_rows;
    }
    return cfg.rows + (cu - 1 - bucket_cus.size()) * RowsPerCu() + offset;
  }
  uint64_t RowsInCu(uint64_t cu) const {
    if (cfg.bucket_local_cu) return bucket_cus[cu - 1].rows;
    return cu == CuCount() ? cfg.rows - CuRow(cu) : RowsPerCu();
  }
  unsigned CuBucket(uint64_t cu) const {
    if (cfg.bucket_local_cu && cu <= bucket_cus.size()) {
      return bucket_cus[cu - 1].bucket;
    }
    return unsigned((cu - 1) % cfg.buckets);
  }
  unsigned Route(uint64_t row) const { return CuBucket(Cu(row)); }
  uint64_t IndexNumber(uint64_t row) const {
    if (!cfg.seed_index) return row;
    // One historic run precedes each run of append keys in the same bucket.
    return row + (row / cfg.batch_rows + 1) * cfg.batch_rows;
  }
  std::string PackedIndexKey(uint64_t number) const {
    return test::NativeKVPackComparator::Pack(
        (kDatabase << 32) | kIndexRelation, test::KVPackPointComparator::kAll,
        number);
  }
  std::string IndexKey(uint64_t row) const {
    return PackedIndexKey(IndexNumber(row));
  }
  std::string SeedIndexKey(uint64_t row) const {
    return PackedIndexKey(IndexNumber(row) - cfg.batch_rows);
  }
  std::string DeltaKey(uint64_t row) const {
    auto s = Meta(kRelation);
    const auto position = Position(row);
    Big(&s, position.id, 8);
    Big(&s, position.offset, 4);
    Big(&s, 1, 8);
    return s;
  }
  std::string CudescKey(uint64_t cu, unsigned col) const {
    // Model of dbid/relid/colid/cuid. Header-only GaussDB codec is unavailable;
    // acceleration consumes bytewise keys and does not depend on this codec.
    auto s = Meta(kRelation);
    Big(&s, col, 4);
    Big(&s, cu, 8);
    return s;
  }
  std::string Value(unsigned cf, uint64_t row, bool merged = false) const {
    std::string s;
    if (cf == kIndex) {
      const auto position = Position(row);
      Big(&s, position.id, 8);
      Big(&s, position.offset + 1, 2);
      return s;
    }
    s = cf == kDelta ? "delta-row" : (merged ? "cu-merged" : "cu-desc");
    Big(&s, cf == kDelta ? row : Cu(row), 8);
    const auto size = cf == kDelta ? cfg.delta_bytes : cfg.cudesc_bytes;
    s.resize(size, char('a' + (row % 23)));
    return s;
  }
  DBOptions Options(unsigned bucket) {
    DBOptions o;
    o.write_thread_max_yield_usec = cfg.write_yield_us;
    o.max_write_batch_group_size_bytes = cfg.write_group_bytes;
    o.allow_concurrent_memtable_write = !cfg.serial_memtable_writes;
    o.enable_sst_tiering = true;
    o.enable_index_cf_acceleration = !cfg.native;
    o.enable_delta_cf_acceleration = !cfg.native;
    o.delta_cf_use_cu_memtable = !cfg.native;
    o.enable_cudesc_cf_acceleration = !cfg.native;
    if (cfg.native) {
      o.index_cf_cache_index_and_filter_blocks = true;
      o.delta_cf_cache_index_and_filter_blocks = true;
      o.cudesc_cf_cache_index_and_filter_blocks = true;
    }
    o.create_if_missing = o.create_missing_column_families = true;
    o.allow_2pc = true;
    // The redo-tail test intentionally relies on XLOG, not a close-time SST.
    o.avoid_flush_during_shutdown = true;
    o.two_write_queues = false;
    o.avoid_unnecessary_blocking_io = true;
    o.txndb_keep_min_log_policy = TxnDBKeepMinLogPolicy::kDoNotKeepLog;
    if (cfg.local_wal) {
      o.statistics = statistics;
    } else {
      o.write_wal_to_xlog = o.write_manifest_to_xlog = true;
      o.xlog_db_id = 1000 + bucket;
      o.xlog_bucket_id = uint16_t(bucket);
      o.write_to_xlog_func = [this](XlogDBId db, uint16_t b, LogDataType t,
                                    const char* p, size_t n, uint64_t* lsn,
                                    bool sync) {
        return journal->Append(db, b, t, p, n, lsn, sync);
      };
    }
    o.listeners.push_back(jobs);
    return o;
  }
  TransactionDBOptions TxnOptions() {
    TransactionDBOptions o;
    o.write_policy = GAUSSDB;
    o.default_write_batch_flush_threshold = 0;
    o.get_oldest_xid_callback = [this] {
      std::lock_guard<std::mutex> lock(state_mutex);
      uint64_t oldest = active.empty() ? next_xid : *active.begin();
      for (const auto& entry : snapshot_xmins)
        oldest = std::min(oldest, entry.second);
      return oldest;
    };
    o.get_dws_csn_callback = [this](uint64_t xid) {
      std::lock_guard<std::mutex> lock(state_mutex);
      auto it = xid_status.find(xid);
      return it == xid_status.end() ? uint64_t(COMMITSEQNO_INPROGRESS)
                                    : it->second;
    };
    o.interrupt_callback = [] { return false; };
    o.dws_sync_xid_callback = [](uint64_t) { return false; };
    o.transaction_sync_timeout_callback = [](uint64_t, SequenceNumber) {};
    o.rollback_deletion_type_callback = [](TransactionDB*, ColumnFamilyHandle*,
                                           const Slice&) { return false; };
    return o;
  }
  void Open(const std::string& side, bool recovering = false) {
    for (unsigned b = 0; b < cfg.buckets; ++b) {
      const auto path = cfg.root + "/" + side + "/db-" + std::to_string(b);
      fs::create_directories(path);
      auto options = Options(b);
      options.avoid_manifest_update_during_recovery = recovering;
      std::vector<ColumnFamilyDescriptor> desc;
      for (unsigned cf = 0; cf < kNames.size(); ++cf) {
        ColumnFamilyOptions o;
        const std::array<uint64_t, 4> local_budgets{
            0, kDefaultIndexSstLocalStorageBudget,
            kDefaultDeltaSstLocalStorageBudget,
            kDefaultCudescSstLocalStorageBudget};
        o.sst_local_storage_budget = local_budgets[cf];
        o.write_buffer_size = cf == kDelta ? 256U << 20 : 64U << 20;
        o.max_write_buffer_number = 2;
        o.min_write_buffer_number_to_merge = 1;
        o.max_write_buffer_size_to_maintain =
            cf == kDelta ? (size_t{512} << 20) : (size_t{128} << 20);
        o.target_file_size_base = 64U << 20;
        o.max_bytes_for_level_base = 512U << 20;
        o.max_compaction_bytes = size_t{1600} << 20;
        o.max_bytes_for_level_multiplier = cf == kDelta ? 2.0 : 10.0;
        o.num_levels = 5;
        o.arena_block_size = 1U << 20;
        o.level_compaction_dynamic_level_bytes = true;
        o.compaction_style = kCompactionStyleLevel;
        o.check_flush_compaction_key_order = true;
        o.compression = kLZ4HCCompression;
        o.compression_per_level.assign(5, kLZ4HCCompression);
        o.bottommost_compression = kLZ4HCCompression;
        o.disable_auto_compactions =
            cf == 0 || cf == kCudesc || recovering;
        BlockBasedTableOptions table;
        if (cf_caches[cf]) table.block_cache = cf_caches[cf];
        table.block_size = 4096;
        table.format_version = 5;
        table.checksum = kXXH3;
        table.filter_policy.reset(NewBloomFilterPolicy(10));
        // access/rocksdb/dbmgr/kv_conf_types.cpp defaults this to false for
        // index, delta, and cudesc; index's Noop prefix extractor still emits
        // full-key prefix filters.
        table.whole_key_filtering = false;
        table.cache_index_and_filter_blocks = cfg.native;
        table.data_block_index_type = BlockBasedTableOptions::kDataBlockBinarySearch;
        if (cf == kIndex) {
          o.level0_slowdown_writes_trigger = 20;
          o.level0_stop_writes_trigger = 36;
        } else if (cf == kDelta) {
          o.level0_slowdown_writes_trigger = 50;
          o.level0_stop_writes_trigger = 100;
        } else {
          o.level0_slowdown_writes_trigger = 20;
          o.level0_stop_writes_trigger = 36;
        }
        if (cf == kIndex) {
          o.comparator = &comparator;
          o.prefix_extractor.reset(NewNoopTransform());
          o.memtable_whole_key_filtering = true;
          o.memtable_prefix_bloom_size_ratio = 0.02;
          table.data_block_index_type =
              BlockBasedTableOptions::kDataBlockBinaryAndHash;
          table.data_block_hash_table_util_ratio = 0.75;
        }
        if (cf == kDelta) {
          o.prefix_extractor.reset(NewCappedPrefixTransform(16));
          o.memtable_prefix_bloom_size_ratio = 0.02;
          o.table_properties_collector_factories.push_back(
              NewCompactOnDeletionCollectorFactory(100000, 50000, 0.5));
        }
        o.table_factory.reset(NewBlockBasedTableFactory(table));
        if (cf) {
          fs::create_directories(path + "/" + kNames[cf]);
          o.cf_paths = {{path + "/" + kNames[cf], 0}};
        }
        desc.emplace_back(kNames[cf], o);
      }
      TransactionDB* raw = nullptr;
      Check(TransactionDB::Open(options, TxnOptions(), path, desc,
                                &buckets[b].handles, &raw));
      buckets[b].db.reset(raw);
      // Preserve referenced SSTs until the independent XLOG replay has copied
      // the local stand-in for GaussDB shared SST storage.
      if (!cfg.full_ingest && !cfg.local_wal) Check(raw->DisableFileDeletions());
      for (unsigned cf = 1; cf <= 3; ++cf) {
        const auto actual = raw->GetOptions(buckets[b].handles[cf]);
        const auto* table =
            actual.table_factory->GetOptions<BlockBasedTableOptions>();
        Require(table && table->filter_policy, "Bloom filter missing");
        const bool cudesc_bloom = cf == kCudesc &&
                                  options.enable_cudesc_cf_acceleration &&
                                  options.enable_cudesc_cf_bloom_filter;
        Require(table->whole_key_filtering == cudesc_bloom,
                "table whole-key filtering does not match effective CF options");
        Require(actual.comparator ==
                    (cf == kIndex ? &comparator : BytewiseComparator()),
                "comparator mismatch");
        Require(table->enable_point_block_index == !cfg.native,
                std::string("CF point acceleration mismatch: ") +
                    kNames[cf]);
        Require(table->cache_index_and_filter_blocks == cfg.native,
                std::string("CF metadata placement mismatch: ") +
                    kNames[cf]);
        if (cf == kDelta)
          Require(std::string(actual.memtable_factory->Name()) ==
                      (cfg.native ? "SkipListFactory" : "DeltaCuMemTableFactory"),
                  "Delta memtable selection mismatch");
        const auto expected_cache =
            cfg.shared_cache_bytes ? cfg.shared_cache_bytes :
            (cfg.cache_bytes[cf] ? cfg.cache_bytes[cf] : size_t{8} << 20);
        Require(table->block_cache &&
                    table->block_cache->GetCapacity() == expected_cache,
                "CF block cache capacity mismatch");
        Require(std::string(table->block_cache->Name()) ==
                    (cf_caches[cf] ? "HyperClockCache" : "LRUCache"),
                "CF block cache type mismatch");
        if (cf_caches[cf])
          Require(table->block_cache == cf_caches[cf],
                  "shared benchmark cache object was replaced");
        Require(actual.write_buffer_size ==
                    (cf == kDelta ? (size_t{256} << 20) : (size_t{64} << 20)),
                "CF write buffer does not match GaussDB OPTIONS");
        Require(actual.target_file_size_base == (size_t{64} << 20),
                "CF target file size does not match GaussDB OPTIONS");
        Require(actual.compression == kLZ4HCCompression &&
                    actual.compression_opts.level ==
                        CompressionOptions::kDefaultCompressionLevel &&
                    actual.compression_per_level ==
                        std::vector<CompressionType>(5, kLZ4HCCompression) &&
                    actual.bottommost_compression == kLZ4HCCompression,
                std::string("CF compression does not match access config: ") +
                    kNames[cf]);
        std::printf(
            "open side=%s bucket=%u cf=%s comparator=%s memtable=%s "
            "point_index=%d cache_bytes=%zu cache_type=%s metadata_cached=%d "
            "write_buffer=%zu target_file=%zu max_write_buffers=%d "
            "min_buffers_to_merge=%d local_lifecycle=%d\n",
            side.c_str(), b, kNames[cf], actual.comparator->Name(),
            actual.memtable_factory->Name(),
            int(table->enable_point_block_index),
            table->block_cache->GetCapacity(),
            table->block_cache->Name(),
            int(table->cache_index_and_filter_blocks), actual.write_buffer_size,
            actual.target_file_size_base, actual.max_write_buffer_number,
            actual.min_write_buffer_number_to_merge,
            int(actual.enable_delta_local_lifecycle));
      }
    }
  }
  void Close() {
    for (auto& b : buckets) {
      for (auto* handle : b.handles) delete handle;
      b.handles.clear();
      b.db.reset();
    }
  }
  ReadOptions Read(const SqlTxn& transaction, unsigned cf) {
    ReadOptions r;
    r.snapshot_csn = transaction.snapshot;
    r.xmin = transaction.xmin;
    r.disk_cache_priority =
        cf == kDelta
            ? Env::DISK_CACHE_QUICKEVICT
            : (cf == kCudesc ? Env::DISK_CACHE_HIGH : Env::DISK_CACHE_LOW);
    return r;
  }
  Status Get(SqlTxn& t, unsigned cf, uint64_t row, const std::string& key,
             std::string* value) {
    ++calls[cf].get;
    return t.Get(Route(row))
        ->Get(Read(t, cf), buckets[Route(row)].handles[cf], key,
              value);
  }
  void Put(SqlTxn& t, unsigned cf, uint64_t row, const std::string& key,
           const std::string& value, Calls* worker_calls = nullptr) {
    ++(worker_calls ? *worker_calls : calls[cf]).put;
    const auto bucket = Route(row);
    Check(t.Get(bucket)->PutUnlock(buckets[bucket].handles[cf], key, value));
  }
  bool PutIfUnique(SqlTxn& tx, uint64_t row, bool insert, unsigned cf = kIndex,
                   unsigned col = 0, bool merged = false,
                   const std::string* descriptor = nullptr,
                   bool sample_index = false, Calls* worker_calls = nullptr) {
    // KVHandle::TxnPutIfUnique, used by clsminsert(UNIQUE_CHECK_YES), is
    // distinct from the auxiliary TxnGetForUpdate -> Get path.
    const auto lower = cf == kIndex ? IndexKey(row) : CudescKey(Cu(row), col);
    const auto upper = cf == kIndex ? PackedIndexKey(IndexNumber(row) + 1)
                                    : CudescKey(Cu(row) + 1, col);
    const Slice lo(lower), hi(upper);
    const auto b = Route(row);
    auto* participant = tx.Get(b);
    auto& call_counts = worker_calls ? *worker_calls : calls[cf];
    for (;;) {
      std::unique_lock<std::mutex> pk_lock(
          primary_key_locks[crc32c::Value(lower.data(), lower.size()) %
                            primary_key_locks.size()]);
      ReadOptions r;
      r.xmin = Read(tx, cf).xmin;
      r.iterate_lower_bound = &lo;
      r.iterate_upper_bound = &hi;
      r.prefix_same_as_start = true;
      r.auto_prefix_mode = true;
      uint64_t wait_xid = 0;
      bool conflict = false;
      {
        TimedGroup timer(sample_index ? &index_probe_ns : nullptr);
        ++call_counts.all_versions;
        std::unique_ptr<AllVersionsIterator> it(
            buckets[b].db->GetAllVersionsForDelta(r, buckets[b].handles[cf]));
        Require(it != nullptr, "unique all-version iterator missing");
        participant->RegisterAllversionIterator(it.get());
        it->SeekToFirst();
        if (it->Valid()) {
          const auto e = it->Entry();
          Require(!e.value.empty(),
                  "unexpected deleted-TID representation in numeric-index workload");
          if (e.xmin_type == SequenceType::XID && e.xmin != tx.xid)
            wait_xid = e.xmin;
          else if (e.xmax_type == SequenceType::XID) {
            if (e.xmax != tx.xid) wait_xid = e.xmax;
          } else if (e.xmax_type == SequenceType::UNKNOWN)
            conflict = true;
        }
        Check(it->status());
      }
      if (wait_xid) {
        pk_lock.unlock();
        std::unique_lock<std::mutex> state_lock(state_mutex);
        ++unique_waits;
        state_changed.notify_all();
        Require(state_changed.wait_for(state_lock, std::chrono::seconds(30),
                                       [&] {
                                         auto found = xid_status.find(wait_xid);
                                         return found != xid_status.end() &&
                                                found->second !=
                                                    COMMITSEQNO_INPROGRESS;
                                       }),
                "unique-key transaction wait timed out");
        continue;
      }
      if (!conflict && insert) {
        TimedGroup timer(sample_index ? &index_write_ns : nullptr);
        Put(tx, cf, row, lower,
            descriptor ? *descriptor : Value(cf, row, merged), &call_counts);
        // TxnPutIfUnique passes needFlush=true to KVStore::TxnPut.
        if (sample_index) {
          const auto previous_level = GetPerfLevel();
          SetPerfLevel(kEnableTimeExceptForMutex);
          auto* perf = get_perf_context();
          perf->Reset();
          const auto status = participant->FlushWriteBufferToDB();
          SetPerfLevel(previous_level);
          Check(status);
          index_write_wait_ns.fetch_add(perf->write_thread_wait_nanos,
                                        std::memory_order_relaxed);
          index_wal_ns.fetch_add(perf->write_wal_time, std::memory_order_relaxed);
          index_memtable_ns.fetch_add(perf->write_memtable_time,
                                      std::memory_order_relaxed);
        } else {
          Check(participant->FlushWriteBufferToDB());
        }
        ++call_counts.write_batch_applies;
      }
      return !conflict;
    }
  }
  void Insert(SqlTxn& tx, uint64_t row, bool descriptor) {
    Put(tx, kDelta, row, DeltaKey(row), Value(kDelta, row));
    // Scalar InsertOprToHstoreOpt4LSM uses TxnPut's default needFlush=true.
    Check(tx.Get(Route(row))->FlushWriteBufferToDB());
    Require(PutIfUnique(tx, row, true), "unexpected unique conflict");
    if (descriptor)
      for (unsigned col = 1; col <= cfg.columns; ++col)
        Require(PutIfUnique(tx, row, true, kCudesc, col),
                "unexpected cudesc unique conflict");
  }
  void SeedIndex() {
    for (uint64_t first = 0; first < cfg.rows; first += cfg.batch_rows) {
      SqlTxn txn(this);
      const auto bucket = Route(first);
      auto* participant = txn.Get(bucket);
      const auto end = std::min(first + cfg.batch_rows, cfg.rows);
      for (auto row = first; row < end; ++row) {
        Check(participant->PutUnlock(buckets[bucket].handles[kIndex],
                                     SeedIndexKey(row), Value(kIndex, row)));
      }
      Check(participant->FlushWriteBufferToDB());
      txn.Commit("seed-index");
    }
    uint64_t bytes = 0;
    for (auto& bucket : buckets) {
      FlushOptions flush;
      flush.wait = true;
      Check(bucket.db->Flush(flush, bucket.handles[kIndex]));
      uint64_t bucket_bytes = 0;
      Require(bucket.db->GetIntProperty(bucket.handles[kIndex],
                                        "rocksdb.total-sst-files-size",
                                        &bucket_bytes),
              "seed Index SST size unavailable");
      bytes += bucket_bytes;
    }
    Require(bytes > 0, "seed Index must be present in SST");
    std::printf("phase=seed_index rows=%llu sst_bytes=%llu PASS\n",
                (unsigned long long)cfg.rows, (unsigned long long)bytes);
  }
  double Ingest() {
    const auto start = Clock::now();
    std::atomic<uint64_t> next{0};
    std::mutex failure_mutex;
    std::exception_ptr failure;
    std::atomic<bool> failed{false};
    std::atomic<uint64_t> staged_rows{0};
    std::vector<std::thread> workers;
    if (cfg.ingest_only || cfg.full_ingest) ingest_txn_ms.resize(cfg.threads);
    for (unsigned w = 0; w < cfg.threads; ++w)
      workers.emplace_back([&, w] {
        try {
          Calls delta_calls, index_calls;
          std::unique_ptr<SqlTxn> tx;
          Clock::time_point txn_start;
          uint64_t txn_batches = 0;
          const auto commit = [&] {
            tx->FlushCommand();
            tx->Commit("bulk-insert-worker");
            if (!ingest_txn_ms.empty())
              ingest_txn_ms[w].push_back(Seconds(txn_start) * 1000);
            ++ingest_transactions;
            tx.reset();
            txn_batches = 0;
          };
          while (!failed) {
            const auto batch = next.fetch_add(1);
            const auto first = batch * cfg.batch_rows;
            if (first >= cfg.rows) break;
            if (!tx) {
              txn_start = Clock::now();
              tx.reset(new SqlTxn(this));
            }
            const auto end = std::min(first + cfg.batch_rows, cfg.rows);
            Require(Cu(first) == Cu(end - 1), "bulk batch split across CUs");
            {
              TimedGroup timer(cfg.full_ingest ? &cf_ns[kDelta] : nullptr);
              for (auto row = first; row < end; ++row) {
                Put(*tx, kDelta, row, DeltaKey(row), Value(kDelta, row),
                    &delta_calls);
              }
              // InsertMultiOprToHstoreOpt4LSM sets needFlush only on the last
              // row. This applies the write batch; it does not create an SST.
              Check(tx->Get(Route(first))->FlushWriteBufferToDB());
              ++delta_calls.write_batch_applies;
            }
            {
              TimedGroup timer(cfg.full_ingest ? &cf_ns[kIndex] : nullptr);
              // CLSM MarkMaxCuidIfNeed returns without writing cudesc. Column
              // descriptors are produced by column materialization/merge, not
              // by this Delta insertion loop.
              for (auto row = first; row < end; ++row) {
                const bool sample = cfg.ingest_only && row % 64 == 0;
                Require(PutIfUnique(*tx, row, true, kIndex, 0, false,
                                    nullptr, sample, &index_calls),
                        "unexpected unique conflict during batch insert");
              }
            }
            const auto before = staged_rows.fetch_add(end - first);
            const auto after = before + end - first;
            if (before / 1000000 != after / 1000000)
              std::printf("progress=ingest rows_staged=%llu seconds=%.6f\n",
                          (unsigned long long)after, Seconds(start));
            if (cfg.batches_per_txn && ++txn_batches == cfg.batches_per_txn)
              commit();
          }
          if (tx && !failed) commit();
          calls[kDelta].put += delta_calls.put.load();
          calls[kDelta].write_batch_applies += delta_calls.write_batch_applies.load();
          calls[kIndex].put += index_calls.put.load();
          calls[kIndex].all_versions += index_calls.all_versions.load();
          calls[kIndex].write_batch_applies += index_calls.write_batch_applies.load();
        } catch (...) {
          std::lock_guard<std::mutex> lock(failure_mutex);
          if (!failure) failure = std::current_exception();
          failed = true;
        }
      });
    for (auto& w : workers) w.join();
    if (failure) std::rethrow_exception(failure);
    const auto batches = (cfg.rows + cfg.batch_rows - 1) / cfg.batch_rows;
    Require(calls[kDelta].put == cfg.rows &&
                calls[kIndex].put == cfg.rows &&
                calls[kIndex].all_versions == cfg.rows &&
                calls[kIndex].write_batch_applies == cfg.rows &&
                calls[kDelta].write_batch_applies == batches &&
                calls[kCudesc].put == 0 && calls[kCudesc].all_versions == 0,
            "access bulk-insert call contract mismatch");
    const auto cus = CuCount();
    std::printf(
        "phase=ingest_call_contract delta_puts=%llu delta_batch_applies=%llu "
        "index_puts=%llu index_unique_checks=%llu index_applies=%llu "
        "cudesc_puts=0 rows_per_cu=%llu cu_count=%llu last_cu_rows=%llu PASS\n",
        (unsigned long long)cfg.rows, (unsigned long long)batches,
        (unsigned long long)cfg.rows, (unsigned long long)cfg.rows,
        (unsigned long long)calls[kIndex].write_batch_applies.load(),
        (unsigned long long)RowsPerCu(),
        (unsigned long long)cus, (unsigned long long)RowsInCu(cus));
    const auto elapsed = Seconds(start);
    std::printf("phase=bulk_insert rows=%llu seconds=%.6f\n",
                (unsigned long long)cfg.rows, elapsed);
    return elapsed;
  }
  double IngestP99Ms() const {
    std::vector<double> latencies;
    for (const auto& samples : ingest_txn_ms)
      latencies.insert(latencies.end(), samples.begin(), samples.end());
    std::sort(latencies.begin(), latencies.end());
    Require(!latencies.empty() && latencies.size() == ingest_transactions.load(),
            "ingest transaction count mismatch");
    return latencies[(latencies.size() - 1) * 99 / 100];
  }
  uint64_t Probe(unsigned n) const {
    return ((cfg.rows + RowsPerCu() - 1) / RowsPerCu() + 10 + n) * RowsPerCu();
  }
  void ProbeTransactions() {
    // PG retains every command snapshot's captured xmin after an older
    // transaction ends. A moving active-XID-only floor races constructed
    // ReadOptions and produces a spurious SnapshotTooOld under autocommit.
    {
      SqlTxn older(this);
      SqlTxn pinned(this);
      auto options = Read(pinned, kIndex);
      Require(options.xmin == older.xid, "command xmin did not capture oldest XID");
      older.Rollback();
      std::string value;
      const auto bucket = Route(0);
      Check(pinned.Get(bucket)->Get(options, buckets[bucket].handles[kIndex],
                                    IndexKey(0), &value));
      Require(value == Value(kIndex, 0), "captured xmin read mismatch");
      pinned.Rollback();
    }
    // Statement snapshot: own flushed writes visible after SetSnapshot;
    // another SQL transaction cannot see them before global commit.
    {
      SqlTxn writer(this);
      Insert(writer, Probe(0), true);
      writer.FlushCommand();
      SqlTxn reader(this);
      std::string value;
      for (unsigned cf : {kIndex, kDelta, kCudesc}) {
        const auto key = cf == kIndex
                             ? IndexKey(Probe(0))
                             : (cf == kDelta ? DeltaKey(Probe(0))
                                             : CudescKey(Cu(Probe(0)), 1));
        Check(Get(writer, cf, Probe(0), key, &value));
        Require(value == Value(cf, Probe(0)), "own flushed write missing");
        Require(Get(reader, cf, Probe(0), key, &value).IsNotFound(),
                "uncommitted row visible");
      }
      reader.Rollback();
      writer.Rollback();
    }
    {
      SqlTxn tx(this);
      auto* participant = tx.Get(Route(Probe(1)));
      participant->SetSavePoint();
      Insert(tx, Probe(1), true);
      tx.FlushCommand();
      Check(participant->RollbackToSavePoint());
      tx.Commit("savepoint-rollback");
    }
    {
      SqlTxn tx(this);
      Insert(tx, Probe(2), true);
      Put(tx, kDelta, Probe(2), DeltaKey(Probe(2)), "intermediate");
      Put(tx, kDelta, Probe(2), DeltaKey(Probe(2)), Value(kDelta, Probe(2)));
      tx.FlushCommand();
      tx.Prepare();
      tx.Rollback();
    }
    {
      SqlTxn tx(this);
      std::string value;
      Require(!PutIfUnique(tx, 0, false), "existing unique key accepted");
      Check(Get(tx, kIndex, 0, IndexKey(0), &value));
      Require(value == Value(kIndex, 0), "unique conflict returned wrong TID");
      tx.Rollback();
    }
    std::puts(
        "phase=transaction_probes PASS "
        "isolation,duplicate-key,savepoint,prepared-abort,unique-conflict");
  }
  void MergeOneCu() {
    // HTAP merge publishes CU descriptors and deletes exact consumed Delta
    // keys in one GaussDB transaction. Index TIDs still address the same CU.
    SqlTxn tx(this);
    merged_rows = Cu(cfg.rows - 1) == 1 ? cfg.rows : RowsPerCu();
    for (unsigned col = 1; col <= cfg.columns; ++col) {
      Require(PutIfUnique(tx, 0, true, kCudesc, col, true),
              "new merge descriptor already exists");
    }
    for (uint64_t row = 0; row < merged_rows; ++row) {
      ++calls[kDelta].del;
      Check(tx.Get(Route(row))
                ->Delete(buckets[Route(row)].handles[kDelta], DeltaKey(row)));
    }
    tx.FlushCommand();
    tx.Commit("merge-first-cu");
  }
  void Drain(bool compact) {
    const auto start = Clock::now();
    for (auto& b : buckets) {
      for (unsigned cf = 1; cf <= 3; ++cf) {
        Check(b.db->Flush(FlushOptions(), b.handles[cf]));
        if (compact)
          Check(b.db->CompactRange(CompactRangeOptions(), b.handles[cf],
                                   nullptr, nullptr));
      }
    }
    journal->Sync();
    std::printf("phase=%s seconds=%.6f flush_jobs=%llu compaction_jobs=%llu\n",
                compact ? "flush_compaction" : "flush", Seconds(start),
                (unsigned long long)jobs->flushes.load(),
                (unsigned long long)jobs->compactions.load());
  }
  std::string FullDescriptor(uint64_t cu, unsigned col) const;
  void MergeAllCus();
  void DrainFull();
  void VerifyFull(const char* phase);
  void AccessCapabilities();
  void SecondaryCapabilities();
  void Verify(const char* phase);
  void PreparedRestart();
  void Replay();
};

SqlTxn::SqlTxn(Simulation* owner) : owner_(owner) {
  std::lock_guard<std::mutex> lock(owner_->state_mutex);
  xid = owner_->next_xid++;
  snapshot = owner_->published_csn + 1;
  xmin = owner_->active.empty() ? xid : *owner_->active.begin();
  owner_->active.insert(xid);
  owner_->snapshot_xmins.emplace(xid, xmin);
  owner_->xid_status[xid] = COMMITSEQNO_INPROGRESS;
}
SqlTxn::~SqlTxn() {
  if (!finished_) {
    for (auto& entry : transactions_)
      entry.second->Rollback().PermitUncheckedError();
    std::lock_guard<std::mutex> lock(owner_->state_mutex);
    owner_->active.erase(xid);
    owner_->snapshot_xmins.erase(xid);
    owner_->xid_status[xid] = COMMITSEQNO_ABORTED;
    owner_->state_changed.notify_all();
  }
}
Transaction* SqlTxn::Get(unsigned bucket) {
  auto& t = transactions_[bucket];
  if (!t) {
    WriteOptions w;
    w.protection_bytes_per_key = 8;
    TransactionOptions o;
    o.deadlock_detect = true;
    t.reset(owner_->buckets[bucket].db->BeginTransaction(w, o));
    Require(t != nullptr, "BeginTransaction failed");
    t->SetSnapshot();
    t->DisableIndexing();
    Check(t->SetName(std::to_string(xid)));
  }
  return t.get();
}
void SqlTxn::FlushCommand() {
  for (auto& entry : transactions_) {
    Check(entry.second->FlushWriteBufferToDB());
    entry.second->SetSnapshot();
  }
}
void SqlTxn::Prepare() {
  for (auto& entry : transactions_)
    if (entry.second->GetState() != Transaction::PREPARED)
      Check(entry.second->Prepare());
}
void SqlTxn::Commit(const char* kind) {
  TimedGroup timer(owner_->cfg.full_ingest ? &owner_->commit_ns : nullptr);
  Prepare();
  // Global CSN assignment/publication stands in for GaussDB transaction
  // manager. All bucket participants prepare before any participant commits.
  std::lock_guard<std::mutex> commit_lock(owner_->commit_mutex);
  uint64_t csn;
  {
    std::lock_guard<std::mutex> lock(owner_->state_mutex);
    csn = owner_->published_csn + 1;
  }
  for (auto& entry : transactions_) Check(entry.second->CommitWithCsn(csn));
  if (owner_->cfg.local_wal) {
    for (const auto& entry : transactions_)
      Check(owner_->buckets[entry.first].db->FlushWAL(true));
  } else {
    owner_->journal->Sync();
  }
  {
    std::lock_guard<std::mutex> lock(owner_->state_mutex);
    owner_->published_csn = csn;
    owner_->xid_status[xid] = csn;
    owner_->active.erase(xid);
    owner_->snapshot_xmins.erase(xid);
    owner_->state_changed.notify_all();
    owner_->trace << xid << '\t' << kind << '\t' << snapshot << '\t' << csn
                  << '\t' << transactions_.size() << '\n';
  }
  transactions_.clear();
  finished_ = true;
}
void SqlTxn::Rollback() {
  for (auto& entry : transactions_) Check(entry.second->Rollback());
  transactions_.clear();
  std::lock_guard<std::mutex> lock(owner_->state_mutex);
  owner_->active.erase(xid);
  owner_->snapshot_xmins.erase(xid);
  owner_->xid_status[xid] = COMMITSEQNO_ABORTED;
  finished_ = true;
  owner_->state_changed.notify_all();
}
void SqlTxn::LeavePrepared() {
  Prepare();
  owner_->journal->Sync();
  transactions_.clear();
  finished_ = true;
  // Deliberately retain XID as in progress until restart resolves its outcome.
}

// Exercise access-layer entry points outside the INSERT loop as well. Scratch
// rows occupy their own CU and are removed before the independent row oracle.
void Simulation::AccessCapabilities() {
  const auto row = Probe(6);
  const auto b = Route(row);
  auto& bucket = buckets[b];
  auto key = [&](unsigned cf) {
    return cf == kIndex
               ? IndexKey(row)
               : (cf == kDelta ? DeltaKey(row) : CudescKey(Cu(row), 1));
  };
  auto upper = [&](unsigned cf) {
    return cf == kIndex
               ? IndexKey(row + 1)
               : (cf == kDelta ? DeltaKey(row + 1) : CudescKey(Cu(row) + 1, 1));
  };
  // Exercise both outcomes of the access-layer uniqueness wait/recheck loop.
  for (bool commit : {false, true}) {
    SqlTxn writer(this);
    for (unsigned cf : {kIndex, kDelta, kCudesc})
      Put(writer, cf, row, key(cf), Value(cf, row));
    writer.FlushCommand();
    const auto before = unique_waits.load();
    std::exception_ptr failure;
    std::thread waiter([&] {
      try {
        SqlTxn reader(this);
        Require(PutIfUnique(reader, row, false) == !commit,
                "unique waiter did not recheck writer outcome");
        reader.Rollback();
      } catch (...) {
        failure = std::current_exception();
      }
    });
    bool waited;
    {
      std::unique_lock<std::mutex> lock(state_mutex);
      waited = state_changed.wait_for(lock, std::chrono::seconds(10), [&] {
        return unique_waits.load() > before;
      });
    }
    if (commit && waited)
      writer.Commit("unique-wait-commit");
    else
      writer.Rollback();
    waiter.join();
    if (failure) std::rethrow_exception(failure);
    Require(waited, "unique waiter never reached XID wait");
  }
  {
    SqlTxn tx(this);
    auto* t = tx.Get(b);
    Check(t->SetCsnForValidation(tx.snapshot));
    t->SetSavePoint();
    for (unsigned cf : {kIndex, kDelta, kCudesc})
      Put(tx, cf, row, key(cf), Value(cf, row));
    tx.FlushCommand();
    Check(t->PopSavePoint());  // RELEASE SAVEPOINT, distinct from rollback.
    TransactionOptions options;
    options.deadlock_detect = true;
    std::unique_ptr<Transaction> derived(
        bucket.db->BeginReadOnlyDerivedTransaction(options, t));
    Require(derived != nullptr, "derived read transaction missing");
    for (unsigned cf : {kIndex, kDelta, kCudesc}) {
      std::string value;
      Check(derived->Get(Read(tx, cf), bucket.handles[cf], key(cf),
                         &value));
      Require(value == Value(cf, row), "derived reader lost parent write");
    }
    derived
        .reset();  // access/kv_xact skips commit/prepare for derived readers.
    tx.Commit("savepoint-release-three-cf");
  }
  {
    SqlTxn tx(this);
    for (unsigned cf : {kIndex, kDelta, kCudesc}) {
      Put(tx, cf, row, key(cf), "updated-" + Value(cf, row));
      Check(tx.Get(b)->FlushWriteBufferToDB());
    }
    tx.Commit("update-three-cf");
  }
  {
    SqlTxn tx(this);
    for (unsigned cf : {kIndex, kDelta, kCudesc}) {
      std::string value;
      Check(Get(tx, cf, row, key(cf), &value));
      Require(value == "updated-" + Value(cf, row), "committed update missing");
      ++calls[cf].del;
      Check(tx.Get(b)->Delete(bucket.handles[cf], key(cf)));
    }
    tx.FlushCommand();
    tx.Commit("delete-three-cf");
  }
  {
    SqlTxn tx(this);
    for (unsigned cf : {kIndex, kDelta, kCudesc}) {
      std::string value;
      Require(Get(tx, cf, row, key(cf), &value).IsNotFound(),
              "committed delete visible");
      Put(tx, cf, row, key(cf), Value(cf, row));
      Check(tx.Get(b)->FlushWriteBufferToDB());
    }
    tx.Commit("reinsert-three-cf");
  }
  // TxnDeleteRange is actually a nontransactional WriteBatch with these exact
  // flags in kv_store.cpp, used after the upper layer logs its pending delete.
  for (unsigned cf : {kIndex, kDelta, kCudesc}) {
    WriteBatch batch;
    Check(batch.DeleteRange(bucket.handles[cf], key(cf), upper(cf)));
    WriteOptions w;
    w.disableWAL = true;
    TransactionDBWriteOptimizations optimization;
    optimization.skip_concurrency_control = true;
    optimization.skip_duplicate_key_check = true;
    Check(bucket.db->Write(w, optimization, &batch));
    SqlTxn reader(this);
    std::string value;
    Require(Get(reader, cf, row, key(cf), &value).IsNotFound(),
            "range tombstone did not delete scratch row");
    // Existing Delta/index neighbors must survive; the unmaterialized CU
    // must still have no column descriptor.
    const auto original = cf == kIndex
                              ? IndexKey(0)
                              : (cf == kDelta ? DeltaKey(0) : CudescKey(1, 1));
    const auto status = Get(reader, cf, 0, original, &value);
    if (cf == kCudesc)
      Require(status.IsNotFound(), "range cleanup created a descriptor");
    else {
      Check(status);
      Require(value == Value(cf, 0), "range tombstone damaged other CU");
    }
    reader.Rollback();
  }
  for (auto& db : buckets) {
    Check(db.db->PauseBackgroundWork());
    Check(db.db->ContinueBackgroundWork());
    Check(db.db->SetDBOptions({{"max_background_jobs", "2"}}));
    for (unsigned cf : {kIndex, kDelta, kCudesc}) {
      auto* handle = db.handles[cf];
      Check(db.db->SetOptions(handle, {{"disable_auto_compactions", "true"}}));
      Check(db.db->EnableAutoCompactionBatched({handle}));
      Require(!db.db->GetOptions(handle).disable_auto_compactions,
              "enable compaction did not take effect");
      std::string property;
      std::map<std::string, std::string> map;
      Require(db.db->GetProperty(handle, "rocksdb.cfstats", &property),
              "CF stats unavailable");
      Require(db.db->GetProperty(handle, "rocksdb.dbstats", &property),
              "DB stats unavailable");
      Require(
          db.db->GetMapProperty(handle, "rocksdb.cf-write-stall-stats", &map),
          "CF stall stats unavailable");
      Require(
          db.db->GetMapProperty(handle, "rocksdb.db-write-stall-stats", &map),
          "DB stall stats unavailable");
      const auto lower = Meta(cf == kIndex ? kIndexRelation : kRelation);
      const auto end = Meta((cf == kIndex ? kIndexRelation : kRelation) + 1);
      Range range(lower, end);
      uint64_t bytes = 0;
      SizeApproximationOptions approximation;
      approximation.include_memtables = true;
      approximation.include_files = true;
      Check(
          db.db->GetApproximateSizes(approximation, handle, &range, 1, &bytes));
      ColumnFamilyMetaData meta;
      db.db->GetColumnFamilyMetaData(handle, &meta);
      Require(meta.name == kNames[cf], "CF metadata name mismatch");
    }
    (void)db.db->GetLockStatusData();
    (void)db.db->GetLastXlogLsn();
    // Migration/cache management creates and drops CFs through the real DB.
    ColumnFamilyHandle* temporary = nullptr;
    Check(db.db->CreateColumnFamily(ColumnFamilyOptions(), "access_scratch",
                                    &temporary));
    Check(db.db->DropColumnFamily(temporary));
    Check(db.db->DestroyColumnFamilyHandle(temporary));
  }
  std::puts(
      "phase=access_capabilities PASS derived-read,validation-csn,"
      "savepoint-release,update,delete,reinsert,range-delete,"
      "background-control,options,stats,sizes,cf-lifecycle");
}

// The read-side cudesc cache uses DB APIs rather than GAUSSDB transactions.
// Give that branch its own locally published image, as in the access layer;
// reading a live writer's uncommitted SSTs without a CSN callback is invalid.
void Simulation::SecondaryCapabilities() {
  auto options = Options(0);
  options.write_wal_to_xlog = options.write_manifest_to_xlog = false;
  options.max_open_files = -1;
  std::vector<ColumnFamilyDescriptor> desc;
  for (unsigned cf = 0; cf < kNames.size(); ++cf) {
    auto o = buckets[0].db->GetOptions(buckets[0].handles[cf]);
    o.cf_paths.clear();
    desc.emplace_back(kNames[cf], o);
  }
  const auto path = cfg.root + "/published-image";
  DB* raw = nullptr;
  std::vector<ColumnFamilyHandle*> handles, secondary_handles;
  Check(DB::Open(options, path, desc, &handles, &raw));
  std::unique_ptr<DB> primary(raw);
  auto key = [&](unsigned cf, uint64_t row) {
    return cf == kIndex
               ? IndexKey(row)
               : (cf == kDelta ? DeltaKey(row) : CudescKey(Cu(row), 1));
  };
  auto write = [&](uint64_t row) {
    for (unsigned cf : {kIndex, kDelta, kCudesc})
      Check(primary->Put(WriteOptions(), handles[cf], key(cf, row),
                         Value(cf, row)));
    for (unsigned cf : {kIndex, kDelta, kCudesc})
      Check(primary->Flush(FlushOptions(), handles[cf]));
  };
  write(0);
  Check(primary->EnableAutoCompaction(
      {handles[kIndex], handles[kDelta], handles[kCudesc]}));
  Check(DB::OpenAsSecondary(options, path, cfg.root + "/published-secondary",
                            desc, &secondary_handles, &raw));
  std::unique_ptr<DB> secondary(raw);
  auto verify = [&](uint64_t row) {
    for (unsigned cf : {kIndex, kDelta, kCudesc}) {
      std::string value;
      Check(secondary->Get(ReadOptions(), secondary_handles[cf], key(cf, row),
                           &value));
      Require(value == Value(cf, row), "secondary point value mismatch");
      std::unique_ptr<Iterator> it(
          secondary->NewIterator(ReadOptions(), secondary_handles[cf]));
      it->Seek(key(cf, row));
      Require(it->Valid() && it->key() == Slice(key(cf, row)) &&
                  it->value() == Slice(Value(cf, row)),
              "secondary Seek mismatch");
      it->SeekForPrev(key(cf, row));
      Require(it->Valid() && it->key() == Slice(key(cf, row)),
              "secondary SeekForPrev mismatch");
      Check(it->status());
    }
  };
  verify(0);
  const auto next = cfg.cu_rows;
  const auto* snapshot = primary->GetSnapshot();
  Require(snapshot != nullptr, "published-image snapshot missing");
  write(next);
  for (unsigned cf : {kIndex, kDelta, kCudesc}) {
    auto r = ReadOptions();
    r.snapshot = snapshot;
    std::string value;
    Require(primary->Get(r, handles[cf], key(cf, next), &value).IsNotFound(),
            "sequence snapshot admitted newer image");
    Check(primary->Get(r, handles[cf], key(cf, 0), &value));
    Require(value == Value(cf, 0), "sequence snapshot lost older image");
  }
  primary->ReleaseSnapshot(snapshot);
  Check(secondary->TryCatchUpWithPrimary());
  verify(0);
  verify(next);
  Check(primary->DisableFileDeletions());
  Checkpoint* checkpoint = nullptr;
  Check(Checkpoint::Create(primary.get(), &checkpoint));
  std::unique_ptr<Checkpoint> cp(checkpoint);
  ExportImportFilesMetaData* exported = nullptr;
  Check(cp->ExportColumnFamily(handles[kCudesc], cfg.root + "/cudesc-export",
                               &exported));
  std::unique_ptr<ExportImportFilesMetaData> meta(exported);
  Require(meta && !meta->files.empty(), "cudesc export empty");
  Check(primary->EnableFileDeletions());
  for (auto* h : secondary_handles)
    Check(secondary->DestroyColumnFamilyHandle(h));
  Check(secondary->Close());
  secondary.reset();
  // Confirm the prefix-reverse integration gap against an ordinary skiplist
  // CF as well, so it cannot be mistaken for a Delta CU acceleration defect.
  auto native_options = desc[kDelta].options;
  native_options.memtable_factory = std::make_shared<SkipListFactory>();
  ColumnFamilyHandle* native = nullptr;
  Check(primary->CreateColumnFamily(native_options, "native_delta", &native));
  Check(primary->Put(WriteOptions(), native, DeltaKey(0), "native"));
  auto prefix = DeltaKey(0).substr(0, 16);
  auto successor = DeltaKey(cfg.cu_rows).substr(0, 16);
  ReadOptions native_read;
  native_read.auto_prefix_mode = true;
  native_read.prefix_same_as_start = true;
  std::unique_ptr<Iterator> native_iter(
      primary->NewIterator(native_read, native));
  native_iter->SeekForPrev(successor);
  Require(!native_iter->Valid(), "native prefix contract unexpectedly changed");
  Check(native_iter->status());
  native_iter.reset();
  const Slice begin(prefix), end(successor);
  native_read.prefix_same_as_start = false;
  native_read.iterate_lower_bound = &begin;
  native_read.iterate_upper_bound = &end;
  native_iter.reset(primary->NewIterator(native_read, native));
  native_iter->SeekToLast();
  Require(native_iter->Valid() && native_iter->key() == Slice(DeltaKey(0)),
          "bounded native reverse mismatch");
  Check(native_iter->status());
  native_iter.reset();
  Check(primary->DropColumnFamily(native));
  Check(primary->DestroyColumnFamilyHandle(native));

  for (auto* h : handles) Check(primary->DestroyColumnFamilyHandle(h));
  Check(primary->Close());
  primary.reset();
  // Destructive API is exercised only on a disposable fixture, never user DBs.
  Check(DestroyDB(path, ROCKSDB_NAMESPACE::Options(options, desc[0].options)));
  std::puts(
      "phase=secondary_capabilities PASS direct-put,get,iterator,"
      "sequence-snapshot,catch-up,export,file-deletions,destroy");
}

void Simulation::Verify(const char* phase) {
  const auto start = Clock::now();
  SqlTxn reader(this);
  uint64_t points = 0;
  auto point = [&](unsigned cf, uint64_t row, const std::string& key,
                   const std::string& expected, bool present) {
    std::string value;
    auto s = Get(reader, cf, row, key, &value);
    if (present) {
      Check(s);
      Require(value == expected,
              std::string(phase) + ": point value mismatch " + kNames[cf]);
    } else
      Require(s.IsNotFound(),
              std::string(phase) + ": unexpected row " + kNames[cf]);
    ++points;
  };
  const auto cus = CuCount();
  for (uint64_t row = 0; row < cfg.rows; ++row) {
    point(kIndex, row, IndexKey(row), Value(kIndex, row), true);
    if (cfg.seed_index)
      point(kIndex, row, SeedIndexKey(row), Value(kIndex, row), true);
    point(kDelta, row, DeltaKey(row), Value(kDelta, row), row >= merged_rows);
  }
  for (uint64_t cu = 1; cu <= cus; ++cu)
    for (unsigned col = 1; col <= cfg.columns; ++col) {
      const uint64_t row = CuRow(cu);
      point(kCudesc, row, CudescKey(cu, col),
            Value(kCudesc, row, true), cu == 1 && merged_rows != 0);
    }
  for (unsigned p = 0; p <= 5; ++p) {
    auto row = Probe(p);
    bool present = IsCommittedProbe(row);
    point(kIndex, row, IndexKey(row), Value(kIndex, row), present);
    point(kDelta, row, DeltaKey(row), Value(kDelta, row), present);
    for (unsigned col = 1; col <= cfg.columns; ++col)
      point(kCudesc, row, CudescKey(Cu(row), col), Value(kCudesc, row),
            present);
  }
  // Iterator oracle is derived from row identity, independently of point-read
  // output. Check every key/value and count in both directions, bounded by
  // relation metadata (8-byte prefix), as MultiDBCursor does.
  for (unsigned cf = 1; cf <= 3; ++cf) {
    uint64_t total = 0;
    for (unsigned b = 0; b < cfg.buckets; ++b) {
      const auto lower = Meta(cf == kIndex ? kIndexRelation : kRelation);
      const auto upper = Meta((cf == kIndex ? kIndexRelation : kRelation) + 1);
      const Slice lo(lower), hi(upper);
      auto r = Read(reader, cf);
      r.iterate_lower_bound = &lo;
      r.iterate_upper_bound = &hi;
      r.auto_prefix_mode = true;
      std::unique_ptr<Iterator> it(
          reader.Get(b)->GetIterator(r, buckets[b].handles[cf]));
      uint64_t forward = 0, backward = 0;
      auto validate = [&] {
        const auto key = it->key();
        uint64_t row;
        std::string expected_key, expected;
        if (cf == kIndex) {
          Require(key.size() >= 19, "short index key");
          row = Number(key.data() + 11, 8);
          if (cfg.seed_index) {
            const auto run = row / cfg.batch_rows;
            row = (run / 2) * cfg.batch_rows + row % cfg.batch_rows;
            expected_key = run % 2 ? IndexKey(row) : SeedIndexKey(row);
            Require(run % 2 || row < cfg.rows, "unexpected seed key");
          } else {
            expected_key = IndexKey(row);
          }
          expected = Value(cf, row);
        } else if (cf == kDelta) {
          Require(key.size() == 28, "Delta key format mismatch");
          const auto cu = Number(key.data() + 8, 8);
          Require(cu > 0, "bad Delta CU identity");
          row = CuRow(cu, Number(key.data() + 16, 4));
          expected_key = DeltaKey(row);
          expected = Value(cf, row);
          Require(row >= merged_rows, "consumed Delta row still visible");
        } else {
          Require(key.size() == 20, "cudesc model key mismatch");
          auto col = Number(key.data() + 8, 4), cu = Number(key.data() + 12, 8);
          Require(cu > 0 && col > 0 && col <= cfg.columns,
                  "bad descriptor identity");
          row = CuRow(cu);
          Require(row >= cfg.rows || (cu == 1 && merged_rows != 0),
                  "unmaterialized CU has a column descriptor");
          expected_key = CudescKey(cu, unsigned(col));
          expected = Value(cf, row, cu == 1 && merged_rows != 0);
        }
        Require((row < cfg.rows || IsCommittedProbe(row)) && Route(row) == b,
                "unexpected row/bucket in range scan");
        Require(key == Slice(expected_key) && it->value() == Slice(expected),
                "range key/value mismatch");
      };
      std::vector<std::pair<std::string, std::string>> oracle;
      std::string previous;
      const auto* cmp =
          buckets[b].db->GetOptions(buckets[b].handles[cf]).comparator;
      for (it->Seek(lo); it->Valid(); it->Next()) {
        validate();
        Require(previous.empty() || cmp->Compare(previous, it->key()) < 0,
                "forward order mismatch");
        previous = it->key().ToString();
        oracle.emplace_back(previous, it->value().ToString());
        ++forward;
      }
      Check(it->status());
      previous.clear();
      // MultiDBCursor::InitializeBackwardIterators uses SeekToLast with the
      // bounds already installed, rather than seeking the upper-bound prefix.
      for (it->SeekToLast(); it->Valid(); it->Prev()) {
        validate();
        Require(previous.empty() || cmp->Compare(previous, it->key()) > 0,
                "reverse order mismatch");
        previous = it->key().ToString();
        ++backward;
      }
      Check(it->status());
      Require(forward == backward,
              std::string("forward/reverse count mismatch cf=") + kNames[cf] +
                  " bucket=" + std::to_string(b) +
                  " forward=" + std::to_string(forward) +
                  " reverse=" + std::to_string(backward));
      // Cursor repositioning and direction switches must work on every tier,
      // including the private transaction seek-based Prev path.
      for (const auto& entry : oracle) {
        it->Seek(entry.first);
        Require(it->Valid() && it->key() == Slice(entry.first) &&
                    it->value() == Slice(entry.second),
                "exact Seek mismatch");
        it->SeekForPrev(entry.first);
        Require(it->Valid() && it->key() == Slice(entry.first),
                "exact SeekForPrev mismatch");
        it->Next();
        if (it->Valid()) {
          it->Prev();
          Require(it->Valid() && it->key() == Slice(entry.first),
                  "Next/Prev direction switch mismatch");
        }
      }
      // MultiDBCursor also has unbounded prefix constructors. Delta prefixes
      // identify a CU (16 bytes); cudesc prefixes identify a column (12 bytes).
      std::set<std::string> prefixes;
      for (const auto& entry : oracle)
        prefixes.insert(entry.first.substr(
            0, cf == kDelta ? 16 : (cf == kCudesc ? 12 : 8)));
      for (const auto& prefix : prefixes) {
        std::string next_prefix = prefix;
        for (size_t i = next_prefix.size(); i; --i)
          if (++next_prefix[i - 1] != 0) break;
        auto prefix_options = Read(reader, cf);
        prefix_options.auto_prefix_mode = true;
        prefix_options.prefix_same_as_start = cf == kDelta;
        if (cf == kDelta) prefix_options.readahead_size = 4096;
        std::unique_ptr<Iterator> cursor(
            reader.Get(b)->GetIterator(prefix_options, buckets[b].handles[cf]));
        std::vector<std::pair<std::string, std::string>> expected;
        for (const auto& entry : oracle)
          if (Slice(entry.first).starts_with(prefix)) expected.push_back(entry);
        size_t visited = 0;
        for (cursor->Seek(prefix);
             cursor->Valid() && cursor->key().starts_with(prefix);
             cursor->Next()) {
          Require(visited < expected.size() &&
                      cursor->key() == Slice(expected[visited].first) &&
                      cursor->value() == Slice(expected[visited].second),
                  "prefix forward mismatch");
          ++visited;
        }
        Check(cursor->status());
        Require(visited == expected.size(), "prefix forward missing entries");
        // Same search used by IteratorSeekToLastMatchingPrefix: the successor
        // may itself exist, so skip it until the requested prefix is reached.
        const Slice prefix_begin(prefix), prefix_end(next_prefix);
        if (cf == kDelta) {
          cursor->SeekForPrev(next_prefix);
          while (cursor->Valid() && !cursor->key().starts_with(prefix) &&
                 cursor->key().compare(prefix) >= 0)
            cursor->Prev();
          Check(cursor->status());
          Require(!cursor->Valid(),
                  "expected prefix_same_as_start to exclude predecessor CU");
          // Reverse bounds keep the same CU while respecting RocksDB's prefix
          // contract. The access-layer prefix-reverse helper needs this form.
          auto reverse = Read(reader, cf);
          reverse.auto_prefix_mode = true;
          reverse.iterate_lower_bound = &prefix_begin;
          reverse.iterate_upper_bound = &prefix_end;
          cursor.reset(
              reader.Get(b)->GetIterator(reverse, buckets[b].handles[cf]));
          cursor->SeekToLast();
        } else
          cursor->SeekForPrev(next_prefix);
        while (cursor->Valid() && !cursor->key().starts_with(prefix) &&
               cursor->key().compare(prefix) >= 0)
          cursor->Prev();
        visited = expected.size();
        for (; cursor->Valid() && cursor->key().starts_with(prefix);
             cursor->Prev()) {
          Require(visited > 0, "prefix reverse extra entry");
          --visited;
          Require(cursor->key() == Slice(expected[visited].first) &&
                      cursor->value() == Slice(expected[visited].second),
                  "prefix reverse mismatch");
        }
        Check(cursor->status());
        Require(visited == 0,
                std::string("prefix reverse missing entries cf=") + kNames[cf]);
      }
      ++calls[cf].scan;
      total += forward;
    }
    const uint64_t probes = (committed_probe ? 1 : 0) + (tail_written ? 1 : 0);
    const uint64_t expected =
        cf == kCudesc ? ((merged_rows ? 1 : 0) + probes) * cfg.columns
                      : cfg.rows + probes - (cf == kDelta ? merged_rows : 0) +
                            (cf == kIndex && cfg.seed_index ? cfg.rows : 0);
    Require(total == expected,
            std::string("range count mismatch ") + kNames[cf]);
    std::printf("verify=%s cf=%s range_rows=%llu PASS\n", phase, kNames[cf],
                (unsigned long long)total);
  }
  // The actual KVCudesc all-version entry point is GetAllVersionsForDelta.
  // Keep XID/CSN metadata visible to the caller, as the access layer does.
  for (unsigned cf : {kDelta, kCudesc})
    for (unsigned b = 0; b < cfg.buckets; ++b) {
      const auto lower = Meta(kRelation), upper = Meta(kRelation + 1);
      const Slice lo(lower), hi(upper);
      auto r = Read(reader, cf);
      r.iterate_lower_bound = &lo;
      r.iterate_upper_bound = &hi;
      r.auto_prefix_mode = true;
      std::unique_ptr<AllVersionsIterator> it(
          buckets[b].db->GetAllVersionsForDelta(r, buckets[b].handles[cf]));
      ++calls[cf].all_versions;
      Require(it != nullptr, "all-version iterator missing");
      reader.Get(b)->RegisterAllversionIterator(it.get());
      for (it->SeekToFirst(); it->Valid(); it->Next()) {
        const auto e = it->Entry();
        Require(e.key.compare(lo) >= 0 && e.key.compare(hi) < 0,
                "all-version bound mismatch");
        if (!e.value.empty())
          Require(e.xmin_type == SequenceType::CSN ||
                      e.xmin_type == SequenceType::XID,
                  "all-version xmin missing");
      }
      Check(it->status());
    }
  reader.Rollback();
  for (auto& b : buckets) Check(b.db->VerifyChecksum());
  std::printf("phase=verify name=%s point_checks=%llu seconds=%.6f PASS\n",
              phase, (unsigned long long)points, Seconds(start));
}

void Simulation::PreparedRestart() {
  uint64_t commit_xid, abort_xid;
  {
    SqlTxn tx(this);
    commit_xid = tx.xid;
    Insert(tx, Probe(3), true);
    tx.FlushCommand();
    tx.LeavePrepared();
  }
  {
    SqlTxn tx(this);
    abort_xid = tx.xid;
    Insert(tx, Probe(4), true);
    tx.FlushCommand();
    tx.LeavePrepared();
  }
  // Prepared rows are deliberately flushed to SST while still invisible.
  // XLOG replay must recover their state and apply the final commit/abort.
  Drain(false);
  for (auto& b : buckets) {
    uint64_t redo = journal->EndLsn();
    Check(b.db->Checkpoint(&redo, b.handles, false));
  }
  Close();
  Open("primary");
  unsigned found = 0;
  for (auto& b : buckets) {
    for (auto* raw : b.db->GetAllRecoveredPreparedTransactions()) {
      std::unique_ptr<Transaction> tx(raw);
      const auto xid = std::stoull(tx->GetName());
      Require(xid == commit_xid || xid == abort_xid,
              "unexpected recovered prepared XID");
      if (xid == commit_xid)
        Check(tx->CommitWithCsn(published_csn + 1));
      else
        Check(tx->Rollback());
      ++found;
    }
  }
  Require(found == 2,
          "prepared recovery did not return both transactions: found=" +
              std::to_string(found));
  {
    std::lock_guard<std::mutex> lock(state_mutex);
    ++published_csn;
    xid_status[commit_xid] = published_csn;
    xid_status[abort_xid] = COMMITSEQNO_ABORTED;
    active.erase(commit_xid);
    active.erase(abort_xid);
    snapshot_xmins.erase(commit_xid);
    snapshot_xmins.erase(abort_xid);
  }
  committed_probe = Probe(3);
  journal->Sync();
  std::puts("phase=prepared_restart recovered=2 committed=1 aborted=1 PASS");
}

void Simulation::Replay() {
  const auto start = Clock::now();
  journal->Sync();
  const auto replay_input = cfg.root + "/xlog-redo-input.bin";
  fs::copy_file(cfg.root + "/xlog.bin", replay_input);
  std::vector<std::unique_ptr<XlogApplyer>> applyers(cfg.buckets);
  for (unsigned b = 0; b < cfg.buckets; ++b) {
    const auto from =
        fs::path(cfg.root) / "primary" / ("db-" + std::to_string(b));
    const auto to = fs::path(cfg.root) / "redo" / ("db-" + std::to_string(b));
    fs::create_directories(to);
    // Only SSTs are shared. MANIFEST, CURRENT, WAL, CSN log and 2PC state
    // are reconstructed from captured engine XLOG records by real applyers.
    for (const auto& entry : fs::recursive_directory_iterator(from)) {
      if (entry.is_regular_file() && entry.path().extension() == ".sst") {
        const auto target = to / fs::relative(entry.path(), from);
        fs::create_directories(target.parent_path());
        fs::copy_file(entry.path(), target);
      }
    }
    XlogApplyer* raw = nullptr;
    Check(XlogApplyer::Open(Options(b), to.string(), &raw));
    applyers[b].reset(raw);
  }
  // Manifest and CSN/2PC replay first, matching ApplyXlog + startup workers.
  uint64_t count = 0, last_lsn = 1;
  Journal::Read(replay_input, [&](const Journal::Record& r) {
    Require(r.bucket < cfg.buckets && r.db == 1000 + r.bucket,
            "XLOG DB/bucket routing mismatch");
    Check(applyers[r.bucket]->ApplyXlog(r.db, r.type, r.bytes.data(),
                                        r.bytes.size(), r.lsn));
    last_lsn = r.lsn;
    ++count;
  });
  for (unsigned b = 0; b < cfg.buckets; ++b) {
    uint64_t redo = last_lsn + 1;
    Check(applyers[b]->Checkpoint(&redo));
    Check(applyers[b]->Close());
  }
  applyers.clear();
  // Bounded producer per bucket: scale row count without retaining all WAL
  // payloads in RAM. Producers use the immutable journal snapshot, because
  // reopening a DB can append new records to the live journal.
  recovery_streams = std::make_shared<RecoveryStreamsMap>();
  std::vector<std::thread> producers;
  std::mutex failure_mutex;
  std::exception_ptr failure;
  std::atomic<bool> stop{false};
  for (unsigned b = 0; b < cfg.buckets; ++b) {
    auto stream = std::make_shared<Stream>();
    (*recovery_streams)[1000 + b] = stream;
    producers.emplace_back([&, b, stream] {
      try {
        Journal::Read(replay_input, [&](const Journal::Record& r) {
          if (r.bucket != b || r.type != LogDataType::kWal || stop) return;
          while (stream->size() >= 64 && !stop)
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
          if (!stop) stream->push(StreamMsg(kMsgTypeData, r.bytes, r.lsn));
        });
      } catch (...) {
        std::lock_guard<std::mutex> lock(failure_mutex);
        if (!failure) failure = std::current_exception();
      }
      stream->push(CommandMsg::BuildTerminateMsg());
    });
  }
  try {
    Open("redo", true);
  } catch (...) {
    stop = true;
    for (auto& p : producers) p.join();
    recovery_streams.reset();
    throw;
  }
  for (auto& p : producers) p.join();
  if (failure) {
    recovery_streams.reset();
    std::rethrow_exception(failure);
  }
  for (const auto& entry : *recovery_streams)
    Require(entry.second->empty(), "unconsumed WAL recovery stream");
  recovery_streams.reset();
  for (auto& b : buckets)
    Require(b.db->GetAllRecoveredPreparedTransactions().empty(),
            "finished XID recovered as prepared");
  std::printf("phase=xlog_redo records=%llu seconds=%.6f PASS\n",
              (unsigned long long)count, Seconds(start));
}

std::string Simulation::FullDescriptor(uint64_t cu, unsigned col) const {
  const auto& meta = full_cus.at(cu - 1);
  const bool virtual_column = col == kModelVirtualColumn;
  const std::string bitmap((meta.rows + 7) / 8, '\0');
  const auto ref =
      virtual_column
          ? ColumnRef{meta.columns.front().offset, meta.rows * cfg.delta_bytes,
                      crc32c::Value(bitmap.data(), bitmap.size())}
          : meta.columns.at(col - 1);
  std::string value = virtual_column ? "MVU1" : "MCU1";
  Big(&value, cu, 8);
  Big(&value, col, 4);
  Big(&value, meta.rows, 4);
  Big(&value, ref.offset, 8);
  Big(&value, ref.bytes, 8);
  Big(&value, ref.crc, 4);
  if (virtual_column) value += bitmap;
  value.resize(std::max(cfg.cudesc_bytes, value.size()), char('a' + col % 23));
  return value;
}

void Simulation::MergeAllCus() {
  const auto start = Clock::now();
  const auto path = cfg.root + "/column-cu.bin";
  std::unique_ptr<FILE, FileCloser> file(std::fopen(path.c_str(), "wb"));
  Require(file != nullptr, "create model column CU file");
  // Make the model payload's name durable before any descriptor can commit.
  const int dir = ::open(cfg.root.c_str(), O_RDONLY | O_DIRECTORY);
  Require(dir >= 0, "open model CU parent directory");
  const int synced = ::fsync(dir);
  ::close(dir);
  Require(synced == 0, "sync model CU parent directory");
  const auto cus = CuCount();
  for (uint64_t cu = 1; cu <= cus; ++cu) {
    const auto first = CuRow(cu);
    const auto expected_rows = RowsInCu(cu);
    const auto b = Route(first);
    SqlTxn tx(this);
    std::vector<std::pair<std::string, std::string>> rows;
    rows.reserve(expected_rows);
    {
      TimedGroup timer(&cf_ns[kDelta]);
      std::string lower = Meta(kRelation), upper = lower;
      Big(&lower, cu, 8);
      Big(&upper, cu + 1, 8);
      const Slice lo(lower), hi(upper);
      auto read = Read(tx, kDelta);
      read.iterate_lower_bound = &lo;
      read.iterate_upper_bound = &hi;
      read.prefix_same_as_start = true;
      read.auto_prefix_mode = true;
      std::unique_ptr<AllVersionsIterator> it(
          buckets[b].db->GetAllVersionsForDelta(read,
                                                buckets[b].handles[kDelta]));
      Require(it != nullptr, "merge all-version iterator missing");
      tx.Get(b)->RegisterAllversionIterator(it.get());
      ++calls[kDelta].all_versions;
      ++calls[kDelta].scan;
      for (it->SeekToFirst(); it->Valid(); it->Next()) {
        const auto entry = it->Entry();
        Require(entry.key.size() == 28 &&
                    Number(entry.key.data() + 8, 8) == cu &&
                    Number(entry.key.data() + 16, 4) == rows.size() &&
                    Number(entry.key.data() + 20, 8) == 1 &&
                    entry.value.size() == cfg.delta_bytes &&
                    entry.xmin_type == SequenceType::CSN &&
                    entry.xmin < tx.snapshot &&
                    entry.xmax_type == SequenceType::UNKNOWN,
                "merge source identity/visibility mismatch");
        rows.emplace_back(entry.key.ToString(), entry.value.ToString());
      }
      Check(it->status());
      Require(rows.size() == expected_rows, "merge source row count mismatch");
      full_scanned_rows += rows.size();
    }
    std::vector<std::string> payloads;
    {
      TimedGroup timer(&cu_ns);
      FullCu meta{uint64_t(rows.size()), {}};
      // Explicit byte-column model, not PG tuple encoding or its CU codec.
      const auto position = ::ftello(file.get());
      Require(position >= 0, "model CU offset unavailable");
      uint64_t offset = uint64_t(position);
      for (unsigned col = 1; col <= cfg.columns; ++col) {
        const auto begin = cfg.delta_bytes * (col - 1) / cfg.columns;
        const auto end_byte = cfg.delta_bytes * col / cfg.columns;
        std::string payload;
        payload.reserve(rows.size() * (end_byte - begin));
        for (const auto& row : rows)
          payload.append(row.second, begin, end_byte - begin);
        meta.columns.push_back({offset, uint64_t(payload.size()),
                                crc32c::Value(payload.data(), payload.size())});
        offset += payload.size();
        payloads.push_back(std::move(payload));
      }
      full_cus.push_back(std::move(meta));
    }
    {
      TimedGroup timer(&cf_ns[kCudesc]);
      // CStoreInsert::SaveAll steps 2/4/5: physical descriptors are buffered
      // before payload I/O; the virtual descriptor follows payload durability.
      for (unsigned col = 1; col <= cfg.columns; ++col) {
        const auto descriptor = FullDescriptor(cu, col);
        Require(PutIfUnique(tx, first, true, kCudesc, col, true, &descriptor),
                "new CU descriptor already exists");
      }
    }
    {
      TimedGroup timer(&cu_ns);
      for (const auto& payload : payloads)
        Require(std::fwrite(payload.data(), 1, payload.size(), file.get()) ==
                    payload.size(),
                "write model column CU");
      Require(
          std::fflush(file.get()) == 0 && ::fsync(::fileno(file.get())) == 0,
          "persist model CU before publishing descriptors");
    }
    {
      TimedGroup timer(&cf_ns[kCudesc]);
      const auto descriptor = FullDescriptor(cu, kModelVirtualColumn);
      Require(PutIfUnique(tx, first, true, kCudesc, kModelVirtualColumn, true,
                          &descriptor),
              "new virtual CU descriptor already exists");
    }
    {
      TimedGroup timer(&cf_ns[kDelta]);
      // KVStore::TxnDelete buffers exact keys; command end applies the batch.
      // No invented per-row FlushWriteBufferToDB or index rewrite.
      for (const auto& row : rows) {
        Check(tx.Get(b)->Delete(buckets[b].handles[kDelta], row.first));
        ++calls[kDelta].del;
      }
      tx.FlushCommand();
      ++calls[kDelta].write_batch_applies;
    }
    tx.Commit("merge-cu");
    if (cu % 16 == 0 || cu == cus)
      std::printf("progress=merge cus=%llu rows=%llu seconds=%.6f\n",
                  (unsigned long long)cu, (unsigned long long)full_scanned_rows,
                  Seconds(start));
  }
  Require(full_scanned_rows == cfg.rows && calls[kDelta].del == cfg.rows &&
              calls[kCudesc].put == cus * (cfg.columns + 1) &&
              calls[kCudesc].all_versions == cus * (cfg.columns + 1) &&
              calls[kCudesc].write_batch_applies == cus * (cfg.columns + 1) &&
              calls[kIndex].put == cfg.rows,
          "full merge call contract mismatch");
  std::printf(
      "phase=full_merge_call_contract scanned_rows=%llu delta_deletes=%llu "
      "cudesc_puts=%llu cudesc_unique_checks=%llu cus=%llu PASS\n",
      (unsigned long long)full_scanned_rows,
      (unsigned long long)calls[kDelta].del.load(),
      (unsigned long long)calls[kCudesc].put.load(),
      (unsigned long long)calls[kCudesc].all_versions.load(),
      (unsigned long long)cus);
  std::printf("phase=full_merge seconds=%.6f\n", Seconds(start));
}

void Simulation::DrainFull() {
  const auto start = Clock::now();
  const auto drain = [&](Bucket& b) {
    for (unsigned cf = 1; cf <= 3; ++cf) {
      TimedGroup timer(&cf_ns[cf]);
      Check(b.db->Flush(FlushOptions(), b.handles[cf]));
      // Deterministic end-of-load Delta reclamation. Time this explicit
      // maintenance separately; do not force-rewrite the index/cudesc trees.
      if (cf == kDelta) {
        CompactRangeOptions compaction;
        if (cfg.verify_delta_reclaim) {
          compaction.bottommost_level_compaction =
              BottommostLevelCompaction::kForce;
        }
        Check(b.db->CompactRange(compaction, b.handles[cf], nullptr, nullptr));
      }
    }
    Check(b.db->PauseBackgroundWork());
    if (journal) {
      // Do not publish an XLOG-only manifest edit between this checkpoint and
      // the standalone reopen check.
      uint64_t redo = journal->EndLsn();
      Check(b.db->Checkpoint(&redo, b.handles, false));
    } else {
      Check(b.db->FlushWAL(true));
    }
  };
  const auto workers = std::min(cfg.drain_workers, cfg.buckets);
  if (workers == 1) {
    for (auto& bucket : buckets) drain(bucket);
  } else {
    std::atomic<unsigned> next{0};
    std::vector<std::future<void>> drains;
    for (unsigned worker = 0; worker < workers; ++worker) {
      drains.emplace_back(std::async(std::launch::async, [&] {
        for (auto bucket = next.fetch_add(1); bucket < cfg.buckets;
             bucket = next.fetch_add(1)) {
          drain(buckets[bucket]);
        }
      }));
    }
    for (auto& pending : drains) pending.get();
  }
  if (journal) journal->Sync();
  std::printf(
      "phase=durable_drain seconds=%.6f flush_jobs=%llu compaction_jobs=%llu "
      "workers=%u\n",
      Seconds(start), (unsigned long long)jobs->flushes.load(),
      (unsigned long long)jobs->compactions.load(), workers);
}

void Simulation::VerifyFull(const char* phase) {
  SqlTxn reader(this);
  std::array<uint64_t, 4> count{};
  for (unsigned b = 0; b < cfg.buckets; ++b) {
    for (unsigned cf = 1; cf <= 3; ++cf) {
      auto read = Read(reader, cf);
      std::unique_ptr<Iterator> it(
          reader.Get(b)->GetIterator(read, buckets[b].handles[cf]));
      it->SeekToFirst();
      if (cf == kIndex) {
        for (uint64_t cu = 1; cu <= full_cus.size(); ++cu) {
          if (CuBucket(cu) != b) continue;
          const auto& meta = full_cus[cu - 1];
          for (uint64_t offset = 0; offset < meta.rows; ++offset) {
            const auto row = CuRow(cu, offset);
            Require(it->Valid() && it->key() == Slice(IndexKey(row)) &&
                        it->value() == Slice(Value(kIndex, row)),
                    "full-load index mismatch");
            ++count[cf];
            it->Next();
          }
        }
      } else if (cf == kCudesc) {
        for (unsigned descriptor = 1; descriptor <= cfg.columns + 1;
             ++descriptor) {
          const unsigned col =
              descriptor <= cfg.columns ? descriptor : kModelVirtualColumn;
          for (uint64_t cu = 1; cu <= full_cus.size(); ++cu) {
            if (CuBucket(cu) != b) continue;
            Require(it->Valid() && it->key() == Slice(CudescKey(cu, col)) &&
                        it->value() == Slice(FullDescriptor(cu, col)),
                    "full-load CU descriptor mismatch");
            ++count[cf];
            it->Next();
          }
        }
      }
      Check(it->status());
      Require(!it->Valid(),
              std::string("unexpected full-load rows: ") + kNames[cf]);
    }
    Check(buckets[b].db->VerifyChecksum());
  }
  reader.Rollback();
  // Independent source-value oracle, not just the checksums computed at write.
  std::unique_ptr<FILE, FileCloser> file(
      std::fopen((cfg.root + "/column-cu.bin").c_str(), "rb"));
  Require(file != nullptr, "open model CU file for validation");
  uint64_t bytes = 0;
  for (uint64_t cu = 1; cu <= full_cus.size(); ++cu) {
    const auto& meta = full_cus[cu - 1];
    for (unsigned col = 1; col <= cfg.columns; ++col) {
      const auto begin = cfg.delta_bytes * (col - 1) / cfg.columns;
      const auto end = cfg.delta_bytes * col / cfg.columns;
      std::string expected;
      expected.reserve(meta.rows * (end - begin));
      for (uint64_t offset = 0; offset < meta.rows; ++offset)
        expected.append(Value(kDelta, CuRow(cu, offset)), begin, end - begin);
      const auto& ref = meta.columns[col - 1];
      Require(ref.offset == bytes && ref.bytes == expected.size() &&
                  ref.crc == crc32c::Value(expected.data(), expected.size()),
              "independent model CU metadata mismatch");
      std::string actual(expected.size(), '\0');
      Require(std::fread(actual.data(), 1, actual.size(), file.get()) ==
                      actual.size() &&
                  actual == expected,
              "model CU payload mismatch");
      bytes += actual.size();
    }
  }
  Require(std::fgetc(file.get()) == EOF && !std::ferror(file.get()) &&
              bytes == cfg.rows * cfg.delta_bytes &&
              count[kIndex] == cfg.rows &&
              count[kCudesc] == full_cus.size() * (cfg.columns + 1),
          "full-load final counts/file length mismatch");
  std::printf(
      "verify_full=%s index_rows=%llu delta_rows=0 cudesc_rows=%llu "
      "cu_payload_bytes=%llu PASS\n",
      phase, (unsigned long long)count[kIndex],
      (unsigned long long)count[kCudesc], (unsigned long long)bytes);
}

int RunFullIngest(Simulation& sim, Clock::time_point start,
                  double foreground_seconds) {
  std::unique_ptr<SqlTxn> old_reader;
  if (sim.cfg.verify_delta_reclaim) {
    // Register the old SQL snapshot before compaction. Do not pin a RocksDB
    // snapshot on each bucket until the read, so the test needs global xmin.
    old_reader = std::make_unique<SqlTxn>(&sim);
  }
  const auto merge_start = Clock::now();
  sim.MergeAllCus();
  const double merge_seconds = Seconds(merge_start);
  if (old_reader) {
    CompactRangeOptions compaction;
    compaction.bottommost_level_compaction = BottommostLevelCompaction::kForce;
    for (auto& bucket : sim.buckets) {
      auto* delta = bucket.handles[kDelta];
      Check(bucket.db->Flush(FlushOptions(), delta));
      Check(bucket.db->CompactRange(compaction, delta, nullptr, nullptr));
    }
    for (uint64_t row = 0; row < sim.cfg.rows; ++row) {
      std::string value;
      Check(sim.Get(*old_reader, kDelta, row, sim.DeltaKey(row), &value));
      Require(value == sim.Value(kDelta, row), "old snapshot Delta mismatch");
    }
    old_reader->Rollback();
    old_reader.reset();
    std::printf("phase=delta_reclaim_old_snapshot rows=%llu PASS\n",
                (unsigned long long)sim.cfg.rows);
  }
  const auto drain_start = Clock::now();
  sim.DrainFull();
  const double drain_seconds = Seconds(drain_start);
  const double pipeline_seconds = Seconds(start);
  double cf_sum = 0;
  for (unsigned cf = 1; cf <= 3; ++cf) cf_sum += sim.cf_ns[cf].load() * 1e-9;
  uint64_t sst_bytes = 0;
  for (unsigned cf = 1; cf <= 3; ++cf) {
    uint64_t bytes = 0;
    for (const auto& b : sim.buckets) {
      uint64_t size = 0;
      Require(b.db->GetIntProperty(b.handles[cf],
                                   "rocksdb.total-sst-files-size", &size),
              "full-load SST size unavailable");
      bytes += size;
    }
    if (cf == kDelta && sim.cfg.verify_delta_reclaim) {
      Require(bytes == 0, "Delta SST left after the last committed merge");
    }
    sst_bytes += bytes;
    const double seconds = sim.cf_ns[cf].load() * 1e-9;
    std::printf(
        "cf_timing cf=%s operation_seconds=%.6f percent_of_cf_groups=%.4f "
        "percent_of_pipeline_wall=%.4f live_sst_bytes=%llu\n",
        kNames[cf], seconds, 100 * seconds / cf_sum,
        100 * seconds / pipeline_seconds, (unsigned long long)bytes);
  }
  const auto verification_start = Clock::now();
  const auto wal_bytes = sim.statistics
                             ? sim.statistics->getTickerCount(WAL_FILE_BYTES)
                             : 0;
  sim.VerifyFull("after-drain");
  sim.Close();
  sim.Open("primary");
  sim.VerifyFull("reopen");
  if (sim.journal) {
    for (auto& b : sim.buckets) {
      Check(b.db->PauseBackgroundWork());
      uint64_t redo = sim.journal->EndLsn();
      Check(b.db->Checkpoint(&redo, b.handles, false));
    }
  }
  const double verification_seconds = Seconds(verification_start);
  const auto close_start = Clock::now();
  sim.Close();
  const double close_seconds = Seconds(close_start);
  std::printf(
      "RESULT PASS mode=full-ingest rows=%llu cus=%llu columns=%u "
      "foreground_seconds=%.6f merge_seconds=%.6f drain_seconds=%.6f "
      "pipeline_seconds=%.6f pipeline_rows_per_second=%.2f "
      "cf_operation_seconds=%.6f commit_seconds=%.6f cu_model_seconds=%.6f "
      "verification_seconds=%.6f close_seconds=%.6f total_seconds=%.6f "
      "transaction_p99_ms=%.3f sst_bytes=%llu cu_payload_bytes=%llu "
      "wal_bytes=%llu xlog_bytes=%llu artifacts=%s\n",
      (unsigned long long)sim.cfg.rows, (unsigned long long)sim.full_cus.size(),
      sim.cfg.columns, foreground_seconds, merge_seconds, drain_seconds,
      pipeline_seconds, sim.cfg.rows / pipeline_seconds, cf_sum,
      sim.commit_ns.load() * 1e-9, sim.cu_ns.load() * 1e-9,
      verification_seconds, close_seconds, Seconds(start), sim.IngestP99Ms(),
      (unsigned long long)sst_bytes,
      (unsigned long long)fs::file_size(sim.cfg.root + "/column-cu.bin"),
      (unsigned long long)wal_bytes,
      (unsigned long long)(sim.journal ? sim.journal->EndLsn() : 0),
      sim.cfg.root.c_str());
  return 0;
}

int Run(int argc, char** argv) {
  auto c = Parse(argc, argv);
  Simulation sim(c);
  std::printf(
      "config rows=%llu batch_rows=%llu threads=%u buckets=%u cu_rows=%llu "
      "columns=%u delta_bytes=%zu cudesc_bytes=%zu acceleration=%s "
      "delta_memtable=%s ingest_only=%d full_ingest=%d local_wal=%d "
      "seed_index=%d write_yield_us=%llu write_group_bytes=%llu "
      "serial_memtable_writes=%d bucket_local_cu=%d batches_per_route=%llu "
      "drain_workers=%u\n",
      (unsigned long long)c.rows, (unsigned long long)c.batch_rows, c.threads,
      c.buckets, (unsigned long long)c.cu_rows, c.columns, c.delta_bytes,
      c.cudesc_bytes, c.native ? "off" : "all", c.native ? "skiplist" : "cu",
      int(c.ingest_only), int(c.full_ingest), int(c.local_wal),
      int(c.seed_index), (unsigned long long)c.write_yield_us,
      (unsigned long long)c.write_group_bytes,
      int(c.serial_memtable_writes), int(c.bucket_local_cu),
      (unsigned long long)c.batches_per_route, c.drain_workers);
#ifdef NDEBUG
  std::puts("build assertions=disabled");
#else
  std::puts("build assertions=enabled");
#endif
  auto start = Clock::now();
  sim.Open("primary");
  if (c.seed_index) {
    sim.SeedIndex();
    start = Clock::now();
  }
  const auto wal_before = c.local_wal
                              ? sim.statistics->getTickerCount(WAL_FILE_BYTES)
                              : 0;
  const auto leaders_before =
      c.local_wal ? sim.statistics->getTickerCount(WRITE_DONE_BY_SELF) : 0;
  const auto followers_before =
      c.local_wal ? sim.statistics->getTickerCount(WRITE_DONE_BY_OTHER) : 0;
  const auto flushes_before = c.seed_index ? sim.jobs->flushes.load() : 0;
  const auto compactions_before = c.seed_index ? sim.jobs->compactions.load() : 0;
  struct rusage usage_before {};
  if (c.ingest_only) {
    Require(getrusage(RUSAGE_SELF, &usage_before) == 0,
            "failed to measure initial process CPU time");
  }
  const auto foreground_seconds = sim.Ingest();
  if (c.full_ingest) return RunFullIngest(sim, start, foreground_seconds);
  if (c.ingest_only) {
    struct rusage usage_after {};
    Require(getrusage(RUSAGE_SELF, &usage_after) == 0,
            "failed to measure final process CPU time");
    std::printf(
        "foreground_process user_cpu_seconds=%.6f system_cpu_seconds=%.6f "
        "voluntary_context_switches=%ld involuntary_context_switches=%ld\n",
        CpuSeconds(usage_after.ru_utime) - CpuSeconds(usage_before.ru_utime),
        CpuSeconds(usage_after.ru_stime) - CpuSeconds(usage_before.ru_stime),
        usage_after.ru_nvcsw - usage_before.ru_nvcsw,
        usage_after.ru_nivcsw - usage_before.ru_nivcsw);
    uint64_t sst_bytes = 0;
    for (const auto& bucket : sim.buckets) {
      for (unsigned cf = 1; cf <= 3; ++cf) {
        uint64_t cf_sst_bytes = 0;
        Require(bucket.db->GetIntProperty(bucket.handles[cf],
                                          "rocksdb.total-sst-files-size",
                                          &cf_sst_bytes),
                "SST size property unavailable");
        sst_bytes += cf_sst_bytes;
      }
    }
    uint64_t xlog_bytes = 0;
    uint64_t wal_bytes = 0;
    if (c.local_wal) {
      wal_bytes = sim.statistics->getTickerCount(WAL_FILE_BYTES) - wal_before;
      std::printf("write_groups leaders=%llu followers=%llu\n",
                  (unsigned long long)(sim.statistics->getTickerCount(
                                           WRITE_DONE_BY_SELF) -
                                       leaders_before),
                  (unsigned long long)(sim.statistics->getTickerCount(
                                           WRITE_DONE_BY_OTHER) -
                                       followers_before));
    } else {
      sim.journal->Sync();
      xlog_bytes = sim.journal->EndLsn();
    }
    const auto p99_ms = sim.IngestP99Ms();
    const auto close_start = Clock::now();
    sim.Close();
    const auto close_seconds = Seconds(close_start);
    const auto total_seconds = Seconds(start);
    const auto flushes = sim.jobs->flushes.load() - flushes_before;
    const auto compactions = sim.jobs->compactions.load() - compactions_before;
    if (c.local_wal) {
      // Validate the rows recovered from the synced WAL without forcing a
      // flush on shutdown. The recovery check is outside the ingest timer.
      sim.Open("primary");
      sim.Verify("after-native-reopen");
      sim.Close();
    }
    const uint64_t samples = (c.rows - 1) / 64 + 1;
    const double sample_us = 1000.0 * samples;
    std::printf(
        "index_sample seed_rows=%llu samples=%llu probe_mean_us=%.3f "
        "put_and_apply_mean_us=%.3f\n",
        (unsigned long long)(c.seed_index ? c.rows : 0),
        (unsigned long long)samples, sim.index_probe_ns.load() / sample_us,
        sim.index_write_ns.load() / sample_us);
    std::printf(
        "index_write_sample write_thread_wait_mean_us=%.3f "
        "write_wal_mean_us=%.3f write_memtable_mean_us=%.3f\n",
        sim.index_write_wait_ns.load() / sample_us,
        sim.index_wal_ns.load() / sample_us,
        sim.index_memtable_ns.load() / sample_us);
    std::printf(
        "RESULT PASS mode=ingest-only rows=%llu transactions=%llu "
        "foreground_seconds=%.6f "
        "close_seconds=%.6f total_seconds=%.6f rows_per_second=%.2f "
        "foreground_rows_per_second=%.2f "
        "transaction_p99_ms=%.3f sst_bytes=%llu wal_bytes=%llu "
        "xlog_bytes=%llu auto_flush_jobs=%llu "
        "compaction_jobs=%llu "
        "artifacts=%s\n",
        (unsigned long long)c.rows,
        (unsigned long long)sim.ingest_transactions.load(),
        foreground_seconds, close_seconds, total_seconds,
        c.rows / total_seconds, c.rows / foreground_seconds,
        p99_ms, (unsigned long long)sst_bytes, (unsigned long long)wal_bytes,
        (unsigned long long)xlog_bytes,
        (unsigned long long)flushes, (unsigned long long)compactions,
        sim.cfg.root.c_str());
    return 0;
  }
  sim.Verify("after-insert");
  std::puts(
      "INTEGRATION_GAP Delta prefix reverse helper uses "
      "SeekForPrev(successor) with prefix_same_as_start=true; "
      "bounded reverse passes, exact prefix helper misses rows");
  sim.ProbeTransactions();
  sim.AccessCapabilities();
  sim.SecondaryCapabilities();
  auto old_reader = std::make_unique<SqlTxn>(&sim);
  for (unsigned b = 0; b < c.buckets; ++b) old_reader->Get(b);
  sim.MergeOneCu();
  sim.Verify("after-merge-and-abort");
  sim.Drain(true);
  sim.Verify("after-compaction");
  for (unsigned cf : {kIndex, kDelta, kCudesc}) {
    const auto key =
        cf == kIndex ? sim.IndexKey(0)
                     : (cf == kDelta ? sim.DeltaKey(0) : sim.CudescKey(1, 1));
    std::string value;
    const auto status = sim.Get(*old_reader, cf, 0, key, &value);
    if (cf == kCudesc) {
      Require(status.IsNotFound(), "pre-merge snapshot sees new descriptor");
    } else {
      Check(status);
      Require(value == sim.Value(cf, 0), "pre-merge snapshot lost its old value");
    }
  }
  old_reader->Rollback();
  old_reader.reset();
  std::puts("phase=old_snapshot_across_merge_and_compaction PASS");
  sim.PreparedRestart();
  sim.Verify("after-prepared-restart");
  // Leave a committed row in all three CFs unflushed, so successful redo must
  // replay WAL data rather than merely find pre-existing SST values.
  const auto flushes_before_tail = sim.jobs->flushes.load();
  {
    SqlTxn tx(&sim);
    sim.Insert(tx, sim.Probe(5), true);
    tx.FlushCommand();
    tx.Commit("unflushed-redo-tail");
    sim.tail_written = true;
  }
  sim.Close();
  Require(sim.jobs->flushes.load() == flushes_before_tail,
          "redo-tail unexpectedly flushed to SST before replay");
  sim.Replay();
  sim.Verify("after-xlog-redo");
  sim.Drain(false);
  sim.Close();
  sim.Open("redo");
  sim.Verify("redo-reopen");
  sim.Close();
  sim.journal->Report();
  for (unsigned cf = 1; cf <= 3; ++cf) {
    const auto& a = sim.calls[cf];
    std::printf(
        "api cf=%s Get=%llu PutUnlock=%llu Delete=%llu "
        "bounded_bidirectional_scan=%llu all_version_iterators=%llu\n",
        kNames[cf], (unsigned long long)a.get.load(),
        (unsigned long long)a.put.load(), (unsigned long long)a.del.load(),
        (unsigned long long)a.scan.load(),
        (unsigned long long)a.all_versions.load());
  }
  std::printf("RESULT PASS rows=%llu total_seconds=%.6f artifacts=%s\n",
              (unsigned long long)c.rows, Seconds(start), sim.cfg.root.c_str());
  return 0;
}
}  // namespace gaussdb_sim
}  // namespace ROCKSDB_NAMESPACE

#ifndef ROCKSDB_GAUSSDB_SIMULATOR_LIBRARY
int main(int argc, char** argv) {
  std::setvbuf(stdout, nullptr, _IOLBF, 0);
  try {
    return ROCKSDB_NAMESPACE::gaussdb_sim::Run(argc, argv);
  } catch (const std::exception& e) {
    std::fprintf(stderr, "RESULT FAIL: %s\n", e.what());
    return 1;
  }
}
#endif

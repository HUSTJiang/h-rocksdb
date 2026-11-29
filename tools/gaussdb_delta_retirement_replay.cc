#include <sys/stat.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <filesystem>
#include <iostream>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#include "db/db_impl/db_impl.h"
#include "rocksdb/cache.h"
#include "rocksdb/convenience.h"
#include "rocksdb/filter_policy.h"
#include "rocksdb/gaussdb/all_versions_iterator.h"
#include "rocksdb/listener.h"
#include "rocksdb/metadata.h"
#include "rocksdb/slice_transform.h"
#include "rocksdb/statistics.h"
#include "rocksdb/system_clock.h"
#include "rocksdb/table.h"
#include "rocksdb/utilities/transaction.h"
#include "rocksdb/utilities/transaction_db.h"
#include "test_util/kvpack_point_comparator.h"
#include "utilities/transactions/gaussdb/gaussdb_txn.h"
#include "utilities/transactions/gaussdb/gaussdb_txn_db.h"
#include "utilities/transactions/gaussdb/lsn_csn_log.h"

namespace ROCKSDB_NAMESPACE {
namespace {
using Clock = std::chrono::steady_clock;
constexpr unsigned kWorkers = 64;
constexpr unsigned kBuckets = 4;
constexpr unsigned kIndex = 1, kDelta = 2, kCudesc = 3, kRowsPerCu = 60000;
constexpr std::array<const char*, 4> kNames{"default", "index", "delta",
                                            "cudesc"};

int64_t Millis() {
  return std::chrono::duration_cast<std::chrono::milliseconds>(
             Clock::now().time_since_epoch())
      .count();
}

uint64_t ReadBig(const char* data, size_t bytes) {
  uint64_t result = 0;
  for (size_t i = 0; i < bytes; ++i) {
    result = (result << 8) | static_cast<unsigned char>(data[i]);
  }
  return result;
}

class DeltaFiles : public EventListener {
 public:
  struct File {
    uint64_t size = 0;
    uint64_t blocks = 0;
    bool compaction = false;
    const char* role = "data";
    int64_t create_start_ms = -1;
    int64_t created_ms = -1;
    int64_t unlinked_ms = -1;
    int64_t released_ms = -1;
    int64_t first_live_ms = -1;
    int64_t first_absent_ms = -1;
    uint64_t first_cu = 0;
    uint64_t last_cu = 0;
  };

  void OnTableFileCreationStarted(
      const TableFileCreationBriefInfo& info) override {
    if (info.cf_name != "delta") return;
    std::lock_guard<std::mutex> lock(mutex_);
    files_[info.file_path].create_start_ms = Millis();
  }

  void OnTableFileCreated(const TableFileCreationInfo& info) override {
    if (info.cf_name != "delta" || !info.status.ok() || !info.file_size) return;
    std::lock_guard<std::mutex> lock(mutex_);
    File& file = files_[info.file_path];
    file.size = info.file_size;
    file.blocks = info.table_properties.num_data_blocks;
    file.created_ms = Millis();
    file.compaction = info.reason == TableFileCreationReason::kCompaction;
    if (info.table_properties.num_deletions != 0) {
      file.role = info.table_properties.num_deletions ==
                          info.table_properties.num_entries
                      ? "consume"
                      : "mixed";
    }
  }

  void OnTableFileDeleted(const TableFileDeletionInfo& info) override {
    if (!info.status.ok()) return;
    std::lock_guard<std::mutex> lock(mutex_);
    auto file = files_.find(info.file_path);
    if (file != files_.end()) file->second.unlinked_ms = Millis();
  }

  void Sample(const std::vector<std::pair<DB*, ColumnFamilyHandle*>>& deltas) {
    const int64_t now = Millis();
    std::unordered_map<std::string, std::pair<uint64_t, uint64_t>> live;
    for (const auto& delta : deltas) {
      ColumnFamilyMetaData metadata;
      delta.first->GetColumnFamilyMetaData(delta.second, &metadata);
      for (const auto& level : metadata.levels) {
        for (const auto& file : level.files) {
          const uint64_t first = file.smallestkey.size() == 28
                                     ? ReadBig(file.smallestkey.data() + 8, 8)
                                     : 0;
          const uint64_t last = file.largestkey.size() == 28
                                    ? ReadBig(file.largestkey.data() + 8, 8)
                                    : 0;
          live.emplace(file.directory + "/" + file.relative_filename,
                       std::make_pair(first, last));
        }
      }
    }
    std::lock_guard<std::mutex> lock(mutex_);
    // An unlinked file can still occupy disk blocks through an open reader.
    // Keep those blocks charged until the last process-local descriptor exits.
    std::unordered_map<std::string, uint64_t> unlinked_allocations;
    for (const auto& fd :
         std::filesystem::directory_iterator("/proc/self/fd")) {
      std::error_code error;
      auto path = std::filesystem::read_symlink(fd.path(), error).string();
      constexpr std::string_view suffix = " (deleted)";
      if (error || !path.ends_with(suffix)) continue;
      path.resize(path.size() - suffix.size());
      if (!files_.contains(path)) continue;
      struct stat st{};
      if (stat(fd.path().c_str(), &st) == 0 && st.st_nlink == 0) {
        unlinked_allocations.try_emplace(std::move(path),
                                         uint64_t(st.st_blocks) * 512);
      }
    }
    uint64_t allocated = 0;
    for (auto& entry : files_) {
      auto& file = entry.second;
      const auto current = live.find(entry.first);
      if (current != live.end() && file.first_live_ms < 0) {
        file.first_live_ms = now;
        file.first_cu = current->second.first;
        file.last_cu = current->second.second;
      } else if (current == live.end() && file.first_live_ms >= 0 &&
                 file.first_absent_ms < 0) {
        file.first_absent_ms = now;
      }
      struct stat st{};
      if (stat(entry.first.c_str(), &st) == 0) {
        allocated += uint64_t(st.st_blocks) * 512;
      } else if (const auto hold = unlinked_allocations.find(entry.first);
                 hold != unlinked_allocations.end()) {
        allocated += hold->second;
      } else if (file.unlinked_ms >= 0 && file.released_ms < 0) {
        file.released_ms = Millis();
      }
    }
    peak_ = std::max(peak_, allocated);
    allocated_ = allocated;
  }

  void Report() {
    std::lock_guard<std::mutex> lock(mutex_);
    for (const auto& entry : files_) {
      const auto& f = entry.second;
      if (!f.size) continue;
      const std::filesystem::path path(entry.first);
      std::cout << "sst bucket=" << path.parent_path().filename().string()
                << " file=" << path.filename().string() << " bytes=" << f.size
                << " blocks=" << f.blocks
                << " kind=" << (f.compaction ? "compaction" : "flush")
                << " role=" << f.role
                << " create_start_ms=" << f.create_start_ms
                << " created_ms=" << f.created_ms
                << " unlinked_ms=" << f.unlinked_ms
                << " released_ms=" << f.released_ms
                << " first_live_ms=" << f.first_live_ms
                << " first_absent_ms=" << f.first_absent_ms
                << " first_cu=" << f.first_cu << " last_cu=" << f.last_cu
                << '\n';
    }
    std::cout << "space peak_allocated_bytes=" << peak_
              << " drained_allocated_bytes=" << allocated_ << '\n';
  }

 private:
  std::mutex mutex_;
  std::unordered_map<std::string, File> files_;
  uint64_t peak_ = 0;
  uint64_t allocated_ = 0;
};

void Check(Status s) {
  if (!s.ok()) {
    std::cerr << s.ToString() << std::endl;
    std::abort();
  }
}
void Big(char* data, uint64_t value, size_t bytes) {
  while (bytes) {
    data[--bytes] = static_cast<char>(value);
    value >>= 8;
  }
}
struct Row {
  std::array<char, 28> delta;
  std::array<char, 28> deleted;
  std::string index, upper;
};
struct Cu {
  std::vector<Row> rows;
  std::array<char, 20> desc{};
  std::atomic<int64_t> ready_millis{0};
  int64_t published_ms = -1;
  int64_t scan_ms = -1;
  int64_t first_delete_ms = -1;
  int64_t consumed_ms = -1;
  uint64_t delete_calls_cpu_us = 0;
  uint64_t delete_finish_cpu_us = 0;
  unsigned consumed_rows = 0;
  SequenceNumber consume_sequence = 0;
};
struct Shard {
  std::unique_ptr<TransactionDB> db;
  std::vector<ColumnFamilyHandle*> handles;
  ~Shard() {
    for (auto* h : handles) delete h;
  }
};
class Replay {
 public:
  Replay(const std::string& path, unsigned setup_cus, unsigned insert_rows,
         unsigned deletes, const char* db_option_overrides = nullptr)
      : setup_cus_(setup_cus),
        insert_rows_(insert_rows),
        deletes_(deletes),
        cus_(setup_cus +
             kWorkers * ((insert_rows + kRowsPerCu - 1) / kRowsPerCu)) {
    std::filesystem::create_directories(path);
    auto cache = HyperClockCacheOptions(6ULL << 30, 4096, 8).MakeSharedCache();
    for (unsigned b = 0; b < kBuckets; ++b) {
      DBOptions options;
      options.create_if_missing = options.create_missing_column_families = true;
      options.listeners.push_back(files_);
      options.allow_2pc = true;
      options.avoid_flush_during_shutdown = true;
      options.avoid_unnecessary_blocking_io = true;
      options.txndb_keep_min_log_policy = TxnDBKeepMinLogPolicy::kDoNotKeepLog;
      options.write_wal_to_xlog = options.write_manifest_to_xlog = false;
      options.stats_dump_period_sec = 600;
      options.stats_persist_period_sec = 0;
      options.statistics = CreateDBStatistics();
      options.statistics->set_stats_level(StatsLevel::kDisableAll);
      options.max_background_jobs = 4;
      options.max_subcompactions = 2;
      options.enable_sst_tiering = false;
      options.index_cf_cache_index_and_filter_blocks = false;
      options.delta_cf_cache_index_and_filter_blocks = false;
      options.cudesc_cf_cache_index_and_filter_blocks = false;
      if (db_option_overrides != nullptr) {
        DBOptions overridden;
        Check(GetDBOptionsFromString(ConfigOptions{}, options,
                                     db_option_overrides, &overridden));
        options = std::move(overridden);
      }
      TransactionDBOptions txn_options;
      txn_options.write_policy = GAUSSDB;
      txn_options.default_write_batch_flush_threshold = 0;
      txn_options.get_oldest_xid_callback = [this] {
        return xmin_.load(std::memory_order_relaxed);
      };
      txn_options.get_dws_csn_callback = [](uint64_t) {
        return uint64_t(COMMITSEQNO_INPROGRESS);
      };
      txn_options.interrupt_callback = [] { return false; };
      txn_options.rollback_deletion_type_callback =
          [](TransactionDB*, ColumnFamilyHandle*, const Slice&) {
            return false;
          };
      std::vector<ColumnFamilyDescriptor> descriptors;
      for (unsigned cf = 0; cf < kNames.size(); ++cf) {
        ColumnFamilyOptions o;
        o.write_buffer_size = cf == kDelta ? 256U << 20 : 64U << 20;
        o.target_file_size_base = 64U << 20;
        o.max_write_buffer_number = cf == kDelta ? 3 : 2;
        o.min_write_buffer_number_to_merge = cf == kDelta ? 2 : 1;
        o.arena_block_size = cf == kDelta ? 64U << 10 : 1U << 20;
        o.max_bytes_for_level_base = 512U << 20;
        o.max_bytes_for_level_multiplier = cf == kDelta ? 2.0 : 10.0;
        o.level_compaction_dynamic_level_bytes = true;
        o.num_levels = 5;
        o.compression = kLZ4HCCompression;
        o.compression_per_level.assign(5, kLZ4HCCompression);
        o.bottommost_compression = kLZ4HCCompression;
        o.level0_slowdown_writes_trigger = cf == kDelta ? 50 : 20;
        o.level0_stop_writes_trigger = cf == kDelta ? 100 : 36;
        o.disable_auto_compactions = !cf;
        BlockBasedTableOptions table;
        table.block_cache = cache;
        table.format_version = 5;
        table.checksum = kXXH3;
        table.whole_key_filtering = false;
        table.filter_policy.reset(NewBloomFilterPolicy(10));
        if (cf == kIndex) {
          o.comparator = &comparator_;
          o.prefix_extractor.reset(NewNoopTransform());
          o.memtable_whole_key_filtering = true;
          o.memtable_prefix_bloom_size_ratio = 0.02;
          table.data_block_index_type =
              BlockBasedTableOptions::kDataBlockBinaryAndHash;
        }
        if (cf == kDelta) {
          o.prefix_extractor.reset(NewCappedPrefixTransform(16));
          o.memtable_prefix_bloom_size_ratio = 0.02;
        }
        o.table_factory.reset(NewBlockBasedTableFactory(table));
        descriptors.emplace_back(kNames[cf], o);
      }
      TransactionDB* db = nullptr;
      Check(TransactionDB::Open(options, txn_options,
                                path + "/db-" + std::to_string(b), descriptors,
                                &shards_[b].handles, &db));
      shards_[b].db.reset(db);
      const auto delta = db->GetOptions(shards_[b].handles[kDelta]);
      std::cout << "effective bucket=" << b
                << " delta_memtable=" << delta.memtable_factory->Name()
                << " buffer=" << delta.write_buffer_size
                << " sst_target=" << delta.target_file_size_base << std::endl;
    }
    for (unsigned i = 0; i < values_.size(); ++i) {
      auto& value = values_[i];
      value.assign(256, 'a' + i % 26);
      uint32_t x = i + 1;
      for (unsigned j = 0; j < 96; ++j) {
        x = x * 1664525 + 1013904223;
        value[j] = static_cast<char>(x >> 24);
      }
    }
    const auto prepare_start = Clock::now();
    Parallel([&](unsigned lane) {
      for (unsigned c = lane; c < setup_cus_; c += kWorkers)
        MakeCu(c, kRowsPerCu);
      for (unsigned first = 0; first < insert_rows_; first += kRowsPerCu) {
        MakeCu(InsertCu(first, lane),
               std::min(kRowsPerCu, insert_rows_ - first));
      }
    });
    std::cout << "prepared setup_rows=" << uint64_t(setup_cus_) * kRowsPerCu
              << " insert_transactions=" << uint64_t(insert_rows_) * kWorkers
              << " delete_transactions=" << uint64_t(deletes_) * kWorkers
              << " input_seconds=" << Seconds(prepare_start) << std::endl;
  }

  void Run() {
    auto sampler = StartSampler();
    std::thread merge([&] { Merge(); });
    Copy(true);
    Phase("build_pk", uint64_t(setup_cus_) * kRowsPerCu, [&](unsigned lane) {
      for (unsigned c = lane; c < setup_cus_; c += kWorkers) {
        auto& shard = GetShard(c);
        auto txn = Begin(shard);
        size_t offset = 0;
        for (const auto& row : cus_[c].rows) {
          const bool sample = (offset++ & 255) == 0;
          const auto start = sample ? Clock::now() : Clock::time_point{};
          UniquePut(shard, *txn, row);
          if (sample) RecordLatency(lane, start);
        }
        Finish(*txn);
      }
    });
    Phase("insert", uint64_t(insert_rows_) * kWorkers, [&](unsigned lane) {
      for (unsigned r = 0; r < insert_rows_; ++r) {
        const bool sample = (r & 255) == 0;
        const auto start = sample ? Clock::now() : Clock::time_point{};
        unsigned c = InsertCu(r, lane);
        auto& cu = cus_[c];
        auto& shard = GetShard(c);
        auto txn = Begin(shard);
        const unsigned offset = r % kRowsPerCu;
        const auto& row = cu.rows[offset];
        Check(txn->PutUnlock(shard.handles[kDelta], Key(row.delta),
                             values_[offset % values_.size()]));
        UniquePut(shard, *txn, row);
        Finish(*txn);
        if (sample) RecordLatency(lane, start);
        if (offset + 1 == cu.rows.size() && lane % 4 == 0) Publish(cu);
      }
    });
    const unsigned history_cus = setup_cus_ / 8;
    Phase("delete", uint64_t(deletes_) * kWorkers, [&](unsigned lane) {
      for (unsigned d = 0; d < deletes_; ++d) {
        // Stratify the Delete phase across scan-only and index-delete
        // transactions by sampling one full eight-operation cycle.
        const bool sample = (d & 255) < 8;
        const auto start = sample ? Clock::now() : Clock::time_point{};
        const unsigned group = (lane + d / 8) % history_cus;
        const unsigned c = group * 8 + 1 + lane % 4;
        auto& shard = GetShard(c);
        auto txn = Begin(shard);
        auto& cu = cus_[c];
        unsigned offset = (lane * 229 + d * 137) % (kRowsPerCu - 4096);
        const auto& row = cu.rows[offset];
        auto read = Read();
        if (d % 8 == 0) {
          const Slice lower = Key(row.delta);
          const Slice upper = Key(cu.rows[offset + 4096].delta);
          read.iterate_lower_bound = &lower;
          read.iterate_upper_bound = &upper;
          read.prefix_same_as_start = read.auto_prefix_mode = true;
          std::unique_ptr<Iterator> it(
              txn->GetIterator(read, shard.handles[kDelta]));
          for (it->Seek(lower); it->Valid(); it->Next()) {
          }
          Check(it->status());
        } else {
          std::string value;
          auto status =
              txn->Get(read, shard.handles[kIndex], row.index, &value);
          if (!status.IsNotFound()) Check(status);
          Check(
              txn->PutUnlock(shard.handles[kDelta], Key(row.deleted), Slice()));
          Check(txn->Delete(shard.handles[kIndex], row.index));
        }
        Finish(*txn);
        if (sample) RecordLatency(lane, start);
      }
    });
    const auto drain = Clock::now();
    foreground_done_.store(true);
    merge.join();
    xmin_.store(next_xid_.load());
    FlushOptions fo;
    fo.wait = true;
    for (auto& s : shards_) Check(s.db->Flush(fo, s.handles));
    for (auto& s : shards_) {
      auto* db = static_cast<DBImpl*>(s.db->GetRootDB());
      Check(db->WaitForCompact(true));
    }
    const double elapsed = Seconds(drain);
    sampler.request_stop();
    sampler.join();
    SampleFiles();
    files_->Report();
    const uint64_t expected_rows = ReportConsumes();
    if (consumed_.load() != expected_rows) {
      std::cerr << "expected " << expected_rows << " consumed "
                << consumed_.load() << std::endl;
      std::abort();
    }
    VerifyChecksums();
    std::cout << "drain_seconds=" << elapsed << " RESULT COMPLETE" << std::endl;
  }

  void RunLocal(const std::string& shape, bool immediate) {
    const bool packed = shape == "packed";
    const bool sparse = shape == "sparse";
    auto sampler = StartSampler();
    Copy(false);
    auto flush_delta = [&] {
      FlushOptions flush;
      flush.wait = true;
      for (auto& shard : shards_)
        Check(shard.db->Flush(flush, shard.handles[kDelta]));
    };
    flush_delta();
    SampleFiles();
    const auto start = Clock::now();
    Phase("consume", uint64_t(setup_cus_) * kRowsPerCu * 7 / 8,
          [&](unsigned lane) {
            for (unsigned c = lane; c < setup_cus_; c += kWorkers) {
              auto& cu = cus_[c];
              if (packed && c >= setup_cus_ * 7 / 8) continue;
              auto& shard = GetShard(c);
              auto txn = Begin(shard);
              const auto count =
                  packed ? cu.rows.size() : cu.rows.size() * 7 / 8;
              auto read = Read();
              const Slice lower(cu.rows.front().delta.data(), 16);
              read.prefix_same_as_start = read.auto_prefix_mode = true;
              std::vector<std::array<char, 28>> keys;
              keys.reserve(count);
              const auto collect = [&](const Slice& key) {
                if (!key.starts_with(lower) || key.size() != 28) std::abort();
                keys.emplace_back();
                std::copy_n(key.data(), keys.back().size(), keys.back().data());
              };
              cu.scan_ms = Millis();
              if (sparse) {
                // Local replay uses CU numbers 1 through 64. The next CU is
                // the exclusive bound of the GaussDB all-versions merge scan.
                std::string next_cu = lower.ToString();
                ++next_cu.back();
                const Slice upper(next_cu);
                read.iterate_lower_bound = &lower;
                read.iterate_upper_bound = &upper;
                std::unique_ptr<AllVersionsIterator> it(
                    shard.db->GetAllVersionsForDelta(read, shard.handles[kDelta]));
                txn->RegisterAllversionIterator(it.get());
                size_t offset = 0;
                for (it->SeekToFirst(); it->Valid(); it->Next(), ++offset) {
                  if (offset % 8 != 7) collect(it->Entry().key);
                }
                Check(it->status());
                if (offset != cu.rows.size()) std::abort();
              } else {
                std::unique_ptr<Iterator> it(
                    txn->GetIterator(read, shard.handles[kDelta]));
                for (it->Seek(lower); keys.size() < count && it->Valid();
                     it->Next()) {
                  collect(it->key());
                }
                Check(it->status());
              }
              if (keys.size() != count) std::abort();
              cu.first_delete_ms = Millis();
              auto* clock = SystemClock::Default().get();
              const uint64_t before_delete = clock->CPUMicros();
              for (const auto& key : keys)
                Check(txn->Delete(shard.handles[kDelta], Key(key)));
              const uint64_t before_finish = clock->CPUMicros();
              Finish(*txn, &cu.consume_sequence);
              cu.delete_calls_cpu_us = before_finish - before_delete;
              cu.delete_finish_cpu_us = clock->CPUMicros() - before_finish;
              cu.consumed_ms = Millis();
              cu.consumed_rows = keys.size();
              consumed_.fetch_add(keys.size());
            }
          });
    flush_delta();
    const auto idle_until = Clock::now() + std::chrono::seconds(3);
    std::cout << "consume_flush_end_ms=" << Millis() << '\n';
    if (immediate) {
      std::vector<std::thread> sweeps;
      for (auto& shard : shards_) {
        sweeps.emplace_back([&shard] {
          auto* db = static_cast<DBImpl*>(shard.db->GetRootDB());
          Check(db->ReclaimDeltaFiles(shard.handles[kDelta]->GetID(), true));
        });
      }
      for (auto& sweep : sweeps) sweep.join();
    }
    // Give both schedules the same number of idle seconds to install output.
    std::this_thread::sleep_until(idle_until);
    for (auto& shard : shards_) {
      auto* db = static_cast<DBImpl*>(shard.db->GetRootDB());
      Check(db->WaitForCompact(true));
    }
    sampler.request_stop();
    sampler.join();
    SampleFiles();
    files_->Report();
    if (ReportConsumes() != uint64_t(setup_cus_) * kRowsPerCu * 7 / 8) {
      std::abort();
    }
    for (unsigned c = 0; c < setup_cus_; ++c) {
      auto& cu = cus_[c];
      auto& shard = GetShard(c);
      auto txn = Begin(shard);
      for (size_t row : {size_t{0}, size_t{7}, size_t{8}, cu.rows.size() - 1}) {
        std::string value;
        auto status = txn->Get(Read(), shard.handles[kDelta],
                               Key(cu.rows[row].delta), &value);
        if (sparse ? row % 8 != 7 : row < cu.consumed_rows) {
          if (!status.IsNotFound()) std::abort();
        } else {
          Check(status);
          if (value != values_[row % values_.size()]) std::abort();
        }
      }
      txn->Rollback().PermitUncheckedError();
    }
    VerifyChecksums();
    std::cout << "drain_seconds=" << Seconds(start) << " RESULT COMPLETE"
              << std::endl;
  }

 private:
  void VerifyChecksums() {
    std::vector<std::thread> checks;
    for (auto& shard : shards_) {
      checks.emplace_back([&shard] { Check(shard.db->VerifyChecksum()); });
    }
    for (auto& check : checks) check.join();
  }

  std::jthread StartSampler() {
    return std::jthread([this](std::stop_token stop) {
      while (!stop.stop_requested()) {
        SampleFiles();
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
      }
    });
  }
  void SampleFiles() {
    std::lock_guard<std::mutex> lock(sampling_mutex_);
    std::vector<std::pair<DB*, ColumnFamilyHandle*>> deltas;
    deltas.reserve(kBuckets);
    for (unsigned bucket = 0; bucket < kBuckets; ++bucket) {
      auto& shard = shards_[bucket];
      deltas.emplace_back(shard.db.get(), shard.handles[kDelta]);
      auto* db = static_cast<GaussdbTxnDB*>(shard.db.get());
      const auto frontier = db->GetOldestSequenceNumber();
      if (frontier != sampled_frontiers_[bucket]) {
        sampled_frontiers_[bucket] = frontier;
        frontier_history_.push_back({bucket, frontier, Millis()});
      }
    }
    files_->Sample(deltas);
  }
  uint64_t ReportConsumes() {
    uint64_t rows = 0;
    for (const auto& sample : frontier_history_) {
      std::cout << "frontier bucket=" << sample.bucket
                << " sequence=" << sample.sequence << " at_ms=" << sample.at_ms
                << '\n';
    }
    for (size_t c = 0; c < cus_.size(); ++c) {
      const auto& cu = cus_[c];
      if (cu.published_ms >= 0 && cu.consumed_ms < 0) std::abort();
      if (cu.consumed_ms < 0) continue;
      rows += cu.consumed_rows;
      std::cout << "consume cu=" << c + 1 << " rows=" << cu.consumed_rows
                << " publish_ms=" << cu.published_ms
                << " scan_ms=" << cu.scan_ms
                << " first_delete_ms=" << cu.first_delete_ms
                << " commit_ms=" << cu.consumed_ms
                << " delete_calls_cpu_us=" << cu.delete_calls_cpu_us
                << " delete_finish_cpu_us=" << cu.delete_finish_cpu_us
                << " sequence=" << cu.consume_sequence
                << " whole_cu=" << (cu.consumed_rows == cu.rows.size()) << '\n';
    }
    return rows;
  }
  void Copy(bool merge_after_copy) {
    Phase("copy", uint64_t(setup_cus_) * kRowsPerCu, [&](unsigned lane) {
      for (unsigned c = lane; c < setup_cus_; c += kWorkers) {
        auto& shard = GetShard(c);
        auto txn = Begin(shard);
        auto& cu = cus_[c];
        unsigned offset = 0;
        for (const auto& row : cu.rows) {
          Check(txn->PutUnlock(shard.handles[kDelta], Key(row.delta),
                               values_[offset % values_.size()]));
          if (++offset % 2000 == 0) {
            const auto start = Clock::now();
            Check(txn->FlushWriteBufferToDB());
            RecordLatency(lane, start);
          }
        }
        Finish(*txn);
        if (merge_after_copy && (c % 8 == 0 || c % 8 == 5)) Publish(cu);
      }
    });
  }
  template <class Work>
  void Parallel(Work work) {
    std::vector<std::thread> workers;
    for (unsigned i = 0; i < kWorkers; ++i) workers.emplace_back(work, i);
    for (auto& worker : workers) worker.join();
  }
  template <class Work>
  void Phase(const char* phase, uint64_t units, Work work) {
    const uint64_t before_merge = consumed_.load();
    const auto start = Clock::now();
    Parallel(work);
    double elapsed = Seconds(start);
    std::cout << "measurement phase=" << phase << " units=" << units
              << " end_ms=" << Millis() << " seconds=" << elapsed
              << " units_per_second=" << units / elapsed
              << " background_deletes=" << consumed_.load() - before_merge
              << std::endl;
    std::vector<uint64_t> samples;
    for (auto& lane : latencies_) {
      samples.insert(samples.end(), lane.begin(), lane.end());
      lane.clear();
    }
    if (!samples.empty()) {
      std::sort(samples.begin(), samples.end());
      const auto percentile = [&](size_t p) {
        return samples[(p * samples.size() - 1) / 100];
      };
      std::cout << "latency phase=" << phase << " samples=" << samples.size()
                << " p50_us=" << percentile(50) << " p95_us=" << percentile(95)
                << " p99_us=" << percentile(99) << std::endl;
    }
    // All foreground participants in this phase have finished. During the
    // phase the oldest-XID bound stays conservative for concurrent readers.
    xmin_.store(next_xid_.load());
    ReportWriteGroups(phase);
  }
  void RecordLatency(unsigned lane, Clock::time_point start) {
    const auto elapsed =
        std::chrono::duration_cast<std::chrono::microseconds>(Clock::now() -
                                                               start);
    latencies_[lane].push_back(elapsed.count());
  }
  std::array<std::vector<uint64_t>, kWorkers> latencies_;
  void ReportWriteGroups(const char* phase) {
    constexpr std::array<const char*, 4> properties{
        "db.user_writes_by_self", "db.user_writes_by_other",
        "db.user_write_stall_micros", "db.wal_bytes_written"};
    constexpr std::array<const char*, 4> names{
        "leaders", "followers", "stall_micros", "wal_bytes"};
    std::array<uint64_t, properties.size()> counters{};
    for (const auto& shard : shards_) {
      std::map<std::string, std::string> map;
      if (!shard.db->GetMapProperty(DB::Properties::kDBStats, &map)) {
        std::abort();
      }
      for (size_t i = 0; i < properties.size(); ++i) {
        counters[i] += std::stoull(map.at(properties[i]));
      }
    }
    std::cout << "write_groups phase=" << phase;
    for (size_t i = 0; i < counters.size(); ++i) {
      std::cout << ' ' << names[i] << '=' << counters[i] - group_counters_[i];
    }
    std::cout << '\n';
    group_counters_ = counters;
  }
  static void Publish(Cu& cu) {
    cu.published_ms = Millis();
    cu.ready_millis.store(cu.published_ms + 3000);
  }
  static double Seconds(Clock::time_point start) {
    return std::chrono::duration<double>(Clock::now() - start).count();
  }
  template <size_t N>
  static Slice Key(const std::array<char, N>& key) {
    return Slice(key.data(), key.size());
  }
  unsigned InsertCu(unsigned row, unsigned lane) const {
    return setup_cus_ + (row / kRowsPerCu) * kWorkers + lane;
  }
  Shard& GetShard(unsigned cu) { return shards_[cu % kBuckets]; }
  void MakeCu(unsigned c, unsigned count) {
    auto& cu = cus_[c];
    Big(cu.desc.data(), (uint64_t{1000} << 32) | 100, 8);
    Big(cu.desc.data() + 8, 1, 4);
    Big(cu.desc.data() + 12, c + 1, 8);
    cu.rows.resize(count);
    for (unsigned r = 0; r < count; ++r) {
      auto& row = cu.rows[r];
      Big(row.delta.data(), (uint64_t{1000} << 32) | 100, 8);
      Big(row.delta.data() + 8, c + 1, 8);
      Big(row.delta.data() + 16, r, 4);
      Big(row.delta.data() + 20, 1, 8);
      row.deleted = row.delta;
      Big(row.deleted.data() + 20, 2, 8);
      const auto number = uint64_t(c) * kRowsPerCu + r;
      row.index = test::NativeKVPackComparator::Pack(
          (uint64_t{1000} << 32) | 101, test::KVPackPointComparator::kAll,
          number);
      row.upper = test::NativeKVPackComparator::Pack(
          (uint64_t{1000} << 32) | 101, test::KVPackPointComparator::kAll,
          number + 1);
    }
  }
  std::unique_ptr<Transaction> Begin(Shard& shard) {
    WriteOptions wo;
    wo.protection_bytes_per_key = 8;
    TransactionOptions options;
    options.deadlock_detect = true;
    auto txn =
        std::unique_ptr<Transaction>(shard.db->BeginTransaction(wo, options));
    txn->SetSnapshot();
    txn->DisableIndexing();
    Check(txn->SetName(
        std::to_string(next_xid_.fetch_add(1, std::memory_order_relaxed))));
    return txn;
  }
  void Finish(Transaction& txn, SequenceNumber* last_sequence = nullptr) {
    Check(txn.FlushWriteBufferToDB());
    if (last_sequence) {
      const auto& batches =
          static_cast<GaussdbTxn&>(txn).TEST_GetUnpreparedSequenceNumbers();
      if (batches.empty()) std::abort();
      const auto& tail = *batches.rbegin();
      *last_sequence = tail.first + tail.second - 1;
    }
    txn.SetSnapshot();
    Check(txn.Prepare());
    Check(txn.CommitWithCsn(csn_.fetch_add(1, std::memory_order_relaxed)));
  }
  ReadOptions Read() const {
    ReadOptions ro;
    ro.xmin = xmin_.load(std::memory_order_relaxed);
    ro.snapshot_csn = csn_.load(std::memory_order_relaxed) + 1;
    return ro;
  }
  void UniquePut(Shard& shard, Transaction& txn, const Row& row) {
    auto ro = Read();
    const Slice lower(row.index), upper(row.upper);
    ro.iterate_lower_bound = &lower;
    ro.iterate_upper_bound = &upper;
    ro.prefix_same_as_start = ro.auto_prefix_mode = true;
    const auto handle = shard.handles[kIndex];
    std::unique_ptr<AllVersionsIterator> it(
        shard.db->GetAllVersionsForDelta(ro, handle));
    txn.RegisterAllversionIterator(it.get());
    it->SeekToFirst();
    Check(it->status());
    Check(txn.PutUnlock(handle, row.index, Slice(row.delta.data(), 20)));
    Check(txn.FlushWriteBufferToDB());
  }
  void Merge() {
    for (;;) {
      bool did_work = false;
      bool pending = false;
      const bool foreground_done = foreground_done_.load();
      const auto now = Millis();
      for (unsigned c = 0; c < cus_.size(); ++c) {
        auto& cu = cus_[c];
        auto ready = cu.ready_millis.load(std::memory_order_acquire);
        pending |= ready > 0;
        if (ready <= 0 || now < ready) continue;
        cu.ready_millis.store(-1);
        auto& shard = GetShard(c);
        auto txn = Begin(shard);
        auto ro = Read();
        const Slice lower(cu.rows.front().delta.data(), 16);
        ro.prefix_same_as_start = ro.auto_prefix_mode = true;
        uint64_t consumed = 0;
        cu.scan_ms = Millis();
        {
          std::unique_ptr<Iterator> it(
              txn->GetIterator(ro, shard.handles[kDelta]));
          for (it->Seek(lower); it->Valid() && it->key().starts_with(lower);
               it->Next()) {
            if (consumed == 0) cu.first_delete_ms = Millis();
            Check(txn->Delete(shard.handles[kDelta], it->key()));
            ++consumed;
          }
          Check(it->status());
        }
        Check(txn->PutUnlock(shard.handles[kCudesc], Key(cu.desc), values_[0]));
        Finish(*txn, &cu.consume_sequence);
        cu.consumed_ms = Millis();
        if (consumed != cu.rows.size()) {
          std::cerr << "CU " << c + 1 << " scanned " << consumed
                    << ", expected " << cu.rows.size() << std::endl;
          std::abort();
        }
        cu.consumed_rows = consumed;
        consumed_.fetch_add(consumed);
        did_work = true;
      }
      if (foreground_done && !pending) break;
      if (!did_work) std::this_thread::sleep_for(std::chrono::milliseconds(25));
    }
  }

  const unsigned setup_cus_, insert_rows_, deletes_;
  test::NativeKVPackComparator comparator_;
  std::shared_ptr<DeltaFiles> files_ = std::make_shared<DeltaFiles>();
  std::array<Shard, kBuckets> shards_;
  std::vector<Cu> cus_;
  std::array<std::string, 1024> values_;
  std::array<uint64_t, 4> group_counters_{};
  struct FrontierSample {
    unsigned bucket;
    SequenceNumber sequence;
    int64_t at_ms;
  };
  std::array<SequenceNumber, kBuckets> sampled_frontiers_{};
  std::vector<FrontierSample> frontier_history_;
  std::mutex sampling_mutex_;
  std::atomic<uint64_t> next_xid_{10000}, xmin_{10000}, csn_{100};
  std::atomic<uint64_t> consumed_{0};
  std::atomic<bool> foreground_done_{false};
};
}  // namespace
}  // namespace ROCKSDB_NAMESPACE
int main(int argc, char** argv) {
  if (argc == 4) {
    const std::string shape = argv[2], schedule = argv[3];
    if ((shape != "packed" && shape != "striped" && shape != "sparse") ||
        (schedule != "periodic" && schedule != "immediate")) {
      return 2;
    }
    ROCKSDB_NAMESPACE::Replay replay(argv[1], 64, 0, 0);
    replay.RunLocal(shape, schedule == "immediate");
    return 0;
  }
  if ((argc != 5 && argc != 6) || std::stoul(argv[2]) < 8) return 2;
  const char* overrides = argc == 6 ? argv[5] : nullptr;
  if (overrides != nullptr) {
    std::cout << "db_option_overrides=" << overrides << '\n';
  }
  ROCKSDB_NAMESPACE::Replay replay(argv[1], std::stoul(argv[2]),
                                   std::stoul(argv[3]), std::stoul(argv[4]),
                                   overrides);
  replay.Run();
}
